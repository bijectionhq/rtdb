//! The format 3 vector artefact: one owner's IVF clusters on the shared packed [`cow_tree`] (Pass K §2, K-14r, K-31).
//!
//! A build reads one owner's put events and writes one self-contained packed `CowTree` with three key families:
//! a directory row per cluster (`0x00 ‖ cluster`) holding its unit centroid and angular radius, a member row per
//! put with a vector (`0x01 ‖ cluster ‖ iid ‖ system_from ‖ valid_from ‖ valid_to`) holding the stored components,
//! and a null row per put whose vector is null (`0x02 ‖ iid ‖ …`). A put whose vector `cosine_distance` would refuse
//! is counted in the receipt instead; a reader then declines, so the exact route reports the refusal.
//!
//! A reader ranks with the row kernel itself (`cosine_distance_with`) over the stored components, so every bound it
//! emits is the row's own order key. Clusters are opened lazily in order of a lower bound on their members' distance
//! (`1 - cos(max(0, angle(probe, centroid) - radius))`), so a limited sort that stops early never computes the far
//! clusters. Clusters are trained by deterministic spherical k-means, so the object is a pure function of the owner.

use std::{cmp::Reverse, collections::{BTreeSet, BinaryHeap, VecDeque}, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::FundedBatch;
use rtdb_fold_persisted::{
    cow_tree::{self, Edit, NoSummary, PackedPageStore, PageReader},
    derived::CancelCheck,
};
use rtdb_format::{batch::EventBatch, cow_page::{RootRef, Row}, event::EventRef};
use rtdb_lang::functions::search::{cosine_distance_with, vector_component};
use rtdb_query_scan::side_index::OrderedEntry;
use rtdb_value::{
    error::{Anomaly, FaultKind, Kind, Result},
    id::{Iid, TableRef},
    order::{Direction, OrderBound, OrderKey, TotalF64},
    time::{EventOp, TemporalBounds},
    value::Value,
};
use sha2::{Digest, Sha256};

/// The single persisted vector format.
pub const FORMAT_VERSION: u32 = 3;

const RECEIPT_MAGIC: &[u8; 8] = b"RTDBVEC3";
const TRAILER_MAGIC: &[u8; 8] = b"RTDBVECX";
const DIRECTORY: u8 = 0;
const MEMBER: u8 = 1;
const NULL: u8 = 2;
const FAMILIES_END: u8 = 3;
const ENTRY_KEY_BYTES: usize = 16 + 3 * 8;

/// An owner with at most this many vectors is one cluster.
const FLAT_ROWS: usize = 256;
const MAX_CLUSTERS: usize = 1024;
const ITERATIONS: usize = 8;
const TRAINING_ROWS_PER_CLUSTER: usize = 32;
const MAX_TRAINING_ROWS: usize = 32_768;
/// Widens every stored radius so rounding in the angle never makes a cluster's lower bound unsound.
const RADIUS_SLACK: f64 = 1e-9;

/// How `cosine_distance` treats one stored cell.
#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    /// Null: the distance is null.
    Null,
    /// The components, each finite, not all zero, with the declared dimensions.
    Vector(Vec<f64>),
    /// Anything the kernel refuses against a probe of the declared dimensions.
    Refused,
}

/// Classifies `value` as the `cosine_distance` kernel reads it, against vectors of `dimensions` components.
pub fn classify(value: &Value, dimensions: usize) -> Cell {
    if matches!(value, Value::Null | Value::Undefined) {
        return Cell::Null;
    }
    let Some(view) = value.list_view() else { return Cell::Refused };
    if view.len() == 0 || view.len() != dimensions {
        return Cell::Refused;
    }
    let mut components = Vec::with_capacity(dimensions);
    for index in 0..view.len() {
        match vector_component(view, index) {
            Ok(value) => components.push(value),
            Err(_) => return Cell::Refused,
        }
    }
    if components.iter().all(|value| *value == 0.0) {
        return Cell::Refused;
    }
    Cell::Vector(components)
}

/// `cosine_distance(row, probe)` by the row kernel itself, so it is the row's order key.
pub fn cosine_distance(row: &[f64], probe: &[f64]) -> Result<f64> {
    if row.len() != probe.len() {
        return Err(corrupt("Vector components have the wrong length"));
    }
    cosine_distance_with(row.len(), |index| Ok(row[index]), |index| Ok(probe[index]))
}

fn unit(components: &[f64]) -> Vec<f64> {
    let scale = components.iter().fold(0.0f64, |scale, value| scale.max(value.abs()));
    let scaled: Vec<f64> = components.iter().map(|value| value / scale).collect();
    let norm = scaled.iter().map(|value| value * value).sum::<f64>().sqrt();
    scaled.into_iter().map(|value| value / norm).collect()
}

fn dot(left: &[f64], right: &[f64]) -> f64 {
    left.iter().zip(right).map(|(x, y)| x * y).sum()
}

fn angle(left: &[f64], right: &[f64]) -> f64 {
    dot(left, right).clamp(-1.0, 1.0).acos()
}

/// The digest binding a record to its declaration: table, column and opaque spec bytes.
pub fn spec_digest(table: &TableRef, column: &str, spec: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"rtdb/vector/v3\0");
    for part in [table.schema.as_bytes(), table.table.as_bytes(), column.as_bytes()] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher.update(spec);
    hasher.finalize().into()
}

/// The opaque receipt on a vector derived record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorReceipt {
    pub root: Option<RootRef>,
    pub spec_digest: [u8; 32],
    pub dimensions: u32,
    /// Puts whose vector the kernel refuses; a reader declines a partition holding any.
    pub refused: u64,
}

impl VectorReceipt {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(RECEIPT_MAGIC);
        out.extend_from_slice(&FORMAT_VERSION.to_be_bytes());
        out.extend_from_slice(&self.spec_digest);
        out.extend_from_slice(&self.dimensions.to_be_bytes());
        out.extend_from_slice(&self.refused.to_be_bytes());
        match &self.root {
            None => out.push(0),
            Some(root) => {
                out.push(1);
                out.extend_from_slice(&root.encode());
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let rest = bytes.strip_prefix(RECEIPT_MAGIC).ok_or_else(|| corrupt("Invalid vector receipt magic"))?;
        if rest.len() < 4 + 32 + 4 + 8 + 1 {
            return Err(corrupt("Truncated vector receipt"));
        }
        if u32::from_be_bytes(rest[0..4].try_into().unwrap()) != FORMAT_VERSION {
            return Err(corrupt("Unsupported vector receipt format"));
        }
        let spec_digest = rest[4..36].try_into().unwrap();
        let dimensions = u32::from_be_bytes(rest[36..40].try_into().unwrap());
        let refused = u64::from_be_bytes(rest[40..48].try_into().unwrap());
        let root = match rest[48] {
            0 if rest.len() == 49 => None,
            1 => Some(RootRef::decode(&rest[49..])?),
            _ => return Err(corrupt("Malformed vector receipt root flag")),
        };
        Ok(Self { root, spec_digest, dimensions, refused })
    }
}

/// One put's version bounds, as stored after its iid in every member and null key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    pub iid: Iid,
    pub system_from: i64,
    pub valid_from: i64,
    pub valid_to: i64,
}

impl Version {
    fn of(event: &EventRef<'_>) -> Self {
        let header = event.header();
        Self {
            iid: header.iid,
            system_from: header.system_from.0,
            valid_from: header.valid_time.lower().0,
            valid_to: header.valid_time.upper().0,
        }
    }

    /// Conservative temporal filter: whether this version's intervals overlap `bounds`.
    pub fn meets(&self, bounds: TemporalBounds) -> bool {
        self.valid_from < bounds.valid_time.upper().0
            && self.valid_to > bounds.valid_time.lower().0
            && self.system_from < bounds.system_time.upper().0
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.iid.0);
        for value in [self.system_from, self.valid_from, self.valid_to] {
            out.extend_from_slice(&((value as u64) ^ (1 << 63)).to_be_bytes());
        }
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != ENTRY_KEY_BYTES {
            return Err(corrupt("Vector entry key has the wrong length"));
        }
        let field = |at: usize| (u64::from_be_bytes(bytes[at..at + 8].try_into().unwrap()) ^ (1 << 63)) as i64;
        Ok(Self { iid: Iid(bytes[..16].try_into().unwrap()), system_from: field(16), valid_from: field(24), valid_to: field(32) })
    }
}

/// The cell `column` holds in a put `event`.
pub fn event_cell(event: &EventRef<'_>, column: &str, dimensions: usize) -> Result<Cell> {
    match event.put_column(column) {
        None => Ok(Cell::Null),
        Some((field, array, row)) => Ok(classify(&rtdb_columnar::read_value(field, array, row)?, dimensions)),
    }
}

struct Member {
    version: Version,
    components: Vec<f64>,
    unit: Vec<f64>,
}

/// Builds the format 3 object and its receipt over one owner's event pages.
pub async fn build(
    table: &TableRef,
    column: &str,
    spec: &[u8],
    dimensions: usize,
    pages: &[(u32, FundedBatch)],
    memory: &Arc<MemoryBudget>,
    cancellation: &dyn CancelCheck,
) -> Result<(Vec<u8>, VectorReceipt)> {
    let mut members = Vec::new();
    let mut nulls = BTreeSet::new();
    let mut refused = 0u64;
    let mut held = Vec::new();
    for (_, page) in pages {
        if cancellation.is_cancelled() {
            return Err(cancelled());
        }
        let events = EventBatch::new(page.as_record_batch().clone())?;
        let mut page_members = 0usize;
        for row in 0..events.len() {
            if row % 256 == 0 && cancellation.is_cancelled() {
                return Err(cancelled());
            }
            let event = events.borrow_event(row)?;
            if event.header().op != EventOp::Put {
                continue;
            }
            let version = Version::of(&event);
            match event_cell(&event, column, dimensions)? {
                Cell::Null => {
                    nulls.insert(version);
                }
                Cell::Refused => refused += 1,
                Cell::Vector(components) => {
                    let unit = unit(&components);
                    members.push(Member { version, components, unit });
                    page_members += 1;
                }
            }
        }
        held.push(memory.reserve(page_members.saturating_mul(dimensions).saturating_mul(2 * size_of::<f64>()))?);
    }
    members.sort_by(|left, right| left.version.cmp(&right.version));
    members.dedup_by(|left, right| left.version == right.version);

    let (centroids, assignment) = train(&members, dimensions, cancellation)?;
    let mut radii = vec![0.0f64; centroids.len()];
    for (member, cluster) in members.iter().zip(&assignment) {
        let radius = &mut radii[*cluster as usize];
        *radius = radius.max(angle(&member.unit, &centroids[*cluster as usize]));
    }

    let mut edits = Vec::with_capacity(centroids.len() + members.len() + nulls.len());
    for (cluster, (centroid, radius)) in centroids.iter().zip(&radii).enumerate() {
        let mut key = vec![DIRECTORY];
        key.extend_from_slice(&(cluster as u32).to_be_bytes());
        let mut value = (radius + RADIUS_SLACK).to_be_bytes().to_vec();
        centroid.iter().for_each(|component| value.extend_from_slice(&component.to_be_bytes()));
        edits.push(Edit::Put(Row { key, value }));
    }
    for (member, cluster) in members.iter().zip(&assignment) {
        let mut key = vec![MEMBER];
        key.extend_from_slice(&cluster.to_be_bytes());
        member.version.encode(&mut key);
        let mut value = Vec::with_capacity(dimensions * 8);
        member.components.iter().for_each(|component| value.extend_from_slice(&component.to_be_bytes()));
        edits.push(Edit::Put(Row { key, value }));
    }
    for version in &nulls {
        let mut key = vec![NULL];
        version.encode(&mut key);
        edits.push(Edit::Put(Row { key, value: Vec::new() }));
    }
    edits.sort_by(|left, right| edit_key(left).cmp(edit_key(right)));
    drop(members);
    drop(held);

    let packed = PackedPageStore::default();
    let root = cow_tree::apply(&packed, None, edits, &NoSummary, memory).await?;
    let mut bytes = packed.into_bytes();
    bytes.extend_from_slice(TRAILER_MAGIC);
    bytes.extend_from_slice(&FORMAT_VERSION.to_be_bytes());
    let receipt = VectorReceipt {
        root,
        spec_digest: spec_digest(table, column, spec),
        dimensions: dimensions as u32,
        refused,
    };
    Ok((bytes, receipt))
}

fn edit_key(edit: &Edit) -> &[u8] {
    match edit {
        Edit::Put(row) => &row.key,
        Edit::Delete(key) => key,
    }
}

/// The number of clusters for an owner of `rows` vectors: about the square root of the rows.
fn cluster_count(rows: usize) -> usize {
    if rows <= FLAT_ROWS {
        return 1;
    }
    ((rows as f64).sqrt().round() as usize).clamp(1, MAX_CLUSTERS)
}

/// Spherical k-means over the members' unit vectors, every choice a function of the sorted members: seeds and the
/// training sample are evenly spaced, ties go to the lower cluster, and sums accumulate in member order.
fn train(members: &[Member], dimensions: usize, cancellation: &dyn CancelCheck) -> Result<(Vec<Vec<f64>>, Vec<u32>)> {
    if members.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let rows = members.len();
    let clusters = cluster_count(rows).min(rows);
    let mut centroids: Vec<Vec<f64>> = (0..clusters).map(|cluster| members[cluster * rows / clusters].unit.clone()).collect();
    if clusters > 1 {
        let sample_size = clusters.saturating_mul(TRAINING_ROWS_PER_CLUSTER).min(MAX_TRAINING_ROWS).min(rows);
        let sample: Vec<&[f64]> = (0..sample_size).map(|index| members[index * rows / sample_size].unit.as_slice()).collect();
        let mut assignment = vec![u32::MAX; sample.len()];
        for _ in 0..ITERATIONS {
            if cancellation.is_cancelled() {
                return Err(cancelled());
            }
            let mut changed = false;
            for (row, slot) in sample.iter().zip(assignment.iter_mut()) {
                let nearest = nearest(row, &centroids);
                changed |= *slot != nearest;
                *slot = nearest;
            }
            if !changed {
                break;
            }
            let mut sums = vec![vec![0.0f64; dimensions]; clusters];
            for (row, cluster) in sample.iter().zip(&assignment) {
                for (total, component) in sums[*cluster as usize].iter_mut().zip(row.iter()) {
                    *total += component;
                }
            }
            for (centroid, sum) in centroids.iter_mut().zip(sums) {
                let norm = sum.iter().map(|value| value * value).sum::<f64>().sqrt();
                // An empty or cancelling cluster keeps its previous centroid.
                if norm.is_finite() && norm > 0.0 {
                    *centroid = sum.into_iter().map(|value| value / norm).collect();
                }
            }
        }
    }
    let mut assignment = Vec::with_capacity(rows);
    for (index, member) in members.iter().enumerate() {
        if index % 4096 == 0 && cancellation.is_cancelled() {
            return Err(cancelled());
        }
        assignment.push(nearest(&member.unit, &centroids));
    }
    Ok((centroids, assignment))
}

/// The cluster whose centroid has the largest inner product with `row`; the lower index wins a tie.
fn nearest(row: &[f64], centroids: &[Vec<f64>]) -> u32 {
    let mut best = (0u32, f64::NEG_INFINITY);
    for (cluster, centroid) in centroids.iter().enumerate() {
        let similarity = dot(row, centroid);
        if similarity > best.1 {
            best = (cluster as u32, similarity);
        }
    }
    best.0
}

/// One loaded cluster: its unit centroid, angular radius and members.
pub struct Cluster {
    pub centroid: Vec<f64>,
    pub radius: f64,
    pub members: Vec<(Version, Vec<f64>)>,
}

/// An owner's selected clusters and nulls, with their retained allocation funded.
pub struct Loaded {
    pub clusters: Vec<Cluster>,
    pub nulls: Vec<Version>,
    pub reservation: Arc<MemoryReservation>,
}

pub struct Probe<'a> {
    pub components: &'a [f64],
    pub recall: f64,
    pub bounds: TemporalBounds,
    pub cancellation: &'a dyn CancelCheck,
}

/// Reads the directory before choosing which member ranges to visit.
pub async fn load(
    pages: &dyn PageReader,
    root: &RootRef,
    dimensions: usize,
    probe: Option<Probe<'_>>,
    memory: &Arc<MemoryBudget>,
) -> Result<Loaded> {
    let mut loaded = Loaded { clusters: Vec::new(), nulls: Vec::new(), reservation: memory.reserve(0)? };
    let charge = Arc::get_mut(&mut loaded.reservation).expect("the reader owns the IVF reservation");
    let components = |bytes: &[u8]| -> Result<Vec<f64>> {
        if bytes.len() != dimensions * size_of::<f64>() {
            return Err(corrupt("Vector components have the wrong length"));
        }
        let components: Vec<_> = bytes.chunks_exact(8).map(|chunk| f64::from_be_bytes(chunk.try_into().unwrap())).collect();
        if !components.iter().all(|value| value.is_finite()) || components.iter().all(|value| *value == 0.0) {
            return Err(corrupt("Vector components are invalid"));
        }
        Ok(components)
    };
    let check_cancelled = || {
        if probe.as_ref().is_some_and(|probe| probe.cancellation.is_cancelled()) { Err(cancelled()) } else { Ok(()) }
    };
    let matches = |version: Version| probe.as_ref().is_none_or(|probe| version.meets(probe.bounds));
    let bytes_per_vector = dimensions.saturating_mul(size_of::<f64>());
    cow_tree::visit(pages, root, Vec::new()..vec![MEMBER], &|_| true, memory, |row| {
        check_cancelled()?;
        let (&family, rest) = row.key.split_first().ok_or_else(|| corrupt("Empty vector key"))?;
        if family != DIRECTORY || rest.len() != 4 || cluster_index(rest)? != loaded.clusters.len()
            || loaded.clusters.len() >= MAX_CLUSTERS || row.value.len() < 8
        {
            return Err(corrupt("Vector directory rows are malformed or out of order"));
        }
        let radius = f64::from_be_bytes(row.value[..8].try_into().unwrap());
        if !(radius.is_finite() && radius >= 0.0) {
            return Err(corrupt("Vector cluster radius is invalid"));
        }
        charge.grow_to(charge.bytes().saturating_add(bytes_per_vector + 2 * size_of::<Cluster>()))?;
        loaded.clusters.push(Cluster { centroid: components(&row.value[8..])?, radius, members: Vec::new() });
        Ok(true)
    }).await?;

    let cluster_count = loaded.clusters.len();
    charge.grow_to(charge.bytes().saturating_add(cluster_count.saturating_mul(3 * size_of::<usize>())))?;
    let nprobe = probe_count(cluster_count, probe.as_ref().map_or(1.0, |probe| probe.recall));
    let selected = probe.as_ref().filter(|_| nprobe < cluster_count)
        .map(|probe| select_probes(&loaded.clusters, probe.components, nprobe));
    let mut member_row = |row: Row| {
        check_cancelled()?;
        let rest = &row.key[1..];
        let cluster = cluster_index(rest)?;
        let version = Version::decode(&rest[4..])?;
        let target = loaded.clusters.get_mut(cluster).ok_or_else(|| corrupt("Vector member names no cluster"))?;
        if matches(version) {
            // Covers retained components, geometric vector growth and the emission heap.
            charge.grow_to(charge.bytes().saturating_add(bytes_per_vector + 128))?;
            target.members.push((version, components(&row.value)?));
        }
        Ok(true)
    };
    if nprobe == cluster_count {
        cow_tree::visit(pages, root, vec![MEMBER]..vec![NULL], &|_| true, memory, member_row).await?;
    } else if let Some(selected) = selected {
        for cluster in selected {
            let member_key = |index: usize| {
                let mut key = vec![MEMBER];
                key.extend_from_slice(&(index as u32).to_be_bytes());
                key
            };
            cow_tree::visit(pages, root, member_key(cluster)..member_key(cluster + 1), &|_| true, memory, &mut member_row).await?;
        }
    }

    cow_tree::visit(pages, root, vec![NULL]..vec![FAMILIES_END], &|_| true, memory, |row| {
        check_cancelled()?;
        let version = Version::decode(&row.key[1..])?;
        if matches(version) {
            charge.grow_to(charge.bytes().saturating_add(2 * size_of::<Version>()))?;
            loaded.nulls.push(version);
        }
        Ok(true)
    }).await?;
    Ok(loaded)
}

fn cluster_index(rest: &[u8]) -> Result<usize> {
    let bytes = rest.get(..4).ok_or_else(|| corrupt("Vector key lacks its cluster"))?;
    Ok(u32::from_be_bytes(bytes.try_into().unwrap()) as usize)
}

fn probe_count(clusters: usize, recall: f64) -> usize {
    (clusters as f64 * recall).ceil() as usize
}

/// Select by cluster lower bound and read the selected ranges in on-disk order.
fn select_probes(clusters: &[Cluster], probe: &[f64], nprobe: usize) -> Vec<usize> {
    let probe = unit(probe);
    let mut ranks: Vec<_> = clusters.iter().enumerate()
        .map(|(index, cluster)| (TotalF64::new(lower_bound(&probe, cluster)), index))
        .collect();
    ranks.sort_unstable();
    let mut selected: Vec<_> = ranks.into_iter().take(nprobe).map(|(_, index)| index).collect();
    selected.sort_unstable();
    selected
}

fn lower_bound(probe: &[f64], cluster: &Cluster) -> f64 {
    let reach = (angle(probe, &cluster.centroid) - cluster.radius).max(0.0);
    1.0 - reach.cos() - RADIUS_SLACK
}

struct Pending {
    lower_bound: TotalF64,
    members: Vec<(Iid, Vec<f64>)>,
}

/// The bound-ordered `(iid, bound)` stream of one partition under ascending `cosine_distance`: clusters open in order
/// of their lower bound, and a computed row is emitted only once every unopened cluster's bound exceeds it.
pub struct Emission {
    probe: Vec<f64>,
    direction: Direction,
    pending: VecDeque<Pending>,
    ready: BinaryHeap<Reverse<(TotalF64, Iid)>>,
    nulls: std::vec::IntoIter<Iid>,
    nulls_done: bool,
    failed: bool,
    _reservations: Vec<Arc<MemoryReservation>>,
}

impl Emission {
    /// `clusters` are the loaded clusters already filtered to the read's bounds; `computed` are members to rank at
    /// once (live rows); `nulls` are the iids whose distance is null.
    pub fn new(
        probe: Vec<f64>,
        direction: Direction,
        clusters: Vec<Cluster>,
        computed: Vec<(Iid, Vec<f64>)>,
        nulls: BTreeSet<Iid>,
        reservations: Vec<Arc<MemoryReservation>>,
    ) -> Result<Self> {
        let probe_unit = unit(&probe);
        let mut pending: Vec<Pending> = clusters.into_iter().filter(|cluster| !cluster.members.is_empty()).map(|cluster| {
            Pending {
                lower_bound: TotalF64::new(lower_bound(&probe_unit, &cluster)),
                members: cluster.members.into_iter().map(|(version, values)| (version.iid, values)).collect(),
            }
        }).collect();
        pending.sort_by_key(|cluster| cluster.lower_bound);
        let mut ready = BinaryHeap::with_capacity(computed.len());
        for (iid, values) in &computed {
            ready.push(Reverse((TotalF64::new(cosine_distance(values, &probe)?), *iid)));
        }
        Ok(Self {
            probe,
            direction,
            pending: pending.into(),
            ready,
            nulls: nulls.into_iter().collect::<Vec<_>>().into_iter(),
            nulls_done: false,
            failed: false,
            _reservations: reservations,
        })
    }

    fn null_entry(&mut self) -> Option<OrderedEntry> {
        let iid = self.nulls.next()?;
        Some(OrderedEntry { iid, bound: OrderBound::new(OrderKey::Null, Some(iid), self.direction) })
    }

    fn value_entry(&mut self) -> Option<Result<OrderedEntry>> {
        loop {
            let open = match (self.ready.peek(), self.pending.front()) {
                (_, None) => false,
                (None, Some(_)) => true,
                (Some(Reverse((distance, _))), Some(cluster)) => cluster.lower_bound <= *distance,
            };
            if !open {
                break;
            }
            let cluster = self.pending.pop_front().expect("an unopened cluster is pending");
            for (iid, values) in cluster.members {
                match cosine_distance(&values, &self.probe) {
                    Ok(distance) => self.ready.push(Reverse((TotalF64::new(distance), iid))),
                    Err(error) => return Some(Err(error)),
                }
            }
        }
        let Reverse((distance, iid)) = self.ready.pop()?;
        Some(Ok(OrderedEntry { iid, bound: OrderBound::new(OrderKey::Float(distance), Some(iid), self.direction) }))
    }
}

impl Iterator for Emission {
    type Item = Result<OrderedEntry>;

    fn next(&mut self) -> Option<Result<OrderedEntry>> {
        if self.failed {
            return None;
        }
        if self.direction.nulls_first && !self.nulls_done {
            if let Some(entry) = self.null_entry() {
                return Some(Ok(entry));
            }
            self.nulls_done = true;
        }
        match self.value_entry() {
            Some(Err(error)) => {
                self.failed = true;
                Some(Err(error))
            }
            Some(entry) => Some(entry),
            None => self.null_entry().map(Ok),
        }
    }
}

fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::CANCELLED, "Vector build cancelled")
}

pub fn corrupt(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_FILE, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::{batch::owned_event_batch, event::{StoredEvent, StoredOperation}};
    use rtdb_value::{ordered::StructFields, time::Interval, timestamp::Timestamp};

    fn put(iid: u8, embedding: Value) -> StoredEvent {
        let mut fields = StructFields::new();
        fields.insert("_id".to_owned(), Value::I64(i64::from(iid)));
        fields.insert("embedding".to_owned(), embedding);
        StoredEvent {
            position: None,
            origin: None,
            entity_key: None,
            iid: Iid([iid; 16]),
            system_from: Timestamp(10 + i64::from(iid)),
            commit_position: 0,
            valid_time: Interval::new(Timestamp(0), Timestamp::MAX).unwrap(),
            operation: StoredOperation::Put(fields),
            recency: None,
        }
    }

    fn vector(values: &[f64]) -> Value {
        Value::List(values.iter().map(|value| Value::F64(*value)).collect::<Vec<_>>().into())
    }

    #[test]
    fn the_reader_ranks_and_classifies_with_the_row_kernel() {
        assert_eq!(cosine_distance(&[1.0, 0.0], &[1.0, 0.0]).unwrap(), 0.0);
        assert_eq!(cosine_distance(&[0.0, 2.0], &[3.0, 0.0]).unwrap(), 1.0);
        assert_eq!(cosine_distance(&[-1.0, 0.0], &[4.0, 0.0]).unwrap(), 2.0);
        assert_eq!(classify(&Value::Null, 2), Cell::Null);
        assert_eq!(classify(&vector(&[0.0, 0.0]), 2), Cell::Refused);
        assert_eq!(classify(&vector(&[1.0, 2.0, 3.0]), 2), Cell::Refused);
        assert_eq!(classify(&vector(&[1.0, f64::NAN]), 2), Cell::Refused);
        assert_eq!(classify(&vector(&[1.0, 2.0]), 2), Cell::Vector(vec![1.0, 2.0]));
    }

    #[test]
    fn receipts_round_trip_and_refuse_other_formats() {
        let receipt = VectorReceipt { root: None, spec_digest: [7; 32], dimensions: 3, refused: 2 };
        assert_eq!(VectorReceipt::decode(&receipt.encode()).unwrap(), receipt);
        let mut legacy = receipt.encode();
        legacy[8..12].copy_from_slice(&2u32.to_be_bytes());
        assert!(VectorReceipt::decode(&legacy).is_err());
        assert!(VectorReceipt::decode(b"RTDBVEC2").is_err());
    }

    #[test]
    fn a_built_owner_streams_every_row_in_exact_distance_order_with_nulls_last() {
        let memory = MemoryBudget::new(64 << 20);
        let table = TableRef::new("public", "items");
        let mut events = Vec::new();
        for iid in 1..=40u8 {
            let theta = f64::from(iid) * 0.15;
            events.push(put(iid, vector(&[theta.cos(), theta.sin(), 0.25])));
        }
        events.push(put(41, Value::Null));
        events.push(put(42, vector(&[0.0, 0.0, 0.0])));
        let batch = owned_event_batch(&events, None, false, &memory).unwrap();
        let (bytes, receipt) = futures::executor::block_on(build(
            &table, "embedding", &[1], 3, &[(0, batch)], &memory, &rtdb_fold_persisted::derived::CancelFlag::new(),
        ))
        .unwrap();
        assert_eq!(receipt.refused, 1);
        assert_eq!(receipt.spec_digest, spec_digest(&table, "embedding", &[1]));

        let pages = PackedPageStore::from_bytes(bytes);
        let loaded = futures::executor::block_on(load(&pages, receipt.root.as_ref().unwrap(), 3, None, &memory)).unwrap();
        assert_eq!(loaded.nulls.iter().map(|version| version.iid).collect::<Vec<_>>(), [Iid([41; 16])]);
        let probe = vec![1.0, 0.1, 0.25];
        let mut expected: Vec<(TotalF64, Iid)> = loaded.clusters.iter()
            .flat_map(|cluster| cluster.members.iter().map(|(version, values)| (TotalF64::new(cosine_distance(values, &probe).unwrap()), version.iid)))
            .collect();
        expected.sort();
        let emission = Emission::new(
            probe,
            Direction::ASC_NULLS_LAST,
            loaded.clusters,
            Vec::new(),
            loaded.nulls.iter().map(|version| version.iid).collect(),
            Vec::new(),
        )
        .unwrap();
        let emitted: Vec<OrderedEntry> = emission.collect::<Result<_>>().unwrap();
        assert_eq!(emitted.len(), 41);
        let (values, nulls) = emitted.split_at(40);
        assert_eq!(values.iter().map(|entry| entry.iid).collect::<Vec<_>>(), expected.iter().map(|(_, iid)| *iid).collect::<Vec<_>>());
        for (entry, (distance, _)) in values.iter().zip(&expected) {
            assert_eq!(entry.bound.key(), &OrderKey::Float(*distance));
        }
        assert_eq!(nulls[0].iid, Iid([41; 16]));
        assert_eq!(nulls[0].bound.key(), &OrderKey::Null);
    }

    #[test]
    fn recall_limits_member_ranges_and_exact_mode_keeps_every_cluster() {
        let memory = MemoryBudget::new(1 << 20);
        let pages = PackedPageStore::default();
        let mut edits = Vec::new();
        for (cluster, component) in [(0u32, -1.0f64), (1, 1.0)] {
            let mut key = vec![DIRECTORY];
            key.extend_from_slice(&cluster.to_be_bytes());
            let mut value = 0.0f64.to_be_bytes().to_vec();
            value.extend_from_slice(&component.to_be_bytes());
            edits.push(Edit::Put(Row { key, value }));
            let mut key = vec![MEMBER];
            key.extend_from_slice(&cluster.to_be_bytes());
            Version {
                iid: Iid([cluster as u8; 16]), system_from: 0, valid_from: 0, valid_to: 1,
            }.encode(&mut key);
            edits.push(Edit::Put(Row { key, value: component.to_be_bytes().to_vec() }));
        }
        edits.sort_by(|left, right| edit_key(left).cmp(edit_key(right)));
        let root = futures::executor::block_on(cow_tree::apply(&pages, None, edits, &NoSummary, &memory)).unwrap().unwrap();
        let cancellation = rtdb_fold_persisted::derived::CancelFlag::new();
        let read = |recall| {
            let probe = Probe { components: &[1.0], recall, bounds: TemporalBounds::default(), cancellation: &cancellation };
            let loaded = futures::executor::block_on(load(&pages, &root, 1, Some(probe), &memory)).unwrap();
            loaded.clusters.into_iter().map(|cluster| cluster.members.len()).collect::<Vec<_>>()
        };
        assert_eq!(read(0.5), [0, 1]);
        assert_eq!(read(1.0), [1, 1]);
    }

    #[test]
    fn many_rows_train_several_clusters_and_a_corrupt_member_is_refused() {
        let memory = MemoryBudget::new(64 << 20);
        let members: Vec<Member> = (0..1000u32).map(|index| {
            let theta = f64::from(index) * 0.01;
            let components = vec![theta.cos(), theta.sin()];
            let mut iid = [0u8; 16];
            iid[..4].copy_from_slice(&index.to_be_bytes());
            Member { version: Version { iid: Iid(iid), system_from: 0, valid_from: 0, valid_to: 1 }, unit: unit(&components), components }
        }).collect();
        let cancel = rtdb_fold_persisted::derived::CancelFlag::new();
        let first = train(&members, 2, &cancel).unwrap();
        let second = train(&members, 2, &cancel).unwrap();
        assert_eq!(first.0.len(), cluster_count(1000));
        assert_eq!(first.1, second.1);
        assert!(first.1.iter().any(|cluster| *cluster != 0));

        let page = |key: Vec<u8>, value: Vec<u8>| Edit::Put(Row { key, value });
        let packed = PackedPageStore::default();
        let mut key = vec![MEMBER];
        key.extend_from_slice(&0u32.to_be_bytes());
        Version { iid: Iid([1; 16]), system_from: 0, valid_from: 0, valid_to: 1 }.encode(&mut key);
        let root = futures::executor::block_on(cow_tree::apply(&packed, None, vec![page(key, vec![0; 16])], &NoSummary, &memory))
            .unwrap()
            .unwrap();
        let pages = PackedPageStore::from_bytes(packed.into_bytes());
        let refused = futures::executor::block_on(load(&pages, &root, 2, None, &memory)).err().unwrap();
        assert_eq!(refused.kind, Kind::Fault(FaultKind::CorruptObject));
    }
}
