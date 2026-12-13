//! The rebuildable fold a home Mark commits to (R79 §3.1): what the placement map keeps beside its ranges so that the
//! [`MarkFold`] at a Mark is a function of home's log prefix (CR6), recomputed by every replay of that log and refused
//! where a Mark's digest differs (`rtdb.shard/fold-mismatch`).
//!
//! It keeps:
//! - the placement trail: every trail leaf's hash, in order, and the leaves themselves (pruned below the history floor,
//!   [`ShardPlacement::prune_mark_fold`]); a leaf per roster-changing home record (`Place`, failover and merge
//!   included, `Stream`, `ShardLossDeclared`, `ShardSuccession`, `Restored`) and per change of the placed tables;
//! - the tenure table (V9′): a row per home epoch, opened by the first Mark of a new epoch, continued by a same-seat
//!   resume under the same epoch, closed at the lease the tenure's last Mark held; a Mark of an older epoch than the
//!   newest row is a zombie home's, and refused;
//! - per owner the version its epoch began at, and a merged giver's fence at its final version;
//! - the owner segment index (S1), keyed `(shard, epoch, base_lsn)` (lane r79-a2 folds `OwnerSegment` records into it
//!   through [`MarkFoldState::register_segment`]);
//! - the placed tables, the incarnation, the undone intervals, the declared-loss bound and `placed_from`.
//!
//! A database never placed keeps none of it, and its snapshot encodes no byte of it (CR8).

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, OnceLock}};

use imbl::{OrdMap, Vector};

use rtdb_history::mark_fold::{
    FoldLeaf, Incarnation, MarkFold, OwnerRow, PlacementLeaf, Restoring, OWNER_SEGMENT_BYTES, OWNER_SEGMENT_DOMAIN, TableLeaf, TenureRow, TrailKind, TrailLeaf,
    UndoneLeaf, tree_of,
};
use rtdb_history::merkle::{Hash, MerkleTree, Peaks, RangeProof, TreeRoot};
use rtdb_value::error::{Anomaly, Result};

use super::{FirstSplitCoverage, ShardPlacement, TOP};
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::cell::{CellMask, CellRange};

const STATE_VERSION: u8 = 5;

impl FirstSplitCoverage {
    fn put(&self, bytes: &mut Vec<u8>) {
        bytes.push(u8::from(self.home));
        put_u64(bytes, self.cells.runs().len() as u64);
        for range in self.cells.runs() {
            put_u64(bytes, range.start);
            put_u64(bytes, (range.end_wide() - 1) as u64);
        }
    }

    fn take(bytes: &mut &[u8]) -> Option<Self> {
        let home = take_present(bytes)?;
        let count = usize::try_from(take_u64(bytes)?).ok()?;
        if count > bytes.len() / 16 {
            return None;
        }
        let cells = (0..count).map(|_| {
            let start = take_u64(bytes)?;
            let last = take_u64(bytes)?;
            CellRange::new(start, last.checked_add(1)).ok()
        }).collect::<Option<Vec<_>>>()?;
        Some(Self { home, cells: CellMask::from_runs(cells).ok()? })
    }
}

fn take_present(bytes: &mut &[u8]) -> Option<bool> {
    match take::<1>(bytes)? {
        [0] => Some(false),
        [1] => Some(true),
        _ => None,
    }
}

/// The canonical leaves committed by a retained placement trail step.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrailOpening {
    pub placement: Vec<PlacementLeaf>,
    placement_tree: MerkleTree,
    pub tables: Vec<TableLeaf>,
    owners: OwnerRows,
}

impl TrailOpening {
    fn new(placement: Vec<PlacementLeaf>, tables: Vec<TableLeaf>, owners: OwnerRows) -> Self {
        let placement_tree = MerkleTree::of(&placement.iter().map(FoldLeaf::leaf).collect::<Vec<_>>());
        Self { placement, placement_tree, tables, owners }
    }

    pub fn prove_placement(&self, first: usize, count: usize) -> Option<RangeProof> {
        self.placement_tree.prove(first as u64, count as u64)
    }

    pub fn owner(&self, shard: u32) -> Option<(OwnerRow, RangeProof)> { self.owners.open(shard) }

    pub fn owners(&self) -> impl ExactSizeIterator<Item = &OwnerRow> { self.owners.rows.iter() }

    fn put(&self, bytes: &mut Vec<u8>) {
        put_list(bytes, self.placement.iter(), put_leaf);
        put_list(bytes, self.tables.iter(), put_leaf);
        put_list(bytes, self.owners(), put_leaf);
    }

    fn take(bytes: &mut &[u8]) -> Option<Self> {
        Some(Self::new(take_list(bytes)?, take_list(bytes)?, OwnerRows::of(take_list(bytes)?)))
    }

    fn matches(&self, leaf: &TrailLeaf) -> bool {
        self.placement_tree.tree_root() == leaf.placement && tree_of(&self.tables) == leaf.tables
            && self.owners.tree.tree_root() == leaf.owners
    }
}

/// Canonical owner-segment leaf bytes retained by the checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SegmentLeaf(pub(super) [u8; OWNER_SEGMENT_BYTES]);

impl SegmentLeaf {
    pub(super) fn key(&self) -> (u32, u64, u64) {
        (u32::from_be_bytes(self.0[..4].try_into().expect("segment shard prefix width")),
         u64::from_be_bytes(self.0[4..12].try_into().expect("segment epoch prefix width")),
         u64::from_be_bytes(self.0[12..20].try_into().expect("segment base prefix width")))
    }

    fn owner_epoch(&self) -> (u32, u64) {
        let (shard, epoch, _) = self.key();
        (shard, epoch)
    }
}

impl FoldLeaf for SegmentLeaf {
    const DOMAIN: &'static [u8] = OWNER_SEGMENT_DOMAIN;

    fn encode(&self) -> Vec<u8> { self.0.to_vec() }

    fn decode(bytes: &[u8]) -> Option<Self> { Some(Self(bytes.try_into().ok()?)) }
}

/// The opening of the newest accepted home Mark, fixed at that Mark even if more records have since folded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkOpening {
    pub fold: MarkFold,
    owners: OwnerRows,
    segments: Arc<Vec<SegmentLeaf>>,
    pub tenures: Arc<Vec<TenureRow>>,
    pub undone: Arc<Vec<UndoneLeaf>>,
}

impl MarkOpening {
    pub fn owners(&self) -> impl ExactSizeIterator<Item = &OwnerRow> { self.owners.rows.iter() }

    pub fn owner(&self, shard: u32) -> Option<(OwnerRow, RangeProof)> { self.owners.open(shard) }

    pub fn segment_leaves(&self) -> impl ExactSizeIterator<Item = &[u8; OWNER_SEGMENT_BYTES]> {
        self.segments.iter().map(|leaf| &leaf.0)
    }

    fn put(&self, bytes: &mut Vec<u8>) {
        put_leaf_bytes(bytes, &self.fold.encode());
        put_list(bytes, self.owners(), put_leaf);
        put_list(bytes, self.segments.iter(), put_leaf);
        put_list(bytes, self.tenures.iter(), put_leaf);
        put_list(bytes, self.undone.iter(), put_leaf);
    }

    fn take(bytes: &mut &[u8]) -> Option<Self> {
        let fold = MarkFold::decode(take_leaf_bytes(bytes)?)?;
        let owners = OwnerRows::of(take_list(bytes)?);
        let segments = take_list(bytes)?;
        let tenures = take_list(bytes)?;
        let undone = take_list(bytes)?;
        if owners.tree.tree_root() != fold.owners || tree_of(&segments) != fold.segments
            || tree_of(&tenures) != fold.tenures || tree_of(&undone) != fold.undone
        {
            return None;
        }
        Some(Self { fold, owners, segments: Arc::new(segments), tenures: Arc::new(tenures), undone: Arc::new(undone) })
    }
}

/// The position of each owner row and the RFC 6962 tree in that order.
#[derive(Clone, Debug, Default)]
pub(super) struct OwnerRows {
    positions: OrdMap<u32, usize>,
    rows: Vector<OwnerRow>,
    tree: MerkleTree,
}

impl OwnerRows {
    fn of(rows: Vec<OwnerRow>) -> Self {
        let positions = rows.iter().enumerate().map(|(index, row)| (row.shard, index)).collect();
        let tree = MerkleTree::of(&rows.iter().map(FoldLeaf::leaf).collect::<Vec<_>>());
        Self { positions, rows: rows.into_iter().collect(), tree }
    }

    fn open(&self, shard: u32) -> Option<(OwnerRow, RangeProof)> {
        let index = *self.positions.get(&shard)?;
        Some((self.rows[index], self.tree.prove(index as u64, 1)?))
    }

    fn set_grant(&mut self, shard: u32, last_grant: u64) {
        let Some(&index) = self.positions.get(&shard) else { return };
        let row = OwnerRow { last_grant, ..self.rows[index] };
        self.replace(index, row);
    }

    fn replace(&mut self, index: usize, row: OwnerRow) {
        if self.rows[index] != row {
            self.rows.set(index, row);
            self.tree.edit(index as u64, row.leaf());
        }
    }

    fn append(&mut self, row: OwnerRow) {
        let index = self.rows.len();
        self.positions.insert(row.shard, index);
        self.rows.push_back(row);
        self.tree.edit(index as u64, row.leaf());
    }
}

impl PartialEq for OwnerRows {
    fn eq(&self, other: &Self) -> bool { self.rows == other.rows }
}

impl Eq for OwnerRows {}

/// Derived from the placement snapshot and dropped when a structural owner field changes.
#[derive(Clone, Debug, Default)]
pub(super) struct OwnerIndex(Arc<OnceLock<OwnerRows>>);

impl PartialEq for OwnerIndex {
    fn eq(&self, _: &Self) -> bool { true }
}

impl Eq for OwnerIndex {}

/// A fold list and the commitment computed when its source changes.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FoldRows<L> {
    rows: Arc<Vec<L>>,
    root: TreeRoot,
}

impl<L: FoldLeaf> FoldRows<L> {
    fn new(rows: Vec<L>) -> Self {
        let root = tree_of(&rows);
        Self { rows: Arc::new(rows), root }
    }
}

impl<L> Default for FoldRows<L> {
    fn default() -> Self { Self { rows: Arc::default(), root: TreeRoot::empty() } }
}

/// The fold state the placement map carries (module docs).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MarkFoldState {
    /// Every trail leaf's hash, in trail order, pruned leaves included: the trail's peaks and every proof's boundary
    /// hashes are computed from them.
    trail_hashes: Arc<Vec<Hash>>,
    trail_peaks: Peaks,
    /// The trail leaves at or above the history floor, by their index in the trail.
    trail: Arc<BTreeMap<u64, TrailLeaf>>,
    openings: Arc<BTreeMap<u64, Arc<TrailOpening>>>,
    judge: Option<std::sync::Arc<MarkOpening>>,
    first_judge: Option<std::sync::Arc<MarkFold>>,
    /// The R96 floor for the enclosing placement's Mark version.
    pub(super) time_floor: Option<i64>,
    /// The cells whose first-split registrations are durable (R87 §8(b)).
    pub(super) first_split_coverage: Arc<FirstSplitCoverage>,
    tenures: FoldRows<TenureRow>,
    /// The version each placed shard's current epoch began at, by shard number.
    epoch_from: OrdMap<u32, u64>,
    /// A merged giver's fence at its final version (R79 §3.1), by shard number.
    merge_fences: OrdMap<u32, u64>,
    segments: FoldRows<SegmentLeaf>,
    tables: Arc<BTreeSet<u32>>,
    table_root: TreeRoot,
    incarnation: Incarnation,
    undone: FoldRows<UndoneLeaf>,
    restoring: Option<Restoring>,
    placed_from: u64,
    /// The database's own id, which home's owner row names (R79 §3.1): set by the head that folds the first `Place`.
    home: [u8; 16],
}

impl MarkFoldState {
    pub fn is_empty(&self) -> bool { *self == Self::default() }

    /// The owner segment index (S1, S2): `entry` registers its segment from `entry.base_lsn` under `(shard, epoch)`, and
    /// supersedes every entry of the same `(shard, epoch)` at or above its base, so a retried roll leaves exactly one
    /// segment per log range.
    fn register_segment(&mut self, entry: SegmentLeaf) {
        let held = &self.segments.rows;
        let first = held.partition_point(|segment| segment.key() < entry.key());
        let end = held.partition_point(|segment| segment.owner_epoch() <= entry.owner_epoch());
        if end == first + 1 && held[first] == entry {
            return;
        }
        let rows = held[..first].iter().copied().chain([entry]).chain(held[end..].iter().copied());
        self.segments = FoldRows::new(rows.collect());
    }

    /// The owner segment index, in index order.
    fn segments(&self) -> impl Iterator<Item = &SegmentLeaf> { self.segments.rows.iter() }

    /// The trail leaves still held, by index.
    pub fn trail(&self) -> &BTreeMap<u64, TrailLeaf> { &self.trail }

    /// Every trail leaf's hash, in order.
    pub fn trail_hashes(&self) -> &[Hash] { &self.trail_hashes }

    pub fn trail_opening(&self, index: u64) -> Option<&TrailOpening> { self.openings.get(&index).map(std::sync::Arc::as_ref) }

    pub fn first_judge(&self) -> Option<&MarkFold> { self.first_judge.as_deref() }

    pub fn judge(&self) -> Option<&MarkOpening> { self.judge.as_deref() }

    pub fn tenures(&self) -> &[TenureRow] { &self.tenures.rows }

    pub fn placed_tables(&self) -> &BTreeSet<u32> { &self.tables }

    pub fn incarnation(&self) -> Incarnation { self.incarnation }

    pub fn undone(&self) -> &[UndoneLeaf] { &self.undone.rows }

    pub fn restoring(&self) -> Option<Restoring> { self.restoring }

    pub fn placed_from(&self) -> u64 { self.placed_from }

    /// The closed canonical encoding the placement snapshot carries (`PlacedHeadSnapshot.mark_fold`).
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = vec![STATE_VERSION];
        put_u64(&mut bytes, self.trail_hashes.len() as u64);
        for hash in self.trail_hashes.iter() {
            bytes.extend(hash);
        }
        put_list(&mut bytes, self.trail.iter(), |bytes, (&index, leaf)| {
            put_u64(bytes, index);
            put_leaf(bytes, leaf);
        });
        put_list(&mut bytes, self.tenures.rows.iter(), put_leaf);
        put_list(&mut bytes, self.epoch_from.iter(), |bytes, (&shard, &from)| {
            bytes.extend(shard.to_be_bytes());
            put_u64(bytes, from);
        });
        put_list(&mut bytes, self.merge_fences.iter(), |bytes, (&shard, &through)| {
            bytes.extend(shard.to_be_bytes());
            put_u64(bytes, through);
        });
        put_list(&mut bytes, self.segments.rows.iter(), put_leaf);
        put_list(&mut bytes, self.tables.iter(), |bytes, &oid| bytes.extend(oid.to_be_bytes()));
        put_u64(&mut bytes, self.incarnation.marker_lsn);
        put_u64(&mut bytes, self.incarnation.cap_version);
        put_u64(&mut bytes, self.incarnation.marker_version);
        put_list(&mut bytes, self.undone.rows.iter(), put_leaf);
        match self.restoring {
            None => bytes.push(0),
            Some(Restoring { c0, declared_at }) => {
                bytes.push(1);
                put_u64(&mut bytes, c0);
                put_u64(&mut bytes, declared_at);
            }
        }
        put_u64(&mut bytes, self.placed_from);
        bytes.extend(self.home);
        put_list(&mut bytes, self.openings.iter(), |bytes, (&index, opening)| {
            put_u64(bytes, index);
            opening.put(bytes);
        });
        bytes.push(u8::from(self.judge.is_some()));
        if let Some(judge) = &self.judge {
            judge.put(&mut bytes);
        }
        bytes.push(u8::from(self.time_floor.is_some()));
        if let Some(time_floor) = self.time_floor {
            bytes.extend(time_floor.to_be_bytes());
        }
        self.first_split_coverage.put(&mut bytes);
        bytes.push(u8::from(self.first_judge.is_some()));
        if let Some(first) = &self.first_judge {
            put_leaf_bytes(&mut bytes, &first.encode());
        }
        bytes
    }

    /// Decodes [`Self::encode`]'s bytes, refusing any other.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = bytes;
        if take::<1>(&mut cursor)? != [STATE_VERSION] {
            return None;
        }
        let hashes = take_u64(&mut cursor)?;
        let trail_hashes = (0..hashes).map(|_| take::<32>(&mut cursor)).collect::<Option<Vec<_>>>()?;
        let mut trail = BTreeMap::new();
        for _ in 0..take_u64(&mut cursor)? {
            let index = take_u64(&mut cursor)?;
            let leaf: TrailLeaf = take_leaf(&mut cursor)?;
            if index >= hashes || trail_hashes[index as usize] != leaf.leaf() || trail.insert(index, leaf).is_some() {
                return None;
            }
        }
        let tenures = (0..take_u64(&mut cursor)?).map(|_| take_leaf(&mut cursor)).collect::<Option<Vec<TenureRow>>>()?;
        let mut epoch_from = OrdMap::new();
        for _ in 0..take_u64(&mut cursor)? {
            let shard = u32::from_be_bytes(take(&mut cursor)?);
            epoch_from.insert(shard, take_u64(&mut cursor)?);
        }
        let mut merge_fences = OrdMap::new();
        for _ in 0..take_u64(&mut cursor)? {
            let shard = u32::from_be_bytes(take(&mut cursor)?);
            merge_fences.insert(shard, take_u64(&mut cursor)?);
        }
        let mut segments = BTreeMap::new();
        for _ in 0..take_u64(&mut cursor)? {
            let entry: SegmentLeaf = take_leaf(&mut cursor)?;
            segments.insert(entry.key(), entry);
        }
        let mut tables = BTreeSet::new();
        for _ in 0..take_u64(&mut cursor)? {
            tables.insert(u32::from_be_bytes(take(&mut cursor)?));
        }
        let incarnation = Incarnation {
            marker_lsn: take_u64(&mut cursor)?, cap_version: take_u64(&mut cursor)?, marker_version: take_u64(&mut cursor)?,
        };
        let undone = (0..take_u64(&mut cursor)?).map(|_| take_leaf(&mut cursor)).collect::<Option<Vec<UndoneLeaf>>>()?;
        let restoring = match take::<1>(&mut cursor)? {
            [0] => None,
            [1] => Some(Restoring { c0: take_u64(&mut cursor)?, declared_at: take_u64(&mut cursor)? }),
            _ => return None,
        };
        let placed_from = take_u64(&mut cursor)?;
        let home = take::<16>(&mut cursor)?;
        let mut openings = BTreeMap::new();
        for _ in 0..take_u64(&mut cursor)? {
            let index = take_u64(&mut cursor)?;
            let opening = TrailOpening::take(&mut cursor)?;
            if !opening.matches(trail.get(&index)?) || openings.insert(index, std::sync::Arc::new(opening)).is_some() {
                return None;
            }
        }
        let judge = match take::<1>(&mut cursor)? {
            [0] => None,
            [1] => Some(std::sync::Arc::new(MarkOpening::take(&mut cursor)?)),
            _ => return None,
        };
        let time_floor = if take_present(&mut cursor)? {
            Some(i64::from_be_bytes(take(&mut cursor)?))
        } else {
            None
        };
        let first_split_coverage = FirstSplitCoverage::take(&mut cursor)?;
        let first_judge = if take_present(&mut cursor)? {
            let first = MarkFold::decode(take_leaf_bytes(&mut cursor)?)?;
            if first.placed_from != placed_from || placed_from == 0 || first.w < placed_from
                || judge.as_ref().is_none_or(|latest| first.w > latest.fold.w)
            {
                return None;
            }
            Some(std::sync::Arc::new(first))
        } else {
            None
        };
        let trail_peaks = Peaks::of(&trail_hashes);
        let table_root = table_root(&tables);
        cursor.is_empty().then_some(Self {
            trail_hashes: Arc::new(trail_hashes), trail_peaks, trail: Arc::new(trail), openings: Arc::new(openings),
            judge, first_judge, time_floor, first_split_coverage: Arc::new(first_split_coverage), tenures: FoldRows::new(tenures), epoch_from, merge_fences,
            segments: FoldRows::new(segments.into_values().collect()), tables: Arc::new(tables), table_root, incarnation,
            undone: FoldRows::new(undone), restoring, placed_from, home,
        })
    }
}

impl ShardPlacement {
    /// The fold state this map carries (R79 §3.1).
    pub fn mark_fold_state(&self) -> &MarkFoldState { &self.mark_fold }

    /// The canonical placement tiling of `[0, 2^64)` (R79 §3.3): the map's ranges in cell order, home's cells explicit
    /// leaves of shard 0, so no gap needs interpretation.
    pub fn placement_leaves(&self) -> Vec<PlacementLeaf> {
        let mut leaves = Vec::new();
        let mut reached: u128 = 0;
        let leaf = |start: u128, end: u128, shard: u32| PlacementLeaf {
            start: start as u64, end: (end < TOP).then_some(end as u64), shard,
        };
        for (&start, &(end, shard)) in self.ranges.iter() {
            if u128::from(start) > reached {
                leaves.push(leaf(reached, u128::from(start), ShardId::HOME.0));
            }
            leaves.push(leaf(u128::from(start), end, shard));
            reached = end;
        }
        if reached < TOP {
            leaves.push(leaf(reached, TOP, ShardId::HOME.0));
        }
        leaves
    }

    /// The current owner rows (R79 §3.1), by shard, home's first: home's row is shard 0 naming the database's own id
    /// ([`ShardPlacement::with_home_database`]), epoch 0 and no fence; every other placed shard's row names its
    /// own database (all-zero while none holds its stream), its epoch, the version that epoch began at, the version it is
    /// fenced through (a failover's or succession's fence, or a merged giver's final version) and its last grant.
    pub fn owner_rows(&self) -> Vec<OwnerRow> { self.owner_index().rows.iter().copied().collect() }

    fn owner_index(&self) -> &OwnerRows {
        self.owner_index.0.get_or_init(|| OwnerRows::of(self.build_owner_rows()))
    }

    pub(super) fn invalidate_owner_index(&mut self) {
        self.owner_index = OwnerIndex::default();
    }

    pub(super) fn prepare_owner_index(&self) { self.owner_index(); }

    pub(super) fn refresh_owner(&mut self, shard: u32) {
        let Some(rows) = self.owner_index.0.get() else { return };
        let Some(row) = self.build_owner_row(shard) else { return };
        let mut rows = rows.clone();
        if let Some(&index) = rows.positions.get(&shard) {
            rows.replace(index, row);
        } else if rows.rows.back().is_none_or(|last| last.shard < shard) {
            rows.append(row);
        } else {
            rows = OwnerRows::of(self.build_owner_rows());
        }
        self.owner_index = OwnerIndex(Arc::new(OnceLock::from(rows)));
    }

    pub(super) fn fold_owner_grants(&mut self, listing: super::GrantBounds<'_>) {
        let Some(previous) = self.owner_index.0.get() else { return };
        let mut rows = previous.clone();
        if matches!(listing, super::GrantBounds::Full(_)) {
            for row in &previous.rows {
                rows.set_grant(row.shard, self.last_grants.get(&row.shard).copied().unwrap_or(0));
            }
        } else {
            for grant in listing.bounds() {
                rows.set_grant(grant.shard.0, self.last_grant(grant.shard).unwrap_or(0));
            }
        }
        self.owner_index = OwnerIndex(Arc::new(OnceLock::from(rows)));
    }

    fn build_owner_rows(&self) -> Vec<OwnerRow> {
        let shards = BTreeSet::from_iter(self.epochs.keys().copied()
            .chain(self.mark_fold.merge_fences.keys().copied()).chain([ShardId::HOME.0]));
        shards.into_iter().filter_map(|shard| self.build_owner_row(shard)).collect()
    }

    fn build_owner_row(&self, shard: u32) -> Option<OwnerRow> {
        let version = self.last_grants.get(&shard).copied().unwrap_or(0);
        if shard == ShardId::HOME.0 {
            return Some(OwnerRow {
                shard, database: self.mark_fold.home, epoch: 0, epoch_from: 0, fenced_through: 0, last_grant: version,
            });
        }
        let epoch = self.epochs.get(&shard).copied();
        let merge_fence = self.mark_fold.merge_fences.get(&shard).copied();
        if epoch.is_none() && merge_fence.is_none() {
            return None;
        }
        Some(OwnerRow {
            shard,
            database: self.streams.get(&shard).map_or([0; 16], |stream| stream.database),
            epoch: epoch.unwrap_or(0),
            epoch_from: self.mark_fold.epoch_from.get(&shard).copied().unwrap_or(0),
            fenced_through: self.fences.get(&shard).copied().unwrap_or(0).max(merge_fence.unwrap_or(0)),
            last_grant: version,
        })
    }

    fn table_leaves(&self) -> Vec<TableLeaf> { table_leaves(&self.mark_fold.tables) }

    /// Appends the trail leaf of the roster-changing record of `kind` at version `at`: the tiling, the placed tables and
    /// the owner rows in force from it.
    pub(super) fn push_trail(&mut self, kind: TrailKind, at: u64) {
        let opening = TrailOpening::new(self.placement_leaves(), self.table_leaves(), self.owner_index().clone());
        let leaf = TrailLeaf {
            version: at, kind, placement: opening.placement_tree.tree_root(), tables: self.mark_fold.table_root,
            owners: opening.owners.tree.tree_root(),
        };
        let index = self.mark_fold.trail_hashes.len() as u64;
        let hash = leaf.leaf();
        Arc::make_mut(&mut self.mark_fold.trail_hashes).push(hash);
        self.mark_fold.trail_peaks.push(hash);
        Arc::make_mut(&mut self.mark_fold.trail).insert(index, leaf);
        Arc::make_mut(&mut self.mark_fold.openings).insert(index, Arc::new(opening));
    }

    /// Records that a `Place` at `at` set `shard`'s epoch to `epoch` (R79 §3.1): the version its epoch began at moves when
    /// the epoch does, and the database's first `Place` fixes `placed_from`.
    pub(super) fn placed_epoch(&mut self, shard: ShardId, previous: Option<u64>, epoch: u64, at: u64) {
        if self.mark_fold.placed_from == 0 {
            self.mark_fold.placed_from = at;
        }
        if shard != ShardId::HOME && previous != Some(epoch) {
            self.mark_fold.epoch_from.insert(shard.0, at);
            Arc::make_mut(&mut self.fence_intents).remove(&shard.0);
        }
    }

    /// R79 §3.1: a merge `Place` at `at` that empties `giver` fences it at its final version, the version below the merge.
    pub(super) fn merge_fence(&mut self, giver: ShardId, at: u64) {
        self.mark_fold.merge_fences.insert(giver.0, at.saturating_sub(1));
        if self.stream_of(giver).is_none() {
            Arc::make_mut(&mut self.fence_intents).remove(&giver.0);
        }
        self.refresh_owner(giver.0);
    }

    /// R79 §3.1, SHARD-v2 R60 L1: a declared loss at `at` with the bound `c0`; the lowest `c0` holds (L7).
    pub(super) fn declared_loss(&mut self, c0: u64, at: u64) {
        let c0 = self.mark_fold.restoring.map_or(c0, |held| held.c0.min(c0));
        let declared_at = self.mark_fold.restoring.map_or(at, |held| held.declared_at);
        self.mark_fold.restoring = Some(Restoring { c0, declared_at });
    }

    /// R79 §3.1, §6: the in-place restore whose marker is at version `marker`, its cut at `cap`: the versions
    /// `(cap, marker]` are undone, the incarnation moves to the marker, and a declared loss it ends is over. The marker's
    /// home log position is the incarnation's id; it is 0 here until the replay that folds the marker passes its position
    /// ([`ShardPlacement::restored_at_position`]).
    pub(in crate::history) fn restored_fold(&mut self, marker: u64, cap: u64) {
        if cap < marker {
            // The undone tree is ordered by cap (R79 §3.1), so a later restore to an earlier cut lands in its place.
            let leaf = UndoneLeaf { cap_version: cap, marker_version: marker };
            let mut rows = self.mark_fold.undone.rows.as_ref().clone();
            let at = rows.partition_point(|held| (held.cap_version, held.marker_version) < (cap, marker));
            rows.insert(at, leaf);
            self.mark_fold.undone = FoldRows::new(rows);
        }
        self.mark_fold.incarnation = Incarnation { marker_lsn: 0, cap_version: cap, marker_version: marker };
        self.mark_fold.restoring = None;
        self.push_trail(TrailKind::Restored, marker);
    }

    /// R79 §6: the home log position of the newest `Restored` marker, the incarnation's id, as the replay that folded the
    /// marker at version `marker` knows it.
    pub fn restored_at_position(&self, marker: u64, position: u64) -> Self {
        let mut next = self.clone();
        if next.mark_fold.incarnation.marker_version == marker && marker > 0 {
            next.mark_fold.incarnation.marker_lsn = position;
        }
        next
    }

    /// R79 §3.1: the placed tables changed to `oids` at version `at`, a trail leaf of its own once the database is placed.
    pub fn with_placed_tables(&self, oids: BTreeSet<u32>, at: u64) -> Self {
        if oids == *self.mark_fold.tables {
            return self.clone();
        }
        let mut next = self.clone();
        next.mark_fold.table_root = table_root(&oids);
        next.mark_fold.tables = Arc::new(oids);
        if next.mark_fold.placed_from > 0 {
            next.push_trail(TrailKind::Tables, at);
        }
        next
    }

    /// This map naming `database` as the database home's owner row stands for (R79 §3.1). The head that folds a `Place`
    /// sets it, so a database never placed holds none.
    pub fn with_home_database(&self, database: [u8; 16]) -> Self {
        let mut next = self.clone();
        if next.mark_fold.home != database {
            next.mark_fold.home = database;
            next.refresh_owner(ShardId::HOME.0);
        }
        next
    }

    /// The owner segment index entry a frame at log position `at` of `shard`'s database under `epoch` lies in (R79 §3.2, S1):
    /// the entry at or below `at`, which the next entry of `(shard, epoch)` bounds from above; `None` where none lies there.
    pub fn segment_holding(&self, shard: u32, epoch: u64, at: u64) -> Option<&[u8; OWNER_SEGMENT_BYTES]> {
        let rows = &self.mark_fold.segments.rows;
        let index = rows.partition_point(|entry| entry.key() <= (shard, epoch, at)).checked_sub(1)?;
        rows.get(index).filter(|entry| entry.owner_epoch() == (shard, epoch)).map(|leaf| &leaf.0)
    }

    /// The newest owner segment index entry of `(shard, epoch)` (R79 §3.2).
    pub fn newest_segment(&self, shard: u32, epoch: u64) -> Option<&[u8; OWNER_SEGMENT_BYTES]> {
        self.segment_holding(shard, epoch, u64::MAX)
    }

    /// The owner segment index, in `(shard, epoch, base_lsn)` order (R79 §3.2).
    pub fn owner_segments(&self) -> impl Iterator<Item = &[u8; OWNER_SEGMENT_BYTES]> {
        self.mark_fold.segments().map(|leaf| &leaf.0)
    }

    /// The owner segment index entry `entry` (S1, S2), as home's `OwnerSegment` record registers it.
    pub(super) fn with_segment(&self, entry: SegmentLeaf) -> Self {
        let mut next = self.clone();
        next.mark_fold.register_segment(entry);
        next
    }

    /// Drops the trail leaves below `floor` and the segment entries of every epoch that ended below it (R79 §3.1: pruned
    /// at the history floor). The trail's hashes stay, so its peaks and every later leaf's proof are unchanged.
    pub fn prune_mark_fold(&self, floor: u64) -> Self {
        let mut next = self.clone();
        let Some(&keep) = next.mark_fold.trail.iter().filter(|(_, leaf)| leaf.version <= floor).map(|(index, _)| index).next_back() else {
            return next;
        };
        Arc::make_mut(&mut next.mark_fold.trail).retain(|&index, _| index >= keep);
        Arc::make_mut(&mut next.mark_fold.openings).retain(|&index, _| index >= keep);
        let segments = next.mark_fold.segments().filter(|entry| {
            let (shard, epoch) = entry.owner_epoch();
            next.epochs.get(&shard).is_some_and(|&now| epoch >= now)
                || next.mark_fold.epoch_from.get(&shard).is_some_and(|&from| from > floor)
        }).copied().collect();
        next.mark_fold.segments = FoldRows::new(segments);
        next
    }

    /// Folds the tenure a Mark of `home_epoch` at version `at` stands in (R79 §3.1, V9′): a new, higher home epoch closes
    /// the open row at the lease it held (`lease_before`) and opens its own from `at`; the same epoch continues its row; an
    /// older epoch is a zombie home's Mark, refused.
    pub(super) fn tenure(&mut self, home_epoch: u64, at: u64, lease_before: u64) -> Result<()> {
        match self.mark_fold.tenures().last() {
            Some(open) if open.home_epoch == home_epoch => Ok(()),
            Some(open) if open.home_epoch > home_epoch => Err(Anomaly::from_code(crate::errors::FOLD_MISMATCH, format!(
                "A Mark of home epoch {home_epoch} follows one of home epoch {}: a zombie home's Mark", open.home_epoch,
            ))),
            _ => {
                let mut rows = self.mark_fold.tenures.rows.as_ref().clone();
                if let Some(open) = rows.last_mut() {
                    open.lease_v_at_end = Some(lease_before);
                }
                rows.push(TenureRow { home_epoch, first_version: at, lease_v_at_end: None });
                self.mark_fold.tenures = FoldRows::new(rows);
                Ok(())
            }
        }
    }

    /// The fold at a Mark whose `w`, lease and home epoch are these, over this map once the Mark's listing folded.
    pub fn mark_fold(&self, w: u64, lease_v: u64, lease_t: i64, home_epoch: u64) -> MarkFold {
        let state = &self.mark_fold;
        MarkFold {
            w, lease_v, lease_t, home_epoch,
            placed_from: state.placed_from,
            tenures: state.tenures.root,
            trail: state.trail_peaks.clone(),
            owners: self.owner_index().tree.tree_root(),
            segments: state.segments.root,
            tables: state.table_root,
            incarnation: state.incarnation,
            undone: state.undone.root,
            restoring: state.restoring,
        }
    }

    pub(super) fn retain_mark_opening(&mut self, fold: MarkFold) {
        if self.mark_fold.first_judge.is_none() && fold.placed_from != 0 && fold.w >= fold.placed_from {
            self.mark_fold.first_judge = Some(std::sync::Arc::new(fold.clone()));
        }
        self.mark_fold.judge = Some(std::sync::Arc::new(MarkOpening {
            fold,
            owners: self.owner_index().clone(),
            segments: Arc::clone(&self.mark_fold.segments.rows),
            tenures: Arc::clone(&self.mark_fold.tenures.rows),
            undone: Arc::clone(&self.mark_fold.undone.rows),
        }));
    }

    /// The trail's root with its size.
    pub fn trail_root(&self) -> TreeRoot { self.mark_fold.trail_peaks.tree_root() }

    pub(super) fn set_mark_fold_state(&mut self, state: MarkFoldState) {
        self.mark_fold = state;
        self.invalidate_owner_index();
    }
}

fn table_leaves(tables: &BTreeSet<u32>) -> Vec<TableLeaf> {
    tables.iter().map(|&oid| TableLeaf { oid }).collect()
}

fn table_root(tables: &BTreeSet<u32>) -> TreeRoot { tree_of(&table_leaves(tables)) }

fn put_leaf_bytes(bytes: &mut Vec<u8>, encoded: &[u8]) {
    bytes.extend((encoded.len() as u32).to_be_bytes());
    bytes.extend_from_slice(encoded);
}

fn take_leaf_bytes<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = u32::from_be_bytes(take(bytes)?) as usize;
    let (encoded, rest) = bytes.split_at_checked(len)?;
    *bytes = rest;
    Some(encoded)
}

fn take_list<L: FoldLeaf>(bytes: &mut &[u8]) -> Option<Vec<L>> {
    (0..take_u64(bytes)?).map(|_| take_leaf(bytes)).collect()
}

fn put_u64(bytes: &mut Vec<u8>, value: u64) { bytes.extend(value.to_be_bytes()); }

fn put_leaf<L: FoldLeaf>(bytes: &mut Vec<u8>, leaf: &L) {
    put_leaf_bytes(bytes, &leaf.encode());
}

fn put_list<T>(bytes: &mut Vec<u8>, items: impl ExactSizeIterator<Item = T>, mut put: impl FnMut(&mut Vec<u8>, T)) {
    put_u64(bytes, items.len() as u64);
    for item in items {
        put(bytes, item);
    }
}

fn take<const N: usize>(cursor: &mut &[u8]) -> Option<[u8; N]> {
    let (value, rest) = cursor.split_first_chunk::<N>()?;
    *cursor = rest;
    Some(*value)
}

fn take_u64(cursor: &mut &[u8]) -> Option<u64> { take::<8>(cursor).map(u64::from_be_bytes) }

fn take_leaf<L: FoldLeaf>(cursor: &mut &[u8]) -> Option<L> {
    let length = u32::from_be_bytes(take(cursor)?) as usize;
    let (bytes, rest) = cursor.split_at_checked(length)?;
    *cursor = rest;
    L::decode(bytes)
}

#[cfg(test)]
pub(super) fn segment_fixture(shard: u32, epoch: u64, base: u64, segment: u8, genesis: u8) -> [u8; OWNER_SEGMENT_BYTES] {
    let mut bytes = [genesis; OWNER_SEGMENT_BYTES];
    bytes[..4].copy_from_slice(&shard.to_be_bytes());
    bytes[4..12].copy_from_slice(&epoch.to_be_bytes());
    bytes[12..20].copy_from_slice(&base.to_be_bytes());
    bytes[20..36].fill(segment);
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> MarkFoldState {
        let mut state = MarkFoldState::default();
        state.register_segment(SegmentLeaf(segment_fixture(2, 1, 1, 1, 2)));
        state.tenures = FoldRows::new(vec![TenureRow { home_epoch: 3, first_version: 5, lease_v_at_end: None }]);
        state.trail_hashes = Arc::new(vec![[7; 32]]);
        state.trail_peaks.push([7; 32]);
        state.tables = Arc::new(BTreeSet::from([11]));
        state.table_root = table_root(&state.tables);
        state.undone = FoldRows::new(vec![UndoneLeaf { cap_version: 4, marker_version: 9 }]);
        state.restoring = Some(Restoring { c0: 8, declared_at: 10 });
        state.placed_from = 5;
        state.home = [9; 16];
        state
    }

    #[test]
    fn incremental_owner_fold_matches_the_ordered_rebuild() {
        use super::super::{GrantBound, GrantBounds};
        let range = |start| super::super::PlacedRange::Cells { start, end: Some(start + 10) };
        let grant = |shard, version| GrantBound { shard: ShardId(shard), version, owed: false };
        let mut placement = ShardPlacement::default().with_home_database([7; 16]);
        placement.prepare_owner_index();
        placement.place(&[range(20)], ShardId(2), 1, 1).unwrap();
        placement.place(&[range(60)], ShardId(5), 1, 2).unwrap();
        placement.place(&[range(40)], ShardId(3), 1, 3).unwrap();
        placement.stream(ShardId(3), [3; 16], 4).unwrap();
        placement.tenure(1, 4, 0).unwrap();
        placement = placement.with_placed_tables(BTreeSet::from([9, 2]), 5);
        let lease = super::super::VersionLease { through_version: 100, through_micros: 10, through_reservation: 0 };
        let listing = [
            GrantBounds::Full(&[grant(2, 8), grant(3, 10), grant(5, 15)]),
            GrantBounds::Delta(&[grant(3, 6), grant(2, 10)]),
            GrantBounds::Full(&[grant(5, 13)]),
        ];
        for (i, listing) in listing.iter().enumerate() {
            let at = 16 + i as u64;
            let prior = placement.mark_fold(at, 100, 10, 1);
            let prior_rows = placement.build_owner_rows();
            let mut next = placement.clone();
            next.marked(at, lease, *listing, &[]);
            let actual = next.mark_fold(at, 100, 10, 1);
            let expected = next.build_owner_rows();
            assert_eq!(actual.owners, tree_of(&expected));
            assert_eq!(actual.tables, tree_of(&next.table_leaves()));
            assert_eq!(actual.trail, Peaks::of(next.mark_fold.trail_hashes()));
            assert_eq!(prior.owners, tree_of(&prior_rows));
            next.retain_mark_opening(actual);
            let bytes = next.mark_fold.encode();
            let reloaded = MarkFoldState::decode(&bytes).unwrap();
            assert_eq!(reloaded.encode(), bytes);
            let judge = reloaded.judge().unwrap();
            assert_eq!(judge.owners().copied().collect::<Vec<_>>(), expected);
            let (row, proof) = judge.owner(3).unwrap();
            assert!(proof.verifies(&[row.leaf()], &judge.fold.owners));
            placement = next;
        }
    }

    #[test]
    fn the_fold_state_round_trips_through_its_one_encoding() {
        let state = state();
        assert_eq!(MarkFoldState::decode(&state.encode()), Some(state.clone()));
        let mut trailing = state.encode();
        trailing.push(0);
        assert_eq!(MarkFoldState::decode(&trailing), None);
        assert!(MarkFoldState::default().is_empty() && !state.is_empty());
    }

    #[test]
    fn a_later_registration_at_or_below_a_base_supersedes_every_entry_at_or_above_it() {
        let mut state = MarkFoldState::default();
        let entry = |base_lsn, segment| SegmentLeaf(segment_fixture(2, 1, base_lsn, segment, segment));
        state.register_segment(entry(1, 1));
        state.register_segment(entry(50, 2));
        state.register_segment(entry(50, 3));
        assert_eq!(state.segments().map(|entry| entry.0[20]).collect::<Vec<_>>(), [1, 3], "a retried roll at one base");
        state.register_segment(entry(40, 4));
        assert_eq!(state.segments().map(|entry| entry.0[20]).collect::<Vec<_>>(), [1, 4], "a lower base supersedes a higher one");
        state.register_segment(SegmentLeaf(segment_fixture(2, 2, 1, 5, 5)));
        assert_eq!(state.segments().count(), 3, "another epoch's index is kept");
    }

    #[test]
    fn a_zombie_home_s_mark_is_refused_and_a_new_epoch_closes_the_open_tenure_at_its_lease() {
        let mut placement = ShardPlacement::default();
        placement.tenure(3, 10, 0).unwrap();
        placement.tenure(3, 20, 50).unwrap();
        assert_eq!(placement.mark_fold.tenures(), [TenureRow { home_epoch: 3, first_version: 10, lease_v_at_end: None }], "same seat continues");
        placement.tenure(4, 60, 55).unwrap();
        assert_eq!(placement.mark_fold.tenures(), [
            TenureRow { home_epoch: 3, first_version: 10, lease_v_at_end: Some(55) },
            TenureRow { home_epoch: 4, first_version: 60, lease_v_at_end: None },
        ]);
        assert_eq!(placement.tenure(3, 70, 80).unwrap_err().code, crate::errors::FOLD_MISMATCH);
    }

    #[test]
    fn the_placement_leaves_tile_every_cell_with_home_explicit() {
        let mut placement = ShardPlacement::default();
        placement.ranges.insert(10, (20, 2));
        let leaves = placement.placement_leaves();
        assert_eq!(leaves, [
            PlacementLeaf { start: 0, end: Some(10), shard: 0 },
            PlacementLeaf { start: 10, end: Some(20), shard: 2 },
            PlacementLeaf { start: 20, end: None, shard: 0 },
        ]);
        assert_eq!(ShardPlacement::default().placement_leaves(), [PlacementLeaf { start: 0, end: None, shard: 0 }]);
    }

    #[test]
    fn both_mark_floors_use_the_same_envelope() {
        let without_floor = state();
        let absent = without_floor.encode();
        assert_eq!(absent[0], STATE_VERSION);
        assert_eq!(MarkFoldState::decode(&absent), Some(without_floor.clone()));

        let with_floor = MarkFoldState { time_floor: Some(-1), ..without_floor };
        let present = with_floor.encode();
        assert_eq!(present[0], STATE_VERSION);
        assert_eq!(present.len(), absent.len() + 8);
        assert_eq!(MarkFoldState::decode(&present), Some(with_floor));
        assert_eq!(MarkFoldState::decode(&present[..present.len() - 1]), None);
    }

    #[test]
    fn scan_coverage_keeps_the_top_cell_and_an_optional_mark_time() {
        let coverage = FirstSplitCoverage {
            home: true,
            cells: CellMask::of([CellRange::new(0, Some(42)).unwrap(), CellRange::new(75, None).unwrap()]),
        };
        for time_floor in [None, Some(-1)] {
            let covered = MarkFoldState { time_floor, first_split_coverage: Arc::new(coverage.clone()), ..state() };
            let bytes = covered.encode();
            assert_eq!(bytes[0], STATE_VERSION);
            assert_eq!(MarkFoldState::decode(&bytes), Some(covered));
            assert_eq!(MarkFoldState::decode(&bytes[..bytes.len() - 1]), None);
        }
    }
}
