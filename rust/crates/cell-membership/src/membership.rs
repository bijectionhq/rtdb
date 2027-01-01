//! Pool membership: a versioned log of advertisement changes, sharded checkpoints of it, and a summary record of
//! every member's lease and load (Pass C §3.3).
//!
//! - The membership log (`ControlFamily::MembershipHistory(MembershipHistory::Delta)`) holds one create-only entry per log version: the members that
//!   joined, changed their advertisement, or left. Its key is the linearization point: two refreshers that race for a
//!   version both try to create it, one wins, and the other folds the winner's entry before it diffs again.
//! - A checkpoint (`ControlFamily::MembershipHistory(MembershipHistory::Checkpoint)`) is the advertised membership at one log version, split into
//!   [`MEMBERSHIP_VIEW_BUCKETS`] create-only shards by node; a reader fetches the shards concurrently.
//! - The summary (`ControlFamily::MembershipSummary`) is the head: the log version it stands at, the newest checkpoint,
//!   the retained log floor, the refresh deadline, and the observed live members' leases, load and census coverage.
//!   Leases change at every renewal, so they live here and never enter the log.
//! - Gossip ships a follower the summary and the log entries after the version it holds, never a whole membership.
//!   A follower older than its peer's retained log reads the checkpoint from storage.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

#[cfg(feature = "network")]
use futures::{StreamExt, stream};
use futures::future::{BoxFuture, FutureExt, Shared};
use parking_lot::{Mutex, RwLock};
use bijection_effects::{Monotonic, WallClock};
#[cfg(feature = "network")]
use rtdb_effects::actor::drive;
use rtdb_identity_records::member::MemberAddress;
use rtdb_storage_encoding::hash::Digest;
use rtdb_history::admission::{AdmittedSchemas, SchemaInventory};
use rtdb_store::register::{Cell, Millis, NodeId, Pool, RegisterRead, Tag, Tagged};
use crate::dispatch::DispatchBudget;
use rtdb_cell_registers::records::{
    CensusCoverage, ControlRecords, MEMBERSHIP_VIEW_BUCKETS, MemberAdvert, MemberCensusRequest, MemberChange, MemberRecord, MembershipDelta,
    MembershipSummaryRecord, ProbeCoverage, membership_view_bucket,
};
use rtdb_cell_registers::registers::Registers;
use rtdb_cell_registers::registers::ring_position;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names};
#[cfg(feature = "network")]
use tokio_util::sync::CancellationToken;

use crate::rank::{Candidate, K, MemberKey, follower_order, order, placement_order};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod absence_step;
#[cfg(feature = "network")]
pub mod agent;
mod control;
pub use control::{ControlMember, ControlQuery, ControlRank};
#[cfg(feature = "network")]
mod gossip;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod membership_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod peer_step;
mod population;
pub use rtdb_cell_registers::admin::{AdvertisedMember, AdvertisedRole, AdvertisedStanding, PoolPopulation};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod renew_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rounds;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod snapshot_step;
#[cfg(feature = "network")]
pub use gossip::{MembershipClient, serve_gossip};

use absence_step::{Advertised, ExactNegative};
use membership_step::DispatchStepOutcome;
#[cfg(feature = "network")]
use membership_step::RefreshAction;
use peer_step::{AdmitAs, Certificate, Place, Recorded, admits, lease_runs, may_look_up};
#[cfg(feature = "network")]
use rounds::{Round, RoundNews, Rounds};
use snapshot_step::{LookupStatus, SnapshotMember, SnapshotView, is_snapshot_fresh, lookup_by_node, lookup_by_writer_key, should_install_snapshot};

/// A three-valued member lookup in a published view (I05-15, T24): a view past its refresh deadline answers
/// [`LookupStatus::Unknown`], never collapsed into `Absent`.
pub type MemberStatus = LookupStatus<MemberRecord>;

/// Positive membership evidence for the writer named by a Home head.
pub enum HomeWriter {
    Live(WriterPeer),
    Unknown,
}

/// The writer that recorded in the standing of the database that it opened the log, while a writer has the log.
/// It names whom to ask. The log fences any writer that it replaces, whatever this says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HotWriter {
    db: rtdb_domain::placement::DbRef,
    version: u64,
    epoch: u64,
    writer: Digest,
    node: NodeId,
}

impl HotWriter {
    /// `None` unless a writer has the log and the standing names one. The advertisement that this names is judged as it stands now.
    pub fn bound(
        db: &rtdb_domain::placement::DbRef, standing: &rtdb_cell_registers::records::StandingRecord, state: &rtdb_log::State,
    ) -> Option<Self> {
        let rtdb_log::State::Writing(_) = state else { return None };
        let seat = standing.seat()?;
        Some(Self {
            db: db.clone(), version: standing.revision(), epoch: seat.epoch(), writer: seat.key, node: seat.node.clone(),
        })
    }

    pub fn version(&self) -> u64 { self.version }

    pub fn epoch(&self) -> u64 { self.epoch }

    pub fn writer(&self) -> Digest { self.writer }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn named(
        db: rtdb_domain::placement::DbRef, version: u64, epoch: u64,
        writer: Digest, node: NodeId,
    ) -> Self {
        Self { db, version, epoch, writer, node }
    }
}

/// The standing of the exact writer a checked `Open` predecessor names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NamedWriter {
    /// Its advertisement shows it live: no recovery consequence.
    Live,
    /// A settled read of its own advertisement key rules it out.
    Absent(WriterAbsence),
    /// Neither. Never nominates a fence.
    Unknown,
}

/// A settled negative for the writer of one exact `Open` predecessor, from a read of that writer's own advertisement
/// key issued after the candidate negative and settled strictly before the key-read and caller deadlines. Only
/// [`Membership`] constructs it, and it names the database, standing revision, epoch, writer key and node it covers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterAbsence {
    subject: HotWriter,
    read_start: Millis,
    settled: ExactNegative,
}

impl WriterAbsence {
    /// Whether this evidence covers the `Open` predecessor at `version` written by `writer`.
    pub fn names(&self, version: u64, writer: Digest) -> bool {
        absence_step::covers(self.subject.version, version, self.subject.writer == writer)
    }

    pub fn subject(&self) -> &HotWriter { &self.subject }

    /// Records the nomination this evidence supports, before the keeper transition decides it.
    pub fn trace_nomination(&self) {
        tracing::info!(
            db = %self.subject.db.db, version = self.subject.version, epoch = self.subject.epoch,
            node = self.subject.node.as_str(), read_start = self.read_start, settled = ?self.settled,
            "The exact writer advertisement settled absent; nominating its fence",
        );
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn certified_miss(subject: HotWriter, read_start: Millis) -> Self {
        Self { subject, read_start, settled: ExactNegative::CertifiedMiss }
    }
}

/// A checked advertisement for a writer in an exact cell and pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterPeer {
    cell: Cell,
    pool: Pool,
    node: NodeId,
    writer: Digest,
    addr: String,
    valid_before: Millis,
}

impl WriterPeer {
    fn observed(cell: &Cell, pool: &Pool, record: &MemberRecord, valid_before: Millis) -> Option<Self> {
        Some(Self {
            cell: cell.clone(), pool: pool.clone(), node: record.node.clone(),
            writer: record.writer_key()?, addr: record.addr().to_owned(), valid_before,
        })
    }

    pub fn pool(&self) -> &Pool { &self.pool }

    pub fn addr(&self) -> &str { &self.addr }

    pub fn node(&self) -> &NodeId { &self.node }

    pub fn writer(&self) -> Digest { self.writer }

    pub fn authenticates(&self, peer: &rtdb_identity_records::Certified, now: Millis) -> bool {
        peer_step::writer_identity(
            now, self.valid_before, peer.scope.cell.as_str() == self.cell.as_str(), peer.scope.pool() == self.pool.as_str(),
            peer.scope.is_data(), peer.role == rtdb_identity_records::PoolRole::Member,
            peer.node.to_string() == self.node.as_str(), peer.key == self.writer,
        )
    }
}

pub struct FollowerPeer {
    scope: rtdb_identity_records::PoolAddress,
    node: NodeId,
    addr: String,
    valid_before: Millis,
}

impl FollowerPeer {
    pub fn node(&self) -> &NodeId { &self.node }

    pub fn addr(&self) -> &str { &self.addr }

    pub fn live_at(&self, now: Millis) -> bool { now < self.valid_before }

    pub fn authenticates(&self, peer: &rtdb_identity_records::Certified, now: Millis) -> bool {
        self.live_at(now)
            && peer.scope.is_data()
            && peer.scope.same_pool(&self.scope)
            && peer.role == rtdb_identity_records::PoolRole::Follower
            && peer.node.to_string() == self.node.as_str()
    }
}

/// A checked worker advertisement from a fresh publication.
pub struct WorkerPeer {
    scope: rtdb_identity_records::PoolAddress,
    node: names::NodeId,
    addr: String,
    valid_before: Millis,
}

impl WorkerPeer {
    pub fn node(&self) -> names::NodeId { self.node }

    pub fn target(&self) -> rtdb_identity_records::member::NamedMember<'_> {
        rtdb_identity_records::member::NamedMember { scope: &self.scope, node: self.node, address: &self.addr, key: None }
    }
}

pub const POLL_EVERY: Duration = Duration::from_secs(2);
const DISCOVER_EVERY: Duration = Duration::from_secs(10);
const REFRESHERS: usize = 3;
const GOSSIP_FANOUT: usize = 16;
const CELL_REFRESH_CONCURRENCY: usize = 32;
/// Log entries a checkpoint may trail its summary by before the refresher writes a new checkpoint.
pub(crate) const COMPACT_EVERY: u64 = 64;

/// The already-admitted routing key and its schema requirements.
pub(crate) struct DispatchQuery<'a> {
    pub(crate) cell: &'a Cell,
    pub(crate) pool: &'a Pool,
    pub(crate) key: &'a str,
    pub(crate) schemas: Option<&'a AdmittedSchemas>,
}

pub enum DispatchResolution {
    Live(Vec<WriterPeer>),
    NoEligibleMember,
    Unknown,
}

/// The latest published membership views. A node follows its own pool and a cell edge follows each pool.
pub struct Membership {
    pools: RwLock<BTreeMap<Pool, Arc<PoolView>>>,
    changed: tokio::sync::watch::Sender<()>,
    dispatch_probes: Mutex<BTreeMap<Pool, Weak<DispatchProbe>>>,
}

impl Default for Membership {
    fn default() -> Self {
        Self {
            pools: RwLock::default(),
            changed: tokio::sync::watch::channel(()).0,
            dispatch_probes: Mutex::default(),
        }
    }
}

/// One bounded authority refresh and point-read probe, driven by its callers.
struct DispatchProbe {
    membership: Weak<Membership>,
    pool: Pool,
    budget: DispatchBudget,
    observed: tokio::sync::watch::Receiver<Vec<MemberRecord>>,
    settled: Shared<BoxFuture<'static, ProbeCoverage>>,
}

impl Drop for DispatchProbe {
    fn drop(&mut self) {
        if let Some(membership) = self.membership.upgrade() {
            let mut probes = membership.dispatch_probes.lock();
            if probes
                .get(&self.pool)
                .is_some_and(|wait| wait.strong_count() == 0)
            {
                probes.remove(&self.pool);
            }
        }
    }
}

/// The advertised membership at one log version, split by node into the checkpoint's shards, so applying a log entry
/// copies only the shards it touches.
#[derive(Clone)]
struct Adverts {
    shards: Vec<Arc<BTreeMap<NodeId, MemberAdvert>>>,
}

#[allow(clippy::indexing_slicing, reason = "A bucket is a remainder of `MEMBERSHIP_VIEW_BUCKETS`, the number of shards every constructor makes.")]
impl Adverts {
    fn empty() -> Self {
        Self { shards: (0..MEMBERSHIP_VIEW_BUCKETS).map(|_| Arc::default()).collect() }
    }

    fn of(adverts: impl IntoIterator<Item = MemberAdvert>) -> Self {
        let mut shards = vec![BTreeMap::new(); usize::from(MEMBERSHIP_VIEW_BUCKETS)];
        for advert in adverts {
            shards[usize::from(membership_view_bucket(&advert.node))].insert(advert.node.clone(), advert);
        }
        Self { shards: shards.into_iter().map(Arc::new).collect() }
    }

    fn get(&self, node: &NodeId) -> Option<&MemberAdvert> {
        self.shards[usize::from(membership_view_bucket(node))].get(node)
    }

    fn iter(&self) -> impl Iterator<Item = &MemberAdvert> {
        self.shards.iter().flat_map(|shard| shard.values())
    }

    fn applied(&self, delta: &MembershipDelta) -> Self {
        let mut next = self.clone();
        for change in &delta.changes {
            let shard = Arc::make_mut(&mut next.shards[usize::from(membership_view_bucket(change.node()))]);
            match change {
                MemberChange::Advertised(advert) => { shard.insert(advert.node.clone(), advert.clone()); }
                MemberChange::Withdrawn(node) => { shard.remove(node); }
            }
        }
        next
    }

    /// Projects observed changes and leaves unresolved advertisements in the log without a lease.
    fn changes_to(&self, live: &[MemberRecord], unresolved: &BTreeSet<NodeId>) -> Vec<MemberChange> {
        let mut changes: Vec<MemberChange> = live.iter()
            .map(MemberRecord::advert)
            .filter(|advert| self.get(&advert.node) != Some(advert))
            .map(MemberChange::Advertised)
            .collect();
        let present: BTreeSet<&NodeId> = live.iter().map(|record| &record.node).collect();
        changes.extend(self.iter()
            .filter(|advert| !present.contains(&advert.node) && !unresolved.contains(&advert.node))
            .map(|advert| MemberChange::Withdrawn(advert.node.clone())));
        changes
    }
}

/// The log entries a view retains: every entry above `floor`, through the view's log version, in order.
#[derive(Clone)]
struct RetainedLog {
    floor: u64,
    entries: Vec<Arc<MembershipDelta>>,
}

impl RetainedLog {
    fn through(&self) -> u64 { self.floor + self.entries.len() as u64 }

    fn push(&mut self, delta: MembershipDelta) -> Result<()> {
        if delta.version != self.through() + 1 {
            return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::MEMBERSHIP_LOG,
                format!("Membership log entry {} does not follow {}", delta.version, self.through()),
            ));
        }
        self.entries.push(Arc::new(delta));
        Ok(())
    }

    fn raise_floor(&mut self, floor: u64) {
        let drop = membership_step::log_floor_drop(self.floor, floor, self.entries.len());
        self.entries.drain(..drop);
        self.floor += drop as u64;
    }

    /// The entries after log version `after`, or `None` when this log no longer retains them.
    fn since(&self, after: u64) -> Option<Vec<MembershipDelta>> {
        if after < self.floor || after > self.through() { return None; }
        Some(self.entries.get((after - self.floor) as usize..)?.iter().map(|entry| MembershipDelta::clone(entry)).collect())
    }
}

/// One published version of a pool's membership: its summary joined with the advertised membership the summary
/// names, and the indexes placement and routing read. Immutable; a new summary or log entry makes a new view.
pub struct PoolView {
    /// The summary's publish version; a view replaces another only at a higher one.
    pub version: u64,
    tag: Tag,
    summary: Arc<MembershipSummaryRecord>,
    adverts: Adverts,
    log: RetainedLog,
    records: Vec<MemberRecord>,
    nodes: Vec<Candidate>,
    node_positions: BTreeMap<NodeId, usize>,
    repair_expiry: RingExpiry,
    workers: Vec<MemberRecord>,
    /// The pool's read followers, every one the summary leases, sorted by ring key.
    followers: Vec<Candidate>,
    /// The pool's stateless analytical readers. No read is relayed to them and they hold no ring position; they are
    /// held only so that a schema is admitted once every member that decodes the pool's storage reads it.
    analytical_readers: Vec<MemberRecord>,
    cache_zones: BTreeMap<String, CachePeers>,
}

type CachePeers = BTreeMap<names::NodeId, (MemberAddress, Millis)>;

// The maximum expiry in each subtree lets a node find its predecessor through expired runs.
struct RingExpiry {
    leaves: usize,
    latest: Vec<Millis>,
}

#[allow(clippy::indexing_slicing, reason = "`latest` holds twice `leaves` entries, a power of two that is not below the number of nodes, and only an inner entry has its children read.")]
impl RingExpiry {
    fn new(nodes: &[Candidate]) -> Self {
        let leaves = nodes.len().next_power_of_two();
        let mut latest = vec![Millis::MIN; 2 * leaves];
        for (index, node) in nodes.iter().enumerate() {
            if !node.record.draining() { latest[leaves + index] = node.record.expires_at_millis; }
        }
        for index in (1..leaves).rev() {
            latest[index] = latest[2 * index].max(latest[2 * index + 1]);
        }
        Self { leaves, latest }
    }

    fn first_live_from(&self, from: usize, now: Millis) -> Option<usize> {
        self.first_live(1, 0, self.leaves, from, now)
    }

    fn first_live(&self, index: usize, start: usize, len: usize, from: usize, now: Millis) -> Option<usize> {
        if start + len <= from || self.latest[index] <= now { return None; }
        if len == 1 { return Some(start); }
        let half = len / 2;
        self.first_live(2 * index, start, half, from, now)
            .or_else(|| self.first_live(2 * index + 1, start + half, half, from, now))
    }
}

impl PoolView {
    /// Joins `summary`'s leases with `adverts`, the advertised membership at the summary's log version, whose retained
    /// entries are `log`. A lease missing its advertisement leaves local coverage incomplete.
    fn new(tag: Tag, summary: MembershipSummaryRecord, adverts: Adverts, mut log: RetainedLog) -> Result<Self> {
        if !membership_step::summary_log_consistent(log.through(), summary.through, summary.log_floor, summary.checkpoint) {
            return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::MEMBERSHIP_LOG,
                format!(
                    "Membership summary {} (floor {}, checkpoint {}, through {}) does not match its log at {}",
                    summary.version, summary.log_floor, summary.checkpoint, summary.through, log.through(),
                ),
            ));
        }
        log.raise_floor(summary.log_floor);
        let records = Self::join_records(&summary, &adverts);
        let cache_zones = Self::build_cache_zones(&records);
        let (mut nodes, workers, mut followers, analytical_readers) = Self::partition_roles(&records);
        nodes.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        followers.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let node_positions = nodes.iter().enumerate().map(|(index, candidate)| (candidate.key.node.clone(), index)).collect();
        let repair_expiry = RingExpiry::new(&nodes);
        Ok(Self {
            version: summary.version, tag, summary: Arc::new(summary), adverts, log, records, nodes, node_positions,
            repair_expiry, workers, followers, analytical_readers, cache_zones,
        })
    }

    fn join_records(summary: &MembershipSummaryRecord, adverts: &Adverts) -> Vec<MemberRecord> {
        let mut records = Vec::with_capacity(summary.leases.len());
        for lease in &summary.leases {
            let Some(advert) = adverts.get(&lease.node) else {
                tracing::warn!(version = summary.version, node = %lease.node, "The summary lease has no matching advertisement");
                continue;
            };
            let record = MemberRecord::joined(advert, lease);
            if let Err(error) = record.role.require_data_advertisement() {
                tracing::warn!(version = summary.version, node = %lease.node, code = error.code.name, "The summary lease has an invalid advertisement");
                continue;
            }
            records.push(record);
        }
        records
    }

    fn build_cache_zones(records: &[MemberRecord]) -> BTreeMap<String, CachePeers> {
        let mut cache_zones = BTreeMap::<String, CachePeers>::new();
        for record in records {
            let Some((id, node)) = membership_step::cache_pair(
                record.draining(), record.serves_cache(), node_uuid(record.rank_id()), node_uuid(record.node.as_str()),
            ) else { continue; };
            let route = MemberAddress { node, address: record.addr().to_owned(), key: record.writer_key() };
            let expires_at = record.expires_at_millis;
            let entry = cache_zones.entry(record.zone.clone()).or_default().entry(id).or_insert_with(|| (route.clone(), expires_at));
            if membership_step::cache_entry_newer(entry.1, expires_at) { *entry = (route, expires_at); }
        }
        cache_zones
    }

    fn partition_roles(records: &[MemberRecord]) -> (Vec<Candidate>, Vec<MemberRecord>, Vec<Candidate>, Vec<MemberRecord>) {
        let (mut nodes, mut workers, mut followers, mut analytical_readers) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for record in records {
            membership_step::push_role(
                role_entry(record), &mut nodes, &mut workers, &mut followers, &mut analytical_readers,
            );
        }
        (nodes, workers, followers, analytical_readers)
    }

    /// This view advanced by `deltas`, the log entries after its log version, under `summary`.
    fn advanced(&self, tag: Tag, summary: MembershipSummaryRecord, deltas: Vec<MembershipDelta>) -> Result<Self> {
        let mut adverts = self.adverts.clone();
        let mut log = self.log.clone();
        for delta in deltas {
            if membership_step::delta_follows(log.through(), delta.version) {
                adverts = adverts.applied(&delta);
            }
            log.push(delta)?;
        }
        Self::new(tag, summary, adverts, log)
    }

    /// The view `summary` names, from its checkpoint's members and the log entries after the checkpoint.
    fn checkpointed(tag: Tag, summary: MembershipSummaryRecord, checkpoint: Vec<MemberAdvert>, deltas: Vec<MembershipDelta>) -> Result<Self> {
        let mut adverts = Adverts::of(checkpoint);
        let mut log = RetainedLog { floor: summary.checkpoint, entries: Vec::new() };
        for delta in deltas {
            adverts = adverts.applied(&delta);
            log.push(delta)?;
        }
        Self::new(tag, summary, adverts, log)
    }

    /// The log version this view's advertised membership stands at.
    pub fn through(&self) -> u64 { self.summary.through }

    /// When the summary this view holds was published.
    pub fn updated_at(&self) -> Millis { self.summary.updated_at_millis }

    pub fn refresh_by(&self) -> Millis { self.summary.refresh_by_millis }

    pub fn is_fresh(&self, now: Millis) -> bool { is_snapshot_fresh(self.refresh_by(), now) }

    pub fn coverage(&self) -> CensusCoverage {
        if membership_step::coverage_complete(self.records.len(), self.summary.leases.len(), !matches!(self.summary.coverage, CensusCoverage::Incomplete)) {
            self.summary.coverage
        } else {
            CensusCoverage::Incomplete
        }
    }

    /// Every data member with both an advertisement and a lease, by node.
    pub fn records(&self) -> &[MemberRecord] { &self.records }

    pub fn live_nodes(&self, now: Millis) -> impl Iterator<Item = &Candidate> {
        let fresh = self.is_fresh(now);
        self.nodes.iter().filter(move |candidate| membership_step::member_record_live(fresh, candidate.record.expires_at_millis, now))
    }

    pub fn live_follower_count(&self, now: Millis) -> usize {
        let fresh = self.is_fresh(now);
        self.followers.iter().filter(|c| membership_step::follower_live(fresh, c.record.expires_at_millis, now, c.record.draining())).count()
    }

    /// The nodes a failed shard may be re-seated on (SHARD-v2 §7): the live data-plane nodes that take placement, by node id.
    /// [`live_nodes`](Self::live_nodes) holds only `Node` members (never workers, followers or control members) with an
    /// unexpired lease, and the draining ones are left out, as the pool envelope's capacity estimate does.
    pub fn seat_candidates(&self, now: Millis) -> Vec<NodeId> {
        self.live_nodes(now)
            .filter(|candidate| !candidate.record.draining())
            .map(|candidate| candidate.key.node.clone())
            .collect()
    }

    fn lookup_members(&self) -> Vec<SnapshotMember<&str, &MemberRecord>> {
        self.records.iter()
            .map(|record| SnapshotMember {
                node: record.node.as_str(), writer_key: record.writer_key(), expires_at_millis: record.expires_at_millis, record,
            })
            .collect()
    }

    /// The live node advertising writer key `writer_key` (for redirects and placement only).
    pub fn by_writer_key(&self, writer_key: [u8; 32], now_millis: i64) -> MemberStatus {
        let members = self.lookup_members();
        let view = SnapshotView { refresh_by_millis: self.refresh_by(), members: &members };
        match lookup_by_writer_key(Some(view), writer_key, now_millis) {
            LookupStatus::Live(record) => MemberStatus::Live(record.clone()),
            LookupStatus::Absent if self.coverage().is_complete() => MemberStatus::Absent,
            LookupStatus::Absent | LookupStatus::Unknown => MemberStatus::Unknown,
        }
    }

    /// The live member whose certificate names `node`, by node id (no `alias/` indirection).
    pub fn by_node(&self, node: &NodeId, now_millis: i64) -> MemberStatus {
        let members = self.lookup_members();
        let view = SnapshotView { refresh_by_millis: self.refresh_by(), members: &members };
        match lookup_by_node(Some(view), &node.as_str(), now_millis) {
            LookupStatus::Live(record) => MemberStatus::Live(record.clone()),
            LookupStatus::Absent if self.coverage().is_complete() => MemberStatus::Absent,
            LookupStatus::Absent | LookupStatus::Unknown => MemberStatus::Unknown,
        }
    }

    pub fn rank(&self, key: &str, now: Millis, schemas: Option<&AdmittedSchemas>) -> Vec<Candidate> {
        if !self.is_fresh(now) { return Vec::new(); }
        placement_order(key, self.clockwise(key).take(K).cloned().collect(), now, schemas)
    }

    pub fn writer_peers(&self, cell: &Cell, pool: &Pool, key: &str, now: Millis, schemas: Option<&AdmittedSchemas>) -> Vec<WriterPeer> {
        self.rank(key, now, schemas).into_iter().filter_map(|candidate| {
            let valid_before = self.refresh_by().min(candidate.record.expires_at_millis);
            WriterPeer::observed(cell, pool, &candidate.record, valid_before)
        }).collect()
    }

    /// The followers a read of `key` is relayed to, best first: every live, undrained follower that reads `schemas`,
    /// placed by rendezvous weighted by headroom. Empty when the pool has none, and the reading node serves the read.
    pub fn followers(&self, key: &str, now: Millis, schemas: Option<&AdmittedSchemas>) -> Vec<Candidate> {
        if !self.is_fresh(now) { return Vec::new(); }
        follower_order(key, &self.followers, now, schemas)
    }

    fn ring_start(&self, key: &str) -> usize {
        let from = ring_position(key);
        self.nodes.partition_point(|candidate| candidate.key.ring < from)
    }

    fn clockwise(&self, key: &str) -> impl Iterator<Item = &Candidate> {
        self.clockwise_from(self.ring_start(key))
    }

    fn clockwise_from(&self, start: usize) -> impl Iterator<Item = &Candidate> {
        self.nodes.iter().skip(start).chain(self.nodes.iter().take(start))
    }

    fn refreshers(&self, pool: &Pool, now: Millis) -> impl Iterator<Item = &Candidate> {
        let fresh = self.is_fresh(now);
        self.clockwise(pool.as_str()).filter(move |candidate| fresh && candidate.record.is_candidate(now, None)).take(REFRESHERS)
    }

    fn gossip_targets(&self, pool: &Pool, reader: &str, now: Millis) -> Vec<Candidate> {
        if !self.is_fresh(now) { return Vec::new(); }
        let parents = self.gossip_parents(pool, reader, now);
        if !parents.is_empty() { return parents; }
        self.clockwise(reader).filter(|candidate| membership_step::fallback_peer(
            candidate.key.node.as_str() == reader, candidate.record.is_candidate(now, None),
        )).take(REFRESHERS).cloned().collect()
    }

    fn gossip_parents(&self, pool: &Pool, reader: &str, now: Millis) -> Vec<Candidate> {
        let Some(&mine) = self.node_positions.get(&NodeId::new(reader)) else { return Vec::new() };
        let start = self.ring_start(pool.as_str());
        let len = self.nodes.len();
        let mut slot = membership_step::gossip_slot(mine, start, len);
        let mut targets = Vec::new();
        while let Some(parent_slot) = membership_step::gossip_parent_slot(slot, REFRESHERS, GOSSIP_FANOUT) {
            slot = parent_slot;
            let parent = self.nodes.get(membership_step::gossip_index(slot, start, len));
            targets.extend(parent.filter(|parent| parent.record.is_candidate(now, None)).cloned());
        }
        targets
    }

    fn zone_cache(&self, zone: &str, now: Millis) -> Option<&CachePeers> {
        self.is_fresh(now).then(|| self.cache_zones.get(zone)).flatten()
    }

    pub fn cache_peers(&self, zone: &str, now: Millis) -> Vec<names::NodeId> {
        self.zone_cache(zone, now).into_iter().flatten()
            .filter(|(_, (_, expires_at))| *expires_at > now).map(|(id, _)| *id).collect()
    }

    pub fn cache_route(&self, zone: &str, id: names::NodeId, now: Millis) -> Option<MemberAddress> {
        let (route, expires_at) = self.zone_cache(zone, now)?.get(&id)?;
        (*expires_at > now).then(|| route.clone())
    }

    /// Whether `peer` is a live writer or worker of `pool`, the pool of this view, as the view holds it. It reads no register.
    pub fn admits_member(&self, cell: &Cell, pool: &Pool, peer: &rtdb_identity_records::Certified, now: Millis) -> bool {
        let (certified, asks_in) = (certificate(peer), place(cell, pool, peer));
        let node = NodeId::new(peer.node.to_string());
        let held = self.node_positions.get(&node).and_then(|&at| self.nodes.get(at)).map(|writer| &writer.record)
            .or_else(|| self.workers.iter().find(|worker| worker.node == node));
        held.is_some_and(|member| {
            let live = membership_step::member_record_live(self.is_fresh(now), member.expires_at_millis, now);
            peer_step::admits_data(asks_in, certified, recorded(member, peer), live)
        })
    }

    pub(crate) fn schema_eligible(
        &self,
        node: &NodeId,
        candidate: &SchemaInventory,
        admitted: &AdmittedSchemas,
        now: Millis,
    ) -> bool {
        let fresh = self.is_fresh(now);
        let Some(&mine) = self.node_positions.get(node) else { return false; };
        if self.nodes.get(mine).is_none_or(|m| !membership_step::member_record_live(fresh, m.record.expires_at_millis, now)) { return false; }
        admitted.eligible_advertised(candidate, self.unexpired_neighbour_schemas(mine, now))
    }

    fn unexpired_neighbour_schemas(&self, mine: usize, now: Millis) -> impl Iterator<Item = &rtdb_history::admission::AdvertisedSchemas> {
        let len = self.nodes.len();
        let start = membership_step::neighbor_window_start(mine, len, K);
        let neighbours = self.clockwise_from(start).take(membership_step::neighbor_window_count(len, K));
        neighbours.map(|m| &m.record)
            .chain(self.workers.iter())
            .chain(self.followers.iter().map(|f| &f.record))
            .chain(self.analytical_readers.iter())
            .filter(move |member| member.expires_at_millis > now)
            .filter_map(MemberRecord::schemas)
    }

    pub fn ranks_first(&self, node: &NodeId, key: &str, now: Millis) -> bool {
        self.background_owner(key, now).is_some_and(|candidate| candidate.key.node == *node)
    }

    pub(crate) fn background_owner(&self, key: &str, now: Millis) -> Option<Candidate> {
        if !self.is_fresh(now) { return None; }
        let start = self.ring_start(key);
        let ranked = order(key, self.clockwise_from(start).take(K).cloned().collect(), now, None);
        ranked.into_iter().next().or_else(|| {
            self.repair_expiry.first_live_from(start, now).or_else(|| self.repair_expiry.first_live_from(0, now))
                .and_then(|index| self.nodes.get(index).cloned())
        })
    }
}

fn role_entry(record: &MemberRecord) -> membership_step::RoleEntry<Candidate, MemberRecord> {
    use membership_step::RoleEntry;
    use rtdb_cell_registers::records::MemberRole;
    match record.role {
        MemberRole::Node { .. } => RoleEntry::Node(Candidate::of(record.clone())),
        MemberRole::Worker { .. } => RoleEntry::Worker(record.clone()),
        MemberRole::Follower { .. } => RoleEntry::Follower(Candidate::of(record.clone())),
        MemberRole::AnalyticalReader { .. } => RoleEntry::Reader(record.clone()),
        MemberRole::Control { .. } => RoleEntry::Control,
    }
}

fn node_uuid(value: &str) -> Option<names::NodeId> {
    names::NodeId::new(uuid::Uuid::try_parse(value).ok()?).ok()
}

/// Where the certificate of `peer` places it, against `pool` of `cell`.
fn place(cell: &Cell, pool: &Pool, peer: &rtdb_identity_records::Certified) -> Place {
    if peer.scope.cell.as_str() != cell.as_str() {
        Place::AnotherCell
    } else if peer.scope.is_control() {
        Place::ControlPool
    } else if peer.scope.is_data() && peer.scope.pool() == pool.as_str() {
        Place::ThisPool
    } else {
        Place::AnotherPool
    }
}

fn certificate(peer: &rtdb_identity_records::Certified) -> Certificate {
    use rtdb_identity_records::PoolRole;
    match peer.role {
        PoolRole::Member => Certificate::Member,
        PoolRole::Follower => Certificate::Follower,
        PoolRole::AnalyticalReader => Certificate::AnalyticalReader,
        PoolRole::Control => Certificate::Control,
        PoolRole::Ingress => Certificate::Other,
    }
}

fn writer_evidence(read: rtdb_cell_registers::records::SettledMember, writer: Digest) -> Advertised {
    use rtdb_cell_registers::records::SettledMember;
    match read {
        SettledMember::CertifiedMiss => Advertised::CertifiedMiss,
        SettledMember::Advertised(record) => Advertised::Named {
            same_writer: record.writer_key() == Some(writer), expires_at_millis: record.expires_at_millis,
        },
    }
}

fn recorded(member: &MemberRecord, peer: &rtdb_identity_records::Certified) -> Recorded {
    use rtdb_cell_registers::records::MemberRole;
    match &member.role {
        MemberRole::Node { writer_key, .. } => Recorded::Writer { same_key: *writer_key == peer.key },
        MemberRole::Worker { .. } => Recorded::Worker,
        MemberRole::Follower { .. } => Recorded::Follower,
        MemberRole::AnalyticalReader { .. } => Recorded::AnalyticalReader,
        MemberRole::Control { .. } => Recorded::Control,
    }
}

impl Membership {
    /// Resolve a named destination in the caller's own pool.
    pub async fn resolve_named_writer(
        &self, records: &ControlRecords, cell: &Cell, pool: &Pool, node: &NodeId,
        wall: &dyn WallClock, deadline: &DispatchBudget,
    ) -> Option<WriterPeer> {
        if deadline.expired() { return None; }
        if let Some((record, valid_before)) = self.live_writer_record(pool, node, wall) {
            return WriterPeer::observed(cell, pool, &record, valid_before);
        }
        let advertisement = membership_step::settled_read(deadline.run(records.read_member(pool, node)).await)??;
        let record = advertisement.value;
        let valid_before = record.expires_at_millis;
        if !membership_step::usable_advertisement(deadline.expired(), || rtdb_cell_registers::timing::wall_millis(wall), valid_before) {
            return None;
        }
        WriterPeer::observed(cell, pool, &record, valid_before)
    }

    fn live_writer_record(&self, pool: &Pool, node: &NodeId, wall: &dyn WallClock) -> Option<(MemberRecord, Millis)> {
        let view = self.pool(pool)?;
        let MemberStatus::Live(record) = view.by_node(node, rtdb_cell_registers::timing::wall_millis(wall)) else { return None };
        let until = view.refresh_by().min(record.expires_at_millis);
        Some((record, until))
    }

    /// The standing of the writer `subject` names: a live candidate in the installed publication answers at once,
    /// and any candidate negative goes to the writer's own advertisement key ([`Self::exact_writer_standing`]).
    pub async fn writer_standing(
        &self, records: &ControlRecords, cell: &Cell, pool: &Pool, subject: HotWriter, wall: &dyn WallClock,
        deadline: &DispatchBudget,
    ) -> NamedWriter {
        if deadline.expired() { return NamedWriter::Unknown; }
        if let Some(view) = self.pool(pool)
            && matches!(view.by_writer_key(subject.writer, rtdb_cell_registers::timing::wall_millis(wall)), MemberStatus::Live(_))
        {
            return NamedWriter::Live;
        }
        Self::exact_writer_standing(records, cell, pool, subject, wall, deadline).await
    }

    /// The standing of the writer `subject` names, decided by one exact read of its own advertisement key, the key
    /// its verified writer binding names. `read_start` is sampled on the lease clock as the read is issued. A
    /// certified miss, a matching advertisement whose lease ended at or before `read_start`, or another writer
    /// key at that node is absence. A matching lease live at `read_start` is live even if it ends during the read.
    /// A failed, uncertified, malformed or late read, or one at or past either deadline, is unknown.
    pub async fn exact_writer_standing(
        records: &ControlRecords, cell: &Cell, pool: &Pool, subject: HotWriter, wall: &dyn WallClock,
        deadline: &DispatchBudget,
    ) -> NamedWriter {
        if !membership_step::subject_in_scope(subject.db.pool.name.as_str() == pool.as_str(), subject.db.cell.as_str() == cell.as_str()) {
            return NamedWriter::Unknown;
        }
        let settle_by = deadline.capped(rtdb_cell_registers::records::MEMBER_READ_WITHIN);
        if settle_by.expired() { return NamedWriter::Unknown; }
        let read_start = rtdb_cell_registers::timing::wall_millis(wall);
        let read = settle_by.run(records.read_member_settled(pool, &subject.node)).await;
        let Some(advertised) = membership_step::settled_read(read) else { return NamedWriter::Unknown };
        Self::settled_standing(subject, read_start, advertised)
    }

    fn settled_standing(subject: HotWriter, read_start: Millis, advertised: rtdb_cell_registers::records::SettledMember) -> NamedWriter {
        let advertised = writer_evidence(advertised, subject.writer);
        match absence_step::exact_negative(advertised, read_start) {
            Some(settled) => NamedWriter::Absent(WriterAbsence { subject, read_start, settled }),
            None => NamedWriter::Live,
        }
    }

    pub fn published_writer_peer(
        &self, cell: &Cell, pool: &Pool, writer: Digest, now: Millis,
    ) -> Option<WriterPeer> {
        let view = self.pool(pool)?;
        let MemberStatus::Live(record) = view.by_writer_key(writer, now) else { return None };
        let valid_before = view.refresh_by().min(record.expires_at_millis);
        WriterPeer::observed(cell, pool, &record, valid_before)
    }

    pub async fn resolve_local_writer(
        &self, records: &ControlRecords, cell: &Cell, pool: &Pool, writer: Digest,
        wall: &dyn WallClock, deadline: &DispatchBudget,
    ) -> Result<HomeWriter> {
        if deadline.expired() { return Ok(HomeWriter::Unknown); }
        if let Some(peer) = self.published_writer_peer(cell, pool, writer, rtdb_cell_registers::timing::wall_millis(wall)) {
            return Ok(HomeWriter::Live(peer));
        }
        Self::resolve_home_writer(records, cell, pool, pool, writer, wall, deadline).await
    }

    /// Reopen the selected writer's exact advertisement after a failed dial.
    pub(crate) async fn reopen_writer_address(
        records: &ControlRecords, target: &WriterPeer, schemas: Option<&AdmittedSchemas>,
        wall: &dyn WallClock, budget: &DispatchBudget,
    ) -> Result<Option<WriterPeer>> {
        let Some(member) = budget.run(records.read_member(&target.pool, &target.node)).await.transpose()?.flatten() else {
            return Ok(None);
        };
        let member = member.value;
        if !membership_step::reopen_address(member.writer_key() == Some(target.writer), member.addr() == target.addr())
            || !member.is_candidate(rtdb_cell_registers::timing::wall_millis(wall), schemas)
        {
            return Ok(None);
        }
        Ok(WriterPeer::observed(&target.cell, &target.pool, &member, member.expires_at_millis))
    }

    /// Resolve the Home writer within the caller's existing register scope.
    pub async fn resolve_home_writer(
        records: &ControlRecords, cell: &Cell, local_pool: &Pool, pool: &Pool,
        writer: Digest, wall: &dyn WallClock, deadline: &DispatchBudget,
    ) -> Result<HomeWriter> {
        if deadline.expired() { return Ok(HomeWriter::Unknown); }
        let clock = || rtdb_cell_registers::timing::wall_millis(wall);
        let resolve = async {
            if pool == local_pool {
                let record = records.member_by_writer(pool, writer, clock, deadline.register_deadline()).await?;
                Ok(record.map(|record| { let expires_at = record.expires_at_millis; (record, expires_at) }))
            } else {
                let Some(view) = Self::published(records, pool).await? else { return Ok(None) };
                let MemberStatus::Live(record) = view.by_writer_key(writer, clock()) else { return Ok(None) };
                let valid_before = view.refresh_by().min(record.expires_at_millis);
                Ok(Some((record, valid_before)))
            }
        };
        let observed: Result<_> = tokio::select! {
            biased;
            () = deadline.elapsed() => return Ok(HomeWriter::Unknown),
            observed = resolve => observed,
        };
        let Some((record, valid_before)) = observed? else { return Ok(HomeWriter::Unknown) };
        if deadline.expired() || clock() >= valid_before { return Ok(HomeWriter::Unknown); }
        Ok(home_writer_of(WriterPeer::observed(cell, pool, &record, valid_before)))
    }

    /// The best ranked node other than `source` that reads every schema in `admitted`. Without `admitted` the source could not
    /// tell, and the look before the successor's seal answers for the schemas.
    pub fn handoff_successor(
        &self, cell: &Cell, pool: &Pool, key: &str, source: &NodeId, now: Millis, admitted: Option<&AdmittedSchemas>,
    ) -> Option<WriterPeer> {
        self.ranked_writer_peers(cell, pool, key, now, admitted).into_iter().find(|candidate| candidate.node != *source)
    }

    /// The nodes that a move away from `source` may go to, best placed first: [`Self::handoff_successor`] and those after it.
    pub fn handoff_successors(
        &self, cell: &Cell, pool: &Pool, key: &str, source: &NodeId, now: Millis, admitted: Option<&AdmittedSchemas>,
    ) -> Vec<WriterPeer> {
        self.ranked_writer_peers(cell, pool, key, now, admitted).into_iter().filter(|candidate| candidate.node != *source).collect()
    }

    pub(crate) fn ranked_writer_peers(
        &self, cell: &Cell, pool: &Pool, key: &str, now: Millis, schemas: Option<&AdmittedSchemas>,
    ) -> Vec<WriterPeer> {
        let Some(view) = self.pool(pool) else { return Vec::new() };
        view.writer_peers(cell, pool, key, now, schemas)
    }

    pub fn resolve_followers(
        &self, scope: &rtdb_identity_records::PoolAddress, key: &str, now: Millis, width: usize, ticket: u64,
    ) -> Vec<FollowerPeer> {
        let Some(view) = self.pool(&Pool::new(scope.pool())) else { return Vec::new() };
        let mut placed: Vec<_> = view.followers(key, now, None).into_iter().take(width)
            .map(|candidate| FollowerPeer {
                scope: scope.clone(),
                addr: candidate.record.addr().to_owned(),
                node: candidate.key.node,
                valid_before: view.refresh_by().min(candidate.record.expires_at_millis),
            })
            .collect();
        if !placed.is_empty() {
            let first = (ticket % placed.len() as u64) as usize;
            placed.rotate_left(first);
        }
        placed
    }

    pub fn resolve_workers(&self, scope: &rtdb_identity_records::PoolAddress, now: Millis) -> Vec<WorkerPeer> {
        let Some(view) = self.fresh_workers(scope, now) else { return Vec::new() };
        view.workers.iter().filter_map(|record| {
            if !record.is_worker(now) { return None; }
            let node = node_uuid(record.node.as_str())?;
            Some(WorkerPeer {
                scope: scope.clone(),
                node,
                addr: record.addr().to_owned(),
                valid_before: membership_step::worker_deadline(view.refresh_by(), record.expires_at_millis),
            })
        }).collect()
    }

    fn fresh_workers(&self, scope: &rtdb_identity_records::PoolAddress, now: Millis) -> Option<Arc<PoolView>> {
        self.pool(&Pool::new(scope.pool())).filter(|view| view.is_fresh(now))
    }

    pub fn still_routes_worker(&self, worker: &WorkerPeer, now: Millis) -> bool {
        now < worker.valid_before && self.fresh_workers(&worker.scope, now).is_some_and(|view| {
            view.workers.iter().any(|record| membership_step::worker_route(
                record.is_worker(now), record.addr() == worker.addr, node_uuid(record.node.as_str()) == Some(worker.node),
            ))
        })
    }

    /// Admits a TLS-authenticated writer of `pool` against its exact advertisement after the read settles.
    pub async fn admits_data_peer(
        records: &ControlRecords, cell: &Cell, pool: &Pool, wall: &dyn WallClock, peer: &rtdb_identity_records::Certified,
    ) -> Result<bool> {
        Self::admits_advertised(records, cell, pool, wall, peer, AdmitAs::Writer).await
    }

    /// Whether a TLS-authenticated peer is a live reader of this pool that writes nothing: a read follower or an
    /// analytical reader whose member record names the role its certificate does.
    pub async fn admits_reader(
        records: &ControlRecords, cell: &Cell, pool: &Pool, wall: &dyn WallClock, peer: &rtdb_identity_records::Certified,
    ) -> Result<bool> {
        Self::admits_advertised(records, cell, pool, wall, peer, AdmitAs::Reader).await
    }

    async fn admits_advertised(
        records: &ControlRecords, cell: &Cell, pool: &Pool, wall: &dyn WallClock, peer: &rtdb_identity_records::Certified, admit: AdmitAs,
    ) -> Result<bool> {
        let certificate = certificate(peer);
        if !may_look_up(admit, place(cell, pool, peer), certificate) {
            return Ok(false);
        }
        let advertisement = records.read_member(pool, &NodeId::new(peer.node.to_string())).await?;
        let now = rtdb_cell_registers::timing::wall_millis(wall);
        Ok(advertisement.is_some_and(|member| {
            admits(admit, certificate, recorded(&member.value, peer), member.value.expires_at_millis > now)
        }))
    }

    /// Whether `peer` is a live writer of its own data pool of `cell`, which need not be the reader's. A node may not read
    /// the member records of another pool, so this reads the view that the pool published. A pool that published none is
    /// refused, and its nodes ask again.
    pub async fn admits_published_peer(
        records: &ControlRecords, cell: &Cell, wall: &dyn WallClock, peer: &rtdb_identity_records::Certified,
    ) -> Result<bool> {
        let (pool, certificate) = (Pool::new(peer.scope.pool()), certificate(peer));
        if !may_look_up(AdmitAs::Writer, place(cell, &pool, peer), certificate) {
            return Ok(false);
        }
        let Some(view) = Self::published(records, &pool).await? else { return Ok(false) };
        let now = rtdb_cell_registers::timing::wall_millis(wall);
        Ok(match view.by_node(&NodeId::new(peer.node.to_string()), now) {
            MemberStatus::Live(member) => admits(AdmitAs::Writer, certificate, recorded(&member, peer), true),
            MemberStatus::Absent | MemberStatus::Unknown => false,
        })
    }

    /// Whether `peer` is a Control process of `cell` that the current roster holds as live.
    pub async fn admits_control(
        records: &ControlRecords, cell: &Cell, wall: &dyn WallClock, peer: &rtdb_identity_records::Certified,
    ) -> Result<bool> {
        Ok(Self::control_lease(records, cell, wall, peer).await?.is_some())
    }

    /// Whether the certificate of `peer` lets the entry of a Control process of `cell` admit it at all.
    pub fn certified_control(cell: &Cell, peer: &rtdb_identity_records::Certified) -> bool {
        may_look_up(AdmitAs::Control, place(cell, &Pool::new(rtdb_identity_records::CONTROL_POOL), peer), certificate(peer))
    }

    /// Whether an entry of the roster that was read before still admits `peer`. `within_read` says that less time has
    /// passed since the read than its lease had left then.
    pub fn held_entry_admits(cell: &Cell, peer: &rtdb_identity_records::Certified, expires_at: Millis, now: Millis, within_read: bool) -> bool {
        Self::certified_control(cell, peer)
            && admits(AdmitAs::Control, certificate(peer), Recorded::Control, lease_runs(expires_at, now, within_read))
    }

    /// When the lease of `peer`, a Control process of `cell`, ends by the current roster. `None` where no live entry admits it.
    pub async fn control_lease(
        records: &ControlRecords, cell: &Cell, wall: &dyn WallClock, peer: &rtdb_identity_records::Certified,
    ) -> Result<Option<Millis>> {
        let certificate = certificate(peer);
        if !Self::certified_control(cell, peer) {
            return Ok(None);
        }
        let node = NodeId::new(peer.node.to_string());
        let members = Self::resolve_control(records, wall, ControlQuery::Exact(&node)).await?;
        let now = rtdb_cell_registers::timing::wall_millis(wall);
        Ok(members.first()
            .filter(|member| admits(AdmitAs::Control, certificate, Recorded::Control, member.live_at(now)))
            .map(ControlMember::expires_at))
    }

    pub fn pool(&self, pool: &Pool) -> Option<Arc<PoolView>> { self.pools.read().get(pool).cloned() }

    /// Every pool this membership has loaded.
    pub fn pools(&self) -> Vec<Arc<PoolView>> { self.pools.read().values().cloned().collect() }

    pub fn pool_views(&self) -> Vec<(Pool, Arc<PoolView>)> {
        self.pools.read().iter().map(|(pool, view)| (pool.clone(), view.clone())).collect()
    }

    /// One circular window after the durable probe cursor, without copying every view.
    pub fn receipt_probe_window(&self, after: Option<&str>, limit: usize) -> Vec<Pool> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let pools = self.pools.read();
        let cursor = Pool::new(after.unwrap_or_default());
        pools.range((Excluded(&cursor), Unbounded))
            .chain(pools.range((Unbounded, Included(&cursor))))
            .filter(|(pool, _)| pool.as_str() != rtdb_identity_records::CONTROL_POOL)
            .take(limit)
            .map(|(pool, _)| pool.clone())
            .collect()
    }

    pub fn changes(&self) -> tokio::sync::watch::Receiver<()> { self.changed.subscribe() }

    /// Resolve a routing demand through the latest joined publication and one shared bounded probe.
    pub(crate) async fn resolve_dispatch(
        self: &Arc<Self>, registers: &Registers, wall: &Arc<dyn WallClock>,
        query: DispatchQuery<'_>, budget: &DispatchBudget,
    ) -> DispatchResolution {
        let mut published = self.changes();
        for _ in 0..2 {
            if budget.expired() { break; }
            if let Some(peers) = self.live_dispatch_peers(&query, wall.as_ref(), budget) {
                return DispatchResolution::Live(peers);
            }
            let probe = self.dispatch_probe(registers, query.pool, budget);
            let (mut observed, mut work, mut settlement) = (probe.observed.clone(), probe.settled.clone(), None);
            while !budget.expired() && (settlement.is_some() || !probe.budget.expired()) {
                let mut retry = false;
                if let Some(done) = self.step_dispatch_probe(&probe, &mut observed, settlement, wall.as_ref(), &query, budget, &mut retry) {
                    if retry { break; }
                    return done;
                }
                tokio::select! {
                    biased;
                    () = budget.elapsed() => return DispatchResolution::Unknown,
                    () = probe.budget.elapsed() => break,
                    result = &mut work, if settlement.is_none() => settlement = Some(result),
                    Ok(()) = observed.changed() => {},
                    Ok(()) = published.changed() => {},
                }
            }
        }
        DispatchResolution::Unknown
    }

    fn live_dispatch_peers(&self, query: &DispatchQuery<'_>, wall: &dyn WallClock, budget: &DispatchBudget) -> Option<Vec<WriterPeer>> {
        let now = rtdb_cell_registers::timing::wall_millis(wall);
        let peers = self.ranked_writer_peers(query.cell, query.pool, query.key, now, query.schemas);
        (!peers.is_empty() && !budget.expired()).then_some(peers)
    }

    #[allow(clippy::too_many_arguments)]
    fn step_dispatch_probe(
        &self, probe: &DispatchProbe, observed: &mut tokio::sync::watch::Receiver<Vec<MemberRecord>>,
        settlement: Option<ProbeCoverage>, wall: &dyn WallClock, query: &DispatchQuery<'_>,
        budget: &DispatchBudget, retry: &mut bool,
    ) -> Option<DispatchResolution> {
        let now = rtdb_cell_registers::timing::wall_millis(wall);
        let view = self.pool(query.pool);
        if let Some(resolved) = Self::check_probe_live(view.as_deref(), observed, query, now, budget) {
            return Some(resolved);
        }
        let coverage = settlement?;
        match Self::judge_probe_settlement(view.as_deref(), query, now, budget, probe, coverage) {
            DispatchStepOutcome::NoEligibleMember => Some(DispatchResolution::NoEligibleMember),
            DispatchStepOutcome::RetryOuter => { *retry = true; Some(DispatchResolution::Unknown) }
            DispatchStepOutcome::ContinueWait => None,
        }
    }

    fn check_probe_live(
        view: Option<&PoolView>, observed: &mut tokio::sync::watch::Receiver<Vec<MemberRecord>>,
        query: &DispatchQuery<'_>, now: Millis, budget: &DispatchBudget,
    ) -> Option<DispatchResolution> {
        if let Some(view) = view {
            let peers = view.writer_peers(query.cell, query.pool, query.key, now, query.schemas);
            if !peers.is_empty() && !budget.expired() { return Some(DispatchResolution::Live(peers)); }
        }
        match Self::check_observed_peers(observed, query, now, budget) {
            DispatchResolution::Live(peers) => Some(DispatchResolution::Live(peers)),
            _ => None,
        }
    }

    fn check_observed_peers(
        observed: &mut tokio::sync::watch::Receiver<Vec<MemberRecord>>,
        query: &DispatchQuery<'_>, now: Millis, budget: &DispatchBudget,
    ) -> DispatchResolution {
        let candidates = observed.borrow_and_update().iter().cloned().map(Candidate::of).collect();
        let peers: Vec<_> = placement_order(query.key, candidates, now, query.schemas).into_iter()
            .filter_map(|candidate| WriterPeer::observed(query.cell, query.pool, &candidate.record, candidate.record.expires_at_millis))
                    .collect();
                if !peers.is_empty() && !budget.expired() { return DispatchResolution::Live(peers); }
        DispatchResolution::Unknown
    }

    fn judge_probe_settlement(
        view: Option<&PoolView>, query: &DispatchQuery<'_>, now: Millis,
        budget: &DispatchBudget, probe: &DispatchProbe, coverage: ProbeCoverage,
    ) -> DispatchStepOutcome {
        let complete_pub_empty = view.is_some_and(|view| {
            view.is_fresh(now) && view.coverage().is_complete()
                && !view.records().iter().any(|member| member.is_candidate(now, query.schemas))
        });
        membership_step::dispatch_settlement_outcome(
            budget.expired(), coverage == ProbeCoverage::Complete, complete_pub_empty, probe.budget.expired(),
        )
    }

    fn dispatch_probe(
        self: &Arc<Self>, registers: &Registers, pool: &Pool, budget: &DispatchBudget,
    ) -> Arc<DispatchProbe> {
        let mut probes = self.dispatch_probes.lock();
        let prior = probes.get(pool).and_then(Weak::upgrade);
        if let Some(probe) = &prior && !probe.budget.expired() { return Arc::clone(probe); }
        let membership = Arc::clone(self);
        let registers = registers.clone();
        let scoped_pool = pool.clone();
        let (progress, observed) = tokio::sync::watch::channel(Vec::new());
        let caller = budget.clone();
        let settled = async move {
            let authority = async {
                if let Err(error) = membership.refresh_authority(&registers, &scoped_pool).await {
                    tracing::warn!(pool = %scoped_pool, code = error.code.name, "Could not load the pool membership summary");
                }
            };
            let records = registers.control_records();
            let direct = records.observe_member_page(&scoped_pool, caller.register_deadline(), |member| {
                progress.send_modify(|observed| observed.push(member));
            });
            let work = async {
                let ((), direct) = futures::join!(authority, direct);
                match direct {
                    Ok(coverage) => coverage,
                    Err(error) => {
                        tracing::warn!(pool = %scoped_pool, code = error.code.name, "Could not complete the membership probe");
                        ProbeCoverage::Incomplete
                    }
                }
            };
            caller.run(work).await.unwrap_or(ProbeCoverage::Incomplete)
        }.boxed().shared();
        let probe = Arc::new(DispatchProbe { membership: Arc::downgrade(self), pool: pool.clone(), budget: budget.clone(), observed, settled });
        probes.insert(pool.clone(), Arc::downgrade(&probe));
        drop(probes);
        drop(prior);
        probe
    }

    pub(crate) fn replace(&self, pool: &Pool, current: Option<&PoolView>, next: Option<PoolView>) {
        let mut pools = self.pools.write();
        let held = pools.get(pool).map(|view| view.version);
        let install = next.as_ref().map(|view| should_install_snapshot(held, view.version));
        if !membership_step::replace_view(held, current.map(|view| view.version), install) { return; }
        match next {
            Some(next) => { pools.insert(pool.clone(), Arc::new(next)); }
            None => { pools.remove(pool); }
        }
        drop(pools);
        self.changed.send_replace(());
    }

    pub(crate) async fn refresh_authority(&self, registers: &Registers, pool: &Pool) -> Result<()> {
        let current = self.pool(pool);
        let records = registers.control_records();
        match records.read_membership_summary(pool, current.as_ref().map(|view| &view.tag)).await? {
            RegisterRead::Changed(summary) => {
                if !membership_step::summary_advances(current.as_ref().map(|view| view.version), summary.value.version) { return Ok(()); }
                let view = Self::load(&records, pool, current.as_deref(), summary).await?;
                self.replace(pool, current.as_deref(), Some(view));
            }
            RegisterRead::Missing => self.replace(pool, current.as_deref(), None),
            RegisterRead::Unchanged => {}
        }
        Ok(())
    }

    /// Reads the pool’s published view without reading its private member registers.
    pub async fn published(records: &ControlRecords, pool: &Pool) -> Result<Option<PoolView>> {
        match records.read_membership_summary(pool, None).await? {
            RegisterRead::Changed(summary) => Self::load(records, pool, None, summary).await.map(Some),
            RegisterRead::Missing | RegisterRead::Unchanged => Ok(None),
        }
    }

    /// The view `summary` names: `current` caught up through the retained log when the log still holds every entry
    /// after it, and otherwise the summary's checkpoint and the entries after that. Every read runs concurrently.
    async fn load(
        records: &ControlRecords, pool: &Pool, current: Option<&PoolView>, summary: Tagged<MembershipSummaryRecord>,
    ) -> Result<PoolView> {
        let Tagged { value: summary, tag } = summary;
        if let Some(view) = current
            && (summary.log_floor..=summary.through).contains(&view.through())
            && let Some(deltas) = records.read_membership_deltas(pool, view.through(), summary.through).await?
        {
            return view.advanced(tag, summary, deltas);
        }
        let retired = || Anomaly::from_code(
            rtdb_cell_registers::errors::MEMBERSHIP_LOG,
            format!("Membership checkpoint {} of {pool} was retired while it was read", summary.checkpoint),
        );
        let checkpoint = records.read_membership_view(pool, summary.checkpoint).await?.ok_or_else(retired)?;
        let deltas = records.read_membership_deltas(pool, summary.checkpoint, summary.through).await?.ok_or_else(retired)?;
        PoolView::checkpointed(tag, summary, checkpoint, deltas)
    }

    #[cfg(feature = "network")]
    async fn gossip_with(
        &self, records: &ControlRecords, client: &MembershipClient, pool: &Pool, targets: Vec<Candidate>, wall: &dyn WallClock,
    ) -> bool {
        let current = self.pool(pool);
        for target in targets {
            let result = Self::follow_target(records, client, pool, &target, current.as_deref(), wall).await;
            if self.apply_follow(pool, current.as_deref(), &target, result) { return true; }
        }
        false
    }

    #[cfg(feature = "network")]
    fn apply_follow(&self, pool: &Pool, current: Option<&PoolView>, target: &Candidate, result: Result<Option<PoolView>>) -> bool {
        use membership_step::Progress;
        match membership_step::follow_progress(result) {
            Progress::Install(next) => {
                self.replace(pool, current, Some(next));
                true
            }
            Progress::Current => true,
            Progress::Retry(error) => {
                tracing::debug!(code = error.code.name, node = %target.key.node, "Could not follow pool membership peer");
                false
            }
        }
    }

    #[cfg(feature = "network")]
    async fn follow_target(
        records: &ControlRecords, client: &MembershipClient, pool: &Pool, target: &Candidate,
        current: Option<&PoolView>, wall: &dyn WallClock,
    ) -> Result<Option<PoolView>> {
        match client.follow(pool, target, current, wall).await? {
            gossip::Followed::Unchanged => Ok(None),
            gossip::Followed::Advanced(next) => Ok(Some(next)),
            gossip::Followed::Behind(summary) => Self::load(records, pool, current, summary).await.map(Some),
        }
    }

    #[cfg(feature = "network")]
    async fn follow(&self, registers: &Registers, client: &MembershipClient, pool: &Pool, reader: &str, wall: &dyn WallClock) -> Result<()> {
        let records = registers.control_records();
        let now = wall.now().as_millis().max(0);
        if let Some(view) = self.pool(pool)
            && view.is_fresh(now)
            && self.gossip_with(&records, client, pool, view.gossip_targets(pool, reader, now), wall).await
        { return Ok(()); }
        self.refresh_authority(registers, pool).await
    }

    #[cfg(feature = "network")]
    pub async fn refresh_node(
        &self, registers: &Registers, client: &MembershipClient, pool: &Pool, node: &NodeId,
        wall: &dyn WallClock, heartbeat: Duration, draining: bool,
    ) -> Result<()> {
        let current = self.pool(pool);
        let now = wall.now().as_millis().max(0);
        match Self::refresh_action(current.as_deref(), pool, node, now, draining) {
            RefreshAction::Follow => self.follow(registers, client, pool, node.as_str(), wall).await,
            RefreshAction::RefreshThenRecover => self.refresh_then_recover(registers, client, pool, node, wall, heartbeat).await,
            RefreshAction::RefreshAndCheckPublish => self.refresh_and_maybe_publish(registers, client, pool, node, wall, heartbeat).await,
        }
    }

    #[cfg(feature = "network")]
    fn refresh_action(current: Option<&PoolView>, pool: &Pool, node: &NodeId, now: Millis, draining: bool) -> RefreshAction {
        membership_step::refresh_tick(draining, current.map(|view| {
            (view.is_fresh(now), view.refreshers(pool, now).any(|c| c.key.node == *node))
        }))
    }

    #[cfg(feature = "network")]
    async fn refresh_then_recover(
        &self, registers: &Registers, client: &MembershipClient, pool: &Pool, node: &NodeId,
        wall: &dyn WallClock, heartbeat: Duration,
    ) -> Result<()> {
        self.refresh_authority(registers, pool).await?;
        let current = self.pool(pool);
        let now = wall.now().as_millis().max(0);
        match Self::refresh_action(current.as_deref(), pool, node, now, false) {
            RefreshAction::RefreshThenRecover =>
                self.publish(registers, pool, current.as_deref(), Some(node), wall, client.monotonic(), heartbeat).await,
            RefreshAction::RefreshAndCheckPublish =>
                self.refresh_and_maybe_publish(registers, client, pool, node, wall, heartbeat).await,
            RefreshAction::Follow => self.follow(registers, client, pool, node.as_str(), wall).await,
        }
    }

    #[cfg(feature = "network")]
    async fn refresh_and_maybe_publish(
        &self, registers: &Registers, client: &MembershipClient, pool: &Pool, node: &NodeId,
        wall: &dyn WallClock, heartbeat: Duration,
    ) -> Result<()> {
        self.refresh_authority(registers, pool).await?;
        let current = self.pool(pool);
        let now = wall.now().as_millis().max(0);
        let facts = current.as_ref().map(|view| {
            let fresh = view.is_fresh(now);
            let first = view.refreshers(pool, now).next().map(|first| &first.key.node) == Some(node);
            let skip = membership_step::should_skip_publish(
                fresh, view.coverage().is_complete(), view.refresh_by(), now, rtdb_cell_registers::timing::millis(heartbeat), first,
            );
            (fresh, skip)
        });
        let Some(recover) = membership_step::publication(facts) else { return Ok(()) };
        let recovering = recover.then_some(node);
        self.publish(registers, pool, current.as_deref(), recovering, wall, client.monotonic(), heartbeat).await
    }

    async fn fold_pending_deltas(
        records: &ControlRecords, pool: &Pool, current: Option<&PoolView>,
    ) -> Result<(Adverts, RetainedLog)> {
        let (mut adverts, mut log) = current.map_or_else(
            || (Adverts::empty(), RetainedLog { floor: 0, entries: Vec::new() }),
            |view| (view.adverts.clone(), view.log.clone()),
        );
        while let Some(delta) = records.read_membership_delta(pool, log.through() + 1).await? {
            adverts = adverts.applied(&delta);
            log.push(delta)?;
        }
        Ok((adverts, log))
    }

    /// Publishes the pool's membership as the refresher: folds any log entries past `current` (written by a refresher
    /// whose summary lost its CAS), appends one log entry with the advertisement changes the member records show,
    /// writes a checkpoint every [`COMPACT_EVERY`] entries, and publishes observed leases and census coverage.
    /// Losing the race for a log version or for the summary publishes nothing; the next round starts from the winner.
    async fn publish(
        &self, registers: &Registers, pool: &Pool, current: Option<&PoolView>,
        recovering: Option<&NodeId>, wall: &dyn WallClock, clock: &dyn Monotonic, heartbeat: Duration,
    ) -> Result<()> {
        let records = registers.control_records();
        let (mut adverts, mut log) = Self::fold_pending_deltas(&records, pool, current).await?;
        let request = build_census_request(&adverts, recovering);
        let census = records.list_members(pool, request, clock).await?;
        let mut members = census.members;
        let now = wall.now().as_millis().max(0);
        if !recovery_owner_present(recovering, &members, now) { return Ok(()); }
        members.retain(|record| record.expires_at_millis > now);
        let changes = adverts.changes_to(&members, &census.unresolved);
        if !Self::append_changes(&records, pool, &mut adverts, &mut log, changes).await? { return Ok(()); }
        self.publish_summary(&records, pool, current, adverts, log, members, census.coverage, now, heartbeat).await
    }

    async fn append_changes(
        records: &ControlRecords, pool: &Pool, adverts: &mut Adverts, log: &mut RetainedLog, changes: Vec<MemberChange>,
    ) -> Result<bool> {
        let Some(version) = membership_step::delta_needed(changes.len(), log.through()) else { return Ok(true) };
        let delta = MembershipDelta { version, changes };
        if records.append_membership_delta(pool, &delta).await?.applied().is_none() { return Ok(false); }
        *adverts = adverts.applied(&delta);
        log.push(delta)?;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_summary(
        &self, records: &ControlRecords, pool: &Pool, current: Option<&PoolView>,
        adverts: Adverts, log: RetainedLog, members: Vec<MemberRecord>,
        census_coverage: CensusCoverage, now: Millis, heartbeat: Duration,
    ) -> Result<()> {
        let through = log.through();
        let prior = current.map(|view| view.summary.as_ref());
        let (version, checkpoint, log_floor) = membership_step::summary_base(
            prior.map(|summary| (summary.version, summary.checkpoint, summary.log_floor)),
        );
        let plan = membership_step::compaction_plan(through, checkpoint, log_floor, COMPACT_EVERY);
        if plan.compacts {
            records.write_membership_view(pool, through, adverts.iter().cloned()).await?;
        }
        let summary = SummaryCoverage(census_coverage).record(version, through, &plan, prior, now, heartbeat, &members);
        let applied = records.put_membership_summary(pool, current.map(|view| &view.tag), &summary).await?.applied();
        let Some(tag) = applied else { return Ok(()) };
        self.replace(pool, current, Some(PoolView::new(tag, summary, adverts, log)?));
        if plan.compacts {
            records.retire_membership(pool, plan.log_floor, plan.log_floor).await?;
        }
        Ok(())
    }
}

impl SummaryCoverage {
    fn record(
        self, version: u64, through: u64, plan: &membership_step::CompactionPlan,
        prior: Option<&MembershipSummaryRecord>, now: Millis, heartbeat: Duration, members: &[MemberRecord],
    ) -> MembershipSummaryRecord {
        let refresh_by_millis = membership_step::next_refresh_deadline(
            now, rtdb_cell_registers::timing::millis(heartbeat), prior.map(|summary| summary.refresh_by_millis),
        );
        let mut leases: Vec<_> = members.iter().map(MemberRecord::lease).collect();
        leases.sort_by(|a, b| a.node.cmp(&b.node));
        MembershipSummaryRecord {
            version, coverage: self.coverage, through, checkpoint: plan.checkpoint, log_floor: plan.log_floor,
            updated_at_millis: now, refresh_by_millis, leases,
        }
    }
}

struct SummaryCoverage {
    coverage: CensusCoverage,
}

#[allow(non_snake_case)]
fn SummaryCoverage(coverage: CensusCoverage) -> SummaryCoverage {
    SummaryCoverage { coverage }
}

fn home_writer_of(peer: Option<WriterPeer>) -> HomeWriter {
    match peer { Some(peer) => HomeWriter::Live(peer), None => HomeWriter::Unknown }
}

fn recovery_owner_present(recovering: Option<&NodeId>, members: &[MemberRecord], now: Millis) -> bool {
    recovering.is_none_or(|node| members.iter().any(|member| member.node == *node && member.is_candidate(now, None)))
}

fn build_census_request(adverts: &Adverts, recovering: Option<&NodeId>) -> MemberCensusRequest {
    let known = adverts.iter().map(|advert| advert.node.clone()).collect();
    match recovering {
        Some(node) => MemberCensusRequest::Recover { owner: node.clone(), prior: known },
        None => MemberCensusRequest::Enumerate(known),
    }
}

#[cfg(feature = "network")]
use rtdb_cell_registers::passes::Ticks;

#[cfg(feature = "network")]
pub async fn run_pool(membership: &Membership, registers: &Registers, client: &MembershipClient, pool: &Pool, reader: &str, wall: &dyn WallClock, cancellation: CancellationToken) {
    let mut ticks = Ticks::new(client.monotonic(), POLL_EVERY);
    cancellation.run_until_cancelled(async {
        loop {
            ticks.tick().await;
            if let Err(error) = membership.follow(registers, client, pool, reader, wall).await {
                tracing::warn!(code = error.code.name, %pool, "Could not follow pool membership");
            }
        }
    }).await;
}

/// Keeps the views of every pool of the cell until cancelled, which drops a round where it stands.
#[cfg(feature = "network")]
pub async fn run_cell(
    membership: &Membership, registers: &Registers, client: &MembershipClient, wall: &dyn WallClock,
    entropy: &dyn bijection_effects::Entropy, cancellation: CancellationToken,
) -> Result<()> {
    let reader = uuid::Uuid::from_bytes(rtdb_effects::entropy::uuid_from(entropy).map_err(|_| rtdb_value::errors::entropy_failed())?).to_string();
    let reader = CellReader { membership, registers, client, wall, reader, pools: Mutex::default() };
    let reader = &reader;
    let clock = client.monotonic();
    let timers = (Ticks::new(clock, DISCOVER_EVERY), Ticks::new(clock, Duration::from_millis(100)), Ticks::new(clock, POLL_EVERY));
    let due = stream::unfold(timers, |(mut discovery, mut bootstrap, mut ticks)| async move {
        let needs_bootstrap = reader.needs_bootstrap();
        let round = tokio::select! {
            biased;
            _ = discovery.tick() => Round::Discover,
            _ = bootstrap.tick(), if needs_bootstrap => Round::Discover,
            _ = ticks.tick() => Round::Follow,
        };
        Some((RoundNews::Due(round), (discovery, bootstrap, ticks)))
    });
    cancellation.run_until_cancelled(drive(Rounds::Resting, due, |round| async move {
        match round {
            Round::Discover => reader.discover().await,
            Round::Follow => {
                let known = reader.pools.lock().iter().cloned().collect();
                reader.follow(known).await;
            }
        }
        RoundNews::Ended
    })).await;
    Ok(())
}

/// What the rounds of [`run_cell`] read and change. One round runs at a time.
#[cfg(feature = "network")]
struct CellReader<'a> {
    membership: &'a Membership,
    registers: &'a Registers,
    client: &'a MembershipClient,
    wall: &'a dyn WallClock,
    reader: String,
    pools: Mutex<BTreeSet<Pool>>,
}

#[cfg(feature = "network")]
impl CellReader<'_> {
    /// Whether the view of `pool` still misses members. The control pool has no such view.
    fn is_incomplete(&self, pool: &Pool) -> bool {
        let view = self.membership.pool(pool);
        let complete = view.as_ref().is_some_and(|v| v.coverage().is_complete());
        membership_step::pool_view_incomplete(pool.as_str() == "control", view.is_some(), complete)
    }

    fn needs_bootstrap(&self) -> bool {
        let pools = self.pools.lock();
        pools.iter().all(|pool| pool.as_str() == "control") || pools.iter().any(|pool| self.is_incomplete(pool))
    }

    fn remove_missing(&self, found: &BTreeSet<Pool>) {
        let removed = {
            let mut views = self.membership.pools.write();
            let previous = views.len();
            views.retain(|pool, _| found.contains(pool));
            views.len() != previous
        };
        if removed { self.membership.changed.send_replace(()); }
    }

    /// Reads which pools the cell has, drops the views of the others, and follows the new and the incomplete ones.
    async fn discover(&self) {
        let found: BTreeSet<Pool> = match self.registers.control_records().membership_pools().await {
            Ok(found) => found.into_iter().collect(),
            Err(error) => {
                tracing::warn!(code = error.code.name, "Could not discover cell pools");
                return;
            }
        };
        let known = std::mem::replace(&mut *self.pools.lock(), found.clone());
        self.remove_missing(&found);
        self.follow(found.into_iter().filter(|pool| membership_step::discover_pool(known.contains(pool), || self.is_incomplete(pool))).collect()).await;
    }

    async fn follow(&self, pools: Vec<Pool>) {
        stream::iter(pools).for_each_concurrent(CELL_REFRESH_CONCURRENCY, |pool| async move {
            if let Err(error) = self.membership.follow(self.registers, self.client, &pool, &self.reader, self.wall).await {
                tracing::warn!(code = error.code.name, %pool, "Could not follow pool membership");
            }
        }).await;
    }
}

#[cfg(feature = "test-fixtures")]
impl Membership {
    pub fn install_fixture(&self, pool: &Pool, current: Option<&PoolView>, next: PoolView) {
        self.replace(pool, current, Some(next));
    }
}

#[cfg(any(test, feature = "test-fixtures"))]
impl PoolView {
    /// A view of `pool` whose summary is `version`, published at `updated_at` and fresh until `refresh_by`, advertising and
    /// leasing exactly `members`.
    #[allow(clippy::expect_used, reason = "Only simulations and tests link it.")]
    pub fn published(pool: &Pool, version: u64, updated_at: Millis, refresh_by: Millis, members: Vec<MemberRecord>) -> Self {
        let adverts = Adverts::of(members.iter().map(MemberRecord::advert));
        let mut leases: Vec<_> = members.iter().map(MemberRecord::lease).collect();
        leases.sort_by(|a, b| a.node.cmp(&b.node));
        let summary = MembershipSummaryRecord {
            version, coverage: CensusCoverage::Enumerated(0), through: 0, checkpoint: 0, log_floor: 0, updated_at_millis: updated_at, refresh_by_millis: refresh_by, leases,
        };
        let key = ControlRecords::membership_summary_key(pool).expect("the pool names a register");
        Self::new(Tag::told_by_peer(&key, format!("summary-{version}")), summary, adverts, RetainedLog { floor: 0, entries: Vec::new() })
            .expect("a published view at log version 0")
    }
}

#[cfg(test)]
mod tests {
    use rtdb_identity::local::LocalAuthority;
    use rtdb_cell_registers::records::MemberRole;

    use rtdb_store::register::Expected;

    use super::*;

    const HEARTBEAT: Duration = Duration::from_secs(10);

    fn view(refresh_by: Millis, members: Vec<MemberRecord>) -> PoolView {
        PoolView::published(&Pool::new("pool"), 1, 0, refresh_by, members)
    }

    #[test]
    fn refresh_equality_expires_each_publication_projection_before_the_member_lease() {
        let live = node_record("live", 100);
        let snapshot = view(50, vec![live.clone()]);
        let writer = live.writer_key().unwrap();

        assert_eq!(snapshot.by_writer_key(writer, 49), MemberStatus::Live(live.clone()));
        assert_eq!(snapshot.by_node(&live.node, 49), MemberStatus::Live(live.clone()));
        assert_eq!(snapshot.rank("orders", 49, None).len(), 1);
        assert!(snapshot.ranks_first(&live.node, "orders", 49));

        for now in [50, 51] {
            assert_eq!(snapshot.by_writer_key(writer, now), MemberStatus::Unknown);
            assert_eq!(snapshot.by_node(&live.node, now), MemberStatus::Unknown);
            assert!(snapshot.rank("orders", now, None).is_empty());
            assert!(snapshot.seat_candidates(now).is_empty());
            assert!(!snapshot.ranks_first(&live.node, "orders", now));
        }
    }

    #[test]
    fn an_invalid_restored_advertisement_preserves_independent_coverage() {
        let healthy = node_record("healthy", 100);
        let mut invalid = node_record("invalid", 100);
        let MemberRole::Node { addr, .. } = &mut invalid.role else { panic!("a node advertisement") };
        *addr = "node.example:0".into();
        let view = view(50, vec![healthy.clone(), invalid.clone()]);
        assert_eq!(view.by_node(&healthy.node, 10), MemberStatus::Live(healthy));
        assert_eq!(view.by_node(&invalid.node, 10), MemberStatus::Unknown);
        assert_eq!(view.coverage(), CensusCoverage::Incomplete);
    }

    #[test]
    fn concurrent_dispatch_demands_share_the_remaining_probe() {
        let membership = Arc::new(Membership::default());
        let registers = Registers::in_memory();
        let pool = Pool::new("first");
        let first = membership.dispatch_probe(&registers, &pool, &DispatchBudget::standard(&rtdb_effects::system::monotonic()));
        let second = membership.dispatch_probe(&registers, &pool, &DispatchBudget::standard(&rtdb_effects::system::monotonic()));
        assert!(Arc::ptr_eq(&first, &second));
        drop(first);
        assert!(membership.dispatch_probes.lock().contains_key(&pool));
        drop(second);
        assert!(membership.dispatch_probes.lock().is_empty());
    }

    fn follower(node: &str, draining: bool, expires_at: Millis, utilization: f64) -> MemberRecord {
        MemberRecord {
            node: NodeId::new(node),
            instance: Default::default(),
            revision: None,
            zone: "z".into(),
            role: MemberRole::Follower { addr: format!("{node}:1"), cache: None, schemas: Default::default(), draining },
            expires_at_millis: expires_at,
            utilization,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        }
    }

    #[test]
    fn follower_relay_keeps_the_rank_prefix_and_refuses_expired_or_different_peers() {
        use rtdb_identity_records::{Certified, PoolAddress, PoolRole};

        let scope = PoolAddress::new("cell-a", "pool-a").unwrap();
        let pool = Pool::new(scope.pool());
        let early = names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let late = names::NodeId::new(uuid::Uuid::from_u128(2)).unwrap();
        let membership = Membership::default();
        membership.replace(&pool, None, Some(view(50, vec![
            follower(&early.to_string(), false, 40, 0.0),
            follower(&late.to_string(), false, 100, 0.0),
        ])));

        let full = membership.resolve_followers(&scope, "orders", 10, 2, 0);
        assert_eq!(full.len(), 2);
        let single = membership.resolve_followers(&scope, "orders", 10, 1, 1);
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].node(), full[0].node());
        let rotated = membership.resolve_followers(&scope, "orders", 10, 2, 1);
        assert!(rotated.iter().map(FollowerPeer::node).eq(full.iter().rev().map(FollowerPeer::node)));
        assert!(membership.resolve_followers(&scope, "orders", 50, 2, 0).is_empty());

        for (node, cutoff) in [(early, 40), (late, 50)] {
            let node_name = node.to_string();
            let selected = full.iter().find(|peer| peer.node.as_str() == node_name).unwrap();
            let peer = Certified {
                placement: None,
                scope: scope.clone(), role: PoolRole::Follower, node, key: [0; 32],
                not_after: std::time::SystemTime::UNIX_EPOCH,
            };
            assert!(selected.authenticates(&peer, cutoff - 1));
            assert!(!selected.authenticates(&peer, cutoff));
            for different in [
                Certified { node: names::NodeId::new(uuid::Uuid::from_u128(3)).unwrap(), ..peer.clone() },
                Certified { role: PoolRole::Member, ..peer.clone() },
                Certified { scope: PoolAddress::new("cell-b", "pool-a").unwrap(), ..peer.clone() },
                Certified { scope: PoolAddress::new("cell-a", "pool-b").unwrap(), ..peer.clone() },
            ] {
                assert!(!selected.authenticates(&different, cutoff - 1));
            }
        }
    }

    #[test]
    fn an_analytical_reader_takes_no_relayed_read_and_counts_as_no_follower() {
        let scope = rtdb_identity_records::PoolAddress::new("cell-a", "pool-a").unwrap();
        let pool = Pool::new(scope.pool());
        let reader = MemberRecord {
            role: MemberRole::AnalyticalReader {
                addr: "reader:1".into(), cache: None, schemas: Default::default(), draining: false,
            },
            ..follower("reader", false, 100, 0.0)
        };
        assert!(!reader.is_follower(10, None));
        let only_reader = view(1_000, vec![reader.clone()]);
        assert!(only_reader.followers("db", 10, None).is_empty(), "with only a reader the node serves the read");
        assert_eq!(only_reader.live_follower_count(10), 0);
        assert_eq!(only_reader.live_nodes(10).count(), 0);
        let membership = Membership::default();
        membership.replace(&pool, None, Some(view(1_000, vec![reader, follower("f1", false, 100, 0.0)])));
        let relayed = membership.resolve_followers(&scope, "orders", 10, 2, 0);
        assert_eq!(relayed.iter().map(|peer| peer.node().as_str()).collect::<Vec<_>>(), ["f1"]);
    }

    #[test]
    fn a_database_s_reads_are_placed_on_live_undrained_followers_by_rendezvous() {
        let node = MemberRecord {
            node: NodeId::new("writer"),
            instance: Default::default(),
            revision: None,
            zone: "z".into(),
            role: MemberRole::Node {
                writer_key: [1; 32], addr: "writer:1".into(), client: None, serves_cache: false, cache: None, schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: 100,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        let members = vec![
            node, follower("f1", false, 100, 0.0), follower("f2", false, 100, 0.0), follower("f3", false, 100, 0.0),
            follower("drained", true, 100, 0.0), follower("expired", false, 5, 0.0),
        ];
        let placed = view(1_000, members.clone()).followers("db", 10, None);
        let names: Vec<&str> = placed.iter().map(|candidate| candidate.key.node.as_str()).collect();
        assert_eq!(names.len(), 3, "{names:?}");
        assert!(names.iter().all(|name| ["f1", "f2", "f3"].contains(name)), "nodes, drained and expired followers take no reads: {names:?}");
        assert_eq!(view(1_000, members.clone()).followers("db", 10, None), placed, "placement is stable");

        let without_first: Vec<_> = members.iter().filter(|member| member.node.as_str() != names[0]).cloned().collect();
        let replaced = view(1_000, without_first).followers("db", 10, None);
        assert_eq!(replaced, placed[1..].to_vec(), "losing a follower never reorders the others");

        let saturated: Vec<_> = members.iter().cloned().map(|mut member| {
            if member.node.as_str() == names[0] { member.utilization = 1.0; }
            member
        }).collect();
        let deferred = view(1_000, saturated).followers("db", 10, None);
        assert_eq!(deferred.last().unwrap().key.node.as_str(), names[0], "a saturated follower is placed last");
        assert!(view(1_000, Vec::new()).followers("db", 10, None).is_empty(), "with no follower the node serves the read");
    }

    #[test]
    fn a_view_replaces_the_held_one_only_at_an_equal_or_higher_version() {
        let membership = Membership::default();
        let pool = Pool::new("p");
        membership.replace(&pool, None, Some(PoolView::published(&pool, 2, 0, 10, Vec::new())));
        let held = membership.pool(&pool).unwrap();
        membership.replace(&pool, Some(&held), Some(PoolView::published(&pool, 1, 0, 10, Vec::new())));
        assert_eq!(membership.pool(&pool).unwrap().version, 2, "an older view never replaces a newer one");
        membership.replace(&pool, Some(&held), Some(PoolView::published(&pool, 3, 0, 10, Vec::new())));
        assert_eq!(membership.pool(&pool).unwrap().version, 3);
    }

    fn node_record(node: &str, expires_at: Millis) -> MemberRecord {
        MemberRecord {
            node: NodeId::new(node),
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0xaa; 32],
                addr: "[::1]:7000".into(),
                client: None,
                serves_cache: false,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: expires_at,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        }
    }

    #[test]
    fn an_unjoined_lease_withholds_absence_without_hiding_verified_members() {
        let healthy = node_record("healthy", 50);
        let missing = node_record("missing", 50);
        let valid = view(100, vec![healthy.clone(), missing.clone()]);
        let view = PoolView::new(
            valid.tag.clone(), (*valid.summary).clone(), Adverts::of([healthy.advert()]), valid.log.clone(),
        ).unwrap();
        assert_eq!(view.by_node(&healthy.node, 25), MemberStatus::Live(healthy));
        assert_eq!(view.by_node(&missing.node, 25), MemberStatus::Unknown);
        assert_eq!(view.coverage(), CensusCoverage::Incomplete);
    }

    #[test]
    fn an_interrupted_census_still_supplies_positive_member_evidence() {
        let healthy = node_record("node", 50);
        let mut view = view(100, vec![healthy.clone()]);
        Arc::make_mut(&mut view.summary).coverage = CensusCoverage::Incomplete;
        assert_eq!(view.by_node(&healthy.node, 25), MemberStatus::Live(healthy.clone()));
        assert_eq!(view.by_node(&NodeId::new("other"), 25), MemberStatus::Unknown);
        let pool = Pool::new("pool");
        let membership = Membership::default();
        membership.replace(&pool, None, Some(view));
        assert_eq!(membership.placement_capacity(&pool, 25), crate::pool_envelope::PlacementCapacity::Unknown);
    }

    fn node_member(node: &str, expires_at: Millis, draining: bool) -> MemberRecord {
        let mut record = node_record(node, expires_at);
        if let MemberRole::Node { draining: flag, .. } = &mut record.role { *flag = draining; }
        record
    }

    #[test]
    fn seat_candidates_are_the_live_undrained_data_plane_nodes() {
        let worker = MemberRecord {
            role: MemberRole::Worker {
                addr: "localhost:1".into(), serves_cache: false, cache: None, schemas: Default::default(), draining: false,
            },
            ..node_record("worker", 100)
        };
        let members = vec![
            node_member("live-a", 100, false), node_member("live-b", 100, false), node_member("draining", 100, true),
            node_member("expired", 5, false), worker, follower("follower", false, 100, 0.0),
        ];
        let names: Vec<String> = view(100, members).seat_candidates(10).iter().map(|node| node.as_str().to_owned()).collect();
        assert_eq!(names, ["live-a", "live-b"], "a worker, a follower, a draining node and an expired lease are no candidate");
        assert!(view(100, Vec::new()).seat_candidates(10).is_empty(), "an empty pool has none");
    }

    async fn advertise(records: &ControlRecords, pool: &Pool, record: &MemberRecord) {
        let key = records.member_key(pool, &record.node).unwrap();
        let current = records.members().read(&key).await.unwrap().map(|tagged| tagged.tag);
        records.members().cas(Expected::at(&key, current.as_ref()).unwrap(), record).await.unwrap().applied().unwrap();
    }

    #[tokio::test]
    async fn a_failed_dispatch_dial_reopens_the_same_live_writer_at_its_changed_address() {
        let records = Registers::in_memory().control_records();
        let cell = Cell::new("cell");
        let pool = Pool::new("pool");
        let mut advert = node_record("node", 100);
        let initial = WriterPeer::observed(&cell, &pool, &advert, 50).unwrap();
        let wall = rtdb_effects::manual::FixedWall::at_micros(10_000);
        let budget = &DispatchBudget::within(&rtdb_effects::system::monotonic(), HEARTBEAT);
        let reopen = || Membership::reopen_writer_address(&records, &initial, None, wall.as_ref(), budget);

        advertise(&records, &pool, &advert).await;
        assert!(reopen().await.unwrap().is_none());
        let MemberRole::Node { addr, .. } = &mut advert.role else { unreachable!() };
        *addr = "[::1]:8000".into();
        advertise(&records, &pool, &advert).await;
        let current = reopen().await.unwrap().unwrap();
        assert_eq!((current.node(), current.writer(), current.addr(), current.valid_before),
            (initial.node(), initial.writer(), "[::1]:8000", 100));

        let MemberRole::Node { writer_key, .. } = &mut advert.role else { unreachable!() };
        *writer_key = [0xbb; 32];
        advertise(&records, &pool, &advert).await;
        assert!(reopen().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn home_writer_evidence_checks_the_exact_peer_and_expires_before_frame_release() {
        use rtdb_identity_records::{Certified, PoolAddress, PoolRole};

        let registers = Registers::in_memory();
        let records = registers.control_records();
        let cell = Cell::new("cell-a");
        let local = Pool::new("pool-a");
        let remote = Pool::new("pool-b");
        let node = names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let advert = node_record(&node.to_string(), 100);
        advertise(&records, &remote, &advert).await;

        let wall = rtdb_effects::manual::FixedWall::at_micros(10_000);
        let deadline = &DispatchBudget::within(&rtdb_effects::system::monotonic(), HEARTBEAT);
        let writer = advert.writer_key().unwrap();
        assert!(matches!(
            Membership::resolve_home_writer(&records, &cell, &local, &remote, writer, wall.as_ref(), deadline).await.unwrap(),
            HomeWriter::Unknown,
        ));
        let HomeWriter::Live(direct) =
            Membership::resolve_home_writer(&records, &cell, &remote, &remote, writer, wall.as_ref(), deadline).await.unwrap()
        else { panic!("Local advertisement was unresolved") };
        let peer = Certified {
            placement: None,
            scope: PoolAddress::new("cell-a", "pool-b").unwrap(),
            role: PoolRole::Member,
            node,
            key: writer,
            not_after: std::time::SystemTime::UNIX_EPOCH,
        };
        assert!(direct.authenticates(&peer, 99));
        assert!(!direct.authenticates(&peer, 100));

        let summary = MembershipSummaryRecord {
            version: 1, coverage: CensusCoverage::Enumerated(0), through: 1, checkpoint: 1, log_floor: 1,
            updated_at_millis: 0, refresh_by_millis: 50, leases: vec![advert.lease()],
        };
        records.write_membership_view(&remote, 1, [advert.advert()]).await.unwrap();
        records.put_membership_summary(&remote, None, &summary).await.unwrap().applied().unwrap();
        let HomeWriter::Live(held) =
            Membership::resolve_home_writer(&records, &cell, &local, &remote, writer, wall.as_ref(), deadline).await.unwrap()
        else { panic!("Published advertisement was unresolved") };
        assert!(held.authenticates(&peer, 49));
        assert!(!held.authenticates(&peer, 50));
        for different in [
            Certified { key: [0; 32], ..peer.clone() },
            Certified { node: names::NodeId::new(uuid::Uuid::from_u128(2)).unwrap(), ..peer.clone() },
            Certified { role: PoolRole::Follower, ..peer.clone() },
            Certified { scope: PoolAddress::new("cell-a", "pool-a").unwrap(), ..peer.clone() },
            Certified { scope: PoolAddress::new("cell-b", "pool-b").unwrap(), ..peer.clone() },
        ] {
            assert!(!held.authenticates(&different, 49));
        }
        assert!(matches!(
            Membership::resolve_home_writer(&records, &cell, &local, &remote, writer, wall.as_ref(), &DispatchBudget::within(&rtdb_effects::system::monotonic(), Duration::ZERO))
                .await.unwrap(),
            HomeWriter::Unknown,
        ));
    }

    fn hot_writer(cell: &str, pool: &str, version: u64, writer: Digest, node: &NodeId) -> HotWriter {
        let db = rtdb_domain::placement::Scope {
            cell: cell.to_owned().try_into().unwrap(),
            pool: rtdb_domain::placement::PoolId::new("domain".to_owned().try_into().unwrap(), pool.to_owned().try_into().unwrap()),
        }.db(uuid::Uuid::from_u128(7));
        HotWriter::named(db, version, 3, writer, node.clone())
    }

    #[tokio::test]
    async fn the_writers_own_advertisement_key_settles_its_named_absence() {
        let records = Registers::in_memory().control_records();
        let (cell, pool) = (Cell::new("cell-a"), Pool::new("pool-a"));
        let node = NodeId::new(names::NodeId::new(uuid::Uuid::from_u128(5)).unwrap().to_string());
        let writer = [0xaa; 32];
        let wall = rtdb_effects::manual::FixedWall::at_micros(150_000);
        let deadline = &DispatchBudget::within(&rtdb_effects::system::monotonic(), HEARTBEAT);
        let standing = |subject| Membership::exact_writer_standing(&records, &cell, &pool, subject, wall.as_ref(), deadline);
        let subject = hot_writer("cell-a", "pool-a", 4, writer, &node);

        let NamedWriter::Absent(miss) = standing(subject.clone()).await else { panic!("a certified miss is absence") };
        assert!(miss.names(4, writer));
        assert!(!miss.names(5, writer) && !miss.names(4, [0xbb; 32]));

        advertise(&records, &pool, &node_record(node.as_str(), 151)).await;
        assert_eq!(standing(subject.clone()).await, NamedWriter::Live);
        advertise(&records, &pool, &node_record(node.as_str(), 150)).await;
        assert!(matches!(standing(subject.clone()).await, NamedWriter::Absent(_)), "a lease ending at read start is expired");
        let mut other = node_record(node.as_str(), 10_000);
        let MemberRole::Node { writer_key, .. } = &mut other.role else { unreachable!() };
        *writer_key = [0xbb; 32];
        advertise(&records, &pool, &other).await;
        assert!(matches!(standing(subject.clone()).await, NamedWriter::Absent(_)), "the node advertises another writer");

        for foreign in [hot_writer("cell-b", "pool-a", 4, writer, &node), hot_writer("cell-a", "pool-b", 4, writer, &node)] {
            assert_eq!(standing(foreign).await, NamedWriter::Unknown);
        }
        let expired = Membership::exact_writer_standing(
            &records, &cell, &pool, subject, wall.as_ref(), &DispatchBudget::within(&rtdb_effects::system::monotonic(), Duration::ZERO),
        ).await;
        assert_eq!(expired, NamedWriter::Unknown, "a read at its caller cutoff settles nothing");
    }

    #[tokio::test(start_paused = true)]
    async fn a_cached_live_writer_cannot_outlast_the_caller_budget() {
        let records = Registers::in_memory().control_records();
        let (cell, pool) = (Cell::new("cell-a"), Pool::new("pool-a"));
        let node = NodeId::new(names::NodeId::new(uuid::Uuid::from_u128(5)).unwrap().to_string());
        let advert = node_record(node.as_str(), 2_000);
        let subject = hot_writer("cell-a", "pool-a", 4, advert.writer_key().unwrap(), &node);
        let membership = Membership::default();
        membership.replace(&pool, None, Some(view(2_000, vec![advert])));
        let wall = rtdb_effects::manual::FixedWall::at_micros(150_000);
        let budget = DispatchBudget::within(&rtdb_effects::system::monotonic(), HEARTBEAT);
        let standing = || membership.writer_standing(&records, &cell, &pool, subject.clone(), wall.as_ref(), &budget);
        assert_eq!(standing().await, NamedWriter::Live);
        budget.elapsed().await;
        assert_eq!(standing().await, NamedWriter::Unknown);
    }

    #[tokio::test]
    async fn a_renewal_after_the_listed_lease_defeats_the_summary_negative() {
        let records = Registers::in_memory().control_records();
        let (cell, pool) = (Cell::new("cell-a"), Pool::new("pool-a"));
        let node = NodeId::new(names::NodeId::new(uuid::Uuid::from_u128(5)).unwrap().to_string());
        let listed = node_record(node.as_str(), 100);
        let writer = listed.writer_key().unwrap();
        let membership = Membership::default();
        membership.replace(&pool, None, Some(view(2000, vec![listed])));
        advertise(&records, &pool, &node_record(node.as_str(), 3050)).await;
        let wall = rtdb_effects::manual::FixedWall::at_micros(150_000);
        let deadline = &DispatchBudget::within(&rtdb_effects::system::monotonic(), HEARTBEAT);

        assert_eq!(membership.pool(&pool).unwrap().by_writer_key(writer, 150), MemberStatus::Absent);
        let subject = hot_writer("cell-a", "pool-a", 4, writer, &node);
        assert_eq!(membership.writer_standing(&records, &cell, &pool, subject, wall.as_ref(), deadline).await, NamedWriter::Live);
    }

    /// What a binary that knows one schema reads and writes.
    fn one_schema() -> rtdb_history::admission::SchemaInventory {
        struct Known;
        impl rtdb_storage_encoding::schema::Schema for Known {
            const NAME: &'static str = "rtdb.test.Known";
            const ID: rtdb_storage_encoding::schema::SchemaId = rtdb_storage_encoding::schema::SchemaId([8; 32]);
            fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }
            fn try_decode(_: &[u8]) -> Result<Self> { Ok(Self) }
        }
        let mut inventory = rtdb_history::admission::SchemaInventory::default();
        inventory.add::<Known>().unwrap();
        inventory
    }

    #[test]
    fn a_planned_move_goes_only_to_a_node_that_reads_the_admitted_schemas() {
        let (cell, pool, source) = (Cell::new("cell-a"), Pool::new("pool-a"), NodeId::new("source"));
        let inventory = one_schema();
        let admission = AdmittedSchemas::default().admissions(&inventory).unwrap().unwrap();
        let admitted = AdmittedSchemas::default().apply(admission, &inventory).unwrap();
        let reads = |name: &str| {
            let mut record = node_record(name, 100);
            let MemberRole::Node { schemas, .. } = &mut record.role else { unreachable!() };
            *schemas = inventory.advertised();
            record
        };
        let membership = Membership::default();
        membership.replace(&pool, None, Some(view(50, vec![reads("source"), node_record("older", 100), reads("newer")])));
        for key in ["a", "b", "c", "d", "e", "f"] {
            let successor = membership.handoff_successor(&cell, &pool, key, &source, 10, Some(&admitted)).expect("one node can take it");
            assert_eq!(successor.node, NodeId::new("newer"));
        }

        let held = membership.pool(&pool);
        membership.replace(&pool, held.as_deref(), Some(view(50, vec![reads("source"), node_record("older", 100)])));
        assert!(membership.handoff_successor(&cell, &pool, "a", &source, 10, Some(&admitted)).is_none());
        assert!(membership.handoff_successors(&cell, &pool, "a", &source, 10, Some(&admitted)).is_empty());
        assert_eq!(membership.handoff_successor(&cell, &pool, "a", &source, 10, None).unwrap().node, NodeId::new("older"));
    }

    #[test]
    fn ranked_recovery_peers_hold_the_original_publication_deadline() {
        let cell = Cell::new("cell-a");
        let pool = Pool::new("pool-a");
        let membership = Membership::default();
        let held = view(50, vec![node_record("a", 100), node_record("b", 100)]);
        let ordered = held.rank("orders", 49, None);
        membership.replace(&pool, None, Some(held));
        let candidates = membership.ranked_writer_peers(&cell, &pool, "orders", 49, None);
        assert_eq!(candidates.len(), 2);
        for (candidate, ranked) in candidates.iter().zip(ordered) {
            assert_eq!(candidate.node, ranked.record.node);
            assert_eq!(candidate.writer, ranked.record.writer_key().unwrap());
            assert_eq!(candidate.valid_before, 50);
        }
        assert!(membership.ranked_writer_peers(&cell, &pool, "orders", 50, None).is_empty());
    }

    #[tokio::test]
    async fn an_unreadable_advertisement_does_not_block_the_first_membership_view() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let pool = Pool::new("pool");
        let membership = Membership::default();
        let wall = rtdb_effects::system::wall();
        let now = wall.now().as_millis().max(0);
        let healthy = node_record("healthy", now + 60_000);
        let unreadable = NodeId::new("wrong-key");
        let key = records.member_key(&pool, &unreadable).unwrap();
        let tag = records.members().create(&key, &healthy).await.unwrap().applied().unwrap();
        advertise(&records, &pool, &healthy).await;

        publish(&membership, &registers, &pool, wall.as_ref()).await;
        let view = membership.pool(&pool).unwrap();
        assert_eq!(view.by_node(&healthy.node, now), MemberStatus::Live(healthy.clone()));
        assert_eq!(view.by_node(&unreadable, now), MemberStatus::Unknown);
        assert_eq!(view.by_writer_key([0; 32], now), MemberStatus::Unknown);
        assert!(matches!(membership.placement_capacity(&pool, now), crate::pool_envelope::PlacementCapacity::Available(_)));

        assert!(records.members().delete_tagged(&tag).await.unwrap().is_deleted());
        publish(&membership, &registers, &pool, wall.as_ref()).await;
        let view = membership.pool(&pool).unwrap();
        assert_eq!(view.by_node(&unreadable, now), MemberStatus::Absent);
        assert!(view.coverage().is_complete());

        advertise(&records, &pool, &node_record(unreadable.as_str(), now + 60_000)).await;
        publish(&membership, &registers, &pool, wall.as_ref()).await;
        let original = records.members().read(&key).await.unwrap().unwrap();
        let tag = records.members().cas(Expected::held(&original.tag), &healthy)
            .await.unwrap().applied().unwrap();
        publish(&membership, &registers, &pool, wall.as_ref()).await;
        let view = membership.pool(&pool).unwrap();
        assert_eq!(view.by_node(&unreadable, now), MemberStatus::Unknown);
        assert!(view.adverts.get(&unreadable).is_some());

        assert!(records.members().delete_tagged(&tag).await.unwrap().is_deleted());
        publish(&membership, &registers, &pool, wall.as_ref()).await;
        let view = membership.pool(&pool).unwrap();
        assert_eq!(view.by_node(&unreadable, now), MemberStatus::Absent);
        assert!(view.adverts.get(&unreadable).is_none());
    }

    #[test]
    fn data_peer_admission_rechecks_the_lease_when_the_exact_read_settles() {
        use std::sync::atomic::{AtomicI64, Ordering};

        use rtdb_unit_contract::StorageRoot;
        use rtdb_blob::memory::MemoryBlobStore;
        use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};
        use rtdb_identity_records::{Certified, PoolAddress, PoolRole};

        let (opened, _) = MemoryBlobStore::new("membership-peer-read").open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let registers = Registers::new(opened.registers.clone());
        let pool = Pool::new("pool");
        let cell = Cell::new("cell");
        let node = names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let advert = node_record(&node.to_string(), 50);
        let peer = Certified {
            placement: None,
            scope: PoolAddress::new("cell", "pool").unwrap(), role: PoolRole::Member, node,
            key: advert.writer_key().unwrap(), not_after: std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(60),
        };
        let micros = Arc::new(AtomicI64::new(49_000));
        let wall = rtdb_effects::manual::SharedWall::over(micros.clone());
        let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty().with_call_rule(CallRule {
            process: None, domain: "blob".into(), operation: Some("get_tagged".into()),
            detail: None, occurrence: Occurrence::Every, fault: CallFault::Delay(Duration::from_secs(1)),
        })).unwrap();
        effects.block_on(async {
            let records = registers.control_records();
            advertise(&records, &pool, &advert).await;
            assert!(Membership::admits_data_peer(&records, &cell, &pool, wall.as_ref(), &peer).await.unwrap());
            let delayed = ControlRecords::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("reader")));
            let mut opening = std::pin::pin!(Membership::admits_data_peer(&delayed, &cell, &pool, wall.as_ref(), &peer));
            assert!(futures::poll!(&mut opening).is_pending());
            micros.store(50_000, Ordering::SeqCst);
            assert!(!opening.await.unwrap());
        });
    }

    #[tokio::test]
    async fn a_certificate_opens_only_the_record_of_its_own_role() {
        use rtdb_cell_registers::records::MemberRole;
        use rtdb_identity_records::{Certified, PoolAddress, PoolRole};

        let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
        let node = names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let wall = rtdb_effects::manual::FixedWall::at_micros(49_000);
        let writer = node_record(&node.to_string(), 50);
        let key = writer.writer_key().unwrap();
        let follower = MemberRecord {
            role: MemberRole::Follower { addr: "[fd00::1]:7000".into(), cache: None, schemas: Default::default(), draining: false },
            ..writer.clone()
        };
        let peer = |scope: PoolAddress, role, key| Certified {
            placement: None, scope, role, node, key, not_after: std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(60),
        };
        let here = || PoolAddress::new("cell", "pool").unwrap();
        for (record, scope, role, key, as_writer, as_reader) in [
            (&writer, here(), PoolRole::Member, key, true, false),
            (&writer, here(), PoolRole::Member, [9; 32], false, false),
            (&writer, here(), PoolRole::Follower, key, false, false),
            (&writer, PoolAddress::new("cell", "other").unwrap(), PoolRole::Member, key, false, false),
            (&writer, PoolAddress::new("elsewhere", "pool").unwrap(), PoolRole::Member, key, false, false),
            (&follower, here(), PoolRole::Follower, [9; 32], false, true),
            (&follower, here(), PoolRole::AnalyticalReader, [9; 32], false, false),
            (&follower, here(), PoolRole::Member, [9; 32], false, false),
        ] {
            let records = Registers::in_memory().control_records();
            advertise(&records, &pool, record).await;
            let peer = peer(scope, role, key);
            assert_eq!(Membership::admits_data_peer(&records, &cell, &pool, wall.as_ref(), &peer).await.unwrap(), as_writer, "{peer:?}");
            assert_eq!(Membership::admits_reader(&records, &cell, &pool, wall.as_ref(), &peer).await.unwrap(), as_reader, "{peer:?}");
            assert!(!Membership::admits_control(&records, &cell, wall.as_ref(), &peer).await.unwrap());
        }
    }

    async fn publish(membership: &Membership, registers: &Registers, pool: &Pool, wall: &dyn WallClock) {
        let current = membership.pool(pool);
        membership.publish(registers, pool, current.as_deref(), None, wall, rtdb_effects::system::monotonic().as_ref(), HEARTBEAT).await.unwrap();
    }

    #[tokio::test]
    async fn admitted_dispatch_uses_an_exact_advertisement_before_publication() {
        let wall = rtdb_effects::system::wall();
        let registers = Registers::in_memory();
        let pool = Pool::new("pool");
        let cell = Cell::new("cell");
        let membership = Arc::new(Membership::default());
        let query = || DispatchQuery { cell: &cell, pool: &pool, key: "db", schemas: None };
        assert!(matches!(membership.resolve_dispatch(&registers, &wall, query(), &DispatchBudget::standard(&rtdb_effects::system::monotonic())).await,
            DispatchResolution::NoEligibleMember));
        let now = wall.now().as_millis().max(0);
        advertise(&registers.control_records(), &pool, &node_record("node", now + 60_000)).await;

        let DispatchResolution::Live(peers) = membership.resolve_dispatch(
            &registers, &wall, query(), &DispatchBudget::standard(&rtdb_effects::system::monotonic()),
        ).await else { panic!("The independently verified advertisement was lost") };
        assert_eq!(peers[0].node().as_str(), "node");
        assert!(membership.pool(&pool).is_none());
    }

    #[tokio::test]
    async fn an_unloadable_summary_does_not_block_an_exhaustive_first_create_probe() {
        let membership = Arc::new(Membership::default());
        let registers = Registers::in_memory();
        let pool = Pool::new("first");
        let wall = rtdb_effects::manual::FixedWall::at_micros(0);
        let summary = MembershipSummaryRecord {
            version: 1, coverage: CensusCoverage::Enumerated(0), through: 1, checkpoint: 1, log_floor: 1,
            updated_at_millis: 0, refresh_by_millis: 1_000, leases: Vec::new(),
        };
        registers.control_records().put_membership_summary(&pool, None, &summary).await.unwrap().applied().unwrap();
        assert!(membership.refresh_authority(&registers, &pool).await.is_err());

        let cell = Cell::new("cell");
        let query = DispatchQuery { cell: &cell, pool: &pool, key: "db", schemas: None };
        assert!(matches!(membership.resolve_dispatch(&registers, &wall, query, &DispatchBudget::standard(&rtdb_effects::system::monotonic())).await,
            DispatchResolution::NoEligibleMember));
        assert!(membership.pool(&pool).is_none());
    }

    #[test]
    fn a_first_create_probes_while_preserving_a_stalled_summary_read() {
        use rtdb_unit_contract::{StorageRoot, key::ObjectKey};
        use rtdb_blob::memory::MemoryBlobStore;
        use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

        let (opened, _) = MemoryBlobStore::new("first-membership-probe")
            .open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let pool = Pool::new("first");
        let records = Registers::new(opened.registers.clone()).control_records();
        let key = ControlRecords::membership_summary_key(&pool).unwrap();
        let qualified = opened.registers.qualify(&ObjectKey::new(key.as_str()).unwrap()).unwrap();
        let summary_delay = Duration::from_secs(2);
        let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty().with_call_rule(CallRule {
            process: None, domain: "blob".into(), operation: Some("get_tagged".into()),
            detail: Some(qualified.to_string()), occurrence: Occurrence::Every,
            fault: CallFault::Delay(summary_delay),
        })).unwrap();
        effects.block_on(async {
            let healthy = node_record("healthy", 60_000);
            records.write_membership_view(&pool, 1, [healthy.advert()]).await.unwrap();
            let summary = MembershipSummaryRecord {
                version: 1, coverage: CensusCoverage::Enumerated(0), through: 1, checkpoint: 1, log_floor: 1,
                updated_at_millis: 0, refresh_by_millis: 10_000, leases: vec![healthy.lease()],
            };
            records.put_membership_summary(&pool, None, &summary).await.unwrap().applied().unwrap();
            let registers = Registers::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("reader")));
            let membership = Arc::new(Membership::default());
            let wall = rtdb_effects::manual::FixedWall::at_micros(0);
            let cell = Cell::new("cell");
            let query = DispatchQuery { cell: &cell, pool: &pool, key: "db", schemas: None };
            let budget = DispatchBudget::standard(effects.effects().monotonic());
            let mut wait = std::pin::pin!(membership.resolve_dispatch(&registers, &wall, query, &budget));
            assert!(tokio::time::timeout(Duration::from_secs(1), &mut wait).await.is_err());
            assert!(membership.pool(&pool).is_none());
            assert!(effects.trace().iter().any(|entry| entry.domain == "blob" && entry.operation == "list_children"));
            assert!(matches!(tokio::time::timeout(summary_delay, &mut wait).await.unwrap(),
                DispatchResolution::Live(_)));
            let view = membership.pool(&pool).unwrap();
            assert_eq!(view.by_node(&healthy.node, 0), MemberStatus::Live(healthy));
        });
    }

    #[test]
    fn a_late_dispatch_waiter_can_start_a_fresh_probe_within_its_own_budget() {
        use rtdb_unit_contract::{StorageRoot, key::ObjectKey};
        use rtdb_blob::memory::MemoryBlobStore;
        use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

        let (opened, _) = MemoryBlobStore::new("late-dispatch-waiter")
            .open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let pool = Pool::new("first");
        let records = Registers::new(opened.registers.clone()).control_records();
        let key = ControlRecords::membership_summary_key(&pool).unwrap();
        let qualified = opened.registers.qualify(&ObjectKey::new(key.as_str()).unwrap()).unwrap();
        let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty().with_call_rule(CallRule {
            process: None, domain: "blob".into(), operation: Some("get_tagged".into()),
            detail: Some(qualified.to_string()), occurrence: Occurrence::Every,
            fault: CallFault::Delay(Duration::from_secs(10)),
        })).unwrap();
        effects.block_on(async {
            let registers = Registers::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("reader")));
            let membership = Arc::new(Membership::default());
            let wall = rtdb_effects::manual::FixedWall::at_micros(0);
            let cell = Cell::new("cell");
            let ports = effects.effects();
            let short = &DispatchBudget::within(ports.monotonic(), Duration::from_secs(2));
            let long = &DispatchBudget::within(ports.monotonic(), Duration::from_secs(4));
            let mut first = std::pin::pin!(membership.resolve_dispatch(&registers, &wall,
                DispatchQuery { cell: &cell, pool: &pool, key: "orders", schemas: None }, short));
            assert!(futures::poll!(&mut first).is_pending());
            let mut late = std::pin::pin!(membership.resolve_dispatch(&registers, &wall,
                DispatchQuery { cell: &cell, pool: &pool, key: "items", schemas: None }, long));
            assert!(futures::poll!(&mut late).is_pending());
            assert_eq!(membership.dispatch_probes.lock().get(&pool).unwrap().strong_count(), 2);
            assert!(effects.trace().iter().any(|entry| entry.domain == "blob" && entry.operation == "list_children"));
            advertise(&records, &pool, &node_record("arrived", 60_000)).await;

            let (first, late) = futures::join!(&mut first, &mut late);
            assert!(matches!(first, DispatchResolution::Unknown));
            let DispatchResolution::Live(peers) = late else { panic!("The late caller lost its remaining budget") };
            assert_eq!(peers[0].node().as_str(), "arrived");
            assert!(!long.expired());
            assert!(membership.pool(&pool).is_none());
            assert!(membership.dispatch_probes.lock().is_empty());
        });
    }

    fn client(wall: &Arc<dyn WallClock>) -> MembershipClient {
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), rtdb_identity_records::NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(98)).unwrap(), rtdb_identity_records::PoolAddress::new("cell", "observer").unwrap()), authority.trust(), wall).unwrap()
    }

    #[test]
    fn membership_gossip_spreads_direct_followers_over_the_ring() {
        let pool = Pool::new("p");
        let members = (0..4096).map(|id| node_record(&format!("node-{id}"), 100)).collect();
        let view = view(50, members);
        let refreshers: BTreeSet<_> = view.refreshers(&pool, 1).map(|candidate| candidate.key.node.clone()).collect();
        assert_eq!(refreshers.len(), REFRESHERS);
        let mut children = BTreeMap::<NodeId, usize>::new();
        for candidate in view.live_nodes(1).filter(|candidate| !refreshers.contains(&candidate.key.node)) {
            let targets = view.gossip_targets(&pool, candidate.key.node.as_str(), 1);
            assert!(refreshers.contains(&targets.last().unwrap().key.node));
            *children.entry(targets[0].key.node.clone()).or_default() += 1;
        }
        assert!(children.len() > REFRESHERS);
        assert!(children.values().all(|count| *count <= GOSSIP_FANOUT));
    }

    #[tokio::test]
    async fn a_follower_without_reachable_peers_loads_the_authoritative_summary() {
        let wall = rtdb_effects::system::wall();
        let client = client(&wall);
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let pool = Pool::new("pool");
        let now = wall.now().as_millis().max(0);
        for id in 0..8 {
            advertise(&records, &pool, &node_record(&format!("node-{id}"), now + 60_000)).await;
        }
        let writer = Membership::default();
        publish(&writer, &registers, &pool, wall.as_ref()).await;
        let refresher = Membership::default();
        let follower = Membership::default();
        refresher.refresh_authority(&registers, &pool).await.unwrap();
        follower.refresh_authority(&registers, &pool).await.unwrap();
        let view = follower.pool(&pool).unwrap();
        let publisher = view.refreshers(&pool, now).next().unwrap().key.node.clone();
        let reader = view.clockwise(pool.as_str()).nth(REFRESHERS).unwrap().key.node.clone();
        publish(&writer, &registers, &pool, wall.as_ref()).await;
        follower.refresh_node(&registers, &client, &pool, &reader, wall.as_ref(), HEARTBEAT, false).await.unwrap();
        refresher.refresh_node(&registers, &client, &pool, &publisher, wall.as_ref(), HEARTBEAT, false).await.unwrap();
        assert_eq!(follower.pool(&pool).unwrap().version, 2);
        assert_eq!(refresher.pool(&pool).unwrap().version, 2);
    }

    #[tokio::test]
    async fn membership_recovers_from_an_expired_summary_using_live_advertisements() {
        let wall = rtdb_effects::system::wall();
        let client = client(&wall);
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let pool = Pool::new("pool");
        let now = wall.now().as_millis().max(0);
        let expired = node_record("expired", now - 1);
        let replacement = NodeId::new("live");
        advertise(&records, &pool, &expired).await;
        records.write_membership_view(&pool, 1, [expired.advert()]).await.unwrap();
        let stale = MembershipSummaryRecord {
            version: 1, coverage: CensusCoverage::Enumerated(0), through: 1, checkpoint: 1, log_floor: 1, updated_at_millis: now - 10, refresh_by_millis: now - 1,
            leases: vec![expired.lease()],
        };
        records.put_membership_summary(&pool, None, &stale).await.unwrap().applied().unwrap();
        advertise(&records, &pool, &node_record("live", now + 60_000)).await;

        let membership = Membership::default();
        membership.refresh_node(&registers, &client, &pool, &replacement, wall.as_ref(), HEARTBEAT, false).await.unwrap();
        let current = membership.pool(&pool).unwrap();
        assert_eq!(current.version, 2);
        assert_eq!(current.summary.coverage, CensusCoverage::Incomplete);
        assert_eq!(current.live_nodes(now).map(|node| &node.key.node).collect::<Vec<_>>(), vec![&replacement]);
    }

    #[test]
    fn membership_cache_peers_filter_by_zone_drain_and_expiry() {
        let id = uuid::Uuid::from_u128(5);
        let node = NodeId::new(id.to_string());
        let worker = |draining| MemberRecord {
            node: node.clone(),
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Worker {
                addr: "localhost:1".into(),
                serves_cache: true,
                cache: None,
                schemas: Default::default(),
                draining,
            },
            expires_at_millis: 20,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        let draining = view(10, vec![worker(true)]);
        assert!(draining.cache_peers("a", 5).is_empty());
        let active = view(30, vec![worker(false)]);
        let cache = names::NodeId::new(id).unwrap();
        assert_eq!(active.cache_peers("a", 5), vec![cache]);
        assert!(active.cache_peers("b", 5).is_empty());
        assert!(active.cache_peers("a", 20).is_empty());
        assert_eq!(active.cache_route("a", cache, 20), None);
        assert_eq!(view(5, vec![worker(false)]).cache_route("a", cache, 5), None);

        let nil = MemberRecord { node: NodeId::new(uuid::Uuid::nil().to_string()), ..worker(false) };
        assert!(view(10, vec![nil]).cache_peers("a", 5).is_empty());
    }

    #[test]
    fn a_view_admits_only_its_live_writers_by_their_key_and_its_live_workers() {
        use rtdb_identity_records::{Certified, PoolAddress, PoolRole};
        let id = |n| names::NodeId::new(uuid::Uuid::from_u128(n)).unwrap();
        let writer = node_record(&id(1).to_string(), 20);
        let worker = MemberRecord {
            node: NodeId::new(id(2).to_string()),
            role: MemberRole::Worker {
                addr: "[::1]:7000".into(), serves_cache: true, cache: None, schemas: Default::default(), draining: false,
            },
            ..writer.clone()
        };
        let peer = |n, key| Certified {
            placement: None, scope: PoolAddress::new("cell", "pool").unwrap(), role: PoolRole::Member, node: id(n), key,
            not_after: std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(60),
        };
        let held = view(30, vec![writer, worker]);
        let admits = |view: &PoolView, peer: &Certified, now| view.admits_member(&Cell::new("cell"), &Pool::new("pool"), peer, now);
        assert!(admits(&held, &peer(1, [0xaa; 32]), 5));
        assert!(admits(&held, &peer(2, [7; 32]), 5));
        assert!(!admits(&held, &peer(1, [7; 32]), 5), "another key");
        assert!(!admits(&held, &peer(3, [0xaa; 32]), 5), "a process that the view does not hold");
        assert!(!admits(&held, &peer(1, [0xaa; 32]), 20), "a lapsed lease");
        assert!(!admits(&held, &peer(2, [7; 32]), 20), "a lapsed lease");
        let other = Certified { scope: PoolAddress::new("cell", "other").unwrap(), ..peer(1, [0xaa; 32]) };
        assert!(!admits(&held, &other, 5), "another pool");
        let stale = view(5, vec![node_record(&id(1).to_string(), 20)]);
        assert!(!admits(&stale, &peer(1, [0xaa; 32]), 5), "a view that was not refreshed");
    }

    #[test]
    fn a_reused_cache_lifetime_keeps_its_rank_and_changes_its_exact_process_route() {
        let id = |n| names::NodeId::new(uuid::Uuid::from_u128(n)).unwrap();
        let node = |n, expires_at_millis| MemberRecord {
            node: NodeId::new(id(n).to_string()),
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [n as u8; 32],
                addr: "mem://writer".into(),
                client: None,
                serves_cache: true,
                cache: Some(id(1).to_string()),
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        let first = view(30, vec![node(2, 20)]);
        let replaced = view(30, vec![node(2, 20), node(3, 25)]);
        assert_eq!(first.cache_peers("a", 5), replaced.cache_peers("a", 5));
        assert_eq!(first.cache_route("a", id(1), 5).unwrap().node, id(2));
        assert_eq!(replaced.cache_route("a", id(1), 5), Some(MemberAddress {
            node: id(3), address: "mem://writer".into(), key: Some([3; 32]),
        }));
    }

    #[test]
    fn workers_participate_in_schema_eligibility_without_taking_ring_slots() {
        let inventory = one_schema();
        let advertised = inventory.advertised();
        let admitted = AdmittedSchemas::default();
        let node = NodeId::new("node");
        let worker = NodeId::new("worker");
        let members = vec![
            MemberRecord {
                node: node.clone(),
                instance: Default::default(),
                revision: None,
                zone: "a".into(),
                role: MemberRole::Node {
                    writer_key: [0xaa; 32], addr: "localhost:1".into(), client: None, serves_cache: false, cache: None,
                    schemas: advertised, draining: false,
                },
                expires_at_millis: 20,
                utilization: 0.0,
                writer_append_capacity: None,
                placement_load: None,
                evidence: None,
            },
            MemberRecord {
                node: worker,
                instance: Default::default(),
                revision: None,
                zone: "a".into(),
                role: MemberRole::Worker {
                    addr: "localhost:1".into(), serves_cache: false, cache: None, schemas: Default::default(), draining: true,
                },
                expires_at_millis: 20,
                utilization: 0.0,
                writer_append_capacity: None,
                placement_load: None,
                evidence: None,
            },
        ];
        let snapshot = view(10, members);
        assert!(!snapshot.schema_eligible(&node, &inventory, &admitted, 5), "worker without write schema blocks eligibility");
        assert!(!snapshot.schema_eligible(&node, &inventory, &admitted, 10), "stale view blocks eligibility");
        let candidates = snapshot.rank("database", 5, None);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].key.node, node);
    }

    #[test]
    fn background_rank_skips_an_ineligible_candidate_window() {
        let key = "due/p/retry-v3/00";
        let from = ring_position(key);
        let mut keys: Vec<_> = (0..=K).map(|index| crate::rank::uncached(&format!("node-{index}"))).collect();
        keys.sort_by(|a, b| (a.ring < from, &a.ring).cmp(&(b.ring < from, &b.ring)));
        let runner = keys.last().unwrap().node.clone();
        let members = keys.into_iter().enumerate().map(|(index, key)| MemberRecord {
            node: key.node,
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0xaa; 32], addr: "localhost:1".into(), client: None, serves_cache: false, cache: None,
                schemas: Default::default(), draining: index < K && index % 2 == 0,
            },
            expires_at_millis: if index < K && index % 2 == 1 { 5 } else { 20 },
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        }).collect();
        let snapshot = view(10, members);
        assert!(snapshot.rank(key, 5, None).is_empty());
        assert!(snapshot.ranks_first(&runner, key, 5));
        assert!(!snapshot.ranks_first(&runner, key, 20));
    }

    #[tokio::test]
    async fn placement_uses_new_headroom_from_the_summary_while_background_ownership_stays_stable() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let wall = rtdb_effects::system::wall();
        let edge = crate::routing::MembershipRouter::new(registers.clone(), rtdb_store::register::Cell::new("c"),
            Duration::from_secs(60), None, Arc::clone(&wall));
        let membership = edge.membership();
        let pool = Pool::new("p");
        let db = rtdb_store::register::Db(uuid::Uuid::nil());
        let key = db.to_string();
        let now = wall.now().as_millis().max(0);
        let expires_at = now + 60_000;
        for name in ["a", "b"] {
            advertise(&records, &pool, &node_record(name, expires_at)).await;
        }
        publish(membership, &registers, &pool, wall.as_ref()).await;
        let first = edge.ring(&pool, db)[0].key.clone();
        advertise(&records, &pool, &MemberRecord { utilization: 1.0, ..node_record(first.node.as_str(), expires_at) }).await;
        publish(membership, &registers, &pool, wall.as_ref()).await;
        let view = membership.pool(&pool).unwrap();
        assert_eq!((view.version, view.through()), (2, 1), "a load change publishes a summary and no log entry");
        assert_ne!(edge.ring(&pool, db)[0].key, first);
        assert!(view.ranks_first(&first.node, &key, now));
    }

    #[test]
    fn connection_keys_reach_beyond_one_candidate_window() {
        let members = (0..3 * K).map(|index| node_record(&format!("node-{index}"), 20)).collect();
        let snapshot = view(10, members);
        let mut selected = BTreeSet::new();
        for port in 10_000..10_256 {
            let candidates = snapshot.rank(&format!("127.0.0.1:{port}"), 5, None);
            assert_eq!(candidates.len(), K);
            selected.insert(candidates[0].key.node.clone());
        }
        assert!(selected.len() > K);
    }

    #[tokio::test]
    async fn membership_keeps_one_version_and_ranks_without_rereading_the_store() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let wall = rtdb_effects::system::wall();
        let pool = Pool::new("p");
        let node = NodeId::new("node");
        let now = wall.now().as_millis().max(0);
        advertise(&records, &pool, &node_record("node", now + 60_000)).await;
        advertise(&records, &pool, &MemberRecord {
            node: NodeId::new("worker"),
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Worker {
                addr: "localhost:1".into(), serves_cache: false, cache: None, schemas: Default::default(), draining: false,
            },
            expires_at_millis: now + 60_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        }).await;
        publish(&Membership::default(), &registers, &pool, wall.as_ref()).await;
        let membership = Membership::default();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        let first = membership.pool(&pool).unwrap();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        assert!(Arc::ptr_eq(&first, &membership.pool(&pool).unwrap()));
        assert_eq!(first.workers.len(), 1);
        let inventory = one_schema();
        let required = AdmittedSchemas::default()
            .apply(AdmittedSchemas::default().admissions(&inventory).unwrap().unwrap(), &inventory)
            .unwrap();
        assert!(first.ranks_first(&node, "unknown database", now));
        assert!(first.rank("unknown database", now, Some(&required)).is_empty());
        assert!(first.rank("unknown database", now + 60_000, None).is_empty());

        records.members().delete(&records.member_key(&pool, &node).unwrap()).await.unwrap();
        let publisher = Membership::default();
        publisher.refresh_authority(&registers, &pool).await.unwrap();
        publish(&publisher, &registers, &pool, wall.as_ref()).await;
        assert!(membership.pool(&pool).unwrap().ranks_first(&node, "unknown database", now));
        membership.refresh_authority(&registers, &pool).await.unwrap();
        assert!(membership.pool(&pool).unwrap().rank("unknown database", now, None).is_empty());
    }

    #[tokio::test]
    async fn concurrent_refreshers_write_each_log_version_once_and_the_loser_folds_the_winner() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let wall = rtdb_effects::system::wall();
        let pool = Pool::new("p");
        let now = wall.now().as_millis().max(0);
        advertise(&records, &pool, &node_record("a", now + 60_000)).await;
        let (first, second) = (Membership::default(), Membership::default());
        publish(&first, &registers, &pool, wall.as_ref()).await;
        second.refresh_authority(&registers, &pool).await.unwrap();

        advertise(&records, &pool, &node_record("b", now + 60_000)).await;
        futures::join!(
            publish(&first, &registers, &pool, wall.as_ref()),
            publish(&second, &registers, &pool, wall.as_ref()),
        );
        let joined = records.read_membership_delta(&pool, 2).await.unwrap().unwrap();
        assert_eq!(joined.changes, vec![MemberChange::Advertised(node_record("b", now + 60_000).advert())]);
        assert!(records.read_membership_delta(&pool, 3).await.unwrap().is_none(), "the race wrote one log version");

        for membership in [&first, &second] {
            membership.refresh_authority(&registers, &pool).await.unwrap();
        }
        advertise(&records, &pool, &node_record("c", now + 60_000)).await;
        let stale = first.pool(&pool).unwrap();
        publish(&second, &registers, &pool, wall.as_ref()).await;
        first.publish(&registers, &pool, Some(stale.as_ref()), None, wall.as_ref(), rtdb_effects::system::monotonic().as_ref(), HEARTBEAT).await.unwrap();
        assert!(records.read_membership_delta(&pool, 4).await.unwrap().is_none(), "the loser folded the winner's entry");
        assert!(Arc::ptr_eq(&stale, &first.pool(&pool).unwrap()), "the loser's summary CAS published nothing");
        first.refresh_authority(&registers, &pool).await.unwrap();
        let (left, right) = (first.pool(&pool).unwrap(), second.pool(&pool).unwrap());
        assert_eq!((left.version, left.through()), (right.version, right.through()));
        assert_eq!(left.records(), right.records());
        assert_eq!(left.records().iter().map(|record| record.node.as_str()).collect::<Vec<_>>(), vec!["a", "b", "c"]);
    }

    #[tokio::test]
    async fn compaction_checkpoints_the_view_and_retires_the_log_below_the_previous_checkpoint() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let wall = rtdb_effects::system::wall();
        let pool = Pool::new("p");
        let now = wall.now().as_millis().max(0);
        let publisher = Membership::default();
        for index in 0..2 * COMPACT_EVERY {
            advertise(&records, &pool, &node_record(&format!("node-{index}"), now + 600_000)).await;
            publish(&publisher, &registers, &pool, wall.as_ref()).await;
        }
        let RegisterRead::Changed(summary) = records.read_membership_summary(&pool, None).await.unwrap() else {
            panic!("the summary is published");
        };
        let summary = summary.value;
        assert_eq!((summary.through, summary.checkpoint, summary.log_floor), (2 * COMPACT_EVERY, 2 * COMPACT_EVERY, COMPACT_EVERY));
        assert_eq!(summary.leases.len(), 2 * COMPACT_EVERY as usize);
        assert_eq!(records.read_membership_view(&pool, 2 * COMPACT_EVERY).await.unwrap().unwrap().len(), 2 * COMPACT_EVERY as usize);
        assert_eq!(records.read_membership_view(&pool, COMPACT_EVERY).await.unwrap().unwrap().len(), COMPACT_EVERY as usize);
        assert!(records.read_membership_delta(&pool, COMPACT_EVERY).await.unwrap().is_none());
        assert!(records.read_membership_delta(&pool, COMPACT_EVERY + 1).await.unwrap().is_some());

        for index in 0..=COMPACT_EVERY {
            advertise(&records, &pool, &node_record(&format!("late-{index}"), now + 600_000)).await;
            publish(&publisher, &registers, &pool, wall.as_ref()).await;
        }
        assert!(records.read_membership_view(&pool, COMPACT_EVERY).await.unwrap().is_none(), "the checkpoint two back is retired");
        assert!(records.read_membership_delta(&pool, 2 * COMPACT_EVERY).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_reader_at_an_old_version_catches_up_from_the_log_or_from_the_checkpoint() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let wall = rtdb_effects::system::wall();
        let pool = Pool::new("p");
        let now = wall.now().as_millis().max(0);
        let publisher = Membership::default();
        advertise(&records, &pool, &node_record("first", now + 600_000)).await;
        publish(&publisher, &registers, &pool, wall.as_ref()).await;
        let (recent, ancient) = (Membership::default(), Membership::default());
        recent.refresh_authority(&registers, &pool).await.unwrap();
        ancient.refresh_authority(&registers, &pool).await.unwrap();
        let held = ancient.pool(&pool).unwrap();
        assert_eq!(held.through(), 1);

        for index in 0..3 * COMPACT_EVERY {
            advertise(&records, &pool, &node_record(&format!("node-{index}"), now + 600_000)).await;
            publish(&publisher, &registers, &pool, wall.as_ref()).await;
            if index == 2 * COMPACT_EVERY {
                recent.refresh_authority(&registers, &pool).await.unwrap();
            }
        }
        let newest = publisher.pool(&pool).unwrap();
        assert!(newest.log.since(held.through()).is_none(), "version 1 is below every retained log entry");

        recent.refresh_authority(&registers, &pool).await.unwrap();
        ancient.refresh_authority(&registers, &pool).await.unwrap();
        for reader in [&recent, &ancient] {
            let caught_up = reader.pool(&pool).unwrap();
            assert_eq!((caught_up.version, caught_up.through()), (newest.version, newest.through()));
            assert_eq!(caught_up.records(), newest.records());
        }
        assert_eq!(held.records().len(), 1, "a held view never changes under its reader");
    }
}
