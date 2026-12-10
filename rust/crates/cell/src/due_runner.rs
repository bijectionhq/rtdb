//! Node-scoped `DueRunner` Active Object (Pass C §1.5, §2, §3.3, T11, T11a-I, T16, T34, T39a,
//! cross-pass X7-o/c/w/k/r/r', X12/X12'/X12''/X12'''/X12''''/X12-o, and binding Amendment 7).
//!
//! One [`DueRunner`] per node owns:
//! - all `due/` families in [`ControlRecords`] and the pool's due queue ([`crate::due_queue`]),
//! - applying whole-set [`DueSet`] reports via [`DueReporter`] (time-index invitations armed before
//!   the report record CAS; an invitation a lost CAS leaves behind is spurious, its fire finding
//!   nothing owed),
//! - the due-queue shards this node owns, and only those (audit 7 S8): it reconciles a shard when it
//!   acquires it, by paging that shard's own summary and queue, never by relisting the pool, and it
//!   asks whether it still ranks first for a shard before each fire from it, ending the shard's tenure
//!   when it does not (a fire already claimed runs to its end under its claim),
//! - firing each invitation under a claim (one CAS retiring its generation), so a shard hand-off
//!   neither loses nor double-fires a due, with bounded wake concurrency and T34 backoff ->
//!   `Escalated` at a required non-zero ceiling,
//! - exhaustive matching of [`Release`] (`Superseded` unconditional; `AtEnd` gated on `End{Dropped}`
//!   by this runner before handing bare [`PendingRelease`] to pass F's core dispatch, X7-r'),
//! - source sampling as due entries: one [`DueKind::Source`](crate::due_queue::DueKind::Source)
//!   chain per parked database with a runnable source, each fire calling pass F's passive
//!   `SourceKinds::probe` without reading a head and discarding outcomes for entries superseded in
//!   flight (X12),
//! - row deadlines kept per Amendment 7 (store-µs, deferred while suspended, fire once after
//!   Resume, destination-only after pool move, rewound on in-place restore),
//! - in-memory non-persisted idle-park deadlines and `Reseat` items (T39a).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_effects::{Monotonic, WallClock};
use rtdb_store::register::{Db, Millis, NodeId, Pool};
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{Notify, Semaphore, broadcast};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::due::{
    DuePurpose, DueReporter, DueSet, PendingRelease, Release, ReportPosition,
    RowDeadlineDue, SourceDemand,
};
use crate::due_queue::{Attempt, DueKind, DueMarker, DueRepairPage, DueShard, DueWork};
use crate::membership::Membership;
use crate::records::{ApplyReportOutcome, ControlRecords, DueItemState};
use crate::registers::Registers;

pub mod node_executor;
pub mod register_disposal;
pub(crate) mod row_deadlines;
pub mod scope_ground;

pub use scope_ground::ScopeGrounds;
pub use node_executor::{
    DeadlineHolder, NoSourceDuePort, NodeDueExecutor, NodeDueParts, NodePoolDueWork, PoolDueWork, ScopeJobLeft, SegmentDuePayload,
    SourceDuePort,
};
pub use register_disposal::{ControlRegisterDisposal, Disposal, RegisterDisposal};

pub(crate) fn drop_deadline_retained_through(record: &crate::records::DropRecord) -> i64 {
    let retry_micros = i64::try_from(crate::control::RETRY_FOR.as_micros()).unwrap_or(i64::MAX);
    record.unreadable_by_micros.saturating_add(retry_micros)
}

pub(crate) fn drop_expiry_at(record: &crate::records::DropRecord) -> rtdb_store::register::Millis {
    drop_deadline_retained_through(record).div_euclid(1_000).saturating_add(1)
}

/// The `dispose` marker that collects `db`'s `dropped/<pool>/<db>` record once its legal erasure
/// deadline and lifecycle retry window have elapsed.
pub fn drop_expiry_marker(
    pool: &Pool,
    db: Db,
    record: &crate::records::DropRecord,
) -> crate::due_queue::DueMarker {
    crate::due_queue::DueMarker::of_db(pool.clone(), drop_expiry_at(record), crate::due_queue::DueKind::Dispose, db)
}

/// The immediate `dispose` marker of `db` once a drop's `End` is sealed.
pub fn disposal_marker(pool: &Pool, db: Db) -> crate::due_queue::DueMarker {
    crate::due_queue::DueMarker::of_db(pool.clone(), 0, crate::due_queue::DueKind::Dispose, db)
}

/// The shortest wait the writer tick schedules, so failing chores never spin.
pub(crate) const MIN_TICK: Duration = Duration::from_millis(100);

const FAILURE_BUCKETS: [&str; 2] = ["backoff", "capped"];
pub const TIMER_FAILURE_SERIES: usize = crate::due_queue::DueKind::ALL.len() * FAILURE_BUCKETS.len();

/// Owner-held failure counters for one node's timer runner.
pub struct TimerFailureCounters {
    totals: [AtomicU64; TIMER_FAILURE_SERIES],
}

impl Default for TimerFailureCounters {
    fn default() -> Self {
        Self { totals: [const { AtomicU64::new(0) }; TIMER_FAILURE_SERIES] }
    }
}

impl TimerFailureCounters {
    pub(crate) fn record(&self, kind: crate::due_queue::DueKind, attempt: u8) {
        let bucket = usize::from(attempt >= crate::due_queue::CAPPED_ATTEMPT);
        self.totals[kind as usize * FAILURE_BUCKETS.len() + bucket].fetch_add(1, Ordering::Relaxed);
    }

    pub fn totals(&self) -> impl Iterator<Item = (&'static str, &'static str, u64)> + '_ {
        crate::due_queue::DueKind::ALL
            .into_iter()
            .flat_map(|kind| FAILURE_BUCKETS.into_iter().map(move |phase| (kind, phase)))
            .zip(&self.totals)
            .map(|((kind, phase), total)| (kind.as_str(), phase, total.load(Ordering::Relaxed)))
    }
}

/// In-process due-invitation notice hub owned by the node's due runner (no cross-node notice RPC).
#[derive(Default)]
pub(crate) struct LocalTimerNotices {
    subscribers: Mutex<BTreeMap<(Pool, crate::due_queue::DueShard), broadcast::Sender<(crate::due_queue::DueWork, bool)>>>,
    topology: Notify,
}

impl LocalTimerNotices {
    pub(crate) fn topology(&self) -> &Notify { &self.topology }

    pub(crate) fn subscribe(
        &self, pool: &Pool, shard: &crate::due_queue::DueShard,
    ) -> broadcast::Receiver<(crate::due_queue::DueWork, bool)> {
        let mut subscribers = self.subscribers.lock();
        subscribers.entry((pool.clone(), shard.clone())).or_insert_with(|| broadcast::channel(256).0).subscribe()
    }

    /// Drops `receiver`, and the shard's channel once no runner of this node listens on it, so a shard's next owner
    /// on this node keeps its own subscription.
    pub(crate) fn unsubscribe(
        &self, pool: &Pool, shard: &crate::due_queue::DueShard, receiver: broadcast::Receiver<(crate::due_queue::DueWork, bool)>,
    ) {
        drop(receiver);
        let mut subscribers = self.subscribers.lock();
        let key = (pool.clone(), shard.clone());
        if subscribers.get(&key).is_some_and(|sender| sender.receiver_count() == 0) {
            subscribers.remove(&key);
        }
    }

    pub(crate) fn emit(&self, work: crate::due_queue::DueWork, armed: bool) {
        let subscribers = self.subscribers.lock();
        if let Some(sender) = subscribers.get(&(work.marker.pool.clone(), work.shard().clone())) {
            let _ = sender.send((work, armed));
        }
    }
}

/// In-memory deadline queue owned by the node's due runner, kept in step with per-key slots.
#[derive(Debug)]
pub(crate) struct Deadlines<K> {
    order: BTreeSet<(Instant, K)>,
}

impl<K> Default for Deadlines<K> {
    fn default() -> Self {
        Self { order: BTreeSet::new() }
    }
}

impl<K: Ord + Copy> Deadlines<K> {
    pub(crate) fn schedule(&mut self, key: K, slot: &mut Option<Instant>, at: Instant) -> bool {
        if let Some(current) = *slot {
            if current <= at {
                return false;
            }
            self.order.remove(&(current, key));
        }
        *slot = Some(at);
        self.order.insert((at, key));
        self.order.first() == Some(&(at, key))
    }

    pub(crate) fn unschedule(&mut self, key: K, slot: &mut Option<Instant>) {
        if let Some(current) = slot.take() {
            self.order.remove(&(current, key));
        }
    }

    pub(crate) fn next(&self) -> Option<Instant> {
        self.order.first().map(|(at, _)| *at)
    }

    pub(crate) fn take_due(&mut self, now: Instant) -> Vec<K> {
        let mut due = Vec::new();
        while let Some(&(at, key)) = self.order.first() {
            if at > now {
                break;
            }
            self.order.pop_first();
            due.push(key);
        }
        due
    }
}

/// What a visit to a held database left, for its next in-memory due instant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Left {
    pub again: bool,
    pub park: Option<Instant>,
    pub roll: Option<Instant>,
}

/// Next in-memory visit instant for a held database.
pub(crate) fn next_visit(now: Instant, left: Left, tick: Duration, quiet: Duration) -> Instant {
    if left.again {
        return now + tick.max(MIN_TICK);
    }
    let idle = left.park.unwrap_or(now + quiet);
    left.roll.into_iter().fold(idle, Instant::min).max(now + MIN_TICK)
}

/// Configuration for [`DueRunner`]; enforces a non-zero escalation ceiling (T34).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DueRunnerConfig {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub escalation_ceiling: Duration,
    pub max_wake_concurrency: usize,
    pub source_sample_interval: Duration,
}

impl DueRunnerConfig {
    pub fn new(
        max_attempts: u32,
        initial_backoff: Duration,
        escalation_ceiling: Duration,
        max_wake_concurrency: usize,
        source_sample_interval: Duration,
    ) -> Result<Self> {
        if escalation_ceiling.is_zero() || initial_backoff.is_zero() || source_sample_interval.is_zero() {
            return Err(Anomaly::from_code(crate::errors::DUE_CONFIG, "DueRunner backoff, escalation ceiling and source sample interval must be non-zero"));
        }
        Ok(Self {
            max_attempts: max_attempts.max(1),
            initial_backoff,
            escalation_ceiling,
            max_wake_concurrency: max_wake_concurrency.max(1),
            source_sample_interval,
        })
    }
}

impl Default for DueRunnerConfig {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_backoff: Duration::from_secs(1),
            escalation_ceiling: Duration::from_secs(60),
            max_wake_concurrency: 16,
            source_sample_interval: Duration::from_secs(5),
        }
    }
}

/// Committed head classification inspected by [`DueRunner`] at fire time (X7-r', Amendment 7, X12).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadFireState {
    /// Serving hot writer on some node.
    Hot,
    /// Parked and live (cold).
    Cold,
    /// Parked and suspended (Amendment 7: row deadlines are deferred, never dropped!).
    Suspended,
    /// Terminal `End { Dropped }`: satisfies the `Release::AtEnd` head gate (X7-r').
    EndDropped,
    /// Terminal `End { Moved }` to another pool: destination owns firing.
    EndMoved,
    /// Other terminal end (`Sealed`, `Lost`).
    OtherEnd,
}

/// Result of pass F's passive `SourceKinds::probe(binding, cursor)` (X12, X12'–X12'''', X12-o).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceProbeOutcome {
    /// Upstream has work, slot is held (`55006`), slot is absent (`42704`), non-outage refusal
    /// (`42501`, `55000`, `XX000`), or unresumable snapshot is owed.
    Pending,
    /// Upstream is quiet; database stays cold.
    Quiet,
}

/// Pass F's upstream-unavailability error built only by its per-kind `outage(site, code)`
/// predicate (distinct from feed `Unavailable{position}` end; X12'''', X12-o).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpstreamOutage {
    pub site: String,
    pub cause: String,
}

impl UpstreamOutage {
    pub fn into_evidence_string(&self) -> String {
        format!("{}: {}", self.site, self.cause)
    }
}

/// Outcome of pass F's core lease-release dispatch taking bare [`PendingRelease`] (X7-r', X12).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeaseReleaseOutcome {
    Released,
    /// Slot already absent (merged cover union re-fire or retry after crash): `Done` (X12).
    AlreadyGone,
    /// Slot still held by a superseded session: failed T34 attempt that backs off/escalates (X12).
    StillHeld { detail: String },
}

/// Result of firing one due item. Only `Failed` counts toward escalation (T34): an act whose precondition never comes
/// and which must escalate as an incident (an admitted drop that never seals, Pass C §3.3) answers `Failed`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FireOutcome {
    Done,
    Superseded,
    /// Precondition not yet satisfied, with no time it will be (e.g. `Release::AtEnd` on a live head, a pin or fork whose
    /// time the cell's fork floor has not passed): re-checked at the escalation ceiling, and not a failure.
    NotYet,
    /// The act made its progress and asks to fire again at `at` (milliseconds), as disposal does while storage remains:
    /// re-armed at `at`, and not a failure.
    Later { at: Millis },
    /// Deferred without dropping (Amendment 7: row deadline while database is `Suspended`): re-checked at the escalation
    /// ceiling, and not a failure.
    Deferred,
    /// The act belongs to the shard's next owner (a control replica's membership view ranks another node first during
    /// churn): re-checked after a shard review, and not a failure.
    Rerouted,
    /// Transient/outage failure: advances T34 backoff toward `Escalated`.
    Failed { error: String },
}

/// Ports injected into [`DueRunner`] for head inspection, wakes, pass F probe/release, row
/// deadlines, and pool-level work.
#[async_trait]
pub trait DueExecutor: Send + Sync {
    /// Holds portable invitations at a moved source or at a destination whose adoption is unpublished.
    async fn holds_due_for_move(&self, db: Db) -> Result<bool>;
    async fn head_state(&self, db: Db) -> Result<HeadFireState>;
    async fn wake_if_cold(&self, db: Db) -> Result<bool>;
    async fn park_if_idle(&self, db: Db) -> Result<()>;
    async fn reseat(&self, db: Db) -> Result<()>;
    async fn probe_source(&self, demand: &SourceDemand) -> std::result::Result<SourceProbeOutcome, UpstreamOutage>;
    /// Pass F's core source-kind dispatch taking bare [`PendingRelease`] and reading NO head (X7-r').
    async fn release_lease(&self, pending: &PendingRelease) -> std::result::Result<LeaseReleaseOutcome, String>;
    /// Folds a confirmed release on a serving writer, if there is one, without waking a database.
    async fn record_source_lease_release(&self, db: Db, generation: u64) -> Result<()>;
    /// Fires one Amendment 7 row deadline once the database is live (non-suspended, non-moved).
    async fn fire_row_deadline(&self, db: Db, row: &RowDeadlineDue) -> Result<()>;
    /// Runs any generic pool-level or wake-based purpose (`Erase`, `Collect`, `App`, `Dispose`, ...).
    async fn run_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome>;
    /// Retires a disposed database's cell registers, named by the `register_disposal` invitation this node's claim
    /// indexed. A node's role cannot delete them, so the node asks the control process ([`RegisterDisposal`]).
    async fn dispose_registers(&self, claimed: &DueMarker) -> Result<Disposal>;
}

/// Which due-queue shards this node owns. A shard is owned by the pool member that ranks first for its rank key; the
/// [`DueRunner`] asks before it acquires a shard and again before every batch it fires from one.
pub trait ShardOwnership: Send + Sync {
    fn owns(&self, rank_key: &str, now: Millis) -> bool;
}

/// [`ShardOwnership`] read from the node's view of its pool's membership.
pub struct MemberShardOwnership {
    membership: Arc<Membership>,
    pool: Pool,
    node: NodeId,
}

impl MemberShardOwnership {
    pub fn new(membership: Arc<Membership>, pool: Pool, node: NodeId) -> Arc<Self> {
        Arc::new(Self { membership, pool, node })
    }
}

impl ShardOwnership for MemberShardOwnership {
    fn owns(&self, rank_key: &str, now: Millis) -> bool {
        self.membership.ranks_first(&self.pool, &self.node, rank_key, now)
    }
}

/// Which member of a pool ranks first for a due-queue shard's rank key, in this process's view of the pool's membership.
/// The control process asks it before it disposes registers for a node.
pub trait PoolShardOwners: Send + Sync {
    fn ranks_first(&self, pool: &Pool, node: &NodeId, rank_key: &str, now: Millis) -> bool;
}

impl PoolShardOwners for Membership {
    fn ranks_first(&self, pool: &Pool, node: &NodeId, rank_key: &str, now: Millis) -> bool {
        self.pool(pool).is_some_and(|view| view.ranks_first(node, rank_key, now))
    }
}

/// How often a [`DueRunner`] reviews which shards it owns, and how often an owned shard pages its queue for invitations
/// another node armed.
pub const SHARD_REVIEW_EVERY: Duration = Duration::from_secs(5);

/// The most invitations one owned shard fires in one batch before it asks to split.
const FIRE_BATCH: usize = 64;

/// Applies one whole-set report (T11a-I): every invitation the set calls for is armed in the time index before the
/// report record's CAS, so the record never names an item the index lacks. An invitation armed for a CAS that is then
/// lost stays: it may be shared with the winner's set, and its fire re-checks what is owed, so it is spurious only.
/// A set naming a `Source` keeps the database's one [`DueKind::Source`] sampling chain armed.
pub(crate) async fn report_due(
    registers: &Registers, pool: &Pool, armed_by: &str, db: Db, position: ReportPosition, set: DueSet,
) -> Result<ApplyReportOutcome> {
    let timers = registers.timers();
    for due in crate::due::due_commit(&set) {
        timers.arm(&DueMarker::of_db(pool.clone(), due.at, due.kind, db), armed_by).await?;
    }
    for purpose in &set.entries {
        match purpose {
            DuePurpose::ResolveFamily { position } => {
                timers.arm(&DueMarker::family_resolution(pool.clone(), db, *position), armed_by).await?;
            }
            DuePurpose::AfterErase(after) => arm_after_erase(registers, pool, db, after, armed_by).await?,
            DuePurpose::ScopeJob { due, at_micros } => arm_scope_job(registers, pool, db, due, *at_micros, armed_by).await?,
            DuePurpose::LeaseRelease(release) => {
                let marker = DueMarker::lease_release(pool.clone(), db, release.generation());
                timers.arm_reported(&marker, armed_by, position).await?;
            }
            _ => {}
        }
    }
    if set.entries.iter().any(|purpose| matches!(purpose, DuePurpose::Source(_))) {
        timers.arm_reported(&DueMarker::of_db(pool.clone(), 0, DueKind::Source, db), armed_by, position).await?;
    }
    registers.control_records().apply_due_report(pool, db, position, set).await
}

/// Arms `after`, a follow-up the erase of `issuer` owes, as one item keyed by the erase, what is owed, the owner and the
/// placement version, its payload in the body (SHARD-v2 R52, R53).
async fn arm_after_erase(registers: &Registers, pool: &Pool, issuer: Db, after: &crate::due::AfterErase, armed_by: &str) -> Result<()> {
    let payload = serde_json::to_string(after)
        .map_err(|error| Anomaly::from_code(crate::errors::DUE_KEY, format!("An erase follow-up does not encode: {error}")))?;
    registers.timers().arm_named(&DueMarker::after_erase(pool.clone(), issuer, after), armed_by, Some(&payload)).await
}

/// Arms `scope`, a scoped-erase job of `issuer`, as one item keyed by the job, the erase it follows, the owner and the placement
/// version, due at `at_micros` of the keeper-witnessed clock paced to milliseconds, its payload in the body (SHARD-v2 §5.1 R56).
async fn arm_scope_job(
    registers: &Registers, pool: &Pool, issuer: Db, scope: &crate::due::ScopeJobDue, at_micros: i64, armed_by: &str,
) -> Result<()> {
    let payload = serde_json::to_string(scope)
        .map_err(|error| Anomaly::from_code(crate::errors::DUE_KEY, format!("A scoped-erase job does not encode: {error}")))?;
    let marker = DueMarker::scope_job(pool.clone(), crate::due_queue::pacing_millis(at_micros), issuer, scope);
    registers.timers().arm_named(&marker, armed_by, Some(&payload)).await
}

/// In-memory, non-persisted node work owned by [`DueRunner`] (T18, T39a).
#[derive(Default)]
struct InMemoryItems {
    idle_parks: BTreeMap<Db, Instant>,
    reseats: BTreeSet<Db>,
}

/// What a [`DueRunner`] is built from.
pub struct DueRunnerParts {
    pub pool: Pool,
    /// This node, recorded as the armer of what the runner arms.
    pub node: NodeId,
    pub monotonic: Arc<dyn Monotonic>,
    pub wall: Arc<dyn WallClock>,
    pub config: DueRunnerConfig,
    pub registers: Registers,
    pub executor: Arc<dyn DueExecutor>,
    pub ownership: Arc<dyn ShardOwnership>,
}

/// One `DueRunner` Active Object per node (Pass C §1.5, §2, §3.3).
pub struct DueRunner {
    pool: Pool,
    node: NodeId,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    config: DueRunnerConfig,
    registers: Registers,
    executor: Arc<dyn DueExecutor>,
    ownership: Arc<dyn ShardOwnership>,
    wake_permits: Arc<Semaphore>,
    in_memory: Mutex<InMemoryItems>,
    notice: Arc<Notify>,
    failures: TimerFailureCounters,
}

/// One shard this node fires, as its [`DueRunner`] holds it.
struct HeldShard {
    split: bool,
    /// Tells this tenure's task apart from a later one of the same shard.
    tenure: u64,
    stop: CancellationToken,
}

impl DueRunner {
    pub fn new(parts: DueRunnerParts) -> Self {
        let DueRunnerParts { pool, node, monotonic, wall, config, registers, executor, ownership } = parts;
        let wake_permits = Arc::new(Semaphore::new(config.max_wake_concurrency));
        Self {
            pool,
            node,
            monotonic,
            wall,
            config,
            registers,
            executor,
            ownership,
            wake_permits,
            in_memory: Mutex::new(InMemoryItems::default()),
            notice: Arc::new(Notify::new()),
            failures: TimerFailureCounters::default(),
        }
    }

    pub fn config(&self) -> DueRunnerConfig { self.config }

    /// This runner's failed-attempt counters, by due kind.
    pub fn failures(&self) -> &TimerFailureCounters { &self.failures }

    fn records(&self) -> ControlRecords { self.registers.control_records() }

    /// Schedules an in-memory, non-persisted idle-park deadline for `db` (T18).
    pub fn schedule_idle_park(&self, db: Db, at: Instant) {
        self.in_memory.lock().idle_parks.insert(db, at);
        self.notice.notify_one();
    }

    pub fn cancel_idle_park(&self, db: Db) {
        self.in_memory.lock().idle_parks.remove(&db);
    }

    /// Arms an in-memory `Reseat` item when the pool format minimum rises above a seated writer's
    /// `format_ceiling` (T39a).
    pub fn schedule_reseat(&self, db: Db) {
        self.in_memory.lock().reseats.insert(db);
        self.notice.notify_one();
    }

    /// Applies an incoming report through [`report_due`]: invitations first, then the record CAS.
    pub async fn apply_report(
        &self,
        db: Db,
        position: ReportPosition,
        set: DueSet,
    ) -> Result<ApplyReportOutcome> {
        report_due(&self.registers, &self.pool, self.node.as_str(), db, position, set).await
    }

    /// Derives a [`DueSet`] from Pass D's pure [`rtdb_reclaim::due_items`] (`DueItem::{Erase, Collect, Dispose}`)
    /// and applies it through [`Self::apply_report`].
    pub async fn report_reclaim(
        &self,
        evidence: &rtdb_reclaim::DueEvidence,
        position: ReportPosition,
        extra: &crate::due::DeriveInput,
        disposition: crate::due::Disposition,
    ) -> Result<ApplyReportOutcome> {
        let mut input = extra.clone();
        for item in rtdb_reclaim::due_items(evidence) {
            match item {
                rtdb_reclaim::DueItem::Erase { due, .. } => {
                    input.has_open_erase = true;
                    input.erase_due_micros = Some(match input.erase_due_micros {
                        Some(existing) => existing.min(due.0),
                        None => due.0,
                    });
                }
                rtdb_reclaim::DueItem::Collect { .. } => {
                    input.needs_collect = true;
                }
                rtdb_reclaim::DueItem::Dispose { due, .. } => {
                    let at = due.map_or(0, |ts| ts.0);
                    input.dispose_at_micros = Some(match input.dispose_at_micros {
                        Some(existing) => existing.min(at),
                        None => at,
                    });
                }
            }
        }
        let set = crate::due::derive(&input, disposition);
        self.apply_report(Db(evidence.database), position, set).await
    }

    /// Fires one due purpose, implementing:
    /// - Exhaustive `Release` match with `End{Dropped}` head gate on `AtEnd` only (X7-r')
    /// - Amendment 7 row deadlines (deferred while suspended, destination-only after move)
    /// - Bounded wake concurrency for wake-requiring purposes.
    pub async fn fire_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
        match purpose {
            DuePurpose::LeaseRelease(release) => {
                // X7-w / X7-r': lease releases are pool-level and NEVER wake the database.
                match release {
                    Release::Superseded(pending) => self.dispatch_lease_release(pending).await,
                    Release::AtEnd(pending) => match self.executor.head_state(db).await? {
                        HeadFireState::EndDropped => self.dispatch_lease_release(pending).await,
                        HeadFireState::Hot | HeadFireState::Cold | HeadFireState::Suspended => {
                            Ok(FireOutcome::NotYet)
                        }
                        HeadFireState::EndMoved | HeadFireState::OtherEnd => Ok(FireOutcome::Superseded),
                    },
                }
            }
            DuePurpose::RowDeadline(row) => {
                // Amendment 7: deferred (never dropped!) while Suspended; destination-only after move.
                match self.executor.head_state(db).await? {
                    HeadFireState::Suspended => Ok(FireOutcome::Deferred),
                    HeadFireState::EndMoved | HeadFireState::EndDropped | HeadFireState::OtherEnd => {
                        Ok(FireOutcome::Superseded)
                    }
                    HeadFireState::Hot | HeadFireState::Cold => {
                        let _permit = self.wake_permits.acquire().await.expect("semaphore open");
                        self.executor.fire_row_deadline(db, row).await?;
                        Ok(FireOutcome::Done)
                    }
                }
            }
            DuePurpose::Source(_) => self.sample_sources(db, None).await,
            other => {
                let _permit = if !other.is_pool_level() {
                    Some(self.wake_permits.acquire().await.expect("semaphore open"))
                } else {
                    None
                };
                self.executor.run_purpose(db, other).await
            }
        }
    }

    async fn dispatch_lease_release(&self, pending: &PendingRelease) -> Result<FireOutcome> {
        match self.executor.release_lease(pending).await {
            Ok(LeaseReleaseOutcome::Released | LeaseReleaseOutcome::AlreadyGone) => Ok(FireOutcome::Done),
            Ok(LeaseReleaseOutcome::StillHeld { detail }) => Ok(FireOutcome::Failed { error: detail }),
            Err(error) => Ok(FireOutcome::Failed { error }),
        }
    }

    async fn fire_lease_release(&self, db: Db, generation: u64, offered: ReportPosition) -> Result<FireOutcome> {
        let report_key = self.records().due_report_key(&self.pool, db)?;
        let Some(report) = self.records().due_reports().read(&report_key).await? else {
            return Ok(FireOutcome::NotYet);
        };
        if report.value.position < offered {
            return Ok(FireOutcome::NotYet);
        }
        let release = report.value.set.entries.into_iter().find(|purpose| {
            matches!(purpose, DuePurpose::LeaseRelease(release) if release.generation() == generation)
        });
        let Some(purpose) = release else {
            return Ok(if report.value.position == offered && offered.is_cover() {
                FireOutcome::NotYet
            } else {
                FireOutcome::Superseded
            });
        };
        let outcome = self.fire_purpose(db, &purpose).await?;
        if outcome == FireOutcome::Done && matches!(purpose, DuePurpose::LeaseRelease(Release::Superseded(_))) {
            self.executor.record_source_lease_release(db, generation).await?;
        }
        Ok(outcome)
    }

    /// One source sample of `db`: probes every `Source` entry its report record names, without reading a head first
    /// (X12, T11a-S). `Superseded` when the record names no source, which ends the database's sampling chain.
    async fn sample_sources(&self, db: Db, offered: Option<ReportPosition>) -> Result<FireOutcome> {
        let key = self.records().due_report_key(&self.pool, db)?;
        let current = self.records().due_reports().read(&key).await?;
        let current_position = current.as_ref().map(|record| record.value.position);
        if current_position < offered {
            return Ok(FireOutcome::NotYet);
        }
        let Some(record) = current else { return Ok(FireOutcome::Superseded) };
        let position = record.value.position;
        let demands: Vec<SourceDemand> = record.value.set.entries.into_iter()
            .filter_map(|purpose| match purpose { DuePurpose::Source(demand) => Some(demand), _ => None })
            .collect();
        if demands.is_empty() {
            return Ok(if offered == Some(position) && position.is_cover() {
                FireOutcome::NotYet
            } else {
                FireOutcome::Superseded
            });
        }
        let mut outcome = FireOutcome::Done;
        for demand in &demands {
            if let failed @ FireOutcome::Failed { .. } = self.sample_source_demand(db, demand, position).await? {
                outcome = failed;
            }
        }
        Ok(outcome)
    }

    async fn sample_source_demand(
        &self,
        db: Db,
        demand: &SourceDemand,
        expected_pos: ReportPosition,
    ) -> Result<FireOutcome> {
        // Probe reads NO head (X12).
        let probed = self.executor.probe_source(demand).await;

        // Verify entry is still named by the authoritative report record before acting (T11a-S, T11a-I).
        let report_key = self.records().due_report_key(&self.pool, db)?;
        let current = self.records().due_reports().read(&report_key).await?;
        let still_live = current.as_ref().is_some_and(|tagged| {
            tagged.value.position == expected_pos && tagged.value.set.entries.iter().any(|purpose| {
                matches!(purpose, DuePurpose::Source(current) if current == demand)
            })
        });
        if !still_live {
            // Entry superseded while probe was in flight: discard outcome, never back off/escalate!
            return Ok(FireOutcome::Superseded);
        }

        match probed {
            Ok(SourceProbeOutcome::Quiet) => Ok(FireOutcome::Done),
            Ok(SourceProbeOutcome::Pending) => {
                let _permit = self.wake_permits.acquire().await.expect("semaphore open");
                let _woke = self.executor.wake_if_cold(db).await?;
                Ok(FireOutcome::Done)
            }
            Err(outage) => Ok(FireOutcome::Failed { error: outage.into_evidence_string() }),
        }
    }

    /// Pure T34 state transition for one item's attempt failure: exponential backoff up to
    /// `max_attempts`, then `Escalated{since_micros, last_error, attempts}` refiring at the
    /// required non-zero `escalation_ceiling`.
    pub fn record_failure(
        &self,
        current: Option<&DueItemState>,
        now_micros: i64,
        error: String,
    ) -> (DueItemState, Duration) {
        let attempts = match current {
            Some(DueItemState::Backing { attempts, .. }) => attempts.saturating_add(1),
            Some(DueItemState::Escalated { attempts, .. }) => attempts.saturating_add(1),
            _ => 1,
        };
        if attempts >= self.config.max_attempts {
            let since_micros = match current {
                Some(DueItemState::Escalated { since_micros, .. }) => *since_micros,
                _ => now_micros,
            };
            let state = DueItemState::Escalated { since_micros, last_error: error, attempts };
            (state, self.config.escalation_ceiling)
        } else {
            let delay = self.retry_delay(attempts);
            let next_at_micros = now_micros.saturating_add(delay.as_micros() as i64);
            let state = DueItemState::Backing { attempts, next_at_micros, last_error: error };
            (state, delay)
        }
    }

    /// The wait before attempt `attempts + 1` of a failing item: exponential from the initial backoff, and the required
    /// non-zero escalation ceiling once the item has escalated (T34).
    fn retry_delay(&self, attempts: u32) -> Duration {
        if attempts >= self.config.max_attempts {
            return self.config.escalation_ceiling;
        }
        let shift = attempts.saturating_sub(1).min(16);
        self.config.initial_backoff.saturating_mul(1u32 << shift).min(self.config.escalation_ceiling)
    }

    /// Drains due in-memory `Reseat` and idle-park items once.
    pub async fn run_in_memory_due(&self, now: Instant) -> Result<()> {
        let (reseats, parks) = {
            let mut mem = self.in_memory.lock();
            let reseats: Vec<Db> = std::mem::take(&mut mem.reseats).into_iter().collect();
            let due_parks: Vec<Db> = mem
                .idle_parks
                .iter()
                .filter_map(|(&db, &at)| (at <= now).then_some(db))
                .collect();
            for db in &due_parks {
                mem.idle_parks.remove(db);
            }
            (reseats, due_parks)
        };
        for db in reseats {
            let _ = self.executor.reseat(db).await;
        }
        for db in parks {
            let _ = self.executor.park_if_idle(db).await;
        }
        Ok(())
    }

    /// Active Object event loop selecting over the next in-memory due instant, report notices, due-queue topology
    /// changes, the shard review instant and cancellation (Pass C §1.5, §3.3). It fires no shard it does not own: each
    /// owned shard runs as one tenure, reconciled from that shard alone when it is acquired (audit 7 S8).
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        let mut review = tokio::time::interval(SHARD_REVIEW_EVERY);
        review.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut held: BTreeMap<DueShard, HeldShard> = BTreeMap::new();
        let mut tenures: JoinSet<(DueShard, u64)> = JoinSet::new();
        let mut next_tenure = 0_u64;
        let mut family_backfill = crate::fired_dues::FamilyBackfill::default();
        loop {
            let next_idle = self
                .in_memory
                .lock()
                .idle_parks
                .values()
                .copied()
                .min();
            tokio::select! {
                _ = cancellation.cancelled() => break,
                _ = self.notice.notified() => {
                    let now = self.monotonic.now().into_tokio();
                    let _ = self.run_in_memory_due(now).await;
                }
                _ = self.registers.timer_notices().topology().notified() => {
                    self.review_shards(&mut held, &mut tenures, &mut next_tenure, &cancellation).await;
                }
                _ = review.tick() => {
                    self.review_shards(&mut held, &mut tenures, &mut next_tenure, &cancellation).await;
                    if let Err(error) = self.registers.fired_dues().backfill_family_page(&self.pool, &mut family_backfill).await {
                        tracing::warn!(code = %error.code.name, "Could not populate the fired deadline family index");
                    }
                }
                Some(ended) = tenures.join_next(), if !tenures.is_empty() => {
                    if let Ok((shard, tenure)) = ended
                        && held.get(&shard).is_some_and(|current| current.tenure == tenure)
                    {
                        held.remove(&shard);
                    }
                }
                _ = async {
                    match next_idle {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    let now = self.monotonic.now().into_tokio();
                    let _ = self.run_in_memory_due(now).await;
                }
            }
        }
        for shard in held.values() {
            shard.stop.cancel();
        }
        while tenures.join_next().await.is_some() {}
    }

    /// Starts a tenure for each shard this node now ranks first for, and stops each tenure whose shard it no longer
    /// owns or whose split changed.
    async fn review_shards(
        self: &Arc<Self>,
        held: &mut BTreeMap<DueShard, HeldShard>,
        tenures: &mut JoinSet<(DueShard, u64)>,
        next_tenure: &mut u64,
        cancellation: &CancellationToken,
    ) {
        let shards = match self.registers.timers().shards(&self.pool).await {
            Ok(shards) => shards,
            Err(error) => {
                tracing::warn!(code = %error.code.name, "Could not read the due queue's shards");
                return;
            }
        };
        let now = crate::wall_millis(self.wall.as_ref());
        let owned: BTreeMap<DueShard, bool> = shards
            .into_iter()
            .filter(|(shard, _)| self.ownership.owns(&shard.rank_key(&self.pool), now))
            .collect();
        held.retain(|shard, tenure| {
            let keep = owned.get(shard) == Some(&tenure.split) && !tenure.stop.is_cancelled();
            if !keep {
                tenure.stop.cancel();
            }
            keep
        });
        for (shard, split) in owned {
            if held.contains_key(&shard) {
                continue;
            }
            *next_tenure += 1;
            let tenure = *next_tenure;
            let stop = cancellation.child_token();
            let (runner, stopping, owned_shard) = (Arc::clone(self), stop.clone(), shard.clone());
            tenures.spawn(async move {
                runner.run_shard(owned_shard.clone(), split, stopping).await;
                (owned_shard, tenure)
            });
            held.insert(shard, HeldShard { split, tenure, stop });
        }
    }

    /// One tenure of an owned shard. Acquisition reconciles this shard alone: [`DueRegisters::rebuild`] publishes what its
    /// summary announced and pages its queue; nothing else in the pool is listed. The tenure ends when the node no longer
    /// ranks first for the shard (asked before every batch and again before every fire in it), when a review stops it, or
    /// at cancellation. Whatever it has not fired is still queued, so the next owner fires it.
    ///
    /// [`DueRegisters::rebuild`]: crate::due_queue::DueRegisters::rebuild
    async fn run_shard(self: Arc<Self>, shard: DueShard, mut split: bool, stop: CancellationToken) {
        let timers = self.registers.timers();
        let notices = self.registers.timer_notices();
        let mut invitations = notices.subscribe(&self.pool, &shard);
        let rank_key = shard.rank_key(&self.pool);
        let mut deadlines: BTreeMap<String, DueWork> = BTreeMap::new();
        match timers.rebuild(&self.pool, &shard).await {
            Ok(work) => deadlines.extend(work.into_iter().map(|work| (work.key(), work))),
            Err(error) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not reconcile an acquired due shard"),
        }
        let mut repair = tokio::time::interval_at(self.monotonic.now().into_tokio() + SHARD_REVIEW_EVERY, SHARD_REVIEW_EVERY);
        repair.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut cursor = None;
        loop {
            let next = deadlines.first_key_value().map(|(_, work)| work.marker.at);
            tokio::select! {
                _ = stop.cancelled() => break,
                () = self.until_wall(next) => {
                    let now = crate::wall_millis(self.wall.as_ref());
                    if !self.ownership.owns(&rank_key, now) {
                        break;
                    }
                    let mut ready = Vec::new();
                    while ready.len() < FIRE_BATCH
                        && deadlines.first_key_value().is_some_and(|(_, work)| work.marker.at <= now)
                    {
                        ready.extend(deadlines.pop_first().map(|(_, work)| work));
                    }
                    if !split && deadlines.first_key_value().is_some_and(|(_, work)| work.marker.at <= now) {
                        split = timers.split(&self.pool, &shard).await.unwrap_or_else(|error| {
                            tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not split a due shard");
                            false
                        });
                    }
                    let mut ranks_first = true;
                    for work in ready {
                        if stop.is_cancelled() {
                            break;
                        }
                        if !self.ownership.owns(&rank_key, crate::wall_millis(self.wall.as_ref())) {
                            ranks_first = false;
                            break;
                        }
                        if let Err(error) = self.fire_work(&work, split).await {
                            tracing::warn!(code = %error.code, key = %work.marker.key(), "Could not fire a due invitation");
                        }
                    }
                    if let Err(error) = timers.refresh_summary(&self.pool, &shard, None).await {
                        tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not refresh a due shard's summary");
                    }
                    if !ranks_first {
                        break;
                    }
                }
                event = invitations.recv() => match event {
                    Ok((work, armed)) => {
                        let key = work.key();
                        if armed {
                            deadlines.insert(key, work);
                        } else {
                            deadlines.remove(&key);
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        cursor = None;
                        repair.reset_immediately();
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                _ = repair.tick() => match timers.repair_page(&self.pool, &shard, cursor.take(), next).await {
                    Ok(page) => {
                        if split && page.after.is_none() && page.work.is_empty()
                            && let Err(error) = timers.merge_if_empty(&self.pool, &shard).await
                        {
                            tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not merge an empty due shard");
                        }
                        cursor = page.through.clone();
                        apply_repair_page(&mut deadlines, page);
                    }
                    Err(error) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not page a due shard"),
                },
            }
        }
        notices.unsubscribe(&self.pool, &shard, invitations);
    }

    /// Runs `act` under the claim `held` to its end, renewing the claim every quarter of the escalation ceiling to one
    /// ceiling ahead ([`Attempt::Renew`]), and answers the act's outcome with the claim's last successor. A claim's
    /// successor comes due only after a ceiling without renewal, so a live act is never cut short and no other runner
    /// fires the item while it runs, even under wall-clock skew of up to three quarters of the ceiling.
    ///
    /// `None` when a renewal finds the claim retired (the item was cleared or disposed while the act ran), or when
    /// renewals keep failing until half the claim is left: the act is then stopped, because the item is no longer this
    /// runner's to act on.
    async fn run_claimed(
        &self, act: impl std::future::Future<Output = Result<FireOutcome>>, mut held: DueWork,
    ) -> Option<(FireOutcome, DueWork)> {
        let timers = self.registers.timers();
        let ceiling = self.config.escalation_ceiling;
        tokio::pin!(act);
        loop {
            tokio::select! {
                biased;
                result = &mut act => {
                    let outcome = result.unwrap_or_else(|error| FireOutcome::Failed {
                        error: format!("{}: {}", error.code, error.message.as_deref().unwrap_or_default()),
                    });
                    return Some((outcome, held));
                }
                () = self.monotonic.sleep(ceiling / 4) => {
                    let now = crate::wall_millis(self.wall.as_ref());
                    match timers.retime(&held, now.saturating_add(millis(ceiling)), Attempt::Renew).await {
                        Ok(Some(renewed)) => held = renewed.work,
                        Ok(None) => {
                            tracing::warn!(key = %held.marker.key(), "A due item's claim was retired while its act ran; the act stops");
                            return None;
                        }
                        Err(error) if held.marker.at.saturating_sub(now) <= millis(ceiling / 2) => {
                            tracing::warn!(key = %held.marker.key(), code = %error.code.name, "A due item's claim could not be renewed; the act stops");
                            return None;
                        }
                        Err(error) => tracing::debug!(key = %held.marker.key(), code = %error.code.name, "A due item's claim renewal failed"),
                    }
                }
            }
        }
    }

    /// Sleeps until the wall-clock instant `at`, or forever when nothing is due.
    async fn until_wall(&self, at: Option<Millis>) {
        let Some(at) = at else { return std::future::pending().await };
        let remaining = u64::try_from(at.saturating_sub(crate::wall_millis(self.wall.as_ref()))).unwrap_or(0);
        self.monotonic.sleep(Duration::from_millis(remaining)).await
    }

    /// Fires one invitation under a claim (audit 7 S8). The claim is a [`DueRegisters::retime`] of the invitation's
    /// generation to one escalation ceiling ahead: only the runner whose CAS retires that generation acts, so neither an
    /// old and a new shard owner nor two tenures of one node fire it twice, and its successor stays queued, so a runner
    /// that stops or dies mid-fire never loses it. While the act runs the runner renews its claim every quarter of the
    /// ceiling ([`Self::run_claimed`]), so the successor never comes due while the act runs and the act is never cut
    /// short. The act's outcome then settles the successor, re-times it for the item's next occurrence, or backs it off
    /// toward the escalation ceiling (T34).
    ///
    /// [`DueRegisters::retime`]: crate::due_queue::DueRegisters::retime
    pub(crate) async fn fire_work(&self, work: &DueWork, split: bool) -> Result<()> {
        let timers = self.registers.timers();
        if split && timers.relocate(work).await? {
            return Ok(());
        }
        if !timers.current(work).await? {
            return Ok(());
        }
        let ceiling = self.config.escalation_ceiling;
        let now = crate::wall_millis(self.wall.as_ref());
        if self.holds_due_for_move(&work.marker).await? {
            timers.retime(work, now.saturating_add(millis(ceiling)), Attempt::Wait).await?;
            return Ok(());
        }
        let Some(claim) = timers.retime(work, now.saturating_add(millis(ceiling)), Attempt::Claim { by: &self.node }).await? else {
            return Ok(());
        };
        let Some((outcome, held)) = self.run_claimed(self.fire_marker(&work.marker, &claim.work.marker), claim.work.clone()).await
        else {
            return Ok(());
        };
        let claim = crate::due_queue::Retimed { work: held, failures: claim.failures };
        let now = crate::wall_millis(self.wall.as_ref());
        let outcome = if self.holds_due_for_move(&work.marker).await? { FireOutcome::NotYet } else { outcome };
        match outcome {
            FireOutcome::Done if work.marker.kind == DueKind::Source => {
                let next = now.saturating_add(millis(self.config.source_sample_interval));
                timers.retime(&claim.work, next, Attempt::Succeeded).await?;
            }
            FireOutcome::Done | FireOutcome::Superseded => timers.settle(&claim.work, now).await?,
            FireOutcome::Later { at } => {
                timers.retime(&claim.work, at.max(now), Attempt::Succeeded).await?;
            }
            FireOutcome::NotYet | FireOutcome::Deferred => {
                timers.retime(&claim.work, now.saturating_add(millis(ceiling)), Attempt::Wait).await?;
            }
            FireOutcome::Rerouted => {
                timers.retime(&claim.work, now.saturating_add(millis(SHARD_REVIEW_EVERY)), Attempt::Wait).await?;
            }
            FireOutcome::Failed { error } => {
                let attempts = u32::from(claim.failures) + 1;
                let delay = self.retry_delay(attempts);
                if let Some(retried) = timers.retime(&claim.work, now.saturating_add(millis(delay)), Attempt::Retry).await? {
                    self.failures.record(work.marker.kind, retried.failures);
                }
                if attempts >= self.config.max_attempts {
                    tracing::warn!(key = %work.marker.key(), attempts, error = %error, "A due item escalated");
                } else {
                    tracing::debug!(key = %work.marker.key(), attempts, error = %error, "A due item backs off");
                }
            }
        }
        Ok(())
    }

    /// Fires what `marker` names as its due purpose (Pass C §3.3). A `source` marker samples its database's sources.
    ///
    /// `claimed` is the successor the fire's claim indexed. The claim's CAS removed `marker`'s own entry from its subject
    /// index and carried the entry's body (payload, segment subject, deadline) onto `claimed`, so every body read goes
    /// through `claimed`, and register disposal names `claimed`, the invitation that is armed while the fire runs.
    async fn fire_marker(&self, marker: &DueMarker, claimed: &DueMarker) -> Result<FireOutcome> {
        if self.holds_due_for_move(marker).await? {
            return Ok(FireOutcome::NotYet);
        }
        let timers = self.registers.timers();
        let at_micros = marker.at.saturating_mul(1_000);
        let malformed = |what: &str| Anomaly::from_code(crate::errors::DUE_KEY, format!("{} names no {what}", marker.key()));
        let db = || marker.db().ok_or_else(|| malformed("database"));
        let purpose = match marker.kind {
            DueKind::Source => return self.sample_sources(db()?, timers.marker_report_position(claimed).await?).await,
            DueKind::LeaseRelease => {
                let generation = marker.lease_generation().ok_or_else(|| malformed("lease generation"))?;
                let offered = timers.marker_report_position(claimed).await?.ok_or_else(|| malformed("lease report position"))?;
                return self.fire_lease_release(db()?, generation, offered).await;
            }
            DueKind::RegisterDisposal => {
                return Ok(match self.executor.dispose_registers(claimed).await? {
                    Disposal::Disposed => FireOutcome::Done,
                    Disposal::NotOwner => FireOutcome::Rerouted,
                });
            }
            DueKind::RowDeadline => {
                let (db, event_id) = marker.row_deadline_subject().ok_or_else(|| malformed("row deadline"))?;
                let Some(payload) = timers.marker_name(claimed).await? else { return Ok(FireOutcome::Superseded) };
                let timer: rtdb_fold_persisted::row_deadlines::RowDeadlineTimer =
                    serde_json::from_str(&payload).map_err(|_| malformed("row deadline payload"))?;
                if timer.event_id != event_id {
                    return Err(malformed("matching row deadline payload"));
                }
                return self.fire_purpose(db, &DuePurpose::RowDeadline(RowDeadlineDue::from(&timer))).await;
            }
            DueKind::Orphan | DueKind::Fence => {
                let subject = timers.marker_segment(claimed).await?.ok_or_else(|| malformed("segment subject"))?;
                let segment_id = u128::from_str_radix(marker.subject(), 16).map_err(|_| malformed("segment"))?;
                let db = subject.db;
                let segment = serde_json::to_vec(&SegmentDuePayload { segment_id, subject })
                    .map_err(|_| malformed("encodable segment"))?;
                let purpose = if marker.kind == DueKind::Orphan {
                    DuePurpose::Orphan { segment, at_micros }
                } else {
                    DuePurpose::Fence { segment, at_micros }
                };
                return self.fire_purpose(db, &purpose).await;
            }
            DueKind::ForkEdge => {
                let parent = timers.marker_name(claimed).await?
                    .and_then(|name| Uuid::try_parse(&name).ok())
                    .ok_or_else(|| malformed("fork parent"))?;
                DuePurpose::ForkEdge { parent, at_micros }
            }
            DueKind::ForkStaging => {
                let attempt = timers.marker_name(claimed).await?.ok_or_else(|| malformed("staging attempt"))?;
                DuePurpose::ForkStaging { attempt, at_micros }
            }
            DueKind::Fork => DuePurpose::Fork { at_micros: timers.marker_deadline(claimed).await?.saturating_mul(1_000) },
            DueKind::Unbound => DuePurpose::Unbound { at_micros },
            DueKind::Awake => DuePurpose::Awake { at_micros },
            DueKind::Dispose => DuePurpose::Dispose { at_micros },
            DueKind::Erasure => DuePurpose::Erase { due_at_micros: Some(at_micros) },
            DueKind::ResolveFamily => DuePurpose::ResolveFamily {
                position: marker.family_erase_position().ok_or_else(|| malformed("family erase position"))?,
            },
            DueKind::AfterErase => {
                let Some(payload) = timers.marker_name(claimed).await? else { return Ok(FireOutcome::Superseded) };
                let after: crate::due::AfterErase = serde_json::from_str(&payload).map_err(|_| malformed("erase follow-up payload"))?;
                if !marker.names_after_erase(db()?, &after) {
                    return Err(malformed("matching erase follow-up payload"));
                }
                DuePurpose::AfterErase(after)
            }
            DueKind::ScopeJob => {
                let Some(payload) = timers.marker_name(claimed).await? else { return Ok(FireOutcome::Superseded) };
                let due: crate::due::ScopeJobDue = serde_json::from_str(&payload).map_err(|_| malformed("scoped-erase job payload"))?;
                if !marker.names_scope_job(db()?, &due) {
                    return Err(malformed("matching scoped-erase job payload"));
                }
                DuePurpose::ScopeJob { due, at_micros }
            }
            DueKind::Collect => DuePurpose::Collect { due_at_micros: Some(at_micros) },
            DueKind::Sweep => DuePurpose::Sweep { at_micros },
            DueKind::PinExpiry => DuePurpose::PinExpiry { at_micros },
            DueKind::RowExpiry => DuePurpose::RowExpiry { at_micros },
        };
        self.fire_purpose(db()?, &purpose).await
    }

    async fn holds_due_for_move(&self, marker: &DueMarker) -> Result<bool> {
        match marker.moving_database() {
            Some(db) => self.executor.holds_due_for_move(db).await,
            None => Ok(false),
        }
    }
}

fn millis(duration: Duration) -> Millis {
    Millis::try_from(duration.as_millis()).unwrap_or(Millis::MAX)
}

/// Brings an owned shard's in-memory deadlines in step with one durable page of its queue: within the page's range, a
/// deadline the queue no longer holds goes and every queued invitation is held.
fn apply_repair_page(deadlines: &mut BTreeMap<String, DueWork>, page: DueRepairPage) {
    let durable: BTreeMap<String, DueWork> = page.work.into_iter().map(|work| (work.key(), work)).collect();
    let from = page.after.as_deref().map_or(Unbounded, Excluded);
    let to = page.through.as_deref().map_or(Unbounded, Included);
    let stale: Vec<String> = deadlines
        .range::<str, _>((from, to))
        .filter(|(key, _)| !durable.contains_key(*key))
        .map(|(key, _)| key.clone())
        .collect();
    for key in stale {
        deadlines.remove(&key);
    }
    deadlines.extend(durable);
}

impl DueReporter for DueRunner {
    fn report<'a>(
        &'a self,
        database: Uuid,
        position: ReportPosition,
        set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let owned = set.clone();
        Box::pin(async move {
            match self.apply_report(Db(database), position, owned).await? {
                ApplyReportOutcome::Applied { .. } | ApplyReportOutcome::Ignored => Ok(()),
                ApplyReportOutcome::Contended => Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Due report record CAS contended")),
            }
        })
    }
}

/// Cell-side [`DueReporter`] in a node's writer ports (`cell::databases::pool_ports`).
///
/// Applies whole-set reports through [`report_due`] (time-index invitations, then the authoritative
/// `due-report` record), and arms/reconciles Amendment 7 row deadlines.
pub struct CellDueReporter {
    registers: crate::registers::Registers,
    pool: Pool,
    armed_by: String,
}

impl CellDueReporter {
    pub fn new(registers: crate::registers::Registers, pool: Pool, armed_by: impl Into<String>) -> Arc<Self> {
        Arc::new(Self { registers, pool, armed_by: armed_by.into() })
    }
}

impl std::fmt::Debug for CellDueReporter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("CellDueReporter")
    }
}

impl DueReporter for CellDueReporter {
    fn arm_after_erase(&self, issuer: Uuid, after: crate::due::AfterErase) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move { arm_after_erase(&self.registers, &self.pool, Db(issuer), &after, &self.armed_by).await })
    }

    fn arm_scope_job(&self, issuer: Uuid, due: crate::due::ScopeJobDue, at_micros: i64) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move { arm_scope_job(&self.registers, &self.pool, Db(issuer), &due, at_micros, &self.armed_by).await })
    }

    fn arm_family_resolution(
        &self, issuer: Uuid, position: u64,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let marker = DueMarker::family_resolution(self.pool.clone(), Db(issuer), position);
            self.registers.timers().arm(&marker, &self.armed_by).await
        })
    }

    fn report<'a>(
        &'a self,
        database: Uuid,
        position: ReportPosition,
        set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let owned = set.clone();
        Box::pin(async move {
            match report_due(&self.registers, &self.pool, &self.armed_by, Db(database), position, owned).await? {
                ApplyReportOutcome::Applied { .. } | ApplyReportOutcome::Ignored => {}
                ApplyReportOutcome::Contended => {
                    return Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Due report record CAS contended"));
                }
            }
            Ok(())
        })
    }

    fn arm_row_deadline<'a>(
        &'a self,
        database: Uuid,
        row: &'a RowDeadlineDue,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let timer = rtdb_fold_persisted::row_deadlines::RowDeadlineTimer::from(row);
        Box::pin(async move {
            row_deadlines::arm(&self.registers, &self.pool, Db(database), &timer, &self.armed_by).await
        })
    }

    fn reconcile_row_deadlines<'a>(
        &'a self,
        database: Uuid,
        armed: &'a [RowDeadlineDue],
        fired: &'a [RowDeadlineDue],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let timers: Vec<rtdb_fold_persisted::row_deadlines::RowDeadlineTimer> =
            armed.iter().map(rtdb_fold_persisted::row_deadlines::RowDeadlineTimer::from).collect();
        let pending: Vec<rtdb_fold_persisted::row_deadlines::RowDeadlineTimer> =
            fired.iter().map(rtdb_fold_persisted::row_deadlines::RowDeadlineTimer::from).collect();
        Box::pin(async move {
            row_deadlines::reconcile_timers(&self.registers, &self.pool, Db(database), &timers, &self.armed_by).await?;
            self.registers.fired_dues().reconcile(&self.pool, Db(database), &pending).await
        })
    }

    fn row_deadlines_ended<'a>(
        &'a self,
        database: Uuid,
        ended: &'a [RowDeadlineDue],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let fired = self.registers.fired_dues();
            for due in ended {
                let timer = rtdb_fold_persisted::row_deadlines::RowDeadlineTimer::from(due);
                let marker = DueMarker::of_row_deadline(self.pool.clone(), Db(database), &timer);
                let timers = self.registers.timers();
                for invitation in timers.markers_of(&self.pool, &marker.id).await? {
                    timers.clear(&invitation).await?;
                }
                fired.forget(&self.pool, &crate::fired_dues::FiredDue { db: Db(database), timer }).await?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::due::{DueKey, lease_test_release, source_test_demand};
    use rtdb_value::id::TableRef;

    struct MockExecutor {
        head: Mutex<HeadFireState>,
        probe: Mutex<std::result::Result<SourceProbeOutcome, UpstreamOutage>>,
        release_result: Mutex<LeaseReleaseOutcome>,
        wakes: Mutex<Vec<Db>>,
        releases: Mutex<Vec<u64>>,
        settled_releases: Mutex<Vec<(Db, u64)>>,
        row_fires: Mutex<Vec<Uuid>>,
        reseats: Mutex<Vec<Db>>,
        purposes: Mutex<Vec<Db>>,
        fired: Mutex<Vec<DuePurpose>>,
        disposals: Mutex<Vec<DueMarker>>,
        disposal: Mutex<Disposal>,
        outcome: Mutex<FireOutcome>,
        gate: Semaphore,
    }

    impl Default for MockExecutor {
        fn default() -> Self {
            Self {
                head: Mutex::new(HeadFireState::default()),
                probe: Mutex::new(Ok(SourceProbeOutcome::default())),
                release_result: Mutex::new(LeaseReleaseOutcome::default()),
                wakes: Mutex::new(Vec::new()),
                releases: Mutex::new(Vec::new()),
                settled_releases: Mutex::new(Vec::new()),
                row_fires: Mutex::new(Vec::new()),
                reseats: Mutex::new(Vec::new()),
                purposes: Mutex::new(Vec::new()),
                fired: Mutex::new(Vec::new()),
                disposals: Mutex::new(Vec::new()),
                disposal: Mutex::new(Disposal::Disposed),
                outcome: Mutex::new(FireOutcome::Done),
                gate: Semaphore::new(1),
            }
        }
    }

    struct Owner(Mutex<bool>);

    impl ShardOwnership for Owner {
        fn owns(&self, _rank_key: &str, _now: Millis) -> bool { *self.0.lock() }
    }

    fn runner_with(exec: Arc<MockExecutor>, config: DueRunnerConfig, owner: Arc<Owner>) -> (Registers, DueRunner) {
        let registers = Registers::in_memory();
        let runner = DueRunner::new(DueRunnerParts {
            pool: Pool::new("p"),
            node: NodeId::new("n"),
            monotonic: rtdb_effects::system::monotonic(),
            wall: rtdb_effects::system::wall(),
            config,
            registers: registers.clone(),
            executor: exec,
            ownership: owner,
        });
        (registers, runner)
    }

    fn runner(exec: Arc<MockExecutor>) -> (Registers, DueRunner) {
        runner_with(exec, DueRunnerConfig::default(), Arc::new(Owner(Mutex::new(true))))
    }

    impl Default for LeaseReleaseOutcome {
        fn default() -> Self { Self::Released }
    }

    impl Default for HeadFireState {
        fn default() -> Self { Self::Cold }
    }

    impl Default for SourceProbeOutcome {
        fn default() -> Self { Self::Quiet }
    }

    #[async_trait]
    impl DueExecutor for MockExecutor {
        async fn holds_due_for_move(&self, _db: Db) -> Result<bool> { Ok(false) }
        async fn head_state(&self, _db: Db) -> Result<HeadFireState> { Ok(*self.head.lock()) }
        async fn wake_if_cold(&self, db: Db) -> Result<bool> {
            self.wakes.lock().push(db);
            Ok(*self.head.lock() == HeadFireState::Cold)
        }
        async fn park_if_idle(&self, _db: Db) -> Result<()> { Ok(()) }
        async fn reseat(&self, db: Db) -> Result<()> { self.reseats.lock().push(db); Ok(()) }
        async fn probe_source(&self, _demand: &SourceDemand) -> std::result::Result<SourceProbeOutcome, UpstreamOutage> {
            self.probe.lock().clone()
        }
        async fn release_lease(&self, pending: &PendingRelease) -> std::result::Result<LeaseReleaseOutcome, String> {
            self.releases.lock().push(pending.lease.generation);
            Ok(self.release_result.lock().clone())
        }
        async fn record_source_lease_release(&self, db: Db, generation: u64) -> Result<()> {
            self.settled_releases.lock().push((db, generation));
            Ok(())
        }
        async fn fire_row_deadline(&self, _db: Db, row: &RowDeadlineDue) -> Result<()> {
            self.row_fires.lock().push(row.event_id);
            Ok(())
        }
        async fn run_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
            self.purposes.lock().push(db);
            self.fired.lock().push(purpose.clone());
            drop(self.gate.acquire().await.expect("gate open"));
            Ok(self.outcome.lock().clone())
        }
        async fn dispose_registers(&self, marker: &DueMarker) -> Result<Disposal> {
            self.disposals.lock().push(marker.clone());
            Ok(*self.disposal.lock())
        }
    }

    #[tokio::test]
    async fn a_claimed_fire_reads_its_payload_from_the_claim_and_disposes_the_armed_invitation() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, runner) = runner(exec.clone());
        let pool = Pool::new("p");
        let timers = registers.timers();
        let db = Db(Uuid::from_u128(79));
        let row = rtdb_fold_persisted::row_deadlines::RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: TableRef::new("public", "seats"), row_key: b"seat".to_vec(), role: "hold".into(), at_micros: 0,
            event_id: Uuid::from_u128(80),
        };
        row_deadlines::arm(&registers, &pool, db, &row, "n").await.unwrap();
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &row);
        let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
            .find(|work| work.marker == marker).unwrap();
        runner.fire_work(&work, false).await.unwrap();
        assert_eq!(*exec.row_fires.lock(), vec![row.event_id], "the row deadline fired from the payload its claim carries");
        assert!(timers.markers_of(&pool, &marker.id).await.unwrap().is_empty());

        let disposed = Db(Uuid::from_u128(81));
        let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, disposed);
        timers.arm(&disposal, "n").await.unwrap();
        let work = timers.due(&pool, &disposal.prefix(), 0, 8).await.unwrap().into_iter()
            .find(|work| work.marker == disposal).unwrap();
        runner.fire_work(&work, false).await.unwrap();
        let asked = exec.disposals.lock().clone();
        assert_eq!(asked.len(), 1);
        assert_eq!((asked[0].kind, asked[0].db()), (DueKind::RegisterDisposal, Some(disposed)));
        assert!(asked[0].at > 0, "disposal names the claim's successor, not the retired invitation");
        assert!(timers.markers_of(&pool, &disposed.to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_erase_follow_up_is_one_due_per_owner_and_fires_its_payload_at_the_issuer() {
        use crate::due::{AfterErase, DueTarget, OwedAfterErase};
        use rtdb_format::log_record::shard::ShardId;

        let exec = Arc::new(MockExecutor::default());
        let (registers, runner) = runner(exec.clone());
        let pool = Pool::new("p");
        let issuer = Db(Uuid::from_u128(90));
        let after = AfterErase {
            position: 0x2a, owed: OwedAfterErase::RouterRetirement, owner: DueTarget::Shard(ShardId(2)), placed: 5,
            database: Uuid::from_u128(91),
        };
        let reporter = CellDueReporter::new(registers.clone(), pool.clone(), "n");
        reporter.arm_after_erase(issuer.0, after).await.unwrap();
        reporter.arm_after_erase(issuer.0, after).await.unwrap();
        let marker = DueMarker::after_erase(pool.clone(), issuer, &after);
        assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker, "the follow-up's key reads back as its marker");
        assert_eq!(marker.db(), Some(issuer), "the due is the issuer's, whoever owes it");
        let unsharded = AfterErase { owner: DueTarget::Unsharded, placed: 0, ..after };
        let kept = AfterErase { owed: OwedAfterErase::KeptTotals, ..after };
        let elsewhere = AfterErase { owner: DueTarget::Shard(ShardId(3)), ..after };
        for other in [unsharded, kept, elsewhere, AfterErase { placed: 6, ..after }] {
            assert_ne!(DueMarker::after_erase(pool.clone(), issuer, &other).id, marker.id, "{other:?} is its own due");
        }

        let timers = registers.timers();
        let armed: Vec<_> = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
            .filter(|work| work.marker == marker).collect();
        assert_eq!(armed.len(), 1, "armed again, the follow-up is the same due");
        runner.fire_work(&armed[0], false).await.unwrap();
        assert_eq!(*exec.purposes.lock(), vec![issuer]);
        assert_eq!(*exec.fired.lock(), vec![DuePurpose::AfterErase(after)], "the fire carries the payload its marker names");
        assert!(!DuePurpose::AfterErase(after).is_pool_level(), "a follow-up reaches a writer, under a wake permit");
    }

    #[tokio::test]
    async fn x7_lease_releases_gate_at_end_only_and_never_wake() {
        let exec = Arc::new(MockExecutor::default());
        let (_registers, runner) = runner(exec.clone());
        let db = Db(Uuid::from_u128(1));
        let pending = lease_test_release(db, 9);

        // Superseded fires unconditionally even when head is Hot, and never wakes.
        *exec.head.lock() = HeadFireState::Hot;
        assert_eq!(runner.fire_purpose(db, &DuePurpose::LeaseRelease(Release::Superseded(pending.clone()))).await.unwrap(), FireOutcome::Done);
        assert_eq!(*exec.releases.lock(), vec![9]);
        assert!(exec.wakes.lock().is_empty());

        // AtEnd is NotYet against a live head, Superseded on Moved, and fires only on EndDropped.
        exec.releases.lock().clear();
        assert_eq!(runner.fire_purpose(db, &DuePurpose::LeaseRelease(Release::AtEnd(pending.clone()))).await.unwrap(), FireOutcome::NotYet);
        assert!(exec.releases.lock().is_empty());

        *exec.head.lock() = HeadFireState::EndMoved;
        assert_eq!(runner.fire_purpose(db, &DuePurpose::LeaseRelease(Release::AtEnd(pending.clone()))).await.unwrap(), FireOutcome::Superseded);

        *exec.head.lock() = HeadFireState::EndDropped;
        *exec.release_result.lock() = LeaseReleaseOutcome::StillHeld { detail: "55006".into() };
        assert!(matches!(runner.fire_purpose(db, &DuePurpose::LeaseRelease(Release::AtEnd(pending.clone()))).await.unwrap(), FireOutcome::Failed { .. }));

        *exec.release_result.lock() = LeaseReleaseOutcome::AlreadyGone;
        assert_eq!(runner.fire_purpose(db, &DuePurpose::LeaseRelease(Release::AtEnd(pending))).await.unwrap(), FireOutcome::Done);
        assert!(exec.wakes.lock().is_empty());
    }

    #[tokio::test]
    async fn reported_lease_generations_fire_independently_and_settle_only_superseded_leases() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, runner) = runner(exec.clone());
        let db = Db(Uuid::from_u128(91));
        let pool = Pool::new("p");
        let position = ReportPosition::cover(3);
        let pending = DuePurpose::LeaseRelease(Release::Superseded(lease_test_release(db, 3)));
        let terminal = DuePurpose::LeaseRelease(Release::AtEnd(lease_test_release(db, 4)));
        let marker = DueMarker::lease_release(pool.clone(), db, 3);
        let final_marker = DueMarker::lease_release(pool.clone(), db, 4);
        let claimed_before_report = runner.fire_lease_release(db, 3, position).await.unwrap();
        assert_eq!(claimed_before_report, FireOutcome::NotYet);

        runner.apply_report(db, position, DueSet::from_iter([pending, terminal])).await.unwrap();
        let timers = registers.timers();
        for marker in [&marker, &final_marker] {
            let work = timers.due(&pool, &marker.prefix(), 0, 64).await.unwrap().into_iter()
                .find(|work| work.marker == *marker).unwrap();
            runner.fire_work(&work, false).await.unwrap();
        }
        assert_eq!(*exec.releases.lock(), [3]);
        assert_eq!(*exec.settled_releases.lock(), [(db, 3)]);
        assert!(exec.wakes.lock().is_empty());

        *exec.head.lock() = HeadFireState::EndDropped;
        let waiting = timers.markers_of(&pool, &db.to_string()).await.unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].lease_generation(), Some(4));
        let work = timers.due(&pool, &waiting[0].prefix(), Millis::MAX, 64).await.unwrap().into_iter()
            .find(|work| work.marker == waiting[0]).unwrap();
        runner.fire_work(&work, false).await.unwrap();
        assert_eq!(*exec.releases.lock(), [3, 4]);
        assert_eq!(*exec.settled_releases.lock(), [(db, 3)]);
        assert!(exec.wakes.lock().is_empty());
        assert!(timers.markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
    }

    async fn source_invitation(registers: &Registers, db: Db) -> DueWork {
        let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Source, db);
        let timers = registers.timers();
        let shard = timers.markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().into_iter()
            .find(|armed| armed.kind == DueKind::Source).expect("a source report arms one sampling chain").prefix();
        timers.due(&Pool::new("p"), &shard, Millis::MAX, 64).await.unwrap().into_iter()
            .find(|work| work.marker.subject() == marker.subject() && work.marker.kind == DueKind::Source).unwrap()
    }

    #[tokio::test]
    async fn x12_source_sampling_is_a_due_entry_that_wakes_on_pending_backs_off_on_outage_and_ends_when_superseded() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, runner) = runner(exec.clone());
        let db = Db(Uuid::from_u128(2));
        let demand = source_test_demand(db);
        let report = DueSet::from_iter([DuePurpose::Source(demand)]);
        runner.apply_report(db, ReportPosition::sealed(1, 5), report.clone()).await.unwrap();
        runner.apply_report(db, ReportPosition::sealed(1, 5), report).await.unwrap();
        let sources = registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap();
        assert_eq!(sources.iter().filter(|marker| marker.kind == DueKind::Source).count(), 1);

        // Pending wakes the cold head, and the chain re-arms one sample interval on.
        *exec.probe.lock() = Ok(SourceProbeOutcome::Pending);
        let first = source_invitation(&registers, db).await;
        runner.fire_work(&first, false).await.unwrap();
        assert_eq!(*exec.wakes.lock(), vec![db]);
        let second = source_invitation(&registers, db).await;
        assert!(second.marker.at > first.marker.at);
        assert!(!registers.timers().current(&first).await.unwrap());

        // An upstream outage fails the attempt without waking, and backs the sample off.
        exec.wakes.lock().clear();
        *exec.probe.lock() = Err(UpstreamOutage { site: "peek".into(), cause: "unreachable".into() });
        runner.fire_work(&second, false).await.unwrap();
        assert!(exec.wakes.lock().is_empty());
        assert!(runner.failures().totals().any(|(kind, phase, total)| kind == "source" && phase == "backoff" && total == 1));

        // A report naming no source ends the chain at its next sample.
        runner.apply_report(db, ReportPosition::sealed(2, 6), DueSet::empty()).await.unwrap();
        *exec.probe.lock() = Ok(SourceProbeOutcome::Pending);
        let third = source_invitation(&registers, db).await;
        runner.fire_work(&third, false).await.unwrap();
        assert!(exec.wakes.lock().is_empty());
        assert!(registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_shard_hand_off_mid_fire_neither_double_fires_nor_loses_the_due() {
        let exec = Arc::new(MockExecutor::default());
        let old_owner = Arc::new(Owner(Mutex::new(true)));
        let (registers, old) = runner_with(exec.clone(), DueRunnerConfig::default(), old_owner.clone());
        let new = DueRunner::new(DueRunnerParts {
            pool: Pool::new("p"),
            node: NodeId::new("m"),
            monotonic: rtdb_effects::system::monotonic(),
            wall: rtdb_effects::system::wall(),
            config: DueRunnerConfig::default(),
            registers: registers.clone(),
            executor: exec.clone(),
            ownership: Arc::new(Owner(Mutex::new(true))),
        });
        let db = Db(Uuid::from_u128(77));
        let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db);
        registers.timers().arm(&marker, "n").await.unwrap();
        let work = registers.timers().due(&Pool::new("p"), &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

        // The old owner claims the invitation and is mid-fire when ownership moves.
        let gate = exec.gate.acquire().await.unwrap();
        let firing = old.fire_work(&work, false);
        tokio::pin!(firing);
        tokio::select! {
            _ = &mut firing => panic!("the held fire finished early"),
            _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
        }
        *old_owner.0.lock() = false;

        // The new owner acquires the shard while the old fire is in flight: the claimed generation does not fire again.
        new.fire_work(&work, false).await.unwrap();
        assert_eq!(*exec.purposes.lock(), vec![db]);
        let claimed = registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap();
        assert_eq!(claimed.len(), 1, "the claim's successor is still queued, so the due is not lost");

        drop(gate);
        firing.await.unwrap();
        assert_eq!(*exec.purposes.lock(), vec![db], "exactly one fire");
        assert!(registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_runner_that_stops_mid_fire_leaves_the_due_to_the_next_owner_at_its_claim() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, old) = runner(exec.clone());
        let db = Db(Uuid::from_u128(78));
        let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db);
        registers.timers().arm(&marker, "n").await.unwrap();
        let work = registers.timers().due(&Pool::new("p"), &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

        let gate = exec.gate.acquire().await.unwrap();
        {
            let firing = old.fire_work(&work, false);
            tokio::pin!(firing);
            tokio::select! {
                _ = &mut firing => panic!("the held fire finished early"),
                _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
            }
        }
        drop(gate);

        let successor = registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().pop()
            .expect("a dropped fire leaves its claim's successor queued");
        let ceiling = i64::try_from(DueRunnerConfig::default().escalation_ceiling.as_millis()).unwrap();
        let now = crate::wall_millis(rtdb_effects::system::wall().as_ref());
        assert!(successor.at > now + ceiling / 2, "the successor comes due only when the claim lapses");
        let rebuilt = registers.timers().rebuild(&Pool::new("p"), &successor.prefix()).await.unwrap();
        let next = rebuilt.into_iter().find(|work| work.marker == successor).expect("the next owner reconciles it from its shard");
        old.fire_work(&next, false).await.unwrap();
        assert_eq!(*exec.purposes.lock(), vec![db, db]);
        assert!(registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_runner_fires_only_the_shards_it_owns_and_reconciles_a_shard_when_it_acquires_it() {
        let exec = Arc::new(MockExecutor::default());
        let owner = Arc::new(Owner(Mutex::new(false)));
        let (registers, runner) = runner_with(exec.clone(), DueRunnerConfig::default(), owner.clone());
        let runner = Arc::new(runner);
        let db = Db(Uuid::from_u128(79));
        registers.timers().arm(&DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db), "elsewhere").await.unwrap();

        let cancellation = CancellationToken::new();
        let running = tokio::spawn(Arc::clone(&runner).run(cancellation.clone()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(exec.purposes.lock().is_empty(), "a node that owns no shard fires nothing");

        *owner.0.lock() = true;
        registers.timer_notices().topology().notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while exec.purposes.lock().is_empty() { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("the acquired shard's invitation was armed by another node and is fired from its reconciliation");
        assert_eq!(*exec.purposes.lock(), vec![db]);
        cancellation.cancel();
        running.await.unwrap();
    }

    #[tokio::test]
    async fn amendment_7_row_deadlines_defer_while_suspended_and_fire_after_resume() {
        let exec = Arc::new(MockExecutor::default());
        let (_registers, runner) = runner(exec.clone());
        let db = Db(Uuid::from_u128(3));
        let event_id = Uuid::from_u128(99);
        let row = RowDeadlineDue {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: TableRef::new("public", "tasks"),
            row_key: vec![1],
            role: "due".into(),
            at_micros: 123_456,
            event_id,
        };

        *exec.head.lock() = HeadFireState::Suspended;
        assert_eq!(runner.fire_purpose(db, &DuePurpose::RowDeadline(row.clone())).await.unwrap(), FireOutcome::Deferred);
        assert!(exec.row_fires.lock().is_empty());

        *exec.head.lock() = HeadFireState::Cold;
        assert_eq!(runner.fire_purpose(db, &DuePurpose::RowDeadline(row.clone())).await.unwrap(), FireOutcome::Done);
        assert_eq!(*exec.row_fires.lock(), vec![event_id]);

        *exec.head.lock() = HeadFireState::EndMoved;
        assert_eq!(runner.fire_purpose(db, &DuePurpose::RowDeadline(row)).await.unwrap(), FireOutcome::Superseded);
    }

    #[test]
    fn t34_escalation_requires_non_zero_ceiling_and_caps_attempts() {
        assert!(DueRunnerConfig::new(3, Duration::from_secs(1), Duration::ZERO, 4, Duration::from_secs(1)).is_err());
        let cfg = DueRunnerConfig::new(2, Duration::from_secs(1), Duration::from_secs(30), 4, Duration::from_secs(1)).unwrap();
        let exec = Arc::new(MockExecutor::default());
        let (_registers, runner) = runner_with(exec, cfg, Arc::new(Owner(Mutex::new(true))));

        let (s1, d1) = runner.record_failure(None, 1_000, "err1".into());
        assert_eq!(d1, Duration::from_secs(1));
        assert!(matches!(s1, DueItemState::Backing { attempts: 1, .. }));

        let (s2, d2) = runner.record_failure(Some(&s1), 2_000, "err2".into());
        assert_eq!(d2, Duration::from_secs(30));
        assert_eq!(s2, DueItemState::Escalated { since_micros: 2_000, last_error: "err2".into(), attempts: 2 });

        let (s3, d3) = runner.record_failure(Some(&s2), 50_000, "err3".into());
        assert_eq!(d3, Duration::from_secs(30));
        assert_eq!(s3, DueItemState::Escalated { since_micros: 2_000, last_error: "err3".into(), attempts: 3 });
    }

    #[test]
    fn in_memory_deadlines_queue_visits_only_due_keys_and_bounds_by_park_or_quiet() {
        let start = Instant::now();
        let second = Duration::from_secs(1);
        let quiet = Duration::from_secs(60);
        let park = start + Duration::from_secs(300);
        let mut queue = Deadlines::default();
        let mut slots = vec![None; 10];
        for key in 0..10 {
            let at = if key < 3 { start + second } else { park };
            assert_eq!(queue.schedule(key, &mut slots[key], at), key == 0);
        }
        assert!(queue.take_due(start).is_empty());
        assert_eq!(queue.take_due(start + second), vec![0, 1, 2]);
        assert_eq!(queue.next(), Some(park));

        let idle = Left { again: false, park: None, roll: None };
        assert_eq!(next_visit(start, Left { park: Some(park), ..idle }, second, quiet), park);
        assert_eq!(next_visit(start, idle, second, quiet), start + quiet);
        assert_eq!(next_visit(start, Left { again: true, ..idle }, second, quiet), start + second);
    }

    #[test]
    fn timer_failure_counters_are_owner_held_and_isolated() {
        use crate::due_queue::DueKind;

        let first = TimerFailureCounters::default();
        let second = TimerFailureCounters::default();
        first.record(DueKind::Erasure, 1);
        first.record(DueKind::Erasure, crate::due_queue::CAPPED_ATTEMPT);
        let first_erasure: Vec<_> = first.totals().filter(|(kind, _, _)| *kind == DueKind::Erasure.as_str()).collect();
        let second_erasure: Vec<_> = second.totals().filter(|(kind, _, _)| *kind == DueKind::Erasure.as_str()).collect();
        assert_eq!(first_erasure, vec![("erasure", "backoff", 1), ("erasure", "capped", 1)]);
        assert_eq!(second_erasure, vec![("erasure", "backoff", 0), ("erasure", "capped", 0)]);
    }

    #[tokio::test]
    async fn due_runner_report_reclaim_projects_reclaim_due_items_directly() {
        use rtdb_reclaim::{CheckedEnding, DueEvidence};
        use rtdb_value::timestamp::Timestamp;

        let exec = Arc::new(MockExecutor::default());
        let (_registers, runner) = runner(exec);
        let db = Uuid::from_u128(55);
        let evidence = DueEvidence {
            database: db,
            owed_erases: vec![(db, Timestamp(400)), (Uuid::from_u128(56), Timestamp(250))],
            collection_pending: true,
            ending: Some(CheckedEnding::dropped(db, 12, Some(Timestamp(900)))),
            disposal_remaining: true,
        };

        let outcome = runner
            .report_reclaim(&evidence, ReportPosition::sealed(1, 5), &crate::due::DeriveInput::default(), crate::due::Disposition::Serving)
            .await
            .unwrap();
        let ApplyReportOutcome::Applied { record, .. } = outcome else {
            panic!("expected applied report");
        };
        let keys = record.set.by_key();
        assert_eq!(keys.get(&DueKey::Erase), Some(&DuePurpose::Erase { due_at_micros: Some(250) }));
        assert_eq!(keys.get(&DueKey::Collect), Some(&DuePurpose::Collect { due_at_micros: None }));

        let dropped = runner
            .report_reclaim(
                &evidence,
                ReportPosition::sealed(2, 12),
                &crate::due::DeriveInput::default(),
                crate::due::Disposition::Ended(crate::due::EndDisposition::Dropped),
            )
            .await
            .unwrap();
        let ApplyReportOutcome::Applied { record, .. } = dropped else {
            panic!("expected applied dropped report");
        };
        assert_eq!(record.set.by_key().get(&DueKey::Dispose), Some(&DuePurpose::Dispose { at_micros: 900 }));
    }

    #[tokio::test]
    async fn a_report_while_a_claim_runs_is_absorbed_by_the_claim_and_fires_again_after_it() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, runner) = runner(exec.clone());
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(90));
        let collect = DueSet::from_iter([DuePurpose::Collect { due_at_micros: None }]);
        runner.apply_report(db, ReportPosition::sealed(1, 5), collect.clone()).await.unwrap();
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
        let work = registers.timers().due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
            .find(|work| work.marker == marker).unwrap();

        let gate = exec.gate.acquire().await.unwrap();
        let firing = runner.fire_work(&work, false);
        tokio::pin!(firing);
        tokio::select! {
            _ = &mut firing => panic!("the held fire finished early"),
            _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
        }
        runner.apply_report(db, ReportPosition::sealed(2, 6), collect.clone()).await.unwrap();
        runner.apply_report(db, ReportPosition::sealed(3, 7), collect).await.unwrap();
        assert_eq!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().len(), 1, "one chain while the claim runs");

        drop(gate);
        firing.await.unwrap();
        let after = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
        assert_eq!(after.len(), 1, "the reports the claim absorbed fire again, as one item");
        assert_eq!(registers.timers().invitation(&after[0]).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
    }

    #[tokio::test]
    async fn a_failing_item_backs_off_as_one_chain_whatever_the_report_rate() {
        let exec = Arc::new(MockExecutor::default());
        *exec.outcome.lock() = FireOutcome::Failed { error: "down".into() };
        let (registers, runner) = runner(exec.clone());
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(91));
        let collect = DueSet::from_iter([DuePurpose::Collect { due_at_micros: None }]);
        runner.apply_report(db, ReportPosition::sealed(1, 5), collect.clone()).await.unwrap();
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
        let work = registers.timers().due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
            .find(|work| work.marker == marker).unwrap();
        runner.fire_work(&work, false).await.unwrap();
        let backed_off = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
        for version in 2..10 {
            runner.apply_report(db, ReportPosition::sealed(version, version + 4), collect.clone()).await.unwrap();
        }
        assert_eq!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap(), backed_off, "reports neither add a chain nor re-time the back-off");
        assert_eq!(*exec.purposes.lock(), vec![db]);
    }

    #[tokio::test]
    async fn reconciling_row_deadlines_keeps_a_claimed_deadline_and_clears_only_one_no_longer_armed() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, _runner) = runner(exec);
        let pool = Pool::new("p");
        let timers = registers.timers();
        let db = Db(Uuid::from_u128(92));
        let row = rtdb_fold_persisted::row_deadlines::RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: TableRef::new("public", "seats"), row_key: b"seat".to_vec(), role: "hold".into(), at_micros: 0,
            event_id: Uuid::from_u128(93),
        };
        row_deadlines::arm(&registers, &pool, db, &row, "n").await.unwrap();
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &row);
        let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
            .find(|work| work.marker == marker).unwrap();
        let claim = timers.retime(&work, 60_000, Attempt::Claim { by: &NodeId::new("n") }).await.unwrap().unwrap();

        row_deadlines::reconcile_timers(&registers, &pool, db, std::slice::from_ref(&row), "n").await.unwrap();
        assert_eq!(timers.markers_of(&pool, &marker.id).await.unwrap(), [claim.work.marker.clone()], "the claimed successor stands");
        assert!(matches!(timers.invitation(&claim.work.marker).await.unwrap(),
            crate::due_queue::Invitation::Armed { claim: Some(held) } if held.rearmed));

        row_deadlines::reconcile_timers(&registers, &pool, db, &[], "n").await.unwrap();
        assert!(timers.markers_of(&pool, &marker.id).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_report_that_meets_a_superseded_sample_keeps_the_source_chain() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, runner) = runner(exec);
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(94));
        let demand = source_test_demand(db);
        runner.apply_report(db, ReportPosition::sealed(1, 5), DueSet::from_iter([DuePurpose::Source(demand.clone())])).await.unwrap();
        runner.apply_report(db, ReportPosition::sealed(2, 6), DueSet::empty()).await.unwrap();
        let work = source_invitation(&registers, db).await;
        let claim = registers.timers().retime(&work, 60_000, Attempt::Claim { by: &NodeId::new("n") }).await.unwrap().unwrap();
        assert_eq!(runner.sample_sources(db, None).await.unwrap(), FireOutcome::Superseded, "the sample read the record before the report");
        runner.apply_report(db, ReportPosition::sealed(3, 7), DueSet::from_iter([DuePurpose::Source(demand)])).await.unwrap();
        registers.timers().settle(&claim.work, 1_000).await.unwrap();
        let chain = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
        assert_eq!(chain.iter().map(|marker| (marker.kind, marker.at)).collect::<Vec<_>>(), [(DueKind::Source, 1_000)]);
    }

    #[tokio::test]
    async fn a_source_invitation_waits_for_the_report_that_armed_it() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, runner) = runner(exec.clone());
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(95));
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Source, db);
        let offered = ReportPosition::cover(3);
        registers.timers().arm_reported(&marker, "n", offered).await.unwrap();
        let work = source_invitation(&registers, db).await;
        runner.fire_work(&work, false).await.unwrap();
        assert!(exec.wakes.lock().is_empty());
        assert_eq!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().len(), 1);

        *exec.probe.lock() = Ok(SourceProbeOutcome::Pending);
        runner.apply_report(db, offered, DueSet::from_iter([DuePurpose::Source(source_test_demand(db))])).await.unwrap();
        let work = source_invitation(&registers, db).await;
        runner.fire_work(&work, false).await.unwrap();
        assert_eq!(*exec.wakes.lock(), [db]);
    }

    async fn fired_once(registers: &Registers, runner: &DueRunner, marker: &DueMarker) -> DueMarker {
        let work = registers.timers().due(&marker.pool, &marker.prefix(), Millis::MAX, 64).await.unwrap().into_iter()
            .find(|work| work.marker == *marker).unwrap();
        runner.fire_work(&work, false).await.unwrap();
        let mut left = registers.timers().markers_of(&marker.pool, marker.subject()).await.unwrap();
        assert_eq!(left.len(), 1, "the item stays one chain");
        left.pop().unwrap()
    }

    fn counted(runner: &DueRunner) -> u64 { runner.failures().totals().map(|(_, _, total)| total).sum() }

    #[tokio::test]
    async fn an_act_that_asks_to_fire_later_is_deferred_or_not_yet_waits_without_counting_a_failure() {
        let exec = Arc::new(MockExecutor::default());
        let (registers, runner) = runner(exec.clone());
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(95));
        let wanted = crate::wall_millis(rtdb_effects::system::wall().as_ref()) + 3_600_000;
        *exec.outcome.lock() = FireOutcome::Later { at: wanted };
        let mut marker = DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db);
        registers.timers().arm(&marker, "n").await.unwrap();
        for _ in 0..3 {
            marker = fired_once(&registers, &runner, &marker).await;
            assert_eq!(marker.at, wanted, "the act's requested time, not a back-off");
        }
        assert_eq!(counted(&runner), 0);

        let ceiling = millis(DueRunnerConfig::default().escalation_ceiling);
        for waiting in [FireOutcome::Deferred, FireOutcome::NotYet, FireOutcome::NotYet] {
            *exec.outcome.lock() = waiting;
            let before = crate::wall_millis(rtdb_effects::system::wall().as_ref());
            marker = fired_once(&registers, &runner, &marker).await;
            assert!(marker.at >= before + ceiling, "a deferred or not-yet item is re-checked at the ceiling");
            assert_eq!(registers.timers().invitation(&marker).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
        }
        assert_eq!(counted(&runner), 0);
        *exec.outcome.lock() = FireOutcome::Failed { error: "outage".into() };
        fired_once(&registers, &runner, &marker).await;
        assert_eq!(counted(&runner), 1, "only a failed act counts");
    }

    #[tokio::test]
    async fn a_register_disposal_the_control_process_routes_to_another_owner_is_re_routed_without_counting_a_failure() {
        let exec = Arc::new(MockExecutor::default());
        *exec.disposal.lock() = Disposal::NotOwner;
        let (registers, runner) = runner(exec.clone());
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(96));
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
        registers.timers().arm(&marker, "n").await.unwrap();
        let before = crate::wall_millis(rtdb_effects::system::wall().as_ref());
        let rerouted = fired_once(&registers, &runner, &marker).await;
        assert_eq!(exec.disposals.lock().len(), 1);
        assert!(rerouted.at >= before + millis(SHARD_REVIEW_EVERY));
        assert!(rerouted.at < before + millis(DueRunnerConfig::default().escalation_ceiling), "re-routed after a shard review, not backed off");
        assert_eq!(counted(&runner), 0);
        assert_eq!(registers.timers().invitation(&rerouted).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
    }

    #[tokio::test]
    async fn an_act_longer_than_its_claim_runs_to_its_end_while_the_runner_renews_the_claim() {
        let exec = Arc::new(MockExecutor::default());
        let ceiling = Duration::from_millis(200);
        let config = DueRunnerConfig::new(5, Duration::from_millis(10), ceiling, 4, Duration::from_secs(1)).unwrap();
        let (registers, runner) = runner_with(exec.clone(), config, Arc::new(Owner(Mutex::new(true))));
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(97));
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
        registers.timers().arm(&marker, "n").await.unwrap();
        let work = registers.timers().due(&pool, &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

        let gate = exec.gate.acquire().await.unwrap();
        let firing = runner.fire_work(&work, false);
        tokio::pin!(firing);
        tokio::select! {
            _ = &mut firing => panic!("the held fire finished early"),
            _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
        }
        let first = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().pop().unwrap();
        tokio::select! {
            _ = &mut firing => panic!("the act outlived its claim and was cut short"),
            () = tokio::time::sleep(ceiling * 3) => {}
        }
        let held = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
        assert_eq!(held.len(), 1);
        assert!(held[0].at > first.at, "the claim was renewed past its first lapse");
        let now = crate::wall_millis(rtdb_effects::system::wall().as_ref());
        assert!(held[0].at > now, "a renewed claim never comes due while its act runs");
        let crate::due_queue::Invitation::Armed { claim: Some(claim) } = registers.timers().invitation(&held[0]).await.unwrap() else {
            panic!("the renewed successor keeps its claim");
        };
        assert_eq!(claim.node, NodeId::new("n"));

        drop(gate);
        firing.await.unwrap();
        assert_eq!(*exec.purposes.lock(), vec![db], "the act ran once, to its end");
        assert!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().is_empty(), "the finished act settles its last claim");
    }

    #[tokio::test]
    async fn an_act_whose_claim_is_retired_while_it_runs_stops_and_settles_nothing() {
        let exec = Arc::new(MockExecutor::default());
        let ceiling = Duration::from_millis(200);
        let config = DueRunnerConfig::new(5, Duration::from_millis(10), ceiling, 4, Duration::from_secs(1)).unwrap();
        let (registers, runner) = runner_with(exec.clone(), config, Arc::new(Owner(Mutex::new(true))));
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(98));
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
        registers.timers().arm(&marker, "n").await.unwrap();
        let work = registers.timers().due(&pool, &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

        let _gate = exec.gate.acquire().await.unwrap();
        let firing = runner.fire_work(&work, false);
        tokio::pin!(firing);
        tokio::select! {
            _ = &mut firing => panic!("the held fire finished early"),
            _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
        }
        let claimed = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().pop().unwrap();
        registers.timers().clear(&claimed).await.unwrap();
        tokio::time::timeout(ceiling * 2, &mut firing).await.expect("the act stops at its next renewal").unwrap();
        assert!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_tenure_that_loses_its_shard_mid_batch_fires_nothing_more_from_it() {
        let exec = Arc::new(MockExecutor::default());
        let owner = Arc::new(Owner(Mutex::new(true)));
        let (registers, runner) = runner_with(exec.clone(), DueRunnerConfig::default(), owner.clone());
        let runner = Arc::new(runner);
        let pool = Pool::new("p");
        let first = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, Db(Uuid::from_u128(99)));
        let second = (100..).map(|id| DueMarker::of_db(pool.clone(), 0, DueKind::Collect, Db(Uuid::from_u128(id))))
            .find(|other| other.prefix() == first.prefix()).unwrap();
        registers.timers().arm(&first, "n").await.unwrap();
        registers.timers().arm(&second, "n").await.unwrap();

        let gate = exec.gate.acquire().await.unwrap();
        let tenure = tokio::spawn(Arc::clone(&runner).run_shard(first.prefix(), false, CancellationToken::new()));
        tokio::time::timeout(Duration::from_secs(5), async {
            while exec.purposes.lock().is_empty() { tokio::time::sleep(Duration::from_millis(5)).await; }
        }).await.expect("the batch's first item fires");
        *owner.0.lock() = false;
        drop(gate);
        tokio::time::timeout(Duration::from_secs(5), tenure).await.expect("the tenure ends once it no longer ranks first").unwrap();

        let fired = exec.purposes.lock().clone();
        assert_eq!(fired.len(), 1, "the rest of the batch is left to the shard's next owner");
        let unfired = if fired[0] == first.db().unwrap() { &second } else { &first };
        let left = registers.timers().markers_of(&pool, unfired.subject()).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(registers.timers().invitation(&left[0]).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
    }
}
