//! Node-scoped `DueRunner` Active Object (Pass C §1.5, §2, §3.3, T11, T11a-I, T16, T34,
//! cross-pass X7-o/c/w/k/r/r', X12/X12'/X12''/X12'''/X12''''/X12-o, and binding Amendment 7).
//!
//! One [`DueRunner`] per node owns:
//! - all `due/` families in [`ControlRecords`] and the pool's due queue ([`crate::due_queue`]),
//! - the due-queue shards this node owns, and only those (audit 7 S8): it reconciles a shard when it
//!   acquires it, by paging that shard's own summary and queue, never by relisting the pool, and it
//!   asks whether it still ranks first for a shard before each fire from it, ending the shard's tenure
//!   when it does not (a fire already claimed runs to its end under its claim),
//! - no shard once the node drains: a claim that it holds then ends with its act or is given back ([`DueClaims`]),
//! - firing each invitation under a claim (one CAS retiring its generation), so a shard hand-off
//!   neither loses nor double-fires a due, with bounded wake concurrency and T34 backoff ->
//!   `Escalated` at a required non-zero ceiling,
//! - exhaustive matching of [`Release`] (`Superseded` unconditional; `AtEnd` gated on `End{Dropped}`
//!   by this runner before handing bare [`PendingRelease`] to pass F's core dispatch, X7-r'),


use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::{FutureExt, StreamExt, future::{self, BoxFuture}, stream};
use parking_lot::Mutex;
use rtdb_effects::actor::drive;
use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_store::register::{Cell, Db, Millis, NodeId, Pool, RegisterRead, Tag};
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{Notify, Semaphore, broadcast, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::database_dues::DatabaseDue;
use crate::due::{
    DuePurpose, DueReporter, DueSet, ReportPosition,
    RowDeadlineDue,
};
use crate::due_queue::{Attempt, DueKind, DueMarker, QueueScan, DueBucket, DueWork, RangeRevisions};
use rtdb_cell_membership::membership::Membership;
use rtdb_cell_records::records::{ApplyReportOutcome, ControlRecords};
use crate::due_store::DueStore;
pub use claims::DueClaims;
use claim_step::{ClaimEnd, Fired, PlaceAfter, asks_place, claim_end};
use director::{Director, DirectorNews, DirectorStart};
use leave_step::{gives_back, takes_dues};

#[allow(clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod director;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod claim_step;
mod claims;
mod firing;
pub mod late;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod late_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lease_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leave_step;
pub mod limits;
mod ranges;
pub mod row_deadlines;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod row_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod runner_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tenure;

/// What a control replica answered a node's register disposal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposal {
    /// The registers are disposed.
    Disposed,
    /// The control replica's view of the pool's membership does not rank this node first for the claim's shard, or the
    /// invitation is no longer this node's claim: during membership churn the act belongs to the shard's next owner.
    NotOwner,
}

pub fn drop_deadline_retained_through(record: &rtdb_cell_records::records::DropRecord) -> i64 {
    let retry_micros = runner_step::clamp_micros_i64(rtdb_cell_records::timing::RETRY_FOR.as_micros());
    runner_step::drop_retained_through(record.unreadable_by_micros, retry_micros)
}

pub fn drop_expiry_at(record: &rtdb_cell_records::records::DropRecord) -> rtdb_store::register::Millis {
    runner_step::drop_expiry_millis(drop_deadline_retained_through(record))
}

/// The shortest wait the writer tick schedules, so failing chores never spin.
pub const MIN_TICK: Duration = Duration::from_millis(100);

/// The phases of a failing due. Each failure counts in one of them: `overdue` when an operator has to be told
/// (`DueKind::told`), else `capped` from the tenth failure in a row on, else `backoff`.
const FAILURE_BUCKETS: [&str; 3] = ["backoff", "capped", "overdue"];
pub const TIMER_FAILURE_SERIES: usize = crate::due_queue::DueKind::ALL.len() * FAILURE_BUCKETS.len();

/// Owner-held failure counters for one node's timer runner, by due kind and phase. A host exports them.
pub struct TimerFailureCounters {
    totals: [AtomicU64; TIMER_FAILURE_SERIES],
}

impl Default for TimerFailureCounters {
    fn default() -> Self {
        Self { totals: [const { AtomicU64::new(0) }; TIMER_FAILURE_SERIES] }
    }
}

impl TimerFailureCounters {
    #[allow(clippy::indexing_slicing, reason = "A kind numbers its place in `DueKind::ALL`, which the build checks, and there are as many phases as buckets.")]
    pub(crate) fn record(&self, kind: crate::due_queue::DueKind, attempt: u8, overdue: bool) {
        let bucket = crate::backoff::failure_phase(attempt, overdue);
        let idx = runner_step::failure_counter_index(kind as usize, FAILURE_BUCKETS.len(), bucket);
        self.totals[idx].fetch_add(1, Ordering::Relaxed);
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
    subscribers: Mutex<BTreeMap<(Pool, crate::due_queue::DueBucket), broadcast::Sender<(crate::due_queue::DueWork, bool)>>>,
    topology: Notify,
}

impl LocalTimerNotices {
    pub(crate) fn topology(&self) -> &Notify { &self.topology }

    fn subscribe(&self, pool: &Pool, shard: &DueBucket) -> Subscription<'_> {
        let key = (pool.clone(), shard.clone());
        let receiver = self.subscribers.lock().entry(key.clone()).or_insert_with(|| broadcast::channel(256).0).subscribe();
        Subscription { notices: self, key, receiver: Some(receiver) }
    }

    pub(crate) fn emit(&self, work: crate::due_queue::DueWork, armed: bool) {
        let subscribers = self.subscribers.lock();
        if let Some(sender) = subscribers.get(&(work.marker.pool.clone(), work.bucket().clone())) {
            let _ = sender.send((work, armed));
        }
    }
}

struct Subscription<'a> {
    notices: &'a LocalTimerNotices,
    key: (Pool, DueBucket),
    receiver: Option<broadcast::Receiver<(DueWork, bool)>>,
}

impl Drop for Subscription<'_> {
    fn drop(&mut self) {
        let mut subscribers = self.notices.subscribers.lock();
        drop(self.receiver.take());
        if subscribers.get(&self.key).is_some_and(|sender| sender.receiver_count() == 0) {
            subscribers.remove(&self.key);
        }
    }
}

/// In-memory deadline queue owned by the node's due runner, kept in step with per-key slots.
#[derive(Debug)]
pub struct Deadlines<K> {
    order: BTreeSet<(Instant, K)>,
}

impl<K> Default for Deadlines<K> {
    fn default() -> Self {
        Self { order: BTreeSet::new() }
    }
}

impl<K: Ord + Copy> Deadlines<K> {
    pub fn schedule(&mut self, key: K, slot: &mut Option<Instant>, at: Instant) -> bool {
        let action = runner_step::deadline_schedule_action(slot.is_some(), slot.is_some_and(|current| current <= at));
        match action {
            runner_step::DeadlineScheduleAction::KeepCurrent => return false,
            runner_step::DeadlineScheduleAction::Replace => {
                if let Some(current) = *slot { self.order.remove(&(current, key)); }
            }
            runner_step::DeadlineScheduleAction::Insert => {}
        }
        *slot = Some(at);
        self.order.insert((at, key));
        self.order.first() == Some(&(at, key))
    }

    pub fn unschedule(&mut self, key: K, slot: &mut Option<Instant>) {
        if let Some(current) = slot.take() {
            self.order.remove(&(current, key));
        }
    }

    pub fn next(&self) -> Option<Instant> {
        self.order.first().map(|(at, _)| *at)
    }

    pub fn take_due(&mut self, now: Instant) -> Vec<K> {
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

/// Configuration for [`DueRunner`]; enforces a non-zero escalation ceiling (T34) and valid X-7 [`ClockBounds`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DueRunnerConfig {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub escalation_ceiling: Duration,
    pub max_wake_concurrency: usize,
    /// Explicit X-7 clock uncertainty envelope governing claim rate-drift and cross-node skew budgets.
    pub clock_bounds: logkeeper_contract::ClockBounds,
}

impl DueRunnerConfig {
    /// A due runner's cadence under the X-7 `clock_bounds` of its pool's log.
    /// The bounds have no default, so a runner built without its pool's bounds does not exist (lane 14, wave-4 census D4).
    pub fn new(
        max_attempts: u32,
        initial_backoff: Duration,
        escalation_ceiling: Duration,
        max_wake_concurrency: usize,
        clock_bounds: logkeeper_contract::ClockBounds,
    ) -> Result<Self> {
        if escalation_ceiling.is_zero() || initial_backoff.is_zero() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_CONFIG, "DueRunner backoff and escalation ceiling must be non-zero"));
        }
        if !clock_bounds.is_valid() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_CONFIG, "DueRunner clock_bounds must be valid"));
        }
        Ok(Self {
            max_attempts: runner_step::clamp_min_one_u32(max_attempts),
            initial_backoff,
            escalation_ceiling,
            max_wake_concurrency: runner_step::clamp_min_one_usize(max_wake_concurrency),
            clock_bounds,
        })
    }

    /// The standard cadence (five attempts, from one second to a one-minute ceiling, sixteen wakes at once) under
    /// `clock_bounds`.
    pub fn standard(clock_bounds: logkeeper_contract::ClockBounds) -> Result<Self> {
        Self::new(5, Duration::from_secs(1), Duration::from_secs(60), 16, clock_bounds)
    }
}

/// Committed head classification inspected by [`DueRunner`] at fire time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadFireState {
    /// Serving hot writer on some node.
    Hot,
    /// Parked and live (cold).
    Cold,
    /// Parked and suspended (Amendment 7: row deadlines are deferred, never dropped!).
    Suspended,
    /// Terminal `End { Dropped }`.
    EndDropped,
    /// Terminal `End { Moved }` to another pool: destination owns firing.
    EndMoved,
    /// Other terminal end (`Sealed`, `Lost`).
    OtherEnd,
}

/// Where a due that follows its database runs, as the pool that holds it sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DuePlace {
    /// This pool holds the head, and no move is under way.
    Here,
    /// A move of the database is not settled. Its next step decides, so the due waits.
    Held,
    /// The database lives in that pool. The due was written here by a caller that stopped before it could confirm the write,
    /// so it goes there. Waiting would keep it for ever.
    Elsewhere(Pool),
}

impl DuePlace {
    /// For a database whose head is in `holder`, another pool than the one that asks. `routed` is the pool that its route
    /// names, where it has one.
    ///
    /// The head decides who can run a due. It can be ahead of the route, and then the due waits for the route to follow.
    pub fn away(holder: Pool, routed: Option<&Pool>) -> Self {
        if crate::route_step::goes_to_the_head(routed.map(|routed| *routed == holder)) { Self::Elsewhere(holder) } else { Self::Held }
    }
}

/// Result of firing one due item. Only `Failed` counts toward escalation (T34): an act whose precondition never comes
/// and which must escalate as an incident (an admitted drop that never seals, Pass C §3.3) answers `Failed`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FireOutcome {
    Done,
    Superseded,
    /// The due is armed in the pool that holds its database, and ends here.
    HandedOver,
    /// The pool that holds the database did not take the due, so it stays here. A failure, whatever the kind of the due:
    /// nothing runs it until that pool has it.
    NotHandedOver { error: String },
    /// Precondition not yet satisfied, with no time it will be (e.g. a pin or fork whose
    /// time the cell's fork floor has not passed): re-checked at the escalation ceiling, and not a failure.
    NotYet,
    /// The act made its progress and asks to fire again at `at` (milliseconds), as disposal does while storage remains:
    /// re-armed at `at`, and not a failure.
    Later { at: Millis },
    /// Deferred without dropping (Amendment 7: row deadline while database is `Suspended`): re-checked at the escalation
    /// ceiling, and not a failure.
    Deferred,
    /// The act belongs to the shard's next owner (a control replica's membership view ranks another node first during
    /// churn), or a row deadline found no free wake here: re-checked after a shard review, and not a failure.
    Rerouted,
    /// The node drains and stopped the act, or the act failed because the node drains. The item is due at once for the
    /// shard's next owner, and it is no failure.
    GivenBack,
    /// Transient/outage failure: advances T34 backoff toward `Escalated`.
    Failed { error: String },
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum MaintenanceWork {
    Pass,
    ExpireIndex(rtdb_typed::model::IndexStageExpiry),
    /// Finish an erase that landed, remove the held copies whose erase never closed, and name the rows that an erase still owes.
    /// A writer that finds none of these, and has no undecided append, has nothing to do.
    HeldCopies,
    /// Cut a new root in the place of this published one, by its position and catalog, or of the birth root of a database
    /// that has published none. A collection could not open its object.
    ReplaceDamagedRoot { root: Option<(u64, [u8; 32])> },
    /// Rewrite the tables and drop the segments that a raised history floor still owes. A collection found them owed.
    PruneHistory,
    /// Bring the family hold lease up to date for an eraser that waits for it. It is not done while something that the stream
    /// sent has not settled.
    SettleHoldLease,
    /// Hold a writer of a database whose next row expiry is over. The writer sweeps by itself, so this only seats one where
    /// none lives, and answers when to look again.
    RowExpiry,
}

/// Ports injected into [`DueRunner`] for head inspection, wakes, pass F probe/release, row
/// deadlines, and pool-level work.
#[async_trait]
pub trait DueExecutor: Send + Sync {
    /// Where the dues that follow `db` run.
    async fn due_place(&self, db: Db) -> Result<DuePlace>;
    async fn head_state(&self, db: Db) -> Result<HeadFireState>;
    /// A time that the keepers of the pool witness to have passed.
    async fn confirmed_time(&self) -> Result<rtdb_value::timestamp::Timestamp>;
    async fn maintain(&self, db: Db, work: &MaintenanceWork) -> Result<FireOutcome>;
    async fn fire_row_deadline(&self, db: Db, timer: &rtdb_row_deadlines::EventTimer) -> Result<()>;
    async fn convert_reaction_firings(
        &self, db: Db, enrollment: Uuid, generation: rtdb_value::coord::Version,
    ) -> Result<FireOutcome>;

    /// Finishes or takes back the restore that hides the head of `db`. Without one, it only makes sure that the restore which
    /// armed this due can hide the head no more. `due_since` is the time the due was armed for, which no later wait moves.
    async fn settle_restore(&self, db: Db, due_since: Millis) -> Result<FireOutcome>;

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
pub const BUCKET_REVIEW_EVERY: Duration = Duration::from_secs(5);

/// The longest sleep without a look at the wall clock.
const NAP: Duration = Duration::from_secs(30);

/// The most invitations one owned shard fires in one batch before it asks to split.
const FIRE_BATCH: usize = 64;

/// Waits for one permit of `semaphore`.
#[allow(clippy::expect_used, reason = "Nothing closes a semaphore of the due runner, and work that went on without its permit would pass the bound.")]
async fn permit(semaphore: &Semaphore) -> tokio::sync::SemaphorePermit<'_> {
    semaphore.acquire().await.expect("semaphore open")
}

/// [`permit`], for a holder that outlives the borrow.
#[allow(clippy::expect_used, reason = "As for `permit`.")]
async fn owned_permit(semaphore: &Arc<Semaphore>) -> tokio::sync::OwnedSemaphorePermit {
    Arc::clone(semaphore).acquire_owned().await.expect("semaphore open")
}

/// The time-index key orders by due time, then identity and generation.
/// Reinserted early failures wrap behind the remaining ready suffix.
pub(crate) fn take_ready(
    deadlines: &mut BTreeMap<String, DueWork>, after: &mut String, now: Millis,
) -> Vec<DueWork> {
    use std::ops::Bound::{Excluded, Included, Unbounded};
    let suffix = deadlines.range::<String, _>((Excluded(&*after), Unbounded));
    let prefix = deadlines.range::<String, _>((Unbounded, Included(&*after)));
    let keys: Vec<_> = suffix.take_while(|(_, work)| runner_step::due_is_ready(work.marker.at, now))
        .chain(prefix.take_while(|(_, work)| runner_step::due_is_ready(work.marker.at, now)))
        .take(FIRE_BATCH).map(|(key, _)| key.clone()).collect();
    if let Some(last) = keys.last() { after.clone_from(last); }
    keys.into_iter().filter_map(|key| deadlines.remove(&key)).collect()
}

/// Applies one whole-set report (T11a-I): every invitation the set calls for is armed in the time index before the
/// report record's CAS, so the record never names an item the index lacks. An invitation armed for a CAS that is then
/// lost stays: it may be shared with the winner's set, and its fire re-checks what is owed, so it is spurious only.
pub(crate) async fn report_due(
    registers: &DueStore, cell: &Cell, pool: &Pool, armed_by: &str, db: Db, position: ReportPosition, set: DueSet,
) -> Result<ApplyReportOutcome> {
    let mut followed = Vec::new();
    for due in crate::due::due_commit(&set) {
        let marker = DueMarker::of_db(pool.clone(), due.at, due.kind, db);
        if marker.moving_database().is_some() {
            followed.push(DatabaseDue::new(marker, armed_by));
        } else {
            registers.timers().arm(&marker, armed_by).await?;
        }
    }
    if !followed.is_empty() { registers.arm_database_dues(cell, db, Some(pool), &followed).await?; }
    for purpose in &set.entries {
        match purpose {
            DuePurpose::AfterErase(after) => arm_after_erase(registers, cell, pool, db, after, db, armed_by).await?,
            DuePurpose::ScopeJob { due, at_micros } => arm_scope_job(registers, cell, pool, db, due, *at_micros, db, armed_by).await?,
            _ => {}
        }
    }
    registers.control_records().apply_due_report(cell, pool, db, position, set).await
}

/// Arms `after`, a follow-up the erase of `issuer` owes, for `asker`, the database that the caller acts for.
#[allow(clippy::too_many_arguments)]
async fn arm_after_erase(
    registers: &DueStore, cell: &Cell, pool: &Pool, issuer: Db, after: &crate::due::AfterErase, asker: Db, armed_by: &str,
) -> Result<()> {
    use crate::due::AfterErasePurpose;
    if !runner_step::due_issuer_matches(issuer.0.as_u128(), after.issuer().as_u128()) {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_KEY, "The erase follow-up report names another issuer"));
    }
    let due = [DatabaseDue::follow_up(pool, after, armed_by)?];
    match &after.purpose {
        AfterErasePurpose::ReviewArchive { .. }
        | AfterErasePurpose::RouterRetirement | AfterErasePurpose::DestroyFrames { .. } => {
            registers.arm_database_dues(cell, asker, Some(pool), &due).await.map(drop)
        }
        // The reader can belong to another cell. Without a route there, nothing says which pool could run its rewrite.
        AfterErasePurpose::RewriteCondemned { cell, .. } => {
            registers.arm_database_dues(&Cell::new(cell), asker, None, &due).await.map(drop)
        }
    }
}

/// Arms the hold-close invitation of `issuer` for `asker`, the database that the caller acts for.
#[allow(clippy::too_many_arguments)]
async fn arm_scope_job(
    registers: &DueStore, cell: &Cell, pool: &Pool, issuer: Db, scope: &crate::due::ScopeJobDue, at_micros: i64, asker: Db, armed_by: &str,
) -> Result<()> {
    let due = DatabaseDue::close_hold(pool, at_micros, scope, armed_by)?;
    let matches = due.marker.db().is_some_and(|db| runner_step::due_issuer_matches(issuer.0.as_u128(), db.0.as_u128()));
    if !matches {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_KEY, "The hold close issuer differs from its report database"));
    }
    registers.arm_database_dues(cell, asker, Some(pool), &[due]).await.map(drop)
}

/// What a [`DueRunner`] is built from.
pub struct DueRunnerParts {
    pub cell: Cell,
    pub pool: Pool,
    /// This node, recorded as the armer of what the runner arms.
    pub node: NodeId,
    pub monotonic: Arc<dyn Monotonic>,
    pub wall: Arc<dyn WallClock>,
    pub config: DueRunnerConfig,
    pub registers: DueStore,
    pub executor: Arc<dyn DueExecutor>,
    pub ownership: Arc<dyn ShardOwnership>,
    /// Closed when the node drains.
    pub claims: Arc<DueClaims>,
}

/// One `DueRunner` Active Object per node (Pass C §1.5, §2, §3.3).
pub struct DueRunner {
    cell: Cell,
    pool: Pool,
    node: NodeId,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    config: DueRunnerConfig,
    registers: DueStore,
    executor: Arc<dyn DueExecutor>,
    ownership: Arc<dyn ShardOwnership>,
    claims: Arc<DueClaims>,
    wake_permits: Arc<Semaphore>,
    director: Arc<Semaphore>,
    capacity: Arc<Semaphore>,
    promotions: Arc<Semaphore>,
    saturation: Arc<Notify>,
    failures: TimerFailureCounters,
    /// The dues that could not be claimed or settled, by kind and subject, in milliseconds since `began`.
    refused: Mutex<BTreeMap<(DueKind, String), crate::attempt_step::Tries>>,
    began: logkeeper_contract::effects::Tick,
    late: late::RowDueWatch,
}

/// How long a due that was refused is remembered without a further attempt.
const REFUSED_WITHIN: Millis = 3_600_000;

// Shared by every pool and node in this process, including overlapping restarts.
const PROCESS_LIMIT: usize = 64;
// Directory service must never wait for the very workers it can revoke.
static DIRECTORY_READS: Semaphore = Semaphore::const_new(PROCESS_LIMIT);
static WORKERS: std::sync::LazyLock<Arc<Semaphore>> =
    std::sync::LazyLock::new(|| Arc::new(Semaphore::new(PROCESS_LIMIT)));

static SATURATION: std::sync::LazyLock<Arc<Notify>> = std::sync::LazyLock::new(|| Arc::new(Notify::new()));
static PROMOTIONS: std::sync::LazyLock<Arc<Semaphore>> =
    std::sync::LazyLock::new(|| Arc::new(Semaphore::new(PROCESS_LIMIT)));

// A child keeps its charge even during asynchronous abort. The handle keeps
// the same charge through join, including a completed or panicked child.
struct Standby {
    key: String,
    _charge: Arc<tokio::sync::OwnedSemaphorePermit>,
    task: JoinSet<()>,
}

impl Standby {
    async fn joined(slot: &mut Option<Self>) {
        match slot {
            Some(child) => { let _ = child.task.join_next().await; }
            None => std::future::pending().await,
        }
    }
}

/// The children whose worker returned before they ended. Each keeps its charge until it is joined here or a next worker
/// of its shard takes it back.
#[derive(Default)]
struct Parked {
    children: Mutex<BTreeMap<DueBucket, Standby>>,
    parked: Notify,
}

impl Parked {
    fn park(&self, shard: DueBucket, child: Standby) {
        self.children.lock().insert(shard, child);
        self.parked.notify_one();
    }

    fn take(&self, shard: &DueBucket) -> Option<Standby> { self.children.lock().remove(shard) }

    /// Joins one parked child that ended.
    async fn reap(&self) {
        std::future::poll_fn(|cx| {
            let mut children = self.children.lock();
            let ended = children.iter_mut()
                .find_map(|(shard, child)| child.task.poll_join_next(cx).is_ready().then(|| shard.clone()));
            match ended {
                Some(shard) => {
                    children.remove(&shard);
                    std::task::Poll::Ready(())
                }
                None => std::task::Poll::Pending,
            }
        }).await;
    }

    /// Runs `parking`, which parks and takes back, and joins every child that ends. Returns when `parking` has ended and
    /// no child is left.
    async fn reap_through(&self, parking: impl Future<Output = ()>) {
        let mut parking = std::pin::pin!(parking);
        let mut parks = true;
        while parks || !self.children.lock().is_empty() {
            tokio::select! {
                biased;
                () = &mut parking, if parks => parks = false,
                () = self.reap() => (),
                // The new child has no waker of this task yet.
                () = self.parked.notified() => (),
            }
        }
    }
}

// Scheduling hints only. Acquisition always rereads the shard from page one.
#[derive(Default)]
struct Rotation {
    fire_after: String,
    announcement_after: String,
    extra_intervals: u32,
}

struct WorkerLease {
    _director: Arc<tokio::sync::OwnedSemaphorePermit>,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

#[derive(Clone)]
struct BucketGrant {
    split: bool,
    stop: CancellationToken,
}

type Slot = tokio::sync::OwnedSemaphorePermit;

/// Carries out what the [`Director`] of one run decides, and holds what a decision does not depend on.
struct DirectorDesk<'a> {
    runner: &'a Arc<DueRunner>,
    cancellation: &'a CancellationToken,
    director: Arc<tokio::sync::OwnedSemaphorePermit>,
    review_ranges: watch::Sender<RangeRevisions>,
    range_tag: Mutex<Option<Tag>>,
    /// Cancelled to withdraw the wait for a process slot.
    waiting: Mutex<CancellationToken>,
    /// The stop of each running worker.
    grants: Mutex<BTreeMap<DueBucket, CancellationToken>>,
    parked: Parked,
}

impl DirectorDesk<'_> {
    fn read_news(&self) -> BoxFuture<'_, DirectorNews<DueBucket, Rotation, Slot>> {
        self.read().map(|owned| {
            if let Some(owned) = &owned { self.runner.late.listed(owned.iter().map(|(shard, _)| shard)); }
            DirectorNews::Listed(owned)
        }).boxed()
    }

    /// The tokens change here, before the future is polled, so a revocation finds the grant of every earlier start.
    fn carry_out(&self, start: DirectorStart<DueBucket, Rotation, Slot>) -> BoxFuture<'_, DirectorNews<DueBucket, Rotation, Slot>> {
        match start {
            DirectorStart::Read => self.read_news(),
            DirectorStart::Admit => {
                let withdrawn = self.cancellation.child_token();
                *self.waiting.lock() = withdrawn.clone();
                self.admit(withdrawn).boxed()
            }
            DirectorStart::Withdraw => {
                self.waiting.lock().cancel();
                future::ready(DirectorNews::Carried).boxed()
            }
            DirectorStart::Revoke(shard) => {
                if let Some(stop) = self.grants.lock().get(&shard) { stop.cancel(); }
                future::ready(DirectorNews::Carried).boxed()
            }
            DirectorStart::Serve { shard, split, slot, hints } => {
                let grant = BucketGrant { split, stop: self.cancellation.child_token() };
                self.grants.lock().insert(shard.clone(), grant.stop.clone());
                async move {
                    self.runner.late.serves(&shard, true);
                    let hints = self.serve(&shard, grant, slot, hints).await;
                    self.runner.late.serves(&shard, false);
                    self.grants.lock().remove(&shard);
                    DirectorNews::Returned { shard, hints }
                }.boxed()
            }
        }
    }

    fn apply_range_revisions(&self, revisions: Result<RegisterRead<RangeRevisions>>) {
        match revisions {
            Ok(RegisterRead::Changed(observed)) => {
                *self.range_tag.lock() = Some(observed.tag);
                self.review_ranges.send_replace(observed.value);
            }
            Ok(RegisterRead::Missing) => {
                if self.range_tag.lock().take().is_some() { self.review_ranges.send_replace(RangeRevisions::new()); }
            }
            Ok(RegisterRead::Unchanged) => {}
            Err(error) => tracing::warn!(pool = %self.runner.pool, code = %error.code, "Could not read the due range directory"),
        }
    }

    /// Reads the range revisions and then the shards, and answers the shards that this node owns. A read that started goes
    /// on to its end through a cancellation.
    async fn read(&self) -> Option<Vec<(DueBucket, bool)>> {
        let runner = self.runner;
        let _read = tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => return None,
            permit = permit(&DIRECTORY_READS) => permit,
        };
        let timers = runner.registers.timers();
        let known = self.range_tag.lock().clone();
        let revisions = timers.range_revisions(&runner.pool, known.as_ref()).await;
        if self.cancellation.is_cancelled() { return None; }
        let shards = timers.buckets(&runner.pool).await;
        self.apply_range_revisions(revisions);
        match shards {
            Ok(shards) => {
                let now = rtdb_cell_records::timing::wall_millis(runner.wall.as_ref());
                Some(shards.into_iter().filter(|(shard, _)| runner.takes(&shard.rank_key(&runner.pool), now)).collect())
            }
            Err(error) => {
                tracing::warn!(code = %error.code.name, "Could not read the due queue's shards");
                None
            }
        }
    }

    /// Waits for one process slot. The wait keeps its FIFO position until `withdrawn`.
    async fn admit(&self, withdrawn: CancellationToken) -> DirectorNews<DueBucket, Rotation, Slot> {
        tokio::select! {
            biased;
            _ = withdrawn.cancelled() => DirectorNews::Withdrawn,
            slot = owned_permit(&self.runner.capacity) => {
                self.runner.observe_delivery(&self.runner.capacity);
                DirectorNews::Admitted(slot)
            }
        }
    }

    /// Runs one worker of `shard` to its join and parks the child that it leaves. The slot is held until then, whether or
    /// not the worker panics.
    async fn serve(&self, shard: &DueBucket, grant: BucketGrant, slot: Slot, hints: Rotation) -> Rotation {
        let runner = self.runner;
        let now = rtdb_cell_records::timing::wall_millis(runner.wall.as_ref());
        if !runner.takes(&shard.rank_key(&runner.pool), now) { return hints; }
        let lease = Arc::new(WorkerLease { _director: Arc::clone(&self.director), _slot: slot });
        let mut worker = JoinSet::new();
        worker.spawn(Arc::clone(runner).serve_bucket(
            shard.clone(), grant, self.review_ranges.subscribe(), Arc::clone(&lease), hints, self.parked.take(shard),
        ));
        match worker.join_next().await {
            Some(Ok((shard, hints, standby, _lease))) => {
                if let Some(child) = standby { self.parked.park(shard, child); }
                hints
            }
            Some(Err(error)) => {
                tracing::error!(panicked = error.is_panic(), "A due shard worker failed");
                Rotation::default()
            }
            None => Rotation::default(),
        }
    }
}

impl DueRunner {
    pub fn new(parts: DueRunnerParts) -> Self {
        let DueRunnerParts { cell, pool, node, monotonic, wall, config, registers, executor, ownership, claims } = parts;
        let wake_permits = Arc::new(Semaphore::new(config.max_wake_concurrency));
        let late = late::RowDueWatch::new(Arc::clone(&monotonic));
        let began = monotonic.now();
        Self {
            cell,
            pool,
            node,
            monotonic,
            wall,
            config,
            registers,
            executor,
            ownership,
            claims,
            wake_permits,
            director: Arc::new(Semaphore::new(1)),
            capacity: Arc::clone(&WORKERS),
            promotions: Arc::clone(&PROMOTIONS),
            saturation: Arc::clone(&SATURATION),
            failures: TimerFailureCounters::default(),
            refused: Mutex::default(),
            began,
            late,
        }
    }

    pub fn config(&self) -> DueRunnerConfig { self.config }

    /// This runner's failed-attempt counters, by due kind.
    pub fn failures(&self) -> &TimerFailureCounters { &self.failures }

    /// How late the row dues of this node's shards are, and whether the shards are worked on. It reads no storage.
    pub fn row_dues(&self) -> late::RowDueReading {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        self.late.reading(now, |shard| self.takes(&shard.rank_key(&self.pool), now))
    }

    /// Whether this node still takes due items of the shard with this rank key.
    fn takes(&self, rank_key: &str, now: Millis) -> bool {
        takes_dues(self.ownership.owns(rank_key, now), self.claims.closed())
    }

    fn records(&self) -> ControlRecords { self.registers.control_records() }

    /// Active Object event loop selecting over due-queue topology changes, the shard review instant and cancellation
    /// (Pass C §1.5, §3.3). It fires no shard it does not own: each owned shard runs as one tenure, reconciled from that shard alone when it is acquired (audit 7 S8).
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        let director = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return,
            permit = owned_permit(&self.director) => Arc::new(permit),
        };
        self.direct(&cancellation, director).await;
    }

    async fn direct(
        self: &Arc<Self>, cancellation: &CancellationToken, director: Arc<tokio::sync::OwnedSemaphorePermit>,
    ) {
        let mut review = tokio::time::interval(BUCKET_REVIEW_EVERY);
        review.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let news = stream::unfold(review, |mut review| async move {
            tokio::select! {
                biased;
                _ = review.tick() => (),
                _ = self.registers.timer_notices().topology().notified() => (),
            }
            Some((DirectorNews::Review, review))
        }).take_until(cancellation.cancelled()).chain(stream::once(future::ready(DirectorNews::Stop)));
        let desk = DirectorDesk {
            runner: self, cancellation, director, review_ranges: watch::channel(RangeRevisions::new()).0,
            range_tag: Mutex::default(), waiting: Mutex::default(), grants: Mutex::default(), parked: Parked::default(),
        };
        desk.parked.reap_through(async {
            drive(Director::new(), news, |start| desk.carry_out(start)).await;
        }).await;
    }

    /// Sleeps until the wall-clock instant `at`, or forever when nothing is due. The wall clock is read again after each
    /// [`NAP`], because a sleep notices neither a jump of that clock nor a host that stood still. It also returns when the clock
    /// was put back meanwhile: what else waits can then stand too far ahead.
    async fn until_wall(&self, at: Option<Millis>) {
        let Some(at) = at else { return std::future::pending().await };
        let mut now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        loop {
            let nap = crate::wait_step::nap(at, now, millis(NAP));
            if !runner_step::until_wall_should_sleep(nap) { return; }
            self.monotonic.sleep(Duration::from_millis(nap.unsigned_abs())).await;
            let woke = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
            if runner_step::wall_clock_went_backwards(woke, now) { return; }
            now = woke;
        }
    }
}

fn millis(duration: Duration) -> Millis {
    runner_step::clamp_millis(duration.as_millis())
}

/// Cell-side [`DueReporter`] in a node's writer ports (`cell::databases::pool_ports`).
///
/// Applies whole-set reports through [`report_due`] (time-index invitations, then the authoritative
/// `due-report` record), and arms/reconciles Amendment 7 row deadlines.
pub struct CellDueReporter {
    registers: crate::due_store::DueStore,
    cell: Cell,
    pool: Pool,
    armed_by: String,
}

impl CellDueReporter {
    /// `cell` is the one whose routes say where a database's dues go, and `pool` the reporter's own.
    pub fn new(registers: crate::due_store::DueStore, cell: Cell, pool: Pool, armed_by: impl rtdb_value::error::Wording) -> Arc<Self> {
        Arc::new(Self { registers, cell, pool, armed_by: armed_by.worded() })
    }

    /// Arms a due that `database`'s own code owes.
    async fn arm(&self, database: Uuid, due: DatabaseDue) -> Result<()> {
        self.registers.arm_database_dues(&self.cell, Db(database), Some(&self.pool), &[due]).await.map(drop)
    }

    async fn list_ended_row_deadlines(
        &self, database: Uuid, ended: &[RowDeadlineDue],
    ) -> Result<(Vec<(Uuid, crate::due_queue::ListedDeadline)>, Vec<(Uuid, crate::fired_dues::ListedFired)>)> {
        let (timers, fired) = (self.registers.timers(), self.registers.fired_dues());
        let (mut stored, mut recorded) = (Vec::new(), Vec::new());
        let ended: Vec<_> = ended.iter().map(rtdb_row_deadlines::RowDeadlineTimer::from).collect();
        let names = row_deadlines::event_timers(&self.registers, self.cell.as_str(), Db(database), &ended).await?;
        for (due, timer) in ended.iter().zip(names) {
            let marker = DueMarker::of_row_deadline(self.pool.clone(), Db(database), &timer);
            for listed in timers.listed_deadlines_under(&self.pool, &marker.id).await? { stored.push((due.event_id, listed)); }
            let listed = fired.listed(&self.pool, crate::fired_dues::FiredDue { db: Db(database), timer }).await?;
            if listed.is_stored() { recorded.push((due.event_id, listed)); }
        }
        Ok((stored, recorded))
    }
}

impl std::fmt::Debug for CellDueReporter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("CellDueReporter")
    }
}

impl DueReporter for CellDueReporter {
    fn clear_ended_row_deadlines<'a>(
        &'a self, cell: &'a str, database: Uuid, log: Option<&'a rtdb_log::DatabaseLog>, basis: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>,
        memory: &'a Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Pin<Box<dyn Future<Output = Result<rtdb_log::deadline::ReviewedCopies>> + Send + 'a>> {
        Box::pin(row_deadlines::clear_ended_copies(&self.registers, &self.pool, cell, Db(database), log, basis, memory))
    }

    fn holds_deadline_of<'a>(
        &'a self, cell: &'a str, log: &'a rtdb_log::DatabaseLog, erased: &'a rtdb_row_deadlines::ErasedRows,
        memory: &'a Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Pin<Box<dyn Future<Output = Result<rtdb_writer::due::NamedDeadlines>> + Send + 'a>> {
        Box::pin(row_deadlines::holds_deadline_of(&self.registers, cell, Db(log.database()), log, erased, memory))
    }

    fn arm_reaction_conversion(
        &self, database: Uuid, enrollment: Uuid, generation: rtdb_value::coord::Version,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let marker = DueMarker::reaction_conversion(self.pool.clone(), Db(database), enrollment, generation);
            self.arm(database, DatabaseDue::new(marker, &self.armed_by)).await
        })
    }

    fn arm_index_stage_expiry(
        &self, database: Uuid, expiry: rtdb_typed::model::IndexStageExpiry,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let marker = DueMarker::index_expiry(self.pool.clone(), Db(database), &expiry);
            let name = serde_json::to_string(&expiry)
                .map_err(|error| Anomaly::from_code(rtdb_cell_records::errors::DUE_KEY, error.to_string()))?;
            self.arm(database, DatabaseDue::named(marker, &self.armed_by, name)).await
        })
    }

    fn arm_erase_collection(&self, issuer: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            self.arm(issuer, DatabaseDue::now(&self.pool, Db(issuer), DueKind::Collect, &self.armed_by)).await
        })
    }

    fn arm_hold_takeover(&self, database: Uuid, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let due = [DatabaseDue::now(&self.pool, Db(database), DueKind::Awake, &self.armed_by)];
            self.registers.arm_database_dues(&self.cell, Db(asker), Some(&self.pool), &due).await.map(drop)
        })
    }

    fn arm_held_copies(&self, database: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            self.arm(database, DatabaseDue::now(&self.pool, Db(database), DueKind::HeldCopies, &self.armed_by)).await
        })
    }

    fn arm_erase(&self, issuer: Uuid, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let due = [DatabaseDue::now(&self.pool, Db(issuer), DueKind::Erasure, &self.armed_by)];
            self.registers.arm_database_dues(&self.cell, Db(asker), Some(&self.pool), &due).await.map(drop)
        })
    }

    /// The code says that the due itself is wrong: its database is of another cell. Each other refusal can end, and one of
    /// another pool's node says nothing of why.
    fn refuses_for_good(&self, error: &Anomaly) -> bool { error.code == rtdb_cell_records::errors::DUE_KEY }

    fn arm_restore(&self, database: Uuid, at_micros: i64) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let marker = DueMarker::of_db(self.pool.clone(), crate::pacing::pacing_millis(at_micros), DueKind::Restore, Db(database));
            self.registers.timers().arm(&marker, &self.armed_by).await
        })
    }

    fn arm_row_expiry(&self, database: Uuid, at_micros: i64) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let marker = DueMarker::of_db(self.pool.clone(), crate::pacing::pacing_millis(at_micros), DueKind::RowExpiry, Db(database));
            self.arm(database, DatabaseDue::new(marker, &self.armed_by)).await
        })
    }

    fn arm_after_erase(&self, issuer: Uuid, after: crate::due::AfterErase, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            arm_after_erase(&self.registers, &self.cell, &self.pool, Db(issuer), &after, Db(asker), &self.armed_by).await
        })
    }

    fn arm_hold_fence_close(&self, due: crate::due::HoldFenceClose, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let scope = crate::due::ScopeJobDue::HoldFenceClose(due);
            arm_scope_job(&self.registers, &self.cell, &self.pool, Db(due.0), &scope, 0, Db(asker), &self.armed_by).await
        })
    }

    /// The adoption armed the set under its move, before the route names this pool. So only the record is written.
    fn record_adopted<'a>(
        &'a self, database: Uuid, position: ReportPosition, set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let owned = set.clone();
        Box::pin(async move {
            let outcome = self.registers.control_records().apply_due_report(&self.cell, &self.pool, Db(database), position, owned).await?;
            let verdict = runner_step::report_apply_verdict(
                matches!(outcome, ApplyReportOutcome::Applied { .. }),
                matches!(outcome, ApplyReportOutcome::Ignored),
            );
            match verdict {
                runner_step::ReportApplyVerdict::Ok => Ok(()),
                runner_step::ReportApplyVerdict::Contended => Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Due report record CAS contended")),
            }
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
            let outcome = report_due(&self.registers, &self.cell, &self.pool, &self.armed_by, Db(database), position, owned).await?;
            let verdict = runner_step::report_apply_verdict(
                matches!(outcome, ApplyReportOutcome::Applied { .. }),
                matches!(outcome, ApplyReportOutcome::Ignored),
            );
            match verdict {
                runner_step::ReportApplyVerdict::Ok => Ok(()),
                runner_step::ReportApplyVerdict::Contended => Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Due report record CAS contended")),
            }
        })
    }

    fn arm_row_deadline<'a>(
        &'a self,
        database: Uuid,
        row: &'a RowDeadlineDue,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let timer = rtdb_row_deadlines::RowDeadlineTimer::from(row);
        Box::pin(async move {
            row_deadlines::arm(&self.registers, &self.cell, &self.pool, Db(database), &timer, &self.armed_by).await
        })
    }

    fn record_fired_row_deadline<'a>(
        &'a self,
        database: Uuid,
        row: &'a RowDeadlineDue,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let timer = rtdb_row_deadlines::RowDeadlineTimer::from(row);
        Box::pin(async move {
            let db = Db(database);
            let timer = self.registers.deadlines().timer_names(self.cell.as_str(), db).await?.timer(&timer);
            self.registers.fired_dues().record(&self.pool, &crate::fired_dues::FiredDue { db, timer }).await
        })
    }

    fn reconcile_row_deadlines<'a>(
        &'a self,
        database: Uuid,
        slots: rtdb_writer::due::HeadRead<'a, rtdb_writer::due::HeldDeadlines>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let db = Db(database);
            let stored = row_deadlines::StoredCopies::list(&self.registers, &self.pool, db).await?;
            let Some(slots) = slots.await? else { return Ok(()) };
            let armed = row_deadlines::event_timers(&self.registers, self.cell.as_str(), db, &slots.armed).await?;
            let fired = row_deadlines::event_timers(&self.registers, self.cell.as_str(), db, &slots.fired).await?;
            row_deadlines::reconcile_timers(&self.registers, &self.cell, &self.pool, db, &stored.timers, &armed, &self.armed_by).await?;
            self.registers.fired_dues().reconcile(&self.pool, db, &stored.fired, &fired, &armed).await
        })
    }

    fn row_deadlines_ended<'a>(
        &'a self,
        database: Uuid,
        ended: &'a [RowDeadlineDue],
        named: rtdb_writer::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let (timers, fired) = (self.registers.timers(), self.registers.fired_dues());
            let (stored, recorded) = self.list_ended_row_deadlines(database, ended).await?;
            if !runner_step::row_deadlines_ended_has_work(stored.is_empty(), recorded.is_empty()) { return Ok(()); }
            let Some(named) = named.await? else { return Ok(()) };
            for (event, listed) in &stored {
                if !named.contains(event) { timers.clear_listed(listed).await?; }
            }
            for (event, listed) in &recorded {
                if !named.contains(event) { fired.forget_listed(listed).await?; }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
