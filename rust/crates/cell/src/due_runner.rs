//! Node-scoped `DueRunner` Active Object (Pass C §1.5, §2, §3.3, T11, T11a-I, T16, T34, T39a,
//! cross-pass X7-o/c/w/k/r/r', X12/X12'/X12''/X12'''/X12''''/X12-o, and binding Amendment 7).
//!
//! One [`DueRunner`] per node owns:
//! - all `due/` families and the `source-watch/` projection in [`ControlRecords`],
//! - applying whole-set [`DueSet`] reports via [`DueReporter`] (index additions -> report record
//!   CAS -> index removals, rolling back additions on CAS loss, and reconciling projections on
//!   startup or shard acquisition),
//! - firing every due purpose with bounded wake concurrency and T34 backoff -> `Escalated` at a
//!   required non-zero ceiling,
//! - exhaustive matching of [`Release`] (`Superseded` unconditional; `AtEnd` gated on `End{Dropped}`
//!   by this runner before handing bare [`PendingRelease`] to pass F's core dispatch, X7-r'),
//! - the source-watch sampler calling pass F's passive `SourceKinds::probe` without reading a head
//!   and discarding outcomes for entries superseded in flight (X12),
//! - row deadlines kept per Amendment 7 (store-µs, deferred while suspended, fire once after
//!   Resume, destination-only after pool move, rewound on in-place restore),
//! - in-memory non-persisted idle-park deadlines and `Reseat` items (T39a).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_effects::Monotonic;
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{Notify, Semaphore, broadcast};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::due::{
    DueKey, DuePurpose, DueReporter, DueSet, PendingRelease, Release, ReportPosition,
    RowDeadlineDue, SourceDemand,
};
use crate::records::{
    ApplyReportOutcome, ControlFamily, ControlRecords, DueItemState, DueReportRecord,
    SourceWatchEntry,
};

pub mod node_executor;
pub(crate) mod row_deadlines;

pub use node_executor::{
    NoSourceDuePort, NodeDueExecutor, NodeDueParts, NodePoolDueWork, PoolDueWork, SegmentDuePayload,
    SourceDuePort,
};

/// 32 random bytes: a witness nonce, fresh for each ask, so no keeper answer is replayed into it.
pub(crate) fn fresh_nonce() -> [u8; 32] {
    let mut nonce = [0u8; 32];
    nonce[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    nonce[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    nonce
}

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

    pub(crate) fn unsubscribe(&self, pool: &Pool, shard: &crate::due_queue::DueShard) {
        self.subscribers.lock().remove(&(pool.clone(), shard.clone()));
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
            return Err(Anomaly::incorrect(
                "rtdb.multi/due-config",
                "DueRunner backoff, escalation ceiling and source sample interval must be non-zero",
            ));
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

/// Result of firing one due item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FireOutcome {
    Done,
    Superseded,
    /// Precondition not yet satisfied (e.g. `Release::AtEnd` on a live head); recheck under backoff.
    NotYet,
    /// Deferred without dropping (Amendment 7: row deadline while database is `Suspended`).
    Deferred,
    /// Transient/outage failure: advances T34 backoff toward `Escalated`.
    Failed { error: String },
}

/// Ports injected into [`DueRunner`] for head inspection, wakes, pass F probe/release, row
/// deadlines, and pool-level work.
#[async_trait]
pub trait DueExecutor: Send + Sync {
    async fn head_state(&self, db: Db) -> Result<HeadFireState>;
    async fn wake_if_cold(&self, db: Db) -> Result<bool>;
    async fn park_if_idle(&self, db: Db) -> Result<()>;
    async fn reseat(&self, db: Db) -> Result<()>;
    async fn probe_source(&self, binding: &[u8], cursor: &[u8]) -> std::result::Result<SourceProbeOutcome, UpstreamOutage>;
    /// Pass F's core source-kind dispatch taking bare [`PendingRelease`] and reading NO head (X7-r').
    async fn release_lease(&self, pending: &PendingRelease) -> std::result::Result<LeaseReleaseOutcome, String>;
    /// Fires one Amendment 7 row deadline once the database is live (non-suspended, non-moved).
    async fn fire_row_deadline(&self, db: Db, row: &RowDeadlineDue) -> Result<()>;
    /// Runs any generic pool-level or wake-based purpose (`Erase`, `Collect`, `App`, `Dispose`, ...).
    async fn run_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome>;
}

/// In-memory, non-persisted node work owned by [`DueRunner`] (T18, T39a).
#[derive(Default)]
struct InMemoryItems {
    idle_parks: BTreeMap<Db, Instant>,
    reseats: BTreeSet<Db>,
}

/// One `DueRunner` Active Object per node (Pass C §1.5, §2, §3.3).
pub struct DueRunner {
    pool: Pool,
    monotonic: Arc<dyn Monotonic>,
    config: DueRunnerConfig,
    records: ControlRecords,
    executor: Arc<dyn DueExecutor>,
    wake_permits: Arc<Semaphore>,
    in_memory: Mutex<InMemoryItems>,
    notice: Arc<Notify>,
    topology_changed: Arc<Notify>,
}

impl DueRunner {
    pub fn new(
        pool: Pool,
        monotonic: Arc<dyn Monotonic>,
        config: DueRunnerConfig,
        records: ControlRecords,
        executor: Arc<dyn DueExecutor>,
    ) -> Self {
        let wake_permits = Arc::new(Semaphore::new(config.max_wake_concurrency));
        Self {
            pool,
            monotonic,
            config,
            records,
            executor,
            wake_permits,
            in_memory: Mutex::new(InMemoryItems::default()),
            notice: Arc::new(Notify::new()),
            topology_changed: Arc::new(Notify::new()),
        }
    }

    pub fn config(&self) -> DueRunnerConfig { self.config }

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

    pub fn notify_topology_change(&self) {
        self.topology_changed.notify_one();
    }

    /// Applies an incoming report following T11a-I strict order:
    /// 1. Write `source-watch/` index additions stamped with `position`.
    /// 2. CAS the authoritative per-database [`DueReportRecord`].
    /// 3. If the CAS lost (`Ignored` / `Contended`), remove our additions; otherwise remove
    ///    superseded projections and notify the runner loop.
    pub async fn apply_report(
        &self,
        db: Db,
        position: ReportPosition,
        set: DueSet,
    ) -> Result<ApplyReportOutcome> {
        // Step 1: index additions before the authoritative record CAS (T11a-I).
        let added_sources: Vec<(String, SourceWatchEntry)> = set
            .entries
            .iter()
            .filter_map(|purpose| match purpose {
                DuePurpose::Source(demand) => Some((
                    demand.upstream_id.clone(),
                    SourceWatchEntry {
                        upstream_id: demand.upstream_id.clone(),
                        database: db,
                        binding: demand.binding.clone(),
                        cursor: demand.cursor.clone(),
                        position,
                    },
                )),
                _ => None,
            })
            .collect();

        let watch_reg = self.records.source_watches();
        let mut added_tags = Vec::new();
        for (upstream_id, entry) in &added_sources {
            let key = self.records.source_watch_key(&self.pool, upstream_id, db)?;
            if let rtdb_store::register::UpdateOutcome::Applied(tagged) = watch_reg
                .cas_update(&key, rtdb_store::register::DEFAULT_CAS_BUDGET, |cur| {
                    if cur.is_some_and(|existing| existing.position > entry.position) {
                        Ok(None)
                    } else {
                        Ok(Some(entry.clone()))
                    }
                })
                .await?
            {
                added_tags.push((key, tagged.tag));
            }
        }

        // Step 2: authoritative per-database report record CAS.
        let outcome = self.records.apply_due_report(&self.pool, db, position, set).await?;

        // Step 3: clean up additions on loss, or remove superseded projections on win.
        match &outcome {
            ApplyReportOutcome::Applied { record, superseded } => {
                self.records
                    .remove_superseded_source_watches(&self.pool, db, superseded, record.position)
                    .await?;
                self.notice.notify_one();
            }
            ApplyReportOutcome::Ignored | ApplyReportOutcome::Contended => {
                for (key, tag) in added_tags {
                    let _ = watch_reg.delete_tagged(&key, &tag).await?;
                }
            }
        }
        Ok(outcome)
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

    /// Reconciles `source-watch/` projections from authoritative [`DueReportRecord`]s on startup
    /// or shard acquisition (T11a-I).
    pub async fn reconcile_projections(&self) -> Result<usize> {
        let prefix = ControlFamily::DueReport.prefix(self.pool.as_str(), &[])?;
        let keys = self.records.store().list_all(prefix.as_str()).await?;
        let reg = self.records.due_reports();
        let mut reconciled = 0;
        for raw_key in keys {
            let Some(db_str) = raw_key.rsplit('/').next() else { continue };
            let Ok(uuid) = Uuid::parse_str(db_str) else { continue };
            let db = Db(uuid);
            let key = self.records.due_report_key(&self.pool, db)?;
            if let Some(tagged) = reg.read(&key).await? {
                self.records.project_source_watches(&self.pool, db, &tagged.value).await?;
                reconciled += 1;
            }
        }
        Ok(reconciled)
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
            DuePurpose::Source(demand) => {
                self.sample_source_demand(db, demand, None).await
            }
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

    /// Samples one `source-watch/` entry without reading a head first (X12, T11a-S, T11a-I).
    /// Discards the outcome if the entry was superseded/removed while the probe was in flight.
    pub async fn sample_source_entry(&self, entry: &SourceWatchEntry) -> Result<FireOutcome> {
        let demand = SourceDemand {
            upstream_id: entry.upstream_id.clone(),
            binding: entry.binding.clone(),
            cursor: entry.cursor.clone(),
        };
        self.sample_source_demand(entry.database, &demand, Some(entry.position)).await
    }

    async fn sample_source_demand(
        &self,
        db: Db,
        demand: &SourceDemand,
        expected_pos: Option<ReportPosition>,
    ) -> Result<FireOutcome> {
        // Probe reads NO head (X12).
        let probed = self.executor.probe_source(&demand.binding, &demand.cursor).await;

        // Verify entry is still named by the authoritative report record before acting (T11a-S, T11a-I).
        let report_key = self.records.due_report_key(&self.pool, db)?;
        let current = self.records.due_reports().read(&report_key).await?;
        let still_live = current.as_ref().is_some_and(|tagged| {
            let pos_ok = expected_pos.is_none_or(|p| tagged.value.position == p);
            pos_ok
                && tagged
                    .value
                    .set
                    .by_key()
                    .contains_key(&DueKey::Source { upstream_id: demand.upstream_id.clone() })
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
            let shift = (attempts - 1).min(16);
            let delay = self
                .config
                .initial_backoff
                .saturating_mul(1u32 << shift)
                .min(self.config.escalation_ceiling);
            let next_at_micros = now_micros.saturating_add(delay.as_micros() as i64);
            let state = DueItemState::Backing { attempts, next_at_micros, last_error: error };
            (state, delay)
        }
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

    /// Active Object event loop selecting over next in-memory due instant, report notices, shard
    /// topology changes, source-watch sampling interval, and cancellation (Pass C §1.5, §3.3).
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        let _ = self.reconcile_projections().await;
        let mut source_tick = tokio::time::interval(self.config.source_sample_interval);
        source_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            let next_idle = self
                .in_memory
                .lock()
                .idle_parks
                .values()
                .copied()
                .min();
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.notice.notified() => {
                    let now = self.monotonic.now().into_tokio();
                    let _ = self.run_in_memory_due(now).await;
                }
                _ = self.topology_changed.notified() => {
                    let _ = self.reconcile_projections().await;
                }
                _ = source_tick.tick() => {
                    if let Ok(prefix) = ControlFamily::SourceWatch.prefix(self.pool.as_str(), &[])
                        && let Ok(keys) = self.records.store().list_all(prefix.as_str()).await
                    {
                        for raw_key in keys {
                            let parts: Vec<&str> = raw_key.rsplitn(3, '/').collect();
                            if parts.len() >= 2
                                && let Ok(uuid) = Uuid::parse_str(parts[0])
                                && let Ok(key) = self.records.source_watch_key(&self.pool, parts[1], Db(uuid))
                                && let Ok(Some(tagged)) = self.records.source_watches().read(&key).await
                            {
                                let _ = self.sample_source_entry(&tagged.value).await;
                            }
                        }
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
    }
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
                ApplyReportOutcome::Contended => Err(Anomaly::new(
                    rtdb_value::error::AnomalyCategory::Busy,
                    rtdb_store::register::CONTENDED,
                    "Due report record CAS contended",
                )),
            }
        })
    }
}

/// Cell-side [`DueReporter`] in a node's writer ports (`cell::databases::pool_ports`).
///
/// Writes authoritative Pass C `due-report` / `source-watch` records into [`ControlRecords`], arms
/// the pool's due queue markers for `DueRunner` pickup, and arms/reconciles Amendment 7 row deadlines.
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
    fn report<'a>(
        &'a self,
        database: Uuid,
        position: ReportPosition,
        set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let owned = set.clone();
        Box::pin(async move {
            let db = Db(database);
            let records = self.registers.control_records();
            match records.apply_due_report(&self.pool, db, position, owned.clone()).await? {
                ApplyReportOutcome::Applied { record, superseded } => {
                    records.project_source_watches(&self.pool, db, &record).await?;
                    records.remove_superseded_source_watches(&self.pool, db, &superseded, record.position).await?;
                }
                ApplyReportOutcome::Ignored => {}
                ApplyReportOutcome::Contended => {
                    return Err(Anomaly::new(
                        rtdb_value::error::AnomalyCategory::Busy,
                        rtdb_store::register::CONTENDED,
                        "Due report record CAS contended",
                    ));
                }
            }
            for due in crate::due::due_commit(&owned) {
                let marker = crate::due_queue::DueMarker::of_db(self.pool.clone(), due.at, due.kind, db);
                self.registers.timers().arm(&marker, &self.armed_by).await?;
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
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let timers: Vec<rtdb_fold_persisted::row_deadlines::RowDeadlineTimer> =
            armed.iter().map(rtdb_fold_persisted::row_deadlines::RowDeadlineTimer::from).collect();
        Box::pin(async move {
            row_deadlines::reconcile_timers(&self.registers, &self.pool, Db(database), &timers, &self.armed_by).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::id::TableRef;

    struct MockExecutor {
        head: Mutex<HeadFireState>,
        probe: Mutex<std::result::Result<SourceProbeOutcome, UpstreamOutage>>,
        release_result: Mutex<LeaseReleaseOutcome>,
        wakes: Mutex<Vec<Db>>,
        releases: Mutex<Vec<u64>>,
        row_fires: Mutex<Vec<Uuid>>,
        reseats: Mutex<Vec<Db>>,
    }

    impl Default for MockExecutor {
        fn default() -> Self {
            Self {
                head: Mutex::new(HeadFireState::default()),
                probe: Mutex::new(Ok(SourceProbeOutcome::default())),
                release_result: Mutex::new(LeaseReleaseOutcome::default()),
                wakes: Mutex::new(Vec::new()),
                releases: Mutex::new(Vec::new()),
                row_fires: Mutex::new(Vec::new()),
                reseats: Mutex::new(Vec::new()),
            }
        }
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
        async fn head_state(&self, _db: Db) -> Result<HeadFireState> { Ok(*self.head.lock()) }
        async fn wake_if_cold(&self, db: Db) -> Result<bool> {
            self.wakes.lock().push(db);
            Ok(*self.head.lock() == HeadFireState::Cold)
        }
        async fn park_if_idle(&self, _db: Db) -> Result<()> { Ok(()) }
        async fn reseat(&self, db: Db) -> Result<()> { self.reseats.lock().push(db); Ok(()) }
        async fn probe_source(&self, _b: &[u8], _c: &[u8]) -> std::result::Result<SourceProbeOutcome, UpstreamOutage> {
            self.probe.lock().clone()
        }
        async fn release_lease(&self, pending: &PendingRelease) -> std::result::Result<LeaseReleaseOutcome, String> {
            self.releases.lock().push(pending.generation);
            Ok(self.release_result.lock().clone())
        }
        async fn fire_row_deadline(&self, _db: Db, row: &RowDeadlineDue) -> Result<()> {
            self.row_fires.lock().push(row.event_id);
            Ok(())
        }
        async fn run_purpose(&self, _db: Db, _purpose: &DuePurpose) -> Result<FireOutcome> { Ok(FireOutcome::Done) }
    }

    #[tokio::test]
    async fn x7_lease_releases_gate_at_end_only_and_never_wake() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let exec = Arc::new(MockExecutor::default());
        let runner = DueRunner::new(Pool::new("p"), rtdb_effects::system::monotonic(), DueRunnerConfig::default(), records, exec.clone());
        let db = Db(Uuid::from_u128(1));
        let pending = PendingRelease { generation: 9, source_kind: "postgres".into(), credential_ref: "c".into(), lease: vec![1] };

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
    async fn x12_source_probe_wakes_on_pending_discards_superseded_and_backs_off_on_outage() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let exec = Arc::new(MockExecutor::default());
        let runner = DueRunner::new(Pool::new("p"), rtdb_effects::system::monotonic(), DueRunnerConfig::default(), records.clone(), exec.clone());
        let db = Db(Uuid::from_u128(2));

        let demand = SourceDemand { upstream_id: "pg".into(), binding: vec![1], cursor: vec![2] };
        let pos = ReportPosition::sealed(1, 5);
        runner.apply_report(db, pos, DueSet::from_iter([DuePurpose::Source(demand.clone())])).await.unwrap();

        let entry = SourceWatchEntry { upstream_id: "pg".into(), database: db, binding: vec![1], cursor: vec![2], position: pos };

        // Pending wakes cold head.
        *exec.probe.lock() = Ok(SourceProbeOutcome::Pending);
        assert_eq!(runner.sample_source_entry(&entry).await.unwrap(), FireOutcome::Done);
        assert_eq!(*exec.wakes.lock(), vec![db]);

        // UpstreamOutage fails attempt without waking.
        exec.wakes.lock().clear();
        *exec.probe.lock() = Err(UpstreamOutage { site: "peek".into(), cause: "unreachable".into() });
        assert!(matches!(runner.sample_source_entry(&entry).await.unwrap(), FireOutcome::Failed { .. }));
        assert!(exec.wakes.lock().is_empty());

        // Superseding report removes Source; stale entry probe outcome is discarded as Superseded.
        runner.apply_report(db, ReportPosition::sealed(2, 6), DueSet::empty()).await.unwrap();
        assert_eq!(runner.sample_source_entry(&entry).await.unwrap(), FireOutcome::Superseded);
    }

    #[tokio::test]
    async fn amendment_7_row_deadlines_defer_while_suspended_and_fire_after_resume() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let exec = Arc::new(MockExecutor::default());
        let runner = DueRunner::new(Pool::new("p"), rtdb_effects::system::monotonic(), DueRunnerConfig::default(), records, exec.clone());
        let db = Db(Uuid::from_u128(3));
        let event_id = Uuid::from_u128(99);
        let row = RowDeadlineDue {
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
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let exec = Arc::new(MockExecutor::default());
        let runner = DueRunner::new(Pool::new("p"), rtdb_effects::system::monotonic(), cfg, records, exec);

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

        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let exec = Arc::new(MockExecutor::default());
        let runner = DueRunner::new(Pool::new("p"), rtdb_effects::system::monotonic(), DueRunnerConfig::default(), records.clone(), exec);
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
}
