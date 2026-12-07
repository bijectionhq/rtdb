//! `due/` timers (SPEC r4 §5.5): create-only markers that never seal and never act outside their pool.
//!
//! **The deadline property.** An obligation that has a deadline (an erasure's puncture by `erase_by − L_key`, and the
//! rest of `DueKind`) reaches a marker by one of three routes, so no crash loses it:
//! 1. **At commit, before the acknowledgement.** Storage hands a commit's full obligation set to the
//!    [`TimerSink`] (`rtdb_store::directory::obligations::ObligationSink`) once the commit is durable and before it replies; the sink creates the
//!    markers and returns only once they are durable. An erase is therefore never acknowledged without its marker.
//! 2. **On every open and before every park**, the writer's folded obligations are re-armed ([`arm_owed`] from
//!    `CellLifecycle::install` and `CellLifecycle::park`). This is the crash cover: a crash between the durable commit
//!    and the sink's put leaves the obligation in the fold, and the next open re-creates its marker.
//! 3. **The `awake` timer** makes that next open happen. It is created before every wake's CAS; if the writer dies,
//!    it fires, finds the head `Hot` with a silent writer, and asks a pool node to fail it over, whose open is route 2.
//!
//! Markers are create-only and keyed by `(pool, hh, at, kind, id)`, so re-arming is idempotent and no arm displaces
//! another. That is why the P4 table's fold-position rank (`owed_rank`) is gone: it ordered overwrites of one mutable
//! item per `(db_id, reason)`, and here nothing is overwritten. A stale or duplicate marker only wakes a database whose
//! fold then says it owes nothing.
//!
//! Each shard owner rebuilds its deadline index from durable invitations and maintains it from notices.
//! The summary pass repairs missed publications and notices.

use std::sync::Arc;
use std::time::Duration;

use rtdb_store::directory::{Db, Millis, Pool, registers::dropped::DropRecord};
use crate::registers::Registers;
use crate::registers::due::{DueKind, DueMarker, DueShard, DueWork, SegmentSubject, SubjectMember};
use logkeeper_contract::{EndCause, Head, KeeperId, KeyDigest, Member, Refusal, SegmentGenesis, SegmentId, WriteError};
use rtdb_log::{log_error, write_error};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::decide::Outcome;
use super::lifecycle::{CellLifecycle, DueTimers, checked, millis};
use super::agent::timer_host::record_timer_failure;
use super::seam::{DisposalStorage, ForkStorage, Fut, Owed};
use rtdb_identity::Clock as _;

pub(crate) mod row_deadlines;
mod scheduler;

/// The name prefix of a re-armed `pin_expiry` marker, before the pin's expiry in milliseconds: the re-armed marker is
/// due at the witness's gap, not at the expiry.
const PIN_EXPIRES: &str = "expires:";

/// 32 random bytes: a witness nonce, fresh for each ask, so no keeper answer is replayed into it.
pub(crate) fn fresh_nonce() -> [u8; 32] {
    let mut nonce = [0u8; 32];
    nonce[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    nonce[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    nonce
}

/// Creates one marker per owed `(kind, at)` of `db` in `pool`, each create-only. Returns once every marker is
/// durable; a failure leaves the ones before it, and the caller does not proceed to its decision or acknowledgement.
pub async fn arm_owed(registers: &Registers, pool: &Pool, db: Db, owed: &[Owed], armed_by: &str) -> Result<()> {
    for owed in owed {
        registers.timers().arm(&DueMarker::of_db(pool.clone(), owed.at, owed.kind, db), armed_by).await?;
    }
    Ok(())
}

/// The `awake` timer of `db` armed at `now`: due one `cover` after `now`, rounded up to a multiple of `cover`, so every
/// arm within one window (a wake's before its CAS, the runner's re-arm for a live writer) is the same create-only key
/// and a long-lived writer accumulates one marker per window, not one per arm.
pub fn awake_marker(pool: &Pool, db: Db, now: Millis, cover: Duration) -> DueMarker {
    let cover = millis(cover).max(1);
    let at = now.saturating_add(cover).div_euclid(cover).saturating_add(1).saturating_mul(cover);
    DueMarker::of_db(pool.clone(), at, DueKind::Awake, db)
}

/// The `dispose` marker of `db` once a drop's `End` is sealed: due at once, under one key per database, so every arm of
/// it (`CellLifecycle::end` after its seal, `CellLifecycle::end_unbound`, a runner's backstop) is the same create-only
/// marker. It is never armed beside a head that is not `End`, so a runner that clears it never clears a later drop's.
pub fn disposal_marker(pool: &Pool, db: Db) -> DueMarker { DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db) }

pub(crate) fn drop_deadline_retained_through(record: &DropRecord) -> i64 {
    let retry_micros = i64::try_from(crate::control::RETRY_FOR.as_micros()).unwrap_or(i64::MAX);
    record.unreadable_by_micros.saturating_add(retry_micros)
}

pub(crate) fn drop_expiry_at(record: &DropRecord) -> Millis {
    drop_deadline_retained_through(record).div_euclid(1_000).saturating_add(1)
}

/// The `dispose` marker that collects `db`'s `dropped/<pool>/<db>` record once its legal erasure deadline and
/// lifecycle retry window have elapsed, armed in the same step as the drop record.
pub fn drop_expiry_marker(pool: &Pool, db: Db, record: &DropRecord) -> DueMarker {
    DueMarker::of_db(pool.clone(), drop_expiry_at(record), DueKind::Dispose, db)
}

/// The subject a segment timer of `db`'s segment `genesis` carries: the members a runner asks for the genesis.
pub fn segment_subject(db: Db, genesis: &SegmentGenesis) -> SegmentSubject {
    SegmentSubject {
        db,
        members: genesis.members.iter().map(|member| SubjectMember {
            keeper: format!("{:x}", member.keeper.0), zone: member.zone.as_str().to_owned(),
        }).collect(),
    }
}

/// A segment timer's members, as `SegmentReads::genesis` takes them.
fn subject_members(marker: &DueMarker, subject: &SegmentSubject) -> Result<Vec<Member>> {
    subject.members.iter().map(|member| {
        let keeper = u128::from_str_radix(&member.keeper, 16).map_err(|_| {
            rtdb_value::error::Anomaly::incorrect("rtdb.multi/timer", format!("{} names a malformed keeper", marker.key()))
        })?;
        let zone = logkeeper_contract::Zone::new(member.zone.clone()).ok_or_else(|| {
            rtdb_value::error::Anomaly::incorrect("rtdb.multi/timer", format!("{} names a malformed keeper zone", marker.key()))
        })?;
        Ok(Member { keeper: KeeperId(keeper), zone })
    }).collect()
}

/// An `orphan` timer for the segment `genesis` names, due one `after` from `now`. Armed before a CAS that fences the
/// segment (a failover, a planned move's takeover): if the sealer dies before its CAS, the timer fences the segment,
/// and a head that still names it fails over.
pub fn orphan_marker(pool: &Pool, genesis: &SegmentGenesis, now: Millis, after: Duration) -> DueMarker {
    DueMarker::of_segment(pool.clone(), now.saturating_add(millis(after)), DueKind::Orphan, genesis.id().0)
}

/// Storage's commit-time hook (route 1 above): arms a commit's obligations before the commit is acknowledged.
/// `Collect` is a `Collect` timer and `Erase` an `Erasure` timer. Erasure reaches descendants through the shared keyrings,
/// not by waking them.
pub struct TimerSink {
    registers: Registers,
    pool: Pool,
    armed_by: String,
}

impl TimerSink {
    pub fn new(registers: Registers, pool: Pool, armed_by: impl Into<String>) -> Arc<Self> {
        Arc::new(Self { registers, pool, armed_by: armed_by.into() })
    }

    /// The timers an obligation set needs, in milliseconds.
    pub fn owed(set: &rtdb_store::directory::obligations::ObligationSet) -> Vec<Owed> {
        let mut owed: Vec<Owed> = set.obligations.iter().map(|obligation| {
            let at = match obligation.due {
                rtdb_log::Due::Now => 0,
                rtdb_log::Due::By(deadline) => deadline.pacing_millis(),
            };
            match obligation.reason {
                rtdb_store::directory::obligations::ObligationReason::Collect => Owed { kind: DueKind::Collect, at },
                // A sweep runs a reclaim pass on the writer, which destroys every revoked key still readable.
                rtdb_store::directory::obligations::ObligationReason::Revoke => Owed { kind: DueKind::Sweep, at },
                // A sweep wakes the database, whose writer tick advances the scan.
                rtdb_store::directory::obligations::ObligationReason::Closure => Owed { kind: DueKind::Sweep, at },
                rtdb_store::directory::obligations::ObligationReason::Erase => Owed { kind: DueKind::Erasure, at },
            }
        }).collect();
        owed.sort();
        owed.dedup();
        owed
    }
}

impl std::fmt::Debug for TimerSink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("TimerSink") }
}

impl rtdb_store::directory::obligations::ObligationSink for TimerSink {
    fn arm(&self, database: Uuid, set: &rtdb_store::directory::obligations::ObligationSet) -> Fut<'_, ()> {
        let owed = Self::owed(set);
        Box::pin(async move { arm_owed(&self.registers, &self.pool, Db(database), &owed, &self.armed_by).await })
    }

    fn arm_row_deadline<'a>(&'a self, database: Uuid, row: &'a rtdb_store::directory::obligations::RowDeadlineTimer) -> Fut<'a, ()> {
        Box::pin(row_deadlines::arm(&self.registers, &self.pool, Db(database), row, &self.armed_by))
    }

    fn reconcile_row_deadlines<'a>(&'a self, database: Uuid, armed: &'a [rtdb_store::directory::obligations::RowDeadlineTimer]) -> Fut<'a, ()> {
        Box::pin(row_deadlines::reconcile_timers(&self.registers, &self.pool, Db(database), armed, &self.armed_by))
    }
}

/// The acts a fired timer sends into its pool. A node of the pool does each under the seal rules; the timer itself
/// never seals.
pub trait Requests: Send + Sync {
    /// Wake `db`, or with `failover`, take it over from a writer silent for `q`.
    fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome>;
    /// `unbound` or `fork`: end `db`'s head unless `name` binds it.
    fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome>;
    /// `dispose`: storage's disposal by reachability. `Some(at)`: files remain, fire again at `at`.
    fn dispose(&self, ended: rtdb_store::directory::log_ended::LogEnded) -> Fut<'_, Option<Millis>>;
    /// `erasure`: `db`'s erase job over itself and every descendant, touching only domain storage and keyrings.
    fn erase(&self, db: Db) -> Fut<'_, ()>;
    /// `fork_edge`: close the edge `parent → child` and release the hold it took.
    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()>;
    fn collect_fork_staging(&self, _child: Db, _attempt: Uuid) -> Fut<'_, ()> {
        Box::pin(async { Err(rtdb_store::directory::registers::fork_staging::staging_pending()) })
    }
    /// Whether storage has tombstoned `db` (`DisposalStorage::disposed`).
    fn disposed(&self, db: Db) -> Fut<'_, bool>;
    fn source_due(&self, _db: Db, _epoch: Option<u64>) -> Fut<'_, ()> { Box::pin(async { Ok(()) }) }
    fn deadline<'a>(&'a self, _marker: &'a DueMarker) -> Fut<'a, ()> {
        Box::pin(async { Err(rtdb_value::error::Anomaly::fault("rtdb.cell/deadline", "No pool deadline runner is available")) })
    }
    fn expire_retry<'a>(&'a self, _marker: &'a DueMarker) -> Fut<'a, ()> {
        Box::pin(async { Err(rtdb_value::error::Anomaly::fault("rtdb.cell/retry-expiry", "No pool retry runner is available")) })
    }
    fn dispose_registers<'a>(&'a self, _marker: &'a DueMarker) -> Fut<'a, ()> {
        Box::pin(async { Err(rtdb_value::error::Anomaly::fault("rtdb.cell/register-disposal", "No control disposal client is available")) })
    }
    /// `collect`: storage's collection pass for `db` (IDEAL §5), without waking it.
    fn collect(&self, db: Db) -> Fut<'_, ()>;
    /// `sweep`: a reclaim pass on this node's writer of `db` ([`super::seam::DisposalWriter::reclaim`]).
    fn reclaim(&self, db: Db) -> Fut<'_, ()>;
    /// Whether this node is `writer` and writes `db` now: its own live segment, which a segment timer must not fence
    /// (a writer's own fence always passes, S1).
    fn writes(&self, _db: Db, _writer: KeyDigest) -> bool { false }
}

/// The node's own lifecycle as the act's executor: the runner is a node of the pool, and the act re-reads the head.
pub struct LocalRequests {
    lifecycle: Arc<CellLifecycle>,
    disposal: Arc<dyn DisposalStorage>,
    forks: Arc<dyn ForkStorage>,
    retries: Option<Arc<crate::lifecycle_directory::CellLifecycle>>,
    control_disposal: Option<crate::control::ControlDisposal>,
}

impl LocalRequests {
    pub(crate) fn new(
        lifecycle: Arc<CellLifecycle>, disposal: Arc<dyn DisposalStorage>, forks: Arc<dyn ForkStorage>,
        retries: Option<Arc<crate::lifecycle_directory::CellLifecycle>>, control_disposal: Option<crate::control::ControlDisposal>,
    ) -> Self {
        Self { lifecycle, disposal, forks, retries, control_disposal }
    }
}

impl Requests for LocalRequests {
    fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome> { Box::pin(self.lifecycle.wake(db, failover)) }

    fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome> {
        Box::pin(async move { self.lifecycle.end_unbound(db, name.as_deref()).await })
    }

    fn collect_fork_staging(&self, child: Db, attempt: Uuid) -> Fut<'_, ()> {
        Box::pin(self.lifecycle.collect_fork_staging(child, attempt))
    }

    fn dispose(&self, ended: rtdb_store::directory::log_ended::LogEnded) -> Fut<'_, Option<Millis>> { self.disposal.dispose(ended) }

    fn collect(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            self.disposal.collect(db).await?;
            self.lifecycle.advance_descendant_lineage_masks(db).await
        })
    }

    fn reclaim(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            let writer = self.lifecycle.writer(db).ok_or_else(|| rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable,
                "rtdb.multi/sweep-unwritten", format!("This node no longer writes {db}; the sweep fires again")))?;
            writer.disposal.reclaim().await
        })
    }

    fn writes(&self, db: Db, writer: KeyDigest) -> bool { writer == self.lifecycle.me() && self.lifecycle.writer(db).is_some() }

    fn erase(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            self.disposal.erase(db).await?;
            self.lifecycle.advance_descendant_lineage_masks(db).await
        })
    }

    fn disposed(&self, db: Db) -> Fut<'_, bool> { self.disposal.disposed(db) }

    fn source_due(&self, db: Db, epoch: Option<u64>) -> Fut<'_, ()> { Box::pin(self.lifecycle.source_due(db, epoch)) }
    fn deadline<'a>(&'a self, marker: &'a DueMarker) -> Fut<'a, ()> { Box::pin(self.lifecycle.deadline_timer(marker)) }
    fn expire_retry<'a>(&'a self, marker: &'a DueMarker) -> Fut<'a, ()> {
        Box::pin(async move {
            let service = self.retries.as_ref().ok_or_else(|| {
                rtdb_value::error::Anomaly::fault("rtdb.cell/retry-expiry", "No pool retry runner is available")
            })?;
            service.expire_retry(marker).await
        })
    }

    fn dispose_registers<'a>(&'a self, marker: &'a DueMarker) -> Fut<'a, ()> {
        Box::pin(async move {
            let client = self.control_disposal.as_ref().ok_or_else(|| {
                rtdb_value::error::Anomaly::fault("rtdb.cell/register-disposal", "No control disposal client is available")
            })?;
            client.retire(marker).await
        })
    }

    /// Storage closes the edge from the parent's lineage manifest alone, so a parked parent is never woken for it.
    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> { self.forks.close_fork_edge(parent, child) }
}

impl DueTimers {
    pub async fn pass_prefix(&self, shard: DueShard, now: Millis) -> Result<usize> {
        self.pass_shard(&shard, false, now).await
    }

    async fn pass_shard(&self, shard: &DueShard, split: bool, now: Millis) -> Result<usize> {
        let timers = self.registers.timers();
        let batch = self.batch.max(1);
        let Some(work) = timers.due_batch(&self.pool, shard, now, batch.saturating_add(1)).await? else {
            if split { timers.merge_if_empty(&self.pool, shard).await?; }
            return Ok(0);
        };
        let split = split || (work.len() > batch && timers.split(&self.pool, shard).await?);
        let work = &work[..work.len().min(batch)];
        let fired = self.fire_batch(work.to_vec(), split, now).await;
        timers.refresh_summary(&self.pool, shard, None).await?;
        Ok(fired)
    }

    async fn fire_batch(&self, work: Vec<DueWork>, split: bool, now: Millis) -> usize {
        use futures::{StreamExt, stream};

        stream::iter(work.into_iter().map(|work| async move {
            match self.fire_work(&work, split, now).await {
                Ok(fired) => usize::from(fired),
                Err(error) => {
                    tracing::warn!(target: "rtdb_multi::timers", key = %work.marker.key(), code = %error.code,
                        "Could not settle timer work");
                    0
                }
            }
        })).buffer_unordered(4).fold(0, |total, fired| async move { total + fired }).await
    }

    async fn fire_work(&self, work: &DueWork, split: bool, now: Millis) -> Result<bool> {
        let timers = self.registers.timers();
        if split && timers.relocate(work).await? { return Ok(false); }
        if !timers.current(work).await? { return Ok(false); }
        match self.act(&work.marker, now).await {
            Ok(true) => {
                timers.settle(work).await?;
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(error) => {
                tracing::warn!(target: "rtdb_multi::timers", key = %work.marker.key(), code = %error.code,
                    "A timer's act failed; rescheduling");
                if let Some(attempt) = timers.rearm_failed(work, now).await? {
                    record_timer_failure(work.marker.kind, attempt);
                }
                Ok(false)
            }
        }
    }

    /// The head of the database a marker is about; `None` when it has none. Checked ([`checked`]) before the marker
    /// settles on it: an `End` whose certificate is forged would otherwise clear a sweep or `awake` marker unrun, or have
    /// a `dispose` marker dispose its database. A refusal leaves the marker to fire again.
    async fn head(&self, db: Db) -> Result<Option<Head>> {
        let log = self.log.database(db.0);
        match log.head().await {
            Ok(head) => {
                checked(&log, &head.value)?;
                Ok(Some(head.value))
            }
            Err(Refusal::NotFound) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    /// The cell the runner's log is scoped to, as the directory names it: where `terminal/` registers live.
    fn cell(&self) -> rtdb_store::directory::Cell { rtdb_store::directory::Cell::new(self.log.scope.cell.as_str()) }

    /// Fires one marker from this pool and settles it when the act completes.
    /// A failed act leaves the marker eligible for retry.
    pub async fn fire(&self, marker: &DueMarker, now: Millis) -> Result<()> {
        if self.act(marker, now).await? {
            self.registers.timers().clear(marker).await?;
        }
        Ok(())
    }

    async fn act(&self, marker: &DueMarker, now: Millis) -> Result<bool> {
        let subject = || marker.db().ok_or_else(|| {
            rtdb_value::error::Anomaly::incorrect("rtdb.multi/timer", format!("{} names no database", marker.key()))
        });
        match marker.kind {
            DueKind::Awake => {
                let db = subject()?;
                match self.head(db).await? {
                    Some(Head::Hot { .. }) => match self.requests.wake(db, true).await? {
                        // A writer is alive (the old one, which refused the fence, or this or another node after a
                        // failover): cover it again under a new key; this one goes. A second cover is harmless.
                        Outcome::Redirect { .. } | Outcome::Writing { .. } => {
                            let later = awake_marker(&self.pool, db, now, self.awake);
                            self.registers.timers().arm(&later, self.me.node.as_str()).await?;
                        }
                        _ => {}
                    },
                    // Ended: nothing is awake to cover; a drop's `End` gets its disposal backstop. Parked or never
                    // created: nothing to do.
                    head => self.backstop_disposal(db, head.as_ref()).await?,
                }
            }
            DueKind::Unbound | DueKind::Fork => {
                let db = subject()?;
                let name = self.registers.timers().marker_name(marker).await?;
                if marker.kind == DueKind::Fork && name.is_none() {
                    let nonce = fresh_nonce();
                    let witness = self.log.clock.witness(&self.log.scope, nonce).await.map_err(log_error)?;
                    let time = witness.check(&self.log.scope.cell, &nonce, self.log.verifier.as_ref()).map_err(|error| {
                        rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/witness-unchecked",
                            format!("The keepers' time witness for {db}'s fork expiry does not check ({error})"))
                    })?;
                    let deadline = self.registers.timers().marker_deadline(marker).await?;
                    if time.lo.div_euclid(1_000) < deadline { return Ok(false); }
                }
                if matches!(self.requests.end_unbound(db, name).await?, Outcome::Redirect { .. } | Outcome::Elsewhere { .. }) {
                    return Ok(false);
                }
            }
            DueKind::ForkEdge => {
                let child = subject()?;
                let parent = self.registers.timers().marker_name(marker).await?
                    .and_then(|parent| uuid::Uuid::try_parse(&parent).ok()).map(Db)
                    .ok_or_else(|| rtdb_value::error::Anomaly::incorrect("rtdb.multi/timer", format!("{} names no parent", marker.key())))?;
                // Past the bind bound the child is absent or ended, so nothing reads through the edge; or it is
                // bound, and the parent's `Fork` pin keeps its basis, as when a settled fork closes its own edge.
                self.requests.close_fork_edge(parent, child).await?;
            }
            DueKind::ForkStaging => {
                let attempt = self.registers.timers().marker_name(marker).await?
                    .and_then(|name| Uuid::parse_str(&name).ok())
                    .ok_or_else(rtdb_store::directory::registers::fork_staging::staging_pending)?;
                self.requests.collect_fork_staging(subject()?, attempt).await?;
            }
            DueKind::Dispose => {
                let db = subject()?;
                // Disposal cannot be undone: only a checked `End` of a drop disposes, a terminal seal's decision only
                // once its drop moved its terminal register to `Dropped` (`LogEnded::read`). A refused head leaves the
                // marker.
                match self.head(db).await? {
                    Some(head @ Head::End { cause: EndCause::Terminal { .. } | EndCause::Split { .. }, .. }) => {
                        use rtdb_store::directory::log_ended::{LogEnded, NOT_ENDED};
                        match LogEnded::read(self.registers.shared(), &self.cell(), db.0, &head).await {
                            Ok(ended) => if let Some(at) = self.requests.dispose(ended).await? {
                                self.registers.timers().arm(&DueMarker::of_db(self.pool.clone(), at, DueKind::Dispose, db), self.me.node.as_str()).await?;
                            },
                            Err(error) if error.code == NOT_ENDED && self.registers.shared().drops().dropped(&self.pool, db).await?.is_none() => {},
                            Err(error) => return Err(error),
                        }
                    }
                    // Not ended: the drop that armed this before its seal is still running or never sealed. A timer
                    // never seals, and only the writer may end a `Hot` head; a drop that seals arms a marker of its own
                    // after the seal (`CellLifecycle::end`). So this one goes without acting.
                    Some(Head::Hot { .. } | Head::Cold(..)) => {}
                    // A pool move's `End`: the database lives on under the same id in the successor pool, and
                    // disposal is by id in the shared domain, so nothing here is disposed. A declared loss's: its
                    // successor forks from its roots and erasure follows the link; it is not a drop, and a stray
                    // marker settles here once, arming nothing.
                    Some(Head::End { .. }) => {}
                    // No head: nothing a checked `End` backs.
                    None => {}
                }
            }
            // Its root objects are storage's alone, so an idle database is not woken to retire them.
            DueKind::Collect => self.requests.collect(subject()?).await?,
            DueKind::Erasure => {
                let db = subject()?;
                // The erase job: storage only, on this pool node, waking no database.
                self.requests.erase(db).await?;
            }
            // An expired pin is inert: collection treats it as absent once keeper-witnessed time is past its expiry.
            // The timer judges that from a fresh witness, never the node's clock, and never wakes or writes.
            DueKind::PinExpiry => self.fire_pin_expiry(marker, subject()?, now).await?,
            DueKind::Source => {
                let name = self.registers.timers().marker_name(marker).await?;
                let epoch = name.as_deref().and_then(|name| name.strip_prefix(crate::source_watch::EPOCH)?.parse().ok());
                self.requests.source_due(subject()?, epoch).await?;
            }
            // A sweep reaches the writer and runs a reclaim pass there, so the marker settles only once it passed. The
            // woken writer's tick advances a Store closure scan it owes.
            DueKind::Sweep => match self.head(subject()?).await? {
                Some(Head::Hot { .. } | Head::Cold(..)) => {
                    // A remote writer's tick retries an owed destroy by its park or quiet visit at the latest.
                    // If the writer dies first, its successor retries the destroy on open.
                    if let Outcome::Writing { db } = self.requests.wake(subject()?, false).await? {
                        self.requests.reclaim(db).await?;
                    }
                }
                Some(head @ Head::End { .. }) if matches!(&head, Head::End { cause: EndCause::Split { .. }, .. })
                    || matches!(&head, Head::End { cause: EndCause::Terminal { memo, .. }, .. } if !memo.is_empty()) =>
                {
                    let db = subject()?;
                    self.requests.collect(db).await?;
                    self.backstop_disposal(db, Some(&head)).await?;
                }
                // Ended: its disposal timer owns what is left, and the backstop makes sure a drop's has one.
                head => self.backstop_disposal(subject()?, head.as_ref()).await?,
            },
            DueKind::Orphan | DueKind::Fence => self.fire_segment(marker).await?,
            DueKind::Deadline | DueKind::DeadlineEdit | DueKind::DeadlineReceiptExpiry => self.requests.deadline(marker).await?,
            DueKind::RowDeadline => return row_deadlines::fire(&self.registers, &self.log, marker).await,
            DueKind::RetryExpiry => self.requests.expire_retry(marker).await?,
            DueKind::RegisterDisposal => self.requests.dispose_registers(marker).await?,
        }
        Ok(true)
    }

    /// A pin expiry of `db`, judged on keeper-witnessed time alone (IDEAL §0): one write-free witness of the cell's
    /// keepers under a fresh random nonce, checked by `Witnessed::check`. Once its `lo` is past the pin's expiry, one
    /// collection pass for the family, whose collector treats the expired pin as absent; before that, the marker is
    /// re-armed one gap later, the expiry carried in its name. It never wakes the database and never writes, so it
    /// serves a `Hot` head as well as a `Cold` one, with no segment needed. An ended head's disposal timer owns what is
    /// left. A witness that does not check fails the fire, and the marker stays for the next pass.
    async fn fire_pin_expiry(&self, marker: &DueMarker, db: Db, now: Millis) -> Result<()> {
        match self.head(db).await? {
            head @ Some(Head::End { .. }) => return self.backstop_disposal(db, head.as_ref()).await,
            Some(Head::Hot { .. } | Head::Cold(..)) => {}
            None => return Ok(()),
        }
        let timers = self.registers.timers();
        let deadline = timers.marker_deadline(marker).await?;
        let expires = timers.marker_name(marker).await?
            .and_then(|name| name.strip_prefix(PIN_EXPIRES)?.parse().ok()).unwrap_or(deadline);
        let nonce = fresh_nonce();
        let witnessed = self.log.clock.witness(&self.log.scope, nonce).await.map_err(log_error)?;
        let time = witnessed.check(&self.log.scope.cell, &nonce, self.log.verifier.as_ref()).map_err(|error| {
            rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/witness-unchecked",
                format!("The keepers' time witness for {db}'s pin expiry does not check ({error}); the next pass asks again"))
        })?;
        let expires_us = expires.saturating_mul(1_000);
        if time.lo > expires_us {
            return self.requests.collect(db).await;
        }
        // Not yet: due again once the keepers' slowest clock could have closed the gap, a millisecond past it. The next
        // fire judges on a fresh witness all the same, so this only paces it.
        let gap = expires_us.saturating_sub(time.lo).max(0).saturating_add(999) / 1_000 + 1;
        let later = DueMarker::of_db(self.pool.clone(), now.saturating_add(gap), DueKind::PinExpiry, db);
        self.registers.timers().arm_named(&later, self.me.node.as_str(), Some(&format!("{PIN_EXPIRES}{expires}"))).await
    }

    /// The disposal backstop: a checked drop `End` (no successor, no loss) of a database storage has not tombstoned gets
    /// its [`disposal_marker`], create-only, so a repeat arms nothing new. It covers a drop that crashed between its
    /// seal and its marker after a runner cleared the one before it, and any `End` sealed without a marker. A pool
    /// move's or a declared loss's `End`, and a disposed database, arm nothing. While storage cannot answer
    /// ([`super::seam::DISPOSED_UNKNOWN`]), it arms nothing and the marker that fired settles.
    async fn backstop_disposal(&self, db: Db, head: Option<&Head>) -> Result<()> {
        let Some(head @ Head::End { cause: EndCause::Terminal { .. } | EndCause::Split { .. }, .. }) = head else { return Ok(()) };
        match rtdb_store::directory::log_ended::LogEnded::read(self.registers.shared(), &self.cell(), db.0, head).await {
            Ok(_) => {}
            Err(error) if error.code == rtdb_store::directory::log_ended::NOT_ENDED => return Ok(()),
            Err(error) => return Err(error),
        }
        match self.requests.disposed(db).await {
            Ok(true) => Ok(()),
            Ok(false) => self.registers.timers().arm(&disposal_marker(&self.pool, db), self.me.node.as_str()).await,
            Err(error) if error.code == super::seam::DISPOSED_UNKNOWN => {
                tracing::warn!(target: "rtdb_multi::timers", %db, "Storage cannot say whether an ended database is disposed; no backstop marker");
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// A segment timer: fence the segment through the log, addressed by the genesis its members return, then re-read
    /// the head. A head that still names the segment has a writer the keepers found silent (the fence passed) that can
    /// append nothing more: ask a pool node to fail it over, whose open goes through `Won::failover`.
    ///
    /// - `orphan`: a fence refused `NotSilent` means the writer is alive, so the segment is not orphaned: settle.
    /// - `fence` (a declared loss): any refusal retries next pass, until the fence lands.
    async fn fire_segment(&self, marker: &DueMarker) -> Result<()> {
        let id = u128::from_str_radix(marker.subject(), 16).map(SegmentId).map_err(|_| {
            rtdb_value::error::Anomaly::incorrect("rtdb.multi/timer", format!("{} names no segment", marker.key()))
        })?;
        let Some(subject) = self.registers.timers().marker_segment(marker).await? else {
            // Only a marker armed before segment subjects existed has none: nothing addresses its fence.
            tracing::warn!(target: "rtdb_multi::timers", key = %marker.key(), "A segment timer without its subject settles unfenced");
            return Ok(());
        };
        let members = subject_members(marker, &subject)?;
        let segment = match self.log.segments.genesis(id, &members).await {
            Ok(segment) => segment,
            // Dropped: its keepers keep a fenced tombstone, so nothing is left to fence.
            Err(Refusal::NotFound) => return Ok(()),
            Err(error) => return Err(log_error(error)),
        };
        // This node writing the segment is alive: its own key's fence would pass, so never fence it from here.
        if marker.kind == DueKind::Orphan && self.requests.writes(subject.db, segment.genesis.writer) {
            return Ok(());
        }
        // A fence is idempotent: an unknown outcome leaves the marker, which fences again next pass.
        match self.log.maintenance.fence(&segment).await {
            Ok(_) | Err(WriteError::Definite(Refusal::NotFound)) => {}
            Err(WriteError::Definite(Refusal::NotSilent { .. } | Refusal::NotWriter)) if marker.kind == DueKind::Orphan => return Ok(()),
            Err(error) => return Err(write_error(error)),
        }
        if let Some(Head::Hot { segment: named, .. }) = self.head(subject.db).await?
            && named == id
        {
            self.requests.wake(subject.db, true).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::directory::obligations::ObligationSink;
    use rtdb_testkit::memory_store::MemoryStore;

    async fn markers(registers: &Registers, pool: &Pool, db: Db, kind: DueKind) -> Vec<DueMarker> {
        registers.timers().markers_of(pool, &db.to_string()).await.unwrap().into_iter()
            .filter(|marker| marker.kind == kind).collect()
    }

    #[tokio::test]
    async fn the_commit_sink_arms_an_erasure_timer_before_it_returns() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let p = Pool::new("p");
        let db = Db(uuid::Uuid::new_v4());
        let sink = TimerSink::new(registers.clone(), p.clone(), "x");
        let set = rtdb_store::directory::obligations::ObligationSet {
            through: Default::default(),
            obligations: vec![rtdb_store::directory::obligations::Obligation {
                due: rtdb_log::Due::By(rtdb_log::WitnessedDeadline::from_micros(5_000_000)),
                reason: rtdb_store::directory::obligations::ObligationReason::Erase,
            }],
        };
        sink.arm(db.0, &set).await.expect("arm");
        let armed = markers(&registers, &p, db, DueKind::Erasure).await;
        assert_eq!(armed.iter().map(|marker| marker.at).collect::<Vec<_>>(), vec![5_000]);
        sink.arm(db.0, &set).await.expect("arm again");
        assert_eq!(markers(&registers, &p, db, DueKind::Erasure).await.len(), 1);
    }

    #[tokio::test]
    async fn the_commit_sink_arms_a_root_cuts_collection_as_a_collect_timer() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let p = Pool::new("p");
        let db = Db(uuid::Uuid::new_v4());
        let sink = TimerSink::new(registers.clone(), p.clone(), "x");
        let set = rtdb_store::directory::obligations::ObligationSet {
            through: Default::default(),
            obligations: vec![rtdb_store::directory::obligations::Obligation {
                due: rtdb_log::Due::By(rtdb_log::WitnessedDeadline::from_micros(60_000_000)),
                reason: rtdb_store::directory::obligations::ObligationReason::Collect,
            }],
        };
        sink.arm(db.0, &set).await.expect("arm");
        assert_eq!(markers(&registers, &p, db, DueKind::Collect).await.iter().map(|marker| marker.at).collect::<Vec<_>>(), vec![60_000]);
        assert!(markers(&registers, &p, db, DueKind::Erasure).await.is_empty());
    }

    #[tokio::test]
    async fn the_commit_sink_arms_a_failed_custody_group_revocation_as_a_sweep_that_reaches_the_writer() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let p = Pool::new("p");
        let db = Db(uuid::Uuid::new_v4());
        let sink = TimerSink::new(registers.clone(), p.clone(), "x");
        let set = rtdb_store::directory::obligations::ObligationSet {
            through: Default::default(),
            obligations: vec![rtdb_store::directory::obligations::Obligation {
                due: rtdb_log::Due::By(rtdb_log::WitnessedDeadline::from_micros(7_000_000)),
                reason: rtdb_store::directory::obligations::ObligationReason::Revoke,
            }],
        };
        sink.arm(db.0, &set).await.expect("arm");
        assert_eq!(markers(&registers, &p, db, DueKind::Sweep).await.iter().map(|marker| marker.at).collect::<Vec<_>>(), vec![7_000]);
    }
}
