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

use rtdb_store::directory::{Db, Millis, Pool};
use crate::records::DropRecord;
use crate::registers::Registers;
use crate::registers::due::{DueKind, DueMarker, DueShard, DueWork, SegmentSubject, SubjectMember};
use logkeeper_contract::{EndCause, Head, KeeperId, KeyDigest, Member, Refusal, SegmentGenesis, SegmentId, WriteError};
use rtdb_log::{log_error, write_error};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::decide::Outcome;
use super::lifecycle::{CellLifecycle, DueTimers, checked, millis};
use super::seam::{DisposalStorage, ForkStorage, Fut, Owed};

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
                    self.failures.record(work.marker.kind, attempt);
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
                            Err(error) if error.code == NOT_ENDED && self.registers.control_records().dropped(&self.pool, db).await?.is_none() => {},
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

    /// The pool's acts as a fired timer asks them: only an erase job is expected, and any act that would reach the
    /// database fails the test.
    #[derive(Default)]
    struct ErasesOnly { erased: parking_lot::Mutex<Vec<(Db, Millis)>> }

    impl Requests for ErasesOnly {
        fn wake(&self, db: Db, _failover: bool) -> Fut<'_, Outcome> { unreachable!("an erase woke {db}") }
        fn end_unbound(&self, db: Db, _name: Option<String>) -> Fut<'_, Outcome> { unreachable!("{db}") }
        fn dispose(&self, ended: rtdb_store::directory::log_ended::LogEnded) -> Fut<'_, Option<Millis>> { unreachable!("{:?}", ended.db()) }
        fn erase(&self, db: Db) -> Fut<'_, ()> {
            self.erased.lock().push((db, crate::wall_millis(rtdb_testkit::wall().as_ref())));
            Box::pin(async { Ok(()) })
        }
        fn close_fork_edge(&self, parent: Db, _child: Db) -> Fut<'_, ()> { unreachable!("{parent}") }
        fn disposed(&self, db: Db) -> Fut<'_, bool> { unreachable!("{db}") }
        fn collect(&self, db: Db) -> Fut<'_, ()> { unreachable!("{db}") }
        fn reclaim(&self, db: Db) -> Fut<'_, ()> { unreachable!("{db}") }
    }

    fn pool_log() -> rtdb_log::PoolLog {
        use logkeeper_contract::{CellId, NoRoots, NodeId, PoolId, Scope};
        use logkeeper_testkit::MemoryLog;

        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let verifier = world.lock().unwrap().identities();
        let handle = MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots));
        rtdb_log::PoolLog::new(Arc::new(handle), verifier, rtdb_log::CellLimits::TEST_DEFAULT, scope)
    }

    #[test]
    fn owned_timer_shard_fires_rebuilt_and_new_deadlines_between_repairs() {
        use crate::membership::Membership;
        use crate::records::{MemberRecord, MemberRole, PoolSnapshotRecord};
        use rtdb_effects::{WallTime, deterministic::{DeterministicEffects, FaultPlan, Seed}};

        let det = DeterministicEffects::with_epoch(Seed(1), WallTime::from_micros(0), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let store = Arc::new(MemoryStore::default());
            let registers = Registers::new(store.clone());
            let pool = Pool::new("pool");
            let me = crate::rank::uncached("runner");
            let membership = Arc::new(Membership::default());
            let record = MemberRecord {
                node: me.node.clone(),
                zone: "zone".into(),
                role: MemberRole::Node {
                    writer_key: [0xaa; 32],
                    addr: "localhost:1".into(),
                    peer_cache: None,
                    cache: None,
                    schemas: Default::default(),
                    draining: false,
                    utilization: 0.0,
                },
                expires_at_millis: 20_000,
            };
            registers.control_records().put_snapshot(&pool, None, &PoolSnapshotRecord {
                version: 1, updated_at_millis: 0, refresh_by_millis: 20_000, members: vec![record],
            }).await.unwrap();
            membership.refresh_authority(&registers, &pool).await.unwrap();
            let recovered = DueMarker::of_db(pool.clone(), 150, DueKind::Erasure, Db(uuid::Uuid::from_u128(1)));
            let armed = DueMarker::of_db(pool.clone(), 80, DueKind::Erasure, Db(uuid::Uuid::from_u128(2)));
            let cancelled = DueMarker::of_db(pool.clone(), 90, DueKind::Erasure, Db(uuid::Uuid::from_u128(3)));
            let writer = Registers::new(store);
            let timers = writer.timers();
            timers.arm(&recovered, "writer").await.unwrap();
            let requests = Arc::new(ErasesOnly::default());
            let runner = DueTimers {
                registers: registers.clone(), pool: pool.clone(), me, log: pool_log(),
                requests: requests.clone(), awake: Duration::from_secs(300), batch: 64, failures: Arc::default(),
            };
            let monotonic = Arc::clone(effects.monotonic());
            let wall = Arc::clone(effects.wall());
            let worker = tokio::spawn(async move { runner.own_shards(Duration::from_secs(5), monotonic, wall, &membership).await });
            effects.monotonic().sleep(Duration::from_millis(1)).await;
            effects.monotonic().yield_now().await;

            let mut relay = writer.timer_notices().outbound().unwrap();
            timers.arm(&armed, "writer").await.unwrap();
            timers.arm(&cancelled, "writer").await.unwrap();
            timers.clear(&cancelled).await.unwrap();
            for _ in 0..3 {
                let (work, armed) = relay.try_recv().unwrap();
                registers.receive_timer_notice(&pool, &work.key(), armed).unwrap();
            }
            effects.monotonic().sleep(Duration::from_millis(78)).await;
            assert!(requests.erased.lock().is_empty());
            effects.monotonic().sleep(Duration::from_millis(1)).await;
            effects.monotonic().yield_now().await;
            assert_eq!(requests.erased.lock().iter().map(|(db, _)| Some(*db)).collect::<Vec<_>>(), [armed.db()]);
            effects.monotonic().sleep(Duration::from_millis(70)).await;
            effects.monotonic().yield_now().await;
            assert_eq!(requests.erased.lock().iter().map(|(db, _)| Some(*db)).collect::<Vec<_>>(), [armed.db(), recovered.db()]);
            worker.abort();
        });
    }

    #[tokio::test]
    async fn backlog_splits_a_shard_and_transfers_due_invitations() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let db = Db(uuid::Uuid::from_u128(7));
        let first = DueMarker::of_db(pool.clone(), 20, DueKind::Erasure, db);
        let shard = first.prefix();
        let second = (21..).map(|at| DueMarker { at, ..first.clone() }).find(|marker| marker.prefix() == shard).unwrap();
        let timers = registers.timers();
        timers.arm(&first, "writer").await.unwrap();
        timers.arm(&second, "writer").await.unwrap();
        let runner = DueTimers {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::new(ErasesOnly::default()), awake: Duration::from_secs(300), batch: 1, failures: Arc::default(),
        };
        runner.pass_prefix(shard.clone(), second.at).await.unwrap();
        runner.pass_prefix(shard.clone(), second.at).await.unwrap();
        assert!(timers.due(&pool, &shard, Millis::MAX, 10).await.unwrap().is_empty());
        let shards = timers.shards(&pool).await.unwrap();
        assert!(shards.contains(&(shard.clone(), true)));
        let mut relocated = Vec::new();
        for (child, _) in shards.into_iter().filter(|(candidate, _)| *candidate != shard && candidate.as_str().starts_with(shard.as_str())) {
            relocated.extend(timers.due(&pool, &child, Millis::MAX, 10).await.unwrap().into_iter().map(|work| work.marker));
        }
        relocated.sort();
        assert_eq!(relocated, [first, second]);
    }

    #[tokio::test]
    async fn concurrent_fires_back_off_a_failure_and_settle_other_work_in_the_shard() {
        use rtdb_store::directory::log_ended::LogEnded;

        struct FailsOnce {
            failure: Db,
            first: std::sync::atomic::AtomicBool,
            rendezvous: tokio::sync::Barrier,
            inner: ErasesOnly,
        }
        impl Requests for FailsOnce {
            fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome> { self.inner.wake(db, failover) }
            fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome> { self.inner.end_unbound(db, name) }
            fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> { self.inner.dispose(ended) }
            fn erase(&self, db: Db) -> Fut<'_, ()> {
                Box::pin(async move {
                    if db == self.failure && !self.first.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        self.rendezvous.wait().await;
                        return Err(rtdb_value::error::Anomaly::fault("rtdb.test/erase", "The first erase failed"));
                    }
                    if db != self.failure { self.rendezvous.wait().await; }
                    self.inner.erase(db).await
                })
            }
            fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> { self.inner.close_fork_edge(parent, child) }
            fn disposed(&self, db: Db) -> Fut<'_, bool> { self.inner.disposed(db) }
            fn collect(&self, db: Db) -> Fut<'_, ()> { self.inner.collect(db) }
            fn reclaim(&self, db: Db) -> Fut<'_, ()> { self.inner.reclaim(db) }
        }
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let db = Db(uuid::Uuid::from_u128(8));
        let due = crate::wall_millis(rtdb_testkit::wall().as_ref());
        let marker = DueMarker::of_db(pool.clone(), due, DueKind::Erasure, db);
        let prefix = marker.prefix();
        let other = (10..).map(|id| Db(uuid::Uuid::from_u128(id)))
            .map(|db| DueMarker::of_db(pool.clone(), due, DueKind::Erasure, db))
            .find(|other| other.prefix() == prefix).unwrap();
        let timers = registers.timers();
        timers.arm(&marker, "writer").await.unwrap();
        timers.arm(&other, "writer").await.unwrap();
        let requests = Arc::new(FailsOnce {
            failure: db, first: Default::default(), rendezvous: tokio::sync::Barrier::new(2), inner: Default::default(),
        });
        let runner = DueTimers {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64, failures: Arc::default(),
        };
        let fired = tokio::time::timeout(Duration::from_secs(2), runner.pass_prefix(prefix.clone(), due)).await.unwrap().unwrap();
        assert_eq!(fired, 1);
        assert!(timers.markers_of(&pool, &other.id).await.unwrap().is_empty());
        assert!(!timers.armed(&marker).await.unwrap());
        let retry = timers.markers_of(&pool, &marker.id).await.unwrap().pop().unwrap();
        assert_eq!(retry.at, due + 1_000);
        assert_eq!(timers.marker_deadline(&retry).await.unwrap(), due);
        assert_eq!(runner.pass_prefix(retry.prefix(), retry.at - 1).await.unwrap(), 0);
        assert_eq!(runner.pass_prefix(retry.prefix(), retry.at).await.unwrap(), 1);
        assert_eq!(requests.inner.erased.lock().len(), 2);
    }

    #[tokio::test]
    async fn an_erase_pass_failing_within_the_margin_keeps_its_marker_armed_and_fires_again() {
        use rtdb_store::directory::log_ended::LogEnded;
        use rtdb_store::directory::obligations::{Obligation, ObligationReason, ObligationSet};

        #[derive(Default)]
        struct AlwaysUnfinished { inner: ErasesOnly }
        impl Requests for AlwaysUnfinished {
            fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome> { self.inner.wake(db, failover) }
            fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome> { self.inner.end_unbound(db, name) }
            fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> { self.inner.dispose(ended) }
            fn erase(&self, db: Db) -> Fut<'_, ()> {
                self.inner.erased.lock().push((db, crate::wall_millis(rtdb_testkit::wall().as_ref())));
                Box::pin(async { Err(rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Busy,
                    "rtdb.multi/erase-audit-unfinished", "a pass within the margin, its incident raised")) })
            }
            fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> { self.inner.close_fork_edge(parent, child) }
            fn disposed(&self, db: Db) -> Fut<'_, bool> { self.inner.disposed(db) }
            fn collect(&self, db: Db) -> Fut<'_, ()> { self.inner.collect(db) }
            fn reclaim(&self, db: Db) -> Fut<'_, ()> { self.inner.reclaim(db) }
        }
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let db = Db(uuid::Uuid::from_u128(9));
        let due = crate::wall_millis(rtdb_testkit::wall().as_ref());
        let set = ObligationSet {
            through: 3,
            obligations: vec![Obligation {
                due: rtdb_log::Due::By(rtdb_log::WitnessedDeadline::from_micros(due * 1_000)),
                reason: ObligationReason::Erase,
            }],
        };
        TimerSink::new(registers.clone(), pool.clone(), "writer").arm(db.0, &set).await.expect("armed with the erase");
        let requests = Arc::new(AlwaysUnfinished::default());
        let runner = DueTimers {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64, failures: Arc::default(),
        };
        for (pass, now) in [due, due + 5_000, due + 10_000].into_iter().enumerate() {
            let marker = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap()
                .into_iter().find(|marker| marker.kind == DueKind::Erasure).unwrap();
            assert_eq!(runner.pass_prefix(marker.prefix(), now).await.unwrap(), 0, "the failing pass settles nothing");
            let armed = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
            assert!(armed.iter().any(|marker| marker.kind == DueKind::Erasure), "the marker stays armed after pass {pass}");
            assert_eq!(requests.inner.erased.lock().len(), pass + 1, "and fires again on each timer pass");
        }
    }

    #[tokio::test]
    async fn a_deferred_disposal_fires_again_thirty_seconds_on_and_proceeds_once_the_destroy_is_discharged() {
        use logkeeper_contract::Heads;
        use rtdb_store::directory::log_ended::LogEnded;
        use rtdb_testkit::cell::{FakeStorage, SharedLog, key, node, pool as test_pool, registers as test_registers};
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Default)]
        struct DisposesOnceDischarged { discharged: AtomicBool, disposed: parking_lot::Mutex<Vec<Db>>, inner: ErasesOnly }
        impl Requests for DisposesOnceDischarged {
            fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome> { self.inner.wake(db, failover) }
            fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome> { self.inner.end_unbound(db, name) }
            fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> {
                use rtdb_writer::domain::DisposalStep;

                let step = if self.discharged.load(Ordering::SeqCst) {
                    self.disposed.lock().push(Db(ended.db()));
                    DisposalStep::Gone
                } else {
                    DisposalStep::Deferred
                };
                let retry = crate::agent::disposal::disposal_retry(step, crate::wall_millis(rtdb_testkit::wall().as_ref()));
                Box::pin(async move { Ok(retry) })
            }
            fn erase(&self, db: Db) -> Fut<'_, ()> { self.inner.erase(db) }
            fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> { self.inner.close_fork_edge(parent, child) }
            fn disposed(&self, db: Db) -> Fut<'_, bool> { self.inner.disposed(db) }
            fn collect(&self, db: Db) -> Fut<'_, ()> { self.inner.collect(db) }
            fn reclaim(&self, db: Db) -> Fut<'_, ()> { self.inner.reclaim(db) }
        }

        let registers = test_registers();
        let storage = Arc::new(FakeStorage::default());
        let p = test_pool("p");
        let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
        let db = Db(uuid::Uuid::new_v4());
        x.log.heads.birth(&x.db(db).db, logkeeper_contract::Birth::empty(x.db(db).db.db, bytes::Bytes::from_static(b"empty"))).await.expect("head");
        x.lifecycle.end_unbound(db, None).await.expect("a create abandoned before its name bound ends its head");
        let record = registers.control_records().dropped(&p, db).await.unwrap().expect("the drop recorded its deadline");
        let expiry = crate::timers::drop_expiry_marker(&p, db, &record);
        let dispose = |registers: &Registers| {
            let (registers, p) = (registers.clone(), p.clone());
            async move {
                registers.timers().markers_of(&p, &db.to_string()).await.unwrap().into_iter()
                    .filter(|marker| marker.kind == DueKind::Dispose).collect::<Vec<_>>()
            }
        };
        let armed = dispose(&registers).await;
        assert_eq!(armed, vec![crate::timers::disposal_marker(&p, db), expiry.clone()], "the End armed its immediate and expiry disposal markers");
        let requests = Arc::new(DisposesOnceDischarged::default());
        let runner = DueTimers {
            registers: registers.clone(), pool: p.clone(), me: crate::rank::uncached("x"), log: x.log.clone(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64, failures: Arc::default(),
        };
        let prefix = armed[0].prefix();

        let first = crate::wall_millis(rtdb_testkit::wall().as_ref());
        assert_eq!(runner.pass_prefix(prefix.clone(), first).await.unwrap(), 1, "the deferral settles the marker that fired");
        let retry = dispose(&registers).await;
        assert_eq!(retry.len(), 2, "and arms the next one beside the expiry marker");
        assert!((first + crate::agent::disposal::DISPOSAL_RETRY_MS..=crate::wall_millis(rtdb_testkit::wall().as_ref()) + crate::agent::disposal::DISPOSAL_RETRY_MS).contains(&retry[0].at),
            "thirty seconds on: {} after {first}", retry[0].at);
        assert_eq!(retry[1], expiry);
        assert_eq!(runner.pass_prefix(retry[0].prefix(), retry[0].at - 1).await.unwrap(), 0, "not before then");

        requests.discharged.store(true, Ordering::SeqCst);
        assert_eq!(runner.pass_prefix(retry[0].prefix(), retry[0].at).await.unwrap(), 1, "it fires again then");
        assert_eq!(*requests.disposed.lock(), vec![db], "and, the destroy discharged, the disposal goes ahead");
        assert_eq!(dispose(&registers).await, vec![expiry], "with only the drop-expiry marker left");
    }
}
