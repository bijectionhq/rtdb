//! Node-side [`DueExecutor`] bridging [`DueRunner`](rtdb_cell_due::due_runner::DueRunner) to [`LifecycleActs`],
//! [`PoolLog`], [`DueStore`], and node-level
//! pool maintenance work (Pass C §1.5, §3.3, T11, T11a, T34, X7-r', X12, Amendment 7).

use rtdb_value::coord::HOME_OWNER;
use std::sync::Arc;

use async_trait::async_trait;
use logkeeper_contract::{Head, Refusal, Versioned};
use bijection_effects::WallClock;
use rtdb_log::{KeeperTime, PoolLog, log_error};
use rtdb_log::ended::{HeadEnd, LogEnded};
use rtdb_store::fork_upload::staging::{ForkStagingPhase, staging_pending};
use rtdb_store::register::{Cell, Db, Millis, Pool};
use rtdb_value::error::{Anomaly, BusyKind, Code, ConflictKind, IncorrectKind, Kind, Result};
use uuid::Uuid;

use rtdb_cell_due::due_runner::{
    DueExecutor, DuePlace, Disposal, FireOutcome, MaintenanceWork, HeadFireState,
    row_deadlines,
};
use crate::disposal::DisposalRunner;
use crate::databases::WriterDatabases;
use rtdb_writer::reclaim::DomainReclaim as _;
use rtdb_cell_membership::outcome::Outcome;
use crate::decide::Place;
use rtdb_cell_due::due::{AfterErase, AppDue, DuePurpose, HoldFenceClose, ScopeJobDue};
use rtdb_row_deadlines::EventTimer;
use rtdb_cell_due::database_dues::DatabaseDue;
use rtdb_cell_due::due_queue::{DueKind, DueMarker};
use rtdb_cell_membership::dispatch::DispatchBudget;
use crate::lifecycle::awaited_births::AwaitedBirths;
use crate::lifecycle::acts::{DropEvidence, ImportEnd, LifecycleActs, UnboundEnd, WakeBasis};
use crate::lifecycle::{desk::ActDispatcher, family::Families};
use rtdb_cell_membership::membership::{HotWriter, Membership, NamedWriter};
use crate::seat::SeatKind;
use rtdb_cell_due::due_store::DueStore;
use crate::peer::HoldCloseOutcome;
use rtdb_cell_records::standing::{Service, Standing, SuspensionId, TerminalDecision};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_due_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_dues_step;
mod segment_fence;
use drop_due_step::{DropDue, drop_due};
use node_dues_step::{
    DestroyLateAction, HeadStateDecision, MaintenanceAction, PinExpiryAction, PlaceKind,
    RowExpiryAction, StandingKind,
};
use segment_fence::{ConfirmedSegmentFence, certified_predecessor};

/// What an operator does about a restore that [`rtdb_writer::errors::RESTORE_EVIDENCE`] holds.
const RESTORE_EVIDENCE_ADVICE: &str = ". The receipt, the record and the head of the restore do not fit together, or an erase ledger \
    answers too little. Bring the ledgers back, or put the exact bytes of the changed object back. A Drop is refused while the receipt \
    can be read, so the data stays. Keep its head, its objects and the disks of its keepers";

/// What an operator can do about the failure of a restore's due, where that is known.
fn restore_advice(error: &Anomaly) -> &'static str {
    if error.code == rtdb_writer::errors::RESTORE_EVIDENCE { RESTORE_EVIDENCE_ADVICE } else { "" }
}

/// Failures of the due of a restore, counted from [`RESTORE_UNFINISHED_AFTER`] on. The restore hides the head, so its
/// database does not open. The due comes again within a minute or so, and each failure counts once.
pub const RESTORE_UNFINISHED_TOTAL: &str = "rtdb_restore_unfinished_total";

/// Failures of the due of a Drop that was judged and did not end its database, counted from [`DROP_UNFINISHED_AFTER`] on.
/// The database stays stopped. The due comes again within a minute or so, and each failure counts once.
pub const DROP_UNFINISHED_TOTAL: &str = "rtdb_drop_unfinished_total";

/// Hourly looks at a suspended database whose suspension stands for longer than its history window. Its fence holds the history
/// from there on, for as long as the suspension stands.
pub const SUSPENSION_OUTLASTS_WINDOW_TOTAL: &str = "rtdb_suspension_outlasts_window_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 3] = [
    (RESTORE_UNFINISHED_TOTAL, rtdb_log::errors::REFUSED_BUSY), (DROP_UNFINISHED_TOTAL, rtdb_writer::errors::SUSPENDED),
    (SUSPENSION_OUTLASTS_WINDOW_TOTAL, rtdb_writer::errors::SUSPENDED),
];

/// How long the due of a restore fails before an operator is told.
const RESTORE_UNFINISHED_AFTER: Millis = 3_600_000;

/// How long a due finds a Drop unended before an operator is told, or before the due lets a database go that no Drop stops.
/// No call works on a Drop for so long.
const DROP_UNFINISHED_AFTER: Millis = 1_800_000;
/// The time between two reminders that an erase waits for a lost region alone.
const LOST_REGION_REMINDER_MICROS: i64 = 24 * 60 * 60 * 1_000_000;

/// How often the maintenance pass of a suspended database looks for an erase that needs its writer, as often as the issuer's
/// follow-up reviews it, and whether the suspension outlasts the history window. A suspension and each park under it arm the pass.
const SUSPENDED_PASS_EVERY: Millis = 3_600_000;

/// What the due of a Drop does with a head that no Drop has ended.
#[derive(Debug, PartialEq, Eq)]
enum Unended<'a> {
    /// The Drop can be under way.
    Wait,
    /// The Drop was judged and stopped. Its suspension stands, and only a repeat or an operator ends it.
    Left(&'a SuspensionId),
    /// The Drop was refused, or an operator lifted its suspension. The database owes no disposal.
    Refused,
}

/// [`drop_due`] over a head as its standing records it.
fn unended(standing: &Standing, waited: Millis) -> Unended<'_> {
    let judged = match standing {
        Standing::Live { service: Service::Suspended { identity, relied_on: true, .. }, .. } => Some(identity),
        _ => None,
    };
    match drop_due(waited >= DROP_UNFINISHED_AFTER, standing.is_quarantined(), judged.is_some()) {
        DropDue::Wait => Unended::Wait,
        DropDue::Left => judged.map_or(Unended::Wait, Unended::Left),
        DropDue::Refused => Unended::Refused,
    }
}

/// Whether a suspension that began at `began` has stood for longer than `window` by `now`.
fn outlasts(began: Millis, now: Millis, window: std::time::Duration) -> bool {
    let window_ms = i64::try_from(window.as_millis());
    node_dues_step::suspension_elapsed_outlasts(
        now.saturating_sub(began),
        window_ms.is_ok(),
        window_ms.unwrap_or(0),
    )
}

/// Narrow passive port for pool-level storage, disposal and reclaim work invoked
/// by [`NodeDueExecutor`].
#[async_trait]
pub trait PoolDueWork: Send + Sync {
    /// Pool-level erase job (`Collector::run_erasures`), waking no database.
    /// `false` where an erase still waits for the next root of the database, so that the job has to come back.
    async fn erase(&self, db: Db) -> Result<bool>;
    /// Resume one archived cut without waking a writer.
    async fn resume_archive(&self, issuer: Db, position: u64, turn: u64) -> Result<rtdb_erasure::ArchiveVisit>;
    /// Pool-level file collection pass, driving any writer work an explicit history raise still owes.
    async fn collect(&self, db: Db) -> Result<rtdb_erasure::Collected>;
    /// Pool-level disposal of a checked dropped `End` head. Returns `Some(next_at_ms)` if work remains.
    async fn dispose(&self, ended: LogEnded) -> Result<Option<Millis>>;
    /// Executes the pass at the current writer on behalf of the durable due claim.
    async fn maintain(&self, db: Db, work: &MaintenanceWork) -> Result<FireOutcome>;
    /// Wakes the suspended `db` for the erases alone that its writer is due for, and parks it again. The pool of an issuer
    /// that sits elsewhere can only ask for a maintenance pass, and this is all of it that a suspended database takes.
    async fn wake_suspended_for_erases(&self, db: Db) -> Result<()>;
    /// The history window of the parked `db`, read from its root. `None` while it has a writer.
    async fn parked_window(&self, db: Db) -> Result<Option<std::time::Duration>>;
    /// Wakes the suspended `db` for its unfinished erases alone, with the held copies whose erase never closed, and parks it
    /// again. False while one is left, or while the database is still being suspended: its writer has not parked.
    async fn wake_suspended_for_held_copies(&self, db: Db) -> Result<bool>;
    /// Closes an abandoned fork edge `parent -> child` from the parent's lineage manifest alone.
    async fn close_fork_edge(&self, parent: Db, child: Db) -> Result<()>;
    /// Closes `parent -> child` only if the open edge still belongs to `attempt`, once its birth is settled at the witnessed
    /// lower bound `lower`. Answers whether the attempt has no edge left.
    async fn close_fork_edge_attempt(
        &self, parent: Db, child: Db, attempt: Uuid, lower: rtdb_value::lapse::WitnessedLower,
    ) -> Result<bool>;
    /// Removes what a birth attempt wrote for `db` after its disposal finished. Does nothing for any other database.
    /// Answers false while the disposal is under way, which reads both records and then can no longer remove them.
    async fn withdraw_late_birth(&self, db: Db) -> Result<bool>;
    /// Until when the family of `db` can be imported, for a `db` that recorded its birth as an import from a lost region and
    /// was never admitted to disposal. `None` for any other database.
    async fn import_window(&self, db: Db) -> Result<Option<rtdb_reclaim::ImportWindow>>;
    /// Drains and settles an abandoned fork staging attempt (T9a). Returns [`FireOutcome::NotYet`]
    /// when logical closure completed while unfenced provider handles still retain durable physical
    /// reclamation obligations, or [`FireOutcome::Done`] once the attempt is physically settled.
    async fn collect_fork_staging(&self, child: Db, attempt: Uuid) -> Result<FireOutcome>;
    /// Converts the exact superseded event if this keyed wake belongs to an older layout.
    async fn convert_wakeup_due(&self, db: Db, due: &EventTimer) -> Result<bool>;
    /// Visits one bounded page of superseded, fired-pending invitations from durable custody.
    async fn convert_wakeup_firings(
        &self, db: Db, enrollment: Uuid, generation: rtdb_value::coord::Version,
    ) -> Result<FireOutcome>;

    /// Whether the follow-up `after` of an erase of `issuer` is still owed by its owner, read from the erase's ledger
    /// entry and progress records alone, waking no database (SHARD-v2 R52, R53): `false` once the owner's witness is
    /// recorded, so a due fired again does nothing. Refused retryably while the erase has not reached what it waits on.
    async fn after_erase_owed(&self, issuer: Db, after: &AfterErase) -> Result<bool>;
    /// Runs the follow-up `after` of an erase of `issuer` on the writer of `issuer` this node holds, and records what it
    /// witnessed among the erase's progress records (SHARD-v2 R52, R53). Refused retryably where no writer is held here,
    /// and while the owner's witness is not recorded. Route a remote owner through its current seat.
    async fn after_erase(&self, issuer: Db, after: &AfterErase) -> Result<()>;
    /// Reviews whether `member`'s log frames at or before the erase at `position` of `issuer`, and its stored images and
    /// uploads from before it, are destroyed, and near the erase's deadline drives the drops and collection still owed.
    /// `Done` only once the erase records the destruction of both.
    async fn destroy_frames(&self, issuer: Db, position: u64, member: Db) -> Result<FireOutcome>;
    /// Witnessed lower bound for judging when the next scope visit is due.
    async fn hold_close_now(&self, issuer: Db) -> Result<rtdb_value::timestamp::Timestamp>;
    /// Closes the issuer's legal-hold fences at its currently held writer.
    async fn hold_fence_close(&self, issuer: HoldFenceClose) -> Result<HoldCloseOutcome>;
    /// Runs an application-contributed [`AppDue`] entry.
    async fn run_app_due(&self, db: Db, app: &AppDue) -> Result<FireOutcome>;
    /// Gives the writer of `db` that a due seated here its serving region, or parks it where none can serve.
    async fn serve_woken(&self, db: Db);
}

/// What the awake timer does with a `Open` head.
#[derive(Debug, PartialEq, Eq)]
enum AwakeAct {
    /// Ask the live writer for what the due was armed for.
    Ask,
    /// Wake under this basis.
    Wake(WakeBasis),
    /// Seat over the exact `Open` revision whose segment a certified quorum fence confirmed.
    Recover(ConfirmedSegmentFence),
}

/// What the exact standing read of another node's bound writer settles before any quorum-fence round.
#[derive(Debug, PartialEq, Eq)]
enum AwakeStanding {
    /// The standing alone decides: a writer live at read start is asked, and a settled absence fences.
    Act(AwakeAct),
    /// Neither live nor settled absent: only a certified quorum fence of the head's own segment recovers it.
    ProveFence,
}

/// The awake step the exact standing of the head's bound writer decides. A writer whose own advertisement lease was
/// live at read start is asked to end the wait itself, without any quorum round. A settled absence fences over the exact
/// predecessor it names. Anything else leaves recovery to a certified quorum fence.
fn awake_standing(standing: NamedWriter) -> AwakeStanding {
    match standing {
        NamedWriter::Live => AwakeStanding::Act(AwakeAct::Ask),
        NamedWriter::Absent(absence) => {
            absence.trace_nomination();
            AwakeStanding::Act(AwakeAct::Wake(WakeBasis::Absent(absence)))
        }
        NamedWriter::Unknown => AwakeStanding::ProveFence,
    }
}

/// What the wake of an awake due leaves to do. `None`: this node writes the database now, and its writer is asked like a
/// live one. A redirect ends nothing, because the writer that it names did nothing for the due.
fn woken(outcome: Outcome) -> Option<FireOutcome> {
    match outcome {
        Outcome::Writing { .. } | Outcome::Created { .. } => None,
        Outcome::Redirect { .. } => Some(FireOutcome::NotYet),
        Outcome::Done => Some(FireOutcome::Done),
        Outcome::Gone | Outcome::Elsewhere { .. } => Some(FireOutcome::Superseded),
    }
}

/// The pool `member` is placed in, or the one that holds its head where it has no route, when that is not `here`.
async fn member_pool(registers: &DueStore, cell: &Cell, here: &Pool, member: Db) -> Result<Option<Pool>> {
    Ok(registers.placed_pool(cell, member).await?.filter(|pool| pool != here))
}

/// Arms the passes that retry `member`'s drops, and that flush and drop at its writer wherever it is seated, in the pool
/// that holds `member`, or in `here` where nothing says which. Both are keyed by `member`, so they follow it if it moves.
/// `asker` is the database whose work this is: `member` itself or a relative that `here` holds.
async fn arm_member_drops(registers: &DueStore, cell: &Cell, here: &Pool, member: Db, asker: Db, kinds: &[DueKind]) -> Result<()> {
    let dues: Vec<_> = kinds.iter()
        .map(|&kind| DatabaseDue::new(DueMarker::of_db(here.clone(), 0, kind, member), "erase-frames")).collect();
    registers.arm_database_dues(cell, asker, Some(here), &dues).await.map(drop)
}

pub(crate) async fn restore_segment_collections(
    records: &rtdb_reclaim_ledger::collection::CollectionRecords<'_>,
    registers: &DueStore, cell: &Cell, pool: &Pool,
) -> Result<()> {
    use rtdb_cell_due::due_runner::BUCKET_REVIEW_EVERY;
    let timers = registers.timers();
    let pass = timers.collection_pass(pool).await?;
    let listed = tokio::time::timeout(BUCKET_REVIEW_EVERY, records.segment_lease_page(pass.after())).await
        .unwrap_or_else(|_| Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "Segment demand listing timed out")));
    let (databases, next) = match listed {
        Ok(page) => page,
        Err(error) => return timers.finish_collection_pass(pass, Err(error)).await,
    };
    futures::future::join_all(databases.into_iter().map(|database| async move {
        let db = match database {
            Ok(database) => Db(database),
            Err(error) => {
                tracing::warn!(code = %error.code, "Invalid segment demand name");
                return;
            }
        };
        let restore = async {
            if !records.segment_collection_due(db.0).await?
                || member_pool(registers, cell, pool, db).await?.is_some()
            {
                return Ok(());
            }
            arm_member_drops(registers, cell, pool, db, db, &[DueKind::Collect]).await
        };
        // Cleanup is fenced by both tags. Fire checks its own current claim.
        match tokio::time::timeout(BUCKET_REVIEW_EVERY, restore).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%db, code = %error.code, "Could not restore segment collection"),
            Err(_) => tracing::warn!(%db, "Segment collection nomination timed out"),
        }
    })).await;
    timers.finish_collection_pass(pass, Ok(next)).await
}

/// Production [`PoolDueWork`] wired over node storage, [`DisposalRunner`], [`PoolLog`], and [`LifecycleActs`].
pub struct NodePoolDueWork {
    cell: Cell,
    pool: Pool,
    registers: DueStore,
    log: PoolLog,
    databases: Arc<dyn WriterDatabases>,
    disposal: DisposalRunner,
    acts: Arc<LifecycleActs>,
    family_peers: Option<Arc<crate::agent::mover::Mover>>,
    /// The members that a review on this node is waking. A second review of one waits, and then reads what the wake left.
    waking: parking_lot::Mutex<std::collections::HashMap<Uuid, std::sync::Weak<tokio::sync::Mutex<()>>>>,
}

/// A turn of [`NodePoolDueWork::wake_turn`]. The limit on a due's wait for its database covers this one too.
async fn had_turn(turn: &tokio::sync::Mutex<()>) -> tokio::sync::MutexGuard<'_, ()> {
    let wait = rtdb_effects::act::waits_for_turn();
    let had = turn.lock().await;
    wait.taken();
    had
}

impl NodePoolDueWork {
    fn wake_turn(&self, member: Db) -> Arc<tokio::sync::Mutex<()>> {
        let mut waking = self.waking.lock();
        waking.retain(|_, turn| turn.strong_count() > 0);
        if let Some(turn) = waking.get(&member.0).and_then(std::sync::Weak::upgrade) { return turn; }
        let turn = Arc::new(tokio::sync::Mutex::new(()));
        waking.insert(member.0, Arc::downgrade(&turn));
        turn
    }

    async fn drive_local_head_drops(
        &self, issuer: Db, member: Db, collector: &rtdb_erasure::Collector, erase: Option<u64>,
        held_back: Result<()>,
    ) -> Result<()> {
        let head = match self.log.database(member.0).head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return held_back,
            Err(error) => return Err(log_error(error)),
        };
        let writer_helps = async || -> Result<bool> {
            let Some(position) = erase else { return Ok(true) };
            Ok(collector.awaits_writer(issuer.0, position, member.0).await?
                || collector.owes_puncture_record(issuer.0, position, member.0).await?)
        };
        match (&head.value, &self.family_peers) {
            (Head::Sealed { .. }, Some(mover)) => self.wake_parked(mover, member, writer_helps()).await?,
            (Head::Open { .. }, _) => arm_member_drops(&self.registers, &self.cell, &self.pool, member, issuer, &[DueKind::Maintenance]).await?,
            _ => {}
        }
        held_back
    }

    /// Retries `member`'s admitted segment drops, and parks a cold member again so that its last segment is covered and
    /// dropped. A hot member's current writer flushes and drops what it already rolled. Nothing rolls it early, so its
    /// lease and sessions stand, and the open segment leaves at its own roll within a segment's lifetime.
    /// `erase` is the position of the one erase of `issuer` to look for: once the collection ran, no writer is set to
    /// work where the member's newest root shows it already. Without one the writer is driven whatever holds the member.
    /// A member placed in another pool is driven there: the obligations follow it, and the issuer's next review reads
    /// the journal they leave. An ended member is driven in the pool that holds its head.
    async fn drive_frame_drops(
        &self, issuer: Db, member: Db, collector: &rtdb_erasure::Collector, erase: Option<u64>,
    ) -> Result<()> {
        if member_pool(&self.registers, &self.cell, &self.pool, member).await?.is_some() {
            let helps = match erase {
                None => true,
                Some(position) => collector.awaits_writer(issuer.0, position, member.0).await?
                    || collector.owes_puncture_record(issuer.0, position, member.0).await?,
            };
            let kinds: &[DueKind] = if helps { &[DueKind::Collect, DueKind::Maintenance] } else { &[DueKind::Collect] };
            return arm_member_drops(&self.registers, &self.cell, &self.pool, member, issuer, kinds).await;
        }
        // A restore that was not finished hides the head from the reads below.
        self.acts.settle_hidden_restore(member).await?;
        // A recovery point that misses an object holds back the collection. The writer's own work does not wait for it.
        let held_back = match self.collect(member).await {
            Ok(_) => Ok(()),
            Err(error) if error.code == rtdb_erasure::errors::RECOVERY_POINT_INCOMPLETE => Err(error),
            Err(error) => return Err(error),
        };
        self.drive_local_head_drops(issuer, member, collector, erase, held_back).await
    }

    /// Wakes the parked `member` for its erases and parks it again, unless `writer_helps` denies it. That is asked once no
    /// other review here is waking the member, so that it sees what such a wake left.
    async fn wake_parked(
        &self, mover: &crate::agent::mover::Mover, member: Db, writer_helps: impl Future<Output = Result<bool>> + Send,
    ) -> Result<()> {
        let turn = self.wake_turn(member);
        let _turn = had_turn(&turn).await;
        if !writer_helps.await? { return Ok(()); }
        mover.prune_parked_history(member).await
    }

    /// Passes `done` on. Where the newest root of a relative of `db` does not open, it first arms the collection of each such
    /// relative, which replaces the root: nothing else visits a quiet one. This pool holds `asker`.
    async fn arming_damaged<T>(&self, asker: Db, db: Db, done: Result<T>) -> Result<T> {
        let damaged = matches!(&done, Err(error) if error.code == rtdb_erasure::errors::ROOT_DAMAGED);
        if damaged && let Err(error) = self.arm_damaged(asker, db).await {
            tracing::warn!(%db, code = %error.code.name, "The collection of a database with a damaged root was not armed; the next pass retries it");
        }
        done
    }

    async fn arm_damaged(&self, asker: Db, db: Db) -> Result<()> {
        for member in self.databases.collection().damaged_members(self.databases.opener(), db.0).await? {
            arm_member_drops(&self.registers, &self.cell, &self.pool, Db(member), asker, &[DueKind::Collect]).await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        wall: Arc<dyn WallClock>,
        cell: Cell,
        pool: Pool,
        registers: DueStore,
        log: PoolLog,
        databases: Arc<dyn WriterDatabases>,
        acts: Arc<LifecycleActs>,
    ) -> Self {
        let disposal = DisposalRunner::new(
            wall,
            cell.clone(),
            pool.clone(),
            registers.clone(),
            log.clone(),
            Arc::clone(&databases),
        );
        Self { cell, pool, registers, log, databases, disposal, acts, family_peers: None, waking: Default::default() }
    }

    pub(crate) fn with_family_peers(mut self, peers: Arc<crate::agent::mover::Mover>) -> Self {
        self.family_peers = Some(peers);
        self
    }

    async fn rewrite_condemned_at_writer(&self, issuer: Db, after: &AfterErase) -> Result<()> {
        let pending = || Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "The reader still holds a condemned inherited file");
        let seated = self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).ok_or_else(pending)?;
        seated.seat.writer().rewrite_inherited_files(self.databases.jobs()).await?;
        if self.after_erase_owed(issuer, after).await? {
            return Err(pending());
        }
        Ok(())
    }

    async fn retire_routers_at_writer(&self, issuer: Db, after: &AfterErase) -> Result<()> {
        use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};
        use rtdb_erase_ledger::erase_ledger;
        use rtdb_unit_store::{keyrings::PublicationKeys, publication::UploadTag};
        use rtdb_value::coord::Version;

        let opener = self.databases.opener();
        let store = opener.store();
        let domain = opener.domain_name();
        let entry = erase_ledger::written_entry(store.as_ref(), domain, issuer.0, after.position).await?
            .ok_or_else(router_retirement_pending)?;
        let seated = self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held())
            .ok_or_else(router_retirement_pending)?;
        let writer = seated.seat.writer();
        let head = writer.confirmed_head().await?;
        let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), head.meta.lineage_id()));
        let marking = opener.units().sealing(Arc::clone(&keys), UploadTag::erase_job(Arc::clone(store), issuer.0, after.position));
        let progress = EraseProgressRecords::new(&marking, domain);
        let models = erased_models(opener, issuer, after.position, &entry).await?;
        let retired = writer.retire_erased_routers(Version(after.position), models).await?;
        if !retired.is_empty() {
            // Read after the confirmation, so the retirement is dated no earlier than it happened.
            let at_micros = KeeperTime::new(&self.log.database(issuer.0)).witness().await?.upper().0;
            for retirement in retired {
                progress.write(issuer.0, after.position, &EraseProgress::RouterRetired { retirement, at_micros }).await?;
            }
        }
        keys.publish().await?;
        Ok(())
    }

    async fn review_erase_surfaces(
        &self,
        collector: &rtdb_erasure::Collector,
        log: &rtdb_log::DatabaseLog,
        issuer: Db,
        position: u64,
        member: Db,
    ) -> Result<(
        rtdb_erasure::Standing<rtdb_erasure::FramesHeld>,
        rtdb_erasure::Standing<rtdb_erasure::ImagesHeld>,
        rtdb_erasure::Standing<Vec<rtdb_lineage::lineage_secrets::ReplacedRegion>>,
    )> {
        use rtdb_erasure::Standing;
        let (frames, images, regions) = futures::join!(
            collector.review_frames(log, issuer.0, position),
            collector.review_images(log, issuer.0, position),
            // The issuer's own follow-up looks for the whole family.
            async {
                if member != issuer { return Ok(Standing::Settled); }
                collector.review_lost_regions(issuer.0, position).await
            },
        );
        collector.paging(issuer.0, position, frames.and_then(|frames| Ok((frames, images?, regions?)))).await
    }

    fn unwrap_drive(drive: Option<rtdb_erasure::Drive>) -> rtdb_erasure::Drive {
        drive.unwrap_or(rtdb_erasure::Drive::Waits)
    }

    fn erase_target_position(drive: rtdb_erasure::Drive, position: u64) -> Option<u64> {
        (drive != rtdb_erasure::Drive::Pressing).then_some(position)
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    async fn destroy_frames_early(
        &self, issuer: Db, member: Db, position: u64,
        collector: rtdb_erasure::Collector,
        frames: rtdb_erasure::Standing<rtdb_erasure::FramesHeld>,
        images: rtdb_erasure::Standing<rtdb_erasure::ImagesHeld>,
        review_at: rtdb_value::timestamp::Timestamp, late: bool,
    ) -> std::result::Result<
        FireOutcome,
        (rtdb_erasure::Collector, rtdb_erasure::Standing<rtdb_erasure::FramesHeld>, rtdb_erasure::Standing<rtdb_erasure::ImagesHeld>),
    > {
        use rtdb_erasure::{Drive, Standing};
        if !late {
            // Nothing else makes a quiet member publish past a turn that lapsed, and its root names the turn's keys until then.
            let lapsed = matches!(images, Standing::Owed { held: rtdb_erasure::ImagesHeld::Turns { current: true }, .. });
            let drive = Self::unwrap_drive([
                match frames { Standing::Settled => Drive::Waits, Standing::Owed { drive, .. } => drive },
                match images { Standing::Settled => Drive::Waits, Standing::Owed { drive, .. } => drive },
            ].into_iter().max());
            // The work starts at the member's own instant, early enough for the purge target. One wake there serves every
            // erase that the member owes, so a later visit only collects. A day before the incident everything is tried again.
            let erase = Self::erase_target_position(drive, position);
            if (lapsed || drive != Drive::Waits)
                && let Err(error) = self.drive_frame_drops(issuer, member, &collector, erase).await
            {
                tracing::warn!(%issuer, position, %member, code = %error.code.name,
                    "The work that a member still owes an erase did not finish; the next review retries it");
            }
            return Ok(FireOutcome::Later { at: rtdb_cell_due::pacing::pacing_millis(review_at.0) });
        }
        Err((collector, frames, images))
    }

    async fn raise_late_surfaces(
        collector: &rtdb_erasure::Collector,
        issuer: Db,
        position: u64,
        member: Db,
        frames: rtdb_erasure::Standing<rtdb_erasure::FramesHeld>,
        images: rtdb_erasure::Standing<rtdb_erasure::ImagesHeld>,
        regions: rtdb_erasure::Standing<Vec<rtdb_lineage::lineage_secrets::ReplacedRegion>>,
        code: Option<String>,
    ) -> (Vec<Anomaly>, bool) {
        use rtdb_erasure::Standing;
        let mut held_late = Vec::new();
        let elsewhere = match regions {
            Standing::Owed { held, erase_by, .. } => { collector.raise_lost_regions(issuer.0, position, erase_by, held); true }
            Standing::Settled => false,
        };
        if let Standing::Owed { held, erase_by, .. } = frames {
            held_late.push(collector.raise_frames_held(issuer.0, position, member.0, erase_by, held, code.clone()).await);
        }
        if let Standing::Owed { held, erase_by, .. } = images {
            held_late.push(collector.raise_images_held(issuer.0, position, member.0, erase_by, held, code).await);
        }
        (held_late, elsewhere)
    }

    #[allow(clippy::too_many_arguments)]
    async fn destroy_frames_late(
        &self,
        issuer: Db,
        member: Db,
        position: u64,
        collector: &rtdb_erasure::Collector,
        log: &rtdb_log::DatabaseLog,
        frames: &rtdb_erasure::Standing<rtdb_erasure::FramesHeld>,
        images: &rtdb_erasure::Standing<rtdb_erasure::ImagesHeld>,
    ) -> Result<FireOutcome> {
        use rtdb_erasure::Standing;
        let driven = if matches!((frames, images), (Standing::Settled, Standing::Settled)) {
            Ok(())
        } else {
            self.drive_frame_drops(issuer, member, collector, None).await
        };
        let code = driven.err().map(|error| error.code.name.to_owned());
        let (frames, images, regions) = self.review_erase_surfaces(collector, log, issuer, position, member).await?;
        let (held_late, elsewhere) = Self::raise_late_surfaces(collector, issuer, position, member, frames, images, regions, code).await;
        match node_dues_step::destroy_late_result_action(held_late.is_empty(), elsewhere) {
            DestroyLateAction::Done => Ok(FireOutcome::Done),
            DestroyLateAction::RemindTomorrow => {
                let tomorrow = self.hold_close_now(issuer).await?.0.saturating_add(LOST_REGION_REMINDER_MICROS);
                Ok(FireOutcome::Later { at: rtdb_cell_due::pacing::pacing_millis(tomorrow) })
            }
            DestroyLateAction::Failed => {
                let errors: Vec<_> = held_late.iter().map(|error| error.code.name).collect();
                Ok(FireOutcome::Failed { error: errors.join("; ") })
            }
        }
    }

    async fn arm_live_retired_segments(&self, db: Db, log: &rtdb_log::DatabaseLog) -> Result<()> {
        let opener = self.databases.opener();
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(opener.store().as_ref());
        for id in records.retired_key_leases(db.0).await?.pending_segments {
            let segment = logkeeper_contract::SegmentId(id.as_u128());
            if matches!(log.segment_key_state(&log.db, segment).await, rtdb_log::SegmentKeyState::Live) {
                // Only the writer can reconstruct pre-barrier authority.
                #[cfg(feature = "test-support")]
                self.databases.collection().observed_live_registration(db.0, segment);
                arm_member_drops(&self.registers, &self.cell, &self.pool, db, db, &[DueKind::Maintenance]).await?;
                break;
            }
        }
        Ok(())
    }

    async fn drive_history_writer(
        &self, db: Db, log: &rtdb_log::DatabaseLog, head: &Versioned<Head>, mover: &crate::agent::mover::Mover,
    ) -> Result<()> {
        use rtdb_erasure::HistoryWriter;
        let collection = self.databases.collection();
        let opener = self.databases.opener();
        match (collection.history_writer_needed(opener, log, head).await?, &head.value) {
            (HistoryWriter::NotNeeded, _) => {}
            // The writer cannot know which root is damaged: only this pass read the object. It can sit on another node.
            (HistoryWriter::ReplaceRoot(root), Head::Open { .. }) => {
                mover.maintain(db, &MaintenanceWork::ReplaceDamagedRoot { root }).await?;
            }
            (HistoryWriter::Prune, Head::Open { .. }) => {
                mover.maintain(db, &MaintenanceWork::PruneHistory).await?;
            }
            (_, _) => mover.prune_parked_history(db).await?,
        }
        Ok(())
    }

    async fn collect_follow_up(&self, db: Db, mover: &crate::agent::mover::Mover) -> Result<()> {
        let log = self.log.database(db.0);
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(()),
            Err(error) => return Err(log_error(error)),
        };
        if matches!(head.value, Head::Open { .. } | Head::Sealed { .. }) {
            self.arm_live_retired_segments(db, &log).await?;
        }
        self.drive_history_writer(db, &log, &head, mover).await
    }

    async fn archive_frontier_below(&self, issuer: Db, position: u64) -> Result<bool> {
        let opener = self.databases.opener();
        Ok(rtdb_erase_ledger::settled::frontier(opener.store().as_ref(), opener.domain_name(), issuer.0).await?
            .is_none_or(|settled| settled.through < position))
    }
}

/// The router models the erase at `position` of `issuer` names, none where its entry names no router model.
async fn erased_models(
    opener: &rtdb_writer::DatabaseOpener, issuer: Db, position: u64, entry: &rtdb_erase_ledger::erase_ledger::Entry,
) -> Result<std::collections::BTreeSet<rtdb_value::id::Iid>> {
    use rtdb_erase_ledger::erase_ledger;
    let model_table = rtdb_tx::typed::routers::router_models_table();
    if !entry.tables.iter().any(|(table, _)| *table == model_table) { return Ok(Default::default()); }
    let (_, subjects) = erase_ledger::subjects(opener.store().as_ref(), opener.domain_name(), issuer.0, position).await?;
    Ok(subjects.reach(&model_table).unwrap_or_default().into_keys().collect())
}

/// A repeated retirement finds its issuer's witness under the same erase.
fn owed_after_erase(
    after: &AfterErase, evidence: &rtdb_erasure::progress::EraseEvidence,
    models: &std::collections::BTreeSet<rtdb_value::id::Iid>,
) -> bool {
    evidence.retired_routers(*after.database.as_bytes(), rtdb_value::coord::Version(after.position), models.iter().copied()).is_none()
}

/// Router retirement requires coverage of the issuer, judged landings, and the recovery copy.
fn retirement_ready(issuer: Uuid, evidence: &rtdb_erasure::progress::EraseEvidence) -> bool {
    evidence.covered.contains_key(&issuer) && evidence.landings_judged() && evidence.recovery_settled()
}

/// What the ledger says of the erase that a follow-up belongs to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LedgerSays<T> {
    Entry(T),
    /// The ledger that was read shows no such erase. That proves nothing about what the erase owes.
    Unshown,
    /// The erase was settled in whole, so it owes nothing more.
    Retired,
}

/// Reads the answer of [`rtdb_erase_ledger::erase_ledger::written_entry`].
pub(crate) fn ledger_says<T>(read: Result<Option<T>>) -> Result<LedgerSays<T>> {
    match read {
        Ok(Some(entry)) => Ok(LedgerSays::Entry(entry)),
        Ok(None) => Ok(LedgerSays::Unshown),
        Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => Ok(LedgerSays::Retired),
        Err(error) => Err(error),
    }
}

fn scope_job_pending(what: &str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::SCOPE_JOB_PENDING, format!("A scoped-erase job waits: {what}"))
}

fn router_retirement_pending() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The erase still needs its router retirements committed")
}

#[async_trait]
impl PoolDueWork for NodePoolDueWork {
    async fn serve_woken(&self, db: Db) {
        match &self.family_peers {
            Some(mover) => mover.serve_woken(db).await,
            None => self.acts.release_unserved(db).await,
        }
    }

    async fn convert_wakeup_due(&self, db: Db, due: &EventTimer) -> Result<bool> {
        row_deadlines::convert_wakeup_due(
            &self.registers, &self.log.database(db.0), &self.pool, db,
            self.databases.opener(), due,
        ).await
    }

    async fn convert_wakeup_firings(
        &self, db: Db, enrollment: Uuid, generation: rtdb_value::coord::Version,
    ) -> Result<FireOutcome> {
        row_deadlines::convert_wakeup_firings(
            &self.registers, &self.log.database(db.0), &self.pool, db, self.databases.opener(), enrollment, generation,
        ).await
    }

    async fn maintain(&self, db: Db, work: &MaintenanceWork) -> Result<FireOutcome> {
        if matches!(work, MaintenanceWork::Pass) {
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.databases.opener().store().as_ref());
            if !records.retired_key_leases(db.0).await?.pending_segments.is_empty() {
                arm_member_drops(&self.registers, &self.cell, &self.pool, db, db, &[DueKind::Collect]).await?;
            }
            self.log.wake_retirements(db.0)?;
        }
        let peers = self.family_peers.as_ref().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "The maintenance claim has no writer route")
        })?;
        peers.maintain(db, work).await
    }

    async fn wake_suspended_for_erases(&self, db: Db) -> Result<()> {
        let log = self.log.database(db.0);
        let head = log.head().await.map_err(log_error)?;
        // One that is still being suspended has a writer, which resolves the erase as it parks.
        let (Head::Sealed { .. }, Some(mover)) = (&head.value, &self.family_peers) else { return Ok(()) };
        let storage = self.databases.collection().erasure(self.databases.opener());
        let collector = rtdb_erasure::Collector::over(&storage, KeeperTime::new(&log));
        self.wake_parked(mover, db, collector.writer_due(db.0)).await
    }

    async fn parked_window(&self, db: Db) -> Result<Option<std::time::Duration>> {
        let log = self.log.database(db.0);
        let head = log.head().await.map_err(log_error)?;
        if !matches!(&head.value, Head::Sealed { .. }) { return Ok(None); }
        self.databases.opener().parked_floor().readable_window(&log, &head).await.map(Some)
    }

    async fn wake_suspended_for_held_copies(&self, db: Db) -> Result<bool> {
        let head = self.log.database(db.0).head().await.map_err(log_error)?;
        let (Head::Sealed { .. }, Some(mover)) = (&head.value, &self.family_peers) else { return Ok(false) };
        let turn = self.wake_turn(db);
        let _turn = had_turn(&turn).await;
        mover.finish_parked_erases(db).await
    }

    async fn erase(&self, db: Db) -> Result<bool> {
        let time = KeeperTime::new(&self.log.database(db.0));
        let collector = self.databases.collection().erase_collector(&self.databases.opener().parked_floor(), &time);
        let erased = collector.run_erasures(db.0).await.map(|outcomes| outcomes.values().all(|outcome| !outcome.unsearched));
        self.arming_damaged(db, db, erased).await
    }

    async fn resume_archive(&self, issuer: Db, position: u64, turn: u64) -> Result<rtdb_erasure::ArchiveVisit> {
        let opener = self.databases.opener();
        let collection = self.databases.collection();
        let time = KeeperTime::new(&self.log.database(issuer.0));
        let collector = collection.erase_collector(&opener.parked_floor(), &time);
        use rtdb_erasure::ArchiveVisit;
        let visit = collector.resume_archive(issuer.0, position, turn).await?;
        // The collection raises through which erase the ledger is settled, and retires where the policy says so.
        let has_windows = collection.erase_retirement_windows().is_some();
        let is_reviewed = matches!(visit, ArchiveVisit::Reviewed);
        let settled_below = if is_reviewed && !has_windows { self.archive_frontier_below(issuer, position).await? } else { false };
        if node_dues_step::archive_owes_collection(matches!(visit, ArchiveVisit::Pending), is_reviewed, has_windows, settled_below) {
            let reporter = opener.due_reporter().ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "Archive retirement has no collection reporter")
            })?;
            reporter.arm_erase_collection(issuer.0).await?;
        }
        Ok(visit)
    }

    async fn after_erase_owed(&self, issuer: Db, after: &AfterErase) -> Result<bool> {
        require_base_erase_follow_up(issuer, after)?;
        if let rtdb_cell_due::due::AfterErasePurpose::RewriteCondemned { issuer: erased_by, .. } = &after.purpose {
            let opener = self.databases.opener();
            let storage = self.databases.collection().erasure(opener);
            let time = KeeperTime::new(&self.log.database(after.database));
            return rtdb_erasure::Collector::over(&storage, time)
                .rewrite_condemned_owed(*erased_by, after.position, after.database).await;
        }
        use rtdb_erasure::progress::EraseProgressRecords;
        use rtdb_erase_ledger::erase_ledger;

        let opener = self.databases.opener();
        let store = opener.store();
        let domain = opener.domain_name();
        let entry = match ledger_says(erase_ledger::written_entry(store.as_ref(), domain, issuer.0, after.position).await)? {
            LedgerSays::Entry(entry) => entry,
            // The head decides whether this pool still has the database. If it has, the act needs the entry and waits for it.
            LedgerSays::Unshown => return Ok(true),
            LedgerSays::Retired => return Ok(false),
        };
        let evidence = EraseProgressRecords::new(store.as_ref(), domain).evidence(issuer.0, after.position).await?;
        let models = erased_models(opener, issuer, after.position, &entry).await?;
        if !owed_after_erase(after, &evidence, &models) {
            return Ok(false);
        }
        if !retirement_ready(issuer.0, &evidence) {
            return Err(router_retirement_pending());
        }
        Ok(true)
    }

    async fn after_erase(&self, issuer: Db, after: &AfterErase) -> Result<()> {
        require_base_erase_follow_up(issuer, after)?;
        if let rtdb_cell_due::due::AfterErasePurpose::RewriteCondemned { .. } = &after.purpose {
            return self.rewrite_condemned_at_writer(issuer, after).await;
        }
        self.retire_routers_at_writer(issuer, after).await?;
        if self.after_erase_owed(issuer, after).await? {
            return Err(router_retirement_pending());
        }
        Ok(())
    }


    /// Nothing contributes an application due to a node's databases, so one that fires is not known here and stays.
    async fn run_app_due(&self, db: Db, app: &AppDue) -> Result<FireOutcome> {
        Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR,
            format!("No application runs the due of {db} at {}", app.at_micros)))
    }

    async fn destroy_frames(&self, issuer: Db, position: u64, member: Db) -> Result<FireOutcome> {
        use rtdb_erasure::Standing;

        let opener = self.databases.opener();
        let storage = self.databases.collection().erasure(opener);
        let log = self.log.database(member.0);
        let collector = rtdb_erasure::Collector::over(&storage, KeeperTime::new(&log));
        // A review that cannot answer leaves the erase owed, so near the deadline it pages like one that finds something.
        let review = async || self.review_erase_surfaces(&collector, &log, issuer, position, member).await;
        let reviewed = review().await;
        let (frames, images, regions) = self.arming_damaged(issuer, member, reviewed).await?;
        let reviews = [
            match regions { Standing::Settled => None, Standing::Owed { review, late, .. } => Some((review, late)) },
            match frames { Standing::Settled => None, Standing::Owed { review, late, .. } => Some((review, late)) },
            match images { Standing::Settled => None, Standing::Owed { review, late, .. } => Some((review, late)) },
        ];
        let Some((review_at, late)) = reviews.into_iter().flatten().reduce(|left, right| (left.0.min(right.0), left.1 || right.1)) else {
            return Ok(FireOutcome::Done);
        };
        match self.destroy_frames_early(issuer, member, position, collector, frames, images, review_at, late).await {
            Ok(early) => Ok(early),
            Err((collector, frames, images)) => {
                self.destroy_frames_late(issuer, member, position, &collector, &log, &frames, &images).await
            }
        }
    }

    async fn hold_close_now(&self, issuer: Db) -> Result<rtdb_value::timestamp::Timestamp> {
        Ok(KeeperTime::new(&self.log.database(issuer.0)).witness().await?.lower())
    }




    async fn hold_fence_close(&self, due: HoldFenceClose) -> Result<HoldCloseOutcome> {
        let issuer = Db(due.0);
        if self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_some() {
            self.acts.release_stale(issuer, &DispatchBudget::standard(self.log.monotonic())).await?;
        }
        let local = self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held());
        match (local, &self.family_peers) {
            (Some(seated), _) => {
                seated.seat.writer().settle_left_family_hold().await?;
                Ok(HoldCloseOutcome::Nothing)
            }
            (None, Some(peers)) => peers.scope_job_at_home(issuer, &ScopeJobDue::HoldFenceClose(due)).await,
            (None, None) => Err(scope_job_pending("the hold close has no route to the issuer's writer")),
        }
    }

    async fn collect(&self, db: Db) -> Result<rtdb_erasure::Collected> {
        let collection = self.databases.collection();
        let opener = self.databases.opener();
        // A refused keeper wake must not suppress the independent regional
        // follow. Neither acceptance nor an empty drop journal pays a lease.
        let wake = self.log.wake_retirements(db.0);
        let collected = collection.collect_parked(opener, &self.log, db.0).await;
        let collected = self.arming_damaged(db, db, collected).await?;
        wake?;
        if collected.pending > 0 && let Some(mover) = &self.family_peers {
            self.collect_follow_up(db, mover).await?;
        }
        Ok(collected)
    }

    async fn dispose(&self, ended: LogEnded) -> Result<Option<Millis>> {
        let db = Db(ended.db());
        let disposed = self.disposal.dispose_until(ended).await;
        self.arming_damaged(db, db, disposed).await
    }

    async fn close_fork_edge(&self, parent: Db, child: Db) -> Result<()> {
        self.databases.collection().close_fork_edge(self.databases.opener(), &self.log.database(parent.0), child.0).await.map(drop)
    }

    async fn close_fork_edge_attempt(
        &self, parent: Db, child: Db, attempt: Uuid, lower: rtdb_value::lapse::WitnessedLower,
    ) -> Result<bool> {
        self.databases
            .collection()
            .close_fork_edge_attempt(self.databases.opener(), &self.log.database(parent.0), child.0, attempt, lower)
            .await
    }

    async fn withdraw_late_birth(&self, db: Db) -> Result<bool> {
        let store = self.databases.opener().store();
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(store.as_ref());
        // Read first: a disposal admitted after this sweeps the records itself, since the attempt writes no more.
        if records.is_disposed(db.0).await? { return Ok(false); }
        self.databases.collection().withdraw_late_birth(db.0).await?;
        Ok(true)
    }

    async fn import_window(&self, db: Db) -> Result<Option<rtdb_reclaim::ImportWindow>> {
        use rtdb_lineage::{lineage, lineage_secrets};

        let store = self.databases.opener().store();
        let store = store.as_ref();
        let disposal_admitted = rtdb_reclaim_ledger::collection::CollectionRecords::new(store).disposal_admitted(db.0).await?;
        let distinct_founder = !disposal_admitted
            && lineage_secrets::family_root(store, db.0).await?.is_some_and(|founder| founder != db.0);
        // The successor of a lost replacement joins the family too, and its own birth timers settle it.
        let has_parent = if distinct_founder {
            lineage::lineage(store, db.0).await?.parent().is_some()
        } else {
            false
        };
        if !node_dues_step::import_window_eligible(disposal_admitted, distinct_founder, has_parent) {
            return Ok(None);
        }
        Ok(lineage_secrets::replaced_regions(store, db.0).await?.images_end().map(rtdb_reclaim::ImportWindow::until))
    }

    async fn collect_fork_staging(&self, child: Db, attempt: Uuid) -> Result<FireOutcome> {
        let stages = self.databases.collection().fork_staging(child)?;
        let Some(mut observed) = stages.observe_identified(attempt).await? else {
            return Ok(FireOutcome::Done);
        };
        if let ForkStagingPhase::Preparing { deadline } = observed.value {
            // The timer can fire early. Until its deadline has passed for the keepers, the attempt can still start.
            let time = KeeperTime::new(&self.log.database(child.0)).witness().await?;
            if !node_dues_step::staging_preparing_lapsed(time.lower().0.div_euclid(1_000), deadline) {
                return Ok(FireOutcome::NotYet);
            }
            stages.settle_identified(&observed).await?;
            return Ok(FireOutcome::Done);
        }
        if observed.value.deadline().is_some() {
            let log = self.log.database(child.0);
            let time = KeeperTime::new(&log).witness().await?;
            stages.close_expired(attempt, time.lower().0.div_euclid(1_000)).await?;
        }
        if !matches!(observed.value, ForkStagingPhase::Finished) {
            let visit = stages.drain(attempt, self.databases.opener().store().as_ref()).await;
            let Some(settled) = stages.observe_identified(attempt).await? else {
                return Ok(FireOutcome::Done);
            };
            if !settled.value.is_logically_closed() {
                return Err(visit.err().unwrap_or_else(staging_pending));
            }
            if let Err(error) = visit {
                tracing::warn!(%child, %attempt, code = %error.code.name, "Fork settlement deferred after durable closure");
            }
            observed = settled;
        }
        // A claimed discard must finish under its own order, including birth verification.
        // Attached children and attempts without a disposition confer no head-drop authority.
        if let Some(rtdb_cell_records::records::ForkDisposition::Discarding { order, target }) =
            self.registers.control_records().fork_disposition(&self.pool, child).await?.map(|s| s.value)
        {
            self.acts.discard_fork(child, order, target).await?;
        }
        if let Some(named) = self.registers.control_records().named(&self.cell, child).await?.map(|s| s.value)
            && let Some(source) = named.fork_source
            && matches!(
                self.registers.control_records().fork_disposition(&self.pool, child).await?.map(|s| s.value),
                Some(rtdb_cell_records::records::ForkDisposition::Discarded { .. })
            )
        {
            self.close_fork_edge(source.parent, child).await?;
        }
        if observed.value.has_physical_obligations() {
            // Logical closure and discard/edge progression succeeded while unfenced provider
            // handles still owe physical discharge: leave the staging register intact and re-time
            // the due item cleanly via `FireOutcome::NotYet` (`now + escalation_ceiling`) so this
            // child cannot starve other due children and stays rediscoverable across restarts.
            return Ok(FireOutcome::NotYet);
        }
        stages.settle_identified(&observed).await?;
        Ok(FireOutcome::Done)
    }
}

/// Construction parts for [`NodeDueExecutor`].
pub struct NodeDueParts {
    pub cell: Cell,
    pub pool: Pool,
    pub acts: Arc<LifecycleActs>,
    /// The acts of every node of the pool. A descendant of a dropped database has a writer of its own, maybe on another node.
    pub pool_acts: Arc<dyn ActDispatcher>,
    pub monotonic: Arc<dyn bijection_effects::Monotonic>,
    pub registers: DueStore,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub log: PoolLog,
    pub work: Arc<dyn PoolDueWork>,
    /// The membership lease clock the awake timer's exact writer read samples.
    pub wall: Arc<dyn WallClock>,
    /// Where a claimed `register_disposal` invitation's registers are disposed: the control process
    /// ([`ControlRegisterDisposal`]), whose role holds the cell-scope deletes a node's does not.
    pub disposal: Arc<dyn RegisterDisposal>,
    pub incidents: Arc<dyn rtdb_observe::IncidentSink>,
}

/// Passive node [`DueExecutor`] wired into [`DueRunner`](rtdb_cell_due::due_runner::DueRunner).
pub struct NodeDueExecutor {
    cell: Cell,
    pool: Pool,
    acts: Arc<LifecycleActs>,
    pool_acts: Arc<dyn ActDispatcher>,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    registers: DueStore,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    log: PoolLog,
    work: Arc<dyn PoolDueWork>,
    wall: Arc<dyn WallClock>,
    disposal: Arc<dyn RegisterDisposal>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
    awaited_births: Arc<AwaitedBirths>,
}

impl NodeDueExecutor {
    pub fn new(parts: NodeDueParts) -> Self {
        Self {
            awaited_births: Arc::new(AwaitedBirths::new(Arc::clone(&parts.wall))),
            cell: parts.cell,
            pool: parts.pool,
            acts: parts.acts,
            pool_acts: parts.pool_acts,
            monotonic: parts.monotonic,
            registers: parts.registers,
            memory: parts.memory,
            log: parts.log,
            work: parts.work,
            wall: parts.wall,
            disposal: parts.disposal,
            incidents: parts.incidents,
        }
    }

    /// The unborn births that this node's timers found waiting for their callers.
    pub fn awaited_births(&self) -> &Arc<AwaitedBirths> { &self.awaited_births }

    async fn end_restore(&self, db: Db) -> Result<FireOutcome> {
        match self.classify_head(db).await? {
            // No mark stands. The restore that armed this due may be gone while its mark is still on its way.
            HeadFireState::Cold | HeadFireState::Suspended => {
                self.log.database(db.0).withdraw_unmarked_restores().await.map_err(log_error)?;
                Ok(FireOutcome::Done)
            }
            // A mark needs the exact parked head its restore read, and that head is replaced.
            HeadFireState::Hot | HeadFireState::EndMoved | HeadFireState::EndDropped | HeadFireState::OtherEnd => Ok(FireOutcome::Superseded),
        }
    }

    fn standing_kind(standing: &Standing) -> StandingKind {
        match standing {
            Standing::Ended(TerminalDecision::Dropped { .. }) => StandingKind::EndedDropped,
            Standing::Ended(
                TerminalDecision::Sealed { .. }
                | TerminalDecision::Split { .. }
                | TerminalDecision::Lost { .. },
            ) => StandingKind::EndedOther,
            Standing::Live { service: Service::Suspended { .. } | Service::Suspending { .. }, .. } => {
                StandingKind::Suspended
            }
            Standing::Live { service: Service::Serving { .. } | Service::Resuming { .. }, .. } => {
                StandingKind::ServingOrResuming
            }
        }
    }

    fn place_kind(place: Option<&Place>) -> PlaceKind {
        match place {
            Some(Place::Here | Place::Writer(_)) => PlaceKind::Hot,
            Some(Place::Parked { .. }) => PlaceKind::Parked,
            Some(Place::Ended { .. }) | None => PlaceKind::Other,
        }
    }

    fn head_state_from_standing(standing: &Standing, place: Option<&Place>) -> HeadFireState {
        match node_dues_step::classify_standing_head(Self::standing_kind(standing), Self::place_kind(place)) {
            HeadStateDecision::Hot => HeadFireState::Hot,
            HeadStateDecision::Cold => HeadFireState::Cold,
            HeadStateDecision::Suspended => HeadFireState::Suspended,
            HeadStateDecision::EndDropped => HeadFireState::EndDropped,
            HeadStateDecision::EndMoved => HeadFireState::EndMoved,
            HeadStateDecision::OtherEnd => HeadFireState::OtherEnd,
        }
    }

    /// A restore that its caller left pending hides the head, and nobody else may come: the due finishes it under the turn
    /// that a caller's retry takes. While it cannot be finished, the error gives this due its growing wait.
    /// A Resume that its caller left is finished likewise, because the head refuses every other act until it is complete.
    async fn classify_head(&self, db: Db) -> Result<HeadFireState> {
        self.acts.settle_hidden_restore(db).await?;
        let mut place = self.acts.heads().locate(db).await?;
        if matches!(&place, Some((_, Place::Ended { moved: Some(_) }))) {
            return Ok(HeadFireState::EndMoved);
        }
        let Some(mut view) = self.acts.heads().head_view(db).await? else {
            return Ok(HeadFireState::OtherEnd);
        };
        if view.standing.is_resuming() {
            self.acts.settle_left_resume(db).await?;
            place = self.acts.heads().locate(db).await?;
            view = self.acts.heads().head_view(db).await?.ok_or_else(rtdb_log::no_head)?;
        }
        Ok(Self::head_state_from_standing(&view.standing, place.as_ref().map(|(_, p)| p)))
    }

    /// What the awake timer does with `db`'s `Open` head. This node's own head is reevaluated. Another node's writer
    /// first takes the exact read of its own advertisement, chosen by the genesis's verified writer binding: live at
    /// read start redirects, and a settled absence fences. Only a writer neither live nor settled absent (as after a
    /// handoff that fenced its segment and failed) is recovered, over a certified quorum fence of its segment; an
    /// unproven fence leaves the due to its retry.
    async fn awake_basis(&self, db: Db) -> Result<Option<AwakeAct>> {
        let Some((_, Place::Writer(_))) = self.acts.heads().locate(db).await? else {
            return Ok(Some(AwakeAct::Wake(WakeBasis::Reevaluate)));
        };
        let log = self.log.database(db.0);
        let head = log.head().await.map_err(log_error)?;
        let Some(subject) = HotWriter::bound(&log, &head) else { return Ok(None) };
        let records = self.registers.control_records();
        let deadline = &DispatchBudget::standard(self.log.monotonic());
        let standing =
            Membership::exact_writer_standing(&records, &self.cell, &self.pool, subject.clone(), self.wall.as_ref(), deadline).await;
        Ok(match awake_standing(standing) {
            AwakeStanding::Act(act) => Some(act),
            AwakeStanding::ProveFence => {
                let Some(segment) = head.value.segment() else { return Ok(None) };
                let fenced = log.quorum_fence(&segment).await.map_err(|refusal| {
                    crate::lifecycle::report_contradicted_fence(db, &head.value, &refusal);
                    log_error(refusal)
                })?;
                certified_predecessor(db, &subject, fenced)?.map(AwakeAct::Recover)
            }
        })
    }

    /// Arms `taken`, the rewrite that a lost reader owed, for the `successor` that reads the same inherited files. A successor
    /// is born in the pool of the lost database, so this pool can ask for it wherever it moved. One that was lost too hands
    /// the rewrite on in its turn, and one that no longer reads the files finds nothing owed. An error keeps the old due.
    async fn hand_on_rewrite(&self, successor: Db, taken: &AfterErase) -> Result<()> {
        let due = [DatabaseDue::follow_up(&self.pool, taken, "declared-loss")?];
        self.registers.arm_database_dues(&self.cell, successor, Some(&self.pool), &due).await.map(drop)
    }

    async fn maybe_hand_on_lost_rewrite(&self, issuer: Db, after: &AfterErase) -> Result<bool> {
        if let rtdb_cell_due::due::AfterErasePurpose::RewriteCondemned { issuer: erased_by, cell, due } = &after.purpose
            && let Some(rtdb_cell_records::records::DatabaseEnd::Lost(loss)) = self.acts.heads().database_end(issuer).await?
        {
            let taken = AfterErase::rewrite_condemned(*erased_by, after.position, loss.successor.0, cell.clone(), *due);
            self.hand_on_rewrite(loss.successor, &taken).await?;
            return Ok(true);
        }
        Ok(false)
    }

    fn head_is_ended(state: HeadFireState) -> bool {
        matches!(state, HeadFireState::EndDropped | HeadFireState::EndMoved | HeadFireState::OtherEnd)
    }

    async fn fire_after_erase_non_writer(&self, issuer: Db, after: &AfterErase) -> Result<Option<FireOutcome>> {
        use rtdb_cell_due::due::AfterErasePurpose;
        match after.purpose {
            AfterErasePurpose::ReviewArchive { turn } => {
                use rtdb_erasure::ArchiveVisit;
                Ok(Some(match self.work.resume_archive(issuer, after.position, turn).await? {
                    ArchiveVisit::Done => FireOutcome::Done,
                    ArchiveVisit::Pending => FireOutcome::NotYet,
                    ArchiveVisit::Reviewed => {
                        // A loss link alone can reopen the member set. Keep one occurrence until retirement or disposal.
                        const ARCHIVE_REVIEW_MS: Millis = 3_600_000;
                        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                        FireOutcome::Later { at: now.saturating_add(ARCHIVE_REVIEW_MS) }
                    }
                }))
            }
            AfterErasePurpose::DestroyFrames { member, .. } => {
                self.work.destroy_frames(issuer, after.position, Db(member)).await.map(Some)
            }
            AfterErasePurpose::RouterRetirement | AfterErasePurpose::RewriteCondemned { .. } => Ok(None),
        }
    }

    /// Fires `after`, a follow-up the erase of `issuer` owes (SHARD-v2 R52, R53), at the writer of the owner that owes
    /// it: a follow-up whose owner's witness is recorded is done without waking anything; else the issuer's writer, which
    /// runs every shard of its process and home, is reached here, waking a cold or suspended database for it as a due that
    /// reaches a writer does, under a transient erase-only seat that parks again once the follow-up ran. A reader that was
    /// declared lost runs nothing any more, and its rewrite passes to its successor. One that was dropped owes none.
    async fn fire_after_erase(&self, issuer: Db, after: &AfterErase) -> Result<FireOutcome> {
        require_base_erase_follow_up(issuer, after)?;
        if let Some(outcome) = self.fire_after_erase_non_writer(issuer, after).await? {
            return Ok(outcome);
        }
        if self.maybe_hand_on_lost_rewrite(issuer, after).await? {
            return Ok(FireOutcome::Superseded);
        }
        if !self.work.after_erase_owed(issuer, after).await? {
            return Ok(FireOutcome::Done);
        }
        if Self::head_is_ended(self.classify_head(issuer).await?) {
            return Ok(FireOutcome::Superseded);
        }
        let (work, after) = (Arc::clone(&self.work), after.clone());
        self.at_issuer(issuer, async move { work.after_erase(issuer, &after).await }).await?;
        Ok(FireOutcome::Done)
    }

    /// Runs `visit` where the writer of `issuer` is, which is woken here under a transient erase-only seat if nobody holds
    /// it, and parks such a seat again. All of it runs to its end though the due that asked lost its claim, because
    /// nobody else would park that seat.
    async fn at_issuer<T: Send + 'static>(
        &self, issuer: Db, visit: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let (acts, monotonic) = (Arc::clone(&self.acts), Arc::clone(self.log.monotonic()));
        self.acts.started().once_it_has_the_turn(Arc::clone(&monotonic), async move {
            let _kept = acts.residency().tenancy(issuer);
            if acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_some() {
                acts.release_stale(issuer, &DispatchBudget::standard(&monotonic)).await?;
            }
            if acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_none() {
                acts.wake(issuer, WakeBasis::Ordinary, SeatKind::Erasure).await?;
            }
            let ran = visit.await;
            let transient = acts.residency().has_unserved_seat(issuer)
                || acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_some_and(|seated| seated.transient_erase());
            if !transient { return ran; }
            let parking = acts.park(issuer).await;
            if parking.is_err() {
                acts.release_unserved(issuer).await;
            }
            let ran = ran?;
            parking?;
            Ok(ran)
        }).await
    }

    /// Seats a writer of `db` by `seat` and gives it to the serving regions of this node, to its end though the due that
    /// asked lost its claim. A visit parks only a writer that something serves, and a drain moves only such a one. The tick
    /// that parks a writer which an act left ([`crate::residency::Residency::left`]) is the last resort and not the way here.
    async fn seat_to_serve(
        &self, db: Db, seat: impl Future<Output = Result<Outcome>> + Send + 'static,
    ) -> Result<Outcome> {
        let (acts, work) = (Arc::clone(&self.acts), Arc::clone(&self.work));
        self.acts.started().once_it_has_the_turn(Arc::clone(self.log.monotonic()), async move {
            let _kept = acts.residency().tenancy(db);
            let outcome = seat.await?;
            work.serve_woken(db).await;
            Ok(outcome)
        }).await
    }

    /// §2.10-H.2.5: the issuer's Home runs its `HoldFenceClose` firing, woken for it under a transient erase-only seat where it is
    /// parked. An unreachable Home is visited again after a delay. The disposal of a dropped issuer
    /// settles what it left (H.19 U7). A lost issuer has no writer to visit, and its collection pass settles it.
    async fn fire_hold_fence_close(&self, issuer: Db, due: HoldFenceClose) -> Result<FireOutcome> {
        if issuer != Db(due.0) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_KEY, "The hold close issuer differs from its due database"));
        }
        match self.classify_head(issuer).await? {
            HeadFireState::EndDropped | HeadFireState::EndMoved => return Ok(FireOutcome::Superseded),
            HeadFireState::OtherEnd => {
                self.work.collect(issuer).await?;
                return Ok(FireOutcome::Done);
            }
            HeadFireState::Hot | HeadFireState::Cold | HeadFireState::Suspended => {}
        }
        let work = Arc::clone(&self.work);
        let left = self.at_issuer(issuer, async move { work.hold_fence_close(due).await }).await?;
        match left {
            HoldCloseOutcome::Nothing => Ok(FireOutcome::Done),
            HoldCloseOutcome::Elsewhere => {
                let now = self.work.hold_close_now(issuer).await?;
                Ok(FireOutcome::Later { at: rtdb_cell_due::pacing::pacing_millis(now.0.saturating_add(5_000_000)) })
            }
        }
    }

    /// `since` is when the due was due, or when it first failed. Zero is now.
    async fn run_dispose(&self, db: Db, since: Millis) -> Result<FireOutcome> {
        let log = self.log.database(db.0);
        let head = match log.head().await {
            Ok(head) => {
                rtdb_log::checked_head(&log, &head.value)?;
                head
            }
            Err(refusal) if rtdb_log::refusal::is_retired_unborn(&refusal) => {
                // Nothing replaces the fence that this read found.
                let receipt = log.unborn_receipt().await.map_err(log_error)?.ok_or_else(|| log_error(Refusal::Corrupted))?;
                let ended = LogEnded::from_unborn_receipt(&log.db, &receipt)?;
                return match self.work.dispose(ended).await? {
                    None => Ok(FireOutcome::Done),
                    Some(at) => Ok(FireOutcome::Later { at }),
                };
            }
            Err(Refusal::NotFound) => return Ok(FireOutcome::Superseded),
            Err(error) => return Err(log_error(error)),
        };
        self.dispose_head(db, head, since).await
    }

    async fn dispose_head(&self, db: Db, head: Versioned<Head>, since: Millis) -> Result<FireOutcome> {
        match crate::head_evidence::feed_end(&head)? {
            Some(HeadEnd::Dropped | HeadEnd::Decided(_) | HeadEnd::Split { .. }) => {
                self.end_family(db).await?;
                match LogEnded::read(self.registers.directory().shared(), &self.cell, db.0, &head).await {
                    Ok(ended) => match self.work.dispose(ended).await? {
                        None => Ok(FireOutcome::Done),
                        Some(at) => Ok(FireOutcome::Later { at }),
                    },
                    Err(error)
                        if error.is(&Kind::Incorrect(IncorrectKind::NotEnded))
                            && self.registers.control_records().dropped(&self.pool, db).await?.is_none() =>
                    {
                        Ok(FireOutcome::Superseded)
                    }
                    Err(error) => Err(error),
                }
            }
            None => self.look_at_unended(db, since).await,
            Some(HeadEnd::Lost { .. }) => Ok(FireOutcome::Superseded),
        }
    }

    /// Carries out what the drop of `db` decided about its forks, if its caller did not. The disposal of `db` waits for them
    /// anyway, since it frees no database that a fork is linked to.
    async fn end_family(&self, db: Db) -> Result<()> {
        let Some(view) = self.acts.heads().head_view(db).await? else { return Ok(()) };
        if !matches!(view.standing, Standing::Ended(TerminalDecision::Dropped { .. })) { return Ok(()); }
        let (DropEvidence::Named { record, .. } | DropEvidence::Unbound { record }) = self.acts.heads().selected_drop(db, view.version).await?
            else { return Ok(()) };
        let records = self.registers.control_records();
        let families = Families {
            cell: &self.cell, pool: &self.pool, records: &records, acts: self.pool_acts.as_ref(),
        };
        families.end(db, &record, &DispatchBudget::standard(&self.monotonic)).await
    }

    async fn look_at_unended(&self, db: Db, since: Millis) -> Result<FireOutcome> {
        let Some(view) = self.acts.heads().head_view(db).await? else { return Ok(FireOutcome::Superseded) };
        let elapsed = rtdb_cell_records::timing::wall_millis(self.wall.as_ref()).saturating_sub(since);
        let waited = node_dues_step::dispose_waited_since(since, elapsed);
        match unended(&view.standing, waited) {
            Unended::Wait => {}
            Unended::Left(suspension) => {
                let detail = format!(
                    "A Drop over writer epoch {} was judged and has not ended its database for {} minutes, and the database stays \
                     stopped. Look at its legal holds again, then repeat the Drop, or resume the database as the operator",
                    suspension.writer_epoch, waited / 60_000,
                );
                self.incidents.record(rtdb_observe::Incident::new(
                    DROP_UNFINISHED_TOTAL, rtdb_writer::errors::SUSPENDED.name, detail,
                ).with_database(db.to_string()));
            }
            Unended::Refused => return Ok(FireOutcome::Superseded),
        }
        Ok(FireOutcome::Failed { error: format!("{db} is armed for disposal but its drop has not sealed its head") })
    }

    /// Tells an operator that the suspension of `db` stands for longer than its history window.
    async fn look_at_suspension(&self, db: Db) -> Result<()> {
        let Some(view) = self.acts.heads().head_view(db).await? else { return Ok(()) };
        let Standing::Live { service: Service::Suspended { identity, fence, .. }, .. } = &view.standing else { return Ok(()) };
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let Some(began) = identity.began_at(fence, now) else { return Ok(()) };
        let Some(window) = self.work.parked_window(db).await? else { return Ok(()) };
        if outlasts(began, now, window) {
            let detail = format!(
                "The suspension over writer epoch {} stands for {} days, longer than the history window of its database. The database \
                 serves nobody and keeps its history from the fence at {} on. Resume, restore or drop it",
                identity.writer_epoch, now.saturating_sub(began) / 86_400_000, fence.cut_version.0,
            );
            self.incidents.record(rtdb_observe::Incident::new(
                SUSPENSION_OUTLASTS_WINDOW_TOTAL, rtdb_writer::errors::SUSPENDED.name, detail,
            ).with_database(db.to_string()));
        }
        Ok(())
    }
    fn head_state_decision(state: HeadFireState) -> HeadStateDecision {
        match state {
            HeadFireState::Hot => HeadStateDecision::Hot,
            HeadFireState::Cold => HeadStateDecision::Cold,
            HeadFireState::Suspended => HeadStateDecision::Suspended,
            HeadFireState::EndDropped => HeadStateDecision::EndDropped,
            HeadFireState::EndMoved => HeadStateDecision::EndMoved,
            HeadFireState::OtherEnd => HeadStateDecision::OtherEnd,
        }
    }

    async fn run_suspended_pass(&self, db: Db) -> Result<FireOutcome> {
        self.work.wake_suspended_for_erases(db).await?;
        if let Err(error) = self.look_at_suspension(db).await {
            tracing::warn!(database = %db, code = %error.code.name, "Could not tell how long the database is suspended; the next pass looks again");
        }
        // The rest of the pass waits for the resume, and another erase can come before it.
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        Ok(FireOutcome::Later { at: now.saturating_add(SUSPENDED_PASS_EVERY) })
    }

    async fn fire_pin_expiry(&self, db: Db, at_micros: i64) -> Result<FireOutcome> {
        let ended = Self::head_is_ended(self.classify_head(db).await?);
        let lo = if ended {
            0
        } else {
            self.acts.heads().fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.lo_micros()
        };
        match node_dues_step::pin_expiry_action(ended, lo, at_micros) {
            PinExpiryAction::Superseded => Ok(FireOutcome::Superseded),
            PinExpiryAction::CollectDone => { self.work.collect(db).await?; Ok(FireOutcome::Done) }
            PinExpiryAction::NotYet => Ok(FireOutcome::NotYet),
        }
    }

    async fn fire_unbound(&self, db: Db, at_micros: i64) -> Result<FireOutcome> {
        if at_micros > 0 {
            let lower = self.acts.heads().fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.safe_lower();
            if !rtdb_value::lapse::lapsed(rtdb_value::timestamp::Timestamp(at_micros), Some(lower)) {
                return Ok(FireOutcome::NotYet);
            }
        }
        // The attempt that armed this has given up by now, and may have written after the id was disposed.
        self.work.withdraw_late_birth(db).await?;
        let end = self.acts.end_unbound(db).await?;
        self.awaited_births.reviewed(db, match end {
            UnboundEnd::Awaited { asked_micros } => asked_micros,
            UnboundEnd::Ended | UnboundEnd::Settled | UnboundEnd::Held => None,
        });
        Ok(match end {
            UnboundEnd::Ended => FireOutcome::Done,
            UnboundEnd::Settled => FireOutcome::Superseded,
            // The timer stays armed. So the pool cannot close over the birth, and a drain ends it at the next review.
            UnboundEnd::Awaited { .. } | UnboundEnd::Held => FireOutcome::Later {
                at: rtdb_cell_records::timing::wall_millis(self.wall.as_ref()).saturating_add(rtdb_cell_records::timing::millis(crate::lifecycle::UNBORN_REVIEW)),
            },
        })
    }

    async fn fire_fork(&self, db: Db, at_micros: i64) -> Result<FireOutcome> {
        let lower = self.acts.heads().fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.safe_lower();
        if !rtdb_value::lapse::lapsed(rtdb_value::timestamp::Timestamp(at_micros), Some(lower)) {
            return Ok(FireOutcome::NotYet);
        }
        Ok(if self.acts.expire_fork(db).await? { FireOutcome::Done } else { FireOutcome::Superseded })
    }

    async fn fire_fork_edge(&self, db: Db, parent: Uuid, attempt: Uuid, at_micros: i64) -> Result<FireOutcome> {
        let lower = self.acts.heads().fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.safe_lower();
        if !rtdb_value::lapse::lapsed(rtdb_value::timestamp::Timestamp(at_micros), Some(lower)) {
            return Ok(FireOutcome::NotYet);
        }
        self.work.withdraw_late_birth(db).await?;
        let closed = self.work.close_fork_edge_attempt(Db(parent), db, attempt, lower).await?;
        Ok(if closed { FireOutcome::Done } else { FireOutcome::NotYet })
    }

    async fn settle_unborn_import_for_late_birth(&self, db: Db, images: Option<rtdb_reclaim::ImportWindow>) -> Result<Option<FireOutcome>> {
        match self.acts.end_unborn_import(db, images).await? {
            ImportEnd::Open => Ok(Some(FireOutcome::NotYet)),
            ImportEnd::Unrecorded => {
                tracing::error!(target: "rtdb::incident", %db,
                    "An imported database was born and no import record admits it; it keeps its family's lineage key until an operator, without a grant, suspends it and drops it by its id");
                Ok(Some(FireOutcome::NotYet))
            }
            ImportEnd::Unpublished => {
                tracing::error!(target: "rtdb::incident", %db,
                    "An import stopped before it published its database and can no longer be repeated; nobody is served, and it keeps its family's lineage key until an operator, without a grant, suspends it and drops it by its id");
                Ok(Some(FireOutcome::NotYet))
            }
            ImportEnd::Settled | ImportEnd::Unborn => Ok(None),
        }
    }

    async fn fire_late_birth(&self, db: Db, at_micros: i64, import: bool) -> Result<FireOutcome> {
        let lower = self.acts.heads().fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.safe_lower();
        if !rtdb_value::lapse::lapsed(rtdb_value::timestamp::Timestamp(at_micros), Some(lower)) {
            return Ok(FireOutcome::NotYet);
        }
        // The attempt is over. It may have recorded an import and stopped before the database was born.
        let images = self.work.import_window(db).await?;
        if node_dues_step::late_birth_checks_import(images.is_some(), import)
            && let Some(outcome) = self.settle_unborn_import_for_late_birth(db, images).await?
        {
            return Ok(outcome);
        }
        Ok(if self.work.withdraw_late_birth(db).await? { FireOutcome::Done } else { FireOutcome::NotYet })
    }

    fn awake_recover_outcome(result: Result<Outcome>) -> Result<FireOutcome> {
        match result {
            Ok(Outcome::Redirect { .. }) => Ok(FireOutcome::NotYet),
            Ok(Outcome::Gone | Outcome::Elsewhere { .. }) => Ok(FireOutcome::Superseded),
            Ok(_) => Ok(FireOutcome::Done),
            Err(error) => Err(error),
        }
    }

    async fn fire_awake(&self, db: Db) -> Result<FireOutcome> {
        match self.classify_head(db).await? {
            HeadFireState::Hot => match self.awake_basis(db).await? {
                None => Ok(FireOutcome::NotYet),
                Some(AwakeAct::Ask) => self.work.maintain(db, &MaintenanceWork::SettleHoldLease).await,
                Some(AwakeAct::Wake(basis)) => {
                    let acts = Arc::clone(&self.acts);
                    match woken(self.seat_to_serve(db, async move { acts.wake(db, basis, SeatKind::Serving).await }).await?) { Some(left) => Ok(left), None => self.work.maintain(db, &MaintenanceWork::SettleHoldLease).await }
                }
                Some(AwakeAct::Recover(certified)) => {
                    let (database, predecessor) = certified.into_handoff();
                    let acts = Arc::clone(&self.acts);
                    match self.seat_to_serve(database, async move { acts.handoff(database, predecessor).await }).await {
                        Err(error) if error.is(&Kind::Conflict(ConflictKind::HeadMoved)) => Ok(FireOutcome::NotYet), other => Self::awake_recover_outcome(other),
                    }
                }
            },
            _ => Ok(FireOutcome::Superseded),
        }
    }

    async fn fire_row_expiry(&self, db: Db) -> Result<FireOutcome> {
        match node_dues_step::row_expiry_dispatch(Self::head_state_decision(self.classify_head(db).await?)) {
            RowExpiryAction::WakeCold => {
                let acts = Arc::clone(&self.acts);
                let seat = async move { acts.wake(db, WakeBasis::Ordinary, SeatKind::Serving).await };
                match self.seat_to_serve(db, seat).await? {
                    Outcome::Writing { .. } => Ok(FireOutcome::Done),
                    // Another node won the head since it was read. The next fire asks that writer.
                    Outcome::Redirect { .. } => Ok(FireOutcome::NotYet),
                    Outcome::Done | Outcome::Created { .. } | Outcome::Gone | Outcome::Elsewhere { .. } => Ok(FireOutcome::Superseded),
                }
            }
            // The writer may be dead. Its successor sweeps, and a live one names the next time.
            RowExpiryAction::MaintainHot => self.work.maintain(db, &MaintenanceWork::RowExpiry).await,
            RowExpiryAction::DeferSuspended => Ok(FireOutcome::Deferred),
            RowExpiryAction::Superseded => Ok(FireOutcome::Superseded),
        }
    }

    async fn run_lifecycle_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
        match purpose {
            DuePurpose::PinExpiry { at_micros } => self.fire_pin_expiry(db, *at_micros).await,
            DuePurpose::Dispose { at_micros } => self.run_dispose(db, rtdb_cell_due::pacing::pacing_millis(*at_micros)).await,
            DuePurpose::Unbound { at_micros } => self.fire_unbound(db, *at_micros).await,
            DuePurpose::Fork { at_micros } => self.fire_fork(db, *at_micros).await,
            DuePurpose::ForkEdge { parent, attempt, at_micros } => self.fire_fork_edge(db, *parent, *attempt, *at_micros).await,
            DuePurpose::LateBirth { at_micros, import, .. } => self.fire_late_birth(db, *at_micros, *import).await,
            DuePurpose::ForkStaging { attempt, .. } => {
                let attempt_id = Uuid::parse_str(attempt).map_err(|_| staging_pending())?;
                self.work.collect_fork_staging(db, attempt_id).await
            }
            _ => self.run_maintenance_purpose(db, purpose).await,
        }
    }

    async fn run_maintenance_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
        match purpose {
            DuePurpose::Awake { .. } => self.fire_awake(db).await,
            DuePurpose::RowExpiry { .. } => self.fire_row_expiry(db).await,
            DuePurpose::ReceiptReclamation { .. } => self.maintain(db, &MaintenanceWork::Pass).await,
            DuePurpose::HeldCopies => self.maintain(db, &MaintenanceWork::HeldCopies).await,
            DuePurpose::App(app) => self.work.run_app_due(db, app).await,
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "Row deadlines are dispatched directly by DueRunner")),
        }
    }
    fn classify_maintenance(state: HeadFireState, work: &MaintenanceWork) -> MaintenanceAction {
        node_dues_step::maintenance_dispatch(
            Self::head_state_decision(state),
            matches!(work, MaintenanceWork::Pass),
            matches!(work, MaintenanceWork::HeldCopies),
        )
    }

    async fn run_collect_or_lifecycle_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
        match purpose {
            DuePurpose::Collect { .. } => {
                let collected = self.work.collect(db).await?;
                let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                Ok(match collected.revisit.map(|at| rtdb_cell_due::pacing::pacing_millis(at.0)) {
                    _ if collected.pending != 0 => FireOutcome::NotYet,
                    None => FireOutcome::Done,
                    // The keepers' lower bound can trail this node's clock past the instant.
                    Some(at) if at <= now => FireOutcome::NotYet,
                    Some(at) => FireOutcome::Later { at },
                })
            }
            other => self.run_lifecycle_purpose(db, other).await,
        }
    }
}

#[async_trait]
impl DueExecutor for NodeDueExecutor {
    async fn due_place(&self, db: Db) -> Result<DuePlace> {
        let records = self.registers.control_records();
        if records.holds_incoming_dues(&self.cell, &self.pool, db).await? { return Ok(DuePlace::Held); }
        let log = self.log.database(db.0);
        let head = match log.head().await {
            Ok(head) => head,
            // Without a head nothing holds the database, and the act reads the head itself.
            Err(Refusal::NotFound) => return Ok(DuePlace::Here),
            Err(error) => return Err(log_error(error)),
        };
        let holder = rtdb_cell_records::pool_name::holder(&head)?;
        if holder == self.pool {
            let moving = log.move_control(&head).await.map_err(log_error)?.is_some();
            return Ok(if moving { DuePlace::Held } else { DuePlace::Here });
        }
        let routed = records.read_route(&self.cell, db).await?.map(|route| route.value.pool);
        Ok(DuePlace::away(holder, routed.as_ref()))
    }

    async fn head_state(&self, db: Db) -> Result<HeadFireState> {
        self.classify_head(db).await
    }

    async fn maintain(&self, db: Db, work: &MaintenanceWork) -> Result<FireOutcome> {
        match Self::classify_maintenance(self.classify_head(db).await?, work) {
            MaintenanceAction::RunWork => self.work.maintain(db, work).await,
            MaintenanceAction::SuspendedPass => self.run_suspended_pass(db).await,
            // An erase that nobody was told of, and copies that no erase keeps, do not wait for the resume.
            MaintenanceAction::SuspendedHeldCopies =>
                Ok(if self.work.wake_suspended_for_held_copies(db).await? { FireOutcome::Done } else { FireOutcome::NotYet }),
            MaintenanceAction::Deferred => Ok(FireOutcome::Deferred),
            MaintenanceAction::Rerouted => Ok(FireOutcome::Rerouted),
            MaintenanceAction::Superseded => Ok(FireOutcome::Superseded),
        }
    }

    async fn fire_row_deadline(&self, db: Db, due: &EventTimer) -> Result<()> {
        if self.work.convert_wakeup_due(db, due).await? { return Ok(()); }
        let fired = row_deadlines::fire_due(&self.registers, &self.log, &self.pool, db, due, &self.memory).await?;
        if !fired && !self.work.convert_wakeup_due(db, due).await? {
            return Err(log_error(Refusal::Busy));
        }
        Ok(())
    }

    async fn confirmed_time(&self) -> Result<rtdb_value::timestamp::Timestamp> {
        let witness = self.acts.heads().fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?;
        Ok(rtdb_value::timestamp::Timestamp(witness.lo_micros()))
    }

    async fn settle_restore(&self, db: Db, due_since: Millis) -> Result<FireOutcome> {
        let ended = self.end_restore(db).await;
        if let Err(error) = &ended {
            let waited = rtdb_cell_records::timing::wall_millis(self.wall.as_ref()).saturating_sub(due_since);
            if waited >= RESTORE_UNFINISHED_AFTER {
                if node_dues_step::restore_incident_due(waited, RESTORE_UNFINISHED_AFTER) {
                    // The detail is logged, so it names the error by its code alone.
                    let detail = format!("A restore is unfinished {0} minutes after its due, and its database does not open: {2}{1}", waited / 60_000, restore_advice(error), error.code.name);
                    self.incidents.record(rtdb_observe::Incident::new(
                        RESTORE_UNFINISHED_TOTAL, rtdb_log::errors::REFUSED_BUSY.name, detail,
                    ).with_database(db.to_string()));
                }
            }
        }
        ended
    }

    async fn convert_wakeup_firings(
        &self, db: Db, enrollment: Uuid, generation: rtdb_value::coord::Version,
    ) -> Result<FireOutcome> {
        match self.classify_head(db).await? {
            HeadFireState::Hot | HeadFireState::Cold => self.work.convert_wakeup_firings(db, enrollment, generation).await,
            HeadFireState::Suspended => Ok(FireOutcome::Deferred),
            HeadFireState::EndMoved => Ok(FireOutcome::Rerouted),
            HeadFireState::EndDropped | HeadFireState::OtherEnd => Ok(FireOutcome::Superseded),
        }
    }

    async fn run_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
        match purpose {
            DuePurpose::Erase { .. } => {
                Ok(if self.work.erase(db).await? { FireOutcome::Done } else { FireOutcome::NotYet })
            }
            DuePurpose::AfterErase(after) => self.fire_after_erase(db, after).await,
            DuePurpose::ScopeJob { due, .. } => match due {
                ScopeJobDue::HoldFenceClose(due) => self.fire_hold_fence_close(db, *due).await,
            },
            other => self.run_collect_or_lifecycle_purpose(db, other).await,
        }
    }

    async fn dispose_registers(&self, claimed: &rtdb_cell_due::due_queue::DueMarker) -> Result<Disposal> {
        self.disposal.dispose(claimed).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_erasure::progress::EraseEvidence;
    use rtdb_index::generation::RouterRetirement;
    use logkeeper_contract::SegmentId;
    use rtdb_value::{coord::Version, id::{Iid, TableRef}};

    use super::*;

    #[test]
    fn only_a_judged_drop_that_stopped_is_told_and_a_refused_one_leaves_no_due() {
        use rtdb_cell_records::standing::{SuspensionCut, SuspensionParty};

        let identity = SuspensionId { database_id: Uuid::from_u128(1), writer_epoch: 4, retry_key: b"k".to_vec(), began_by: SuspensionParty::caller("owner") };
        let cut = SuspensionCut { head_version: 5, head_position: 9, cut_version: rtdb_value::coord::Version(9), time_micros: None, frame_digest: None };
        let suspended = |relied_on| Standing::Live {
            service: Service::Suspended {
                identity: identity.clone(), fence: cut, cut, verified_through: 9, non_erase_at: None, retired_through: 0,
                fence_sealed: None, relied_on,
            },
            quarantine: None,
            retired_move: None, unbound: false,
        };
        for standing in [Standing::default(), suspended(false), suspended(true)] {
            assert_eq!(unended(&standing, DROP_UNFINISHED_AFTER - 1), Unended::Wait);
        }
        assert_eq!(unended(&suspended(true), DROP_UNFINISHED_AFTER), Unended::Left(&identity));
        assert_eq!(unended(&suspended(false), DROP_UNFINISHED_AFTER), Unended::Refused, "its caller can resume it");
        assert_eq!(unended(&Standing::default(), DROP_UNFINISHED_AFTER), Unended::Refused, "it serves");
    }

    /// Unrun.
    #[test]
    fn a_suspension_is_told_once_it_outlasts_the_window() {
        let window = std::time::Duration::from_secs(60);
        assert!(!outlasts(1_000, 61_000, window));
        assert!(outlasts(1_000, 61_001, window));
        assert!(!outlasts(1_000, Millis::MAX, std::time::Duration::MAX), "an unbounded window is never outlasted");
    }

    #[tokio::test]
    async fn interrupted_registration_is_nominated_from_storage_without_a_report_or_notice() {
        use logkeeper_contract::{Lsn, SegmentId};
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let store = rtdb_unit_store::memory::units();
        let registers = DueStore::in_memory();
        let (cell, pool) = (Cell::new("cell"), Pool::new("here"));
        let target = Db(Uuid::from_u128(17));
        for n in 1..=17 {
            let db = Db(Uuid::from_u128(n));
            registers.control_records().publish_unnamed_route(&cell, &pool, db).await.unwrap();
            let records = CollectionRecords::new(&store);
            let entered = tokio::sync::Notify::new();
            let registration = rtdb_writer::flush::register_segment_for_collection(
                &records, db.0, SegmentId(n), Lsn(3), Lsn(5), |_| async {
                    entered.notify_one();
                    std::future::pending::<rtdb_value::error::Result<()>>().await
                },
            );
            tokio::select! {
                () = entered.notified() => {}
                result = registration => panic!("arm returned {result:?}"),
            }
        }
        let timers = registers.timers();
        assert!(timers.markers_of(&pool, &target.to_string()).await.unwrap().is_empty());
        for _ in 0..2 {
            let reopened = CollectionRecords::new(&store);
            restore_segment_collections(&reopened, &registers, &cell, &pool).await.unwrap();
            assert!(timers.collection_pass(&pool).await.unwrap().after().is_some());
            let restarted = CollectionRecords::new(&store);
            restore_segment_collections(&restarted, &registers, &cell, &pool).await.unwrap();
            assert!(timers.collection_pass(&pool).await.unwrap().after().is_none());
            assert_eq!(timers.markers_of(&pool, &target.to_string()).await.unwrap(),
                [DueMarker::of_db(pool.clone(), 0, DueKind::Collect, target)]);
            assert_eq!(reopened.retired_key_leases(target.0).await.unwrap().pending_segments, [target.0]);
        }

        use rtdb_cell_due::due_queue::Attempt;
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, target);
        let work = timers.due(&pool, &marker.prefix(), 0, 17).await.unwrap().into_iter()
            .find(|work| work.marker == marker).unwrap();
        let node = rtdb_store::register::NodeId::new("old");
        let claim = timers.retime(&work, 0, 100, Attempt::Claim { by: &node }).await.unwrap().unwrap();
        let reopened = CollectionRecords::new(&store);
        for _ in 0..2 {
            restore_segment_collections(&reopened, &registers, &cell, &pool).await.unwrap();
        }
        timers.settle(&claim.work, 1).await.unwrap();
        timers.settle(&claim.work, 2).await.unwrap();
        assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap(), [DueMarker { at: 1, ..marker }]);
    }

    #[test]
    fn stalled_demand_reads_do_not_delay_a_healthy_neighbour_until_timeout() {
        use logkeeper_contract::Lsn;
        use rtdb_cell_due::due_runner::BUCKET_REVIEW_EVERY;
        use rtdb_effects::deterministic::{CallFault, DeterministicEffects, FaultPlan, ProcessIdentity, Seed, SiteFilter};
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let clock = DeterministicEffects::new(Seed(12), FaultPlan::empty()).unwrap();
        let faults = clock.consultation();
        clock.block_on(async move {
            let units = rtdb_unit_store::memory::MemoryUnits::new();
            let writer = CollectionRecords::new(units.writer().as_ref());
            for n in 1..=3 {
                let db = Uuid::from_u128(n);
                writer.register_segment_lease(db, SegmentId(n), Lsn(3), Lsn(5)).await.unwrap();
                if n < 3 {
                    faults.partition_call(SiteFilter::for_domain("blob").with_operation("get_tagged")
                        .with_detail(format!("registers/collection/retired-key-leases/{}", db.simple())),
                        CallFault::Delay(4 * BUCKET_REVIEW_EVERY));
                }
            }
            let store = units.reader(|inner| Arc::new(rtdb_blob::faulty::Faulty::new(inner, faults, ProcessIdentity::new("repair"))));
            let records = CollectionRecords::new(&store);
            let registers = DueStore::in_memory();
            let (cell, pool) = (Cell::new("cell"), Pool::new("here"));
            let target = Db(Uuid::from_u128(3));
            let pass = restore_segment_collections(&records, &registers, &cell, &pool);
            tokio::pin!(pass);
            assert!(tokio::time::timeout(BUCKET_REVIEW_EVERY / 2, &mut pass).await.is_err());
            assert_eq!(registers.timers().markers_of(&pool, &target.to_string()).await.unwrap(),
                [DueMarker::of_db(pool.clone(), 0, DueKind::Collect, target)]);
            tokio::time::timeout(BUCKET_REVIEW_EVERY, pass).await.unwrap().unwrap();
            for n in 1..=2 {
                let db = Db(Uuid::from_u128(n));
                assert!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
                assert!(writer.segment_collection_due(db.0).await.unwrap());
            }
        });
    }

    #[tokio::test]
    async fn refused_report_before_move_is_rediscovered_by_the_destination() {
        use logkeeper_contract::Lsn;
        use rtdb_cell_records::records::NameRecord;
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let registers = DueStore::in_memory();
        let control = registers.control_records();
        let (cell, from, to) = (Cell::new("cell"), Pool::new("old"), Pool::new("new"));
        let db = Db(Uuid::from_u128(4));
        control.claim_route(&cell, "orders", &from, db, true).await.unwrap();
        let result = rtdb_writer::flush::register_segment_for_collection(
            &records, db.0, SegmentId(7), Lsn(3), Lsn(5),
            |_| async { Err::<(), _>(Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "Missing reporter")) },
        ).await;
        assert!(result.is_err());
        control.put_name(&to, "orders", None, &NameRecord::bound(db)).await.unwrap();
        control.route_name_to(&cell, "orders", &to, db).await.unwrap();
        restore_segment_collections(&records, &registers, &cell, &from).await.unwrap();
        assert!(registers.timers().markers_of(&from, &db.to_string()).await.unwrap().is_empty());
        restore_segment_collections(&records, &registers, &cell, &to).await.unwrap();
        assert_eq!(registers.timers().markers_of(&to, &db.to_string()).await.unwrap(),
            [DueMarker::of_db(to.clone(), 0, DueKind::Collect, db)]);
        assert!(records.segment_collection_due(db.0).await.unwrap());
    }

    /// P6-10-cross-pool-drive: a member in another pool is driven by dues of its own pool, keyed by the member. One keyed
    /// by the issuer would be held there as a database that lives elsewhere.
    #[tokio::test]
    async fn a_member_of_another_pool_is_driven_by_its_own_pools_dues() {
        let registers = DueStore::in_memory();
        let (cell, here, there) = (Cell::new("cell"), Pool::new("issuer"), Pool::new("member"));
        let (near, far, ended) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)), Db(Uuid::from_u128(3)));
        let records = registers.control_records();
        records.publish_unnamed_route(&cell, &here, near).await.unwrap();
        records.publish_unnamed_route(&cell, &there, far).await.unwrap();
        assert_eq!(member_pool(&registers, &cell, &here, near).await.unwrap(), None);
        assert_eq!(member_pool(&registers, &cell, &here, ended).await.unwrap(), None, "a member with no route is driven here");
        assert_eq!(member_pool(&registers, &cell, &here, far).await.unwrap(), Some(there.clone()));

        let kinds = [DueKind::Collect, DueKind::Maintenance];
        for _ in 0..2 {
            arm_member_drops(&registers, &cell, &here, far, near, &kinds).await.unwrap();
        }
        let timers = registers.timers();
        let armed: BTreeSet<_> = timers.markers_of(&there, &far.to_string()).await.unwrap().into_iter()
            .map(|marker| (marker.kind, marker.db())).collect();
        assert_eq!(armed, kinds.map(|kind| (kind, Some(far))).into());
        assert!(timers.markers_of(&here, &far.to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_standing_one_log_hold_survives_its_due_until_issuer_seat_settle() {
        use rtdb_cell_due::due::DueReporter;
        use rtdb_cell_due::due_queue::{Attempt, DueMarker};
        use rtdb_cell_due::due_runner::CellDueReporter;
        use crate::test_support::hosted_cell::HostedCell;
        use rtdb_format::log_record::scope::FreezeAttempt;
        use rtdb_store::register::NodeId;
        use rtdb_lineage::{lineage::fork_fence::ForkFence, lineage::fork_fence::HoldOpen, lineage::fork_fence::SlotRecord};
        use rtdb_value::{error::BusyKind, timestamp::Timestamp};

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let issuer = Uuid::from_u128(1);
        cell.create(issuer).await;
        let registers = DueStore::in_memory();
        let timers = registers.timers();
        let pool = Pool::new("pool");
        let node = NodeId::new("n");
        let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), node.as_str());
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.due_reporter = Some(reporter.clone());
        }));
        let writer = logs.writer(issuer, 1).await.unwrap();
        let (_, rtdb_value::coord::WriterEpoch(epoch)) = logs.observer(issuer).head_with_epoch().await.unwrap();
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch, h: 0 };
        let held = [(b"hold".to_vec(), BTreeSet::from([[7; 32]]))].into();
        let fence = ForkFence::hold(issuer, issuer, [2; 32], attempt, held);
        let store = cell.store().as_ref();
        let HoldOpen::Opened(standing) = fence.open_hold(store, Vec::new(), None, None, || 10).await.unwrap() else {
            panic!("the issuer opens a hold in the empty family slot");
        };

        let close = HoldFenceClose(issuer);
        let marker = DueMarker::scope_job(pool.clone(), 0, &ScopeJobDue::HoldFenceClose(close));
        reporter.arm_hold_fence_close(close, close.0).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 0, 1).await.unwrap().pop().unwrap();
        let claim = timers.retime(&work, 0, 100, Attempt::Claim { by: &node }).await.unwrap().unwrap();

        let refusal = writer.restore_to(Timestamp(10)).await.unwrap_err();
        assert_eq!(refusal.kind, Kind::Busy(BusyKind::ErasureFenced));
        let before = SlotRecord::current(store, issuer).await.unwrap();
        assert_eq!(before.instances, [standing]);

        writer.settle_left_family_hold().await.unwrap();
        assert!(SlotRecord::current(store, issuer).await.unwrap().instances.is_empty(), "the live issuer ends what its erase left");
        let HoldOpen::Opened(_) = fence.open_hold(store, Vec::new(), None, None, || 10).await.unwrap() else {
            panic!("the issuer opens a hold in the empty family slot");
        };

        timers.settle(&claim.work, 1).await.unwrap();
        assert_eq!(timers.markers_of(&pool, marker.subject()).await.unwrap(), [DueMarker { at: 1, ..marker }]);

        drop(writer);
        let successor = logs.writer(issuer, 2).await.unwrap();
        assert!(matches!(successor.status().role, rtdb_writer::Role::Writer(successor_epoch) if successor_epoch.0 > epoch));
        assert!(SlotRecord::current(store, issuer).await.unwrap().instances.is_empty());
    }

    #[test]
    fn a_live_writer_is_asked_without_a_quorum_round_and_a_redirect_ends_no_awake_due() {
        assert_eq!(awake_standing(NamedWriter::Live), AwakeStanding::Act(AwakeAct::Ask));
        assert_eq!(woken(Outcome::Redirect { writer: [4; 32] }), Some(FireOutcome::NotYet));
        assert_eq!(woken(Outcome::Writing { db: Db(Uuid::from_u128(1)) }), None);
    }

    #[test]
    fn an_unresolved_writer_is_recovered_only_by_proving_its_segment_fence() {
        assert_eq!(awake_standing(NamedWriter::Unknown), AwakeStanding::ProveFence);
    }

    #[test]
    fn a_contradicting_fence_round_surfaces_as_the_typed_corrupted_refusal() {
        let error = log_error(Refusal::Corrupted);
        assert_eq!(error.code, rtdb_log::errors::REFUSED_FAULT);
        assert_ne!(error.code, log_error(Refusal::Unreachable).code, "contradicting signed fences are not unavailability");
    }

    #[test]
    fn a_replayed_router_retirement_is_settled_by_its_owners_witness_alone() {
        let (owner, other) = (Uuid::from_u128(2), Uuid::from_u128(3));
        let model = Iid([5; 16]);
        let models = BTreeSet::from([model]);
        let retirement = AfterErase::router_retirement(owner, 9);
        let mut evidence = EraseEvidence::default();
        assert!(owed_after_erase(&retirement, &evidence, &models));
        evidence.router_retirements.insert(RouterRetirement { database: *other.as_bytes(), model, retired_at: Version(10) });
        assert!(owed_after_erase(&retirement, &evidence, &models), "another database's witness is not the owner's");
        evidence.router_retirements.insert(RouterRetirement { database: *owner.as_bytes(), model, retired_at: Version(9) });
        assert!(owed_after_erase(&retirement, &evidence, &models), "a retirement at the erase's own version is not after it");
        evidence.router_retirements.insert(RouterRetirement { database: *owner.as_bytes(), model, retired_at: Version(10) });
        assert!(!owed_after_erase(&retirement, &evidence, &models), "the due fired again finds the witness: a no-op");
    }

    #[test]
    fn only_a_retired_erase_says_that_nothing_is_owed() {
        assert_eq!(ledger_says(Ok(Some(9))).unwrap(), LedgerSays::Entry(9));
        assert_eq!(ledger_says::<u8>(Ok(None)).unwrap(), LedgerSays::Unshown);
        assert_eq!(ledger_says::<u8>(Err(rtdb_erase_ledger::retirement::erase_retired())).unwrap(), LedgerSays::Retired);
        assert_eq!(ledger_says::<u8>(Err(router_retirement_pending())).unwrap_err().code, router_retirement_pending().code);
    }

    #[test]
    fn a_router_follow_up_refuses_another_issuer() {
        let issuer = Db(Uuid::from_u128(1));
        let base = AfterErase::router_retirement(issuer.0, 9);
        let other = AfterErase::router_retirement(Uuid::from_u128(2), 9);
        assert!(require_base_erase_follow_up(issuer, &base).is_ok());
        assert_eq!(require_base_erase_follow_up(issuer, &other).unwrap_err().code, rtdb_cell_records::errors::DUE_KEY);
    }

    #[test]
    fn a_router_retirement_waits_for_issuer_coverage_and_judged_landings() {
        let (issuer, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut evidence = EraseEvidence::default();
        evidence.covered.insert(other, 4);
        assert!(!retirement_ready(issuer, &evidence));
        evidence.covered.insert(issuer, 4);
        assert!(retirement_ready(issuer, &evidence));
        evidence.landed.insert("landing".into());
        assert!(!retirement_ready(issuer, &evidence));
    }
}

fn require_base_erase_follow_up(target: Db, after: &AfterErase) -> Result<()> {
    let (target_hi, target_lo) = target.0.as_u64_pair();
    let (after_hi, after_lo) = after.database.as_u64_pair();
    if node_dues_step::follow_up_uuid_matches(target_hi, target_lo, after_hi, after_lo) {
        return Ok(());
    }
    Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_KEY, "The erase follow-up belongs to another database"))
}

mod register_disposal;

pub use register_disposal::{ControlRegisterDisposal, RegisterDisposal};
