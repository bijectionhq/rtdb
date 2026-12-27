use std::{convert::Infallible, sync::Arc};

use logkeeper_effects::Tick;
use rtdb_effects::plan::{drive, lent};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_erase_ledger::{erase_ledger::ErasureReader, masking_mark::decision::{self, ToldThrough}};
use rtdb_lineage::lineage::fork_fence::ForkFence;
use rtdb_value::{coord::{DatabaseId, Lsn, Version}, error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::{AppendAuthority, HeadState, WriterCore};
use rtdb_value::error::AfterApply;
use cover_step::{Arming, Job};
use owed_run::{Ask, Refusal, Told};

mod adoption;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cover_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure_step;
pub(super) use erasure_step::unreflected_erase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod finish_run;
pub(super) use adoption::{ProbeProgress, ProbeRound};
mod held_copies;
mod hold;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_run;
pub use hold::{FamilyCapture, RestoreHoldParty, SettledStream, StreamTakeover, capture_blocked, descendant_hold_gate, hold_arm_wait, hold_takeover_wait, settle_stream};

/// The maximum lease of a framed Xact (§2.4-X X8).
pub const HOLD_XACT_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Admits an applied head under the stream's current family erasure reading. Refuses while there is none.
pub fn mask_applied_head(head: &HeadState, reader: &Arc<ErasureReader>) -> Result<HeadState> {
    let read = reader.require_reading()?;
    Ok(head.with_lineage_erasures(Arc::clone(read.erasures())).with_erasure_reader(Arc::clone(reader), read.mark().clone()))
}

/// Leaves the rows of the settled erases of `chain` in the ledgers, as far as their markers admit `root`
/// ([`ErasureReader::leave_settled`]). A fork that opens from its birth, and any other root that the database did not publish
/// itself, reads every row. Each root that is opened under the masks of `reader` asks here first, and refreshes them then.
pub(super) async fn leave_settled_rows(
    reader: &ErasureReader, store: &rtdb_unit_store::unit_store::UnitStore, chain: &[Uuid],
    root: &rtdb_fold_persisted::durable_roots::ColdRoot,
) {
    use rtdb_erase_ledger::settled::Root;
    use rtdb_fold_persisted::durable_roots::{ColdRoot, retained::RegisteredRetainedRoot};

    let ColdRoot::Root(root) = root else { return reader.leave_settled(chain, None, std::future::ready(Ok(false))).await };
    let published = RegisteredRetainedRoot::is_published_now(store, reader.database(), root.through, root.root_publish.root);
    reader.leave_settled(chain, Some(Root { at: root.through.0, digest: root.root_publish.root }), published).await;
}

/// The open tenure a writerless recovery observed: `segment` is the one the head named, with its whole genesis, at the
/// writer epoch `epoch`.
pub(super) struct HotTenure<'a> {
    pub(super) log: &'a rtdb_log::DatabaseLog,
    pub(super) segment: logkeeper_contract::SegmentRef,
    pub(super) epoch: AppendAuthority,
}

impl HotTenure<'_> {
    /// Refuses once the head left this tenure: a writer took the database over, or its loss or end was sealed.
    async fn require_standing(&self) -> Result<()> {
        let observed = self.log.observe_head().await.map_err(rtdb_log::log_error)?;
        if erasure_step::standing_tenure_matches(
            self.segment.genesis.log_ref == self.log.log_ref(),
            observed.matches_recorded_tenure(&self.segment, self.epoch.epoch, self.log.scoped_heads().is_some()),
        ) {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::LOSS_BOUNDARY_PENDING,
            "The database left the tenure its recovery observed; nothing was published for it"))
    }
}

/// Passive: who tells the descendants of an erase. A publisher without a seat gives the tenure that it observed, when one
/// can still take the database over, and wakes the owner of the erase's jobs, since no serving writer reports them.
struct Publisher<'a> {
    ledger: &'a rtdb_erase_ledger::erase_ledger::EraseLedger,
    epoch: AppendAuthority,
    hot: Option<&'a HotTenure<'a>>,
    wakes: bool,
}

fn done(step: Result<()>) -> Told<ForkFence, Anomaly> {
    step.map_or_else(Told::Failed, |()| Told::Done)
}

trait IntoSettled {
    fn into_settled(self) -> Told<ForkFence, Anomaly>;
}

impl IntoSettled for Result<ForkFence> {
    fn into_settled(self) -> Told<ForkFence, Anomaly> {
        self.map_or_else(Told::Failed, Told::Settled)
    }
}

fn record_first_failure(failed: &mut Option<Anomaly>, ran: Result<()>) {
    if let Err(error) = ran { failed.get_or_insert(error); }
}

fn finish_first_failure(failed: Option<Anomaly>) -> Result<()> {
    failed.map_or(Ok(()), Err)
}

fn silent_mark_erase(remembered: &[u64], has_proved: bool, reads_as_never_erased: bool) -> Option<u64> {
    remembered.iter().max().copied().filter(|_| erasure_step::lost_mark_is_silent(has_proved, reads_as_never_erased))
}

fn lost_mark_outcome(
    proved: Option<rtdb_erase_ledger::masking_mark::decision::ProvedMark>,
) -> rtdb_lineage::lineage::lost_mark::Outcome {
    use rtdb_lineage::lineage::lost_mark::Outcome;
    proved.map_or(Outcome::Undecided, |proved| Outcome::Restored { erase: proved.owes().or(proved.erase()) })
}

fn floor_history_flags(head: &logkeeper_contract::Versioned<logkeeper_contract::Head>, raised: rtdb_fold_persisted::history::RaisedFloor) -> (bool, bool, bool) {
    let history = rtdb_log::restorable_floor::RetainedHistory::from_head(head);
    let time_behind = history.as_ref().is_ok_and(|h| h.in_force.time_micros.is_none_or(|t| t < raised.time.0));
    let collected_below = history.as_ref().is_ok_and(|h| h.collected_before < raised.position.min(h.in_force.position));
    (history.is_ok(), time_behind, collected_below)
}

fn untold(refusal: Refusal<Anomaly>) -> Anomaly {
    match refusal {
        Refusal::Unpublished(error) | Refusal::Publishing(error) => error,
        // H.19 U5: a publication is never removed unpublished.
        Refusal::Behind => rtdb_lineage::lineage::fork_fence::fenced(),
        Refusal::Stray => Anomaly::from_code(rtdb_erase_ledger::errors::ERASE_LEDGER, "A step of an erase's publication answered another one"),
    }
}

pub struct ErasureView<'a> {
    pub(super) database: &'a WriterCore,
}

impl WriterCore {
    pub fn erasure(&self) -> ErasureView<'_> {
        ErasureView { database: self }
    }
}

/// Paces the attempts to publish an erase that its writer could not publish at its commit, or to record one of an ancestor. It
/// decides nothing: whether decisions wait follows from the masks alone ([`WriterCore::unmasked_erase`]).
#[derive(Default)]
pub(super) struct FinishPause(Option<FailedFinish>);

struct FailedFinish {
    erase: u64,
    pause: std::time::Duration,
    next: Tick,
}

impl FinishPause {
    const INITIAL_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
    const MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(32);

    fn due(&self, erase: u64, now: Tick) -> Tick {
        self.repeated(erase).map_or(now, |failed| failed.next)
    }

    fn failed(&mut self, erase: u64, now: Tick) {
        let pause = rtdb_domain::pause::next_pause(self.repeated(erase).map(|failed| failed.pause), Self::INITIAL_DELAY, Self::MAX_DELAY);
        self.0 = Some(FailedFinish { erase, pause, next: now.saturating_add(pause) });
    }

    fn repeated(&self, erase: u64) -> Option<&FailedFinish> {
        let failed = self.0.as_ref()?;
        match erasure_step::finish_pause_select(failed.erase, erase) {
            erasure_step::PauseSelect::UseFailedNext => Some(failed),
            erasure_step::PauseSelect::Immediate => None,
        }
    }
}

impl WriterCore {
    /// The newest erase of this database's own log that the state folded and that the masks of the next decision lack. An erase
    /// stages no event for the rows it takes, so without its mask they still stand, for a guard and for a put alike.
    ///
    /// A writer's masks are those of its pipeline. Another reader of the shared ledgers can have read an entry that they lack.
    pub(super) fn unmasked_erase(&self) -> Option<u64> {
        let folded = self.folded_erase();
        let writer_holds = self.seat.phase.writer().zip(folded)
            .map(|(writer, (at, _))| writer.pipeline.lineage_erasures().hold_erase_at(&[], at));
        erasure_step::unmasked_erase_version(folded, writer_holds)
    }

    /// The newest erase of this database's own log that the state folded and that the ledgers read here lack.
    pub(super) fn unread_erase(&self) -> Option<u64> {
        erasure_step::unmasked_erase_version(self.folded_erase(), None)
    }

    /// The folded erase paired with its coverage in the ledger reader.
    fn folded_erase(&self) -> Option<(u64, bool)> {
        let at = self.seat.phase.prefix()?.transactions.owed_notice()?.at().0;
        let held = self.erasure_reader.reading().is_some_and(|read| read.erasures().hold_erase_at(&[], at));
        Some((at, held))
    }

    /// When this writer next tries to publish the erase that its masks lack. `None` where they lack none.
    pub(super) fn unfinished_erase_due(&self, now: Tick) -> Option<Tick> {
        self.authority().ok()?;
        self.unmasked_erase().map(|erase| self.unfinished_erase.due(erase, now))
    }
}

pub struct ErasureWork<'a> {
    pub(super) database: &'a mut WriterCore,
}

impl WriterCore {
    pub fn erasure_work(&mut self) -> ErasureWork<'_> {
        ErasureWork { database: self }
    }
}

impl ErasureWork<'_> {
    /// Records that versions masked under `mark` now sit in this database's files, unrooted until its next publish.
    pub fn masked_under(&mut self, mark: &rtdb_fold_core::erasure::LedgerMark) {
        self.database.flush_cut.unrooted = Some(match self.database.flush_cut.unrooted.take() {
            Some(unrooted) => unrooted.earliest(mark),
            None => mark.clone(),
        });
    }

    /// Covers this database's newest root for every erase of its chain newer than what its unrooted versions were
    /// masked under: an entry written while a cut uploaded, or after a job was planned, has a job that did not see the files
    /// of the root, and the issuer's Erasure timer does not know that the root exists.
    ///
    /// Commits wait for what this writer does, so it runs no job that somebody else can. Each erase is first told that `root`
    /// owes it a job ([`WriterReclaim::owe_root`](crate::reclaim::WriterReclaim::owe_root)): once the root is published nothing
    /// else says that its files can hold their rows, and an erase could end before the job ran. Then the job is armed as an
    /// Erasure due item of its issuer, due now. A debt whose root is never published does no harm: the next audit judges it by the
    /// root that replaced it. Rows are hidden by the masks from the acknowledgement of the erase on, whenever the job runs.
    ///
    /// A process without a control plane runs the job here, and so does one whose control plane refused the due for good, which
    /// an operator is told of. After any other error the due may stand or not. The
    /// root then stays withheld with the mark in place, an operator is told, and the next root asks again (`cover_step::job_of`). `root` is still
    /// pending here, and a run judges it as such. The mark stays while a job runs, so a run cut short covers nothing.
    ///
    /// Sketch pages after a drop hold no erased value, so their jobs only have to pass once more, and a due item is enough.
    /// Where one cannot be armed, they are owed like any other.
    pub async fn cover_unrooted(&mut self, root: (u64, [u8; 32])) -> Result<()> { self.cover(root, true).await }

    /// [`Self::cover_unrooted`] where no commit waits: before a park, and for a boundary root, whose database does not serve. A
    /// job that is not armed for certain runs here.
    pub(super) async fn cover_while_nobody_waits(&mut self, root: (u64, [u8; 32])) -> Result<()> { self.cover(root, false).await }

    async fn cover(&mut self, root: (u64, [u8; 32]), commits_wait: bool) -> Result<()> {
        self.arm_dropped_sketches().await?;
        let Some(mark) = self.database.flush_cut.unrooted.clone() else { return Ok(()) };
        let descent = self.database.require_prefix()?.transactions.head().meta.descent();
        let chain = self.database.chain_of(descent).await?;
        let (mut failed, mut settled) = (None, true);
        for issuer in chain {
            let masked = mark.newest(*issuer.as_bytes());
            let entries = rtdb_erase_ledger::erase_ledger::listed(self.database.store.as_ref(), &self.database.options.domain, issuer).await;
            if let Ok(entries) = &entries && !rtdb_reclaim::needs_masking(entries.last().copied(), masked) { continue; }
            let told = self.owe_root(issuer, root, masked).await;
            let arming = self.database.erasure().arm_erasure(issuer).await;
            let job = cover_step::job_of(told, arming, commits_wait);
            if cover_step::needs_a_person(arming, job) { self.tell_unarmed(issuer, root, arming); }
            let ran = match job { Job::RunHere => self.run_here(issuer).await, Job::Carried | Job::Withheld => Ok(()) };
            settled &= cover_step::is_settled(job, ran.is_ok());
            record_first_failure(&mut failed, ran);
        }
        if settled { self.database.flush_cut.unrooted = None; }
        finish_first_failure(failed)
    }

    async fn arm_dropped_sketches(&mut self) -> Result<()> {
        if self.database.flush_cut.sketches_dropped {
            if !self.arm_chain().await? { self.masked_under(&rtdb_fold_core::erasure::LedgerMark::empty()); }
            self.database.flush_cut.sketches_dropped = false;
        }
        Ok(())
    }

    /// Tells an operator of an erase job of `issuer` that no control plane carries, once for each root that owes it.
    fn tell_unarmed(&self, issuer: Uuid, root: (u64, [u8; 32]), arming: Arming) {
        let options = &self.database.options;
        let what = if arming == Arming::Refused {
            "was refused for good, so the writer runs it itself, and commits wait for it"
        } else {
            "is not armed for certain, so the root is withheld and the log is not trimmed"
        };
        options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::ERASE_JOB_UNARMED_TOTAL, crate::errors::ERASE_JOB_UNARMED.name,
            format!("The erase job of {issuer} that the root at {} of {} owes {what}", root.0, options.database),
        ).with_database(options.database.to_string()));
        tracing::error!(metric = crate::incidents::ERASE_JOB_UNARMED_TOTAL, database = %options.database, %issuer, root = root.0, ?arming, what,
            "The control plane does not carry an erase job that a root owes");
    }

    async fn run_here(&self, issuer: Uuid) -> Result<()> {
        let time = self.database.keeper_time_source().ok_or_else(rtdb_log::no_writer)?;
        self.database.options.reclaim.run_erasures(&time, issuer).await
    }

    /// Tells the erases of `issuer` past `masked` that `root` owes them a job, and answers whether each one is told.
    async fn owe_root(&self, issuer: Uuid, root: (u64, [u8; 32]), masked: Option<u64>) -> bool {
        let database = self.database.options.database;
        let told = self.database.options.reclaim.owe_root(issuer, database, root, masked).await;
        if let Err(error) = &told {
            tracing::warn!(%database, %issuer, code = %error.code,
                "A root could not be recorded as owing an erase job, so it stays unpublished until it is or the job ran for it");
        }
        told.is_ok()
    }

    /// Arms each erase job of the lineage chain, and answers whether every one is armed.
    async fn arm_chain(&self) -> Result<bool> {
        let descent = self.database.require_prefix()?.transactions.head().meta.descent();
        let mut armed = true;
        for issuer in self.database.chain_of(descent).await? { armed &= self.database.erasure().arm_erasure(issuer).await == Arming::Armed; }
        Ok(armed)
    }

    /// Re-reads the erase ledgers of this database's lineage chain, those of its ancestors and of the lost database ids
    /// it succeeds, whose entries issued after the fork still cover it: what a fresh read and a flush cut start from.
    /// An ancestor's masking reaches it within [`rtdb_keys::keyrings::L_KEY`].
    pub(crate) async fn refresh_ledgers(&mut self) -> Result<()> {
        self.refresh_ledgers_reading(rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased).await
    }

    /// [`Self::refresh_ledgers`] for a writer that holds its log at `epoch` and is not installed yet: a lost masking mark of
    /// this database refuses its own reads, and only its writer can put the mark back.
    pub(super) async fn refresh_ledgers_as(&mut self, epoch: AppendAuthority) -> Result<()> {
        let refreshed = self.refresh_ledgers().await;
        if !self.database.erasure().put_mark_back(&refreshed, Some(epoch)).await? { return refreshed; }
        self.refresh_ledgers().await
    }

    /// [`Self::refresh_ledgers`], reading every ancestor's masking mark afresh: what a flush cut, a root and a due
    /// item's pass read, so that no object written holds a version an acknowledged erase hides.
    pub async fn refresh_ledgers_now(&mut self) -> Result<()> {
        self.refresh_ledgers_reading(rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await
    }

    /// Holds the fork family's closure before a write decision: re-reads afresh the masking mark of every other
    /// database of this database's lineage chain, its ancestors and the lost ids it succeeds, and their ledgers where a
    /// mark moved, so the decision reads every erase by unit the family root acknowledged before it (its entry is
    /// written and its mark raised ahead of the acknowledgement). A database whose chain is itself alone reads its own
    /// closures from its own log's markers and reads nothing here, unless it still owes a family erase it was born owing
    /// (a regional replacement's, RG-833), which it resolves here like one an ancestor issued.
    ///
    /// It first removes the held copies that no closing record keeps. The log alone says so ([`Self::remove_unfinished_copies`]),
    /// and while they cannot be removed nothing is decided here and no writer opens.
    ///
    /// Nothing is decided either while the masks lack an erase of this database's own log ([`Self::mask_own_erase`]).
    pub(crate) async fn hold_family_closure(&mut self) -> Result<()> { self.hold_family_closure_keeping(None).await }

    /// [`Self::hold_family_closure`] for the erase that closes the preparation of held copies whose unit has the digest `kept`.
    pub(super) async fn hold_family_closure_keeping(&mut self, kept: Option<[u8; 32]>) -> Result<()> {
        self.mask_own_erase().await?;
        if self.database.durable_transactions()?.head().meta.open_held_copies().is_some_and(|open| Some(open.unit) != kept) {
            Box::pin(self.remove_unfinished_copies()).await?;
        }
        let own = *self.database.options.database.as_bytes();
        let reading = self.database.erasure_reader.reading();
        let all_own = reading.as_ref().is_some_and(|read| read.mark().0.iter().all(|(database, _)| *database == own));
        let has_unresolved = reading.as_ref().is_some_and(|read| read.erasures().has_unresolved());
        if erasure_step::fast_closure_ready(reading.is_some(), all_own, has_unresolved) {
            return Ok(());
        }
        let resolved = Box::pin(self.hold_family_closure_slow()).await;
        resolved.map_err(|error| self.stopped_by_family_erase(error))
    }

    /// What a caller is told when an attempt to resolve a family erase failed with `cause`. It names the cause by its code
    /// alone, because its text can tell of rows that the caller may not see. The incident has the whole of it.
    /// A writer that lost its log says that, and a write in flight is no failure, so both stay as they are.
    fn stopped_by_family_erase(&self, cause: Anomaly) -> Anomaly {
        let unresolved = self.database.erasure_reader.reading().is_some_and(|read| read.erasures().has_unresolved());
        if !erasure_step::family_erase_wrap_cause(unresolved, cause.code == crate::errors::FLUSH_UNSETTLED, self.database.authority().is_ok()) {
            return cause;
        }
        let refused = Anomaly::from_code(crate::errors::FAMILY_ERASE_UNRESOLVED, format!(
            "Nothing was decided. An erase of the fork family has to take effect in this database before anything else, and the last \
            attempt failed with {}. The writer tries again by itself. Repeat the request", cause.code));
        refused.in_place_of(&cause)
    }

    /// Publishes the erase of the own log that the masks of the next decision lack, or refuses the decision. It asks the state on
    /// every call, so it holds for a writer that opened over such an erase too. A failed attempt is repeated after a pause, by the
    /// next decision or by the writer itself. A refusal comes before anything is appended, and says so.
    pub(super) async fn mask_own_erase(&mut self) -> Result<()> {
        let Some(erase) = self.database.unmasked_erase() else { return Ok(()) };
        Box::pin(self.publish_unmasked_erase(erase)).await
    }

    #[cold]
    async fn publish_unmasked_erase(&mut self, erase: u64) -> Result<()> {
        let clock = self.database.monotonic();
        let now = clock.now();
        let remaining = self.database.unfinished_erase.due(erase, now).saturating_duration_since(now).as_nanos();
        if erasure_step::publish_unmasked_due(remaining) {
            let finished = self.finish_owed_erasure().await;
            // A writer that lost its log meanwhile says that: another one takes the request.
            self.database.authority()?;
            if self.database.unmasked_erase().is_none() { return Ok(()); }
            self.database.unfinished_erase.failed(erase, clock.now());
            self.report_unfinished(erase, finished.err());
        }
        let wait = self.database.unfinished_erase.due(erase, clock.now()).saturating_duration_since(clock.now());
        Err(Anomaly::from_code(crate::errors::ERASE_UNFINISHED, format!(
            "Nothing was decided. The committed erase at {erase} is not published yet, and until it is no write can tell which rows \
            it took. Repeat the request")).with_retry_after(wait))
    }

    fn report_unfinished(&self, erase: u64, error: Option<Anomaly>) {
        let cause = error.map_or_else(|| "its ledger does not show it".to_owned(), |error| error.to_string());
        let database = self.database.options.database;
        self.database.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::ERASE_PARTS_STALLED_TOTAL, crate::errors::ERASE_UNFINISHED.name,
            format!("The committed erase at {erase} could not be published: {cause}. The database takes no write until an attempt \
                succeeds. The writer tries again by itself"),
        ).with_database(database.to_string()));
    }

    #[cold]
    async fn hold_family_closure_slow(&mut self) -> Result<()> {
        self.refresh_ledgers_now().await?;
        self.resolve_family_erasures().await
    }

    /// Whether the chain's ledgers, read afresh, still end where `planned` read them. The rule every path that writes rows
    /// into files of its own follows: it masks them under the erases at a mark, and publishes no root over them once an
    /// entry has landed past it.
    pub(super) async fn masking_current(&mut self, planned: &rtdb_fold_core::erasure::LedgerMark) -> Result<bool> {
        self.refresh_ledgers_now().await?;
        Ok(self.database.erasure_reader.reading().is_some_and(|read| read.mark() == planned))
    }

    /// Records a member's local resolution of each pending ancestor erase: ordered apply in an unsharded member,
    /// or a scoped derived erase in a member that has switched to scoped erasure (SHARD-v2 §5.1 K12).
    /// The local entry names the ancestor erase and the versions reached in the member's own history.
    /// Read admission takes the committed family mask independently of this operation.
    /// Each record reads the ledgers again, so it can show an erase that was issued meanwhile. That one is resolved too: a
    /// caller that goes on writes under no erase that this database knows of and has yet to resolve.
    pub async fn resolve_family_erasures(&mut self) -> Result<()> {
        if self.database.seat.phase.writer().is_none() || !self.database.erasure_reader.require_reading()?.erasures().has_unresolved() {
            return Ok(());
        }
        let resolved = async {
            self.finish_owed_erasure().await?;
            while let Some(erase) = self.database.erasure_reader.require_reading()?.erasures().unresolved().into_iter().next() {
                self.resolve_family_erase(erase).await?;
            }
            self.database.publish_exact_mirror();
            Ok(())
        }.await;
        if let Err(error) = &resolved { self.report_parts_stalled(error); }
        self.database.erasure().report_due().await;
        resolved
    }

    /// Tells the operator that an erase still owes rows here after a failed attempt to name them, whether or not a record of
    /// this database names some already. An attempt that met a write in flight did not fail: it is made again when the write
    /// lands.
    fn report_parts_stalled(&self, error: &Anomaly) {
        if error.code == crate::errors::FLUSH_UNSETTLED { return; }
        let Some(read) = self.database.erasure_reader.reading() else { return };
        let current = read.erasures();
        for erase in current.unresolved() {
            let named = match current.resolution_parts(erase.issuer, erase.position) {
                Some(parts) => format!("{} records in this database and none after them names the rest of its rows, due by {}", parts.entries, parts.erase_by.0),
                None => "no record in this database that names the rows it hides here".to_owned(),
            };
            let database = self.database.options.database;
            self.database.options.incidents.record(rtdb_observe::Incident::new(
                crate::incidents::ERASE_PARTS_STALLED_TOTAL, crate::errors::FAMILY_ERASE_UNRESOLVED.name,
                format!("The erase at {} of {} has {named}: {error}. The database takes no write until an attempt succeeds. The due \
                    held_copies tries again", erase.position, Uuid::from_bytes(erase.issuer)),
            ).with_database(database.to_string()));
        }
    }

    /// Commits the records that name this database's versions under `erase`, each with its ledger entry and its mark before
    /// the next, until the one that resolves it. The ledger counts them, so a writer that opens after a crash goes on after
    /// the last one, and no write, flush or job result passes before the resolution.
    async fn resolve_family_erase(&mut self, erase: rtdb_fold_core::erasure::FamilyErase) -> Result<()> {
        let mut next = None;
        loop {
            let read = self.database.erasure_reader.require_reading()?;
            let current = read.erasures();
            if !current.unresolved().contains(&erase) { return Ok(()); }
            let part = current.resolution_parts(erase.issuer, erase.position).map_or(0, |parts| parts.entries);
            if !erasure_step::resolution_part_matches(next, part) {
                return Err(Anomaly::from_code(rtdb_erase_ledger::errors::ERASE_LEDGER,
                    format!("The ledger does not show the last part of the resolution of the erase at {}", erase.position)));
            }
            let member = *self.database.options.database.as_bytes();
            let resolution = rtdb_tx::request::FamilyResolution::new(member, erase.clone(), part);
            let receipt = Box::pin(self.database.writes().apply_resolution(&resolution)).await?;
            self.database.retire_staged_payload_keys().await?;
            self.database.erasure().ensure_owed_ledger_entry(receipt.basis.position()).await?;
            self.refresh_ledgers_now().await?;
            next = Some(part + 1);
        }
    }

    /// Resolves the family erase that a burst met with writes in flight, or that a write left to name, once they landed. The erase then waits neither
    /// for the refused callers to return nor for the next flush. A failure leaves it to the next write or flush.
    /// Answers whether there was one to resolve.
    pub(super) async fn resolve_after_burst(&mut self) -> bool {
        let owed = self.database.erasure_reader.reading().is_some_and(|read| read.erasures().has_unresolved());
        if !erasure_step::should_resolve_after_burst(owed, self.database.settled_prefix().is_ok()) {
            return false;
        }
        if let Err(error) = self.resolve_family_erasures().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code,
                "A family erase met in a burst waits for the next write or flush");
        }
        true
    }

    /// Makes one record towards the erases of the ancestors that the writes of this turn met and that no record of this
    /// database names yet. Until one does, they have no position here, so a guard over their rows fails at every basis. A
    /// refused write appends nothing that would make a maintenance pass due, and a pass can wait behind a long merge.
    /// Erases that take several records get one in each turn, so waiting writes go between them. A failure leaves them to a
    /// later write, after a pause, or to the next pass. Answers whether there was something to record.
    pub(super) async fn record_inherited_erases(&mut self) -> bool {
        let Some(read) = self.database.erasure_reader.reading() else { return false };
        let Ok(erases) = self.database.unapplied_lineage_masks(read.mark()) else { return false };
        let Some(&(_, erase)) = erases.first() else { return false };
        let clock = self.database.monotonic();
        let now = clock.now();
        let remaining = self.database.unrecorded_erase.due(erase, now).saturating_duration_since(now).as_nanos();
        if !erasure_step::inherited_erase_ready(
            read.erasures().has_unresolved(), self.database.settled_prefix().is_ok(), remaining,
        ) { return false; }
        if let Err(error) = Box::pin(self.database.apply_lineage_mask_part()).await {
            self.database.unrecorded_erase.failed(erase, clock.now());
            tracing::warn!(database = %self.database.options.database, code = %error.code,
                "An erase of an ancestor is not recorded yet; a later write or the next maintenance pass tries again");
            Box::pin(self.database.writes().recover_after_failure()).await;
        }
        true
    }

    /// Checks the single-log flush gate retained by SHARD-v2 §5.1 K12.
    /// A retryable refusal leaves the flush pending until the local resolution entry is committed.
    pub fn require_family_resolved(&self) -> Result<()> {
        if !self.database.erasure_reader.require_reading()?.erasures().has_unresolved() { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::FAMILY_ERASE_UNRESOLVED,
            "This database has not yet resolved an erase by unit its fork family's root issued"))
    }

    async fn refresh_ledgers_reading(&mut self, ancestor_marks: rtdb_erase_ledger::erase_ledger::AncestorMarks) -> Result<()> {
        self.refresh_stream_masks(ancestor_marks).await?;
        // The shards' flushes mask their files under what was read here (SHARD-v1 §8).
        self.database.publish_exact_mirror();
        Ok(())
    }

    pub(super) async fn refresh_stream_masks(
        &mut self, ancestor_marks: rtdb_erase_ledger::erase_ledger::AncestorMarks,
    ) -> Result<()> {
        // Only a recovered prefix names the ancestors. A chain without them would read their masks as absent.
        let descent = self.database.require_prefix()?.transactions.head().meta.descent();
        let before = self.database.erasure_reader.held_subjects();
        let mut erasures = self.database.erasure_reader.refresh(self.database.chain_of(descent.clone()), ancestor_marks).await;
        if self.database.erasure().put_mark_back(&erasures, self.database.seat.phase.epoch()).await? {
            erasures = self.database.erasure_reader.refresh(self.database.chain_of(descent), ancestor_marks).await;
        }
        let erasures = erasures?;
        self.database.erasure().report_ledger_growth(before);
        if let Some(writer) = self.database.seat.phase.writer_mut() {
            writer.pipeline.set_lineage_erasures(erasures);
        }
        Ok(())
    }

    /// One reclaim pass: settles fork caps, publishes the catalog, resolves pending family erases and applies the
    /// lineage masks they leave.
    pub async fn reclaim_keys(&mut self) -> Result<()> {
        Box::pin(async move {
            let reclaimed = async {
                // A failed foreground write can leave only the folded notice. Neither a ledger
                // listing nor the unresolved ancestor set can discover that local commit.
                self.database.authority()?;
                self.finish_owed_erasure().await?;
                self.database.forks().settle_fork_caps().await?;
                let writer_epoch = self.database.authority()?;
                // An idle database flushes nothing, so only this names a published rewrite or moves its pages along.
                self.database.flush_writer().publish_catalog(writer_epoch).await?;
                self.database.apply_lineage_masks().await?;
                self.database.retire_staged_payload_keys().await?;
                Ok(())
            }.await;
            self.database.erasure().report_due().await;
            reclaimed
        }).await
    }

    /// The act of the due that stands before every erase ([`ErasureView::arm_unfinished_erase`]), in the order of [`finish_run`].
    /// It answers whether the due may go: not while a record that this writer sent can still land, or an erase is left.
    pub async fn finish_erases(&mut self) -> Result<bool> {
        use finish_run::{Ask, Refusal, Told};

        let Ok((end, _)) = Box::pin(drive(lent(finish_run::begin(), self), |(ask, work)| async move {
            let told = match ask {
                Ask::Settle => work.every_append_decided().map(Told::Settled),
                Ask::Finish => work.database.apply_lineage_masks().await.and_then(|_| work.no_erase_is_left()).map(Told::Finished),
                Ask::Report => work.database.erasure().report_owed().await
                    .and_then(|reported| if reported { Ok(Told::Reported) } else { Err(rtdb_log::no_writer()) }),
            };
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), work))
        })).await;
        end.map_err(|refusal| match refusal {
            Refusal::Failed(error) => error,
            Refusal::Stray => Anomaly::from_code(rtdb_erase_ledger::errors::ERASE_LEDGER, "A step of an erase's due answered another one"),
        })
    }

    /// Whether the log holds every record that this writer sent. One that recovers from an unknown answer is refused.
    fn every_append_decided(&self) -> Result<bool> {
        match self.database.settled_prefix() {
            Ok(_) => Ok(true),
            Err(error) if error.code == crate::errors::FLUSH_UNSETTLED => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Whether the ledgers were read, and this database owes no erase its entry or the names of its rows, and holds no copies
    /// without their erase.
    fn no_erase_is_left(&self) -> Result<bool> {
        Ok(self.database.unmasked_erase().is_none()
            && self.database.durable_transactions()?.head().meta.open_held_copies().is_none()
            && self.database.erasure_reader.reading().is_some_and(|read| !read.erasures().has_unresolved()))
    }

    /// The reclaim pass that puts a new root in the place of `damaged`, whose object a collection could not open. The
    /// collection made that read, and this writer makes none. A request that comes late names a root that is no longer
    /// the newest, and makes nothing due. `None` is the birth root: a database that has published nothing and holds a
    /// record always owes its first root.
    pub async fn replace_damaged_root(&mut self, damaged: Option<rtdb_reclaim_ledger::collection::RegisteredRoot>) -> Result<()> {
        self.database.damaged_root = damaged;
        self.reclaim_keys().await
    }

    /// Writes any owed erase ledger entry, publishes its keys, advances the masking mark, and refreshes the ledgers
    /// before acknowledging or opening writes; repeatable. A masking mark that was lost meanwhile is put back first.
    pub async fn finish_owed_erasure(&mut self) -> Result<()> {
        let finished = self.finish_owed_erasure_once().await;
        if !self.database.erasure().put_mark_back(&finished, self.database.seat.phase.epoch()).await? { return finished; }
        self.finish_owed_erasure_once().await
    }

    async fn finish_owed_erasure_once(&mut self) -> Result<()> {
        Box::pin(async move {
            let unmarked = self.database.erasure().unmarked_erasure().await?;
            // Publication can stop after the mark but before the masks of this writer take the entry.
            if unmarked.is_none() && self.database.unmasked_erase().is_none() { return Ok(()); }
            let finished = async {
                if let Some(position) = unmarked {
                    self.database.retire_staged_payload_keys().await?;
                    self.database.erasure().ensure_owed_ledger_entry(position).await?;
                }
                self.refresh_ledgers_now().await
            }.await;
            self.database.erasure().report_due().await;
            finished
        }).await
    }

    /// Publishes the entry and masking mark the newest erase at or below a sealed segment's end owes, with no writer.
    /// The state must be the replay through exactly that end, so a quorum-sealed record is the evidence the erase
    /// committed. `hot` is the tenure observed above that end, and no mark rises once the database left it.
    /// The database's writers take the same steps in the same order, so each converges with a racing writer or another
    /// recovery: the entry is create-only, the publication instance is resumed by its mark, and the mark only rises.
    /// The newest notice is the only one that can be owed: every erase finishes the one before it first.
    pub(super) async fn finish_sealed_erasure(&mut self, hot: &HotTenure<'_>) -> Result<()> {
        if self.database.require_prefix()?.transactions.owed_notice().is_none() { return Ok(()); }
        if let Some(position) = self.database.erasure().unmarked_erasure().await? {
            let erasure = self.database.erasure();
            let ledger = erasure.ledger();
            hot.require_standing().await?;
            self.database.retire_staged_payload_keys_below(hot.epoch, &rtdb_log::KeeperTime::new(hot.log)).await?;
            let publisher = Publisher { ledger: &ledger, epoch: hot.epoch, hot: Some(hot), wakes: true };
            if let Err(refusal) = erasure.publish_owed(&publisher, position).await {
                // A publication whose mark another publisher raised is released here: nothing else of an ended database
                // would remove its instance.
                if matches!(refusal, Refusal::Publishing(_) | Refusal::Behind) && let Err(left) = erasure.unmarked_erasure().await {
                    tracing::warn!(code = %left.code, database = %self.database.options.database,
                        "An interrupted erase publication was not released; the next attempt settles it");
                }
                return Err(untold(refusal));
            }
        } else if let Some(reporter) = &self.database.options.due_reporter {
            // The writer may have stopped between the mark and its due report.
            reporter.arm_erase(self.database.options.database, self.database.options.database).await?;
        }
        // The mark may have risen after this reader opened, by this call or by another publisher.
        self.refresh_ledgers_now().await
    }

    /// Publishes the erase that an ended log still owes, over its replay to the End. No writer follows, so nothing later can
    /// be owed, and the open masking mark is the authority: the disposal closes it only after this, and a closed one refuses.
    pub(crate) async fn finish_ended_erasure(&mut self, log: &rtdb_log::DatabaseLog, epoch: AppendAuthority) -> Result<()> {
        self.database.settle_fenced_family_hold(epoch).await?;
        let Some(position) = self.database.erasure().unmarked_erasure().await? else { return Ok(()) };
        let erasure = self.database.erasure();
        let ledger = erasure.ledger();
        self.database.retire_staged_payload_keys_below(epoch, &rtdb_log::KeeperTime::new(log)).await?;
        erasure.publish_owed(&Publisher { ledger: &ledger, epoch, hot: None, wakes: true }, position).await.map(drop).map_err(untold)
    }

    /// Restarts this writer's reads over the files' successors: an erase pass punctured a file its view still names,
    /// which a reader whose view follows its successors from now on reads through the replacement.
    pub(super) async fn follow_successors(&mut self) -> Result<()> {
        let head = self.database.catalogs.following(self.database.require_prefix()?.transactions.head().clone());
        let resident: Vec<_> = head.catalog().tables().filter(|table| head.catalog().is_resident(table)).cloned().collect();
        let followed = head.make_resident(&resident).await?;
        self.database.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?.transactions.rebase(followed)?;
        let pipeline = self.database.write_view().new_pipeline()?;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(rtdb_log::no_writer)?;
        if !erasure_step::followed_pipeline_valid(
            crate::speculation::durable::forward(writer.pipeline.durable_position(), pipeline.durable_position()),
            pipeline.durable().head().meta.covers_witness_of(&writer.pipeline.durable().head().meta),
        ) {
            return Err(Anomaly::from_code(
                rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A followed pipeline must not move the durable state back",
            ));
        }
        writer.pipeline = pipeline;
        Ok(())
    }
}

impl ErasureView<'_> {
    pub async fn admit_erase_ancestry(
        &self, request: &rtdb_tx::transact::GuardedWrite,
    ) -> Result<rtdb_tx::transact::GuardedWrite> {
        let mut request = self.admit_unit_bindings(request.clone()).await?;
        let ancestors = self.database.require_prefix()?.transactions.head().meta.ancestors();
        let submits_erase = request.adapter_submit().is_some_and(|(_, submit)| submit.erases());
        if !erasure_step::ancestry_probe_needed(ancestors.is_empty(), submits_erase) {
            return Ok(request);
        }
        if self.all_ancestors_ended(ancestors).await? {
            request = request.with_closed_ancestors();
        }
        Ok(request)
    }

    async fn all_ancestors_ended(&self, ancestors: &[rtdb_fold_core::ancestry::Ancestor]) -> Result<bool> {
        use logkeeper_contract::Head;
        use rtdb_reclaim_ledger::collection::CollectionRecords;
        let log = self.database.db_log.seat().map(|seat| &seat.log)
            .or_else(|| self.database.seat.fresh.as_ref().map(|fresh| fresh.log())).ok_or_else(rtdb_log::no_writer)?;
        let records = CollectionRecords::new(self.database.options.domain_objects.as_ref());
        for ancestor in ancestors {
            let id = Uuid::from_bytes(ancestor.database_id);
            if records.is_disposed(id).await? { continue; }
            let probe = log.sibling(id);
            let head = probe.head().await.map_err(rtdb_log::log_error)?;
            probe.check_head(&head.value).map_err(rtdb_log::log_error)?;
            if !matches!(head.value, Head::Ended { .. }) { return Ok(false); }
        }
        Ok(true)
    }


    /// Reads the chain without the ancestor mark lease. Historical reads can use the durable masks even when their
    /// captured replica has not folded the corresponding log records. The read applies the committed mask directly, at
    /// one shard and at every owner of a placed database alike (SHARD-v2 R52): it never waits on a resolution.
    pub(super) async fn read_masks(&self) -> Result<Arc<LineageErasures>> {
        let state = self.database.seat.phase.prefix().ok_or_else(rtdb_log::no_writer)?;
        let descent = state.transactions.head().meta.descent();
        self.database.erasure_reader.refresh(self.database.chain_of(descent), rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await
    }

    /// Whether the writer that opens at `epoch` put the mark back over a ledger that reads as one that never erased, while
    /// the head names an erase that a root covers ([`Self::told_entry`]). Where nothing proves the mark, the incident is
    /// stored and the database opens and reads as the ledger says: older builds let a root cover an erase that never had an
    /// entry, so such a database can be whole. Nothing that this comparison reads can keep the database closed.
    ///
    /// A refusal may take the place of the incident only once a real build has shown that no root or log written under a
    /// superseded descriptor opens. Then each database that opens was written by builds that enter an erase before a root
    /// covers it, and a silent ledger is a lost one.
    pub(super) async fn put_silent_mark_back(&self, epoch: AppendAuthority) -> bool {
        let compared = async {
            if decision::silent_erase(self.newest_read_entry(), self.told_entry().await?).is_none() { return Ok(false); }
            Box::pin(self.put_own_mark_back(epoch)).await
        }.await;
        compared.unwrap_or_else(|error: Anomaly| {
            tracing::warn!(database = %self.database.options.database, code = %error.code,
                "The erase ledger was not compared with the erases that the head names; the next writer compares them");
            false
        })
    }

    /// The newest entry of the own ledger that this database's reader took. The mark had reached it.
    fn newest_read_entry(&self) -> Option<u64> {
        self.database.erasure_reader.reading().and_then(|read| read.mark().newest(*self.database.options.database.as_bytes()))
    }

    /// What the log shows of how far this database's descendants were told ([`decision::told_before`]).
    fn told_by_the_log(&self) -> Result<ToldThrough> {
        let state = self.database.require_prefix()?;
        let after = state.transactions.owed_notice().and_then(|owed| owed.after()).map(|after| after.0);
        let root = state.newest_root().map_or(0, |root| root.root_publish.frontier.0);
        Ok(decision::told_before(DatabaseId::from_uuid(self.database.options.database), root, after))
    }

    /// The newest own erase that the catalog names and that this build tells before a root covers it. It is a reason to look
    /// for a loss and no proof of one, because a root of an older build can cover an erase that has no entry. `None` says
    /// nothing: an erase that closed units and reached no row leaves no trace in the catalog.
    async fn told_entry(&self) -> Result<Option<u64>> {
        let head = self.database.require_prefix()?.transactions.head();
        if head.meta.newest_own_erase().is_none() { return Ok(None); }
        let named: Vec<u64> = head.catalog().last_erases().map(|at| at.0).collect();
        Ok(decision::newest_told(self.born_at().await?.map(|born| born.0), self.told_by_the_log()?, &named))
    }

    /// The version that this database's own line begins after. An erase at or below it stands in another ledger. The fold of a
    /// regional replacement names no ancestor, so its birth root is asked. `None` is a line whose begin nothing shows: that
    /// root retires like any other.
    async fn born_at(&self) -> Result<Option<Version>> {
        use rtdb_fold_persisted::durable_roots::{ColdRoot, open_birth};

        let meta = &self.database.require_prefix()?.transactions.head().meta;
        if meta.succeeds_loss().is_none() || !meta.ancestors().is_empty() {
            return Ok(Some(meta.inherited_birth_version().max(meta.birth_root_version()).unwrap_or(Version(0))));
        }
        let birth = open_birth(self.database.store.as_ref(), self.database.options.database).await?;
        let Some(Ok(birth)) = birth.map(|image| image.and_then(|image| image.opened())) else { return Ok(None) };
        Ok(match birth.root() {
            ColdRoot::Imported(imported) => Some(imported.birth_version()),
            ColdRoot::Empty { .. } => Some(Version(0)),
            ColdRoot::Fork(_) | ColdRoot::Root(_) => None,
        })
    }

    /// The erase whose mark has to stand before `owed` is entered: the one that its notice names, or a newer one that the
    /// reader took. The notice names none where the state was opened from a root above that erase. An erase that only the
    /// catalog names is not asked for: it may never have had an entry, and then no later erase could be entered.
    fn entered_after(&self, owed: &rtdb_catalog::Erase<rtdb_catalog::OwedNotice>) -> Option<u64> {
        decision::entered_after(owed.at().0, self.newest_read_entry(), owed.after().map(|after| after.0))
    }

    /// Whether `refused` met a lost masking mark of this database, and the writer that holds the log at `epoch` put it back.
    /// Without a writer nobody does: the refusal stands, here and in every descendant.
    ///
    /// The log shows which erases were told ([`decision::proved_mark`]). The newest one may be owed, and the lost mark may
    /// have reached it too, so the mark goes back only with that one published. Until then every descendant refuses. The
    /// incident is stored first. Where the log and the ledger do not account for the mark, only the incident is stored, and
    /// the refusal stands until a person decides.
    ///
    /// The head has to name this writer, so no mark goes back once the database has ended. An exchange that lands later still
    /// says nothing false, and never replaces a closed mark.
    async fn put_mark_back<T>(&self, refused: &Result<T>, epoch: Option<AppendAuthority>) -> Result<bool> {
        if !refused.as_ref().is_err_and(|error| error.code == rtdb_erase_ledger::errors::MASKING_MARK_MISSING) { return Ok(false); }
        match epoch {
            Some(epoch) => Box::pin(self.put_own_mark_back(epoch)).await,
            None => Ok(false),
        }
    }

    #[cold]
    async fn put_own_mark_back(&self, epoch: AppendAuthority) -> Result<bool> {
        let (options, store) = (&self.database.options, self.database.store.as_ref());
        let Some((seat, lost, known)) = self.load_lost_mark().await? else { return Ok(false) };
        let told = self.told_by_the_log()?;
        let (owed, remembered) = self.remembered_own_erases(told, known).await?;
        let proved = lost.proved(told, owed, &remembered);
        let observed = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
        if seat.epoch != epoch.epoch || !seat.matches_observed(&observed) { return Err(rtdb_log::no_writer()); }
        let silent = silent_mark_erase(&remembered, proved.is_some(), lost.reads_as_never_erased());
        let new = rtdb_lineage::lineage::lost_mark::LostMark {
            database: options.database, writer_epoch: epoch.epoch.0, told_through: told.through(), owed,
            newest_entry: lost.newest_entry(), retired: lost.retired(), silent, outcome: lost_mark_outcome(proved),
        }.record(store).await?;
        if let Some(erase) = silent {
            if new { self.tell_silent_ledger(erase).await; }
            if let Some(reporter) = &options.due_reporter { reporter.arm_erase_collection(options.database).await?; }
            return Ok(false);
        }
        if new { options.incidents.record(self.lost_mark_incident(&lost, proved, &remembered)); }
        self.restore_proved_mark(epoch, seat, lost, proved).await
    }

    async fn load_lost_mark(&self) -> Result<Option<(&rtdb_log::segment_log::SeatedLog, rtdb_erase_ledger::masking_mark::LostMark, Option<u64>)>> {
        let (options, store) = (&self.database.options, self.database.store.as_ref());
        let (Some(marks), Some(seat)) = (options.masking_marks.as_ref(), self.database.db_log.seat()) else { return Ok(None) };
        let known = self.told_entry().await?;
        let Some(lost) = marks.lost(store, options.database, known.is_some()).await? else { return Ok(None) };
        Ok(Some((seat, lost, known)))
    }

    async fn remembered_own_erases(&self, told: ToldThrough, known: Option<u64>) -> Result<(Option<u64>, Vec<u64>)> {
        let (state, born) = (self.database.require_prefix()?, self.born_at().await?);
        let notice = state.transactions.owed_notice();
        let (owed, after) = (notice.map(|owed| owed.at().0), notice.and_then(|owed| owed.after()).map(|after| after.0));
        let mut remembered = state.transactions.head().meta.own_erases(told.through());
        remembered.extend(notice.and_then(|owed| owed.before()).map(|before| before.0).filter(|&before| before <= told.through()));
        remembered.extend(after.into_iter().chain(known));
        remembered.retain(|&erase| born.is_none_or(|born| erase > born.0));
        Ok((owed, remembered))
    }

    fn lost_mark_incident(
        &self, lost: &rtdb_erase_ledger::masking_mark::LostMark,
        proved: Option<rtdb_erase_ledger::masking_mark::decision::ProvedMark>, remembered: &[u64],
    ) -> rtdb_observe::Incident {
        let options = &self.database.options;
        rtdb_observe::Incident::new(
            crate::incidents::MASKING_MARK_LOST_TOTAL, rtdb_erase_ledger::errors::MASKING_MARK_MISSING.name,
            match proved {
                Some(_) => "The masking mark was lost, and its writer puts it back".to_owned(),
                None => {
                    let gone = lost.unaccounted(remembered).map_or_else(String::new, |at| format!(
                        ". The erase at {at} was told and has no entry: put data/{}/erase-ledger/{}/{at:016x} and its pages back from a \
                            version of the bucket or from the recovery copy, and the next writer finishes by itself",
                        options.domain, options.database.simple()));
                    format!("The masking mark was lost, and the log and the ledger do not show how far it had come{gone}. Each writer reports it once, and it stands until a person puts the lost ledger entry back or drops the database. \
                        The section \"A masking mark that was lost\" of dev/architecture/erasure.md says what to do")
                }
            },
        ).with_database(options.database.to_string())
    }

    async fn restore_proved_mark(
        &self, epoch: AppendAuthority, seat: &rtdb_log::segment_log::SeatedLog,
        lost: rtdb_erase_ledger::masking_mark::LostMark, proved: Option<rtdb_erase_ledger::masking_mark::decision::ProvedMark>,
    ) -> Result<bool> {
        let Some(proved) = proved else { return Ok(false) };
        let ledger = self.database.erase_ledger().over_lost_mark(lost, proved);
        let Some(position) = proved.owes() else {
            ledger.put_mark_back().await?;
            return Ok(true);
        };
        self.database.settle_fenced_family_hold(epoch).await?;
        match self.database.seat.phase.epoch() {
            Some(_) => self.database.retire_staged_payload_keys().await?,
            None => self.database.retire_staged_payload_keys_below(epoch, &rtdb_log::KeeperTime::new(&seat.log)).await?,
        }
        self.publish_owed(&Publisher { ledger: &ledger, epoch, hot: None, wakes: true }, position).await.map_err(untold)?;
        Ok(true)
    }

    /// Tells an operator that the ledger of this database reads as empty although the head names the erase at `erase`, with
    /// the descendants that can show its rows and what to do first.
    async fn tell_silent_ledger(&self, erase: u64) {
        let options = &self.database.options;
        let descendants = match rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref())
            .living_descendants(options.database).await
        {
            Ok(living) if living.is_empty() => "It has no living descendant".to_owned(),
            Ok(living) => format!("{} living descendants can show the erased rows: {:?}", living.len(), living.iter().take(32).collect::<Vec<_>>()),
            Err(error) => format!("Its descendants could not be listed ({error}), and each can show the erased rows"),
        };
        options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::ERASE_LEDGER_SILENT_TOTAL, rtdb_erase_ledger::errors::MASKING_MARK_MISSING.name,
            format!("The head names an erase at {erase}, and the erase ledger holds no entry and no masking mark. {descendants}. First end the reads \
                of each of them; a suspension does not. Then put the objects below data/{}/erase-ledger/{}/ and their pages back from a version of the bucket or from \
                the recovery copy. The database itself is not refused for this, and must not be dropped for it. The section \"A ledger that \
                reads as empty\" of dev/architecture/erasure.md says how to go on", options.domain, options.database.simple()),
        ).with_database(options.database.to_string()));
    }

    /// The position of the erase this database's fold still owes a masking mark, if any. Where the mark already covers
    /// it, releases the publications that mark landed instead.
    async fn unmarked_erasure(&self) -> Result<Option<u64>> {
        let Some(position) = self.database.require_prefix()?.transactions.owed_notice().map(|owed| owed.at().0) else {
            return Ok(None);
        };
        if let Some(marks) = self.database.options.masking_marks.as_ref() {
            let erase = marks.read(self.database.options.database).await?.erase;
            if erasure_step::unmarked_already_covered(erase, position) && let Some(at) = erase {
                self.finish_mark_publication(at).await?;
                return Ok(None);
            }
        }
        Ok(Some(position))
    }

    /// Writes the owed ledger entry when the writer that committed the erase stopped before writing it, and always
    /// publishes its keys and advances and verifies its masking mark so recovery re-drives publication and marking.
    pub(super) async fn ensure_owed_ledger_entry(&self, position: u64) -> Result<()> {
        let ledger = self.database.erase_ledger();
        let publisher = Publisher { ledger: &ledger, epoch: self.seated_epoch()?, hot: None, wakes: false };
        self.publish_owed(&publisher, position).await.map(drop).map_err(untold)
    }

    /// Enters the erase at `position`, unless it is entered, and tells the descendants ([`owed_run`]). Answers the mark.
    ///
    /// Every mask publication runs in its own `Publishing` instance gating every unit (§2.10-H.16.1, HG6). A stopped
    /// publisher's instance is resumed by the next one.
    async fn publish_owed(&self, publisher: &Publisher<'_>, position: u64) -> std::result::Result<u64, Refusal<Anomaly>> {
        let first = owed_run::begin(position, publisher.hot.is_some());
        let Ok(end) = Box::pin(drive(first, |ask| async move {
            Ok::<_, Infallible>(match ask {
                Ask::Enter { at } => done(self.report_refused(at, self.write_ledger_entry(publisher.ledger, publisher.epoch, at).await)),
                Ask::Arm { at } => done(self.arm_owed(at, publisher.wakes).await),
                Ask::Settle { at } => self.settle_publication(at).await.into_settled(),
                Ask::Stand => done(match publisher.hot {
                    Some(hot) => hot.require_standing().await,
                    None => Ok(()),
                }),
                Ask::Mark { at } => self.publish_mask(publisher.ledger, at).await.map_or_else(Told::Failed, Told::Marked),
                Ask::Close(fence) => done(ForkFence::close(&fence, self.database.store.as_ref()).await),
            })
        })).await;
        end
    }

    async fn arm_owed(&self, position: u64, wakes: bool) -> Result<()> {
        self.arm_after_erase(position).await?;
        // No serving writer may remain to report this fold. An early fire sees a
        // prepared suffix and must retry until publication succeeds.
        if wakes && let Some(reporter) = &self.database.options.due_reporter {
            reporter.arm_erase(self.database.options.database, self.database.options.database).await?;
        }
        Ok(())
    }

    async fn settle_publication(&self, position: u64) -> Result<ForkFence> {
        let issuer = self.database.options.database;
        let mut fence = ForkFence::publication(self.database.family_lineage(), issuer, position);
        let instance = fence.open_publication(self.database.store.as_ref(), Vec::new()).await?;
        self.database.family_capture().settle_subtree(issuer, &instance).await?;
        Ok(fence)
    }

    /// Tells an operator of each attempt to publish the erase at `position` that its ledger, or an object of it or its recovery
    /// copy, refused. A retry does not end such a refusal by itself, and until it ends no writer of the database opens.
    fn report_refused<T>(&self, position: u64, published: Result<T>) -> Result<T> {
        use rtdb_blob::error::{CORRUPT_UNIT, ERASED_UNDER_VIEW, IMMUTABLE_OBJECT_CONFLICT, KEY_HOME_DAMAGED, UNIT_KEY_MISSING, UNIT_UNREADABLE};
        const STANDING: [rtdb_value::error::Code; 7] = [
            rtdb_erase_ledger::errors::ERASE_LEDGER, IMMUTABLE_OBJECT_CONFLICT, CORRUPT_UNIT, UNIT_UNREADABLE, UNIT_KEY_MISSING, ERASED_UNDER_VIEW,
            KEY_HOME_DAMAGED,
        ];
        if let Err(refused) = &published && STANDING.contains(&refused.code) {
            self.database.options.incidents.record(rtdb_observe::Incident::new(
                crate::incidents::OWED_ERASE_REFUSED_TOTAL, refused.code.name,
                format!("The committed erase at {position} cannot be published, and no writer opens the database until it is: {refused}. The \
                    section \"An owed erase that its ledger refuses\" of dev/architecture/erasure.md says what to do"),
            ).with_database(self.database.options.database.to_string()));
        }
        published
    }

    fn seated_epoch(&self) -> Result<AppendAuthority> {
        self.database.seat.phase.epoch().ok_or_else(rtdb_log::no_writer)
    }

    /// Writes the ledger entry the erase this writer committed at `position` owes, sealed as a publication of its own in
    /// the database's fork family, and advances the database's masking mark to it; nothing where it owes none. A
    /// retry adopts the create-only winner and resumes publication.
    pub(super) async fn write_owed_ledger_entry(&self, position: u64) -> Result<()> {
        if self.database.require_prefix()?.transactions.owed_notice().is_some_and(|owed| owed.at().0 == position) {
            self.ensure_owed_ledger_entry(position).await?;
        }
        Ok(())
    }

    /// Publishes the keys of the entry at `position` and raises the masking mark to it. Answers the mark that was read.
    async fn publish_mask(&self, ledger: &rtdb_erase_ledger::erase_ledger::EraseLedger, position: u64) -> Result<u64> {
        let owed = self.owed_at(position)?;
        let after = self.entered_after(owed);
        let issued = rtdb_erase_ledger::erase_ledger::Issued {
            time: owed.t_e(), requested_at: owed.requested_at(), ordinals: owed.erase_ordinals(), retained_copies: owed.retained_copies(), units: owed.units(), resolves: owed.resolves(),
            rows_owed: owed.rows_owed(), part_of: owed.part_of(),
            rows: rtdb_erase_ledger::erase_ledger::Rows { erased: owed.erased(), versions: owed.versions(), places: owed.places() },
        };
        self.report_refused(position, ledger.publish_and_mark(position, after, issued).await)
    }

    /// The database's one erase ledger for its installed writer.
    pub fn ledger(&self) -> rtdb_erase_ledger::erase_ledger::EraseLedger {
        self.database.erase_ledger()
    }

    /// Recovery releases the publications whose marks already landed (acc6f0928c's rule, kept).
    pub async fn finish_mark_publication(&self, through: u64) -> Result<()> {
        ForkFence::release_published(
            self.database.store.as_ref(), self.database.family_lineage(), self.database.options.database, through,
        ).await
    }

    /// Arms router retirement for a recorded erase before publishing its masking mark.
    pub async fn arm_after_erase(&self, position: u64) -> Result<()> {
        use rtdb_attachment::due::AfterErase;
        let Some(reporter) = &self.database.options.due_reporter else { return Ok(()) };
        let issuer = self.database.options.database;
        let entry = rtdb_erase_ledger::erase_ledger::entry(
            self.database.store.as_ref(), &self.database.options.domain, issuer, position,
        ).await?;
        let model_table = rtdb_index::generation::router_models_table();
        if entry.tables.iter().any(|(table, _)| *table == model_table) {
            reporter.arm_after_erase(issuer, AfterErase::router_retirement(issuer, position), issuer).await?;
        }
        Ok(())
    }

    fn owed_at(&self, position: u64) -> Result<&rtdb_catalog::Erase<rtdb_catalog::OwedNotice>> {
        self.database.require_prefix()?.transactions.owed_notice().filter(|owed| owed.at().0 == position)
            .ok_or_else(|| Anomaly::from_code(rtdb_erase_ledger::errors::ERASE_LEDGER, format!("The erase at {position} has no ledger notice")))
    }

    /// The entry the erase at `position` owes, derived from the committed record this database folded, written through
    /// the database's one ledger writer and sealed as a publication of `epoch`.
    async fn write_ledger_entry(
        &self, ledger: &rtdb_erase_ledger::erase_ledger::EraseLedger, epoch: AppendAuthority, position: u64,
    ) -> Result<()> {
        let owed = self.owed_at(position)?;
        let database = self.database.options.database;
        let publication = self.database.flush_read().publications_under(epoch)?.publication();
        rtdb_lineage::birth_records::require_recovery_bucket(publication.store.as_ref(), database).await?;
        let Some(scope) = ledger.scope_to_seal(position).await? else {
            let rows = rtdb_erase_ledger::erase_ledger::Rows { erased: owed.erased(), versions: owed.versions(), places: owed.places() };
            return ledger.put_lost_pages_back(publication.store.as_ref(), position, rows).await;
        };
        // The deadline is the receipt's own: the head's list drops one that passed, and an erase can be late when it commits.
        ledger.write_with_kept_totals(publication.store.as_ref(), rtdb_erase_ledger::erase_ledger::OwedEntry {
            after: self.entered_after(owed), erase_ordinals: owed.erase_ordinals().clone(), retained_copies: owed.retained_copies(),
            position, t_e: owed.t_e(), erase_by: owed.erase_by(), requested_at: owed.requested_at(), erased: owed.erased(), versions: owed.versions(), places: owed.places(), units: owed.units(),
            resolves: owed.resolves(), rows_owed: owed.rows_owed(), part_of: owed.part_of(), scope,
            inflight: self.database.options.erase_inflight,
        }, owed.kept_totals().clone(), owed.purged_generations().clone(), owed.custody_edep()).await
    }
}

impl ErasureView<'_> {
    /// Checks the erase acknowledgement bound for the erase whose receipt sits at `position`, after its entry, masking mark
    /// and ledger refresh have made it visible: a fresh keeper round, started after that, must place the instant before
    /// the erase's recorded in-flight deadline less the delivery margin (`EraseInflight::require_acknowledged`). Refuses
    /// `rtdb/erase-acknowledged-late` otherwise, and on a retry past that instant too: the erase stands, unacknowledged.
    /// An erase that reached no version and closed no unit owes no entry and hides nothing, so it needs no check.
    pub async fn require_acknowledgeable(&self, position: u64) -> AfterApply<()> {
        self.require_told(position).await?;
        let (store, domain, database) = (self.database.store.as_ref(), self.database.options.domain.as_str(), self.database.options.database);
        let Some(entry) = rtdb_erase_ledger::erase_ledger::written_entry(store, domain, database, position).await? else {
            return Ok(());
        };
        let time = self.database.keeper_time_source().ok_or_else(rtdb_log::no_writer)?;
        let now = time.witness_scope().await?;
        let inflight = entry.inflight()?;
        Ok(inflight.require_acknowledged(entry.t_e, now.witnessed_upper()).map_err(|refused| {
            // An adapter submit answers this as an outcome and not as an error, so the incident is raised here.
            self.database.options.incidents.record(rtdb_observe::Incident::new(
                crate::incidents::ERASE_ACKNOWLEDGED_LATE_TOTAL, refused.code.name,
                format!("The erase at {position} stands and is not acknowledged by its in-flight deadline"),
            ).with_database(database.to_string()));
            let refused = refused.with_context("position", position.into());
            match inflight.acknowledge_by(entry.t_e) {
                Some(by) => refused.with_context("acknowledge-by", by.0.into()),
                None => refused,
            }
        })?)
    }

    /// The domain's masking marks. A process without them can publish no erase, so it commits none.
    fn marks(&self) -> Result<&rtdb_erase_ledger::erase_ledger::MaskingMarks> {
        let options = &self.database.options;
        options.masking_marks.as_ref().ok_or_else(|| rtdb_erase_ledger::erase_ledger::unmarked_domain(options.database))
    }

    /// How far descendants are told of this database's erases, asked for the erase at `owed`.
    async fn told_mark(&self, owed: u64) -> Result<Option<u64>> {
        let database = self.database.options.database;
        // A mark only rises, so one that was read at or above the erase still answers for it.
        let read = self.database.erasure_reader.reading().and_then(|read| read.mark().newest(*database.as_bytes()));
        if read >= Some(owed) { return Ok(read); }
        Ok(self.marks()?.read(database).await?.erase)
    }

    /// The evidence a new root at `through` takes. The state must be applied through there. Refuses while the newest erase
    /// it folded owes its mark: a database opened from the root would hold no notice of that erase, report it, and leave
    /// its rows in every descendant. The caller finishes the erase first ([`ErasureWork::finish_owed_erasure`]).
    pub(super) async fn told_through(&self, through: Version) -> Result<ToldThrough> {
        let owed = self.database.require_prefix()?.transactions.owed_notice().map(|owed| owed.at().0);
        let mark = match owed { Some(owed) => self.told_mark(owed).await?, None => None };
        decision::told_through(DatabaseId::from_uuid(self.database.options.database), mark, owed, through.0).ok_or_else(|| {
            Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "An erase below the root owes its masking mark; the root is cut again later")
        })
    }

    /// Refuses to commit an erase while the newest one that the state folded owes its mark. So every erase finishes the one
    /// before it, and the notice of an erase proves that the one before it was told ([`decision::told_before`]). Refuses the
    /// first one too where the process has no masking marks.
    pub(super) async fn require_predecessor_told(&self) -> Result<()> {
        self.marks()?;
        let Some(owed) = self.database.require_prefix()?.transactions.owed_notice().map(|owed| owed.at().0) else { return Ok(()) };
        if decision::may_pass(self.told_mark(owed).await?, Some(owed)) { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::TRANSACTION_PENDING,
            "The erase before this one is not published yet; repeat the request under the same key"))
    }

    /// Refuses an erase whose entry the nodes that open this database might not hold in memory: no read can go without a mask,
    /// so an entry that is recorded cannot be left out later. A resolution of a family erase is no new erase and is not asked.
    pub(super) fn require_ledger_room(&self, erase: &rtdb_tx::transact::ResolvedTransact) -> Result<()> {
        self.require_room_for(erase.ledger_subjects())
    }

    /// [`Self::require_ledger_room`] for an erase that adds at most `added` subjects.
    pub(super) fn require_room_for(&self, added: usize) -> Result<()> {
        use rtdb_erase_ledger::erase_ledger::{LedgerRoom, SUBJECT_BYTES};

        let options = &self.database.options;
        let held = self.database.erasure_reader.held_subjects();
        let after = held.saturating_add(added);
        if LedgerRoom::of(after, options.erase_ledger_bytes) != LedgerRoom::Full { return Ok(()); }
        let bytes = |subjects: usize| (subjects as u64).saturating_mul(SUBJECT_BYTES);
        let refused = Anomaly::overloaded(rtdb_value::error::Overload::Erase, format!(
            "Nothing was erased, and a repeat changes nothing. The erase ledgers of the database and its ancestors hold {} bytes of memory \
            and this erase adds up to {}, but domainStorage.eraseLedgerBytes is {}. Raise it to at least {}, on nodes with twice \
            that execution memory, and repeat the request", bytes(held), bytes(added), options.erase_ledger_bytes, bytes(after),
        ));
        options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::ERASE_LEDGER_FULL_TOTAL, refused.code.name, refused.to_string(),
        ).with_database(options.database.to_string()));
        Err(refused)
    }

    /// Tells the operator that the ledgers grew from `before` subjects to a size that later stops erases. A new writer has
    /// read none before, so it tells again. A fork is told even where only its ancestors erase.
    pub(super) fn report_ledger_growth(&self, before: usize) {
        use rtdb_erase_ledger::erase_ledger::{LedgerRoom, SUBJECT_BYTES};

        let options = &self.database.options;
        let held = self.database.erasure_reader.held_subjects();
        let charged = self.database.erasure_reader.is_charged();
        let room_free = LedgerRoom::of(held, options.erase_ledger_bytes) == LedgerRoom::Free;
        if !erasure_step::ledger_growth_incident(held, before, charged, room_free) { return; }
        options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::ERASE_LEDGER_FILLING_TOTAL, rtdb_erase_ledger::errors::ERASE_LEDGER_BUDGET.name,
            format!("The erase ledgers of the database and its ancestors hold {} bytes of memory. New erases of the database are refused above \
                domainStorage.eraseLedgerBytes, which is {}. Its reads go on{}",
                (held as u64).saturating_mul(SUBJECT_BYTES), options.erase_ledger_bytes,
                if charged { "" } else { ", but this node has no memory left for these ledgers and holds them beyond its budget" }),
        ).with_database(options.database.to_string()));
    }

    /// Refuses to report the erase at `position` of this database's own log while its masking mark may still be owed: a
    /// caller that learns of the erase would find its rows in a descendant. The refusal is the one of a key still being
    /// decided, and always says that the write may have applied: this erase did. A writer finishes the erase first. Any
    /// other reader wakes nobody and answers this for as long as no writer is seated: a repeat of the write under its key
    /// needs one, and so ends the wait. Without a writer only a declared loss of the database and the disposal of an
    /// ended one raise the mark. A sealed segment and an End do not by themselves.
    /// An erase at or below the image this state was opened from is not asked: a root is published only over marked ones
    /// ([`Self::told_through`]). The birth root of a regional import is the exception, and regional import is closed.
    pub(super) async fn require_told(&self, position: u64) -> AfterApply<()> {
        let Some(owed) = self.database.require_prefix()?.transactions.owed_notice().map(|owed| owed.at().0) else { return Ok(()) };
        let told = self.told_mark(owed).await?;
        if !decision::may_tell(told, Some(owed), position) {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_PENDING,
                "The outcome under this key is not settled; repeat the request under the same key to settle it").into());
        }
        Ok(())
    }

    /// The fold and the ledger notice both use the transaction's receipt version and system time.
    /// A missing entry, even for a no-op without a notice, cannot extend a held read.
    pub(super) async fn recorded_deadline(&self, position: u64, admitted: Timestamp) -> Result<Timestamp> {
        let options = &self.database.options;
        let entry = rtdb_erase_ledger::erase_ledger::written_entry(
            self.database.store.as_ref(), &options.domain, options.database, position,
        ).await?.filter(|entry| entry.t_e == admitted).ok_or_else(|| {
            Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "The held read lacks a matching erase admission. Re-open it")
        })?;
        Ok(entry.inflight()?.deadline(entry.t_e))
    }

    /// `head` reading under the lineage erasures as last read, and re-reading its ancestors' masking once afresh for a
    /// key they do not explain.
    pub fn masked(&self, head: &HeadState) -> Result<HeadState> {
        mask_applied_head(head, &self.database.erasure_reader)
    }

    /// The δ_e of the erase at `erase`: its folded legal deadline; one whose deadline has passed is due now. Refuses
    /// where the fold holds none, as for an erase inherited through a fork.
    pub(super) fn erasure_deadline(&self, erase: Version) -> Result<Timestamp> {
        let deadline = self.database.require_prefix()?.transactions.head().meta.erase_by(erase.0);
        rtdb_reclaim::retirement_deadline(deadline).ok_or_else(|| rtdb_value::error::Anomaly::from_code(
            crate::errors::ERASURE_DEADLINE_UNKNOWN, format!("The erase at {} has no legal deadline", erase.0),
        ))
    }

    /// The earliest legal deadline of the own erases that still owe their physical erasure, `None` where none does.
    ///
    /// The head closes an erase at its deadline and forgets when that was. So the ledger is asked for the closed ones, and an
    /// overdue one counts until its receipt is published. Where the ledger does not answer, or does not know the last closed
    /// one, the closed ones count as owed: the head's time is past each of their deadlines.
    pub(super) async fn earliest_owed_deadline(&self) -> Result<Option<Timestamp>> {
        let head = self.database.require_prefix()?.transactions.head();
        let open = head.meta.earliest_erase_by(u64::MAX);
        let options = &self.database.options;
        let (Some(closed), Some(marks)) = (head.meta.closed_own_erase(), options.masking_marks.as_ref()) else { return Ok(open) };
        let overdue = match self.earliest_overdue(marks, closed).await {
            Ok(overdue) => overdue,
            Err(error) => {
                tracing::warn!(code = %error.code, database = %options.database,
                    "The erase ledger did not show whether the closed erases settled, so they count as owed");
                Some(head.meta.head().system_time)
            }
        };
        Ok(open.into_iter().chain(overdue).min())
    }

    /// The earliest legal deadline of the own erases through the closed one at `closed` that did not settle. Refuses where the
    /// ledger does not account for that one, because its entry was lost or is not published yet.
    async fn earliest_overdue(&self, marks: &rtdb_erase_ledger::erase_ledger::MaskingMarks, closed: Version) -> Result<Option<Timestamp>> {
        use erasure_step::{OverdueAction, UnsettledTag};
        use rtdb_erase_ledger::erase_ledger::Unsettled;

        let unsettled = marks.earliest_unsettled(self.database.store.as_ref(), self.database.options.database, closed).await?;
        let (tag, due) = match unsettled {
            Unsettled::Nothing => (UnsettledTag::Nothing, None),
            Unsettled::Due(due) => (UnsettledTag::Due, Some(due)),
            Unsettled::NotEntered => (UnsettledTag::NotEntered, None),
        };
        let born_below = if matches!(tag, UnsettledTag::NotEntered) {
            self.born_at().await?.is_some_and(|born| born < closed)
        } else { false };
        match erasure_step::overdue_unsettled_action(tag, born_below) {
            OverdueAction::None => Ok(None),
            OverdueAction::ReturnDue => Ok(due),
            OverdueAction::MissingLedgerEntry => Err(Anomaly::from_code(
                rtdb_erase_ledger::errors::ERASE_LEDGER,
                format!("The erase ledger does not account for the closed erase at {}", closed.0),
            )),
        }
    }

    async fn is_collection_pending(
        &self, root_moved: bool, raised: Option<rtdb_fold_persisted::history::RaisedFloor>, disposition: crate::due::Disposition,
    ) -> Result<bool> {
        let Some(raised) = raised else {
            return Ok(erasure_step::floor_collection_pending(root_moved, false, false, false, false, false, false));
        };
        let Some(seat) = self.database.db_log.seat() else {
            return Ok(erasure_step::floor_collection_pending(root_moved, true, false, false, false, false, false));
        };
        let Ok(head) = seat.log.observe_head().await else {
            return Ok(erasure_step::floor_collection_pending(root_moved, true, true, false, false, false, false));
        };
        if disposition == crate::due::Disposition::Serving && !seat.matches_observed(&head) {
            return Err(rtdb_log::no_writer());
        }
        let (has_history, time_behind, collected_below) = floor_history_flags(&head.head, raised);
        Ok(erasure_step::floor_collection_pending(root_moved, true, true, true, has_history, time_behind, collected_below))
    }

    /// Derives this database's whole [`rtdb_attachment::due::DueSet`] at its folded head via Pass D's pure
    /// [`rtdb_reclaim::due_items`] (`DueItem::{Erase, Collect, Dispose}`).
    pub async fn due_report(
        &self,
        root_moved: bool,
        disposition: crate::due::Disposition,
    ) -> Result<(rtdb_attachment::due::ReportPosition, rtdb_attachment::due::DueSet)> {
        let state = self.database.require_prefix()?;
        let through = Lsn(state.head.0);
        let writer_epoch = self.database.seat.phase.epoch().map_or(0, |a| a.epoch.0);
        let meta = &state.transactions.head().meta;
        let database = self.database.options.database;
        let owed_erases = self.earliest_owed_deadline().await?.map(|due| (database, due)).into_iter().collect();
        let collection_pending = self.is_collection_pending(root_moved, meta.raised_floor(), disposition).await?;
        let evidence = rtdb_reclaim::DueEvidence { database, owed_erases, collection_pending, ending: None, disposal_remaining: false };
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        let catalog = state.transactions.head().catalog();
        let earliest_receipt_reclamation_micros = if catalog.table_catalog().entry(&receipts).is_some() {
            let tries = catalog.tries(&receipts).await?;
            rtdb_maintenance::jobs::ReceiptWork::from_files(&tries, None).next_witness.map(|h| h.0)
        } else {
            None
        };
        let extra = crate::due::DeriveInput {
            earliest_pin_expiry_micros: meta.live_pins(None).map(|(_, pin)| pin.expires.0).min(),
            row_expiry_micros: self.database.row_expiry_due(),
            earliest_receipt_reclamation_micros,
            has_unfinished_erase: meta.open_held_copies().is_some()
                || disposition == crate::due::Disposition::Serving
                    && self.database.erasure_reader.reading().is_none_or(|read| read.erasures().has_unresolved()),
            ..crate::due::DeriveInput::default()
        };
        let set = crate::due::derive_from_reclaim(&evidence, &extra, disposition);
        Ok((rtdb_attachment::due::ReportPosition::sealed(writer_epoch, through), set))
    }

    /// Reports this database's current [`rtdb_attachment::due::DueSet`] to Pass C's [`crate::due::DueReporter`].
    /// Requires active writer authority both before and after awaits so a withdrawn or superseded writer never emits a
    /// stale or epoch-zero report. A failure is logged as an incident rather than the caller's error: the commit is
    /// durable and the next reclaim pass or control-plane tend reports again.
    pub async fn report_due(&self) {
        if let Err(error) = self.report_owed().await {
            tracing::error!(
                metric = "rtdb_obligation_arm_failed", db_id = %self.database.options.database, code = %error.code.name,
                "The control plane did not accept this database's due report",
            );
        }
    }

    fn seat_fenced(&self) -> bool {
        self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen())
    }

    fn authority_epoch(&self) -> Option<u64> {
        self.database.authority().ok().map(|live| live.epoch.0)
    }

    /// [`Self::report_due`] for a caller that has to know. False where this writer may not report any more: its successor does.
    async fn report_owed(&self) -> Result<bool> {
        let Some(reporter) = self.database.options.due_reporter.clone() else { return Ok(true) };
        let Some(expected) = self.authority_epoch() else { return Ok(false) };
        if !erasure_step::report_authority_valid(true, self.seat_fenced()) {
            return Ok(false);
        }
        let (position, set) = self.due_report(false, crate::due::Disposition::Serving).await?;
        if !erasure_step::report_still_valid(self.authority_epoch(), expected, position.head_version, self.seat_fenced()) {
            return Ok(false);
        }
        reporter.report(self.database.options.database, position, &set).await.map(|()| true)
    }

    /// Arms the due that has a writer of this database finish the erase that this one is about to record, or remove the copies
    /// ahead of it. It stands before the first record, because nobody may ask for the database again if this process stops.
    /// Its act is [`ErasureWork::finish_erases`]. A process without a control plane has no dues, and its next opening finishes the erase.
    pub(super) async fn arm_unfinished_erase(&self) -> Result<()> {
        match &self.database.options.due_reporter {
            Some(reporter) => reporter.arm_held_copies(self.database.options.database).await,
            None => Ok(()),
        }
    }

    /// Reports an immediate Erase due item for `issuer` through Pass C's [`crate::due::DueReporter`]
    /// via [`rtdb_reclaim::due_items`]. Arming it again arms the same due, and one that fires meanwhile fires again. It runs the
    /// same pass as the due of the erase itself, which judges its deadline by the ledger entry and tells the operator of a late one.
    async fn arm_erasure(&self, issuer: Uuid) -> Arming {
        let Some(reporter) = self.database.options.due_reporter.clone() else { return Arming::Nobody };
        match reporter.arm_erase(issuer, self.database.options.database).await {
            Ok(()) => Arming::Armed,
            Err(error) => {
                let refused = reporter.refuses_for_good(&error);
                tracing::error!(code = %error.code, %issuer, database = %self.database.options.database, refused,
                    "The erase job that this database's root owes was not armed");
                if refused { Arming::Refused } else { Arming::Unknown }
            }
        }
    }
}
