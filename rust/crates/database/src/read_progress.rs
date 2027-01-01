use rtdb_adapter_feeds::read_progress::read_progress_step;
use std::{future::Future, sync::Arc, time::Duration};

use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use bijection_effects::{Monotonic, Tick};
#[cfg(test)]
use rtdb_fold_persisted::HeadState;
use rtdb_fold_core::{erasure::LineageErasures};
use rtdb_fold_core::erasure::{EraseBasis, require_within};
use rtdb_log::{RtdbLog, StorageRefusal};
use rtdb_writer::AppliedWatch;
use rtdb_value::error::{public, Anomaly, ConflictKind, Kind, NotFoundKind, Result};
use rtdb_value::timestamp::Timestamp;
use rtdb_query::sections::read::{PageLoss, PageTold, page_told};
use tokio::sync::watch;

use crate::replica::AppliedHead;
pub(crate) const READ_CUT_WAIT: Duration = Duration::from_secs(30);

/// Progress of an attached database, without a lease on the attachment.
pub struct AppliedProgress(Applied);

enum Applied {
    Seat(AppliedWatch),
    /// A replica drives its own log reads and publishes what it applied. A record that it has not published is no progress
    /// here: a waiter that asked the log for one would find it again at once, for as long as the replica holds it back.
    Replica { clock: std::sync::Arc<dyn bijection_effects::Monotonic>, applied: watch::Receiver<AppliedHead>, seen: (Lsn, bool) },
}

/// What a waiter for a replica can notice: the position it published, and that it follows no further.
fn published(head: &AppliedHead) -> (Lsn, bool) { (head.position, head.ended) }

impl AppliedProgress {
    pub(crate) fn watch(applied: AppliedWatch) -> Self {
        Self(Applied::Seat(applied))
    }

    pub(crate) fn follow(clock: std::sync::Arc<dyn bijection_effects::Monotonic>, applied: watch::Receiver<AppliedHead>) -> Self {
        let seen = published(&applied.borrow());
        Self(Applied::Replica { clock, applied, seen })
    }

    pub fn mark_seen(&mut self) {
        match &mut self.0 {
            Applied::Seat(applied) => applied.mark_seen(),
            Applied::Replica { applied, seen, .. } => *seen = published(&applied.borrow()),
        }
    }

    pub async fn changed(&mut self, until: Tick) -> Result<()> {
        let clock = match &mut self.0 {
            Applied::Seat(applied) => return applied.changed(until).await,
            Applied::Replica { clock, .. } => clock.clone(),
        };
        until_deadline(clock.as_ref(), until, self.local_changed()).await
    }

    pub async fn local_changed(&mut self) -> Result<()> {
        match &mut self.0 {
            Applied::Seat(applied) => applied.local_changed().await,
            Applied::Replica { applied, seen, .. } => applied.wait_for(|head| {
                let (pos, ended) = published(head);
                read_progress_step::replica_progress_changed(pos.0, ended, seen.0.0, seen.1)
            }).await
                .map(drop).map_err(|_| crate::replica::replica_closed()),
        }
    }
}

/// Progress that can admit a statement cut, whether it names a raw or a projected position.
pub(crate) enum ReadCutProgress {
    Replica(watch::Receiver<AppliedHead>),
    Attachment(AppliedProgress),
    /// A cut view's head never advances (`CutView` CV2): a cut above it refuses at once.
    Fixed,
}

async fn until_deadline(clock: &dyn Monotonic, deadline: Tick, progress: impl Future<Output = Result<()>>) -> Result<()> {
    tokio::select! {
        biased;
        changed = progress => changed,
        () = clock.sleep_until(deadline) => Ok(()),
    }
}

impl ReadCutProgress {
    fn prepare_cut_attempt(&mut self) -> bool {
        use read_progress_step::CutProgressKind;
        let (kind, ended, fault) = match self {
            Self::Replica(applied) => {
                let state = applied.borrow_and_update();
                (CutProgressKind::Replica, state.ended, state.fault.is_some())
            }
            Self::Attachment(applied) => {
                applied.mark_seen();
                (CutProgressKind::Attachment, false, false)
            }
            Self::Fixed => (CutProgressKind::Fixed, false, false),
        };
        read_progress_step::cut_progress_can_advance(kind, ended, fault)
    }

    async fn mark_attempt(&mut self) -> bool {
        let can_advance = self.prepare_cut_attempt();
        if rtdb_buggify::buggify!("database::stall_after_progress_mark") {
            rtdb_effects::yield_now().await;
        }
        can_advance
    }

    pub(crate) async fn admit<T, F>(
        &mut self, clock: &dyn Monotonic, wait: Duration, mut try_cut: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let deadline = clock.now().saturating_add(wait);
        loop {
            if let Some(result) = self.cut_attempt(clock, deadline, &mut try_cut).await { return result; }
            self.changed(clock, deadline).await?;
        }
    }

    async fn cut_attempt<T, F: Future<Output = Result<T>>>(
        &mut self, clock: &dyn Monotonic, deadline: Tick, try_cut: &mut impl FnMut() -> F,
    ) -> Option<Result<T>> {
        // Mark before capture so an advance racing with the cut check can wake it.
        let can_advance = self.mark_attempt().await;
        let result = try_cut().await;
        let ahead = result.as_ref().is_err_and(|error| error.has_detail(public::BASIS_AHEAD));
        (!read_progress_step::cut_admit_should_wait(ahead, can_advance, clock.now() < deadline)).then_some(result)
    }

    async fn changed(&mut self, clock: &dyn Monotonic, deadline: Tick) -> Result<()> {
        match self {
            // The replica drives its own log reads. A record waiting to be folded is not apply progress.
            Self::Replica(applied) => until_deadline(clock, deadline, async {
                applied.changed().await.map_err(|_| crate::replica::replica_closed())
            }).await,
            Self::Attachment(applied) => applied.changed(deadline).await,
            Self::Fixed => Ok(()),
        }
    }
}

/// The end of the log, read after a caller asked whether an attached mirror still agrees with it.
#[derive(Clone, Copy)]
pub(crate) struct MirrorEvidence(Lsn);

impl MirrorEvidence {
    pub(crate) async fn probe(log: &dyn RtdbLog, database: DatabaseId) -> Result<Self> {
        log.tip(database).await.map(Self).map_err(StorageRefusal::anomaly)
    }

    /// Whether the log ends at `position`, which the mirror applied. A log that ends below it moved backwards.
    pub(crate) fn agrees_through(self, position: Lsn) -> Result<bool> {
        if self.0 < position { return Err(rtdb_log::errors::tip_regressed(self.0, position)); }
        Ok(self.0 == position)
    }
}

/// What one piece of work in flight reads under: the head it was opened at and the masks it holds.
#[derive(Clone, Debug)]
pub struct InflightBasis {
    head: rtdb_storage_encoding::coord::Cut,
    restore: Option<rtdb_storage_encoding::coord::Version>,
    masks: Arc<LineageErasures>,
}

/// The immutable family baseline of an open change feed.
pub struct FeedFamilyBasis(pub(crate) Arc<LineageErasures>);

pub enum FeedAdvance {
    Applied,
    FamilyMaskAdvanced,
}

pub use rtdb_fold_core::errors::ERASED_SINCE_BASIS;

/// Whether `error` says that an erase outran the masks of a read. A new read at a fresh basis takes the masks again.
/// An error that came over gRPC has the code of its kind and keeps the name of this one beside it, so the name decides.
pub fn erased_since_basis(error: &Anomaly) -> bool { error.busy_code() == Some(ERASED_SINCE_BASIS.name) }

/// Only these causes invalidate a continuation. A new basis also takes fresh erase masks.
fn loss_kind(error: &Anomaly) -> read_progress_step::PageLossKindTag {
    use read_progress_step::PageLossKindTag;
    match (&error.kind, error.code.detail) {
        (Kind::Conflict(ConflictKind::EraseRetired), _) => PageLossKindTag::EraseRetired,
        (Kind::Conflict(ConflictKind::CutUndone | ConflictKind::IncarnationChanged), _) => PageLossKindTag::Restored,
        (Kind::Conflict(ConflictKind::RankedContinuationStale), _) => PageLossKindTag::RankedStale,
        (Kind::NotFound(NotFoundKind::NotRetained), _) | (_, Some(public::CUT_RETIRED | public::INVALID_READ_WITNESS)) =>
            PageLossKindTag::RetiredOrWitness,
        _ => PageLossKindTag::Other,
    }
}

fn page_loss(error: &Anomaly) -> Option<PageLoss> {
    read_progress_step::page_loss_from_tag(erased_since_basis(error), loss_kind(error)).map(|loss| match loss {
        read_progress_step::PageLossTag::Erased => PageLoss::Erased,
        read_progress_step::PageLossTag::Retired => PageLoss::Retired,
        read_progress_step::PageLossTag::Restored => PageLoss::Restored,
        read_progress_step::PageLossTag::Differs => PageLoss::Differs,
    })
}

/// The error that a read hears for `error`. One that goes on from an earlier page (`continues`) hears one refusal for each event
/// that ends the page, and the log has the cause.
pub fn page_refusal(continues: bool, error: Anomaly) -> Anomaly {
    let loss = page_loss(&error);
    match page_told(continues, loss) {
        PageTold::AsItIs => error,
        PageTold::BeginAgain => {
            tracing::info!(cause = ?loss, "A page could not be continued");
            rtdb_read::query::page_ended()
        }
    }
}

/// The answer of `read`, which admits, captures and reads on its own. It runs once more where an erase outran the masks of its
/// first run, because nothing of that run left the server. What the first run counted into `report` is dropped.
pub(crate) async fn read_past_erase<T, F: Future<Output = Result<T>>>(
    report: Option<&rtdb_query::sections::read::ReadReport>, read: impl Fn() -> F,
) -> Result<T> {
    let first = read().await;
    let is_erased = first.as_ref().is_err_and(erased_since_basis);
    if read_progress_step::read_past_erase_retries(first.is_err(), is_erased) {
        if let Some(report) = report { report.discard(); }
        return read().await;
    }
    first
}

impl InflightBasis {
    pub fn of(basis: &impl EraseBasis) -> Self {
        let (head, restore) = basis.erase_head();
        Self { head, restore, masks: basis.erase_masks() }
    }

    pub(crate) fn require_family_unchanged(&self, masks: &LineageErasures) -> Result<()> {
        if masks.family_advanced_since(&self.masks) {
            return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "The held read missed a fork-family erasure; re-open it"));
        }
        Ok(())
    }

    fn ledger_deadline(&self, masks: &Arc<LineageErasures>) -> Result<Option<Timestamp>> {
        if Arc::ptr_eq(masks, &self.masks) { return Ok(None); }
        masks.earliest_unheld_deadline(&self.masks)
    }
}

/// Checks outstanding in-flight erasures against fresh signed keeper time: the work is served only while the witnessed
/// upper bound lies strictly before the earliest missed deadline less [`rtdb_fold_core::erasure::EraseInflight::DELIVERY_MARGIN`], so its round
/// provably began with enough margin to finish delivery before the deadline (X-7, per answer).
pub(crate) async fn check_erased_since(
    database: &crate::DatabaseHandle, basis: &InflightBasis,
) -> Result<rtdb_domain::region_answer::RegionServed> {
    let writes = &database.writes;
    let (meta, own_deadline, keeper_time, masks, own_retired, ancestor_retired) =
        writes.erase_inflight(basis.head, basis.restore).await?;
    basis.require_family_unchanged(&masks)?;
    check_retirements(writes, basis, &meta, own_retired, ancestor_retired).await?;
    let ledger = basis.ledger_deadline(&masks)?;
    let deadline = crate::handle_step::delivery_deadline(own_deadline.map(|t| t.0), ledger.map(|t| t.0));
    check_delivery_time(keeper_time.as_ref(), deadline.map(Timestamp)).await?;
    database.require_region()
}

async fn check_retirements(
    writes: &crate::WriterHandle, basis: &InflightBasis, meta: &rtdb_fold_persisted::history::DbHead,
    own: Option<Option<u64>>, ancestors: Vec<(uuid::Uuid, Option<Option<u64>>)>,
) -> Result<()> {
    use rtdb_erase_ledger::retirement;
    let mut site = check_own_retirement(writes, basis.head.position(), own).await?;
    for (ancestor, (id, observed)) in meta.ancestors().iter().zip(ancestors) {
        let retired = ancestor_frontier(writes, &mut site, id, observed).await?;
        let read = basis.masks.ancestor_read_through_entry(ancestor.database_id);
        if read_progress_step::ancestor_retired_past_read(retired, read) {
            return Err(retirement::erase_retired());
        }
    }
    Ok(())
}

async fn check_own_retirement(
    writes: &crate::WriterHandle, position: u64, observed: Option<Option<u64>>,
) -> Result<Option<rtdb_writer::EraseSite>> {
    use rtdb_erase_ledger::retirement;
    if let Some(retired) = observed {
        retirement::require_observed_basis(retired, position)?;
        return Ok(None);
    }
    let site = writes.erase_site().await?;
    retirement::require_basis(&site.store, &site.domain, site.database, position).await?;
    Ok(Some(site))
}

async fn ancestor_frontier(
    writes: &crate::WriterHandle, site: &mut Option<rtdb_writer::EraseSite>,
    id: uuid::Uuid, observed: Option<Option<u64>>,
) -> Result<Option<u64>> {
    if let Some(retired) = observed { return Ok(retired); }
    let s = match site {
        Some(s) => s,
        None => site.insert(writes.erase_site().await?),
    };
    Ok(rtdb_erase_ledger::retirement::frontier(&s.store, &s.domain, id).await?.map(|record| record.through))
}

async fn check_delivery_time(keeper_time: &dyn RtdbLog, deadline: Option<Timestamp>) -> Result<()> {
    let Some(deadline) = deadline else { return Ok(()) };
    let witnessed = keeper_time.time_window().await;
    match witnessed {
        Ok(now) => {
            require_within(deadline, rtdb_domain::lapse::WitnessedUpper::from_widened(now.upper()))?;
            Ok(())
        }
        Err(error) => Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS, format!(
            "This work's basis predates an erase whose in-flight deadline is {}, and no keeper witness places it before it ({}): re-open it",
            deadline.0, error.code))),
    }
}

#[cfg(test)]
#[test]
fn mirror_evidence_rejects_a_regressed_log_and_reports_records_above_the_mirror() {
    let evidence = MirrorEvidence(Lsn(12));
    assert!(evidence.agrees_through(Lsn(12)).unwrap());
    assert!(!evidence.agrees_through(Lsn(10)).unwrap());
    assert_eq!(evidence.agrees_through(Lsn(13)).unwrap_err().code.name, "rtdb/log-regressed");
}

#[cfg(test)]
#[test]
fn a_new_closure_constrains_delivery_without_an_own_erase() {
    let basis = InflightBasis { head: rtdb_storage_encoding::coord::Cut::new([1; 16], 7), restore: None, masks: Arc::default() };
    assert_eq!(basis.ledger_deadline(&basis.masks).unwrap(), None);
    let mut masks = LineageErasures::default();
    masks.close_units([[1; 32]], Timestamp(50));
    masks.close_units([[2; 32]], Timestamp(40));
    assert_eq!(basis.ledger_deadline(&Arc::new(masks)).unwrap(), Some(Timestamp(40)));
}

#[cfg(test)]
#[test]
fn an_empty_erase_suffix_requires_the_captured_history() {
    use rtdb_storage_encoding::coord::{Cut, SpaceId, Version};
    let store = rtdb_unit_store::memory::writer();
    let head = HeadState::empty(SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]),
        &store, rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        Default::default(), rtdb_keys::memory::lineage_keys());
    let captured = InflightBasis::of(&head);
    assert!(head.erases_since(captured.head, captured.restore).unwrap().is_empty());
    for stale in [
        InflightBasis { head: Cut::new([2; 16], 0), ..captured.clone() },
        InflightBasis { head: Cut::new([1; 16], 1), ..captured.clone() },
        InflightBasis { restore: Some(Version(1)), ..captured },
    ] {
        assert!(head.erases_since(stale.head, stale.restore).is_err());
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_read_that_an_erase_outran_runs_once_more_and_then_refuses() {
    let outran = || Anomaly::from_code(ERASED_SINCE_BASIS, "An erase outran the read");
    let other = || Anomaly::from_code(crate::errors::OPERATION_CANCELLED, "Operation was cancelled");
    for (refusals, runs, answers) in [(0, 1, true), (1, 2, true), (2, 2, false)] {
        let ran = std::cell::Cell::new(0);
        let answer = read_past_erase(None, || async {
            ran.set(ran.get() + 1);
            if ran.get() <= refusals { Err(outran()) } else { Ok(()) }
        }).await;
        assert_eq!((ran.get(), answer.is_ok()), (runs, answers));
        assert!(answer.err().is_none_or(|error| erased_since_basis(&error)));
    }
    let ran = std::cell::Cell::new(0);
    let refused = read_past_erase::<(), _>(None, || async {
        ran.set(ran.get() + 1);
        Err(other())
    }).await.unwrap_err();
    assert_eq!((ran.get(), refused.code), (1, crate::errors::OPERATION_CANCELLED));
}

#[async_trait::async_trait]
impl rtdb_adapter_feeds::feeds::AttachmentProgress for AppliedProgress {
    fn mark_seen(&mut self) { AppliedProgress::mark_seen(self); }

    async fn changed(&mut self, until: Tick) -> Result<()> {
        AppliedProgress::changed(self, until).await
    }
}
