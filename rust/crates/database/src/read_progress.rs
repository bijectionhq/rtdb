use rtdb_adapter_feeds::read_progress::read_progress_step;
use std::{future::Future, sync::Arc, time::Duration};

use rtdb_log::physical::Lsn;
use logkeeper_effects::{Monotonic, Tick};
#[cfg(test)]
use rtdb_fold_persisted::HeadState;
use rtdb_fold_core::{erasure::LineageErasures};
use rtdb_fold_core::erasure::{EraseBasis, require_within};
use rtdb_log::{AppliedWatch, FreshProbe, QuorumHead};
use rtdb_value::error::{
    Anomaly, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind,
    Kind, NotFoundKind, Result, RouteRefusal, UnavailableKind, UnsupportedKind,
};
use rtdb_value::timestamp::Timestamp;
use rtdb_typed_engine::read::{PageLoss, PageTold, page_told};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::replica::AppliedHead;
pub(crate) const READ_CUT_WAIT: Duration = Duration::from_secs(30);

/// Progress of an attached database, without a lease on the attachment.
pub struct AppliedProgress(Applied);

enum Applied {
    Seat(AppliedWatch),
    /// A replica drives its own log reads and publishes what it applied. A record that it has not published is no progress
    /// here: a waiter that asked the log for one would find it again at once, for as long as the replica holds it back.
    Replica { clock: std::sync::Arc<dyn logkeeper_effects::Monotonic>, applied: watch::Receiver<AppliedHead>, seen: (Lsn, bool) },
}

/// What a waiter for a replica can notice: the position it published, and that it follows no further.
fn published(head: &AppliedHead) -> (Lsn, bool) { (head.position, head.ended) }

impl AppliedProgress {
    pub(crate) fn watch(applied: AppliedWatch) -> Self {
        Self(Applied::Seat(applied))
    }

    pub(crate) fn follow(clock: std::sync::Arc<dyn logkeeper_effects::Monotonic>, applied: watch::Receiver<AppliedHead>) -> Self {
        let seen = published(&applied.borrow());
        Self(Applied::Replica { clock, applied, seen })
    }

    pub fn mark_seen(&mut self) {
        match &mut self.0 {
            Applied::Seat(applied) => applied.mark_seen(),
            Applied::Replica { applied, seen, .. } => *seen = published(&applied.borrow()),
        }
    }

    pub async fn changed(&mut self, until: Instant) -> Result<()> {
        let clock = match &mut self.0 {
            Applied::Seat(applied) => return applied.changed(until).await,
            Applied::Replica { clock, .. } => clock.clone(),
        };
        tokio::select! {
            biased;
            changed = self.local_changed() => changed,
            () = clock.sleep_until(Tick::from_std(until.into_std())) => Ok(()),
        }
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

impl ReadCutProgress {
    fn prepare_cut_attempt(&mut self) -> bool {
        match self {
            Self::Replica(applied) => {
                let state = applied.borrow_and_update();
                let _ = read_progress_step::replica_can_advance(state.ended, state.fault.is_some());
                read_progress_step::cut_progress_can_advance(
                    read_progress_step::CutProgressKind::Replica,
                    state.ended,
                    state.fault.is_some(),
                )
            }
            Self::Attachment(applied) => {
                applied.mark_seen();
                read_progress_step::cut_progress_can_advance(
                    read_progress_step::CutProgressKind::Attachment,
                    false,
                    false,
                )
            }
            Self::Fixed => read_progress_step::cut_progress_can_advance(
                read_progress_step::CutProgressKind::Fixed,
                false,
                false,
            ),
        }
    }

    pub(crate) async fn admit<T, F>(
        &mut self, clock: &dyn Monotonic, wait: Duration, mut try_cut: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let deadline = clock.now().saturating_add(wait);
        loop {
            // Mark before capture so an advance racing with the cut check can wake it.
            let can_advance = self.prepare_cut_attempt();
            if rtdb_buggify::buggify!("database::stall_after_progress_mark") {
                rtdb_effects::yield_now().await;
            }
            let result = try_cut().await;
            let basis_ahead = result.as_ref().is_err_and(|error| error.is(&Kind::Busy(BusyKind::BasisAhead)));
            if read_progress_step::cut_admit_should_wait(basis_ahead, can_advance, clock.now() < deadline) {
                self.changed(clock, deadline).await?;
                continue;
            }
            return result;
        }
    }

    async fn changed(&mut self, clock: &dyn Monotonic, deadline: Tick) -> Result<()> {
        match self {
            // The replica drives its own log reads. A record waiting to be folded is not apply progress.
            Self::Replica(applied) => tokio::select! {
                biased;
                changed = applied.changed() => changed.map_err(|_| crate::replica::replica_closed()),
                () = clock.sleep_until(deadline) => Ok(()),
            },
            Self::Attachment(applied) => applied.changed(tokio::time::Instant::from_std(deadline.into_std())).await,
            Self::Fixed => Ok(()),
        }
    }
}

/// Evidence that an attached mirror still agrees with the live read quorum.
#[derive(Clone, Copy)]
pub(crate) struct MirrorEvidence(QuorumHead);

impl MirrorEvidence {
    pub(crate) async fn probe(source: &FreshProbe) -> Result<Self> {
        source.quorum_head().await.map(Self)
    }

    pub(crate) fn agrees_through(self, position: Lsn) -> Result<bool> {
        self.0.agrees_through(position)
    }
}

/// What one piece of work in flight reads under: the head it was opened at and the masks it holds.
#[derive(Clone, Debug)]
pub struct InflightBasis {
    head: rtdb_value::coord::Cut,
    restore: Option<rtdb_value::coord::Version>,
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

fn conflict_loss_tag(kind: &ConflictKind) -> read_progress_step::PageLossKindTag {
    use read_progress_step::PageLossKindTag;
    match kind {
        // An entry retires only after its erase, so a page that needs one is older than an erase.
        ConflictKind::EraseRetired => PageLossKindTag::EraseRetired,
        ConflictKind::CutUndone | ConflictKind::IncarnationChanged => PageLossKindTag::Restored,
        ConflictKind::RankedContinuationStale => PageLossKindTag::RankedStale,
        ConflictKind::Conflict | ConflictKind::OptimisticConflict | ConflictKind::SerializationFailure
            | ConflictKind::AssertFailed | ConflictKind::PreparedQueryOutOfDate | ConflictKind::FusionImageConflict
            | ConflictKind::ReadExpired | ConflictKind::KeyConflict | ConflictKind::PublicationMoved { .. }
            | ConflictKind::PublicationAbandoned { .. } | ConflictKind::StagedErased { .. }
            | ConflictKind::StagedRestored { .. } | ConflictKind::RetryUnverifiable { .. } | ConflictKind::RetryBirthRebound
            | ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace | ConflictKind::Suspended
            | ConflictKind::HeadMoved | ConflictKind::Fenced | ConflictKind::WriterEpochStale | ConflictKind::Quarantined
            | ConflictKind::NameTaken | ConflictKind::ForkReservationMissing | ConflictKind::ForkAttachSelected
            | ConflictKind::ForkDiscardSelected | ConflictKind::ForkIdSpent | ConflictKind::BirthEndedUnborn
            | ConflictKind::BirthPoolUncovered | ConflictKind::RestoreGivenUp | ConflictKind::LedgerOvertaken
            | ConflictKind::ClockRefused | ConflictKind::SuccessorMoved | ConflictKind::LossRefuted
            | ConflictKind::StandingState | ConflictKind::Erased { .. } | ConflictKind::GenerationBelowFloor
            | ConflictKind::UnitErasedSinceDecision | ConflictKind::Expired | ConflictKind::RowAbsent
            | ConflictKind::Duplicate | ConflictKind::CapacityExceeded | ConflictKind::ReservationStockExhausted(_)
            | ConflictKind::GenerationEnded | ConflictKind::PoolNotEmpty | ConflictKind::PoolClosed
            | ConflictKind::GrantRootRotationStale | ConflictKind::ShardLate | ConflictKind::FenceValueChanged
            | ConflictKind::FencesUnconfirmed | ConflictKind::FenceLineageSuperseded | ConflictKind::GlobalChanged
            | ConflictKind::HoldGated | ConflictKind::FenceRebuildConflict => PageLossKindTag::Other,
    }
}

fn non_conflict_loss_tag(kind: &Kind) -> read_progress_step::PageLossKindTag {
    use read_progress_step::PageLossKindTag;
    match kind {
        Kind::NotFound(NotFoundKind::CutRetired | NotFoundKind::NotRetained)
        | Kind::Incorrect(IncorrectKind::InvalidReadWitness) => PageLossKindTag::RetiredOrWitness,
        Kind::Incorrect(IncorrectKind::Invalid | IncorrectKind::ProtocolViolation
            | IncorrectKind::TransactionCharacteristicsFixed | IncorrectKind::NumericValueOutOfRange
            | IncorrectKind::InputOutOfOrder | IncorrectKind::InvalidEntityId | IncorrectKind::UnindexedTx
            | IncorrectKind::InvalidArgText | IncorrectKind::InvalidArgBinary | IncorrectKind::UnknownBasis
            | IncorrectKind::LimitExceeded(_) | IncorrectKind::InvalidPredicate | IncorrectKind::RowPageUnbounded
            | IncorrectKind::ErasedAggregateField
            | IncorrectKind::PinConflict | IncorrectKind::OutOfWindow | IncorrectKind::NotDisposed | IncorrectKind::NotEnded
            | IncorrectKind::UnitIdTooShort | IncorrectKind::MemberIpv4
            | IncorrectKind::ReservedColumn | IncorrectKind::PublicationWrongDatabase | IncorrectKind::StaleWorkBoundLowered
            | IncorrectKind::FounderAuthorityIntegrity | IncorrectKind::NotAFounder
            | IncorrectKind::ClientAdmissionTagInvalid | IncorrectKind::ClientAdmissionTagTooLarge) => PageLossKindTag::Other,
        Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::FounderUndeclared | NotFoundKind::FenceRebuildUnknown
            | NotFoundKind::Database | NotFoundKind::Table | NotFoundKind::MissingObject | NotFoundKind::KeyExpired
            | NotFoundKind::CutUnsealable | NotFoundKind::IncompleteHistory | NotFoundKind::NoHead) => PageLossKindTag::Other,
        Kind::Unsupported(UnsupportedKind::Unsupported | UnsupportedKind::BehindSchema | UnsupportedKind::ReservationDisabled)
        | Kind::Forbidden(ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule
            | ForbiddenKind::OutOfScope | ForbiddenKind::IdTaken | ForbiddenKind::ImmutableLineage | ForbiddenKind::NotOwner
            | ForbiddenKind::GrantRootRotationNotAuthorized | ForbiddenKind::ProtectedRowUnreadable
            | ForbiddenKind::ConstraintAboveWriter | ForbiddenKind::FenceEnrolledCellMove
            | ForbiddenKind::NoStableActor | ForbiddenKind::ConfigurationDrift) => PageLossKindTag::Other,
        _ => transient_or_fault_loss_tag(kind),
    }
}

fn transient_or_fault_loss_tag(kind: &Kind) -> read_progress_step::PageLossKindTag {
    use read_progress_step::PageLossKindTag;
    match kind {
        Kind::Busy(BusyKind::Busy | BusyKind::Overloaded(_) | BusyKind::ResourceExhausted | BusyKind::StagingExhausted
            | BusyKind::BasisAhead | BusyKind::ErasurePending | BusyKind::ErasureBehind | BusyKind::EraseStagingHeld
            | BusyKind::ErasureFenced | BusyKind::FlushPressure | BusyKind::LogFull | BusyKind::NeedReads
            | BusyKind::UncertifiedCoverage | BusyKind::ParkUnsettled | BusyKind::FencesUnenrolled
            | BusyKind::FenceRegistersUnavailable | BusyKind::FenceRegisterBehind | BusyKind::FenceRegisterRebuilt
            | BusyKind::FenceCensusUnsettled | BusyKind::SpanBusy | BusyKind::NoBirthPool)
        | Kind::Unavailable(UnavailableKind::Unavailable | UnavailableKind::Stopping | UnavailableKind::PeerIo
            | UnavailableKind::TerminalUnsealed | UnavailableKind::ReadRestartsExhausted
            | UnavailableKind::VectorUncalibrated | UnavailableKind::KeyMissing | UnavailableKind::OutcomeUnknown
            | UnavailableKind::LogUnavailable | UnavailableKind::SegmentExpired | UnavailableKind::ReplicationDiffers)
        | Kind::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::DeadlineExceeded
            | InterruptedKind::CompletionUnknown | InterruptedKind::Equivocated)
        | Kind::Fault(FaultKind::Internal | FaultKind::CorruptObject | FaultKind::KeyLost | FaultKind::Regressed
            | FaultKind::PlainCommitment | FaultKind::NonEraseRecord | FaultKind::DisposedMarkLost
            | FaultKind::ErasureIncident | FaultKind::UnrecordableDecision)
        | Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. } | RouteRefusal::NotHere { .. }
            | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat)
        | Kind::Conflict(_) | Kind::Incorrect(_) | Kind::NotFound(_) | Kind::Unsupported(_) | Kind::Forbidden(_) => PageLossKindTag::Other,
    }
}

/// What `error` says of the state behind a page that a reader wants to continue, if it says something of it. Every kind is
/// listed, so a new one is judged where it is added.
fn page_loss(error: &Anomaly) -> Option<PageLoss> {
    let tag = match &error.kind {
        Kind::Conflict(conflict) => conflict_loss_tag(conflict),
        other => non_conflict_loss_tag(other),
    };
    read_progress_step::page_loss_from_tag(erased_since_basis(error), tag).map(|loss| match loss {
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
            rtdb_typed_model::query::page_ended()
        }
    }
}

/// The answer of `read`, which admits, captures and reads on its own. It runs once more where an erase outran the masks of its
/// first run, because nothing of that run left the server. What the first run counted into `report` is dropped.
pub(crate) async fn read_past_erase<T, F: Future<Output = Result<T>>>(
    report: Option<&rtdb_typed_engine::read::ReadReport>, read: impl Fn() -> F,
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
    use rtdb_erase_ledger::retirement;
    let writes = &database.writes;
    let (meta, own_deadline, keeper_time) = writes.erase_inflight(basis.head, basis.restore).await?;
    let masks = &database.observe_family_mask().await?;
    basis.require_family_unchanged(masks)?;
    let site = writes.erase_site().await?;
    retirement::require_basis(&site.store, &site.domain, site.database, basis.head.position()).await?;
    for ancestor in meta.ancestors() {
        let database = uuid::Uuid::from_bytes(ancestor.database_id);
        let retired = retirement::frontier(&site.store, &site.domain, database).await?.map(|record| record.through);
        if read_progress_step::ancestor_retired_past_read(retired, basis.masks.ancestor_read_through_entry(ancestor.database_id)) {
            return Err(retirement::erase_retired());
        }
    }
    let ledger = basis.ledger_deadline(masks)?;
    let Some(deadline) = own_deadline.into_iter().chain(ledger).min() else { return database.require_region() };
    let witnessed = match keeper_time {
        Some(time) => time.witness_scope().await,
        None => Err(Anomaly::from_code(rtdb_log::errors::UNWITNESSED, "no seat")),
    };
    match witnessed {
        Ok(now) => {
            require_within(deadline, now.witnessed_upper())?;
            database.require_region()
        }
        Err(error) => Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS, format!(
            "This work's basis predates an erase whose in-flight deadline is {}, and no keeper witness places it before it ({}): re-open it",
            deadline.0, error.code))),
    }
}

#[cfg(test)]
#[test]
fn mirror_evidence_rejects_a_regressed_head_and_reports_records_above_the_mirror() {
    let evidence = MirrorEvidence(QuorumHead { head: Lsn(12) });
    assert!(evidence.agrees_through(Lsn(12)).unwrap());
    assert!(!evidence.agrees_through(Lsn(10)).unwrap());
    assert_eq!(evidence.agrees_through(Lsn(13)).unwrap_err().code.name, "rtdb/log-regressed");
}

#[cfg(test)]
#[test]
fn a_new_closure_constrains_delivery_without_an_own_erase() {
    let basis = InflightBasis { head: rtdb_value::coord::Cut::new([1; 16], 7), restore: None, masks: Arc::default() };
    assert_eq!(basis.ledger_deadline(&basis.masks).unwrap(), None);
    let mut masks = LineageErasures::default();
    masks.close_units([[1; 32]], Timestamp(50));
    masks.close_units([[2; 32]], Timestamp(40));
    assert_eq!(basis.ledger_deadline(&Arc::new(masks)).unwrap(), Some(Timestamp(40)));
}

#[cfg(test)]
#[test]
fn an_empty_erase_suffix_requires_the_captured_history() {
    use rtdb_value::coord::{Cut, SpaceId, Version};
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

    async fn changed(&mut self, until: Instant) -> Result<()> {
        AppliedProgress::changed(self, until).await
    }
}
