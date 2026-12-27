//! What a read hears that goes on from an earlier page and cannot.
//!
//! An erase, a restore, the end of the retention and a rebuilt index each end a continuation. The caller hears one word for all
//! of them, without work or a cut, so the refusal tells nothing of rows that they may not read. The log has the cause. It keeps the
//! custody evidence that every refusal of a read owes (R103).

#[path = "continuation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod continuation_step;

use rtdb_database::read_progress::ERASED_SINCE_BASIS;
use rtdb_typed::read::{PageLoss, PageTold, ReadReport, page_told};
use tonic::Status;

use continuation_step::Event;
use super::{
    Verb,
    proto::{Empty, Refusal, refusal::Reason},
    status::{RefusalVerbExt as _, decode_status_refusal, status_from_refusal},
};

/// What `reason` says of the state behind a page, if it says something of it. Every reason is listed, so a new one is judged
/// where it is added.
fn page_event(reason: &Reason) -> Event {
    use Reason::*;
    match reason {
        Busy(busy) => continuation_step::busy_event(busy.code.as_bytes(), ERASED_SINCE_BASIS.name.as_bytes()),
        // An entry retires only after its erase, so a page that needs one is older than an erase.
        ReadOvertaken(_) | EraseRetired(_) => Event::Erase,
        CutRetired(_) | BasisRetired(_) | HistoryLost(_) | InvalidReadWitness(_) => Event::Retire,
        Undone(_) | IncarnationChanged(_) => Event::Restore,
        RankedContinuationStale(_) => Event::Stale,
        Unavailable(_) | ReplicationDiffers(_) | Cancelled(_) | Internal(_) | UnrecordableDecision(_)
        | SealUnavailable(_) | RetryHistoryLost(_) | RetryAnotherPlace(_) | KeyMissing(_) | RetryUnverifiable(_)
        | KeyExpired(_) | Fenced(_) | WriterEpochStale(_) | LogRegressed(_) | HistoryTruncated(_) | Gone(_) | Moved(_)
        | NotWriter(_) | Redirect(_) | AppendEnvelopeExceeded(_) | Unauthorized(_) | FenceEnrolledCellMove(_)
        | ReactionAuthorityRevoked(_) | NoStableActor(_) | LifecycleCapabilityRequired(_) | ConfigurationDrift(_)
        | Forbidden(_) | DatabaseIdTaken(_) | LedgerClass(_) | ConstraintAboveWriter(_)
        | GrantRootRotationNotAuthorized(_) | ProtectedRowUnreadable(_) | FounderAuthorityIntegrity(_)
        | NotAFounder(_) | ClientAdmissionTagInvalid(_) | ClientAdmissionTagTooLarge(_) | OutOfWindow(_)
        | InvalidPredicate(_) | RowPageUnbounded(_) | KeyColumnChanged(_) | MemberIpv4(_) | UnitIdTooShort(_) | ErasedAggregateField(_)
        | VectorWork(_) | LimitExceeded(_) | InvalidRequest(_) | Unsupported(_) | ReservationDisabled(_)
        | StagingExhausted(_) | ErasureBehind(_) | Overloaded(_) | SpanBusy(_) | ReservationStockExhausted(_)
        | ScopedEvidenceMoved(_) | UnitErasedSinceDecision(_) | FounderUndeclared(_) | UnknownTable(_)
        | CutUnsealable(_) | Withdrawn(_) | FencesUnenrolled(_) | NoBirthPool(_) | Unindexed(_) | IncompleteHistory(_)
        | NotSeat(_) | NotResident(_) | VectorUncalibrated(_) | CertificateRequired(_) | CursorExpired(_)
        | BackupErased(_) | FencesUnconfirmed(_) | LayoutGenerationStale(_) | ReactionFiringNotPending(_)
        | ReactionSourcesRetired(_) | NothingLost(_) | GlobalChanged(_) | FusionImageConflict(_) | BindingClosed(_)
        | BindingConflict(_) | BindingProposalExpired(_) | FenceLineageSuperseded(_) | NotAfterPredecessor(_)
        | LeadsTooFar(_) | AssertFailed(_) | KeyConflict(_) | PublicationMoved(_) | PublicationWrongDatabase(_)
        | RetryBirthRebound(_) | PublicationAbandoned(_) | StagedErased(_) | StagedRestored(_) | EraseStagingHeld(_)
        | ErasureFenced(_) | CounterBound(_) | Withheld(_) | ClockExhausted(_) | BasisAfterPredecessor(_)
        | CounterType(_) | ZeroVector(_) | EpochExhausted(_) | GenerationEnded(_) | GenerationBelowFloor(_)
        | NotErasable(_) | PinConflict(_) | FeedPinLapsed(_) | NameTaken(_) | ErasureIssuedByAncestor(_)
        | NoDecision(_) | HeadMoved(_) | NotForkedAt(_) | Terminal(_) | Suspended(_) | WriterQuarantined(_)
        | OutsideWindow(_) | ForkReservationMissing(_) | SplitChildRejected(_) | ForkAttachSelected(_)
        | ForkDiscardSelected(_) | ForkIdSpent(_) | BirthEndedUnborn(_) | BirthPoolUncovered(_) | RestoreGivenUp(_)
        | PoolHeadReplayHistoryLoss(_) | InvalidMutation(_) | IncompatibleDefinition(_) | IndexBuilding(_)
        | StageHeld(_) | HoldUnfound(_) | Erased(_) | Expired(_) | RowAbsent(_) | Duplicate(_) | CapacityExceeded(_)
        | PoolNotEmpty(_) | PoolClosed(_) | GrantRootRotationStale(_) | EpochMismatch(_) => Event::Unrelated,
    }
}

fn page_loss(reason: &Reason) -> Option<PageLoss> {
    continuation_step::loss(page_event(reason), PageLoss::Erased, PageLoss::Retired, PageLoss::Restored, PageLoss::Differs)
}

/// The reason that leaves for `reason`. A page that ended reports no work.
pub(crate) fn told_reason(continues: bool, reason: Reason, work: &ReadReport) -> Reason {
    let loss = page_loss(&reason);
    match page_told(continues, loss) {
        PageTold::AsItIs => reason,
        PageTold::BeginAgain => {
            tracing::info!(cause = ?loss, "A page could not be continued");
            work.discard();
            Reason::RankedContinuationStale(Empty {})
        }
    }
}

/// The refusal that leaves for `refusal`. A first read, and a refusal that says nothing of the page's state, keep theirs.
pub(crate) fn told(verb: Verb, continues: bool, refusal: Refusal) -> Refusal {
    let loss = refusal.reason.as_ref().and_then(page_loss);
    match page_told(continues, loss) {
        PageTold::AsItIs => refusal,
        PageTold::BeginAgain => {
            tracing::info!(cause = ?loss, "A page could not be continued");
            let Refusal { edep_evidence, registry_owners, .. } = refusal;
            Refusal { edep_evidence, registry_owners, ..Refusal::for_verb(verb, Reason::RankedContinuationStale(Empty {}), true) }
        }
    }
}

/// As [`told`], for a read that is refused with a status.
pub(crate) fn told_status(verb: Verb, continues: bool, status: Status) -> Status {
    let Some(refusal) = decode_status_refusal(&status) else { return status };
    let loss = refusal.reason.as_ref().and_then(page_loss);
    match page_told(continues, loss) {
        PageTold::AsItIs => status,
        PageTold::BeginAgain => status_from_refusal(told(verb, continues, refusal), continuation_step::restart_message()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::proto::{Busy, refusal};

    #[test]
    fn a_restart_status_strips_work_and_cause_but_keeps_custody_and_owner_zero() {
        let mut original = Refusal::for_verb(Verb::Read, Reason::EraseRetired(Empty {}), true);
        original.work.push(Default::default());
        crate::protocol::status::attach_read_evidence(&mut original, rtdb_typed::read::ReadEvidence {
            cover: Some(7),
            placed: false,
            registry_covers: [(0, None), (8, None)].into(),
        }).unwrap();
        let status = status_from_refusal(original.clone(), "Erase retired");
        let first = told_status(Verb::Read, false, status.clone());
        assert_eq!(decode_status_refusal(&first).as_ref(), Some(&original));
        let restarted = told_status(Verb::Read, true, status);
        let expected = Refusal {
            edep_evidence: original.edep_evidence,
            registry_owners: original.registry_owners,
            ..Refusal::for_verb(Verb::Read, Reason::RankedContinuationStale(Empty {}), true)
        };
        assert_eq!(decode_status_refusal(&restarted), Some(expected));
        assert_eq!(restarted.message(), "This page cannot be continued. Begin the read again.");
    }

    #[test]
    fn a_continued_read_hears_one_refusal_for_each_cause() {
        let causes = || [
            Reason::Busy(Busy { code: ERASED_SINCE_BASIS.name.to_owned(), ..Default::default() }),
            Reason::CutRetired(refusal::CutRetired { cut: None }),
            Reason::EraseRetired(Empty {}),
            Reason::BasisRetired(Default::default()), Reason::IncarnationChanged(Empty {}), Reason::RankedContinuationStale(Empty {}),
        ];
        let one = Refusal::for_verb(Verb::Read, Reason::RankedContinuationStale(Empty {}), true);
        for reason in causes() {
            assert_eq!(told(Verb::Read, true, Refusal::for_verb(Verb::Read, reason, true)), one);
        }
        for reason in causes() {
            let refusal = Refusal::for_verb(Verb::Read, reason, true);
            assert_eq!(told(Verb::Read, false, refusal.clone()), refusal);
        }
        let busy = Refusal::for_verb(Verb::Read, Reason::SpanBusy(Empty {}), true);
        assert_eq!(told(Verb::Read, true, busy.clone()), busy);
    }
}
