//! What a read hears that goes on from an earlier page and cannot.
//!
//! An erase, a restore, the end of the retention and a rebuilt index each end a continuation. The caller hears one word for all
//! of them, without work or a cut, so the refusal tells nothing of rows that they may not read. The log has the cause. It keeps the
//! custody evidence that every refusal of a read owes (R103).

use rtdb_database::read_progress::ERASED_SINCE_BASIS;
use rtdb_typed::read::{PageLoss, PageTold, ReadReport, page_told};
use tonic::Status;

use super::{
    Verb,
    proto::{Empty, Refusal, refusal::Reason},
    status::{RefusalVerbExt as _, decode_status_refusal, status_from_refusal},
};

/// What `reason` says of the state behind a page, if it says something of it. Every reason is listed, so a new one is judged
/// where it is added.
fn page_loss(reason: &Reason) -> Option<PageLoss> {
    match reason {
        Reason::Busy(busy) if busy.code == ERASED_SINCE_BASIS.name => Some(PageLoss::Erased),
        // An entry retires only after its erase, so a page that needs one is older than an erase.
        Reason::ReadOvertaken(_) | Reason::EraseRetired(_) => Some(PageLoss::Erased),
        Reason::CutRetired(_) | Reason::BasisRetired(_) | Reason::HistoryLost(_) | Reason::InvalidReadWitness(_) => Some(PageLoss::Retired),
        Reason::Undone(_) | Reason::IncarnationChanged(_) => Some(PageLoss::Restored),
        Reason::RankedContinuationStale(_) => Some(PageLoss::Differs),
        Reason::Busy(_) => None,
        Reason::Unavailable(_) | Reason::ReplicationDiffers(_) | Reason::Cancelled(_) | Reason::Internal(_) | Reason::UnrecordableDecision(_)
        | Reason::SealUnavailable(_) | Reason::RetryHistoryLost(_) | Reason::RetryAnotherPlace(_) | Reason::KeyMissing(_)
        | Reason::RetryUnverifiable(_) | Reason::KeyExpired(_) | Reason::Fenced(_) | Reason::WriterEpochStale(_)
        | Reason::LogRegressed(_) | Reason::HistoryTruncated(_) | Reason::Gone(_) | Reason::Moved(_) | Reason::NotWriter(_)
        | Reason::Redirect(_) | Reason::AppendEnvelopeExceeded(_) | Reason::Unauthorized(_)
        | Reason::FenceEnrolledCellMove(_) | Reason::ReactionAuthorityRevoked(_) | Reason::NoStableActor(_)
        | Reason::LifecycleCapabilityRequired(_) | Reason::ConfigurationDrift(_) | Reason::Forbidden(_)
        | Reason::DatabaseIdTaken(_) | Reason::LedgerClass(_) | Reason::ConstraintAboveWriter(_)
        | Reason::GrantRootRotationNotAuthorized(_) | Reason::ProtectedRowUnreadable(_)
        | Reason::FounderAuthorityIntegrity(_) | Reason::NotAFounder(_) | Reason::ClientAdmissionTagInvalid(_)
        | Reason::ClientAdmissionTagTooLarge(_) | Reason::OutOfWindow(_) | Reason::InvalidPredicate(_)
        | Reason::KeyColumnChanged(_) | Reason::MemberIpv4(_) | Reason::UnitIdTooShort(_) | Reason::ErasedAggregateField(_)
        | Reason::VectorWork(_) | Reason::LimitExceeded(_) | Reason::InvalidRequest(_) | Reason::Unsupported(_)
        | Reason::ReservationDisabled(_) | Reason::StagingExhausted(_) | Reason::ErasureBehind(_) | Reason::Overloaded(_)
        | Reason::SpanBusy(_) | Reason::ReservationStockExhausted(_) | Reason::ScopedEvidenceMoved(_)
        | Reason::UnitErasedSinceDecision(_) | Reason::FounderUndeclared(_) | Reason::UnknownTable(_)
        | Reason::CutUnsealable(_) | Reason::Withdrawn(_) | Reason::FencesUnenrolled(_) | Reason::NoBirthPool(_)
        | Reason::Unindexed(_) | Reason::IncompleteHistory(_) | Reason::NotSeat(_) | Reason::NotResident(_)
        | Reason::VectorUncalibrated(_) | Reason::CertificateRequired(_) | Reason::CursorExpired(_) | Reason::BackupErased(_)
        | Reason::FencesUnconfirmed(_) | Reason::LayoutGenerationStale(_) | Reason::ReactionFiringNotPending(_)
        | Reason::ReactionSourcesRetired(_) | Reason::NothingLost(_) | Reason::GlobalChanged(_)
        | Reason::FusionImageConflict(_) | Reason::BindingClosed(_) | Reason::BindingConflict(_)
        | Reason::BindingProposalExpired(_) | Reason::FenceLineageSuperseded(_) | Reason::NotAfterPredecessor(_)
        | Reason::LeadsTooFar(_) | Reason::AssertFailed(_) | Reason::KeyConflict(_) | Reason::PublicationMoved(_)
        | Reason::PublicationWrongDatabase(_) | Reason::RetryBirthRebound(_) | Reason::PublicationAbandoned(_)
        | Reason::StagedErased(_) | Reason::StagedRestored(_) | Reason::EraseStagingHeld(_) | Reason::ErasureFenced(_)
        | Reason::CounterBound(_) | Reason::Withheld(_) | Reason::ClockExhausted(_) | Reason::BasisAfterPredecessor(_)
        | Reason::CounterType(_) | Reason::ZeroVector(_) | Reason::EpochExhausted(_) | Reason::GenerationEnded(_) | Reason::GenerationBelowFloor(_)
        | Reason::NotErasable(_) | Reason::PinConflict(_) | Reason::FeedPinLapsed(_) | Reason::NameTaken(_)
        | Reason::ErasureIssuedByAncestor(_) | Reason::NoDecision(_) | Reason::HeadMoved(_) | Reason::NotForkedAt(_)
        | Reason::Terminal(_) | Reason::Suspended(_) | Reason::WriterQuarantined(_) | Reason::OutsideWindow(_)
        | Reason::ForkNeverAdmitted(_) | Reason::SplitChildRejected(_) | Reason::ForkAttachSelected(_)
        | Reason::ForkDiscardSelected(_) | Reason::ForkIdSpent(_) | Reason::BirthEndedUnborn(_)
        | Reason::BirthPoolUncovered(_) | Reason::RestoreGivenUp(_) | Reason::PoolHeadReplayHistoryLoss(_)
        | Reason::InvalidMutation(_) | Reason::IncompatibleDefinition(_) | Reason::IndexBuilding(_) | Reason::StageHeld(_)
        | Reason::HoldUnfound(_) | Reason::Erased(_) | Reason::Expired(_) | Reason::RowAbsent(_) | Reason::Duplicate(_)
        | Reason::CapacityExceeded(_) | Reason::PoolNotEmpty(_) | Reason::PoolClosed(_) | Reason::GrantRootRotationStale(_)
        | Reason::EpochMismatch(_) => None,
    }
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
        PageTold::BeginAgain => status_from_refusal(told(verb, continues, refusal), "This page cannot be continued. Begin the read again."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::proto::{Busy, refusal};

    #[test]
    fn a_continued_read_hears_one_refusal_for_each_cause() {
        let causes = || [
            Reason::Busy(Busy { code: ERASED_SINCE_BASIS.name.to_owned() }), Reason::CutRetired(refusal::CutRetired { cut: None }),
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
