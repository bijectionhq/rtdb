//! The four outcome classes of `rtdb_value::error::OutcomeClass`, read from a refusal on the wire.
//!
//! A client that needs no more than the class matches [`outcome_class`] and leaves the reasons alone. `Busy` and
//! `InvalidRequest` stand for many causes, so their sender states the reason of the refusal in `class`.

use rtdb_value::error::{Failure, OutcomeClass, StorageRefusal};

use crate::data::v1::{Refusal, refusal::{self, Effect, Reason, fenced::Denial}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod storage_step;

/// What became of the request that `reply` refuses. Any effect but `NOT_APPLIED` leaves it unknown.
pub fn outcome_class(reply: &Refusal) -> OutcomeClass {
    match &reply.reason {
        Some(reason) if storage_step::is_unapplied(reply.effect, Effect::NotApplied as i32) => unapplied_class(reason),
        _ => OutcomeClass::Unknown,
    }
}

/// The class if nothing was applied, as for every read. Every reason is listed, so a new one is judged here. It is never
/// `Done` or `Unknown`.
pub fn unapplied_class(reason: &Reason) -> OutcomeClass {
    use StorageRefusal as Because;

    const PASSES: OutcomeClass = OutcomeClass::Failed(Failure::Transient);
    const STAYS: OutcomeClass = OutcomeClass::Failed(Failure::Permanent);
    OutcomeClass::Refused(match reason {
        Reason::Busy(busy) => return stated(busy.class).map_or(PASSES, OutcomeClass::Refused),
        Reason::InvalidRequest(request) => stated(request.class).unwrap_or(Because::InvalidRequest),

        Reason::RetryUnverifiable(_) | Reason::KeyConflict(_) | Reason::KeyExpired(_) | Reason::RetryBirthRebound(_)
        | Reason::RetryHistoryLost(_) | Reason::RetryAnotherPlace(_) | Reason::RestoreGivenUp(_) => Because::KeyExhausted,

        Reason::BasisRetired(_) | Reason::CursorExpired(_) | Reason::BackupErased(_) | Reason::HistoryTruncated(_)
        | Reason::CutRetired(_) | Reason::Undone(_) | Reason::EraseRetired(_) | Reason::HistoryLost(_) => Because::HistoryTrimmed,

        Reason::BasisAfterPredecessor(_) | Reason::LogRegressed(_) => Because::BasisAhead,

        Reason::Overloaded(_) | Reason::LimitExceeded(_) | Reason::AppendEnvelopeExceeded(_) | Reason::StagingExhausted(_)
        | Reason::CapacityExceeded(_) | Reason::VectorWork(_) | Reason::ReservationStockExhausted(_)
        | Reason::RowPageUnbounded(_) => Because::QuotaExceeded,

        Reason::Unauthorized(_) | Reason::Forbidden(_) | Reason::Withheld(_) | Reason::ImmutableLineage(_)
        | Reason::GrantRootRotationNotAuthorized(_) | Reason::ProtectedRowUnreadable(_) | Reason::ConstraintAboveWriter(_)
        | Reason::FenceEnrolledCellMove(_) | Reason::ReactionAuthorityRevoked(_) | Reason::NoStableActor(_)
        | Reason::LifecycleCapabilityRequired(_) | Reason::BirthPoolUncovered(_) => Because::ScopeDenied,

        Reason::Gone(_) | Reason::UnknownTable(_) | Reason::NoDecision(_) | Reason::CutUnsealable(_)
        | Reason::ForkReservationMissing(_) | Reason::FounderUndeclared(_) | Reason::FeedPinLapsed(_)
        | Reason::ErasureIssuedByAncestor(_) => Because::NotFound,

        Reason::Terminal(_) | Reason::Suspended(_) | Reason::WriterQuarantined(_) | Reason::PoolClosed(_)
        | Reason::GenerationEnded(_) | Reason::ForkDiscardSelected(_) | Reason::ForkIdSpent(_)
        | Reason::BirthEndedUnborn(_) => Because::Closed,

        Reason::Cancelled(_) | Reason::Withdrawn(_) => Because::Cancelled,

        Reason::Unindexed(_) | Reason::CounterType(_) | Reason::OutOfWindow(_) | Reason::NotErasable(_)
        | Reason::InvalidPredicate(_) | Reason::Unsupported(_) | Reason::InvalidMutation(_)
        | Reason::IncompatibleDefinition(_) | Reason::InvalidReadWitness(_) | Reason::ErasedAggregateField(_)
        | Reason::UnitIdTooShort(_) | Reason::CertificateRequired(_) | Reason::ReservationDisabled(_) | Reason::MemberIpv4(_)
        | Reason::KeyColumnChanged(_) | Reason::PublicationWrongDatabase(_) | Reason::ClientAdmissionTagInvalid(_)
        | Reason::ClientAdmissionTagTooLarge(_) | Reason::FounderAuthorityIntegrity(_) | Reason::NotAFounder(_)
        | Reason::SplitChildRejected(_) | Reason::ZeroVector(_) => Because::InvalidRequest,

        // The open has not enrolled the fence yet.
        Reason::Fenced(fenced) if fenced.denial == Denial::Unenrolled as i32 => return PASSES,

        Reason::Conflict(_) | Reason::Fenced(_) | Reason::NotAfterPredecessor(_) | Reason::LeadsTooFar(_) | Reason::AssertFailed(_)
        | Reason::CounterBound(_) | Reason::PinConflict(_) | Reason::NameTaken(_) | Reason::HeadMoved(_)
        | Reason::NotForkedAt(_) | Reason::WriterEpochStale(_) | Reason::ForkAttachSelected(_) | Reason::OutsideWindow(_)
        | Reason::Erased(_) | Reason::Expired(_) | Reason::RowAbsent(_) | Reason::PoolNotEmpty(_)
        | Reason::Duplicate(_)
        | Reason::UnitErasedSinceDecision(_) | Reason::GenerationBelowFloor(_)
        | Reason::IncarnationChanged(_) | Reason::RankedContinuationStale(_) | Reason::ReactionFiringNotPending(_)
        | Reason::FusionImageConflict(_) | Reason::LayoutGenerationStale(_)
        | Reason::ReactionSourcesRetired(_) | Reason::ScopedEvidenceMoved(_) | Reason::EpochMismatch(_)
        | Reason::DatabaseIdTaken(_) | Reason::NothingLost(_) => Because::GuardConflict,

        Reason::Unavailable(_) | Reason::IncompleteHistory(_) | Reason::NotWriter(_) | Reason::Redirect(_) | Reason::Moved(_)
        | Reason::SealUnavailable(_) | Reason::NotResident(_) | Reason::IndexBuilding(_) | Reason::VectorUncalibrated(_)
        | Reason::NotSeat(_) | Reason::ErasureBehind(_) | Reason::EraseStagingHeld(_) | Reason::ErasureFenced(_)
        | Reason::SpanBusy(_) | Reason::NoBirthPool(_) | Reason::ReadOvertaken(_) => return PASSES,

        Reason::Internal(_) | Reason::UnrecordableDecision(_) | Reason::ReplicationDiffers(_) | Reason::KeyMissing(_)
        | Reason::ConfigurationDrift(_) | Reason::ClockExhausted(_) | Reason::EpochExhausted(_) => return STAYS,
    })
}

/// A reason has one name, here and on the wire. A name that only one side has does not compile.
macro_rules! renamed {
    ($reason:expr, $from:ident => $to:ident $(, $other:pat => $answer:expr)?) => {
        match $reason {
            $($other => $answer,)?
            $from::GuardConflict => $to::GuardConflict,
            $from::ScopeDenied => $to::ScopeDenied,
            $from::KeyExhausted => $to::KeyExhausted,
            $from::HistoryTrimmed => $to::HistoryTrimmed,
            $from::BasisAhead => $to::BasisAhead,
            $from::QuotaExceeded => $to::QuotaExceeded,
            $from::InvalidRequest => $to::InvalidRequest,
            $from::NotFound => $to::NotFound,
            $from::Closed => $to::Closed,
            $from::Cancelled => $to::Cancelled,
        }
    };
}

/// The reason that a sender stated beside `Busy` or `InvalidRequest`. `None` if it stated none that this build knows.
fn stated(class: i32) -> Option<StorageRefusal> {
    use refusal::StorageRefusal as Wire;

    Some(renamed!(Wire::try_from(class).ok()?, Wire => StorageRefusal, Wire::Unspecified => return None))
}

/// What `Busy` and `InvalidRequest` state of `class`. Nothing is stated where the reason alone already says it.
pub(super) fn class_told(class: OutcomeClass) -> i32 {
    use refusal::StorageRefusal as Wire;

    let told = match class {
        OutcomeClass::Refused(StorageRefusal::InvalidRequest) | OutcomeClass::Done | OutcomeClass::Unknown
        | OutcomeClass::Failed(_) => Wire::Unspecified,
        OutcomeClass::Refused(refusal) => renamed!(refusal, StorageRefusal => Wire),
    };
    told.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{data::v1::RefusalEffect, status::reason_for_anomaly};
    use rtdb_value::error::{
        Anomaly, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind,
        Overload, Remedy, RouteRefusal, UnavailableKind, UnsupportedKind,
    };

    #[test]
    fn a_refusal_has_the_class_of_the_error_that_it_was_made_of() {
        for kind in [
            Kind::Incorrect(IncorrectKind::Invalid), Kind::Incorrect(IncorrectKind::NotDisposed),
            Kind::Incorrect(IncorrectKind::PinConflict), Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)),
            Kind::Unsupported(UnsupportedKind::Unsupported), Kind::NotFound(NotFoundKind::NotFound),
            Kind::NotFound(NotFoundKind::Database), Kind::NotFound(NotFoundKind::KeyExpired),
            Kind::NotFound(NotFoundKind::CutRetired), Kind::NotFound(NotFoundKind::MissingObject),
            Kind::Forbidden(ForbiddenKind::PermissionDenied), Kind::Forbidden(ForbiddenKind::ConfigurationDrift),
            Kind::Conflict(ConflictKind::Conflict), Kind::Conflict(ConflictKind::SerializationFailure),
            Kind::Conflict(ConflictKind::ReadExpired), Kind::Conflict(ConflictKind::StandingState),
            Kind::Conflict(ConflictKind::Suspended), Kind::Conflict(ConflictKind::CapacityExceeded),
            Kind::Conflict(ConflictKind::KeyConflict), Kind::Conflict(ConflictKind::CutUndone),
            Kind::Busy(BusyKind::Busy), Kind::Busy(BusyKind::BasisAhead), Kind::Busy(BusyKind::ResourceExhausted),
            Kind::Busy(BusyKind::LogFull), Kind::Busy(BusyKind::Overloaded(Overload::IoLane)),
            Kind::Unavailable(UnavailableKind::LogUnavailable), Kind::Unavailable(UnavailableKind::ReplicationDiffers),
            Kind::Interrupted(InterruptedKind::DeadlineExceeded), Kind::Fault(FaultKind::Internal),
            Kind::Fault(FaultKind::UnrecordableDecision), Kind::Route(RouteRefusal::Gone), Kind::Route(RouteRefusal::NoWriter),
        ] {
            let error = Anomaly::from_code(kind.code(), "refused");
            assert_eq!(unapplied_class(&reason_for_anomaly(&error)), error.unapplied_class(), "{kind:?}");
        }
        let ahead = Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "refused")
            .with_remedy(Remedy::CutPastHead { greatest: Some(7) });
        assert_eq!(unapplied_class(&reason_for_anomaly(&ahead)), OutcomeClass::Refused(StorageRefusal::BasisAhead));
    }

    #[test]
    fn a_fence_that_is_not_enrolled_yet_passes_and_every_other_denial_is_a_conflict() {
        let denied = |denial: Denial| unapplied_class(&Reason::Fenced(refusal::Fenced {
            fence: Some(Default::default()), denial: denial.into(), ..Default::default()
        }));
        assert_eq!(denied(Denial::Unenrolled), OutcomeClass::Failed(Failure::Transient));
        for denial in [Denial::Unspecified, Denial::Unconfirmed] {
            assert_eq!(denied(denial), OutcomeClass::Refused(StorageRefusal::GuardConflict));
        }
    }

    #[test]
    fn only_an_effect_of_not_applied_tells_a_refusal_or_a_failure() {
        let refused = Refusal::new(Reason::KeyConflict(Default::default()), RefusalEffect::NotApplied);
        assert_eq!(outcome_class(&refused), OutcomeClass::Refused(StorageRefusal::KeyExhausted));
        for effect in [Effect::Unspecified as i32, Effect::MayHaveApplied as i32, 9] {
            assert_eq!(outcome_class(&Refusal { effect, ..refused.clone() }), OutcomeClass::Unknown);
        }
        assert_eq!(outcome_class(&Refusal { reason: None, ..refused }), OutcomeClass::Unknown);
    }

    #[test]
    fn a_stated_reason_is_read_as_it_was_told() {
        for number in 1..=refusal::StorageRefusal::Cancelled as i32 {
            let reason = stated(number).unwrap();
            let told = class_told(OutcomeClass::Refused(reason));
            assert_eq!(told, if reason == StorageRefusal::InvalidRequest { 0 } else { number });
        }
        assert_eq!(stated(0), None);
        for class in [OutcomeClass::Done, OutcomeClass::Unknown, OutcomeClass::Failed(Failure::Permanent)] {
            assert_eq!(class_told(class), 0);
        }
    }

    #[test]
    fn a_class_that_this_build_does_not_know_changes_no_reason() {
        for class in [0, 1_000] {
            let busy = Reason::Busy(refusal::Busy { class, ..Default::default() });
            assert_eq!(unapplied_class(&busy), OutcomeClass::Failed(Failure::Transient));
            let invalid = Reason::InvalidRequest(refusal::InvalidRequest { class, ..Default::default() });
            assert_eq!(unapplied_class(&invalid), OutcomeClass::Refused(StorageRefusal::InvalidRequest));
        }
    }
}
