//! The four outcome classes of `rtdb_value::error::OutcomeClass`, read from a refusal on the wire.
//!
//! A client that needs no more than the class matches [`outcome_class`] and leaves the reasons alone. `Busy` and
//! `InvalidRequest` stand for many causes, so their sender states the reason of the refusal in `class`.

use rtdb_value::error::{Failure, OutcomeClass, StorageRefusal};

use crate::data::v1::{Refusal, refusal::{self, Effect, Reason}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod storage_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod storage_w42_step;

/// What became of the request that `reply` refuses. Any effect but `NOT_APPLIED` leaves it unknown.
pub fn outcome_class(reply: &Refusal) -> OutcomeClass {
    match &reply.reason {
        Some(reason) if storage_step::is_unapplied(reply.effect, Effect::NotApplied as i32) => unapplied_class(reason),
        _ => OutcomeClass::Unknown,
    }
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

/// Project payload-free causes by name, so that a new wire reason must have a corresponding cause.
macro_rules! cause {
    ($reason:expr, $($name:ident),+ $(,)?) => {
        match $reason {
            Reason::Busy(busy) => Cause::Busy(stated(busy.class).map(|c| renamed!(c, StorageRefusal => Class))),
            Reason::InvalidRequest(request) => Cause::InvalidRequest(stated(request.class).map(|c| renamed!(c, StorageRefusal => Class))),
            $(Reason::$name(_) => Cause::$name,)+
        }
    };
}

/// The class if nothing was applied, as for every read. It is never `Done` or `Unknown`.
pub fn unapplied_class(reason: &Reason) -> OutcomeClass {
    use storage_w42_step::{Cause, Class, Outcome};

    let cause = cause!(reason,
        AppendEnvelopeExceeded, AssertFailed, BackupErased, BasisAfterPredecessor, BasisRetired, BirthEndedUnborn,
        BirthPoolUncovered, Cancelled, CapacityExceeded, CertificateRequired, ClientAdmissionTagInvalid,
        ClientAdmissionTagTooLarge, ClockExhausted, ConfigurationDrift, Conflict, ConstraintAboveWriter, CounterBound,
        CounterType, CursorExpired, CutRetired, CutUnsealable, DatabaseIdTaken, Duplicate, EraseRetired,
        EraseStagingHeld, Erased, ErasedAggregateField, ErasureBehind, ErasureFenced, ErasureIssuedByAncestor,
        Expired, FeedPinLapsed, FenceEnrolledCellMove, Fenced, Forbidden, ForkAttachSelected, ForkDiscardSelected,
        ForkIdSpent, ForkReservationMissing, FounderAuthorityIntegrity, FounderUndeclared, FusionImageConflict,
        GenerationBelowFloor, GenerationEnded, Gone, GrantRootRotationNotAuthorized, HeadMoved, HistoryTruncated,
        ImmutableLineage, IncarnationChanged, IncompatibleDefinition, IncompleteHistory, IndexBuilding, Internal,
        InvalidMutation, InvalidPredicate, InvalidReadWitness, KeyConflict, KeyExpired, KeyMissing, LeadsTooFar,
        LifecycleCapabilityRequired, LimitExceeded, LogRegressed, MemberIpv4, Moved, NameTaken, NoBirthPool,
        NoDecision, NoStableActor, NotAFounder, NotAfterPredecessor, NotErasable, NotForkedAt, NotResident, NotSeat,
        NotWriter, NothingLost, OutOfWindow, OutsideWindow, Overloaded, PinConflict, PinFloorUntaken, PoolClosed,
        PoolNotEmpty, ProtectedRowUnreadable, PublicationWrongDatabase, RankedContinuationStale, ReadOvertaken,
        Redirect, ReplicationDiffers, ReservationDisabled, ReservationStockExhausted, RestoreGivenUp,
        RetryAnotherPlace, RetryBirthRebound, RetryHistoryLost, RetryUnverifiable, RowAbsent, RowPageUnbounded,
        SealUnavailable, SpanBusy, SplitChildRejected, StagingExhausted, Suspended, Terminal, Unauthorized,
        Unavailable, Undone, Unindexed, UnitErasedSinceDecision, UnitIdTooShort, UnknownTable, UnrecordableDecision,
        Unsupported, VectorUncalibrated, VectorWork, VersionMismatch, Withdrawn, Withheld, WriterEpochStale,
        WriterQuarantined, ZeroVector,
    );
    match storage_w42_step::classify(cause) {
        Outcome::Refused(class) => OutcomeClass::Refused(renamed!(class, Class => StorageRefusal)),
        Outcome::Transient => OutcomeClass::Failed(Failure::Transient),
        Outcome::Permanent => OutcomeClass::Failed(Failure::Permanent),
    }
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
