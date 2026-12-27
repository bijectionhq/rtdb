//! The outcome of a wire refusal known to have left the request unapplied.
//! Only Busy and InvalidRequest carry a sender's classification.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Class {
    KeyExhausted, HistoryTrimmed, BasisAhead, QuotaExceeded, ScopeDenied, NotFound, Closed, Cancelled, InvalidRequest,
    GuardConflict,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Outcome {
    Refused(Class),
    Transient,
    Permanent,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cause {
    Busy(Option<Class>),
    InvalidRequest(Option<Class>),
    AppendEnvelopeExceeded, AssertFailed, BackupErased, BasisAfterPredecessor, BasisRetired, BirthEndedUnborn,
    BirthPoolUncovered, Cancelled, CapacityExceeded, CertificateRequired, ClientAdmissionTagInvalid,
    ClientAdmissionTagTooLarge, ClockExhausted, ConfigurationDrift, Conflict, ConstraintAboveWriter, CounterBound,
    CounterType, CursorExpired, CutRetired, CutUnsealable, DatabaseIdTaken, Duplicate, EraseRetired, EraseStagingHeld,
    Erased, ErasedAggregateField, ErasureBehind, ErasureFenced, ErasureIssuedByAncestor, Expired, FeedPinLapsed,
    FenceEnrolledCellMove, Fenced, Forbidden, ForkAttachSelected, ForkDiscardSelected, ForkIdSpent,
    ForkReservationMissing, FounderAuthorityIntegrity, FounderUndeclared, FusionImageConflict, GenerationBelowFloor,
    GenerationEnded, Gone, GrantRootRotationNotAuthorized, HeadMoved, HistoryTruncated, ImmutableLineage,
    IncarnationChanged, IncompatibleDefinition, IncompleteHistory, IndexBuilding, Internal, InvalidMutation,
    InvalidPredicate, InvalidReadWitness, KeyConflict, KeyExpired, KeyMissing, LeadsTooFar,
    LifecycleCapabilityRequired, LimitExceeded, LogRegressed, MemberIpv4, Moved, NameTaken, NoBirthPool, NoDecision,
    NoStableActor, NotAFounder, NotAfterPredecessor, NotErasable, NotForkedAt, NotResident, NotSeat, NotWriter,
    NothingLost, OutOfWindow, OutsideWindow, Overloaded, PinConflict, PinFloorUntaken, PoolClosed, PoolNotEmpty,
    ProtectedRowUnreadable, PublicationWrongDatabase, RankedContinuationStale, ReadOvertaken, Redirect,
    ReplicationDiffers, ReservationDisabled, ReservationStockExhausted, RestoreGivenUp, RetryAnotherPlace,
    RetryBirthRebound, RetryHistoryLost, RetryUnverifiable, RowAbsent, RowPageUnbounded, SealUnavailable, SpanBusy,
    SplitChildRejected, StagingExhausted, Suspended, Terminal, Unauthorized, Unavailable, Undone, Unindexed,
    UnitErasedSinceDecision, UnitIdTooShort, UnknownTable, UnrecordableDecision, Unsupported, VectorUncalibrated,
    VectorWork, VersionMismatch, Withdrawn, Withheld, WriterEpochStale, WriterQuarantined, ZeroVector,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn outcome(reason: Cause) -> Outcome {
    match reason {
        Cause::Busy(class) => match class {
            Some(told) => Outcome::Refused(told),
            None => Outcome::Transient,
        },
        Cause::InvalidRequest(class) => Outcome::Refused(match class {
            Some(told) => told,
            None => Class::InvalidRequest,
        }),
        Cause::RetryUnverifiable | Cause::KeyConflict | Cause::KeyExpired | Cause::RetryBirthRebound
        | Cause::RetryHistoryLost | Cause::RetryAnotherPlace | Cause::RestoreGivenUp =>
            Outcome::Refused(Class::KeyExhausted),
        Cause::BasisRetired | Cause::CursorExpired | Cause::BackupErased | Cause::HistoryTruncated
        | Cause::CutRetired | Cause::Undone | Cause::EraseRetired => Outcome::Refused(Class::HistoryTrimmed),
        Cause::BasisAfterPredecessor | Cause::LogRegressed => Outcome::Refused(Class::BasisAhead),
        Cause::Overloaded | Cause::LimitExceeded | Cause::AppendEnvelopeExceeded | Cause::StagingExhausted
        | Cause::CapacityExceeded | Cause::VectorWork | Cause::ReservationStockExhausted | Cause::RowPageUnbounded =>
            Outcome::Refused(Class::QuotaExceeded),
        Cause::Unauthorized | Cause::Forbidden | Cause::Withheld | Cause::ImmutableLineage
        | Cause::GrantRootRotationNotAuthorized | Cause::ProtectedRowUnreadable | Cause::ConstraintAboveWriter
        | Cause::FenceEnrolledCellMove | Cause::NoStableActor | Cause::LifecycleCapabilityRequired
        | Cause::BirthPoolUncovered => Outcome::Refused(Class::ScopeDenied),
        Cause::Gone | Cause::UnknownTable | Cause::NoDecision | Cause::CutUnsealable | Cause::ForkReservationMissing
        | Cause::FounderUndeclared | Cause::FeedPinLapsed | Cause::ErasureIssuedByAncestor =>
            Outcome::Refused(Class::NotFound),
        Cause::Terminal | Cause::Suspended | Cause::WriterQuarantined | Cause::PoolClosed | Cause::GenerationEnded
        | Cause::ForkDiscardSelected | Cause::ForkIdSpent | Cause::BirthEndedUnborn => Outcome::Refused(Class::Closed),
        Cause::Cancelled | Cause::Withdrawn => Outcome::Refused(Class::Cancelled),
        Cause::Unindexed | Cause::CounterType | Cause::OutOfWindow | Cause::NotErasable | Cause::InvalidPredicate
        | Cause::Unsupported | Cause::InvalidMutation | Cause::IncompatibleDefinition | Cause::InvalidReadWitness
        | Cause::ErasedAggregateField | Cause::UnitIdTooShort | Cause::CertificateRequired
        | Cause::ReservationDisabled | Cause::MemberIpv4 | Cause::PublicationWrongDatabase
        | Cause::ClientAdmissionTagInvalid | Cause::ClientAdmissionTagTooLarge | Cause::FounderAuthorityIntegrity
        | Cause::NotAFounder | Cause::SplitChildRejected | Cause::ZeroVector =>
            Outcome::Refused(Class::InvalidRequest),
        Cause::Conflict | Cause::Fenced | Cause::NotAfterPredecessor | Cause::LeadsTooFar | Cause::AssertFailed
        | Cause::CounterBound | Cause::PinConflict | Cause::NameTaken | Cause::HeadMoved | Cause::NotForkedAt
        | Cause::WriterEpochStale | Cause::ForkAttachSelected | Cause::OutsideWindow | Cause::Erased
        | Cause::Expired | Cause::RowAbsent | Cause::PoolNotEmpty | Cause::Duplicate
        | Cause::UnitErasedSinceDecision | Cause::GenerationBelowFloor | Cause::IncarnationChanged
        | Cause::RankedContinuationStale | Cause::FusionImageConflict | Cause::VersionMismatch
        | Cause::DatabaseIdTaken | Cause::NothingLost => Outcome::Refused(Class::GuardConflict),
        Cause::Unavailable | Cause::IncompleteHistory | Cause::NotWriter | Cause::Redirect | Cause::Moved
        | Cause::SealUnavailable | Cause::NotResident | Cause::IndexBuilding | Cause::VectorUncalibrated
        | Cause::NotSeat | Cause::ErasureBehind | Cause::EraseStagingHeld | Cause::ErasureFenced | Cause::SpanBusy
        | Cause::NoBirthPool | Cause::ReadOvertaken | Cause::PinFloorUntaken => Outcome::Transient,
        Cause::Internal | Cause::UnrecordableDecision | Cause::ReplicationDiffers | Cause::KeyMissing
        | Cause::ConfigurationDrift | Cause::ClockExhausted => Outcome::Permanent,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == outcome(reason)))]
pub(super) fn classify(reason: Cause) -> Outcome {
    match reason {
        Cause::Busy(Some(told)) | Cause::InvalidRequest(Some(told)) => Outcome::Refused(told),
        Cause::Busy(None) => Outcome::Transient,
        Cause::InvalidRequest(None) => Outcome::Refused(Class::InvalidRequest),
        Cause::RetryUnverifiable | Cause::KeyConflict | Cause::KeyExpired | Cause::RetryBirthRebound
        | Cause::RetryHistoryLost | Cause::RetryAnotherPlace | Cause::RestoreGivenUp =>
            Outcome::Refused(Class::KeyExhausted),
        Cause::BasisRetired | Cause::CursorExpired | Cause::BackupErased | Cause::HistoryTruncated
        | Cause::CutRetired | Cause::Undone | Cause::EraseRetired => Outcome::Refused(Class::HistoryTrimmed),
        Cause::BasisAfterPredecessor | Cause::LogRegressed => Outcome::Refused(Class::BasisAhead),
        Cause::Overloaded | Cause::LimitExceeded | Cause::AppendEnvelopeExceeded | Cause::StagingExhausted
        | Cause::CapacityExceeded | Cause::VectorWork | Cause::ReservationStockExhausted | Cause::RowPageUnbounded =>
            Outcome::Refused(Class::QuotaExceeded),
        Cause::Unauthorized | Cause::Forbidden | Cause::Withheld | Cause::ImmutableLineage
        | Cause::GrantRootRotationNotAuthorized | Cause::ProtectedRowUnreadable | Cause::ConstraintAboveWriter
        | Cause::FenceEnrolledCellMove | Cause::NoStableActor | Cause::LifecycleCapabilityRequired
        | Cause::BirthPoolUncovered => Outcome::Refused(Class::ScopeDenied),
        Cause::Gone | Cause::UnknownTable | Cause::NoDecision | Cause::CutUnsealable | Cause::ForkReservationMissing
        | Cause::FounderUndeclared | Cause::FeedPinLapsed | Cause::ErasureIssuedByAncestor =>
            Outcome::Refused(Class::NotFound),
        Cause::Terminal | Cause::Suspended | Cause::WriterQuarantined | Cause::PoolClosed | Cause::GenerationEnded
        | Cause::ForkDiscardSelected | Cause::ForkIdSpent | Cause::BirthEndedUnborn => Outcome::Refused(Class::Closed),
        Cause::Cancelled | Cause::Withdrawn => Outcome::Refused(Class::Cancelled),
        Cause::Unindexed | Cause::CounterType | Cause::OutOfWindow | Cause::NotErasable | Cause::InvalidPredicate
        | Cause::Unsupported | Cause::InvalidMutation | Cause::IncompatibleDefinition | Cause::InvalidReadWitness
        | Cause::ErasedAggregateField | Cause::UnitIdTooShort | Cause::CertificateRequired
        | Cause::ReservationDisabled | Cause::MemberIpv4 | Cause::PublicationWrongDatabase
        | Cause::ClientAdmissionTagInvalid | Cause::ClientAdmissionTagTooLarge | Cause::FounderAuthorityIntegrity
        | Cause::NotAFounder | Cause::SplitChildRejected | Cause::ZeroVector =>
            Outcome::Refused(Class::InvalidRequest),
        Cause::Conflict | Cause::Fenced | Cause::NotAfterPredecessor | Cause::LeadsTooFar | Cause::AssertFailed
        | Cause::CounterBound | Cause::PinConflict | Cause::NameTaken | Cause::HeadMoved | Cause::NotForkedAt
        | Cause::WriterEpochStale | Cause::ForkAttachSelected | Cause::OutsideWindow | Cause::Erased
        | Cause::Expired | Cause::RowAbsent | Cause::PoolNotEmpty | Cause::Duplicate
        | Cause::UnitErasedSinceDecision | Cause::GenerationBelowFloor | Cause::IncarnationChanged
        | Cause::RankedContinuationStale | Cause::FusionImageConflict | Cause::VersionMismatch
        | Cause::DatabaseIdTaken | Cause::NothingLost => Outcome::Refused(Class::GuardConflict),
        Cause::Unavailable | Cause::IncompleteHistory | Cause::NotWriter | Cause::Redirect | Cause::Moved
        | Cause::SealUnavailable | Cause::NotResident | Cause::IndexBuilding | Cause::VectorUncalibrated
        | Cause::NotSeat | Cause::ErasureBehind | Cause::EraseStagingHeld | Cause::ErasureFenced | Cause::SpanBusy
        | Cause::NoBirthPool | Cause::ReadOvertaken | Cause::PinFloorUntaken => Outcome::Transient,
        Cause::Internal | Cause::UnrecordableDecision | Cause::ReplicationDiffers | Cause::KeyMissing
        | Cause::ConfigurationDrift | Cause::ClockExhausted => Outcome::Permanent,
    }
}
