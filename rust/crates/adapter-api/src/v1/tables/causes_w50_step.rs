//! Public refusal classes and the reasons that can be reconstructed without evidence.
//!
//! Mounted by `verification/verus/w50_a02_steps` and checked in place in the adapter.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cause {
    AppendEnvelopeExceeded, AssertFailed, BackupErased, BasisAfterPredecessor, BasisRetired, BirthEndedUnborn,
    BirthPoolUncovered, Busy, Cancelled, CapacityExceeded, CertificateRequired, ClockExhausted,
    ConfigurationDrift, Conflict, ConstraintAboveWriter, CounterBound, CounterType, CursorExpired, CutRetired,
    CutUnsealable, DatabaseIdTaken, Duplicate, EraseRetired, EraseStagingHeld, Erased, ErasedAggregateField,
    ErasureBehind, ErasureFenced, ErasureIssuedByAncestor, Expired, FeedPinLapsed, FenceEnrolledCellMove,
    Fenced, Forbidden, ForkIdSpent, FounderAuthorityIntegrity, FounderUndeclared, FusionImageConflict,
    GenerationBelowFloor, GenerationEnded, Gone, GrantRootRotationNotAuthorized, HeadMoved, HistoryTruncated,
    IncarnationChanged, IncompatibleDefinition, IncompleteHistory, IndexBuilding, Internal, InvalidMutation,
    InvalidPredicate, InvalidReadWitness, InvalidRequest, KeyConflict, KeyExpired, KeyMissing, LeadsTooFar,
    LifecycleCapabilityRequired, LimitExceeded, LogRegressed, MemberIpv4, Moved, NameTaken, NoBirthPool,
    NoDecision, NoStableActor, NotAFounder, NotAfterPredecessor, NotErasable, NotForkedAt, NotResident,
    NotSeat, NotWriter, OutOfWindow, OutsideWindow, Overloaded, PinConflict, PoolClosed, PoolNotEmpty,
    ProtectedRowUnreadable, PublicationWrongDatabase, RankedContinuationStale, ReadOvertaken, Redirect,
    ReplicationDiffers, ReservationDisabled, RestoreGivenUp, RetryAnotherPlace, RetryBirthRebound,
    RetryHistoryLost, RetryUnverifiable, RowPageUnbounded, SealUnavailable, SpanBusy, StagingExhausted,
    Suspended, Terminal, Unauthorized, Unavailable, Undone, Unindexed, UnitErasedSinceDecision, UnknownTable,
    UnrecordableDecision, Unsupported, VectorUncalibrated, VectorWork, VersionMismatch, Withdrawn, Withheld,
    WriterEpochStale, WriterQuarantined, ZeroVector,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Class {
    GuardFailed, UniqueViolation, CounterBound, CursorExpired, Unauthorized, NotFound, AlreadyExists,
    LimitExceeded, InvalidRequest, RetainedFloorViolated, Erased, Overloaded, Unavailable, UnknownOutcome,
    Conflict,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Key {
    Unspecified, Expired, Unverifiable, OtherAnchor, Occupied,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retry {
    KeyConflict, ForkIdSpent, Conflict, KeyExpired, RetryAnotherPlace, RetryUnverifiable(u64), GenerationEnded,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Service {
    Unavailable, Forbidden, UnknownTable, NameTaken, Overloaded,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Request {
    ReadOvertaken, AppendEnvelopeExceeded, RankedContinuationStale, IncompleteHistory, Unsupported,
    InvalidRequest,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fallback {
    Retry(Retry), Service(Service), Request(Request),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn public_class(cause: Cause) -> Class {
    match cause {
        Cause::AssertFailed | Cause::InvalidReadWitness | Cause::VersionMismatch => Class::GuardFailed,
        Cause::Duplicate => Class::UniqueViolation,
        Cause::CounterBound | Cause::CapacityExceeded => Class::CounterBound,
        Cause::CursorExpired | Cause::FeedPinLapsed | Cause::RankedContinuationStale => Class::CursorExpired,
        Cause::Unauthorized | Cause::Forbidden | Cause::BirthPoolUncovered | Cause::ProtectedRowUnreadable
        | Cause::ConstraintAboveWriter | Cause::LifecycleCapabilityRequired
        | Cause::GrantRootRotationNotAuthorized | Cause::NoStableActor | Cause::ConfigurationDrift
        | Cause::FenceEnrolledCellMove => Class::Unauthorized,
        Cause::Gone | Cause::Terminal | Cause::UnknownTable | Cause::FounderUndeclared => Class::NotFound,
        Cause::NameTaken | Cause::DatabaseIdTaken => Class::AlreadyExists,
        Cause::AppendEnvelopeExceeded | Cause::LimitExceeded | Cause::VectorWork | Cause::RowPageUnbounded => Class::LimitExceeded,
        Cause::InvalidRequest | Cause::InvalidMutation | Cause::InvalidPredicate | Cause::CounterType
        | Cause::ZeroVector | Cause::Unsupported | Cause::NotErasable | Cause::ErasedAggregateField
        | Cause::IncompatibleDefinition | Cause::Unindexed | Cause::MemberIpv4
        | Cause::FounderAuthorityIntegrity | Cause::NotAFounder | Cause::ReservationDisabled
        | Cause::PublicationWrongDatabase | Cause::OutOfWindow => Class::InvalidRequest,
        Cause::BasisRetired | Cause::HistoryTruncated | Cause::CutRetired | Cause::CutUnsealable
        | Cause::IncompleteHistory | Cause::GenerationBelowFloor | Cause::EraseRetired => Class::RetainedFloorViolated,
        Cause::Erased | Cause::UnitErasedSinceDecision | Cause::ReadOvertaken | Cause::BackupErased => Class::Erased,
        Cause::Overloaded | Cause::SpanBusy | Cause::Busy | Cause::StagingExhausted | Cause::NoBirthPool
        | Cause::ErasureBehind | Cause::EraseStagingHeld | Cause::ErasureFenced => Class::Overloaded,
        Cause::NotWriter | Cause::NotSeat | Cause::Redirect | Cause::NotResident | Cause::Moved
        | Cause::WriterEpochStale | Cause::Fenced | Cause::Unavailable | Cause::ReplicationDiffers
        | Cause::Suspended | Cause::SealUnavailable | Cause::Internal | Cause::Cancelled | Cause::KeyMissing
        | Cause::WriterQuarantined | Cause::Withheld | Cause::VectorUncalibrated | Cause::CertificateRequired
        | Cause::UnrecordableDecision | Cause::LogRegressed => Class::Unavailable,
        Cause::KeyExpired | Cause::RetryUnverifiable | Cause::RetryHistoryLost | Cause::RetryAnotherPlace
        | Cause::GenerationEnded => Class::UnknownOutcome,
        Cause::Conflict | Cause::IncarnationChanged | Cause::NotAfterPredecessor | Cause::LeadsTooFar
        | Cause::ClockExhausted | Cause::BasisAfterPredecessor | Cause::KeyConflict | Cause::OutsideWindow
        | Cause::Expired | Cause::PinConflict | Cause::HeadMoved | Cause::IndexBuilding | Cause::Undone
        | Cause::NoDecision | Cause::NotForkedAt | Cause::PoolNotEmpty | Cause::PoolClosed
        | Cause::ErasureIssuedByAncestor | Cause::FusionImageConflict | Cause::RetryBirthRebound
        | Cause::ForkIdSpent | Cause::RestoreGivenUp | Cause::BirthEndedUnborn | Cause::Withdrawn => Class::Conflict,
    }
}

/// Only the key state can distinguish a retry from an ordinary conflict or an ended generation.
pub(super) open spec fn unwitnessed(
    class: Class, key: Key, spent: bool, position: Option<u64>, feature: bool,
) -> Option<Fallback> {
    match class {
        Class::GuardFailed | Class::UniqueViolation | Class::CounterBound => None,
        Class::Conflict => Some(Fallback::Retry(match key {
            Key::Occupied => Retry::KeyConflict,
            _ if spent => Retry::ForkIdSpent,
            _ => Retry::Conflict,
        })),
        Class::UnknownOutcome => match key {
            Key::Expired => Some(Fallback::Retry(Retry::KeyExpired)),
            Key::OtherAnchor => Some(Fallback::Retry(Retry::RetryAnotherPlace)),
            Key::Unverifiable => match position {
                Some(at) => Some(Fallback::Retry(Retry::RetryUnverifiable(at))),
                None => None,
            },
            Key::Unspecified | Key::Occupied => Some(Fallback::Retry(Retry::GenerationEnded)),
        },
        Class::Unavailable => Some(Fallback::Service(Service::Unavailable)),
        Class::Unauthorized => Some(Fallback::Service(Service::Forbidden)),
        Class::NotFound => Some(Fallback::Service(Service::UnknownTable)),
        Class::AlreadyExists => Some(Fallback::Service(Service::NameTaken)),
        Class::Overloaded => Some(Fallback::Service(Service::Overloaded)),
        Class::Erased => Some(Fallback::Request(Request::ReadOvertaken)),
        Class::LimitExceeded => Some(Fallback::Request(Request::AppendEnvelopeExceeded)),
        Class::CursorExpired => Some(Fallback::Request(Request::RankedContinuationStale)),
        Class::RetainedFloorViolated => Some(Fallback::Request(Request::IncompleteHistory)),
        Class::InvalidRequest => Some(Fallback::Request(if feature { Request::Unsupported } else { Request::InvalidRequest })),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == public_class(cause)))]
pub(super) fn classify(cause: Cause) -> Class {
    match cause {
        Cause::AssertFailed | Cause::InvalidReadWitness | Cause::VersionMismatch => Class::GuardFailed,
        Cause::Duplicate => Class::UniqueViolation,
        Cause::CounterBound | Cause::CapacityExceeded => Class::CounterBound,
        Cause::CursorExpired | Cause::FeedPinLapsed | Cause::RankedContinuationStale => Class::CursorExpired,
        Cause::Unauthorized | Cause::Forbidden | Cause::BirthPoolUncovered | Cause::ProtectedRowUnreadable
        | Cause::ConstraintAboveWriter | Cause::LifecycleCapabilityRequired
        | Cause::GrantRootRotationNotAuthorized | Cause::NoStableActor | Cause::ConfigurationDrift
        | Cause::FenceEnrolledCellMove => Class::Unauthorized,
        Cause::Gone | Cause::Terminal | Cause::UnknownTable | Cause::FounderUndeclared => Class::NotFound,
        Cause::NameTaken | Cause::DatabaseIdTaken => Class::AlreadyExists,
        Cause::AppendEnvelopeExceeded | Cause::LimitExceeded | Cause::VectorWork | Cause::RowPageUnbounded => Class::LimitExceeded,
        Cause::InvalidRequest | Cause::InvalidMutation | Cause::InvalidPredicate | Cause::CounterType
        | Cause::ZeroVector | Cause::Unsupported | Cause::NotErasable | Cause::ErasedAggregateField
        | Cause::IncompatibleDefinition | Cause::Unindexed | Cause::MemberIpv4
        | Cause::FounderAuthorityIntegrity | Cause::NotAFounder | Cause::ReservationDisabled
        | Cause::PublicationWrongDatabase | Cause::OutOfWindow => Class::InvalidRequest,
        Cause::BasisRetired | Cause::HistoryTruncated | Cause::CutRetired | Cause::CutUnsealable
        | Cause::IncompleteHistory | Cause::GenerationBelowFloor | Cause::EraseRetired => Class::RetainedFloorViolated,
        Cause::Erased | Cause::UnitErasedSinceDecision | Cause::ReadOvertaken | Cause::BackupErased => Class::Erased,
        Cause::Overloaded | Cause::SpanBusy | Cause::Busy | Cause::StagingExhausted | Cause::NoBirthPool
        | Cause::ErasureBehind | Cause::EraseStagingHeld | Cause::ErasureFenced => Class::Overloaded,
        Cause::NotWriter | Cause::NotSeat | Cause::Redirect | Cause::NotResident | Cause::Moved
        | Cause::WriterEpochStale | Cause::Fenced | Cause::Unavailable | Cause::ReplicationDiffers
        | Cause::Suspended | Cause::SealUnavailable | Cause::Internal | Cause::Cancelled | Cause::KeyMissing
        | Cause::WriterQuarantined | Cause::Withheld | Cause::VectorUncalibrated | Cause::CertificateRequired
        | Cause::UnrecordableDecision | Cause::LogRegressed => Class::Unavailable,
        Cause::KeyExpired | Cause::RetryUnverifiable | Cause::RetryHistoryLost | Cause::RetryAnotherPlace
        | Cause::GenerationEnded => Class::UnknownOutcome,
        Cause::Conflict | Cause::IncarnationChanged | Cause::NotAfterPredecessor | Cause::LeadsTooFar
        | Cause::ClockExhausted | Cause::BasisAfterPredecessor | Cause::KeyConflict | Cause::OutsideWindow
        | Cause::Expired | Cause::PinConflict | Cause::HeadMoved | Cause::IndexBuilding | Cause::Undone
        | Cause::NoDecision | Cause::NotForkedAt | Cause::PoolNotEmpty | Cause::PoolClosed
        | Cause::ErasureIssuedByAncestor | Cause::FusionImageConflict | Cause::RetryBirthRebound
        | Cause::ForkIdSpent | Cause::RestoreGivenUp | Cause::BirthEndedUnborn | Cause::Withdrawn => Class::Conflict,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == unwitnessed(class, key, spent, position, feature),
))]
pub(super) fn fallback(
    class: Class, key: Key, spent: bool, position: Option<u64>, feature: bool,
) -> Option<Fallback> {
    match class {
        Class::GuardFailed | Class::UniqueViolation | Class::CounterBound => None,
        Class::Conflict => Some(Fallback::Retry(match key {
            Key::Occupied => Retry::KeyConflict,
            _ => if spent { Retry::ForkIdSpent } else { Retry::Conflict },
        })),
        Class::UnknownOutcome => match key {
            Key::Expired => Some(Fallback::Retry(Retry::KeyExpired)),
            Key::OtherAnchor => Some(Fallback::Retry(Retry::RetryAnotherPlace)),
            Key::Unverifiable => match position {
                Some(at) => Some(Fallback::Retry(Retry::RetryUnverifiable(at))),
                None => None,
            },
            Key::Unspecified | Key::Occupied => Some(Fallback::Retry(Retry::GenerationEnded)),
        },
        Class::Unavailable => Some(Fallback::Service(Service::Unavailable)),
        Class::Unauthorized => Some(Fallback::Service(Service::Forbidden)),
        Class::NotFound => Some(Fallback::Service(Service::UnknownTable)),
        Class::AlreadyExists => Some(Fallback::Service(Service::NameTaken)),
        Class::Overloaded => Some(Fallback::Service(Service::Overloaded)),
        Class::Erased => Some(Fallback::Request(Request::ReadOvertaken)),
        Class::LimitExceeded => Some(Fallback::Request(Request::AppendEnvelopeExceeded)),
        Class::CursorExpired => Some(Fallback::Request(Request::RankedContinuationStale)),
        Class::RetainedFloorViolated => Some(Fallback::Request(Request::IncompleteHistory)),
        Class::InvalidRequest => Some(Fallback::Request(if feature { Request::Unsupported } else { Request::InvalidRequest })),
    }
}
