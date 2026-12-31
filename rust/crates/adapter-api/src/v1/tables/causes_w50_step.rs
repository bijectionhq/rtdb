//! Public refusal classes and the reasons that can be reconstructed without evidence.
//!
//! Mounted by `verification/verus/w50_a02_steps` and checked in place in the adapter.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: write_told
pub enum Cause {
    AppendEnvelopeExceeded, AssertFailed, BackupErased, BasisAfterPredecessor, BasisRetired, BirthEndedUnborn,
    BirthPoolUncovered, Busy, Cancelled, CapacityExceeded, CertificateRequired, ClockExhausted,
    ConfigurationDrift, Conflict, ConstraintAboveWriter, CounterBound, CounterType, CursorExpired, CutRetired,
    CutUnsealable, DatabaseIdTaken, Duplicate, EraseRetired, EraseStagingHeld, Erased, ErasedAggregateField,
    ErasureBehind, ErasureFenced, ErasureIssuedByAncestor, Expired, FeedPinLapsed,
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify(external_derive(PartialEq)))]
#[derive(PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub(super) enum Class {
    GuardFailed, UniqueViolation, CounterBound, CursorExpired, Unauthorized, NotFound, AlreadyExists,
    LimitExceeded, InvalidRequest, RetainedFloorViolated, Erased, Overloaded, Unavailable, UnknownOutcome,
    Conflict,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: write_told
pub(crate) enum Key {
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
pub(super) enum Pressure<'a> {
    Overloaded(i32),
    Busy(&'a str),
}

/// An explicit dimension wins even when it is zero.
/// Only a distinct producer code can recover a Busy refusal from the shared overload class.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match dimension {
        Some(value) => Pressure::Overloaded(value),
        None => match producer {
            Some(code) => if vstd::utf8::encode_utf8(code@).len() > 0 && code@ != busy@ && code@ != span_busy@ {
                Pressure::Busy(code)
            } else { Pressure::Overloaded(0) },
            None => Pressure::Overloaded(0),
        },
    },
))]
pub(super) fn pressure_step<'a>(
    dimension: Option<i32>, producer: Option<&'a str>, busy: &str, span_busy: &str,
) -> Pressure<'a> {
    match (dimension, producer) {
        (Some(value), _) => Pressure::Overloaded(value),
        (None, Some(code)) if !code.as_bytes().is_empty() && code != busy && code != span_busy => Pressure::Busy(code),
        (None, _) => Pressure::Overloaded(0),
    }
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
        Cause::AppendEnvelopeExceeded => Class::LimitExceeded,
        Cause::AssertFailed => Class::GuardFailed,
        Cause::BackupErased => Class::Erased,
        Cause::BasisAfterPredecessor => Class::Conflict,
        Cause::BasisRetired => Class::RetainedFloorViolated,
        Cause::BirthEndedUnborn => Class::Conflict,
        Cause::BirthPoolUncovered => Class::Unauthorized,
        Cause::Busy => Class::Overloaded,
        Cause::Cancelled => Class::Unavailable,
        Cause::CapacityExceeded => Class::CounterBound,
        Cause::CertificateRequired => Class::Unavailable,
        Cause::ClockExhausted => Class::Conflict,
        Cause::ConfigurationDrift => Class::Unauthorized,
        Cause::Conflict => Class::Conflict,
        Cause::ConstraintAboveWriter => Class::Unauthorized,
        Cause::CounterBound => Class::CounterBound,
        Cause::CounterType => Class::InvalidRequest,
        Cause::CursorExpired => Class::CursorExpired,
        Cause::CutRetired => Class::RetainedFloorViolated,
        Cause::CutUnsealable => Class::RetainedFloorViolated,
        Cause::DatabaseIdTaken => Class::AlreadyExists,
        Cause::Duplicate => Class::UniqueViolation,
        Cause::EraseRetired => Class::RetainedFloorViolated,
        Cause::EraseStagingHeld => Class::Overloaded,
        Cause::Erased => Class::Erased,
        Cause::ErasedAggregateField => Class::InvalidRequest,
        Cause::ErasureBehind => Class::Overloaded,
        Cause::ErasureFenced => Class::Overloaded,
        Cause::ErasureIssuedByAncestor => Class::Conflict,
        Cause::Expired => Class::Conflict,
        Cause::FeedPinLapsed => Class::CursorExpired,
        Cause::Fenced => Class::Unavailable,
        Cause::Forbidden => Class::Unauthorized,
        Cause::ForkIdSpent => Class::Conflict,
        Cause::FounderAuthorityIntegrity => Class::InvalidRequest,
        Cause::FounderUndeclared => Class::NotFound,
        Cause::FusionImageConflict => Class::Conflict,
        Cause::GenerationBelowFloor => Class::RetainedFloorViolated,
        Cause::GenerationEnded => Class::UnknownOutcome,
        Cause::Gone => Class::NotFound,
        Cause::GrantRootRotationNotAuthorized => Class::Unauthorized,
        Cause::HeadMoved => Class::Conflict,
        Cause::HistoryTruncated => Class::RetainedFloorViolated,
        Cause::IncarnationChanged => Class::Conflict,
        Cause::IncompatibleDefinition => Class::InvalidRequest,
        Cause::IncompleteHistory => Class::RetainedFloorViolated,
        Cause::IndexBuilding => Class::Conflict,
        Cause::Internal => Class::Unavailable,
        Cause::InvalidMutation => Class::InvalidRequest,
        Cause::InvalidPredicate => Class::InvalidRequest,
        Cause::InvalidReadWitness => Class::GuardFailed,
        Cause::InvalidRequest => Class::InvalidRequest,
        Cause::KeyConflict => Class::Conflict,
        Cause::KeyExpired => Class::UnknownOutcome,
        Cause::KeyMissing => Class::Unavailable,
        Cause::LeadsTooFar => Class::Conflict,
        Cause::LifecycleCapabilityRequired => Class::Unauthorized,
        Cause::LimitExceeded => Class::LimitExceeded,
        Cause::LogRegressed => Class::Unavailable,
        Cause::MemberIpv4 => Class::InvalidRequest,
        Cause::Moved => Class::Unavailable,
        Cause::NameTaken => Class::AlreadyExists,
        Cause::NoBirthPool => Class::Overloaded,
        Cause::NoDecision => Class::Conflict,
        Cause::NoStableActor => Class::Unauthorized,
        Cause::NotAFounder => Class::InvalidRequest,
        Cause::NotAfterPredecessor => Class::Conflict,
        Cause::NotErasable => Class::InvalidRequest,
        Cause::NotForkedAt => Class::Conflict,
        Cause::NotResident => Class::Unavailable,
        Cause::NotSeat => Class::Unavailable,
        Cause::NotWriter => Class::Unavailable,
        Cause::OutOfWindow => Class::InvalidRequest,
        Cause::OutsideWindow => Class::Conflict,
        Cause::Overloaded => Class::Overloaded,
        Cause::PinConflict => Class::Conflict,
        Cause::PoolClosed => Class::Conflict,
        Cause::PoolNotEmpty => Class::Conflict,
        Cause::ProtectedRowUnreadable => Class::Unauthorized,
        Cause::PublicationWrongDatabase => Class::InvalidRequest,
        Cause::RankedContinuationStale => Class::CursorExpired,
        Cause::ReadOvertaken => Class::Erased,
        Cause::Redirect => Class::Unavailable,
        Cause::ReplicationDiffers => Class::Unavailable,
        Cause::ReservationDisabled => Class::InvalidRequest,
        Cause::RestoreGivenUp => Class::Conflict,
        Cause::RetryAnotherPlace => Class::UnknownOutcome,
        Cause::RetryBirthRebound => Class::Conflict,
        Cause::RetryHistoryLost => Class::UnknownOutcome,
        Cause::RetryUnverifiable => Class::UnknownOutcome,
        Cause::RowPageUnbounded => Class::LimitExceeded,
        Cause::SealUnavailable => Class::Unavailable,
        Cause::SpanBusy => Class::Overloaded,
        Cause::StagingExhausted => Class::Overloaded,
        Cause::Suspended => Class::Unavailable,
        Cause::Terminal => Class::NotFound,
        Cause::Unauthorized => Class::Unauthorized,
        Cause::Unavailable => Class::Unavailable,
        Cause::Undone => Class::Conflict,
        Cause::Unindexed => Class::InvalidRequest,
        Cause::UnitErasedSinceDecision => Class::Erased,
        Cause::UnknownTable => Class::NotFound,
        Cause::UnrecordableDecision => Class::Unavailable,
        Cause::Unsupported => Class::InvalidRequest,
        Cause::VectorUncalibrated => Class::Unavailable,
        Cause::VectorWork => Class::LimitExceeded,
        Cause::VersionMismatch => Class::GuardFailed,
        Cause::Withdrawn => Class::Conflict,
        Cause::Withheld => Class::Unavailable,
        Cause::WriterEpochStale => Class::Unavailable,
        Cause::WriterQuarantined => Class::Unavailable,
        Cause::ZeroVector => Class::InvalidRequest,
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
        | Cause::GrantRootRotationNotAuthorized | Cause::NoStableActor | Cause::ConfigurationDrift => Class::Unauthorized,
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

/// Only this conflict exhausts a fork id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (*cause) is ForkIdSpent))]
pub(crate) fn fork_spent(cause: &Cause) -> bool {
    matches!(cause, Cause::ForkIdSpent)
}

/// An unverifiable receipt still has a position to resolve.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (key is Expired || key is OtherAnchor),
))]
// lean-link: write_told = RTDB.Core.WriteTold.keyClosed
pub(crate) fn key_closed(key: Key) -> bool {
    match key {
        Key::Expired | Key::OtherAnchor => true,
        Key::Unspecified | Key::Unverifiable | Key::Occupied => false,
    }
}

/// A report about the key cannot settle an individual exchange.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((*cause) is RetryUnverifiable || (*cause) is KeyExpired
        || (*cause) is RetryHistoryLost || (*cause) is RetryAnotherPlace),
))]
// lean-link: write_told = RTDB.Core.WriteTold.keyRelative
pub(crate) fn key_relative(cause: &Cause) -> bool {
    matches!(cause, Cause::RetryUnverifiable | Cause::KeyExpired | Cause::RetryHistoryLost | Cause::RetryAnotherPlace)
}

/// Only an access or pool denial rules out this creation attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((*cause) is Unauthorized || (*cause) is Forbidden || (*cause) is PoolClosed),
))]
// lean-link: write_told = RTDB.Core.WriteTold.creationDenied
pub(crate) fn creation_denied(cause: &Cause) -> bool {
    matches!(cause, Cause::Unauthorized | Cause::Forbidden | Cause::PoolClosed)
}

/// Evidence, when supplied, must agree with the reported class, even when the class alone would suffice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_effect && witness != Some(false))))]
// lean-link: write_told = RTDB.Core.WriteTold.refusalConsistent
pub(super) fn consistent(same_effect: bool, witness: Option<bool>) -> bool {
    match witness {
        Some(agrees) => same_effect && agrees,
        None => same_effect,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReasonSource<T> {
    Witness(T),
    Bare(Class),
}

/// Only an absent witness permits reconstruction from the public class.
/// In particular, contradictory evidence must never become a retryable bare refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if diagnostic != effect {
        None
    } else {
        match witness {
            Some((tag, reason)) => if public_class(tag) == class {
                Some(ReasonSource::Witness(reason))
            } else { None },
            None => Some(ReasonSource::Bare(class)),
        }
    },
))]
pub(super) fn reason_step<T>(
    effect: i32, diagnostic: i32, class: Class, witness: Option<(Cause, T)>,
) -> Option<ReasonSource<T>> {
    let same = diagnostic == effect;
    match witness {
        Some((tag, reason)) => {
            if consistent(same, Some(classify(tag) == class)) {
                Some(ReasonSource::Witness(reason))
            } else {
                None
            }
        }
        None => {
            if consistent(same, None) { Some(ReasonSource::Bare(class)) } else { None }
        }
    }
}
