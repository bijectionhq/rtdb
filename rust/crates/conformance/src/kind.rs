//! The catalogue groups unread evidence together and keeps each fence failure distinct.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_client_api::{fence::FenceRefusal, submit::Refusal};

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, Ord, PartialEq, PartialOrd))]
pub enum RefusalKind {
    OutsideWindow,
    NotAfterPredecessor,
    LeadsTooFar,
    ClockExhausted,
    BasisRetired,
    BasisAfterPredecessor,
    AssertFailed,
    CounterBound,
    CounterType,
    ZeroVector,
    Expired,
    UnknownTable,
    IndexBuilding,
    InvalidMutation,
    IncompatibleDefinition,
    RetryUnverifiable,
    KeyConflict,
    KeyExpired,
    InvalidKey,
    Erased,
    HistoryRegressed,
    EvidenceUnavailable,
    StoredContradiction,
    ReservationDeferred,
    ProtectedRowUnreadable,
    InvalidReadWitness,
    ErasedAggregateField,
    InvalidPredicate,
    CapacityExceeded,
    Unauthorized,
    Unsupported,
    Duplicate,
    ConstraintAboveWriter,
    FenceFenced,
    FencesUnconfirmed,
    FencesUnenrolled,
    IncarnationChanged,
    GlobalChanged,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RefusalKind {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Self::OutsideWindow => *refusal is OutsideWindow,
            Self::NotAfterPredecessor => *refusal is NotAfterPredecessor,
            Self::LeadsTooFar => *refusal is LeadsTooFar,
            Self::ClockExhausted => *refusal is ClockExhausted,
            Self::BasisRetired => *refusal is BasisRetired,
            Self::BasisAfterPredecessor => *refusal is BasisAfterPredecessor,
            Self::AssertFailed => *refusal is AssertFailed,
            Self::CounterBound => *refusal is CounterBound,
            Self::CounterType => *refusal is CounterType,
            Self::ZeroVector => *refusal is ZeroVector,
            Self::Expired => *refusal is Expired,
            Self::UnknownTable => *refusal is UnknownTable,
            Self::IndexBuilding => *refusal is IndexBuilding,
            Self::InvalidMutation => *refusal is InvalidMutation,
            Self::IncompatibleDefinition => *refusal is IncompatibleDefinition,
            Self::RetryUnverifiable => *refusal is RetryUnverifiable,
            Self::KeyConflict => *refusal is KeyConflict,
            Self::KeyExpired => *refusal is KeyExpired,
            Self::InvalidKey => *refusal is InvalidKey,
            Self::Erased => *refusal is Erased,
            Self::HistoryRegressed => *refusal is HistoryRegressed,
            Self::EvidenceUnavailable => (*refusal is EvidenceUnavailable) || (*refusal is BoundUnread) || (*refusal is UniqueUnread),
            Self::StoredContradiction => *refusal is StoredContradiction,
            Self::ReservationDeferred => *refusal is ReservationDeferred,
            Self::ProtectedRowUnreadable => *refusal is ProtectedRowUnreadable,
            Self::InvalidReadWitness => *refusal is InvalidReadWitness,
            Self::ErasedAggregateField => *refusal is ErasedAggregateField,
            Self::InvalidPredicate => *refusal is InvalidPredicate,
            Self::CapacityExceeded => *refusal is CapacityExceeded,
            Self::Unauthorized => *refusal is Unauthorized,
            Self::Unsupported => *refusal is Unsupported,
            Self::Duplicate => *refusal is Duplicate,
            Self::ConstraintAboveWriter => *refusal is ConstraintAboveWriter,
            Self::FenceFenced => *refusal matches Refusal::Fence(FenceRefusal::Fenced { .. }),
            Self::FencesUnconfirmed => *refusal matches Refusal::Fence(FenceRefusal::FencesUnconfirmed { .. }),
            Self::FencesUnenrolled => *refusal matches Refusal::Fence(FenceRefusal::FencesUnenrolled { .. }),
            Self::IncarnationChanged => *refusal is IncarnationChanged,
            Self::GlobalChanged => (*refusal is GlobalChanged) || (*refusal is GlobalChangedAt),
        },
    ))]
    pub(crate) fn classify(refusal: &Refusal) -> Self {
        match refusal {
            Refusal::OutsideWindow(_) => Self::OutsideWindow,
            Refusal::NotAfterPredecessor { .. } => Self::NotAfterPredecessor,
            Refusal::LeadsTooFar => Self::LeadsTooFar,
            Refusal::ClockExhausted => Self::ClockExhausted,
            Refusal::BasisRetired { .. } => Self::BasisRetired,
            Refusal::BasisAfterPredecessor { .. } => Self::BasisAfterPredecessor,
            Refusal::AssertFailed { .. } => Self::AssertFailed,
            Refusal::CounterBound { .. } => Self::CounterBound,
            Refusal::CounterType { .. } => Self::CounterType,
            Refusal::ZeroVector { .. } => Self::ZeroVector,
            Refusal::Expired { .. } => Self::Expired,
            Refusal::UnknownTable { .. } => Self::UnknownTable,
            Refusal::IndexBuilding { .. } => Self::IndexBuilding,
            Refusal::InvalidMutation { .. } => Self::InvalidMutation,
            Refusal::IncompatibleDefinition { .. } => Self::IncompatibleDefinition,
            Refusal::RetryUnverifiable { .. } => Self::RetryUnverifiable,
            Refusal::KeyConflict => Self::KeyConflict,
            Refusal::KeyExpired => Self::KeyExpired,
            Refusal::InvalidKey => Self::InvalidKey,
            Refusal::Erased { .. } => Self::Erased,
            Refusal::HistoryRegressed { .. } => Self::HistoryRegressed,
            Refusal::EvidenceUnavailable | Refusal::BoundUnread { .. } | Refusal::UniqueUnread(_)
            => Self::EvidenceUnavailable,
            Refusal::StoredContradiction { .. } => Self::StoredContradiction,
            Refusal::ReservationDeferred { .. } => Self::ReservationDeferred,
            Refusal::CapacityExceeded(_) => Self::CapacityExceeded,
            Refusal::Unauthorized => Self::Unauthorized,
            Refusal::Unsupported { .. } => Self::Unsupported,
            Refusal::Duplicate { .. } => Self::Duplicate,
            Refusal::ConstraintAboveWriter => Self::ConstraintAboveWriter,
            Refusal::ProtectedRowUnreadable => Self::ProtectedRowUnreadable,
            Refusal::InvalidReadWitness { .. } => Self::InvalidReadWitness,
            Refusal::ErasedAggregateField => Self::ErasedAggregateField,
            Refusal::InvalidPredicate { .. } => Self::InvalidPredicate,
            Refusal::Fence(cause) => match cause {
                FenceRefusal::Fenced { .. } => Self::FenceFenced,
                FenceRefusal::FencesUnconfirmed { .. } => Self::FencesUnconfirmed,
                FenceRefusal::FencesUnenrolled { .. } => Self::FencesUnenrolled,
            },
            Refusal::GlobalChanged | Refusal::GlobalChangedAt { .. } => Self::GlobalChanged,
            Refusal::IncarnationChanged => Self::IncarnationChanged,
        }
    }
}

impl From<&Refusal> for RefusalKind {
    fn from(refusal: &Refusal) -> Self {
        Self::classify(refusal)
    }
}
