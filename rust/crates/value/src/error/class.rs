//! Stable caller actions. Storage and placement details stay with the producer.
use super::{error_w46_step::has_detail, kind::{ConflictKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, RouteRefusal}, public};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use ErrorClass as Class;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Eq, PartialEq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[repr(i32)]
pub enum ErrorClass {
    Conflict = 1,
    GuardFailed = 2,
    UniqueViolation = 3,
    CounterBound = 4,
    Unauthorized = 5,
    NotFound = 6,
    AlreadyExists = 7,
    InvalidRequest = 8,
    CursorExpired = 9,
    RetainedFloorViolated = 10,
    Erased = 11,
    LimitExceeded = 12,
    Overloaded = 13,
    Unavailable = 14,
    UnknownOutcome = 15,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Only these public details refine the action of the underlying kind.
pub(super) open spec fn caller_action(detail: Option<public::Detail>, kind: &Kind) -> ErrorClass {
    if detail == Some(public::Detail::of_wire(24)) || detail == Some(public::Detail::of_wire(126)) {
        Class::GuardFailed
    } else if detail == Some(public::Detail::of_wire(136)) {
        Class::UniqueViolation
    } else if detail == Some(public::Detail::of_wire(129)) {
        Class::CounterBound
    } else if detail == Some(public::Detail::of_wire(63)) || detail == Some(public::Detail::of_wire(198)) {
        Class::AlreadyExists
    } else if detail == Some(public::Detail::of_wire(61)) {
        Class::Unavailable
    } else if detail == Some(public::Detail::of_wire(55)) || detail == Some(public::Detail::of_wire(57)) || detail == Some(public::Detail::of_wire(142)) {
        Class::RetainedFloorViolated
    } else if detail == Some(public::Detail::of_wire(137)) {
        Class::Erased
    } else if detail == Some(public::Detail::of_wire(72)) {
        Class::UnknownOutcome
    } else {
        match kind {
            Kind::Incorrect(IncorrectKind::LimitExceeded(_) | IncorrectKind::RowPageUnbounded) => Class::LimitExceeded,
            Kind::Incorrect(_) | Kind::Unsupported(_) => Class::InvalidRequest,
            Kind::Forbidden(_) | Kind::Conflict(ConflictKind::BirthPoolUncovered) => Class::Unauthorized,
            Kind::NotFound(NotFoundKind::NotRetained) | Kind::Conflict(ConflictKind::EraseRetired) => Class::RetainedFloorViolated,
            Kind::NotFound(NotFoundKind::KeyExpired) |
            Kind::Conflict(ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace | ConflictKind::RetryUnverifiable { .. }) |
            Kind::Interrupted(InterruptedKind::CompletionUnknown | InterruptedKind::Equivocated) => Class::UnknownOutcome,
            Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone) => Class::NotFound,
            Kind::Conflict(ConflictKind::RankedContinuationStale | ConflictKind::ReadExpired) => Class::CursorExpired,
            Kind::Conflict(ConflictKind::Erased { .. } | ConflictKind::StagedErased { .. }) => Class::Erased,
            Kind::Conflict(ConflictKind::Fenced) | Kind::Route(_) | Kind::Unavailable(_) | Kind::Interrupted(_) | Kind::Fault(_) => Class::Unavailable,
            Kind::Conflict(_) => Class::Conflict,
            Kind::Busy(_) => Class::Overloaded,
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == caller_action(detail, kind)))]
pub(super) fn classify(detail: Option<public::Detail>, kind: &Kind) -> ErrorClass {
    if has_detail(detail, public::ASSERT_FAILED) || has_detail(detail, public::INVALID_READ_WITNESS) {
        return Class::GuardFailed;
    }
    if has_detail(detail, public::DUPLICATE) {
        return Class::UniqueViolation;
    }
    if has_detail(detail, public::CAPACITY_EXCEEDED) {
        return Class::CounterBound;
    }
    if has_detail(detail, public::NAME_TAKEN) || has_detail(detail, public::ID_TAKEN) {
        return Class::AlreadyExists;
    }
    if has_detail(detail, public::WRITER_EPOCH_STALE) {
        return Class::Unavailable;
    }
    if has_detail(detail, public::CUT_RETIRED) || has_detail(detail, public::INCOMPLETE_HISTORY) || has_detail(detail, public::GENERATION_BELOW_FLOOR) {
        return Class::RetainedFloorViolated;
    }
    if has_detail(detail, public::UNIT_ERASED_SINCE_DECISION) {
        return Class::Erased;
    }
    if has_detail(detail, public::OUTCOME_UNKNOWN) {
        return Class::UnknownOutcome;
    }
    match kind {
        Kind::Incorrect(IncorrectKind::LimitExceeded(_) | IncorrectKind::RowPageUnbounded) => Class::LimitExceeded,
        Kind::Incorrect(_) | Kind::Unsupported(_) => Class::InvalidRequest,
        Kind::Forbidden(_) | Kind::Conflict(ConflictKind::BirthPoolUncovered) => Class::Unauthorized,
        Kind::NotFound(NotFoundKind::NotRetained) | Kind::Conflict(ConflictKind::EraseRetired) => Class::RetainedFloorViolated,
        Kind::NotFound(NotFoundKind::KeyExpired) |
        Kind::Conflict(ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace | ConflictKind::RetryUnverifiable { .. }) |
        Kind::Interrupted(InterruptedKind::CompletionUnknown | InterruptedKind::Equivocated) => Class::UnknownOutcome,
        Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone) => Class::NotFound,
        Kind::Conflict(ConflictKind::RankedContinuationStale | ConflictKind::ReadExpired) => Class::CursorExpired,
        Kind::Conflict(ConflictKind::Erased { .. } | ConflictKind::StagedErased { .. }) => Class::Erased,
        Kind::Conflict(ConflictKind::Fenced) | Kind::Route(_) | Kind::Unavailable(_) | Kind::Interrupted(_) | Kind::Fault(_) => Class::Unavailable,
        Kind::Conflict(_) => Class::Conflict,
        Kind::Busy(_) => Class::Overloaded,
    }
}
