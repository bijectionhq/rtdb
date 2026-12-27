//! Stable caller actions. Storage and placement details stay with the producer.
use super::{Anomaly, ConflictKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, RouteRefusal, public};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

impl Anomaly {
    pub fn class(&self) -> ErrorClass {
        use ErrorClass as Class;
        match self.code.detail {
            Some(public::ASSERT_FAILED | public::INVALID_READ_WITNESS) => return Class::GuardFailed,
            Some(public::DUPLICATE) => return Class::UniqueViolation,
            Some(public::CAPACITY_EXCEEDED) => return Class::CounterBound,
            Some(public::NAME_TAKEN | public::ID_TAKEN) => return Class::AlreadyExists,
            Some(public::WRITER_EPOCH_STALE) => return Class::Unavailable,
            Some(public::CUT_RETIRED | public::INCOMPLETE_HISTORY | public::GENERATION_BELOW_FLOOR) => return Class::RetainedFloorViolated,
            Some(public::UNIT_ERASED_SINCE_DECISION) => return Class::Erased,
            Some(public::OUTCOME_UNKNOWN) => return Class::UnknownOutcome,
            _ => {}
        }
        match &self.kind {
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
