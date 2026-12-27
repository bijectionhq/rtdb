//! The public identity is the declared detail when present, otherwise the kind.
//! Routes and overloaded dimensions have their own code tables.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::kind::{
    BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind,
    LimitKind, NotFoundKind, Overload, RouteRefusal, UnavailableKind, UnsupportedKind,
};
use super::{ROW_PAGE_UNBOUNDED, public::Detail};

pub(super) enum Identity<'a> {
    Detail(Detail),
    Kind(&'a Kind),
}

pub(super) enum KindName<'a> {
    Fixed(&'static str),
    Overload(Overload),
    Route(&'a RouteRefusal),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn selected(detail: Option<Detail>, kind: &Kind) -> Identity<'_> {
    match detail {
        Some(leaf) => Identity::Detail(leaf),
        None => Identity::Kind(kind),
    }
}

pub(super) open spec fn identifies(detail: Option<Detail>, asked: Detail) -> bool {
    detail == Some(asked)
}

pub(super) open spec fn wire_name(kind: &Kind) -> KindName<'_> {
    match kind {
        Kind::Busy(BusyKind::Busy) => KindName::Fixed("rtdb.error/busy"),
        Kind::Busy(BusyKind::Overloaded(dimension)) => KindName::Overload(*dimension),
        Kind::Busy(BusyKind::ResourceExhausted) => KindName::Fixed("rtdb.error/busy-resource-exhausted"),
        Kind::Conflict(ConflictKind::BirthPoolUncovered) => KindName::Fixed("rtdb.error/conflict-birth-pool-uncovered"),
        Kind::Conflict(ConflictKind::Conflict) => KindName::Fixed("rtdb.error/conflict"),
        Kind::Conflict(ConflictKind::CutUndone) => KindName::Fixed("rtdb.error/conflict-cut-undone"),
        Kind::Conflict(ConflictKind::EraseRetired) => KindName::Fixed("rtdb.error/conflict-erase-retired"),
        Kind::Conflict(ConflictKind::Erased { .. }) => KindName::Fixed("rtdb.error/conflict-erased"),
        Kind::Conflict(ConflictKind::Fenced) => KindName::Fixed("rtdb.error/conflict-fenced"),
        Kind::Conflict(ConflictKind::IncarnationChanged) => KindName::Fixed("rtdb/incarnation-changed"),
        Kind::Conflict(ConflictKind::OptimisticConflict) => KindName::Fixed("rtdb.error/conflict-optimistic-conflict"),
        Kind::Conflict(ConflictKind::PublicationAbandoned { .. }) => KindName::Fixed("rtdb.error/conflict-publication-abandoned"),
        Kind::Conflict(ConflictKind::PublicationMoved { .. }) => KindName::Fixed("rtdb.error/conflict-publication-moved"),
        Kind::Conflict(ConflictKind::RankedContinuationStale) => KindName::Fixed("rtdb.error/conflict-ranked-continuation-stale"),
        Kind::Conflict(ConflictKind::ReadExpired) => KindName::Fixed("rtdb.error/conflict-read-expired"),
        Kind::Conflict(ConflictKind::RetryAnotherPlace) => KindName::Fixed("rtdb.error/conflict-retry-another-place"),
        Kind::Conflict(ConflictKind::RetryHistoryLost) => KindName::Fixed("rtdb.error/conflict-retry-history-lost"),
        Kind::Conflict(ConflictKind::RetryUnverifiable { .. }) => KindName::Fixed("rtdb/retry-unverifiable"),
        Kind::Conflict(ConflictKind::SerializationFailure) => KindName::Fixed("rtdb.error/conflict-serialization-failure"),
        Kind::Conflict(ConflictKind::StagedErased { .. }) => KindName::Fixed("rtdb.error/conflict-staged-erased"),
        Kind::Conflict(ConflictKind::StagedRestored { .. }) => KindName::Fixed("rtdb.error/conflict-staged-restored"),
        Kind::Fault(FaultKind::Internal) => KindName::Fixed("rtdb.error/fault-internal"),
        Kind::Fault(FaultKind::UnrecordableDecision) => KindName::Fixed("rtdb.error/fault-unrecordable-decision"),
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed) => KindName::Fixed("rtdb.error/forbidden-authentication-failed"),
        Kind::Forbidden(ForbiddenKind::NoMatchingRule) => KindName::Fixed("rtdb.error/forbidden-no-matching-rule"),
        Kind::Forbidden(ForbiddenKind::PermissionDenied) => KindName::Fixed("rtdb.error/forbidden-permission-denied"),
        Kind::Incorrect(IncorrectKind::Invalid) => KindName::Fixed("rtdb.error/incorrect-invalid"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-batch-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-configuration"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::KeySize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-key-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-memory-budget"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-message-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinAccount)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-pin-account"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinDurable)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-pin-durable"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinRead)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-pin-read"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinSystem)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-pin-system"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-program"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::QuerySpill)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-query-spill"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RecordSize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-record-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RequestSize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-request-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-row-count"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::SeriesBytes)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-series-bytes"),
        Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) => KindName::Fixed("rtdb.error/incorrect-numeric-value-out-of-range"),
        Kind::Incorrect(IncorrectKind::RowPageUnbounded) => KindName::Fixed(ROW_PAGE_UNBOUNDED),
        Kind::Interrupted(InterruptedKind::Cancelled) => KindName::Fixed("rtdb.error/interrupted-cancelled"),
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => KindName::Fixed("rtdb.error/interrupted-completion-unknown"),
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => KindName::Fixed("rtdb.error/interrupted-deadline-exceeded"),
        Kind::Interrupted(InterruptedKind::Equivocated) => KindName::Fixed("rtdb.error/interrupted-equivocated"),
        Kind::Interrupted(InterruptedKind::Withdrawn) => KindName::Fixed("rtdb.error/interrupted-withdrawn"),
        Kind::NotFound(NotFoundKind::Database) => KindName::Fixed("rtdb.error/not-found-database"),
        Kind::NotFound(NotFoundKind::KeyExpired) => KindName::Fixed("rtdb.error/not-found-key-expired"),
        Kind::NotFound(NotFoundKind::NotFound) => KindName::Fixed("rtdb.error/not-found"),
        Kind::NotFound(NotFoundKind::NotRetained) => KindName::Fixed("rtdb.error/not-found-not-retained"),
        Kind::Route(route) => KindName::Route(route),
        Kind::Unavailable(UnavailableKind::KeyMissing) => KindName::Fixed("rtdb.error/unavailable-key-missing"),
        Kind::Unavailable(UnavailableKind::PeerIo) => KindName::Fixed("rtdb.error/unavailable-peer-io"),
        Kind::Unavailable(UnavailableKind::ReplicationDiffers) => KindName::Fixed("rtdb.error/unavailable-replication-differs"),
        Kind::Unavailable(UnavailableKind::Stopping) => KindName::Fixed("rtdb.error/unavailable-stopping"),
        Kind::Unavailable(UnavailableKind::TerminalUnsealed) => KindName::Fixed("rtdb.error/unavailable-terminal-unsealed"),
        Kind::Unavailable(UnavailableKind::Unavailable) => KindName::Fixed("rtdb.error/unavailable"),
        Kind::Unavailable(UnavailableKind::VectorUncalibrated) => KindName::Fixed("rtdb.error/unavailable-vector-uncalibrated"),
        Kind::Unsupported(UnsupportedKind::BehindSchema) => KindName::Fixed("rtdb.error/unsupported-behind-schema"),
        Kind::Unsupported(UnsupportedKind::Unsupported) => KindName::Fixed("rtdb.error/unsupported"),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == selected(detail, kind)))]
pub(super) fn identity(detail: Option<Detail>, kind: &Kind) -> Identity<'_> {
    match detail {
        None => Identity::Kind(kind),
        Some(leaf) => Identity::Detail(leaf),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == identifies(detail, asked)))]
pub(super) fn has_detail(detail: Option<Detail>, asked: Detail) -> bool {
    match detail {
        Some(leaf) => leaf == asked,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == wire_name(kind)))]
pub(super) fn kind_name(kind: &Kind) -> KindName<'_> {
    match kind {
        Kind::Incorrect(IncorrectKind::Invalid) => KindName::Fixed("rtdb.error/incorrect-invalid"),
        Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) => KindName::Fixed("rtdb.error/incorrect-numeric-value-out-of-range"),
        Kind::Incorrect(IncorrectKind::RowPageUnbounded) => KindName::Fixed(ROW_PAGE_UNBOUNDED),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-memory-budget"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-configuration"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-program"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-message-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RequestSize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-request-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::QuerySpill)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-query-spill"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-batch-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::KeySize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-key-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-row-count"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RecordSize)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-record-size"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::SeriesBytes)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-series-bytes"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinRead)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-pin-read"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinDurable)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-pin-durable"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinSystem)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-pin-system"),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinAccount)) => KindName::Fixed("rtdb.error/incorrect-limit-exceeded-pin-account"),
        Kind::Unsupported(UnsupportedKind::Unsupported) => KindName::Fixed("rtdb.error/unsupported"),
        Kind::Unsupported(UnsupportedKind::BehindSchema) => KindName::Fixed("rtdb.error/unsupported-behind-schema"),
        Kind::NotFound(NotFoundKind::NotFound) => KindName::Fixed("rtdb.error/not-found"),
        Kind::NotFound(NotFoundKind::Database) => KindName::Fixed("rtdb.error/not-found-database"),
        Kind::NotFound(NotFoundKind::KeyExpired) => KindName::Fixed("rtdb.error/not-found-key-expired"),
        Kind::NotFound(NotFoundKind::NotRetained) => KindName::Fixed("rtdb.error/not-found-not-retained"),
        Kind::Forbidden(ForbiddenKind::PermissionDenied) => KindName::Fixed("rtdb.error/forbidden-permission-denied"),
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed) => KindName::Fixed("rtdb.error/forbidden-authentication-failed"),
        Kind::Forbidden(ForbiddenKind::NoMatchingRule) => KindName::Fixed("rtdb.error/forbidden-no-matching-rule"),
        Kind::Conflict(ConflictKind::Conflict) => KindName::Fixed("rtdb.error/conflict"),
        Kind::Conflict(ConflictKind::OptimisticConflict) => KindName::Fixed("rtdb.error/conflict-optimistic-conflict"),
        Kind::Conflict(ConflictKind::SerializationFailure) => KindName::Fixed("rtdb.error/conflict-serialization-failure"),
        Kind::Conflict(ConflictKind::RankedContinuationStale) => KindName::Fixed("rtdb.error/conflict-ranked-continuation-stale"),
        Kind::Conflict(ConflictKind::ReadExpired) => KindName::Fixed("rtdb.error/conflict-read-expired"),
        Kind::Conflict(ConflictKind::CutUndone) => KindName::Fixed("rtdb.error/conflict-cut-undone"),
        Kind::Conflict(ConflictKind::Fenced) => KindName::Fixed("rtdb.error/conflict-fenced"),
        Kind::Conflict(ConflictKind::IncarnationChanged) => KindName::Fixed("rtdb/incarnation-changed"),
        Kind::Conflict(ConflictKind::BirthPoolUncovered) => KindName::Fixed("rtdb.error/conflict-birth-pool-uncovered"),
        Kind::Conflict(ConflictKind::Erased { .. }) => KindName::Fixed("rtdb.error/conflict-erased"),
        Kind::Conflict(ConflictKind::EraseRetired) => KindName::Fixed("rtdb.error/conflict-erase-retired"),
        Kind::Conflict(ConflictKind::PublicationMoved { .. }) => KindName::Fixed("rtdb.error/conflict-publication-moved"),
        Kind::Conflict(ConflictKind::PublicationAbandoned { .. }) => KindName::Fixed("rtdb.error/conflict-publication-abandoned"),
        Kind::Conflict(ConflictKind::StagedErased { .. }) => KindName::Fixed("rtdb.error/conflict-staged-erased"),
        Kind::Conflict(ConflictKind::StagedRestored { .. }) => KindName::Fixed("rtdb.error/conflict-staged-restored"),
        Kind::Conflict(ConflictKind::RetryUnverifiable { .. }) => KindName::Fixed("rtdb/retry-unverifiable"),
        Kind::Conflict(ConflictKind::RetryHistoryLost) => KindName::Fixed("rtdb.error/conflict-retry-history-lost"),
        Kind::Conflict(ConflictKind::RetryAnotherPlace) => KindName::Fixed("rtdb.error/conflict-retry-another-place"),
        Kind::Busy(BusyKind::Busy) => KindName::Fixed("rtdb.error/busy"),
        Kind::Busy(BusyKind::ResourceExhausted) => KindName::Fixed("rtdb.error/busy-resource-exhausted"),
        Kind::Busy(BusyKind::Overloaded(dimension)) => KindName::Overload(*dimension),
        Kind::Unavailable(UnavailableKind::Unavailable) => KindName::Fixed("rtdb.error/unavailable"),
        Kind::Unavailable(UnavailableKind::VectorUncalibrated) => KindName::Fixed("rtdb.error/unavailable-vector-uncalibrated"),
        Kind::Unavailable(UnavailableKind::Stopping) => KindName::Fixed("rtdb.error/unavailable-stopping"),
        Kind::Unavailable(UnavailableKind::PeerIo) => KindName::Fixed("rtdb.error/unavailable-peer-io"),
        Kind::Unavailable(UnavailableKind::TerminalUnsealed) => KindName::Fixed("rtdb.error/unavailable-terminal-unsealed"),
        Kind::Unavailable(UnavailableKind::KeyMissing) => KindName::Fixed("rtdb.error/unavailable-key-missing"),
        Kind::Unavailable(UnavailableKind::ReplicationDiffers) => KindName::Fixed("rtdb.error/unavailable-replication-differs"),
        Kind::Interrupted(InterruptedKind::Cancelled) => KindName::Fixed("rtdb.error/interrupted-cancelled"),
        Kind::Interrupted(InterruptedKind::Withdrawn) => KindName::Fixed("rtdb.error/interrupted-withdrawn"),
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => KindName::Fixed("rtdb.error/interrupted-deadline-exceeded"),
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => KindName::Fixed("rtdb.error/interrupted-completion-unknown"),
        Kind::Interrupted(InterruptedKind::Equivocated) => KindName::Fixed("rtdb.error/interrupted-equivocated"),
        Kind::Fault(FaultKind::Internal) => KindName::Fixed("rtdb.error/fault-internal"),
        Kind::Fault(FaultKind::UnrecordableDecision) => KindName::Fixed("rtdb.error/fault-unrecordable-decision"),
        Kind::Route(route) => KindName::Route(route),
    }
}
