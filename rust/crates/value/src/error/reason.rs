//! The mechanical reason of an unapplied storage request, before any doubt about its key is considered.

use super::{
    error_w46_step::has_detail,
    kind::{BusyKind, ConflictKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, RouteRefusal, UnavailableKind},
    public,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the storage decided against a request.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash))]
pub enum StorageRefusal {
    /// The state that stands differs from the one that the request needs.
    GuardConflict,
    /// The caller may not do this, or not here.
    ScopeDenied,
    /// The retry key decides nothing any more: it expired, or it is bound to another request or birth.
    KeyExhausted,
    /// The history that the request names is no longer kept, or a restore undid it.
    HistoryTrimmed,
    /// The request names a position that the head has not reached.
    BasisAhead,
    /// A limit, a budget or a stock has no room for the request.
    QuotaExceeded,
    /// The request is malformed, or asks for something that this storage does not serve.
    InvalidRequest,
    /// What the request names is not here.
    NotFound,
    /// What the request names has ended, or takes no such request while it stands as it does.
    Closed,
    /// The call ended before the request was decided.
    Cancelled,
}

/// How long the cause of a failure lasts.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash))]
pub enum Failure {
    /// The cause can pass without a change to the request.
    Transient,
    /// The cause stays until somebody repairs or changes the deployment.
    Permanent,
}

/// What became of one request.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash))]
pub enum OutcomeClass {
    Done,
    /// Nothing was applied, and the storage decided so.
    Refused(StorageRefusal),
    /// The request may have applied. Only its own retry key settles it.
    Unknown,
    /// Nothing was applied, and the request is not the cause.
    Failed(Failure),
}

use Failure::{Permanent, Transient};
use OutcomeClass::{Failed, Refused};
use StorageRefusal::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Only a refusal or a failure can describe an unapplied request.
pub(super) open spec fn reason_of(kind: &Kind) -> OutcomeClass {
    match kind {
        Kind::Incorrect(IncorrectKind::LimitExceeded(_) | IncorrectKind::RowPageUnbounded)
        | Kind::Busy(BusyKind::Overloaded(_) | BusyKind::ResourceExhausted) => Refused(QuotaExceeded),
        Kind::Incorrect(_) | Kind::Unsupported(_) => Refused(InvalidRequest),
        Kind::NotFound(NotFoundKind::KeyExpired)
        | Kind::Conflict(ConflictKind::RetryUnverifiable { .. } | ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace)
            => Refused(KeyExhausted),
        Kind::NotFound(NotFoundKind::NotRetained) | Kind::Conflict(ConflictKind::CutUndone | ConflictKind::EraseRetired)
            => Refused(HistoryTrimmed),
        Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone) => Refused(NotFound),
        Kind::Forbidden(_) | Kind::Conflict(ConflictKind::BirthPoolUncovered) => Refused(ScopeDenied),
        Kind::Conflict(ConflictKind::ReadExpired) | Kind::Busy(_) | Kind::Route(_) => Failed(Transient),
        Kind::Conflict(_) => Refused(GuardConflict),
        Kind::Interrupted(InterruptedKind::Equivocated) | Kind::Fault(_)
        | Kind::Unavailable(UnavailableKind::KeyMissing | UnavailableKind::ReplicationDiffers) => Failed(Permanent),
        Kind::Interrupted(_) => Refused(Cancelled),
        Kind::Unavailable(_) => Failed(Transient),
    }
}

pub(super) open spec fn refined(detail: Option<public::Detail>, kind: &Kind) -> OutcomeClass {
    if detail == Some(public::Detail::of_wire(52)) || detail == Some(public::Detail::of_wire(74))
        || detail == Some(public::Detail::of_wire(75)) || detail == Some(public::Detail::of_wire(183)) {
        Refused(GuardConflict)
    } else if detail == Some(public::Detail::of_wire(55)) {
        Refused(HistoryTrimmed)
    } else if detail == Some(public::Detail::of_wire(57)) || detail == Some(public::Detail::of_wire(17)) {
        Failed(Transient)
    } else if detail == Some(public::Detail::of_wire(189)) {
        Failed(Permanent)
    } else if detail == Some(public::Detail::of_wire(27)) || detail == Some(public::Detail::of_wire(181))
        || detail == Some(public::Detail::of_wire(197)) {
        Refused(KeyExhausted)
    } else if detail == Some(public::Detail::of_wire(129)) || detail == Some(public::Detail::of_wire(134))
        || detail == Some(public::Detail::of_wire(83)) || detail == Some(public::Detail::of_wire(84)) {
        Refused(QuotaExceeded)
    } else if detail == Some(public::Detail::of_wire(28)) || detail == Some(public::Detail::of_wire(62))
        || detail == Some(public::Detail::of_wire(82)) || detail == Some(public::Detail::of_wire(132))
        || detail == Some(public::Detail::of_wire(122)) || detail == Some(public::Detail::of_wire(196))
        || detail == Some(public::Detail::of_wire(199)) {
        Refused(Closed)
    } else if detail == Some(public::Detail::of_wire(34)) {
        Refused(BasisAhead)
    } else {
        reason_of(kind)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reason_of(kind), out is Refused || out is Failed,
))]
pub(super) fn by_kind(kind: &Kind) -> OutcomeClass {
    match kind {
        Kind::Incorrect(IncorrectKind::LimitExceeded(_) | IncorrectKind::RowPageUnbounded) => Refused(QuotaExceeded),
        Kind::Incorrect(IncorrectKind::Invalid | IncorrectKind::NumericValueOutOfRange) | Kind::Unsupported(_) => Refused(InvalidRequest),
        Kind::NotFound(NotFoundKind::KeyExpired) => Refused(KeyExhausted),
        Kind::NotFound(NotFoundKind::NotRetained) => Refused(HistoryTrimmed),
        Kind::NotFound(NotFoundKind::Database | NotFoundKind::NotFound) => Refused(NotFound),
        Kind::Forbidden(_) => Refused(ScopeDenied),
        Kind::Conflict(conflict) => match conflict {
            ConflictKind::RetryUnverifiable { .. } | ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace => Refused(KeyExhausted),
            ConflictKind::CutUndone | ConflictKind::EraseRetired => Refused(HistoryTrimmed),
            ConflictKind::BirthPoolUncovered => Refused(ScopeDenied),
            ConflictKind::ReadExpired => Failed(Transient),
            ConflictKind::Conflict | ConflictKind::OptimisticConflict | ConflictKind::SerializationFailure | ConflictKind::RankedContinuationStale
            | ConflictKind::PublicationMoved { .. } | ConflictKind::PublicationAbandoned { .. } | ConflictKind::StagedErased { .. }
            | ConflictKind::StagedRestored { .. } | ConflictKind::Fenced | ConflictKind::Erased { .. }
            | ConflictKind::IncarnationChanged => Refused(GuardConflict),
        },
        Kind::Busy(BusyKind::Overloaded(_) | BusyKind::ResourceExhausted) => Refused(QuotaExceeded),
        Kind::Busy(BusyKind::Busy) => Failed(Transient),
        Kind::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::DeadlineExceeded
            | InterruptedKind::CompletionUnknown) => Refused(Cancelled),
        Kind::Interrupted(InterruptedKind::Equivocated) => Failed(Permanent),
        Kind::Route(RouteRefusal::Gone) => Refused(NotFound),
        Kind::Route(RouteRefusal::Moved { .. } | RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing
            | RouteRefusal::NoWriter | RouteRefusal::NotSeat) => Failed(Transient),
        Kind::Unavailable(UnavailableKind::KeyMissing | UnavailableKind::ReplicationDiffers) | Kind::Fault(_) => Failed(Permanent),
        Kind::Unavailable(UnavailableKind::Unavailable | UnavailableKind::Stopping | UnavailableKind::PeerIo
            | UnavailableKind::TerminalUnsealed | UnavailableKind::VectorUncalibrated) => Failed(Transient),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refined(detail, kind), out is Refused || out is Failed,
))]
pub(super) fn by_detail(detail: Option<public::Detail>, kind: &Kind) -> OutcomeClass {
    if has_detail(detail, public::PIN_CONFLICT) || has_detail(detail, public::NOT_DISPOSED)
        || has_detail(detail, public::NOT_ENDED) || has_detail(detail, public::STALE_WORK_BOUND_LOWERED) {
        return Refused(GuardConflict);
    }
    if has_detail(detail, public::CUT_RETIRED) {
        return Refused(HistoryTrimmed);
    }
    if has_detail(detail, public::INCOMPLETE_HISTORY) || has_detail(detail, public::MISSING_OBJECT) {
        return Failed(Transient);
    }
    if has_detail(detail, public::CONFIGURATION_DRIFT) {
        return Failed(Permanent);
    }
    if has_detail(detail, public::KEY_CONFLICT) || has_detail(detail, public::RETRY_BIRTH_REBOUND)
        || has_detail(detail, public::RESTORE_GIVEN_UP) {
        return Refused(KeyExhausted);
    }
    if has_detail(detail, public::CAPACITY_EXCEEDED) || has_detail(detail, public::STAGING_EXHAUSTED)
        || has_detail(detail, public::FLUSH_PRESSURE) || has_detail(detail, public::LOG_FULL) {
        return Refused(QuotaExceeded);
    }
    if has_detail(detail, public::SUSPENDED) || has_detail(detail, public::QUARANTINED)
        || has_detail(detail, public::STANDING_STATE) || has_detail(detail, public::GENERATION_ENDED)
        || has_detail(detail, public::POOL_CLOSED) || has_detail(detail, public::FORK_ID_SPENT)
        || has_detail(detail, public::BIRTH_ENDED_UNBORN) {
        return Refused(Closed);
    }
    if has_detail(detail, public::BASIS_AHEAD) {
        return Refused(BasisAhead);
    }
    by_kind(kind)
}
