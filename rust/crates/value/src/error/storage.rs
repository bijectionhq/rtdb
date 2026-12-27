//! The four classes in which a storage request ends, and the mechanical reason of a refusal.
//!
//! [`OutcomeClass`] is what RTDB promises to a caller that knows nothing of its error kinds. It is derived from the
//! [`Kind`] and from the doubt about the key, and is never stored. It says what happened to the request. It gives no advice:
//! what a caller tells its own user, and when it asks again, is the caller's to decide.
//!
//! `dev/architecture/storage-outcomes.md` states the contract.

use super::{
    Anomaly, BusyKind, ConflictKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, Remedy,
    RouteRefusal, UnavailableKind,
};
use crate::outcome::Fate;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod storage_step;

/// Why the storage decided against a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Failure {
    /// The cause can pass without a change to the request.
    Transient,
    /// The cause stays until somebody repairs or changes the deployment.
    Permanent,
}

/// What became of one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OutcomeClass {
    Done,
    /// Nothing was applied, and the storage decided so.
    Refused(StorageRefusal),
    /// The request may have applied. Only its own retry key settles it.
    Unknown,
    /// Nothing was applied, and the request is not the cause.
    Failed(Failure),
}

impl OutcomeClass {
    /// The class of the reply to a request that was sent.
    pub fn of_reply<T>(reply: &Result<T, Anomaly>) -> Self {
        storage_step::stated_or(reply.as_ref().err().map(Anomaly::outcome_class_after_send), Self::Done)
    }

    fn ended(fate: Fate, unapplied: Self) -> Self {
        let open = match fate {
            Fate::Unknown { .. } => true,
            Fate::Refused | Fate::Transient => false,
        };
        storage_step::ended(open, Self::Unknown, unapplied)
    }
}

impl Anomaly {
    /// The class of the request that this error ended.
    pub fn outcome_class(&self) -> OutcomeClass { OutcomeClass::ended(self.fate(), self.unapplied_class()) }

    /// The class of a request that was sent, where this error is the reply ([`Self::fate_after_send`]).
    pub fn outcome_class_after_send(&self) -> OutcomeClass {
        OutcomeClass::ended(self.fate_after_send(), self.unapplied_class())
    }

    /// The class if nothing was applied: a refusal or a failure. That holds for every read. For a write it names the cause
    /// beside an outcome that is unknown, and settles nothing.
    pub fn unapplied_class(&self) -> OutcomeClass {
        let fact = self.remedy().map(|fact| OutcomeClass::Refused(fact.storage_refusal()));
        storage_step::stated_or(fact, self.code.unapplied_class())
    }
}

impl Remedy {
    /// The reason of a refusal that names this fact.
    pub fn storage_refusal(self) -> StorageRefusal {
        match self {
            Self::CutPastHead { .. } => StorageRefusal::BasisAhead,
            Self::RetentionTooLong { .. } => StorageRefusal::QuotaExceeded,
            Self::PinSettled | Self::LastCommitOutdated | Self::PredecessorMoved | Self::BoundLowered
            | Self::HoldsOverRestore { .. } => StorageRefusal::GuardConflict,
            Self::PinEndTooEarly { .. } | Self::PageTokenExpired | Self::RestorePastHead { .. } | Self::CutBeforeFloor { .. }
            | Self::KeyFromFuture | Self::CursorUnusable => StorageRefusal::InvalidRequest,
        }
    }
}

impl Kind {
    /// The class of a request that ended with this kind, where nobody doubts an earlier use of its key.
    pub fn outcome_class(&self) -> OutcomeClass { OutcomeClass::ended(self.fate_under(false), self.unapplied_class()) }

    /// The class if nothing was applied. It is never `Done` or `Unknown`.
    pub fn unapplied_class(&self) -> OutcomeClass {
        storage_step::stated_or(self.refusal().map(OutcomeClass::Refused), OutcomeClass::Failed(self.failure()))
    }

    /// Why the storage decided against the request, if it did. Every kind is listed, so a new one is judged here.
    fn refusal(&self) -> Option<StorageRefusal> {
        match self {
            Self::Incorrect(IncorrectKind::LimitExceeded(_) | IncorrectKind::RowPageUnbounded)
            | Self::Busy(BusyKind::Overloaded(_) | BusyKind::ResourceExhausted) => Some(StorageRefusal::QuotaExceeded),
            Self::Incorrect(IncorrectKind::Invalid | IncorrectKind::NumericValueOutOfRange) | Self::Unsupported(_) => Some(StorageRefusal::InvalidRequest),
            Self::NotFound(NotFoundKind::KeyExpired) => Some(StorageRefusal::KeyExhausted),
            Self::NotFound(NotFoundKind::NotRetained) => Some(StorageRefusal::HistoryTrimmed),
            Self::NotFound(NotFoundKind::Database | NotFoundKind::NotFound) => Some(StorageRefusal::NotFound),
            Self::Forbidden(_) => Some(StorageRefusal::ScopeDenied),
            Self::Conflict(kind) => kind.refusal(),
            Self::Busy(BusyKind::Busy) => None,
            Self::Interrupted(kind) => kind.refusal(),
            Self::Route(route) => route.refusal(), Self::Unavailable(_) | Self::Fault(_) => None,
        }
    }

    /// How long the cause lasts where the request is not refused. What refuses a request stays until the request changes.
    fn failure(&self) -> Failure {
        match self {
            Self::NotFound(_) | Self::Conflict(_) | Self::Busy(_) | Self::Route(_) => Failure::Transient,
            Self::Unavailable(kind) => kind.failure(),
            Self::Incorrect(_) | Self::Unsupported(_) | Self::Forbidden(_) | Self::Interrupted(_)
            | Self::Fault(_) => Failure::Permanent,
        }
    }
}

impl super::Code {
    /// Public causes that refine the mechanical reason without changing the fate of a send.
    pub fn unapplied_class(&self) -> OutcomeClass {
        use super::public;
        use OutcomeClass::{Failed, Refused};
        use StorageRefusal::*;
        match self.detail {
            Some(public::PIN_CONFLICT | public::NOT_DISPOSED | public::NOT_ENDED | public::STALE_WORK_BOUND_LOWERED) => Refused(GuardConflict),
            Some(public::CUT_RETIRED) => Refused(HistoryTrimmed),
            Some(public::INCOMPLETE_HISTORY | public::MISSING_OBJECT) => Failed(Failure::Transient),
            Some(public::CONFIGURATION_DRIFT) => Failed(Failure::Permanent),
            Some(public::KEY_CONFLICT | public::RETRY_BIRTH_REBOUND | public::RESTORE_GIVEN_UP) => Refused(KeyExhausted),
            Some(public::CAPACITY_EXCEEDED | public::STAGING_EXHAUSTED | public::FLUSH_PRESSURE | public::LOG_FULL) => Refused(QuotaExceeded),
            Some(public::SUSPENDED | public::QUARANTINED | public::STANDING_STATE | public::GENERATION_ENDED
                | public::POOL_CLOSED | public::FORK_ID_SPENT | public::BIRTH_ENDED_UNBORN) => Refused(Closed),
            Some(public::BASIS_AHEAD) => Refused(BasisAhead),
            _ => self.kind.unapplied_class(),
        }
    }
}

impl ConflictKind {
    fn refusal(&self) -> Option<StorageRefusal> {
        Some(match self {
            Self::RetryUnverifiable { .. } | Self::RetryHistoryLost | Self::RetryAnotherPlace => StorageRefusal::KeyExhausted,
            Self::CutUndone | Self::EraseRetired => StorageRefusal::HistoryTrimmed,
            Self::BirthPoolUncovered => StorageRefusal::ScopeDenied,
            Self::ReadExpired => return None,
            Self::Conflict | Self::OptimisticConflict | Self::SerializationFailure | Self::RankedContinuationStale
            | Self::PublicationMoved { .. } | Self::PublicationAbandoned { .. } | Self::StagedErased { .. }
            | Self::StagedRestored { .. } | Self::Fenced | Self::Erased { .. } | Self::IncarnationChanged => StorageRefusal::GuardConflict,
        })
    }
}

impl InterruptedKind {
    fn refusal(&self) -> Option<StorageRefusal> {
        match self {
            Self::Cancelled | Self::Withdrawn | Self::DeadlineExceeded | Self::CompletionUnknown => Some(StorageRefusal::Cancelled),
            Self::Equivocated => None,
        }
    }
}

impl RouteRefusal {
    fn refusal(&self) -> Option<StorageRefusal> {
        match self {
            Self::Gone => Some(StorageRefusal::NotFound),
            // Another node takes the same request.
            Self::Moved { .. } | Self::NotHere { .. } | Self::WriterClosing | Self::NoWriter | Self::NotSeat => None,
        }
    }
}

impl UnavailableKind {
    fn failure(&self) -> Failure {
        match self {
            Self::KeyMissing | Self::ReplicationDiffers => Failure::Permanent,
            Self::Unavailable | Self::Stopping | Self::PeerIo | Self::TerminalUnsealed
            | Self::VectorUncalibrated => Failure::Transient,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{public, FaultKind, ForbiddenKind, LimitKind, OutcomeEffect, Overload};

    fn error(kind: Kind) -> Anomaly { Anomaly::from_code(kind.code(), "refused") }

    #[test]
    fn an_outcome_is_unknown_exactly_where_the_effect_is_open() {
        for kind in [
            public::ASSERT_FAILED.code(), Kind::Conflict(ConflictKind::RetryAnotherPlace).code(),
            Kind::Conflict(ConflictKind::RetryUnverifiable { position: 1 }).code(), Kind::NotFound(NotFoundKind::KeyExpired).code(),
            public::BASIS_AHEAD.code(), public::LOG_UNAVAILABLE.code(),
            Kind::Unavailable(UnavailableKind::VectorUncalibrated).code(), Kind::Interrupted(InterruptedKind::Cancelled).code(),
            Kind::Interrupted(InterruptedKind::CompletionUnknown).code(), Kind::Fault(FaultKind::Internal).code(),
            Kind::Fault(FaultKind::UnrecordableDecision).code(), Kind::Route(RouteRefusal::NoWriter).code(),
        ] {
            let open = kind.kind.effect() == OutcomeEffect::MayHaveApplied;
            assert_eq!(Anomaly::from_code(kind.clone(), "refused").outcome_class() == OutcomeClass::Unknown, open, "{kind:?}");
            assert_eq!(Anomaly::from_code(kind.clone(), "refused").outcome_class(), OutcomeClass::ended(kind.kind.fate_under(false), kind.unapplied_class()));
            assert_eq!(Anomaly::from_code(kind, "refused").with_prior_use_unknown().outcome_class(), OutcomeClass::Unknown);
        }
    }

    #[test]
    fn a_cancellation_that_a_peer_reports_leaves_the_sent_request_open() {
        let cancelled = error(Kind::Interrupted(InterruptedKind::Cancelled));
        assert_eq!(cancelled.outcome_class(), OutcomeClass::Refused(StorageRefusal::Cancelled));
        assert_eq!(OutcomeClass::of_reply(&Err::<(), _>(cancelled)), OutcomeClass::Unknown);
        assert_eq!(OutcomeClass::of_reply(&Ok(())), OutcomeClass::Done);
    }

    #[test]
    fn each_reason_and_each_failure_has_a_kind() {
        for (kind, class) in [
            (public::ASSERT_FAILED.code(), OutcomeClass::Refused(StorageRefusal::GuardConflict)),
            (Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), OutcomeClass::Refused(StorageRefusal::ScopeDenied)),
            (public::KEY_CONFLICT.code(), OutcomeClass::Refused(StorageRefusal::KeyExhausted)),
            (public::CUT_RETIRED.code(), OutcomeClass::Refused(StorageRefusal::HistoryTrimmed)),
            (public::BASIS_AHEAD.code(), OutcomeClass::Refused(StorageRefusal::BasisAhead)),
            (Kind::Busy(BusyKind::Overloaded(Overload::Pins)).code(), OutcomeClass::Refused(StorageRefusal::QuotaExceeded)),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)).code(), OutcomeClass::Refused(StorageRefusal::QuotaExceeded)),
            (Kind::Incorrect(IncorrectKind::Invalid).code(), OutcomeClass::Refused(StorageRefusal::InvalidRequest)),
            (public::TABLE.code(), OutcomeClass::Refused(StorageRefusal::NotFound)),
            (public::SUSPENDED.code(), OutcomeClass::Refused(StorageRefusal::Closed)),
            (Kind::Interrupted(InterruptedKind::DeadlineExceeded).code(), OutcomeClass::Refused(StorageRefusal::Cancelled)),
            (Kind::Route(RouteRefusal::NoWriter).code(), OutcomeClass::Failed(Failure::Transient)),
            (Kind::Fault(FaultKind::UnrecordableDecision).code(), OutcomeClass::Failed(Failure::Permanent)),
        ] {
            assert_eq!(Anomaly::from_code(kind.clone(), "refused").outcome_class(), class, "{kind:?}");
        }
    }

    #[test]
    fn closed_causes_refine_the_underlying_conflict() {
        for detail in [
            public::SUSPENDED, public::QUARANTINED, public::STANDING_STATE, public::GENERATION_ENDED,
            public::POOL_CLOSED, public::FORK_ID_SPENT, public::BIRTH_ENDED_UNBORN,
        ] {
            assert_eq!(detail.code().unapplied_class(), OutcomeClass::Refused(StorageRefusal::Closed));
        }
    }

    #[test]
    fn a_position_past_the_head_is_told_from_a_malformed_request() {
        let invalid = error(Kind::Incorrect(IncorrectKind::Invalid));
        assert_eq!(invalid.outcome_class(), OutcomeClass::Refused(StorageRefusal::InvalidRequest));
        let ahead = invalid.with_remedy(Remedy::CutPastHead { greatest: None });
        assert_eq!(ahead.outcome_class(), OutcomeClass::Refused(StorageRefusal::BasisAhead));
    }
}
