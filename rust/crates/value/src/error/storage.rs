//! The four classes in which a storage request ends, and the mechanical reason of a refusal.
//!
//! [`OutcomeClass`] is what RTDB promises to a caller that knows nothing of its error kinds. It is derived from the
//! [`Kind`] and from the doubt about the key, and is never stored. It says what happened to the request. It gives no advice:
//! what a caller tells its own user, and when it asks again, is the caller's to decide.
//!
//! `dev/architecture/storage-outcomes.md` states the contract.

use super::{Anomaly, Kind, OutcomeClass, Remedy, StorageRefusal, reason};
use crate::outcome::Fate;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod storage_step;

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
        reason::by_kind(self)
    }
}

impl super::Code {
    /// Public causes refine the mechanical reason without changing the fate of a send.
    pub fn unapplied_class(&self) -> OutcomeClass { reason::by_detail(self.detail, &self.kind) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{
        BusyKind, ConflictKind, Failure, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, LimitKind,
        NotFoundKind, OutcomeEffect, Overload, RouteRefusal, UnavailableKind, public,
    };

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
