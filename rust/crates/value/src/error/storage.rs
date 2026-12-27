//! The four classes in which a storage request ends, and the mechanical reason of a refusal.
//!
//! [`OutcomeClass`] is what RTDB promises to a caller that knows nothing of its error kinds. It is derived from the
//! [`Kind`] and from the doubt about the key, and is never stored. It says what happened to the request. It gives no advice:
//! what a caller tells its own user, and when it asks again, is the caller's to decide.
//!
//! `dev/architecture/storage-outcomes.md` states the contract.

use super::{
    Anomaly, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, Remedy,
    RouteRefusal, UnavailableKind, UnsupportedKind,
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
        storage_step::stated_or(fact, self.kind.unapplied_class())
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
            Self::Incorrect(kind) => Some(kind.refusal()), Self::Unsupported(kind) => Some(kind.refusal()),
            Self::NotFound(kind) => kind.refusal(),
            Self::Forbidden(kind) => kind.refusal(),
            Self::Conflict(kind) => kind.refusal(),
            Self::Busy(kind) => kind.refusal(),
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
            | Self::Fault(
                FaultKind::Internal | FaultKind::CorruptObject | FaultKind::KeyLost | FaultKind::Regressed
                | FaultKind::PlainCommitment | FaultKind::NonEraseRecord | FaultKind::DisposedMarkLost
                | FaultKind::ErasureIncident | FaultKind::UnrecordableDecision,
            ) => Failure::Permanent,
        }
    }
}

impl IncorrectKind {
    fn refusal(&self) -> StorageRefusal {
        match self {
            Self::LimitExceeded(_) | Self::RowPageUnbounded => StorageRefusal::QuotaExceeded,
            Self::PinConflict | Self::NotDisposed | Self::NotEnded | Self::StaleWorkBoundLowered => StorageRefusal::GuardConflict,
            Self::Invalid | Self::ProtocolViolation | Self::TransactionCharacteristicsFixed | Self::NumericValueOutOfRange
            | Self::InputOutOfOrder | Self::InvalidEntityId | Self::UnindexedTx | Self::InvalidArgText | Self::InvalidArgBinary
            | Self::UnknownBasis | Self::InvalidPredicate | Self::InvalidReadWitness | Self::ErasedAggregateField
            | Self::OutOfWindow | Self::UnitIdTooShort | Self::MemberIpv4 | Self::KeyColumnChanged | Self::ReservedColumn
            | Self::PublicationWrongDatabase | Self::FounderAuthorityIntegrity | Self::NotAFounder
            | Self::ClientAdmissionTagInvalid | Self::ClientAdmissionTagTooLarge => StorageRefusal::InvalidRequest,
        }
    }
}

impl UnsupportedKind {
    fn refusal(&self) -> StorageRefusal {
        match self {
            Self::Unsupported | Self::BehindSchema | Self::ReservationDisabled => StorageRefusal::InvalidRequest,
        }
    }
}

impl NotFoundKind {
    fn refusal(&self) -> Option<StorageRefusal> {
        match self {
            Self::KeyExpired => Some(StorageRefusal::KeyExhausted),
            Self::CutRetired | Self::NotRetained => Some(StorageRefusal::HistoryTrimmed),
            Self::NotFound | Self::FounderUndeclared | Self::FenceRebuildUnknown | Self::Database | Self::Table
            | Self::CutUnsealable | Self::NoHead => Some(StorageRefusal::NotFound),
            // This node could not read what the answer needs. It does not say that it is lost.
            Self::IncompleteHistory | Self::MissingObject => None,
        }
    }
}

impl ForbiddenKind {
    fn refusal(&self) -> Option<StorageRefusal> {
        match self {
            // The deployment has to change, and not the request.
            Self::ConfigurationDrift => None,
            Self::PermissionDenied | Self::AuthenticationFailed | Self::NoMatchingRule | Self::OutOfScope | Self::IdTaken
            | Self::ImmutableLineage | Self::NotOwner | Self::GrantRootRotationNotAuthorized | Self::ProtectedRowUnreadable
            | Self::ConstraintAboveWriter | Self::FenceEnrolledCellMove | Self::ReactionAuthorityRevoked
            | Self::NoStableActor => Some(StorageRefusal::ScopeDenied),
        }
    }
}

impl ConflictKind {
    fn refusal(&self) -> Option<StorageRefusal> {
        Some(match self {
            Self::KeyConflict | Self::RetryUnverifiable { .. } | Self::RetryBirthRebound | Self::RetryHistoryLost
            | Self::RetryAnotherPlace | Self::RestoreGivenUp => StorageRefusal::KeyExhausted,
            Self::CutUndone | Self::EraseRetired => StorageRefusal::HistoryTrimmed,
            Self::CapacityExceeded | Self::ReservationStockExhausted(_) => StorageRefusal::QuotaExceeded,
            Self::ForkReservationMissing => StorageRefusal::NotFound,
            Self::BirthPoolUncovered => StorageRefusal::ScopeDenied,
            Self::Suspended | Self::Quarantined | Self::StandingState | Self::GenerationEnded | Self::PoolClosed
            | Self::ForkDiscardSelected | Self::ForkIdSpent | Self::BirthEndedUnborn => StorageRefusal::Closed,
            Self::ReadExpired => return None,
            Self::Conflict | Self::OptimisticConflict | Self::SerializationFailure | Self::AssertFailed | Self::PreparedQueryOutOfDate
            | Self::RankedContinuationStale | Self::FusionImageConflict | Self::PublicationMoved { .. } | Self::PublicationAbandoned { .. }
            | Self::StagedErased { .. } | Self::StagedRestored { .. } | Self::HeadMoved | Self::Fenced | Self::WriterEpochStale | Self::NameTaken
            | Self::ForkAttachSelected | Self::LedgerOvertaken | Self::ClockRefused | Self::SuccessorMoved | Self::LossRefuted
            | Self::Erased { .. } | Self::GenerationBelowFloor | Self::UnitErasedSinceDecision | Self::Expired | Self::RowAbsent | Self::Duplicate
            | Self::PoolNotEmpty | Self::GrantRootRotationStale | Self::ShardLate | Self::FenceValueChanged | Self::FencesUnconfirmed
            | Self::IncarnationChanged | Self::FenceLineageSuperseded | Self::GlobalChanged | Self::ReactionFiringNotPending
            | Self::ReactionSourcesRetired | Self::LayoutGenerationStale | Self::HoldGated | Self::FenceRebuildConflict => StorageRefusal::GuardConflict,
        })
    }
}

impl BusyKind {
    fn refusal(&self) -> Option<StorageRefusal> {
        match self {
            Self::BasisAhead => Some(StorageRefusal::BasisAhead),
            Self::Overloaded(_) | Self::ResourceExhausted | Self::StagingExhausted | Self::FlushPressure | Self::LogFull => {
                Some(StorageRefusal::QuotaExceeded)
            }
            Self::Busy | Self::ErasurePending | Self::ErasureBehind | Self::EraseStagingHeld | Self::ErasureFenced | Self::NeedReads
            | Self::UncertifiedCoverage | Self::ParkUnsettled | Self::FencesUnenrolled | Self::FenceRegistersUnavailable
            | Self::FenceRegisterBehind | Self::FenceRegisterRebuilt | Self::FenceCensusUnsettled | Self::SpanBusy
            | Self::NoBirthPool => None,
        }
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
            Self::Unavailable | Self::Stopping | Self::PeerIo | Self::TerminalUnsealed | Self::ReadRestartsExhausted
            | Self::VectorUncalibrated | Self::OutcomeUnknown | Self::LogUnavailable | Self::SegmentExpired => Failure::Transient,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{LimitKind, OutcomeEffect, Overload};

    fn error(kind: Kind) -> Anomaly { Anomaly::from_code(kind.code(), "refused") }

    #[test]
    fn an_outcome_is_unknown_exactly_where_the_effect_is_open() {
        for kind in [
            Kind::Conflict(ConflictKind::AssertFailed), Kind::Conflict(ConflictKind::RetryAnotherPlace),
            Kind::Conflict(ConflictKind::RetryUnverifiable { position: 1 }), Kind::NotFound(NotFoundKind::KeyExpired),
            Kind::Busy(BusyKind::BasisAhead), Kind::Unavailable(UnavailableKind::LogUnavailable),
            Kind::Unavailable(UnavailableKind::VectorUncalibrated), Kind::Interrupted(InterruptedKind::Cancelled),
            Kind::Interrupted(InterruptedKind::CompletionUnknown), Kind::Fault(FaultKind::Internal),
            Kind::Fault(FaultKind::UnrecordableDecision), Kind::Route(RouteRefusal::NoWriter),
        ] {
            let open = kind.effect() == OutcomeEffect::MayHaveApplied;
            assert_eq!(kind.outcome_class() == OutcomeClass::Unknown, open, "{kind:?}");
            assert_eq!(error(kind.clone()).outcome_class(), kind.outcome_class());
            assert_eq!(error(kind).with_prior_use_unknown().outcome_class(), OutcomeClass::Unknown);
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
            (Kind::Conflict(ConflictKind::AssertFailed), OutcomeClass::Refused(StorageRefusal::GuardConflict)),
            (Kind::Forbidden(ForbiddenKind::PermissionDenied), OutcomeClass::Refused(StorageRefusal::ScopeDenied)),
            (Kind::Conflict(ConflictKind::KeyConflict), OutcomeClass::Refused(StorageRefusal::KeyExhausted)),
            (Kind::NotFound(NotFoundKind::CutRetired), OutcomeClass::Refused(StorageRefusal::HistoryTrimmed)),
            (Kind::Busy(BusyKind::BasisAhead), OutcomeClass::Refused(StorageRefusal::BasisAhead)),
            (Kind::Busy(BusyKind::Overloaded(Overload::Pins)), OutcomeClass::Refused(StorageRefusal::QuotaExceeded)),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)), OutcomeClass::Refused(StorageRefusal::QuotaExceeded)),
            (Kind::Incorrect(IncorrectKind::Invalid), OutcomeClass::Refused(StorageRefusal::InvalidRequest)),
            (Kind::NotFound(NotFoundKind::Table), OutcomeClass::Refused(StorageRefusal::NotFound)),
            (Kind::Conflict(ConflictKind::Suspended), OutcomeClass::Refused(StorageRefusal::Closed)),
            (Kind::Interrupted(InterruptedKind::DeadlineExceeded), OutcomeClass::Refused(StorageRefusal::Cancelled)),
            (Kind::Route(RouteRefusal::NoWriter), OutcomeClass::Failed(Failure::Transient)),
            (Kind::Fault(FaultKind::UnrecordableDecision), OutcomeClass::Failed(Failure::Permanent)),
        ] {
            assert_eq!(kind.outcome_class(), class, "{kind:?}");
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
