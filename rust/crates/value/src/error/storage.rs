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
            Self::PinSettled | Self::HoldDecisionOutdated | Self::PredecessorMoved | Self::BoundLowered
            | Self::HoldsOverRestore { .. } => StorageRefusal::GuardConflict,
            Self::PinEndTooEarly { .. } | Self::PageTokenExpired | Self::RestorePastHead { .. } | Self::CutBeforeFloor { .. }
            | Self::KeyFromFuture | Self::CursorUnusable => StorageRefusal::InvalidRequest,
        }
    }
}

impl Kind {
    /// The class of a request that ended with this kind, where nobody doubts an earlier use of its key.
    pub fn outcome_class(&self) -> OutcomeClass { OutcomeClass::ended(self.fate_under(false), self.unapplied_class()) }

    /// The class if nothing was applied. Every kind is listed, so a new one is judged here. It is never `Done` or `Unknown`.
    pub fn unapplied_class(&self) -> OutcomeClass {
        use StorageRefusal as Because;

        const PASSES: OutcomeClass = OutcomeClass::Failed(Failure::Transient);
        const STAYS: OutcomeClass = OutcomeClass::Failed(Failure::Permanent);
        OutcomeClass::Refused(match self {
            Self::Incorrect(kind) => match kind {
                IncorrectKind::LimitExceeded(_) | IncorrectKind::RowPageUnbounded => Because::QuotaExceeded,
                IncorrectKind::PinConflict | IncorrectKind::NotDisposed | IncorrectKind::NotEnded
                | IncorrectKind::StaleWorkBoundLowered => Because::GuardConflict,
                IncorrectKind::Invalid | IncorrectKind::ProtocolViolation | IncorrectKind::TransactionCharacteristicsFixed
                | IncorrectKind::NumericValueOutOfRange | IncorrectKind::InputOutOfOrder | IncorrectKind::InvalidEntityId
                | IncorrectKind::UnindexedTx | IncorrectKind::InvalidArgText | IncorrectKind::InvalidArgBinary
                | IncorrectKind::UnknownBasis | IncorrectKind::InvalidPredicate | IncorrectKind::InvalidReadWitness
                | IncorrectKind::ErasedAggregateField | IncorrectKind::OutOfWindow | IncorrectKind::UnitIdTooShort
                | IncorrectKind::MemberIpv4 | IncorrectKind::KeyColumnChanged | IncorrectKind::ReservedColumn
                | IncorrectKind::PublicationWrongDatabase | IncorrectKind::FounderAuthorityIntegrity
                | IncorrectKind::NotAFounder | IncorrectKind::ClientAdmissionTagInvalid
                | IncorrectKind::ClientAdmissionTagTooLarge => Because::InvalidRequest,
            },
            Self::Unsupported(UnsupportedKind::Unsupported | UnsupportedKind::BehindSchema | UnsupportedKind::ReservationDisabled) => {
                Because::InvalidRequest
            }
            Self::NotFound(kind) => match kind {
                NotFoundKind::KeyExpired => Because::KeyExhausted,
                NotFoundKind::CutRetired | NotFoundKind::NotRetained => Because::HistoryTrimmed,
                NotFoundKind::NotFound | NotFoundKind::FounderUndeclared | NotFoundKind::FenceRebuildUnknown
                | NotFoundKind::Database | NotFoundKind::Table | NotFoundKind::CutUnsealable | NotFoundKind::NoHead => Because::NotFound,
                // This node could not read what the answer needs. It does not say that it is lost.
                NotFoundKind::IncompleteHistory | NotFoundKind::MissingObject => return PASSES,
            },
            Self::Forbidden(kind) => match kind {
                // The deployment has to change, and not the request.
                ForbiddenKind::ConfigurationDrift => return STAYS,
                ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule
                | ForbiddenKind::OutOfScope | ForbiddenKind::IdTaken | ForbiddenKind::LedgerClass | ForbiddenKind::NotOwner
                | ForbiddenKind::GrantRootRotationNotAuthorized | ForbiddenKind::ProtectedRowUnreadable
                | ForbiddenKind::ConstraintAboveWriter | ForbiddenKind::FenceEnrolledCellMove
                | ForbiddenKind::ReactionAuthorityRevoked | ForbiddenKind::NoStableActor => Because::ScopeDenied,
            },
            Self::Conflict(kind) => match kind {
                ConflictKind::KeyConflict | ConflictKind::RetryUnverifiable { .. } | ConflictKind::RetryBirthRebound
                | ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace | ConflictKind::RestoreGivenUp => {
                    Because::KeyExhausted
                }
                ConflictKind::CutUndone | ConflictKind::EraseRetired => Because::HistoryTrimmed,
                ConflictKind::CapacityExceeded | ConflictKind::ReservationStockExhausted(_) => Because::QuotaExceeded,
                ConflictKind::ForkReservationMissing => Because::NotFound,
                ConflictKind::BirthPoolUncovered => Because::ScopeDenied,
                ConflictKind::Suspended | ConflictKind::Quarantined | ConflictKind::StandingState | ConflictKind::GenerationEnded
                | ConflictKind::PoolClosed | ConflictKind::ForkDiscardSelected | ConflictKind::ForkIdSpent
                | ConflictKind::BirthEndedUnborn => Because::Closed,
                ConflictKind::ReadExpired => return PASSES,
                ConflictKind::Conflict | ConflictKind::OptimisticConflict | ConflictKind::SerializationFailure
                | ConflictKind::AssertFailed | ConflictKind::PreparedQueryOutOfDate | ConflictKind::RankedContinuationStale
                | ConflictKind::FusionImageConflict | ConflictKind::PublicationMoved { .. }
                | ConflictKind::PublicationAbandoned { .. } | ConflictKind::StagedErased { .. }
                | ConflictKind::StagedRestored { .. } | ConflictKind::HeadMoved | ConflictKind::Fenced
                | ConflictKind::WriterEpochStale | ConflictKind::NameTaken | ConflictKind::ForkAttachSelected
                | ConflictKind::LedgerOvertaken | ConflictKind::ClockRefused | ConflictKind::SuccessorMoved
                | ConflictKind::LossRefuted | ConflictKind::Erased { .. } | ConflictKind::GenerationBelowFloor
                | ConflictKind::UnitErasedSinceDecision | ConflictKind::Expired | ConflictKind::RowAbsent
                | ConflictKind::Duplicate | ConflictKind::PoolNotEmpty | ConflictKind::GrantRootRotationStale
                | ConflictKind::ShardLate | ConflictKind::FenceValueChanged | ConflictKind::FencesUnconfirmed
                | ConflictKind::IncarnationChanged | ConflictKind::FenceLineageSuperseded | ConflictKind::GlobalChanged
                | ConflictKind::ReactionFiringNotPending | ConflictKind::ReactionSourcesRetired
                | ConflictKind::LayoutGenerationStale | ConflictKind::HoldGated | ConflictKind::FenceRebuildConflict => {
                    Because::GuardConflict
                }
            },
            Self::Busy(kind) => match kind {
                BusyKind::BasisAhead => Because::BasisAhead,
                BusyKind::Overloaded(_) | BusyKind::ResourceExhausted | BusyKind::StagingExhausted | BusyKind::FlushPressure
                | BusyKind::LogFull => Because::QuotaExceeded,
                BusyKind::Busy | BusyKind::ErasurePending | BusyKind::ErasureBehind | BusyKind::EraseStagingHeld
                | BusyKind::ErasureFenced | BusyKind::NeedReads | BusyKind::UncertifiedCoverage | BusyKind::ParkUnsettled
                | BusyKind::FencesUnenrolled | BusyKind::FenceRegistersUnavailable | BusyKind::FenceRegisterBehind
                | BusyKind::FenceRegisterRebuilt | BusyKind::FenceCensusUnsettled | BusyKind::SpanBusy
                | BusyKind::NoBirthPool => return PASSES,
            },
            Self::Unavailable(kind) => return match kind {
                UnavailableKind::KeyMissing | UnavailableKind::ReplicationDiffers => STAYS,
                UnavailableKind::Unavailable | UnavailableKind::Stopping | UnavailableKind::PeerIo
                | UnavailableKind::TerminalUnsealed | UnavailableKind::ReadRestartsExhausted
                | UnavailableKind::VectorUncalibrated | UnavailableKind::OutcomeUnknown | UnavailableKind::LogUnavailable
                | UnavailableKind::SegmentExpired => PASSES,
            },
            Self::Interrupted(kind) => match kind {
                InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::DeadlineExceeded
                | InterruptedKind::CompletionUnknown => Because::Cancelled,
                InterruptedKind::Equivocated => return STAYS,
            },
            Self::Fault(
                FaultKind::Internal | FaultKind::CorruptObject | FaultKind::KeyLost | FaultKind::Regressed
                | FaultKind::PlainCommitment | FaultKind::NonEraseRecord | FaultKind::DisposedMarkLost
                | FaultKind::ErasureIncident | FaultKind::UnrecordableDecision,
            ) => return STAYS,
            Self::Route(route) => match route {
                RouteRefusal::Gone => Because::NotFound,
                // Another node takes the same request.
                RouteRefusal::Moved { .. } | RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter
                | RouteRefusal::NotSeat => return PASSES,
            },
        })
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
