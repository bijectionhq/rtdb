//! The refusal class depends only on the variant, independently of any diagnostic payload.
#![allow(unexpected_cfgs)]

use super::{Reason, class::Class};
#[cfg(all(verus_keep_ghost, refusal_effect_model))]
use vstd::prelude::*;

/// Every reason is listed, so a new one is classified where it is added. The classes that leave the outcome open or end the
/// binding are the safe sides: a client asks again for the key, or opens another session. A binding that is wrongly kept
/// applies nothing either, because the writer confirms it at each ordered append.
#[cfg_attr(all(verus_keep_ghost, refusal_effect_model), verus_spec(out => ensures match out {
    Class::Lost => (*reason) is Unavailable || (*reason) is ReplicationDiffers,
    Class::Stopped => (*reason) is Cancelled,
    Class::Fault => (*reason) is Internal,
    Class::OwnRecord => (*reason) is UnrecordableDecision,
    Class::SealUnavailable => (*reason) is SealUnavailable,
    Class::KeyUnanswered => (*reason) is RetryHistoryLost || (*reason) is RetryAnotherPlace || (*reason) is KeyMissing,
    Class::KeyClosed => (*reason) is RetryUnverifiable || (*reason) is KeyExpired,
    Class::EpochOver => (*reason) is Fenced || (*reason) is WriterEpochStale || (*reason) is LogRegressed
        || (*reason) is HistoryTruncated,
    Class::DatabaseLeft => (*reason) is Gone || (*reason) is Moved,
    Class::NotTheWriter => (*reason) is NotWriter || (*reason) is Redirect,
    Class::TooLarge => (*reason) is AppendEnvelopeExceeded,
    Class::Unauthenticated => (*reason) is Unauthorized,
    Class::Forbidden => (*reason) is NoStableActor || (*reason) is LifecycleCapabilityRequired
        || (*reason) is ConfigurationDrift || (*reason) is Forbidden || (*reason) is DatabaseIdTaken
        || (*reason) is ConstraintAboveWriter || (*reason) is GrantRootRotationNotAuthorized
        || (*reason) is ProtectedRowUnreadable,
    Class::BadRequest => (*reason) is FounderAuthorityIntegrity || (*reason) is NotAFounder || (*reason) is OutOfWindow
        || (*reason) is InvalidPredicate || (*reason) is RowPageUnbounded || (*reason) is MemberIpv4
        || (*reason) is InvalidReadWitness || (*reason) is ErasedAggregateField || (*reason) is VectorWork
        || (*reason) is LimitExceeded || (*reason) is InvalidRequest,
    Class::Unsupported => (*reason) is Unsupported || (*reason) is ReservationDisabled,
    Class::Exhausted => (*reason) is StagingExhausted || (*reason) is ErasureBehind || (*reason) is Overloaded
        || (*reason) is SpanBusy,
    Class::Overtaken => (*reason) is UnitErasedSinceDecision || (*reason) is EraseRetired || (*reason) is ReadOvertaken,
    Class::Absent => (*reason) is FounderUndeclared || (*reason) is UnknownTable || (*reason) is CutRetired
        || (*reason) is CutUnsealable,
    Class::Withdrawn => (*reason) is Withdrawn,
    Class::NotYet => (*reason) is Busy || (*reason) is NoBirthPool || (*reason) is Unindexed
        || (*reason) is IncompleteHistory || (*reason) is NotSeat || (*reason) is NotResident
        || (*reason) is VectorUncalibrated || (*reason) is CertificateRequired,
    Class::StateForbids => (*reason) is BasisRetired || (*reason) is CursorExpired || (*reason) is BackupErased
        || (*reason) is Conflict || (*reason) is RankedContinuationStale || (*reason) is FusionImageConflict
        || (*reason) is IncarnationChanged || (*reason) is NotAfterPredecessor || (*reason) is LeadsTooFar
        || (*reason) is AssertFailed || (*reason) is KeyConflict || (*reason) is PublicationWrongDatabase
        || (*reason) is RetryBirthRebound || (*reason) is EraseStagingHeld || (*reason) is ErasureFenced
        || (*reason) is CounterBound || (*reason) is Withheld || (*reason) is ClockExhausted
        || (*reason) is BasisAfterPredecessor || (*reason) is CounterType || (*reason) is ZeroVector
        || (*reason) is GenerationEnded || (*reason) is GenerationBelowFloor || (*reason) is NotErasable
        || (*reason) is PinConflict || (*reason) is FeedPinLapsed || (*reason) is NameTaken
        || (*reason) is ErasureIssuedByAncestor || (*reason) is NoDecision || (*reason) is HeadMoved
        || (*reason) is NotForkedAt || (*reason) is Terminal || (*reason) is Suspended
        || (*reason) is WriterQuarantined || (*reason) is Undone || (*reason) is OutsideWindow
        || (*reason) is ForkIdSpent || (*reason) is BirthEndedUnborn || (*reason) is BirthPoolUncovered
        || (*reason) is RestoreGivenUp || (*reason) is InvalidMutation || (*reason) is IncompatibleDefinition
        || (*reason) is IndexBuilding || (*reason) is Erased || (*reason) is Expired || (*reason) is Duplicate
        || (*reason) is CapacityExceeded || (*reason) is PoolNotEmpty || (*reason) is PoolClosed
        || (*reason) is VersionMismatch,
}))]
pub(super) fn class(reason: &Reason) -> Class {
    match reason {
        // This node reaches no writer of a log that another replication policy wrote.
        Reason::Unavailable(_) | Reason::ReplicationDiffers(_) => Class::Lost,
        Reason::Cancelled(_) => Class::Stopped,
        Reason::Internal(_) => Class::Fault,
        Reason::UnrecordableDecision(_) => Class::OwnRecord,
        Reason::SealUnavailable(_) => Class::SealUnavailable,
        Reason::RetryHistoryLost(_) | Reason::RetryAnotherPlace(_) | Reason::KeyMissing(_) => Class::KeyUnanswered,
        Reason::RetryUnverifiable(_) | Reason::KeyExpired(_) => Class::KeyClosed,
        Reason::Fenced(_) | Reason::WriterEpochStale(_) | Reason::LogRegressed(_)
        | Reason::HistoryTruncated(_) => Class::EpochOver,
        Reason::Gone(_) | Reason::Moved(_) => Class::DatabaseLeft,
        Reason::NotWriter(_) | Reason::Redirect(_) => Class::NotTheWriter,
        Reason::AppendEnvelopeExceeded(_) => Class::TooLarge,
        Reason::Unauthorized(_) => Class::Unauthenticated,
        Reason::NoStableActor(_)
        | Reason::LifecycleCapabilityRequired(_)
        | Reason::ConfigurationDrift(_) | Reason::Forbidden(_) | Reason::DatabaseIdTaken(_)
        | Reason::ConstraintAboveWriter(_) | Reason::GrantRootRotationNotAuthorized(_)
        | Reason::ProtectedRowUnreadable(_) => Class::Forbidden,
        Reason::FounderAuthorityIntegrity(_) | Reason::NotAFounder(_)
        | Reason::OutOfWindow(_) | Reason::InvalidPredicate(_) | Reason::RowPageUnbounded(_)
        | Reason::MemberIpv4(_)
        | Reason::InvalidReadWitness(_) | Reason::ErasedAggregateField(_) | Reason::VectorWork(_)
        | Reason::LimitExceeded(_) | Reason::InvalidRequest(_) => Class::BadRequest,
        Reason::Unsupported(_) | Reason::ReservationDisabled(_) => Class::Unsupported,
        Reason::StagingExhausted(_) | Reason::ErasureBehind(_) | Reason::Overloaded(_) | Reason::SpanBusy(_)
        => Class::Exhausted,
        Reason::UnitErasedSinceDecision(_) | Reason::EraseRetired(_)
        | Reason::ReadOvertaken(_) => Class::Overtaken,
        Reason::FounderUndeclared(_) | Reason::UnknownTable(_) | Reason::CutRetired(_) | Reason::CutUnsealable(_) =>
            Class::Absent,
        Reason::Withdrawn(_) => Class::Withdrawn,
        Reason::Busy(_) | Reason::NoBirthPool(_) | Reason::Unindexed(_) | Reason::IncompleteHistory(_)
        | Reason::NotSeat(_) | Reason::NotResident(_) | Reason::VectorUncalibrated(_) | Reason::CertificateRequired(_) =>
            Class::NotYet,
        Reason::BasisRetired(_) | Reason::CursorExpired(_) | Reason::BackupErased(_) | Reason::Conflict(_)
        | Reason::RankedContinuationStale(_)
        | Reason::FusionImageConflict(_) | Reason::IncarnationChanged(_)
        | Reason::NotAfterPredecessor(_) | Reason::LeadsTooFar(_) | Reason::AssertFailed(_) | Reason::KeyConflict(_)
        | Reason::PublicationWrongDatabase(_) | Reason::RetryBirthRebound(_)
        | Reason::EraseStagingHeld(_) | Reason::ErasureFenced(_) | Reason::CounterBound(_) | Reason::Withheld(_)
        | Reason::ClockExhausted(_) | Reason::BasisAfterPredecessor(_) | Reason::CounterType(_) | Reason::ZeroVector(_)
        | Reason::GenerationEnded(_) | Reason::GenerationBelowFloor(_)
        | Reason::NotErasable(_) | Reason::PinConflict(_) | Reason::FeedPinLapsed(_) | Reason::NameTaken(_)
        | Reason::ErasureIssuedByAncestor(_) | Reason::NoDecision(_) | Reason::HeadMoved(_) | Reason::NotForkedAt(_) | Reason::Terminal(_)
        | Reason::Suspended(_) | Reason::WriterQuarantined(_) | Reason::Undone(_) | Reason::OutsideWindow(_)
        | Reason::ForkIdSpent(_) | Reason::BirthEndedUnborn(_) | Reason::BirthPoolUncovered(_)
        | Reason::RestoreGivenUp(_) | Reason::InvalidMutation(_)
        | Reason::IncompatibleDefinition(_) | Reason::IndexBuilding(_) | Reason::Erased(_)
        | Reason::Expired(_) | Reason::Duplicate(_) | Reason::CapacityExceeded(_)
        | Reason::PoolNotEmpty(_) | Reason::PoolClosed(_) | Reason::VersionMismatch(_) => Class::StateForbids,
    }
}

/// A subscription may disclose only the invalid-request detail of a rejected request.
#[cfg_attr(all(verus_keep_ghost, refusal_effect_model), verus_spec(out => ensures
    match named {
        Some(detail) => if detail is InvalidRequest { out == detail } else { out == redacted },
        None => out == redacted,
    },
))]
pub(super) fn invalid_request_only(named: Option<Reason>, redacted: Reason) -> Reason {
    match named {
        Some(cured @ Reason::InvalidRequest(_)) => cured,
        _ => redacted,
    }
}

/// Keep the live refusal only when the caller has no readable archive.
#[cfg_attr(all(verus_keep_ghost, refusal_effect_model), verus_spec(out => ensures
    out <==> (*reason) is Unauthorized || (*reason) is Forbidden || (*reason) is NoDecision
        || (*reason) is Unavailable || (*reason) is Gone,
))]
pub(crate) fn no_archive(reason: &Reason) -> bool {
    matches!(reason, Reason::Unauthorized(_) | Reason::Forbidden(_) | Reason::NoDecision(_) | Reason::Unavailable(_) | Reason::Gone(_))
}

/// Generation loss leaves the submitted transaction unresolved even before handoff.
#[cfg_attr(all(verus_keep_ghost, refusal_effect_model), verus_spec(out => ensures
    out <==> verb is Transact && (*reason) is GenerationEnded,
))]
pub(super) fn ended_submit(verb: super::Verb, reason: &Reason) -> bool {
    matches!((verb, reason), (super::Verb::Transact, Reason::GenerationEnded(_)))
}
