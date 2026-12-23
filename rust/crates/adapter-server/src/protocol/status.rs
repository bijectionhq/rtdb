//! The total typed outcome model for `rtdb.data.v1.Refusal` and pre-acceptance `tonic::Status`.
//!
//! Every `Refusal` constructed in `adapter-server` flows through the constructors here, which require a
//! non-unspecified [`RefusalEffect`] so `EFFECT_UNSPECIFIED` is structurally impossible to emit.
//! Every `tonic::Status` constructed in `adapter-server` flows through [`status_with_metadata`], carrying
//! an encoded `Refusal` in its binary details.


use bytes::Bytes;
use prost::Message;
use rtdb_typed::read::{ReadEvidence, ReadReport};
use rtdb_value::error::{Anomaly, BusyKind, Kind};
use rtdb_adapter_api::evidence::edep;
use tonic::{Code, Status, metadata::MetadataMap};

use crate::protocol::{
    Verb,
    proto::{
        Empty, Refusal,
        refusal::{
            Effect, Fenced, LimitExceeded, LimitKind, Reason, Unsupported,
        },
    },
};

pub use rtdb_adapter_api::data::v1::RefusalEffect;
pub use rtdb_adapter_api::status::reason_for_anomaly;
use rtdb_adapter_api::status::busy_refusal;

mod effect;
pub(crate) use effect::FeedPin;

/// Verb-derived refusal construction for [`Refusal`].
pub trait RefusalVerbExt: Sized {
    /// Construct a wire refusal whose effect is derived from the verb, reason, and whether
    /// execution had already handed off to a mutating backend.
    fn for_verb(verb: Verb, reason: Reason, after_handoff: bool) -> Self;
}

impl RefusalVerbExt for Refusal {
    fn for_verb(verb: Verb, reason: Reason, after_handoff: bool) -> Self {
        let effect = effect_for(verb, &reason, after_handoff);
        Self { appended_nothing: !after_handoff && verb.is_keyed_write(), ..Self::new(reason, effect) }
    }
}

/// Derive the refusal effect from the reason, the verb, and whether execution had handed off
/// to the backend.
///
/// Read-only verbs and pre-handoff refusals of an unkeyed verb are [`RefusalEffect::NotApplied`].
/// A keyed write refused before hand-off is [`RefusalEffect::MayHaveApplied`]: nothing compared the receipt of its key,
/// so an earlier attempt under it may have applied. An ended Submit basis leaves the key unresolved at any boundary.
/// After hand-off on a mutating verb, definite refusals are [`RefusalEffect::NotApplied`] and
/// unknown-outcome refusals are [`RefusalEffect::MayHaveApplied`].
pub fn effect_for(verb: Verb, reason: &Reason, after_handoff: bool) -> RefusalEffect {
    let ended_submit = verb == Verb::Submit && matches!(reason, Reason::GenerationEnded(_));
    let unknown = outcome_unknown(reason);
    if effect::may_have_applied(ended_submit, verb.is_keyed_write(), verb.is_mutating(), after_handoff, unknown) {
        RefusalEffect::MayHaveApplied
    } else {
        RefusalEffect::NotApplied
    }
}

/// The refusal that ends a change feed. An open that enrols no cursor pin is a read.
pub(crate) fn feed_refusal(pin: FeedPin, reason: Reason) -> Refusal {
    let effect = feed_effect(pin, &reason);
    Refusal::new(reason, effect)
}

pub(crate) fn feed_effect(pin: FeedPin, reason: &Reason) -> RefusalEffect {
    if effect::feed_may_have_applied(pin, outcome_unknown(reason)) { RefusalEffect::MayHaveApplied } else { RefusalEffect::NotApplied }
}

/// The status that ends a change feed after its open reached the writer. It does not say what became of a pin that the
/// open asked for, so it never claims that the pin is not held.
pub(crate) fn feed_status(pin: FeedPin, error: Status) -> Status {
    if effect::feed_may_have_applied(pin, true) { unsettled_write_status(error) } else { error }
}

/// The status of an open that the next hop refused. That hop knows what it did, so its typed refusal stands.
pub(crate) fn feed_open_status(pin: FeedPin, error: Status) -> Status {
    if effect::feed_may_have_applied(pin, true) { status_from_external(error, RefusalEffect::MayHaveApplied) } else { error }
}

/// What a refusal says of the attempt it refuses, and of the writer binding that the attempt ran under.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// It is known what the attempt did, and nothing speaks against the binding.
    Settled,
    /// It is unknown what a mutating backend did with the attempt. Nothing speaks against the binding.
    Unsettled,
    /// The attempt did nothing, and the binding no longer reaches the writer of the database.
    Unbound,
    /// It is unknown what the attempt did, and whether the binding still reaches the writer.
    UnsettledUnbound,
}

/// Every reason is listed, so a new one is classified where it is added. `Unsettled` and `Unbound` are the safe sides: a
/// client asks again for the key, or opens another session. A binding that is wrongly kept applies nothing either, because
/// the writer confirms it at each ordered append.
fn standing(reason: &Reason) -> Standing {
    match reason {
        Reason::Unavailable(_) => Standing::UnsettledUnbound,

        Reason::SealUnavailable(_)
        | Reason::RetryUnverifiable(_)
        | Reason::RetryHistoryLost(_)
        | Reason::RetryAnotherPlace(_)
        | Reason::KeyExpired(_)
        | Reason::KeyMissing(_)
        | Reason::Cancelled(_)
        | Reason::Internal(_) => Standing::Unsettled,

        // A fence without an identity is the epoch of the writer.
        Reason::Fenced(Fenced { fence: None, .. })
        | Reason::WriterEpochStale(_)
        | Reason::LogRegressed(_)
        | Reason::HistoryTruncated(_)
        | Reason::Gone(_)
        | Reason::Moved(_)
        | Reason::NotWriter(_)
        | Reason::Redirect(_) => Standing::Unbound,

        Reason::Fenced(Fenced { fence: Some(_), .. })
        | Reason::BasisRetired(_)
        | Reason::CursorExpired(_)
        | Reason::BackupErased(_)
        | Reason::FencesUnconfirmed(_)
        | Reason::FencesUnenrolled(_)
        | Reason::LayoutGenerationStale(_)
        | Reason::ReactionFiringNotPending(_)
        | Reason::ReactionSourcesRetired(_)
        | Reason::HistoryLost(_)
        | Reason::GlobalChanged(_)
        | Reason::RankedContinuationStale(_)
        | Reason::FusionImageConflict(_)
        | Reason::BindingClosed(_)
        | Reason::BindingConflict(_)
        | Reason::BindingProposalExpired(_)
        | Reason::IncarnationChanged(_)
        | Reason::FenceLineageSuperseded(_)
        | Reason::Busy(_)
        | Reason::FenceEnrolledCellMove(_)
        | Reason::NotAfterPredecessor(_)
        | Reason::LeadsTooFar(_)
        | Reason::AssertFailed(_)
        | Reason::KeyConflict(_)
        | Reason::ScopedEvidenceMoved(_)
        | Reason::PublicationMoved(_)
        | Reason::PublicationWrongDatabase(_)
        | Reason::FounderUndeclared(_)
        | Reason::FounderAuthorityIntegrity(_)
        | Reason::NotAFounder(_)
        | Reason::ClientAdmissionTagInvalid(_)
        | Reason::ClientAdmissionTagTooLarge(_)
        | Reason::RetryBirthRebound(_)
        | Reason::ReactionAuthorityRevoked(_)
        | Reason::PublicationAbandoned(_)
        | Reason::StagedErased(_)
        | Reason::StagedRestored(_)
        | Reason::StagingExhausted(_)
        | Reason::UnitErasedSinceDecision(_)
        | Reason::EraseRetired(_)
        | Reason::ErasureBehind(_)
        | Reason::EraseStagingHeld(_)
        | Reason::ErasureFenced(_)
        | Reason::Unauthorized(_)
        | Reason::NoStableActor(_)
        | Reason::ConfigurationDrift(_)
        | Reason::Unindexed(_)
        | Reason::CounterBound(_)
        | Reason::Withheld(_)
        | Reason::IncompleteHistory(_)
        | Reason::ClockExhausted(_)
        | Reason::BasisAfterPredecessor(_)
        | Reason::CounterType(_)
        | Reason::EpochExhausted(_)
        | Reason::Overloaded(_)
        | Reason::NotSeat(_)
        | Reason::GenerationEnded(_)
        | Reason::GenerationBelowFloor(_)
        | Reason::Withdrawn(_)
        | Reason::NotResident(_)
        | Reason::OutOfWindow(_)
        | Reason::UnknownTable(_)
        | Reason::NotErasable(_)
        | Reason::InvalidPredicate(_)
        | Reason::KeyColumnChanged(_)
        | Reason::MemberIpv4(_)
        | Reason::UnitIdTooShort(_)
        | Reason::InvalidReadWitness(_)
        | Reason::ErasedAggregateField(_)
        | Reason::VectorUncalibrated(_)
        | Reason::VectorWork(_)
        | Reason::Forbidden(_)
        | Reason::DatabaseIdTaken(_)
        | Reason::Unsupported(_)
        | Reason::ReservationDisabled(_)
        | Reason::PinConflict(_)
        | Reason::FeedPinLapsed(_)
        | Reason::NameTaken(_)
        | Reason::NoDecision(_)
        | Reason::HeadMoved(_)
        | Reason::NotForkedAt(_)
        | Reason::Terminal(_)
        | Reason::Suspended(_)
        | Reason::WriterQuarantined(_)
        | Reason::CutRetired(_)
        | Reason::CutUnsealable(_)
        | Reason::CertificateRequired(_)
        | Reason::SpanBusy(_)
        | Reason::Undone(_)
        | Reason::OutsideWindow(_)
        | Reason::ForkNeverAdmitted(_)
        | Reason::SplitChildRejected(_)
        | Reason::AppendEnvelopeExceeded(_)
        | Reason::ForkAttachSelected(_)
        | Reason::ForkDiscardSelected(_)
        | Reason::ForkIdSpent(_)
        | Reason::BirthEndedUnborn(_)
        | Reason::RestoreGivenUp(_)
        | Reason::PoolHeadReplayHistoryLoss(_)
        | Reason::LimitExceeded(_)
        | Reason::InvalidMutation(_)
        | Reason::IncompatibleDefinition(_)
        | Reason::IndexBuilding(_)
        | Reason::StageHeld(_)
        | Reason::LedgerClass(_)
        | Reason::Erased(_)
        | Reason::Expired(_)
        | Reason::RowAbsent(_)
        | Reason::Duplicate(_)
        | Reason::CapacityExceeded(_)
        | Reason::ReservationStockExhausted(_)
        | Reason::ConstraintAboveWriter(_)
        | Reason::PoolNotEmpty(_)
        | Reason::PoolClosed(_)
        | Reason::GrantRootRotationStale(_)
        | Reason::GrantRootRotationNotAuthorized(_)
        | Reason::ProtectedRowUnreadable(_)
        | Reason::EpochMismatch(_)
        | Reason::InvalidRequest(_) => Standing::Settled,
    }
}

/// Whether `reason` leaves unknown what a mutating backend did with the attempt.
fn outcome_unknown(reason: &Reason) -> bool {
    matches!(standing(reason), Standing::Unsettled | Standing::UnsettledUnbound)
}

/// Whether a submit session ends after `refusal`: its writer binding serves no later request, or the refused request can
/// still apply on a retry, which a later request of the session must not overtake.
pub(crate) fn ends_submit_session(refusal: &Refusal) -> bool {
    let Some(reason) = &refusal.reason else { return true };
    let unbound = matches!(standing(reason), Standing::Unbound | Standing::UnsettledUnbound);
    effect::ends_session(unbound, refusal.effect() != Effect::NotApplied, retry_never_applies(reason))
}

/// Whether no retry of a submit that was refused for `reason` applies, although an earlier send of its key may have.
fn retry_never_applies(reason: &Reason) -> bool {
    matches!(
        reason,
        // The key is decided at a known position, and its answer was erased or undone.
        Reason::RetryUnverifiable(_)
            // The key is past its horizon, so nothing is decided under it again.
            | Reason::KeyExpired(_)
            // A submit over the envelope is refused before it is ordered, on every send.
            | Reason::AppendEnvelopeExceeded(_)
    )
}

/// The gRPC status code corresponding to a typed refusal reason.
pub fn status_code(reason: &Reason) -> Code {
    match reason {
        Reason::Unauthorized(_) => Code::Unauthenticated,
        Reason::Forbidden(_) | Reason::DatabaseIdTaken(_) | Reason::LedgerClass(_) | Reason::GrantRootRotationNotAuthorized(_)
        | Reason::ProtectedRowUnreadable(_) | Reason::ConstraintAboveWriter(_) | Reason::FenceEnrolledCellMove(_)
        | Reason::ReactionAuthorityRevoked(_) | Reason::NoStableActor(_) | Reason::ConfigurationDrift(_) => Code::PermissionDenied,
        Reason::InvalidRequest(_)
        | Reason::FounderAuthorityIntegrity(_)
        | Reason::NotAFounder(_)
        | Reason::ClientAdmissionTagInvalid(_)
        | Reason::ClientAdmissionTagTooLarge(_)
        | Reason::InvalidPredicate(_)
        | Reason::KeyColumnChanged(_)
        | Reason::MemberIpv4(_)
        | Reason::UnitIdTooShort(_)
        | Reason::InvalidReadWitness(_)
        | Reason::ErasedAggregateField(_)
        | Reason::OutOfWindow(_)
        | Reason::AppendEnvelopeExceeded(_)
        | Reason::LimitExceeded(_)
        | Reason::VectorWork(_) => Code::InvalidArgument,
        Reason::Unsupported(_) | Reason::ReservationDisabled(_) => Code::Unimplemented,
        Reason::Overloaded(_) | Reason::StagingExhausted(_) | Reason::ErasureBehind(_)
        | Reason::ReservationStockExhausted(_) | Reason::SpanBusy(_) => Code::ResourceExhausted,
        Reason::UnitErasedSinceDecision(_) | Reason::EraseRetired(_) | Reason::ScopedEvidenceMoved(_) => Code::Aborted,
        Reason::Gone(_)
        | Reason::FounderUndeclared(_)
        | Reason::Moved(_)
        | Reason::UnknownTable(_)
        | Reason::CutRetired(_)
        | Reason::CutUnsealable(_) => Code::NotFound,
        Reason::Cancelled(_) | Reason::Withdrawn(_) => Code::Cancelled,
        Reason::Internal(_) => Code::Internal,
        Reason::Unavailable(_)
        | Reason::FencesUnenrolled(_)
        | Reason::Busy(_)
        | Reason::SealUnavailable(_)
        | Reason::CertificateRequired(_)
        | Reason::NotWriter(_)
        | Reason::NotSeat(_)
        | Reason::Redirect(_)
        | Reason::NotResident(_)
        | Reason::IncompleteHistory(_)
        | Reason::Unindexed(_)
        | Reason::VectorUncalibrated(_) => Code::Unavailable,
        Reason::GenerationEnded(_)
        | Reason::GenerationBelowFloor(_)
        | Reason::KeyMissing(_)
        | Reason::Fenced(_)
        | Reason::FencesUnconfirmed(_)
        | Reason::LayoutGenerationStale(_)
        | Reason::ReactionFiringNotPending(_)
        | Reason::ReactionSourcesRetired(_)
        | Reason::HistoryLost(_)
        | Reason::GlobalChanged(_)
        | Reason::RankedContinuationStale(_)
        | Reason::FusionImageConflict(_)
        | Reason::BindingClosed(_)
        | Reason::BindingConflict(_)
        | Reason::BindingProposalExpired(_)
        | Reason::IncarnationChanged(_)
        | Reason::FenceLineageSuperseded(_)
        | Reason::WriterEpochStale(_)
        | Reason::Suspended(_)
        | Reason::Terminal(_)
        | Reason::HeadMoved(_)
        | Reason::PublicationMoved(_)
        | Reason::PublicationWrongDatabase(_)
        | Reason::PublicationAbandoned(_)
        | Reason::StagedErased(_)
        | Reason::StagedRestored(_)
        | Reason::KeyConflict(_)
        | Reason::RetryBirthRebound(_)
        | Reason::RetryHistoryLost(_)
        | Reason::RetryAnotherPlace(_)
        | Reason::KeyExpired(_)
        | Reason::PinConflict(_)
        | Reason::FeedPinLapsed(_)
        | Reason::NameTaken(_)
        | Reason::NotForkedAt(_)
        | Reason::SplitChildRejected(_)
        | Reason::WriterQuarantined(_)
        | Reason::NotErasable(_)
        | Reason::AssertFailed(_)
        | Reason::CounterBound(_)
        | Reason::CounterType(_)
        | Reason::NotAfterPredecessor(_)
        | Reason::LeadsTooFar(_)
        | Reason::ClockExhausted(_)
        | Reason::EpochExhausted(_)
        | Reason::BasisRetired(_)
        | Reason::BasisAfterPredecessor(_)
        | Reason::CursorExpired(_)
        | Reason::LogRegressed(_)
        | Reason::BackupErased(_)
        | Reason::HistoryTruncated(_)
        | Reason::Withheld(_)
        | Reason::NoDecision(_)
        | Reason::RetryUnverifiable(_)
        | Reason::ForkNeverAdmitted(_)
        | Reason::ForkAttachSelected(_)
        | Reason::ForkDiscardSelected(_)
        | Reason::ForkIdSpent(_)
        | Reason::BirthEndedUnborn(_)
        | Reason::RestoreGivenUp(_)
        | Reason::PoolHeadReplayHistoryLoss(_)
        | Reason::Undone(_)
        | Reason::InvalidMutation(_)
        | Reason::IncompatibleDefinition(_)
        | Reason::IndexBuilding(_)
        | Reason::StageHeld(_)
        | Reason::EraseStagingHeld(_)
        | Reason::ErasureFenced(_)
        | Reason::Erased(_)
        | Reason::Expired(_)
        | Reason::RowAbsent(_)
        | Reason::Duplicate(_)
        | Reason::CapacityExceeded(_)
        | Reason::PoolNotEmpty(_)
        | Reason::PoolClosed(_)
        | Reason::GrantRootRotationStale(_)
        | Reason::EpochMismatch(_)
        | Reason::OutsideWindow(_) => Code::FailedPrecondition,
    }
}

/// Build a `tonic::Status` carrying `refusal` encoded in its binary status details.
pub fn status_from_refusal(refusal: Refusal, message: impl Into<String>) -> Status {
    let code = refusal.reason.as_ref().map_or(Code::Internal, status_code);
    status_with_metadata(code, message, refusal, MetadataMap::new())
}

/// Attach the local read's examined dependency while preserving a relayed refusal's evidence.
pub fn read_status(error: Status, report: &ReadReport) -> Status {
    let (error, mut refusal) = with_refusal(error, RefusalEffect::NotApplied);
    let evidence = match relayed_read_evidence(&refusal, report.evidence()) {
        Ok(evidence) => evidence,
        Err(error) => return status_from_anomaly(error, RefusalEffect::NotApplied),
    };
    if let Err(error) = attach_read_evidence(&mut refusal, evidence) {
        return status_from_anomaly(error, RefusalEffect::NotApplied);
    }
    status_with_metadata(error.code(), error.message(), refusal, error.metadata().clone())
}

pub(crate) fn relayed_read_evidence(
    refusal: &Refusal, mut local: ReadEvidence,
) -> rtdb_value::error::Result<ReadEvidence> {
    if let Some((opening, dependency)) = edep::admit_refused(refusal.edep_evidence.as_ref(), None)? {
        local.cover = local.cover.max(Some(dependency));
        local.placed |= opening == edep::Opening::CriticalPlaced;
    }
    for owner in &refusal.registry_owners {
        let relayed = edep::admit_refused(owner.edep_evidence.as_ref(), Some(edep::Opening::CriticalPlaced))?
            .map(|(_, dependency)| dependency);
        let observed = local.registry_covers.entry(owner.owner).or_default();
        *observed = (*observed).max(relayed);
        local.cover = local.cover.max(relayed);
        local.placed |= relayed.is_some();
    }
    Ok(local)
}

pub fn attach_read_evidence(
    refusal: &mut Refusal, evidence: ReadEvidence,
) -> rtdb_value::error::Result<()> {
    refusal.edep_evidence = edep::encode_refused(evidence.cover, edep::Opening::from_placed(evidence.placed))?;
    refusal.registry_owners = evidence.registry_covers.into_iter().map(|(owner, dependency)| {
        let edep_evidence = edep::encode_refused(dependency, edep::Opening::CriticalPlaced)?;
        Ok(crate::protocol::proto::refusal::RegistryOwnerEvidence { owner, edep_evidence })
    }).collect::<rtdb_value::error::Result<_>>()?;
    Ok(())
}

/// The single `tonic::Status` constructor for `adapter-server`: carries `refusal` encoded in the
/// binary status details alongside the gRPC code, human message, and response metadata.
pub fn status_with_metadata(
    code: Code,
    message: impl Into<String>,
    refusal: Refusal,
    metadata: MetadataMap,
) -> Status {
    debug_assert!(refusal.reason.is_some(), "every refusal status carries a reason");
    debug_assert_ne!(
        refusal.effect(),
        Effect::Unspecified,
        "every refusal status carries a non-unspecified effect"
    );
    Status::with_details_and_metadata(code, message, Bytes::from(refusal.encode_to_vec()), metadata)
}

/// Decode the typed `Refusal` carried in a `tonic::Status`'s binary details, returning `None`
/// if absent, unparseable, missing its reason, or carrying `EFFECT_UNSPECIFIED`.
pub fn decode_status_refusal(status: &Status) -> Option<Refusal> {
    if status.details().is_empty() {
        return None;
    }
    let refusal = rtdb_adapter_api::evidence::retired_wire::decode_refusal(status.details()).ok()?;
    (refusal.reason.is_some() && refusal.effect() != Effect::Unspecified).then_some(refusal)
}

pub fn indeterminate_submit(reason: Reason) -> super::SubmitResult {
    super::SubmitResult::Refused {
        recorded_at: None, reason, site: None, effect: RefusalEffect::MayHaveApplied, evidence: None, appended_nothing: false,
    }
}

fn anomaly_effect(error: &Anomaly, default: RefusalEffect) -> RefusalEffect {
    if error.prior_use_unknown() { RefusalEffect::MayHaveApplied } else { default }
}

/// Convert an [`Anomaly`] into a `tonic::Status` preserving its gRPC code, message, and
/// `rtdb-error-bin` metadata while attaching the encoded typed [`Refusal`] in status details.
pub fn status_from_anomaly(error: Anomaly, effect: RefusalEffect) -> Status {
    let reason = reason_for_anomaly(&error);
    let effect = anomaly_effect(&error, effect);
    let base = rtdb_wire::grpc::anomaly(error);
    status_with_metadata(
        base.code(),
        base.message().to_owned(),
        Refusal::new(reason, effect),
        base.metadata().clone(),
    )
}

/// Convert an [`Anomaly`] for `verb` into a `tonic::Status`, deriving its refusal effect from
/// `(verb, reason, after_handoff)` while honoring `prior_use_unknown()`.
pub fn status_from_verb_anomaly(verb: Verb, error: Anomaly, after_handoff: bool) -> Status {
    let reason = reason_for_anomaly(&error);
    let effect = anomaly_effect(&error, effect_for(verb, &reason, after_handoff));
    let base = rtdb_wire::grpc::anomaly(error);
    status_with_metadata(
        base.code(),
        base.message().to_owned(),
        Refusal::new(reason, effect),
        base.metadata().clone(),
    )
}

/// Ensure an externally constructed `tonic::Status` (from gRPC admission, auth, wire helpers,
/// or peer transport) carries an encoded typed [`Refusal`] in its details.
///
/// If `error` already carries a valid encoded `Refusal`, it is returned unchanged.
pub fn status_from_external(error: Status, effect: RefusalEffect) -> Status {
    with_refusal(error, effect).0
}

/// `error` with a typed refusal in its details, and that refusal.
fn with_refusal(error: Status, effect: RefusalEffect) -> (Status, Refusal) {
    if let Some(refusal) = decode_status_refusal(&error) {
        return (error, refusal);
    }
    let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error);
    let reason = anomaly.as_ref().map(reason_for_anomaly).unwrap_or_else(|| reason_for_code(error.code()));
    let effect = anomaly.as_ref().map_or(effect, |anomaly| anomaly_effect(anomaly, effect));
    let refusal = Refusal::new(reason, effect);
    let status = status_with_metadata(
        error.code(),
        error.message().to_owned(),
        refusal.clone(),
        error.metadata().clone(),
    );
    (status, refusal)
}

/// Marks an unsettled write's effect without losing its typed reason or details.
pub fn unsettled_write_status(error: Status) -> Status {
    let (error, mut refusal) = with_refusal(error, RefusalEffect::MayHaveApplied);
    refusal.effect = Effect::MayHaveApplied as i32;
    let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error);
    let status = status_with_metadata(error.code(), error.message(), refusal, error.metadata().clone());
    match anomaly {
        Some(error) => rtdb_wire::grpc::with_error_detail(status, rtdb_wire::grpc::detail(error.with_prior_use_unknown())),
        None => status,
    }
}

/// [`unsettled_write_status`] of an exchange refused before it could append its write (`Refusal.appended_nothing`,
/// RTDB.Transaction.AppendedNothing). Only a caller on a path that precedes every append may use it.
pub fn unappended_write_status(error: Status) -> Status {
    let (error, mut refusal) = with_refusal(unsettled_write_status(error), RefusalEffect::MayHaveApplied);
    refusal.appended_nothing = true;
    status_with_metadata(error.code(), error.message(), refusal, error.metadata().clone())
}

/// The status of `verb` refused before its backend ran. A keyed write keeps its reason, leaves its key unsettled and
/// states that this exchange appended nothing.
pub fn status_before_handoff(verb: Verb, error: Status) -> Status {
    if verb.is_keyed_write() {
        unappended_write_status(error)
    } else {
        status_from_external(error, RefusalEffect::NotApplied)
    }
}

/// The status that ends the call of `path` at its deadline, once its handler had the request. A call that can change
/// something may have been handed on by then.
pub(crate) fn status_at_deadline(path: &str, error: Anomaly) -> Status {
    let reads = Verb::from_path(path).is_some_and(|verb| !verb.is_mutating());
    status_from_anomaly(error, if reads { RefusalEffect::NotApplied } else { RefusalEffect::MayHaveApplied })
}

/// Re-evaluate a status's `Effect` for errors raised after handing off to a verb's backend.
pub fn status_after_handoff(verb: Verb, error: Status) -> Status {
    if !verb.is_mutating() {
        return status_from_external(error, RefusalEffect::NotApplied);
    }
    let refusal = decode_status_refusal(&error).unwrap_or_else(|| {
        let reason = rtdb_wire::grpc::decode_status_anomaly(&error)
            .map(|anomaly| reason_for_anomaly(&anomaly))
            .unwrap_or_else(|| reason_for_code(error.code()));
        Refusal::for_verb(verb, reason, true)
    });
    let reason = refusal.reason.unwrap_or(Reason::Internal(Empty {}));
    let effect = rtdb_wire::grpc::decode_status_anomaly(&error).as_ref()
        .map_or_else(|| effect_for(verb, &reason, true), |anomaly| anomaly_effect(anomaly, effect_for(verb, &reason, true)));
    let updated = Refusal::new(reason, effect);
    status_with_metadata(
        error.code(),
        error.message().to_owned(),
        updated,
        error.metadata().clone(),
    )
}

fn reason_for_code(code: Code) -> Reason {
    match code {
        Code::Unauthenticated => Reason::Unauthorized(Default::default()),
        Code::PermissionDenied => Reason::Forbidden(Empty {}),
        // A bare NOT_FOUND names nothing, so it does not say that the database is gone.
        Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange | Code::AlreadyExists | Code::NotFound => {
            Reason::InvalidRequest(Empty {})
        }
        Code::Unimplemented => Reason::Unsupported(Unsupported {
            feature: "adapter.command".into(),
        }),
        Code::ResourceExhausted => busy_refusal(BusyKind::ResourceExhausted, Kind::Busy(BusyKind::ResourceExhausted).name()),
        Code::Unavailable | Code::DeadlineExceeded | Code::Aborted => Reason::Unavailable(Empty {}),
        Code::Cancelled => Reason::Cancelled(Empty {}),
        Code::Ok | Code::Internal | Code::DataLoss | Code::Unknown => Reason::Internal(Empty {}),
    }
}


pub fn limit_exceeded_status(
    kind: LimitKind,
    limit: Option<u64>,
    message: impl Into<String>,
) -> Status {
    status_from_refusal(
        Refusal::new(
            Reason::LimitExceeded(LimitExceeded {
                kind: kind.into(),
                limit,
                feed_item: None,
            }),
            RefusalEffect::NotApplied,
        ),
        message,
    )
}

pub fn unsupported_status(
    feature: impl Into<String>,
    message: impl Into<String>,
) -> Status {
    status_from_refusal(
        Refusal::new(
            Reason::Unsupported(Unsupported {
                feature: feature.into(),
            }),
            RefusalEffect::NotApplied,
        ),
        message,
    )
}

/// A name in the request's `x-rtdb-require` metadata that this process does not satisfy.
pub(crate) fn unmet_requirement_status(feature: &str, message: String) -> Status {
    use rtdb_wire::error::v1::{Error, ErrorDiagnostics, ErrorKind, OutcomeEffect};

    let refusal = Refusal::new(Reason::Unsupported(Unsupported { feature: feature.into() }), RefusalEffect::NotApplied);
    let status = status_with_metadata(Code::FailedPrecondition, message.clone(), refusal, MetadataMap::new());
    rtdb_wire::grpc::with_error_detail(status, Error {
        kind: ErrorKind::Unsupported.into(),
        message,
        feature: Some(feature.into()),
        diagnostics: Some(ErrorDiagnostics { effect: OutcomeEffect::NotApplied.into(), ..Default::default() }),
        ..Default::default()
    })
}

pub fn unauthorized_status(message: impl Into<String>) -> Status {
    status_from_refusal(
        Refusal::new(Reason::Unauthorized(Default::default()), RefusalEffect::NotApplied),
        message,
    )
}

pub fn forbidden_status(message: impl Into<String>) -> Status {
    status_from_refusal(
        Refusal::new(Reason::Forbidden(Empty {}), RefusalEffect::NotApplied),
        message,
    )
}

pub fn unavailable_status(message: impl Into<String>, effect: RefusalEffect) -> Status {
    status_from_refusal(Refusal::new(Reason::Unavailable(Empty {}), effect), message)
}

pub(crate) fn unknown_transport_status(message: impl Into<String>, effect: RefusalEffect) -> Status {
    status_with_metadata(Code::Unknown, message, Refusal::new(Reason::Unavailable(Empty {}), effect), MetadataMap::new())
}

pub(crate) fn has_terminal_status(headers: &http::HeaderMap) -> bool {
    headers.contains_key("grpc-status")
}

pub fn cancelled_status(effect: RefusalEffect) -> Status {
    status_from_refusal(
        Refusal::new(Reason::Cancelled(Empty {}), effect),
        "The call was cancelled",
    )
}

pub fn internal_status(message: impl Into<String>, effect: RefusalEffect) -> Status {
    status_from_refusal(Refusal::new(Reason::Internal(Empty {}), effect), message)
}

#[cfg(test)]
mod tests;

pub fn observe_read_edep(
    report: &ReadReport, page: &crate::protocol::proto::ReadPage,
) -> Result<(), Status> {
    let normalize = |error| status_from_anomaly(error, RefusalEffect::NotApplied);
    let opening = match page.evidence.as_ref().and_then(|evidence| evidence.certificate.as_ref()) {
        Some(certificate) => Some(edep::Opening::of(certificate).map_err(normalize)?),
        None => page.cut.as_ref().map(|_| edep::Opening::SingleLog),
    };
    observe_wire_edep(report, edep::admit_page(page, opening))
}

/// Joins the dependency that a peer's reply was admitted with.
pub fn observe_wire_edep(
    report: &ReadReport, admitted: rtdb_value::error::Result<Option<(edep::Opening, u64)>>,
) -> Result<(), Status> {
    let normalize = |error| status_from_anomaly(error, RefusalEffect::NotApplied);
    match admitted.map_err(normalize)? {
        Some((edep::Opening::SingleLog, version)) => report.observe_cover(Some(version)).map_err(normalize),
        Some((edep::Opening::CriticalPlaced, version)) => report.observe_placed_edep(Some(version)).map_err(normalize),
        None => Ok(()),
    }
}
