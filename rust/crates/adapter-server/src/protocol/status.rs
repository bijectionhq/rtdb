//! The total typed outcome model for `rtdb.data.v1.Refusal` and pre-acceptance `tonic::Status`.
//!
//! Every `Refusal` constructed in `adapter-server` flows through the constructors here, which require a
//! non-unspecified [`RefusalEffect`] so `EFFECT_UNSPECIFIED` is structurally impossible to emit.
//! Every `tonic::Status` constructed in `adapter-server` flows through [`status_with_metadata`], carrying
//! an encoded `Refusal` in its binary details.


use bytes::Bytes;
use prost::Message;
use rtdb_typed::read::{ReadEvidence, ReadReport};
use rtdb_value::{ending::WriteState, error::{Anomaly, BusyKind, Kind, OutcomeEffect}};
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod class;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod effect;
mod order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod status_step;
mod write;
use class::Class;
pub(crate) use effect::{FeedPin, has_read_evidence, pin_needs_write, requested_pin};
pub use order::Refused;
pub use write::WriteRefused;
pub(crate) use write::WriteStatus;
pub(super) use status_step::{RefusalSite, exchange_append};

pub(super) fn routed_refusal(site: RefusalSite, error: &Anomaly) -> Reason {
    use rtdb_value::error::{FaultKind, IncorrectKind};
    use status_step::{RefusalRoute, RequestFailure, refusal_route};

    let failure = match error.kind {
        Kind::NotFound(missing) => RequestFailure::Missing(missing),
        Kind::Fault(FaultKind::Internal) => RequestFailure::Internal,
        Kind::Forbidden(_) => RequestFailure::Forbidden,
        Kind::Incorrect(IncorrectKind::InvalidPredicate) => RequestFailure::InvalidPredicate,
        Kind::Incorrect(_) => RequestFailure::Incorrect,
        Kind::Unsupported(_) | Kind::Conflict(_) | Kind::Busy(_) | Kind::Unavailable(_) | Kind::Interrupted(_)
        | Kind::Fault(_) | Kind::Route(_) => RequestFailure::Other,
    };
    let named = || super::anomaly_refusal(error);
    match refusal_route(site, failure) {
        RefusalRoute::StaleCursor => Reason::RankedContinuationStale(Empty {}),
        RefusalRoute::Internal => Reason::Internal(Empty {}),
        RefusalRoute::Forbidden => Reason::Forbidden(Empty {}),
        RefusalRoute::InvalidRequestOnly => match named() {
            Some(cured @ Reason::InvalidRequest(_)) => cured,
            _ => Reason::InvalidRequest(Default::default()),
        },
        RefusalRoute::NamedOrAbsent(missing) => named().unwrap_or_else(|| rtdb_adapter_api::status::absent_reason(missing)),
        RefusalRoute::NamedOrForbidden => named().unwrap_or(Reason::Forbidden(Empty {})),
        RefusalRoute::NamedOrInvalid => named().unwrap_or_else(|| Reason::InvalidRequest(Default::default())),
        RefusalRoute::NamedOrUnavailable => named().unwrap_or_else(super::lifecycle::unavailable),
    }
}

/// Verb-derived refusal construction for [`Refusal`].
pub trait RefusalVerbExt: Sized {
    /// Construct a wire refusal whose effect is derived from the verb, reason, and whether
    /// execution had already handed off to a mutating backend. After that hand-off a reason alone leaves the write open.
    fn for_verb(verb: Verb, reason: Reason, after_handoff: bool) -> Self;

    /// The wire refusal of the write `verb` after its hand-off. It alone can say `NOT_APPLIED` of such a write.
    fn for_write(verb: Verb, refused: WriteRefused) -> Self;

    /// The wire refusal of the lifecycle order `verb`. It alone can say `NOT_APPLIED` of an order.
    fn for_order(verb: Verb, refused: Refused) -> Self;
}

impl RefusalVerbExt for Refusal {
    fn for_verb(verb: Verb, reason: Reason, after_handoff: bool) -> Self {
        let effect = effect_for(verb, &reason, after_handoff);
        Self { appended_nothing: status_step::verb_appended_nothing(after_handoff, verb.is_repeatable()), ..Self::new(reason, effect) }
    }

    fn for_write(verb: Verb, refused: WriteRefused) -> Self { refused.told(verb) }

    fn for_order(verb: Verb, refused: Refused) -> Self { refused.told(verb) }
}

/// Derive the refusal effect from the reason, the verb, and whether execution had handed off
/// to the backend.
///
/// Read-only verbs and pre-handoff refusals of an unkeyed verb are [`RefusalEffect::NotApplied`].
/// A keyed write refused before hand-off is [`RefusalEffect::MayHaveApplied`]: nothing compared the receipt of its key,
/// so an earlier attempt under it may have applied. An ended Submit basis leaves the key unresolved at any boundary.
/// After hand-off on a mutating verb a reason alone is [`RefusalEffect::MayHaveApplied`]: it does not say whether the writer
/// refused before or after it wrote. [`WriteRefused`] knows that, and it alone can say otherwise.
/// A lifecycle order is [`RefusalEffect::MayHaveApplied`] at any boundary: an earlier attempt can have taken effect, and the
/// caller, its grant or the state can have changed since. Only [`RefusalVerbExt::for_order`] can say otherwise.
pub fn effect_for(verb: Verb, reason: &Reason, after_handoff: bool) -> RefusalEffect {
    effect_behind(verb, reason, after_handoff, effect::reason_leaves_open(verb.is_mutating(), after_handoff))
}

/// [`effect_for`] where `open` says whether the write can stand, beside what the reason and the verb say.
fn effect_behind(verb: Verb, reason: &Reason, after_handoff: bool, open: bool) -> RefusalEffect {
    let ended_submit = verb == Verb::Submit && matches!(reason, Reason::GenerationEnded(_));
    let unknown = outcome_unknown(reason);
    let write = effect::write_behind(ended_submit, verb.order_is_open(false), verb.is_keyed_write(), verb.is_mutating(), after_handoff, unknown);
    told_of(effect::behind_error(open, told_of(write) == RefusalEffect::MayHaveApplied))
}

/// What a refusal tells its client of a write that stands at `write`. [`WriteState::effect`] decides it for every surface.
pub(crate) fn told_of(write: WriteState) -> RefusalEffect {
    match write.effect() {
        OutcomeEffect::NotApplied => RefusalEffect::NotApplied,
        OutcomeEffect::MayHaveApplied => RefusalEffect::MayHaveApplied,
    }
}

/// The refusal that ends a change feed. An open that enrols no cursor pin is a read.
pub(crate) fn feed_refusal(pin: FeedPin, reason: Reason) -> Refusal {
    let effect = feed_effect(pin, &reason);
    Refusal::new(reason, effect)
}

/// `refusal` as the end of a change feed. It speaks for the cursor pin of the feed too.
pub(crate) fn ends_feed(pin: FeedPin, mut refusal: Refusal) -> Refusal {
    let effect = match &refusal.reason {
        Some(reason) => feed_effect(pin, reason),
        None => told_of(effect::feed_write(pin, true)),
    };
    refusal.effect = Effect::from(effect).into();
    refusal
}

/// The refusal of a call that changed nothing: a read, or a call refused before its change was handed on. A keyed write and an
/// order are never refused with it, because an earlier attempt may stand.
pub(crate) fn settled_refusal(reason: Reason) -> Refusal { Refusal::new(reason, told_of(WriteState::NotSent)) }

/// The refusal of a write that may stand.
pub(crate) fn open_refusal(reason: Reason) -> Refusal { Refusal::new(reason, open_effect()) }

/// What is told of a write that may stand.
pub(crate) fn open_effect() -> RefusalEffect { told_of(WriteState::MaybeHeld) }

/// The refusal of a submission that has no recorded decision, as its writer told it.
pub(crate) fn unrecorded_refusal(reason: Reason, effect: RefusalEffect, appended_nothing: bool) -> Refusal {
    Refusal { appended_nothing, ..Refusal::new(reason, effect) }
}

pub(crate) fn feed_effect(pin: FeedPin, reason: &Reason) -> RefusalEffect {
    told_of(effect::feed_write(pin, outcome_unknown(reason)))
}

/// The status that ends a change feed after its open reached the writer. It does not say what became of a pin that the
/// open asked for, so it never claims that the pin is not held.
pub(crate) fn feed_status(pin: FeedPin, error: Status) -> Status {
    let effect = told_of(effect::feed_write(pin, true));
    if status_step::feed_status_rewrites_unsettled(effect == RefusalEffect::MayHaveApplied) {
        unsettled_write_status(error)
    } else {
        error
    }
}

/// The status of an open that the next hop refused. That hop knows what it did, so its typed refusal stands.
pub(crate) fn feed_open_status(pin: FeedPin, error: Status) -> Status {
    let effect = told_of(effect::feed_write(pin, true));
    if status_step::feed_status_rewrites_unsettled(effect == RefusalEffect::MayHaveApplied) {
        status_from_external(error, effect)
    } else {
        error
    }
}

/// Every reason is listed, so a new one is classified where it is added. The classes that leave the outcome open or end the
/// binding are the safe sides: a client asks again for the key, or opens another session. A binding that is wrongly kept
/// applies nothing either, because the writer confirms it at each ordered append.
fn class(reason: &Reason) -> Class {
    match reason {
        // This node reaches no writer of a log that another replication policy wrote.
        Reason::Unavailable(_) | Reason::ReplicationDiffers(_) => Class::Lost,
        Reason::Cancelled(_) => Class::Stopped,
        Reason::Internal(_) => Class::Fault,
        Reason::UnrecordableDecision(_) => Class::OwnRecord,
        Reason::SealUnavailable(_) => Class::SealUnavailable,
        Reason::RetryHistoryLost(_) | Reason::RetryAnotherPlace(_) | Reason::KeyMissing(_) => Class::KeyUnanswered,
        Reason::RetryUnverifiable(_) | Reason::KeyExpired(_) => Class::KeyClosed,
        // A fence without an identity is the epoch of the writer.
        Reason::Fenced(Fenced { fence: None, .. }) | Reason::WriterEpochStale(_) | Reason::LogRegressed(_)
        | Reason::HistoryTruncated(_) => Class::EpochOver,
        Reason::Gone(_) | Reason::Moved(_) => Class::DatabaseLeft,
        Reason::NotWriter(_) | Reason::Redirect(_) => Class::NotTheWriter,
        Reason::AppendEnvelopeExceeded(_) => Class::TooLarge,
        Reason::Unauthorized(_) => Class::Unauthenticated,
        Reason::FenceEnrolledCellMove(_) | Reason::ReactionAuthorityRevoked(_) | Reason::NoStableActor(_)
        | Reason::LifecycleCapabilityRequired(_)
        | Reason::ConfigurationDrift(_) | Reason::Forbidden(_) | Reason::DatabaseIdTaken(_) | Reason::LedgerClass(_)
        | Reason::ConstraintAboveWriter(_) | Reason::GrantRootRotationNotAuthorized(_)
        | Reason::ProtectedRowUnreadable(_) => Class::Forbidden,
        Reason::FounderAuthorityIntegrity(_) | Reason::NotAFounder(_) | Reason::ClientAdmissionTagInvalid(_)
        | Reason::ClientAdmissionTagTooLarge(_) | Reason::OutOfWindow(_) | Reason::InvalidPredicate(_)
        | Reason::KeyColumnChanged(_) | Reason::MemberIpv4(_) | Reason::UnitIdTooShort(_)
        | Reason::InvalidReadWitness(_) | Reason::ErasedAggregateField(_) | Reason::VectorWork(_)
        | Reason::LimitExceeded(_) | Reason::InvalidRequest(_) => Class::BadRequest,
        Reason::Unsupported(_) | Reason::ReservationDisabled(_) => Class::Unsupported,
        Reason::StagingExhausted(_) | Reason::ErasureBehind(_) | Reason::Overloaded(_) | Reason::SpanBusy(_)
        | Reason::ReservationStockExhausted(_) => Class::Exhausted,
        Reason::ScopedEvidenceMoved(_) | Reason::UnitErasedSinceDecision(_) | Reason::EraseRetired(_)
        | Reason::ReadOvertaken(_) => Class::Overtaken,
        Reason::FounderUndeclared(_) | Reason::UnknownTable(_) | Reason::CutRetired(_) | Reason::CutUnsealable(_) =>
            Class::Absent,
        Reason::Withdrawn(_) => Class::Withdrawn,
        Reason::FencesUnenrolled(_) | Reason::Busy(_) | Reason::NoBirthPool(_) | Reason::Unindexed(_) | Reason::IncompleteHistory(_)
        | Reason::NotSeat(_) | Reason::NotResident(_) | Reason::VectorUncalibrated(_) | Reason::CertificateRequired(_) =>
            Class::NotYet,
        Reason::Fenced(Fenced { fence: Some(_), .. })
        | Reason::BasisRetired(_) | Reason::CursorExpired(_) | Reason::BackupErased(_) | Reason::FencesUnconfirmed(_)
        | Reason::LayoutGenerationStale(_) | Reason::ReactionFiringNotPending(_) | Reason::ReactionSourcesRetired(_)
        | Reason::HistoryLost(_) | Reason::NothingLost(_) | Reason::GlobalChanged(_) | Reason::RankedContinuationStale(_)
        | Reason::FusionImageConflict(_) | Reason::BindingClosed(_) | Reason::BindingConflict(_)
        | Reason::BindingProposalExpired(_) | Reason::IncarnationChanged(_) | Reason::FenceLineageSuperseded(_)
        | Reason::NotAfterPredecessor(_) | Reason::LeadsTooFar(_) | Reason::AssertFailed(_) | Reason::KeyConflict(_)
        | Reason::PublicationMoved(_) | Reason::PublicationWrongDatabase(_) | Reason::RetryBirthRebound(_)
        | Reason::PublicationAbandoned(_) | Reason::StagedErased(_) | Reason::StagedRestored(_)
        | Reason::EraseStagingHeld(_) | Reason::ErasureFenced(_) | Reason::CounterBound(_) | Reason::Withheld(_)
        | Reason::ClockExhausted(_) | Reason::BasisAfterPredecessor(_) | Reason::CounterType(_) | Reason::ZeroVector(_)
        | Reason::EpochExhausted(_) | Reason::GenerationEnded(_) | Reason::GenerationBelowFloor(_)
        | Reason::NotErasable(_) | Reason::PinConflict(_) | Reason::FeedPinLapsed(_) | Reason::NameTaken(_)
        | Reason::ErasureIssuedByAncestor(_) | Reason::NoDecision(_) | Reason::HeadMoved(_) | Reason::NotForkedAt(_) | Reason::Terminal(_)
        | Reason::Suspended(_) | Reason::WriterQuarantined(_) | Reason::Undone(_) | Reason::OutsideWindow(_)
        | Reason::ForkNeverAdmitted(_) | Reason::SplitChildRejected(_) | Reason::ForkAttachSelected(_)
        | Reason::ForkDiscardSelected(_) | Reason::ForkIdSpent(_) | Reason::BirthEndedUnborn(_) | Reason::BirthPoolUncovered(_)
        | Reason::RestoreGivenUp(_) | Reason::PoolHeadReplayHistoryLoss(_) | Reason::InvalidMutation(_)
        | Reason::IncompatibleDefinition(_) | Reason::IndexBuilding(_) | Reason::StageHeld(_) | Reason::HoldUnfound(_) | Reason::Erased(_)
        | Reason::Expired(_) | Reason::RowAbsent(_) | Reason::Duplicate(_) | Reason::CapacityExceeded(_)
        | Reason::PoolNotEmpty(_) | Reason::PoolClosed(_) | Reason::GrantRootRotationStale(_)
        | Reason::EpochMismatch(_) => Class::StateForbids,
    }
}

/// Whether `reason` leaves unknown what a mutating backend did with the attempt.
fn outcome_unknown(reason: &Reason) -> bool { class::outcome_unknown(class(reason)) }

/// Whether a submit session ends after `refusal`: its writer binding serves no later request, or the refused request can
/// still apply on a retry, which a later request of the session must not overtake.
pub(crate) fn ends_submit_session(refusal: &Refusal) -> bool {
    if status_step::ends_submit_missing_reason(refusal.reason.is_some()) { return true; }
    let Some(reason) = &refusal.reason else { return true };
    let class = class(reason);
    effect::ends_session(class::unbinds(class), refusal.effect() != Effect::NotApplied, class::retry_is_final(class))
}

/// The gRPC status code corresponding to a typed refusal reason.
pub fn status_code(reason: &Reason) -> Code {
    Code::from(class::number(class::told(class(reason))))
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
        local.placed = status_step::relayed_placed_next(local.placed, opening == edep::Opening::CriticalPlaced);
    }
    for owner in &refusal.registry_owners {
        let relayed = edep::admit_refused(owner.edep_evidence.as_ref(), Some(edep::Opening::CriticalPlaced))?
            .map(|(_, dependency)| dependency);
        let observed = local.registry_covers.entry(owner.told_owner()?).or_default();
        *observed = (*observed).max(relayed);
        local.cover = status_step::relayed_cover_max(local.cover, relayed);
        local.placed = status_step::relayed_owner_placed_next(local.placed, relayed.is_some());
    }
    Ok(local)
}

pub fn attach_read_evidence(
    refusal: &mut Refusal, evidence: ReadEvidence,
) -> rtdb_value::error::Result<()> {
    refusal.edep_evidence = edep::encode_refused(evidence.cover, edep::Opening::from_placed(evidence.placed))?;
    refusal.registry_owners = evidence.registry_covers.into_iter().map(|(owner, dependency)| {
        let edep_evidence = edep::encode_refused(dependency, edep::Opening::CriticalPlaced)?;
        Ok(crate::protocol::proto::refusal::RegistryOwnerEvidence { owner: Some(owner), edep_evidence })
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
    status_step::decode_refusal_valid(false, refusal.reason.is_some(), refusal.effect() == Effect::Unspecified).then_some(refusal)
}

pub fn indeterminate_submit(reason: Reason) -> super::SubmitResult { unsettled_submit(reason, false) }

/// The answer to a submit whose key stays open. `appended_nothing`: this call never reached an append.
pub(crate) fn unsettled_submit(reason: Reason, appended_nothing: bool) -> super::SubmitResult {
    super::SubmitResult::Refused {
        recorded_at: None, reason, site: None, effect: RefusalEffect::MayHaveApplied, evidence: None, appended_nothing,
    }
}

fn anomaly_effect(error: &Anomaly, default: RefusalEffect) -> RefusalEffect {
    told_of(effect::behind_error(error.prior_use_unknown(), default == RefusalEffect::MayHaveApplied))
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
/// `(verb, reason, after_handoff)` while honoring `prior_use_unknown()`. The error detail of an order says the same.
pub fn status_from_verb_anomaly(verb: Verb, error: Anomaly, after_handoff: bool) -> Status {
    let reason = reason_for_anomaly(&error);
    let effect = effect_behind(verb, &reason, after_handoff, error.prior_use_unknown());
    let key_open = effect::detail_leaves_key_open(verb.is_order(), effect == RefusalEffect::MayHaveApplied);
    let error = if key_open { error.with_prior_use_unknown() } else { error };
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

/// The status of `verb` refused before its backend ran. A keyed write or an order keeps its reason, is left unsettled and
/// states that this exchange appended nothing.
pub fn status_before_handoff(verb: Verb, error: Status) -> Status {
    if status_step::status_before_handoff_is_unappended(verb.is_repeatable()) {
        unappended_write_status(error)
    } else {
        status_from_external(error, RefusalEffect::NotApplied)
    }
}

/// What a client is told of a call of `verb` that was handed on and has no answer.
pub(crate) fn lost_effect(verb: Verb) -> RefusalEffect {
    told_of(super::ingress_step::handed_on(Some(verb.is_mutating())))
}

/// How far the write of a call of `path` may be, once its handler had the request. A call that can change something may
/// have been handed on by then.
pub(crate) fn write_of(path: &str) -> WriteState {
    super::ingress_step::handed_on(Verb::from_path(path).map(Verb::is_mutating))
}

fn after_handoff_reason(refusal: Option<Refusal>, anomaly: Option<&Anomaly>, code: Code) -> Reason {
    match status_step::after_handoff_reason_source(refusal.is_some(), anomaly.is_some()) {
        status_step::ReasonSource::FromRefusal => refusal.and_then(|r| r.reason).unwrap_or(Reason::Internal(Empty {})),
        status_step::ReasonSource::FromAnomaly => anomaly.map_or(Reason::Internal(Empty {}), reason_for_anomaly),
        status_step::ReasonSource::FromCode => reason_for_code(code),
    }
}

/// Re-evaluate a status's `Effect` for errors raised after handing off to a verb's backend. Only the error of the backend can
/// say that a write was not applied, and it cannot take back a refusal that leaves the write open.
pub fn status_after_handoff(verb: Verb, error: Status) -> Status {
    if !status_step::status_after_handoff_rechecks(verb.is_mutating()) {
        return status_from_external(error, RefusalEffect::NotApplied);
    }
    let refusal = decode_status_refusal(&error);
    let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error);
    let left_open = refusal.as_ref().is_some_and(|refusal| refusal.effect() == Effect::MayHaveApplied);
    let reason = after_handoff_reason(refusal, anomaly.as_ref(), error.code());
    let effect = if status_step::after_handoff_uses_anomaly(anomaly.is_some(), left_open) && let Some(anomaly) = anomaly {
        effect_behind(verb, &reason, true, anomaly.prior_use_unknown())
    } else {
        effect_for(verb, &reason, true)
    };
    status_with_metadata(error.code(), error.message().to_owned(), Refusal::new(reason, effect), error.metadata().clone())
}

fn reason_for_group(group: status_step::GrpcReasonGroup) -> Reason {
    match group {
        status_step::GrpcReasonGroup::Unauthorized => Reason::Unauthorized(Default::default()),
        status_step::GrpcReasonGroup::Forbidden => Reason::Forbidden(Empty {}),
        status_step::GrpcReasonGroup::InvalidRequest => Reason::InvalidRequest(Default::default()),
        status_step::GrpcReasonGroup::Unsupported => Reason::Unsupported(Unsupported { feature: "adapter.command".into() }),
        status_step::GrpcReasonGroup::ResourceExhausted => busy_refusal(BusyKind::ResourceExhausted, Kind::Busy(BusyKind::ResourceExhausted).name()),
        status_step::GrpcReasonGroup::Unavailable => Reason::Unavailable(Empty {}),
        status_step::GrpcReasonGroup::Cancelled => Reason::Cancelled(Empty {}),
        status_step::GrpcReasonGroup::Internal => Reason::Internal(Empty {}),
    }
}

fn reason_for_code(code: Code) -> Reason {
    match code {
        Code::ResourceExhausted => busy_refusal(BusyKind::ResourceExhausted, Kind::Busy(BusyKind::ResourceExhausted).name()),
        other => reason_for_group(status_step::grpc_code_reason_group(other as i32)),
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
    let cert = page.evidence.as_ref().and_then(|evidence| evidence.certificate.as_ref());
    let opening = match status_step::observe_page_opening_kind(cert.is_some(), page.cut.is_some()) {
        status_step::PageOpeningKind::FromCertificate => match cert {
            Some(certificate) => Some(edep::Opening::of(certificate).map_err(normalize)?),
            None => None,
        },
        status_step::PageOpeningKind::SingleLog => Some(edep::Opening::SingleLog),
        status_step::PageOpeningKind::None => None,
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
