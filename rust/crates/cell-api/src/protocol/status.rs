//! The total typed outcome model for `rtdb.data.v1.Refusal` and pre-acceptance `tonic::Status`.
//!
//! Every `Refusal` constructed in `adapter-server` flows through the constructors here, which require a
//! non-unspecified [`RefusalEffect`] so `EFFECT_UNSPECIFIED` is structurally impossible to emit.
//! Every `tonic::Status` constructed in `adapter-server` flows through [`status_with_metadata`], carrying
//! an encoded `Refusal` in its binary details.

use std::collections::BTreeMap;

use bytes::Bytes;
use prost::Message;
use rtdb_value::error::{Anomaly, AnomalyCategory};
use tonic::{Code, Status, metadata::MetadataMap};

use crate::protocol::{
    Verb, anomaly_refusal,
    proto::{
        Cut, Empty, Refusal,
        refusal::{
            Effect, Gone, GoneCause, LimitExceeded, LimitKind, OverloadDimension, Overloaded,
            Reason, Unsupported,
        },
    },
};

/// Whether a refused adapter operation may have mutated durable state.
///
/// Cannot represent `EFFECT_UNSPECIFIED`, making unspecified wire refusals unconstructible.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefusalEffect {
    NotApplied,
    MayHaveApplied,
}

impl From<RefusalEffect> for Effect {
    fn from(effect: RefusalEffect) -> Self {
        match effect {
            RefusalEffect::NotApplied => Self::NotApplied,
            RefusalEffect::MayHaveApplied => Self::MayHaveApplied,
        }
    }
}

impl Refusal {
    /// Construct a wire refusal with an explicit non-unspecified effect.
    pub fn new(reason: Reason, effect: RefusalEffect) -> Self {
        Self {
            reason: Some(reason),
            recorded_cut: None,
            effect: Effect::from(effect).into(),
        }
    }

    /// Construct a durably recorded Submit refusal (DEFINITE: no mutation applied).
    pub fn recorded(cut: Cut, reason: Reason) -> Self {
        Self {
            reason: Some(reason),
            recorded_cut: Some(cut),
            effect: Effect::NotApplied.into(),
        }
    }

    /// Construct a wire refusal whose effect is derived from the verb, reason, and whether
    /// execution had already handed off to a mutating backend.
    pub fn for_verb(verb: Verb, reason: Reason, after_handoff: bool) -> Self {
        let effect = effect_for(verb, &reason, after_handoff);
        Self::new(reason, effect)
    }
}

/// Derive the refusal effect from the reason, the verb, and whether execution had handed off
/// to the backend.
///
/// Read-only verbs and any refusal before hand-off are always [`RefusalEffect::NotApplied`].
/// After hand-off on a mutating verb, definite refusals are [`RefusalEffect::NotApplied`] and
/// unknown-outcome refusals are [`RefusalEffect::MayHaveApplied`].
pub fn effect_for(verb: Verb, reason: &Reason, after_handoff: bool) -> RefusalEffect {
    if !after_handoff || !verb.is_mutating() {
        return RefusalEffect::NotApplied;
    }
    match reason {
        Reason::Unavailable(_)
        | Reason::SealUnavailable(_)
        | Reason::RetryUnverifiable(_)
        | Reason::KeyExpired(_)
        | Reason::Cancelled(_)
        | Reason::Internal(_) => RefusalEffect::MayHaveApplied,

        Reason::BasisRetired(_)
        | Reason::CursorExpired(_)
        | Reason::LogRegressed(_)
        | Reason::BackupErased(_)
        | Reason::Fenced(_)
        | Reason::NotAfterPredecessor(_)
        | Reason::LeadsTooFar(_)
        | Reason::AssertFailed(_)
        | Reason::KeyConflict(_)
        | Reason::Unauthorized(_)
        | Reason::HistoryTruncated(_)
        | Reason::Unindexed(_)
        | Reason::CounterBound(_)
        | Reason::Withheld(_)
        | Reason::IncompleteHistory(_)
        | Reason::ClockExhausted(_)
        | Reason::BasisAfterPredecessor(_)
        | Reason::CounterType(_)
        | Reason::EpochExhausted(_)
        | Reason::Overloaded(_)
        | Reason::Gone(_)
        | Reason::NotWriter(_)
        | Reason::Redirect(_)
        | Reason::NotResident(_)
        | Reason::OutOfWindow(_)
        | Reason::UnknownTable(_)
        | Reason::NotErasable(_)
        | Reason::InvalidPredicate(_)
        | Reason::Forbidden(_)
        | Reason::Unsupported(_)
        | Reason::HoldConflict(_)
        | Reason::NameTaken(_)
        | Reason::NoDecision(_)
        | Reason::HeadMoved(_)
        | Reason::NotForkedAt(_)
        | Reason::Terminal(_)
        | Reason::Suspended(_)
        | Reason::WriterQuarantined(_)
        | Reason::WriterEpochStale(_)
        | Reason::CutRetired(_)
        | Reason::CutUnsealable(_)
        | Reason::Undone(_)
        | Reason::OutsideWindow(_)
        | Reason::ForkNeverAdmitted(_)
        | Reason::SplitChildRejected(_)
        | Reason::AppendEnvelopeExceeded(_)
        | Reason::ForkAttachSelected(_)
        | Reason::ForkDiscardSelected(_)
        | Reason::PoolHeadReplayHistoryLoss(_)
        | Reason::LimitExceeded(_)
        | Reason::InvalidMutation(_)
        | Reason::IncompatibleDefinition(_)
        | Reason::LedgerClass(_)
        | Reason::InvalidRequest(_) => RefusalEffect::NotApplied,
    }
}

/// The gRPC status code corresponding to a typed refusal reason.
pub fn status_code(reason: &Reason) -> Code {
    match reason {
        Reason::Unauthorized(_) => Code::Unauthenticated,
        Reason::Forbidden(_) | Reason::LedgerClass(_) => Code::PermissionDenied,
        Reason::InvalidRequest(_)
        | Reason::InvalidPredicate(_)
        | Reason::OutOfWindow(_)
        | Reason::AppendEnvelopeExceeded(_)
        | Reason::LimitExceeded(_) => Code::InvalidArgument,
        Reason::Unsupported(_) => Code::Unimplemented,
        Reason::Overloaded(_) => Code::ResourceExhausted,
        Reason::Gone(_)
        | Reason::UnknownTable(_)
        | Reason::CutRetired(_)
        | Reason::CutUnsealable(_) => Code::NotFound,
        Reason::Cancelled(_) => Code::Cancelled,
        Reason::Internal(_) => Code::Internal,
        Reason::Unavailable(_)
        | Reason::SealUnavailable(_)
        | Reason::NotWriter(_)
        | Reason::Redirect(_)
        | Reason::NotResident(_)
        | Reason::IncompleteHistory(_)
        | Reason::Unindexed(_) => Code::Unavailable,
        Reason::Fenced(_)
        | Reason::WriterEpochStale(_)
        | Reason::Suspended(_)
        | Reason::Terminal(_)
        | Reason::HeadMoved(_)
        | Reason::KeyConflict(_)
        | Reason::KeyExpired(_)
        | Reason::HoldConflict(_)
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
        | Reason::PoolHeadReplayHistoryLoss(_)
        | Reason::Undone(_)
        | Reason::InvalidMutation(_)
        | Reason::IncompatibleDefinition(_)
        | Reason::OutsideWindow(_) => Code::FailedPrecondition,
    }
}

/// Build a `tonic::Status` carrying `refusal` encoded in its binary status details.
pub fn status_from_refusal(refusal: Refusal, message: impl Into<String>) -> Status {
    let code = refusal.reason.as_ref().map_or(Code::Internal, status_code);
    status_with_metadata(code, message, refusal, MetadataMap::new())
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
    let refusal = Refusal::decode(status.details()).ok()?;
    (refusal.reason.is_some() && refusal.effect() != Effect::Unspecified).then_some(refusal)
}

/// Map an [`Anomaly`] to its typed refusal reason without losing structured anomaly fields.
pub fn reason_for_anomaly(error: &Anomaly) -> Reason {
    if let Some(reason) = anomaly_refusal(error) {
        return reason;
    }
    match error.category() {
        AnomalyCategory::Incorrect | AnomalyCategory::Conflict => Reason::InvalidRequest(Empty {}),
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::NotFound => Reason::Gone(Gone {
            cause: GoneCause::Unspecified.into(),
            rescope: None,
            current_scope: None,
        }),
        AnomalyCategory::Busy => Reason::Overloaded(Overloaded {
            dimension: OverloadDimension::Connections.into(),
        }),
        AnomalyCategory::Unsupported => Reason::Unsupported(Unsupported {
            feature: error.code.clone(),
        }),
        AnomalyCategory::Unavailable => Reason::Unavailable(Empty {}),
        AnomalyCategory::Interrupted => Reason::Cancelled(Empty {}),
        AnomalyCategory::Fault => Reason::Internal(Empty {}),
    }
}

/// Convert an [`Anomaly`] into a `tonic::Status` preserving its gRPC code, message, and
/// `xtdb-anomaly-bin` metadata while attaching the encoded typed [`Refusal`] in status details.
pub fn status_from_anomaly(error: Anomaly, effect: RefusalEffect) -> Status {
    let reason = reason_for_anomaly(&error);
    let base = rtdb_native_api::flight::error::status(error);
    status_with_metadata(
        base.code(),
        base.message().to_owned(),
        Refusal::new(reason, effect),
        base.metadata().clone(),
    )
}

/// Ensure an externally constructed `tonic::Status` (from Flight admission, auth, wire helpers,
/// or peer transport) carries an encoded typed [`Refusal`] in its details.
///
/// If `error` already carries a valid encoded `Refusal`, it is returned unchanged.
pub fn status_from_external(error: Status, effect: RefusalEffect) -> Status {
    if decode_status_refusal(&error).is_some() {
        return error;
    }
    let reason = anomaly_from_metadata(error.metadata())
        .map(|anomaly| reason_for_anomaly(&anomaly))
        .unwrap_or_else(|| reason_for_code(error.code()));
    status_with_metadata(
        error.code(),
        error.message().to_owned(),
        Refusal::new(reason, effect),
        error.metadata().clone(),
    )
}

/// Re-evaluate a status's `Effect` for errors raised after handing off to a verb's backend.
pub(crate) fn status_after_handoff(verb: Verb, error: Status) -> Status {
    if !verb.is_mutating() {
        return status_from_external(error, RefusalEffect::NotApplied);
    }
    let refusal = decode_status_refusal(&error).unwrap_or_else(|| {
        let reason = anomaly_from_metadata(error.metadata())
            .map(|anomaly| reason_for_anomaly(&anomaly))
            .unwrap_or_else(|| reason_for_code(error.code()));
        Refusal::for_verb(verb, reason, true)
    });
    let reason = refusal.reason.unwrap_or(Reason::Internal(Empty {}));
    let updated = Refusal::for_verb(verb, reason, true);
    status_with_metadata(
        error.code(),
        error.message().to_owned(),
        updated,
        error.metadata().clone(),
    )
}

fn reason_for_code(code: Code) -> Reason {
    match code {
        Code::Unauthenticated => Reason::Unauthorized(Empty {}),
        Code::PermissionDenied => Reason::Forbidden(Empty {}),
        Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange | Code::AlreadyExists => {
            Reason::InvalidRequest(Empty {})
        }
        Code::Unimplemented => Reason::Unsupported(Unsupported {
            feature: "adapter.command".into(),
        }),
        Code::ResourceExhausted => Reason::Overloaded(Overloaded {
            dimension: OverloadDimension::Connections.into(),
        }),
        Code::NotFound => Reason::Gone(Gone {
            cause: GoneCause::Unspecified.into(),
            rescope: None,
            current_scope: None,
        }),
        Code::Unavailable | Code::DeadlineExceeded | Code::Aborted => Reason::Unavailable(Empty {}),
        Code::Cancelled => Reason::Cancelled(Empty {}),
        Code::Ok | Code::Internal | Code::DataLoss | Code::Unknown => Reason::Internal(Empty {}),
    }
}

fn anomaly_from_metadata(metadata: &MetadataMap) -> Option<Anomaly> {
    let bytes = metadata.get_bin("xtdb-anomaly-bin")?.to_bytes().ok()?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    let object = value.as_object()?;
    let category: AnomalyCategory = serde_json::from_value(object.get("category")?.clone()).ok()?;
    let code = object
        .get("code")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let message = object
        .get("message")
        .and_then(|value| value.as_str())
        .map(str::to_owned);
    let mut anomaly = Anomaly::new_nullable(category, code, message);
    if let Some(data) = object.get("data").and_then(|value| value.as_object()) {
        let context: BTreeMap<String, serde_json::Value> = data
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        anomaly.context = context;
    }
    Some(anomaly)
}

pub(crate) fn invalid_request_status(message: impl Into<String>) -> Status {
    status_from_refusal(
        Refusal::new(Reason::InvalidRequest(Empty {}), RefusalEffect::NotApplied),
        message,
    )
}

pub(crate) fn limit_exceeded_status(
    kind: LimitKind,
    limit: Option<u64>,
    message: impl Into<String>,
) -> Status {
    status_from_refusal(
        Refusal::new(
            Reason::LimitExceeded(LimitExceeded {
                kind: kind.into(),
                limit,
            }),
            RefusalEffect::NotApplied,
        ),
        message,
    )
}

pub(crate) fn unsupported_status(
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

pub(crate) fn unauthorized_status(message: impl Into<String>) -> Status {
    status_from_refusal(
        Refusal::new(Reason::Unauthorized(Empty {}), RefusalEffect::NotApplied),
        message,
    )
}

pub(crate) fn forbidden_status(message: impl Into<String>) -> Status {
    status_from_refusal(
        Refusal::new(Reason::Forbidden(Empty {}), RefusalEffect::NotApplied),
        message,
    )
}

pub(crate) fn unavailable_status(message: impl Into<String>, effect: RefusalEffect) -> Status {
    status_from_refusal(Refusal::new(Reason::Unavailable(Empty {}), effect), message)
}

pub(crate) fn cancelled_status(effect: RefusalEffect) -> Status {
    status_from_refusal(
        Refusal::new(Reason::Cancelled(Empty {}), effect),
        "Flight call cancelled",
    )
}

pub(crate) fn internal_status(message: impl Into<String>, effect: RefusalEffect) -> Status {
    status_from_refusal(Refusal::new(Reason::Internal(Empty {}), effect), message)
}

#[cfg(test)]
mod tests;
