//! Refusal effects, status normalization and gRPC code mapping.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalSite {
    Lifecycle,
    SectionCursor,
    Subscription,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum RequestFailure<M> {
    Missing(M),
    Internal,
    Forbidden,
    InvalidPredicate,
    Incorrect,
    Other,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum RefusalRoute<M> {
    StaleCursor,
    Internal,
    Forbidden,
    InvalidRequestOnly,
    NamedOrAbsent(M),
    NamedOrForbidden,
    NamedOrInvalid,
    NamedOrUnavailable,
}

/// A section token can lose its key.
/// A subscription discloses no authority detail and only the invalid-request arm of an incorrect request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is StaleCursor <==> site is SectionCursor && failure is InvalidPredicate,
        out is Internal <==> site is Subscription && failure is Internal,
        out is Forbidden <==> site is Subscription && failure is Forbidden,
        out is InvalidRequestOnly <==> site is Subscription && (failure is Incorrect || failure is InvalidPredicate),
        out is NamedOrForbidden <==> !(site is Subscription) && failure is Forbidden,
        out is NamedOrInvalid <==> (!(site is Subscription) && failure is Incorrect)
            || (site is Lifecycle && failure is InvalidPredicate),
        out is NamedOrAbsent <==> !(site is Subscription) && failure is Missing,
        out matches RefusalRoute::NamedOrAbsent(missing) ==> failure == RequestFailure::Missing(missing),
        out is NamedOrUnavailable <==> failure is Other || (site is Subscription && failure is Missing)
            || (!(site is Subscription) && failure is Internal),
))]
pub fn refusal_route<M>(site: RefusalSite, failure: RequestFailure<M>) -> RefusalRoute<M> {
    match (site, failure) {
        (RefusalSite::SectionCursor, RequestFailure::InvalidPredicate) => RefusalRoute::StaleCursor,
        (RefusalSite::Subscription, RequestFailure::Internal) => RefusalRoute::Internal,
        (RefusalSite::Subscription, RequestFailure::Forbidden) => RefusalRoute::Forbidden,
        (RefusalSite::Subscription, RequestFailure::Incorrect | RequestFailure::InvalidPredicate) => RefusalRoute::InvalidRequestOnly,
        (RefusalSite::Subscription, RequestFailure::Missing(_)) => RefusalRoute::NamedOrUnavailable,
        (_, RequestFailure::Missing(missing)) => RefusalRoute::NamedOrAbsent(missing),
        (_, RequestFailure::Forbidden) => RefusalRoute::NamedOrForbidden,
        (_, RequestFailure::Incorrect | RequestFailure::InvalidPredicate) => RefusalRoute::NamedOrInvalid,
        (_, RequestFailure::Internal | RequestFailure::Other) => RefusalRoute::NamedOrUnavailable,
    }
}

/// Only an unrecorded refusal with unknown effect takes its append bit from this exchange.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded || !uncertain ==> out == prior,
        !recorded && uncertain ==> out == exchange,
))]
pub fn exchange_append(recorded: bool, uncertain: bool, prior: bool, exchange: bool) -> bool {
    if !recorded && uncertain { exchange } else { prior }
}

/// Source of the refusal reason during `status_after_handoff`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReasonSource {
    FromRefusal,
    FromAnomaly,
    FromCode,
}

/// Reason family derived from a bare gRPC status code number (0..=16).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrpcReasonGroup {
    Unauthorized,
    Forbidden,
    InvalidRequest,
    Unsupported,
    ResourceExhausted,
    Unavailable,
    Cancelled,
    Internal,
}

/// Whether `Refusal::for_verb` marks `appended_nothing`.
#[cfg_attr(verus_keep_ghost, verus_spec(unappended =>
    ensures
        unappended == (!after_handoff && is_repeatable),
))]
pub fn verb_appended_nothing(after_handoff: bool, is_repeatable: bool) -> bool {
    !after_handoff && is_repeatable
}

/// Whether a decoded wire `Refusal` in gRPC details is well-formed and carries a specified effect.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (!details_empty && has_reason && !effect_unspecified),
))]
pub fn decode_refusal_valid(
    details_empty: bool,
    has_reason: bool,
    effect_unspecified: bool,
) -> bool {
    !details_empty && has_reason && !effect_unspecified
}

/// Whether a pre-handoff status is marked as unappended-write (`MayHaveApplied` + `appended_nothing`).
#[cfg_attr(verus_keep_ghost, verus_spec(unappended =>
    ensures
        unappended == is_repeatable,
))]
pub fn status_before_handoff_is_unappended(is_repeatable: bool) -> bool {
    is_repeatable
}

/// A handler cannot settle an order. Other mutating verbs need a typed refusal to speak for them.
#[cfg_attr(verus_keep_ghost, verus_spec(unsettled =>
    ensures
        !unsettled <==> !is_order && (!mutating || told),
))]
pub fn handler_unsettled(is_order: bool, mutating: bool, told: bool) -> bool {
    is_order || (mutating && !told)
}

/// Whether `status_after_handoff` re-evaluates refusal effect for a mutating verb.
#[cfg_attr(verus_keep_ghost, verus_spec(rechecks =>
    ensures
        rechecks == is_mutating,
))]
pub fn status_after_handoff_rechecks(is_mutating: bool) -> bool {
    is_mutating
}

/// Whether `status_after_handoff` derives the post-handoff effect from the decoded anomaly.
#[cfg_attr(verus_keep_ghost, verus_spec(use_anom =>
    ensures
        use_anom == (has_anomaly && !left_open),
))]
pub fn after_handoff_uses_anomaly(has_anomaly: bool, left_open: bool) -> bool {
    has_anomaly && !left_open
}

/// Selects where `status_after_handoff` obtains the refusal reason.
#[cfg_attr(verus_keep_ghost, verus_spec(src =>
    ensures
        src is FromRefusal <==> has_refusal,
        src is FromAnomaly <==> (!has_refusal && has_anomaly),
        src is FromCode <==> (!has_refusal && !has_anomaly),
))]
pub fn after_handoff_reason_source(has_refusal: bool, has_anomaly: bool) -> ReasonSource {
    if has_refusal {
        ReasonSource::FromRefusal
    } else if has_anomaly {
        ReasonSource::FromAnomaly
    } else {
        ReasonSource::FromCode
    }
}

/// Updates the `placed` flag when admitting top-level relayed read evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(placed =>
    ensures
        placed == (local_placed || is_critical_placed),
))]
pub fn relayed_placed_next(local_placed: bool, is_critical_placed: bool) -> bool {
    local_placed || is_critical_placed
}

/// Maps a standard gRPC status code integer (matching `tonic::Code as i32`) to its fallback reason group.
#[cfg_attr(verus_keep_ghost, verus_spec(group =>
    ensures
        group is Unauthorized <==> code_num == 16i32,
        group is Forbidden <==> code_num == 7i32,
        group is InvalidRequest <==> (code_num == 3i32 || code_num == 5i32 || code_num == 6i32 || code_num == 9i32 || code_num == 11i32),
        group is Unsupported <==> code_num == 12i32,
        group is ResourceExhausted <==> code_num == 8i32,
        group is Unavailable <==> (code_num == 4i32 || code_num == 10i32 || code_num == 14i32),
        group is Cancelled <==> code_num == 1i32,
        group is Internal <==> (
            code_num != 16i32 && code_num != 7i32
            && code_num != 3i32 && code_num != 5i32 && code_num != 6i32 && code_num != 9i32 && code_num != 11i32
            && code_num != 12i32 && code_num != 8i32
            && code_num != 4i32 && code_num != 10i32 && code_num != 14i32
            && code_num != 1i32
        ),
))]
pub fn grpc_code_reason_group(code_num: i32) -> GrpcReasonGroup {
    match code_num {
        16 => GrpcReasonGroup::Unauthorized,
        7 => GrpcReasonGroup::Forbidden,
        3 | 5 | 6 | 9 | 11 => GrpcReasonGroup::InvalidRequest,
        12 => GrpcReasonGroup::Unsupported,
        8 => GrpcReasonGroup::ResourceExhausted,
        4 | 10 | 14 => GrpcReasonGroup::Unavailable,
        1 => GrpcReasonGroup::Cancelled,
        _ => GrpcReasonGroup::Internal,
    }
}

/// Whether `ends_submit_session` fails closed when a refusal carries no reason.
#[cfg_attr(verus_keep_ghost, verus_spec(ends =>
    ensures
        ends == !has_reason,
))]
pub fn ends_submit_missing_reason(has_reason: bool) -> bool {
    !has_reason
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Internal <==> internal && !detailed,
    out is Other <==> !internal || detailed,
))]
pub(super) fn fault_failure<M>(internal: bool, detailed: bool) -> RequestFailure<M> {
    if internal && !detailed { RequestFailure::Internal } else { RequestFailure::Other }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InvalidPredicate <==> predicate,
    out is Incorrect <==> !predicate,
))]
pub(super) fn incorrect_failure<M>(predicate: bool) -> RequestFailure<M> {
    if predicate { RequestFailure::InvalidPredicate } else { RequestFailure::Incorrect }
}

/// Only a named route may publish an arbitrary anomaly detail.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Disclosure<M> {
    Stale,
    Internal,
    Forbidden,
    Redact,
    Named(Fallback<M>),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Fallback<M> { Absent(M), Forbidden, Invalid, Unavailable }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match route {
        RefusalRoute::StaleCursor => out is Stale,
        RefusalRoute::Internal => out is Internal,
        RefusalRoute::Forbidden => out is Forbidden,
        RefusalRoute::InvalidRequestOnly => out is Redact,
        RefusalRoute::NamedOrAbsent(m) => out == Disclosure::Named(Fallback::Absent(m)),
        RefusalRoute::NamedOrForbidden => out == Disclosure::<M>::Named(Fallback::Forbidden),
        RefusalRoute::NamedOrInvalid => out == Disclosure::<M>::Named(Fallback::Invalid),
        RefusalRoute::NamedOrUnavailable => out == Disclosure::<M>::Named(Fallback::Unavailable),
    },
))]
pub(super) fn disclosure<M>(route: RefusalRoute<M>) -> Disclosure<M> {
    match route {
        RefusalRoute::StaleCursor => Disclosure::Stale,
        RefusalRoute::Internal => Disclosure::Internal,
        RefusalRoute::Forbidden => Disclosure::Forbidden,
        RefusalRoute::InvalidRequestOnly => Disclosure::Redact,
        RefusalRoute::NamedOrAbsent(m) => Disclosure::Named(Fallback::Absent(m)),
        RefusalRoute::NamedOrForbidden => Disclosure::Named(Fallback::Forbidden),
        RefusalRoute::NamedOrInvalid => Disclosure::Named(Fallback::Invalid),
        RefusalRoute::NamedOrUnavailable => Disclosure::Named(Fallback::Unavailable),
    }
}

/// A missing detail on an already selected source is internal, never a new choice of source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reason { Some(r) => r, None => internal },
))]
pub(super) fn reason_or_internal<T>(reason: Option<T>, internal: T) -> T {
    match reason { Some(r) => r, None => internal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if left_open { None } else { anomaly },
))]
pub(super) fn handoff_anomaly<T>(anomaly: Option<T>, left_open: bool) -> Option<T> {
    if after_handoff_uses_anomaly(anomaly.is_some(), left_open) { anomaly } else { None }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum BareStatus { Forbidden, Unavailable, Cancelled, Internal }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum StatusBody { Unauthorized, Invalid, Unsupported, Exhausted, Bare(BareStatus) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match group {
        GrpcReasonGroup::Unauthorized => out is Unauthorized,
        GrpcReasonGroup::InvalidRequest => out is Invalid,
        GrpcReasonGroup::Unsupported => out is Unsupported,
        GrpcReasonGroup::ResourceExhausted => out is Exhausted,
        GrpcReasonGroup::Forbidden => out == StatusBody::Bare(BareStatus::Forbidden),
        GrpcReasonGroup::Unavailable => out == StatusBody::Bare(BareStatus::Unavailable),
        GrpcReasonGroup::Cancelled => out == StatusBody::Bare(BareStatus::Cancelled),
        GrpcReasonGroup::Internal => out == StatusBody::Bare(BareStatus::Internal),
    },
))]
pub(super) fn status_body(group: GrpcReasonGroup) -> StatusBody {
    match group {
        GrpcReasonGroup::Unauthorized => StatusBody::Unauthorized,
        GrpcReasonGroup::InvalidRequest => StatusBody::Invalid,
        GrpcReasonGroup::Unsupported => StatusBody::Unsupported,
        GrpcReasonGroup::ResourceExhausted => StatusBody::Exhausted,
        GrpcReasonGroup::Forbidden => StatusBody::Bare(BareStatus::Forbidden),
        GrpcReasonGroup::Unavailable => StatusBody::Bare(BareStatus::Unavailable),
        GrpcReasonGroup::Cancelled => StatusBody::Bare(BareStatus::Cancelled),
        GrpcReasonGroup::Internal => StatusBody::Bare(BareStatus::Internal),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn subscription_redaction_and_open_effects_survive_normalization() {
    let bad = incorrect_failure::<()>(true);
    let route = refusal_route(RefusalSite::Subscription, bad);
    assert!(matches!(disclosure(route), Disclosure::Redact));
    assert!(matches!(fault_failure::<()>(true, true), RequestFailure::Other));
    assert_eq!(handoff_anomaly(Some(7), true), None);
    assert_eq!(handoff_anomaly(Some(7), false), Some(7));
    assert_eq!(reason_or_internal(None, 3), 3);
    assert!(matches!(status_body(GrpcReasonGroup::ResourceExhausted), StatusBody::Exhausted));
}
