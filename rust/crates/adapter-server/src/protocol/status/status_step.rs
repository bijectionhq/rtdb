//! Pure Verus-verified refusal-effect, status normalization, gRPC code mapping, and read-edep
//! merging decisions for `adapter-server/src/protocol/status.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RefusalSite {
    Lifecycle,
    SectionCursor,
    Subscription,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RequestFailure<M> {
    Missing(M),
    Internal,
    Forbidden,
    InvalidPredicate,
    Incorrect,
    Other,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReasonSource {
    FromRefusal,
    FromAnomaly,
    FromCode,
}

/// Opening selection for `observe_read_edep`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageOpeningKind {
    FromCertificate,
    SingleLog,
    None,
}

/// Reason family derived from a bare gRPC status code number (0..=16).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// Joins an optional local dependency cover with an optional relayed dependency cover (monotone max).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (local.is_none() && relayed.is_none()),
        local matches Some(a) ==> (out matches Some(m) && m >= a),
        relayed matches Some(b) ==> (out matches Some(m) && m >= b),
        out == local || out == relayed,
))]
pub fn relayed_cover_max(local: Option<u64>, relayed: Option<u64>) -> Option<u64> {
    match (local, relayed) {
        (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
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

/// Updates the `placed` flag when admitting a registry-owner relayed read observation.
#[cfg_attr(verus_keep_ghost, verus_spec(placed =>
    ensures
        placed == (local_placed || has_relayed),
))]
pub fn relayed_owner_placed_next(local_placed: bool, has_relayed: bool) -> bool {
    local_placed || has_relayed
}

/// Classifies how `observe_read_edep` chooses the opening from certificate and cut presence.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        kind is FromCertificate <==> has_certificate,
        kind is SingleLog <==> (!has_certificate && has_cut),
        kind is None <==> (!has_certificate && !has_cut),
))]
pub fn observe_page_opening_kind(has_certificate: bool, has_cut: bool) -> PageOpeningKind {
    if has_certificate {
        PageOpeningKind::FromCertificate
    } else if has_cut {
        PageOpeningKind::SingleLog
    } else {
        PageOpeningKind::None
    }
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

/// Whether `feed_status` / `feed_open_status` must preserve or upgrade an unsettled write effect.
#[cfg_attr(verus_keep_ghost, verus_spec(rewrite =>
    ensures
        rewrite == may_have_applied,
))]
pub fn feed_status_rewrites_unsettled(may_have_applied: bool) -> bool {
    may_have_applied
}

/// Whether `ends_submit_session` fails closed when a refusal carries no reason.
#[cfg_attr(verus_keep_ghost, verus_spec(ends =>
    ensures
        ends == !has_reason,
))]
pub fn ends_submit_missing_reason(has_reason: bool) -> bool {
    !has_reason
}
