//! Pure Flight SQL admission, response-cookie, status-change, action-stream, and query-ticket
//! sizing state machines carved from `flight_sql::service`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/flight-sql` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Cookie and bearer header mutations emitted on a Flight SQL response.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ResponseCookieAction {
    ClearCookie,
    SetCookieOnly,
    SetCookieAndBearer,
    None,
}

/// Next step of an action reply stream that terminates at the first refusal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ActionStreamStep {
    Stop,
    YieldContinue,
    YieldThenStop,
}

/// gRPC error status class for an expired/unknown/closed session token.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SessionErrorKind {
    Unauthenticated,
    NotFound,
}

/// Saturates a `u64` active-call count into `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(count =>
    ensures
        (inside as int <= usize::MAX as int) ==> (count as int == inside as int),
        (inside as int > usize::MAX as int) ==> (count == usize::MAX),
))]
pub(crate) fn active_calls_count_clamped(inside: u64) -> usize {
    if inside <= (usize::MAX as u64) {
        inside as usize
    } else {
        usize::MAX
    }
}

/// Decides which session cookie / bearer authorization headers `Call::response` attaches.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (session_closed && !minted) ==> (action is ClearCookie),
        (session_closed && minted) ==> (action is None),
        (!session_closed && minted && has_mac) ==> (action is SetCookieAndBearer),
        (!session_closed && minted && !has_mac) ==> (action is SetCookieOnly),
        (!session_closed && !minted) ==> (action is None),
))]
pub(crate) fn response_cookie_action(
    session_closed: bool,
    minted: bool,
    has_mac: bool,
) -> ResponseCookieAction {
    if session_closed {
        if !minted {
            ResponseCookieAction::ClearCookie
        } else {
            ResponseCookieAction::None
        }
    } else if minted {
        if has_mac {
            ResponseCookieAction::SetCookieAndBearer
        } else {
            ResponseCookieAction::SetCookieOnly
        }
    } else {
        ResponseCookieAction::None
    }
}

/// Whether any of the three published registry counts changed since the last `ServerStatus` snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(changed =>
    ensures
        changed == (old_sessions != new_sessions || old_txs != new_txs || old_prepared != new_prepared),
))]
pub(crate) fn status_counts_changed(
    old_sessions: usize,
    old_txs: usize,
    old_prepared: usize,
    new_sessions: usize,
    new_txs: usize,
    new_prepared: usize,
) -> bool {
    old_sessions != new_sessions || old_txs != new_txs || old_prepared != new_prepared
}

/// Whether the Flight SQL service runs in stateless analytical reader mode.
#[cfg_attr(verus_keep_ghost, verus_spec(stateless =>
    ensures
        stateless == (transport_stateless || node_stateless),
))]
pub(crate) fn is_stateless_analytical_effective(
    transport_stateless: bool,
    node_stateless: bool,
) -> bool {
    transport_stateless || node_stateless
}

/// Whether a capability chain header conflicts with an existing session cookie, bearer, or forwarded peer.
#[cfg_attr(verus_keep_ghost, verus_spec(conflict =>
    ensures
        conflict == (has_chain && (has_cookie || has_bearer || has_forwarded_peer)),
))]
pub(crate) fn admit_chain_conflicts(
    has_chain: bool,
    has_cookie: bool,
    has_bearer: bool,
    has_forwarded_peer: bool,
) -> bool {
    has_chain && (has_cookie || has_bearer || has_forwarded_peer)
}

/// Whether a closed session refuses the incoming call (only `CloseSession` routes are still admitted).
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (session_closed && !is_session_close_route),
))]
pub(crate) fn existing_session_closed_refused(
    session_closed: bool,
    is_session_close_route: bool,
) -> bool {
    session_closed && !is_session_close_route
}

/// Whether a revalidation failure retires the session (transient errors that leave auth unjudged do not).
#[cfg_attr(verus_keep_ghost, verus_spec(retire =>
    ensures
        retire == !leaves_unjudged,
))]
pub(crate) fn session_retire_on_revalidate_error(leaves_unjudged: bool) -> bool {
    !leaves_unjudged
}

/// Whether a new session should be placed through the stateless analytical port.
#[cfg_attr(verus_keep_ghost, verus_spec(stateless =>
    ensures
        stateless == (is_stateless_analytical && !has_verified_attachment && catalog_missing && has_stateless_port),
))]
pub(crate) fn stateless_placement_eligible(
    is_stateless_analytical: bool,
    has_verified_attachment: bool,
    catalog_missing: bool,
    has_stateless_port: bool,
) -> bool {
    is_stateless_analytical && !has_verified_attachment && catalog_missing && has_stateless_port
}

/// Computes `1024 + name_len` bytes reserved for a newly created Flight session without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == 1024 + name_len as int,
        out is None ==> 1024 + name_len as int > usize::MAX as int,
))]
pub(crate) fn session_memory_capacity(name_len: usize) -> Option<usize> {
    1024usize.checked_add(name_len)
}

/// Whether a Flight call carries routed delivery (isolated watch forward or gateway forward header).
#[cfg_attr(verus_keep_ghost, verus_spec(routed =>
    ensures
        routed == (is_isolated_watch || is_forward),
))]
pub(crate) fn routed_delivery_enabled(is_isolated_watch: bool, is_forward: bool) -> bool {
    is_isolated_watch || is_forward
}

/// Advances the action-reply unfold state machine so the stream stops immediately after the first error.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        (stopped || !has_next) ==> (step is Stop),
        (!stopped && has_next && next_is_err) ==> (step is YieldThenStop),
        (!stopped && has_next && !next_is_err) ==> (step is YieldContinue),
))]
pub(crate) fn action_stream_step(
    stopped: bool,
    has_next: bool,
    next_is_err: bool,
) -> ActionStreamStep {
    if stopped || !has_next {
        ActionStreamStep::Stop
    } else if next_is_err {
        ActionStreamStep::YieldThenStop
    } else {
        ActionStreamStep::YieldContinue
    }
}

/// Classifies the gRPC status code for a session lookup failure (bearer -> Unauthenticated, cookie -> NotFound).
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        has_bearer ==> (kind is Unauthenticated),
        !has_bearer ==> (kind is NotFound),
))]
pub(crate) fn session_error_kind(has_bearer: bool) -> SessionErrorKind {
    if has_bearer {
        SessionErrorKind::Unauthenticated
    } else {
        SessionErrorKind::NotFound
    }
}

/// Computes the protobuf field-2 value byte bound for `TicketStatementQuery` (`0` when `value_len == 0`,
/// else `key_len + delimiter_len + value_len` checked without overflow).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        value_len == 0 ==> (out matches Some(b) && b == 0usize),
        value_len > 0 ==> (out matches Some(b) ==> (b as int == key_len as int + delimiter_len as int + value_len as int)),
        (value_len > 0 && out is None) ==> (key_len as int + delimiter_len as int + value_len as int > usize::MAX as int),
))]
pub(crate) fn query_ticket_value_bound(
    value_len: usize,
    key_len: usize,
    delimiter_len: usize,
) -> Option<usize> {
    if value_len == 0 {
        return Some(0);
    }
    let prefix = match key_len.checked_add(delimiter_len) {
        Some(v) => v,
        None => return None,
    };
    prefix.checked_add(value_len)
}

/// Computes `(envelope_bound, charge_bytes)` where `envelope_bound = type_len + value_bound` and
/// `charge_bytes = envelope_bound + 128` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((bound, charge)) ==> (
            bound as int == type_len as int + value_bound as int
            && charge as int == bound as int + 128
        ),
        out is None ==> (type_len as int + value_bound as int + 128 > usize::MAX as int),
))]
pub(crate) fn query_ticket_charge_bytes(
    type_len: usize,
    value_bound: usize,
) -> Option<(usize, usize)> {
    let bound = match type_len.checked_add(value_bound) {
        Some(v) => v,
        None => return None,
    };
    let charge = match bound.checked_add(128) {
        Some(v) => v,
        None => return None,
    };
    Some((bound, charge))
}

/// Whether a statement query/schema request on a stateless placement must be refused as read-only
/// because it carries a transaction handle.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (is_stateless_placement && has_transaction_id),
))]
pub(crate) fn stateless_tx_refused(
    is_stateless_placement: bool,
    has_transaction_id: bool,
) -> bool {
    is_stateless_placement && has_transaction_id
}
