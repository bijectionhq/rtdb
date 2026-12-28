//! Pure Verus-verified HTTP status, config bounds, memory reservation, renewal backoff,
//! and device-authorization step decisions for `auth/src/oidc.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/auth` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Minimum configured OIDC proof age in seconds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_PROOF_AGE_SECS: u64 = 1;

/// Maximum configured OIDC proof age in seconds (24 hours).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_PROOF_AGE_SECS: u64 = 86_400;

/// Default device authorization wait interval in seconds (RFC 8628 §3.2).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DEFAULT_DEVICE_INTERVAL_SECS: u64 = 5;

/// Additive backoff step in seconds when the issuer replies `slow_down` (RFC 8628 §3.5).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const SLOW_DOWN_STEP_SECS: u64 = 5;

/// Next step of the device authorization loop after one token-endpoint response.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeviceStepAction {
    Authorized,
    WaitPending,
    SlowDown,
    Failed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sat_add_u64(a: u64, b: u64) -> u64 {
    if a as int + b as int > u64::MAX as int { u64::MAX } else { (a as int + b as int) as u64 }
}

} // verus!

/// Whether an HTTP response body stays within the maximum allowed byte budget.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (body_len <= max_bytes),
))]
pub fn response_within_limit(body_len: usize, max_bytes: usize) -> bool {
    body_len <= max_bytes
}

/// Whether an HTTP status indicates an overloaded or unavailable issuer that judged no credential.
#[cfg_attr(verus_keep_ghost, verus_spec(unavailable =>
    ensures
        unavailable == (status == 429u16 || status >= 500u16),
))]
pub fn issuer_status_unavailable(status: u16) -> bool {
    status == 429 || status >= 500
}

/// Whether an HTTP response carries status 200 OK.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (status == 200u16),
))]
pub fn http_status_ok(status: u16) -> bool {
    status == 200
}

/// Whether OIDC provider client credentials and proof-age bounds are all valid.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (
            !client_id_empty
            && !secret_empty
            && age_nanos >= MIN_PROOF_AGE_SECS as int * 1_000_000_000
            && age_nanos <= MAX_PROOF_AGE_SECS as int * 1_000_000_000
            && !has_empty_accepted
        ),
))]
pub fn config_bounds_valid(
    client_id_empty: bool,
    secret_empty: bool,
    age_nanos: u128,
    has_empty_accepted: bool,
) -> bool {
    !client_id_empty
        && !secret_empty
        && age_nanos >= MIN_PROOF_AGE_SECS as u128 * 1_000_000_000
        && age_nanos <= MAX_PROOF_AGE_SECS as u128 * 1_000_000_000
        && !has_empty_accepted
}

/// A nonempty client list replaces the configured client as the source of admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        empty_list ==> out == configured,
        !empty_list ==> out == listed,
))]
pub fn client_admitted(empty_list: bool, listed: bool, configured: bool) -> bool {
    if empty_list { configured } else { listed }
}

/// Whether an issuer URL has neither a query component nor a fragment component.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!has_query && !has_fragment),
))]
pub fn issuer_url_clean(has_query: bool, has_fragment: bool) -> bool {
    !has_query && !has_fragment
}

/// A JSON value and its backing storage, before counting the children it retains.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> header as int + slots as int * width as int > usize::MAX,
        out matches Some(bytes) ==> bytes as int == header as int + slots as int * width as int,
))]
pub fn json_storage(header: usize, slots: usize, width: usize) -> Option<usize> {
    match slots.checked_mul(width) {
        Some(storage) => header.checked_add(storage),
        None => None,
    }
}

/// Each child adds its whole subtree and the capacity of its key, zero for an array.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> held as int + key as int + child as int > usize::MAX,
        out matches Some(bytes) ==> bytes as int == held as int + key as int + child as int,
))]
pub fn json_member(held: usize, key: usize, child: usize) -> Option<usize> {
    match held.checked_add(key) {
        Some(named) => named.checked_add(child),
        None => None,
    }
}

/// Checked byte size reserved for a parsed `Token` (access + optional refresh + struct header).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (access_len as int + refresh_len as int + struct_size as int > usize::MAX as int),
        out matches Some(n) ==> (n as int == access_len as int + refresh_len as int + struct_size as int),
))]
pub fn token_memory_bytes(access_len: usize, refresh_len: usize, struct_size: usize) -> Option<usize> {
    match access_len.checked_add(refresh_len) {
        Some(strings) => strings.checked_add(struct_size),
        None => None,
    }
}

/// Checked byte size reserved for a `ClientCredentials` refresh grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (id_len as int + secret_len as int + struct_size as int > usize::MAX as int),
        out matches Some(n) ==> (n as int == id_len as int + secret_len as int + struct_size as int),
))]
pub fn client_credentials_bytes(id_len: usize, secret_len: usize, struct_size: usize) -> Option<usize> {
    match id_len.checked_add(secret_len) {
        Some(strings) => strings.checked_add(struct_size),
        None => None,
    }
}

/// All text retained while polling, including the peer address used for admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> url as int + code as int + user as int + peer as int + header as int > usize::MAX as int,
        out matches Some(n) ==> n as int == url as int + code as int + user as int + peer as int + header as int,
))]
pub fn device_memory_bytes(url: usize, code: usize, user: usize, peer: usize, header: usize) -> Option<usize> {
    let Some(fields) = url.checked_add(code) else { return None };
    let Some(named) = fields.checked_add(user) else { return None };
    let Some(addressed) = named.checked_add(peer) else { return None };
    addressed.checked_add(header)
}

/// Accumulates one form field's unencoded size (`key + value + 2` for `=` and `&`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (acc as int + key_len as int + value_len as int + 2int > usize::MAX as int),
        out matches Some(n) ==> (n as int == acc as int + key_len as int + value_len as int + 2int),
))]
pub fn form_capacity_step(acc: usize, key_len: usize, value_len: usize) -> Option<usize> {
    match acc.checked_add(key_len) {
        Some(a) => match a.checked_add(value_len) {
            Some(b) => b.checked_add(2),
            None => None,
        },
        None => None,
    }
}

/// Worst-case percent-encoded form body byte reservation (`raw_bytes * 3`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (raw_bytes as int * 3int > usize::MAX as int),
        out matches Some(n) ==> (n as int == raw_bytes as int * 3int),
))]
pub fn form_encoded_capacity(raw_bytes: usize) -> Option<usize> {
    raw_bytes.checked_mul(3)
}

/// Whether a cached renewal failure should immediately answer a concurrent or throttled caller.
#[cfg_attr(verus_keep_ghost, verus_spec(reuse =>
    ensures
        reuse == (failures_changed || before_again_at),
))]
pub fn cached_failure_blocks(failures_changed: bool, before_again_at: bool) -> bool {
    failures_changed || before_again_at
}

/// Pause duration in seconds after a failed renewal: `pause_secs` when unjudged, `0` otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if leaves_unjudged { pause_secs } else { 0u64 },
))]
pub fn retry_backoff_secs(leaves_unjudged: bool, pause_secs: u64) -> u64 {
    if leaves_unjudged {
        pause_secs
    } else {
        0
    }
}

/// Omission and zero take the default. A present field that failed to decode is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> field == Some(None),
        field is None || field == Some(Some(0u64)) ==> out == Some(DEFAULT_DEVICE_INTERVAL_SECS),
        field matches Some(Some(seconds)) ==> (seconds > 0 ==> out == Some(seconds)),
        out matches Some(seconds) ==> seconds > 0,
))]
pub fn device_interval_secs(field: Option<Option<u64>>) -> Option<u64> {
    match field {
        None | Some(Some(0)) => Some(DEFAULT_DEVICE_INTERVAL_SECS),
        Some(seconds) => seconds,
    }
}

/// Classifies one device-code token response into `Authorized`, `WaitPending`, `SlowDown`, or `Failed`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is Authorized <==> (status == 200u16),
        action is WaitPending <==> (status == 400u16 && is_pending),
        action is SlowDown <==> (status == 400u16 && !is_pending && is_slow_down),
        action is Failed <==> (status != 200u16 && !(status == 400u16 && (is_pending || is_slow_down))),
))]
pub fn device_step_action(status: u16, is_pending: bool, is_slow_down: bool) -> DeviceStepAction {
    if status == 200 {
        DeviceStepAction::Authorized
    } else if status == 400 && is_pending {
        DeviceStepAction::WaitPending
    } else if status == 400 && is_slow_down {
        DeviceStepAction::SlowDown
    } else {
        DeviceStepAction::Failed
    }
}

/// Advances the device wait interval by 5 seconds on `slow_down` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_u64(current_secs, SLOW_DOWN_STEP_SECS),
        out >= current_secs,
))]
pub fn device_slow_down_interval(current_secs: u64) -> u64 {
    current_secs.saturating_add(SLOW_DOWN_STEP_SECS)
}

/// Whether a numeric JWT/introspection timestamp claim in whole seconds is non-negative.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (seconds >= 0i64),
))]
pub fn token_time_secs_valid(seconds: i64) -> bool {
    seconds >= 0
}
