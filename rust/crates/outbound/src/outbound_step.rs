//! Pure egress, TLS, timeout and response accounting rules for `rtdb-outbound`.
//!
//! `verification/verus/infra_small_crates` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a timeout duration (`secs`, `nanos`) is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (secs > 0 || nanos > 0),
))]
pub fn timeout_duration_valid(secs: u64, nanos: u32) -> bool {
    secs > 0 || nanos > 0
}

/// Whole milliseconds saturate at the largest timeout the wire can represent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        millis <= u64::MAX ==> out == millis,
        millis > u64::MAX ==> out == u64::MAX,
))]
pub(crate) fn timeout_wire_millis(millis: u128) -> u64 {
    if millis > u64::MAX as u128 { u64::MAX } else { millis as u64 }
}

/// Whether an outbound URL carries no embedded userinfo credentials.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (username_empty && !has_password),
))]
pub fn url_credentials_absent(username_empty: bool, has_password: bool) -> bool {
    username_empty && !has_password
}

/// Preserve the URL parser's explicit or default port only when it is nonzero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if port == Some(0u16) { None } else { port },
))]
pub(crate) fn destination_port(port: Option<u16>) -> Option<u16> {
    match port {
        Some(0) => None,
        other => other,
    }
}

/// Origin grants compare the parsed scheme, normalized host and effective port.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left.0 == right.0 && left.1@ == right.1@ && left.2 == right.2),
))]
pub(crate) fn origin_matches(left: (bool, &str, u16), right: (bool, &str, u16)) -> bool {
    left.0 == right.0 && left.1 == right.1 && left.2 == right.2
}

/// Whether `port` is the standard default port for the scheme (`80` for HTTP, `443` for HTTPS).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((!is_https && port == 80) || (is_https && port == 443)),
))]
pub fn is_default_http_port(is_https: bool, port: u16) -> bool {
    (!is_https && port == 80) || (is_https && port == 443)
}

/// Whether the destination scheme (`https` vs `http`) matches the transport security mode (`VerifiedTls` vs `Plaintext`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_https == is_verified_tls),
))]
pub fn scheme_matches_security(is_https: bool, is_verified_tls: bool) -> bool {
    is_https == is_verified_tls
}

/// Whether clear-text secret/password authentication is allowed over this transport (`VerifiedTls` required).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!has_secret || is_verified_tls),
))]
pub fn secret_requires_tls(has_secret: bool, is_verified_tls: bool) -> bool {
    !has_secret || is_verified_tls
}

/// Whether a plaintext connection is admitted under the policy's `allow_plaintext` setting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!is_plaintext || allow_plaintext),
))]
pub fn plaintext_connection_admitted(is_plaintext: bool, allow_plaintext: bool) -> bool {
    !is_plaintext || allow_plaintext
}

/// Rustls takes an unsigned duration from the Unix epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> micros >= 0,
        out matches Some(value) ==> value == micros,
))]
pub fn grpc_tls_micros(micros: i64) -> Option<u64> {
    if micros < 0 { None } else { Some(micros as u64) }
}

/// A direct dial can target memory (no TCP socket) or a loopback socket.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tcp_loopback != Some(false)),
))]
pub fn grpc_address_admitted(tcp_loopback: Option<bool>) -> bool {
    match tcp_loopback {
        None => true,
        Some(loopback) => loopback,
    }
}

/// A secure gRPC origin requires both an HTTPS URL and verified transport.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_https && verified_tls),
))]
pub fn grpc_tls_admitted(is_https: bool, verified_tls: bool) -> bool {
    is_https && verified_tls
}

/// RPCs supply their own path and query.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (root_path && !has_query),
))]
pub fn grpc_origin_admitted(root_path: bool, has_query: bool) -> bool {
    root_path && !has_query
}

/// Whether a resolved TCP socket address preserved the admitted destination port.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resolved_port == expected_port),
))]
pub fn resolved_port_matches(resolved_port: u16, expected_port: u16) -> bool {
    resolved_port == expected_port
}

/// Only an empty response body can pass through without a reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> body_len > 0,
        out matches Some(bytes) ==> bytes == body_len,
))]
pub(crate) fn response_body_charge(body_len: usize) -> Option<usize> {
    if body_len == 0 { None } else { Some(body_len) }
}

/// Whether a metadata request path is strictly origin-form (`/path`, never `//host`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (starts_with_slash && !starts_with_double_slash),
))]
pub fn metadata_path_valid(starts_with_slash: bool, starts_with_double_slash: bool) -> bool {
    starts_with_slash && !starts_with_double_slash
}

/// Whether an infrastructure endpoint's scheme and trust anchors match (`https` iff anchors supplied).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_https == has_anchors),
))]
pub fn infrastructure_security_admitted(is_https: bool, has_anchors: bool) -> bool {
    is_https == has_anchors
}

/// Whether a pinned trust anchor set contains at least one certificate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cert_count > 0),
))]
pub fn trust_anchors_non_empty(cert_count: usize) -> bool {
    cert_count > 0
}

/// Whether an OTLP exporter URI is an absolute HTTP/HTTPS URI with an authority and no fragment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!has_fragment && has_authority && is_http_or_https),
))]
pub fn export_uri_valid(has_fragment: bool, has_authority: bool, is_http_or_https: bool) -> bool {
    !has_fragment && has_authority && is_http_or_https
}

pub(crate) enum ResolutionError { Port, Address }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> port == expected && !changed,
    out == Err(ResolutionError::Port) <==> port != expected,
    out == Err(ResolutionError::Address) <==> port == expected && changed,
))]
pub(crate) fn check_resolution(port: u16, expected: u16, changed: bool) -> Result<(), ResolutionError> {
    if !resolved_port_matches(port, expected) { Err(ResolutionError::Port) }
    else if changed { Err(ResolutionError::Address) }
    else { Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if remaining == 0 { None } else { Some(budget) },
))]
pub(crate) fn dial_budget<T>(remaining: u128, budget: T) -> Option<T> {
    if remaining == 0 { None } else { Some(budget) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> authenticated || authorization || proxy,
))]
pub(crate) fn carries_secret(authenticated: bool, authorization: bool, proxy: bool) -> bool {
    authenticated || authorization || proxy
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if https { Some(secure) } else if http { Some(plain) } else { None },
))]
pub(crate) fn http_scheme<T>(https: bool, http: bool, secure: T, plain: T) -> Option<T> {
    if https { Some(secure) } else if http { Some(plain) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match exchange {
        Some(Ok(value)) => Ok(Some(value)),
        Some(Err(error)) => Err(error),
        None => Ok(None),
    },
))]
pub(crate) fn metadata_result<T, E>(exchange: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match exchange {
        Some(Ok(value)) => Ok(Some(value)),
        Some(Err(error)) => Err(error),
        None => Ok(None),
    }
}
