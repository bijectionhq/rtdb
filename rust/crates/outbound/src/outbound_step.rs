//! Pure verified egress policy, TLS requirement, timeout, pooling, and streaming budget rules for `rtdb-outbound`.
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

/// Clamps a candidate answer-limit timeout (in nanoseconds) to the whole-exchange timeout `whole_nanos`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= whole_nanos,
        out <= candidate_nanos,
        candidate_nanos <= whole_nanos ==> out == candidate_nanos,
        candidate_nanos > whole_nanos ==> out == whole_nanos,
))]
pub fn clamp_timeout_nanos(candidate_nanos: u128, whole_nanos: u128) -> u128 {
    if candidate_nanos <= whole_nanos {
        candidate_nanos
    } else {
        whole_nanos
    }
}

/// Computes the upload allowance in whole seconds (`ceil(upload_bytes / bytes_per_sec)`) added to `base_secs`, saturating at `u64::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bytes_per_sec == 0 ==> out == u64::MAX,
        bytes_per_sec > 0 ==> out >= base_secs,
        (bytes_per_sec > 0 && upload_bytes == 0) ==> out == base_secs,
))]
pub fn upload_answer_secs(upload_bytes: u64, base_secs: u64, bytes_per_sec: u64) -> u64 {
    if bytes_per_sec == 0 {
        return u64::MAX;
    }
    let q = upload_bytes / bytes_per_sec;
    let r = upload_bytes % bytes_per_sec;
    #[cfg(verus_keep_ghost)]
    proof! {
        if r != 0 {
            assert(bytes_per_sec >= 2) by (nonlinear_arith)
                requires bytes_per_sec > 0u64, r == upload_bytes % bytes_per_sec, r != 0u64;
            assert(q < u64::MAX) by (nonlinear_arith)
                requires bytes_per_sec >= 2u64, q == upload_bytes / bytes_per_sec, upload_bytes <= u64::MAX;
        }
        if upload_bytes == 0 {
            assert(q == 0 && r == 0) by (nonlinear_arith)
                requires bytes_per_sec > 0u64, q == upload_bytes / bytes_per_sec, r == upload_bytes % bytes_per_sec, upload_bytes == 0u64;
        }
    }
    let extra = if r == 0 { q } else { q + 1 };
    if extra <= u64::MAX - base_secs {
        base_secs + extra
    } else {
        u64::MAX
    }
}

/// Whether an IPv4 address `(b0, b1, ..)` falls in RFC 6598 CGNAT (`100.64.0.0/10`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (b0 == 100 && (b1 & 0xc0u8) == 64),
))]
pub fn is_ipv4_cgnat(b0: u8, b1: u8) -> bool {
    b0 == 100 && (b1 & 0xc0) == 64
}

/// Whether an IPv6 address first 16-bit segment falls in link-local `fe80::/10`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((seg0 & 0xffc0u16) == 0xfe80u16),
))]
pub fn is_ipv6_link_local(seg0: u16) -> bool {
    (seg0 & 0xffc0) == 0xfe80
}

/// Whether an IPv6 address first 16-bit segment falls in unique-local `fc00::/7`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((seg0 & 0xfe00u16) == 0xfc00u16),
))]
pub fn is_ipv6_unique_local(seg0: u16) -> bool {
    (seg0 & 0xfe00) == 0xfc00
}

/// Outcome of checking a destination's host and port against an egress policy.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HostPortVerdict {
    Admit,
    MissingHostOrPort,
    HostDenied,
    PortDenied,
    MetadataDenied,
}

/// Evaluates host non-emptiness, port non-zero, host allow-list, port allow-list, and metadata block.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MissingHostOrPort <==> (!host_non_empty || port == 0),
        out is HostDenied <==> (host_non_empty && port != 0 && !host_matched),
        out is PortDenied <==> (host_non_empty && port != 0 && host_matched && !ports_empty && !port_matched),
        out is MetadataDenied <==> (host_non_empty && port != 0 && host_matched && (ports_empty || port_matched) && is_metadata),
        out is Admit <==> (host_non_empty && port != 0 && host_matched && (ports_empty || port_matched) && !is_metadata),
))]
pub fn host_port_policy_check(
    host_non_empty: bool,
    port: u16,
    host_matched: bool,
    ports_empty: bool,
    port_matched: bool,
    is_metadata: bool,
) -> HostPortVerdict {
    if !host_non_empty || port == 0 {
        HostPortVerdict::MissingHostOrPort
    } else if !host_matched {
        HostPortVerdict::HostDenied
    } else if !ports_empty && !port_matched {
        HostPortVerdict::PortDenied
    } else if is_metadata {
        HostPortVerdict::MetadataDenied
    } else {
        HostPortVerdict::Admit
    }
}

/// Outcome of checking an IP address against reserved, loopback, and private egress rules.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum IpVerdict {
    Admit,
    BlockedReserved,
    BlockedLoopback,
    BlockedPrivate,
}

/// Evaluates an IP address: reserved/CGNAT always blocked, loopback/private gated by explicit flags.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is BlockedReserved <==> (is_reserved || is_cgnat),
        out is BlockedLoopback <==> (!(is_reserved || is_cgnat) && is_loopback && !allow_loopback),
        out is BlockedPrivate <==> (!(is_reserved || is_cgnat) && !(is_loopback && !allow_loopback) && is_private && !allow_private),
        out is Admit <==> (!is_reserved && !is_cgnat && (!is_loopback || allow_loopback) && (!is_private || allow_private)),
))]
pub fn ip_policy_check(
    is_reserved: bool,
    is_cgnat: bool,
    is_loopback: bool,
    allow_loopback: bool,
    is_private: bool,
    allow_private: bool,
) -> IpVerdict {
    if is_reserved || is_cgnat {
        IpVerdict::BlockedReserved
    } else if is_loopback && !allow_loopback {
        IpVerdict::BlockedLoopback
    } else if is_private && !allow_private {
        IpVerdict::BlockedPrivate
    } else {
        IpVerdict::Admit
    }
}

/// Whether a DNS suffix rule matches a lower-cased host (strict subdomain, never the bare suffix itself).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ends_with && host_len > dot_suffix_len),
))]
pub fn suffix_rule_matches(host_len: usize, dot_suffix_len: usize, ends_with: bool) -> bool {
    ends_with && host_len > dot_suffix_len
}

/// Whether an outbound URL carries no embedded userinfo credentials.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (username_empty && !has_password),
))]
pub fn url_credentials_absent(username_empty: bool, has_password: bool) -> bool {
    username_empty && !has_password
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

/// Whether a resolved TCP socket address preserved the admitted destination port.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resolved_port == expected_port),
))]
pub fn resolved_port_matches(resolved_port: u16, expected_port: u16) -> bool {
    resolved_port == expected_port
}

/// Whether a response size hint or incoming chunk fits within the remaining response byte budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes <= remaining),
))]
pub fn body_fits_limit(bytes: u64, remaining: u64) -> bool {
    bytes <= remaining
}

/// Next buffer capacity when growing a bounded response collector: `max(needed, min(current_cap * 2, limit))`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= needed,
        needed <= limit ==> out <= limit,
))]
pub fn next_body_capacity(needed: usize, current_cap: usize, limit: usize) -> usize {
    let doubled = if current_cap <= usize::MAX / 2 {
        current_cap * 2
    } else {
        usize::MAX
    };
    let capped = if doubled <= limit { doubled } else { limit };
    if needed >= capped { needed } else { capped }
}

/// Whether an idle pooled HTTP/1.1 connection is still within its idle TTL and open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (within_idle_ttl && !is_closed),
))]
pub fn pool_entry_reusable(within_idle_ttl: bool, is_closed: bool) -> bool {
    within_idle_ttl && !is_closed
}

/// Whether inserting into the idle pool must evict the oldest connection first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (idle_len >= max_idle),
))]
pub fn pool_evict_oldest(idle_len: usize, max_idle: usize) -> bool {
    idle_len >= max_idle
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
