//! Wire shape only. The database authenticates the signed token.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::manual_range_contains, clippy::manual_is_ascii_check, reason = "Verus reads the byte intervals.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn base64url(byte: u8) -> bool {
    (65 <= byte && byte <= 90) || (97 <= byte && byte <= 122) || (48 <= byte && byte <= 57)
        || byte == 45 || byte == 95
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> base64url(byte)))]
fn token_byte(byte: u8) -> bool {
    (b'A' <= byte && byte <= b'Z') || (b'a' <= byte && byte <= b'z') || (b'0' <= byte && byte <= b'9')
        || byte == b'-' || byte == b'_'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (0 < token@.len() && token@.len() <= limit
        && (forall|i: int| 0 <= i < token@.len() ==> base64url(#[trigger] token@[i]))),
))]
pub(super) fn token_shape(token: &[u8], limit: usize) -> bool {
    if token.is_empty() || token.len() > limit { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < token@.len() <= limit,
            at <= token@.len(),
            forall|i: int| 0 <= i < at ==> base64url(#[trigger] token@[i]),
        decreases token@.len() - at,
    ))]
    while at < token.len() {
        if !token_byte(token[at]) { return false; }
        at += 1;
    }
    true
}
