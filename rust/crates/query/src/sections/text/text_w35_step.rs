//! What a stored document counts in a text score, and what the lookup of its row is charged.
//!
//! `verification/verus/w35_c09_steps` mounts this file and `rust/crates/typed-engine` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The token count of a stored document. A count that no document can have is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= tokens <= u32::MAX,
    out matches Some(length) ==> length as int == tokens as int,
))]
pub(super) fn document_length(tokens: i64) -> Option<u32> {
    if 0 <= tokens && tokens <= u32::MAX as i64 { Some(tokens as u32) } else { None }
}

/// The bytes that hold a key, the two ends of its point range and its place in the set of lookups. A key too long to count is
/// charged the most that can be counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    3 * key as int + 128 <= u64::MAX ==> out as int == 3 * key as int + 128,
    3 * key as int + 128 > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn lookup_charge(key: usize) -> u64 {
    let key = key as u64;
    if key <= (u64::MAX - 128) / 3 { 3 * key + 128 } else { u64::MAX }
}
