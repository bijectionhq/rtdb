//! What the digest of a write request signs, and what it leaves out.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The key, if the wire gave a whole one. Why it did not is no part of the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded { Ok(key) => Some(key), Err(_) => None::<K> },
))]
pub(super) fn whole_key<K, E>(decoded: Result<K, E>) -> Option<K> {
    match decoded {
        Ok(key) => Some(key),
        Err(_) => None,
    }
}

/// A flag of the attempt, as the digest has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out,
))]
pub(super) fn unsigned_flag() -> bool {
    false
}

/// The lease of the attempt, as the digest has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@.len() == 0,
))]
pub(super) fn unsigned_lease() -> Vec<u8> {
    Vec::new()
}
