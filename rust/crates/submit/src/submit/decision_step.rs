//! How a binding is kept in bytes.
//!
//! `verification/verus/w26_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The salt, and the digest of the request behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == salt@ + request@))]
pub(super) fn joined(salt: &[u8; 32], request: &[u8; 32]) -> [u8; 64] {
    let mut bytes = [0u8; 64];
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == salt@[i],
            forall|i: int| 32 <= i < 32 + at ==> #[trigger] bytes@[i] == request@[i - 32],
        decreases 32 - at,
    ))]
    while at < 32 {
        bytes[at] = salt[at];
        bytes[32 + at] = request[at];
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= salt@ + request@); }
    bytes
}

/// The 32 bytes from `start`, or the last 32 where fewer follow it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    start <= 32 ==> out@ == bytes@.subrange(start as int, start + 32),
    start > 32 ==> out@ == bytes@.subrange(32, 64),
))]
fn half_from(bytes: &[u8; 64], start: usize) -> [u8; 32] {
    let first: usize = if start <= 32 { start } else { 32 };
    let mut half = [0u8; 32];
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32, first <= 32,
            forall|i: int| 0 <= i < at ==> #[trigger] half@[i] == bytes@[first + i],
        decreases 32 - at,
    ))]
    while at < 32 {
        half[at] = bytes[first + at];
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(half@ =~= bytes@.subrange(first as int, first + 32)); }
    half
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@.subrange(0, 32)))]
pub(super) fn salt_of(bytes: &[u8; 64]) -> [u8; 32] {
    half_from(bytes, 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@.subrange(32, 64)))]
pub(super) fn request_of(bytes: &[u8; 64]) -> [u8; 32] {
    half_from(bytes, 32)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if disclosed { Some(capacity) } else { None },
))]
pub(super) fn capacity_class<T>(disclosed: bool, capacity: T) -> Option<T> {
    if disclosed { Some(capacity) } else { None }
}
