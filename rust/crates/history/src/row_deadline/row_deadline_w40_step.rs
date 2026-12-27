//! The bytes of a derived event id.
//!
//! `verification/verus/w40_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The id that a digest gives: its first sixteen bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|i: int| 0 <= i < 16 ==> #[trigger] out@[i] == digest@[i]))]
pub(super) fn leading_id(digest: &[u8; 32]) -> [u8; 16] {
    let mut id = [0u8; 16];
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16,
            forall|i: int| 0 <= i < at ==> #[trigger] id@[i] == digest@[i],
        decreases 16 - at,
    ))]
    while at < 16 {
        id[at] = digest[at];
        at += 1;
    }
    id
}
