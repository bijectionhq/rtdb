//! Whether a kept restore order names its fence, and what comes of an order that is not admitted.
//!
//! `verification/verus/w41_c05_steps` mounts this file and `rust/crates/typed-engine` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an order names the reading that fenced it. Only one whose cap is the fence itself can name another reading there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cap == fence ==> same_cut)))]
pub(super) fn names_fence(cap: u64, fence: u64, same_cut: bool) -> bool {
    cap != fence || same_cut
}

/// What an order does if it is admitted, and otherwise `refused`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if admitted { does } else { refused }))]
pub(super) fn if_admitted<T>(admitted: bool, does: T, refused: T) -> T {
    if admitted { does } else { refused }
}
