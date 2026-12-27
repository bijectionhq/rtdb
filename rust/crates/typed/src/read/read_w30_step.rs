//! How a costed seek goes on to its next index window, and what opening one charged.
//!
//! `verification/verus/w30_c01_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a seek does with the next window of its order.
pub(super) enum Turn {
    /// The first one opens under the read's own admission.
    Static,
    /// Another one opens under the speculative allowance.
    Speculative,
    /// It is too wide for what the allowance has left. A narrower one can still fit.
    Pass,
    /// The allowance is spent.
    Stop,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a charge added to an account. An account that fell in the meantime counts as nothing added.
pub open spec fn grown(before: u64, after: u64) -> int {
    if after >= before { after - before } else { 0 }
}

}

/// What a seek does with its next window. `open` and `fits` say nothing before a window is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Static <==> !held,
    out is Stop <==> held && !open,
    out is Pass <==> held && open && !fits,
    out is Speculative <==> held && open && fits,
))]
pub(super) fn turn(held: bool, open: bool, fits: bool) -> Turn {
    if !held {
        Turn::Static
    } else if !open {
        Turn::Stop
    } else if !fits {
        Turn::Pass
    } else {
        Turn::Speculative
    }
}

/// The bytes that opening a window charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == grown(before, after)))]
pub(super) fn charged_since(before: u64, after: u64) -> u64 {
    if after >= before { after - before } else { 0 }
}
