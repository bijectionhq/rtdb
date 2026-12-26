//! What an erase swap concludes from its landings and from the metadata chain that a repair follows.
//!
//! `verification/verus/w29_c13_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one metadata patch does to the link that a repair looks for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Link {
    /// The patch replaced the data file, so no earlier page link holds.
    Reset,
    /// The page goes where it went before.
    Keep,
    /// The patch leads the page elsewhere.
    Turn,
}

/// `overlay` says whether the patch lists its pages, and if so whether it leads this one elsewhere than before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Reset <==> data,
    out is Turn <==> !data && overlay == Some(true),
))]
pub(super) fn link(data: bool, overlay: Option<bool>) -> Link {
    if data {
        return Link::Reset;
    }
    match overlay {
        Some(true) => Link::Turn,
        Some(false) | None => Link::Keep,
    }
}

/// Whether a turn is the very edge to repair: it leads to the target from where the page stands now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (to_target && from_existing)))]
pub(super) fn is_edge(to_target: bool, from_existing: bool) -> bool {
    to_target && from_existing
}

/// Whether an erase has no landing to judge, neither of this pass nor of an earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (punctured == 0 && unjudged == 0)))]
pub(super) fn all_judged(punctured: usize, unjudged: usize) -> bool {
    punctured == 0 && unjudged == 0
}
