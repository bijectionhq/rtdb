//! Which edits of a reaction fit its enrollment, and what a sweep has to hash.
//!
//! `verification/verus/w31_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An edit of a lane needs lanes and a place that the filter does not refuse.
pub(super) open spec fn inside(keyed: bool, admits: Option<bool>) -> bool { keyed && admits != Some(false) }

/// Only the loss of a whole enrollment moves a keyed one without a lane.
pub(super) open spec fn asks_lane(whole: bool, keyed: bool) -> bool { keyed && !whole }

pub(super) open spec fn ranged_after(before: bool, ranged: bool) -> bool { before || ranged }

}

/// Whether the edit of a lane lies inside a keyed enrollment. `admits` is what the filter of the enrollment says of the place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> inside(keyed, admits)))]
pub(super) fn is_inside_keyed(keyed: bool, admits: Option<bool>) -> bool {
    match admits {
        Some(admitted) => keyed && admitted,
        None => keyed,
    }
}

/// Whether the layout that an edit was made under still stands. `held` is `None` where the enrollment has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == Some(expected)))]
pub(super) fn layout_stands(held: Option<u64>, expected: u64) -> bool {
    match held {
        Some(generation) => generation == expected,
        None => false,
    }
}

/// Whether a cursor may move only through a guarded lane. The loss of a `whole` enrollment is told without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asks_lane(whole, keyed)))]
pub(super) fn needs_lane(whole: bool, keyed: bool) -> bool {
    !whole && keyed
}

/// Whether the interests of a table have a range among them, so that a sweep has to hash its rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ranged_after(before, ranged)))]
pub(super) fn has_range(before: bool, ranged: bool) -> bool {
    before || ranged
}
