//! When the observed head needs judgement and when a Move consumes the selected control.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Review {
    Defer,
    Busy,
    Judge,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn review_for(current: bool, ended: bool, under_turn: bool, hidden: bool) -> Review {
    if !current || ended { Review::Defer }
    else if under_turn && !hidden { Review::Busy }
    else { Review::Judge }
}

pub(super) open spec fn adopts_selected(selected: bool, exact: bool) -> bool {
    selected && exact
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == review_for(current, ended, under_turn, hidden),
))]
pub(super) fn review(current: bool, ended: bool, under_turn: bool, hidden: bool) -> Review {
    if ended || !current { return Review::Defer; }
    if under_turn && !hidden { Review::Busy } else { Review::Judge }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == adopts_selected(selected, exact),
))]
pub(super) fn consumes_move(selected: bool, exact: bool) -> bool {
    exact && selected
}
