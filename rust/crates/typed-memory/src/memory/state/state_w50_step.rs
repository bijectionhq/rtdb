//! Definition changes, sketch retention and the one visible image carried across an erase.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum StatsAction {
    Clear,
    Keep,
    Rebuild,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn stats(eligible: bool, empty: bool, dropped: bool) -> StatsAction {
    if !eligible { StatsAction::Clear }
    else if empty || dropped { StatsAction::Keep }
    else { StatsAction::Rebuild }
}

pub(super) open spec fn takes_image(ends_visible: bool, taken: bool, valid: bool, live: bool) -> bool {
    ends_visible && !taken && valid && live
}

pub(super) open spec fn unchanged(shape: bool, visibility: bool, generation: bool) -> bool {
    shape && visibility && generation
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stats(eligible, empty, dropped)))]
pub(super) fn stats_action(eligible: bool, empty: bool, dropped: bool) -> StatsAction {
    if !eligible { return StatsAction::Clear; }
    if !empty && !dropped { StatsAction::Rebuild } else { StatsAction::Keep }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == takes_image(ends_visible, taken, valid, live)))]
pub(super) fn carry_source(ends_visible: bool, taken: bool, valid: bool, live: bool) -> bool {
    !taken && ends_visible && valid && live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unchanged(shape, visibility, generation)))]
pub(super) fn same_rows(shape: bool, visibility: bool, generation: bool) -> bool {
    generation && visibility && shape
}
