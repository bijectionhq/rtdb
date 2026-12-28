//! Definition changes and the one visible image carried across an erase.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn takes_image(ends_visible: bool, taken: bool, valid: bool, live: bool) -> bool {
    ends_visible && !taken && valid && live
}

pub(super) open spec fn unchanged(shape: bool, visibility: bool, generation: bool) -> bool {
    shape && visibility && generation
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == takes_image(ends_visible, taken, valid, live)))]
pub(super) fn carry_source(ends_visible: bool, taken: bool, valid: bool, live: bool) -> bool {
    !taken && ends_visible && valid && live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unchanged(shape, visibility, generation)))]
pub(super) fn same_rows(shape: bool, visibility: bool, generation: bool) -> bool {
    generation && visibility && shape
}
