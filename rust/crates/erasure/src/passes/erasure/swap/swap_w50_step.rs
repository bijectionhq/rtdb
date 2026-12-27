//! Retained dependencies and independent section evidence in an erase swap.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn conflicts_spec(whole: bool, page: bool) -> bool {
    !(!whole && !page)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == conflicts_spec(whole, page)))]
pub(super) fn conflicts(whole: bool, page: bool) -> bool {
    whole || page
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn check_sections_spec(no_data: bool, routed: bool) -> bool {
    !(routed || !no_data)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == check_sections_spec(no_data, routed)))]
pub(super) fn check_sections(no_data: bool, routed: bool) -> bool {
    no_data && !routed
}
