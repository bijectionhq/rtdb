//! A retention projection belongs to one placement and one inherited history.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn same_origin(stream: bool, placement: bool, current: Option<u64>, prior: Option<u64>) -> bool {
    stream && placement && current == prior
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == same_origin(stream, placement, current, prior)))]
pub(super) fn same_log(stream: bool, placement: bool, current: Option<u64>, prior: Option<u64>) -> bool {
    if !stream || !placement { return false; }
    match (current, prior) {
        (Some(now), Some(then)) => now == then,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}
