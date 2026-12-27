//! An authority check can report activity only when every asked authority held.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn verdict(asked: int, lapsed: int) -> Option<bool> {
    if lapsed > 0 { None } else { Some(asked > 0) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lapsed <= asked,
    ensures
        out == verdict(asked as int, lapsed as int),
        (out == Some(false)) <==> asked == 0,
))]
pub(super) fn checked(asked: usize, lapsed: usize) -> Option<bool> {
    if lapsed == 0 { Some(asked != 0) } else { None }
}
