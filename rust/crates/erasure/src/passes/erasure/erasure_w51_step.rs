//! A pass may yield only after completing work that reached a member.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn made_progress_spec(earlier: bool, complete: bool, reached: bool) -> bool {
    if complete && reached { true } else { earlier }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == made_progress_spec(earlier, complete, reached),
))]
pub(super) fn made_progress(earlier: bool, complete: bool, reached: bool) -> bool {
    earlier || (complete && reached)
}
