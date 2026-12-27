//! A physical rewrite keeps a revision only for the same block with the same retractions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn revision_agrees<F: FnOnce() -> bool>(same_block: bool, masks: F, reuse: bool) -> bool {
    if same_block { call_ensures(masks, (), reuse) } else { !reuse }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same_block ==> call_requires(masks, ()),
    ensures revision_agrees(same_block, masks, out),
))]
pub(super) fn reusable<F: FnOnce() -> bool>(same_block: bool, masks: F) -> bool {
    same_block && masks()
}
