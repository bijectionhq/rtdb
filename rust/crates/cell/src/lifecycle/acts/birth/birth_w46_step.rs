//! A fork must start a history distinct from its source.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn separate_histories(parent: u128, child: u128) -> bool {
    parent != child
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == separate_histories(parent, child),
))]
pub(super) fn distinct_child(parent: u128, child: u128) -> bool {
    child != parent
}
