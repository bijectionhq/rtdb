//! A birth cannot make a database its own parent.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn can_be_parent(child: u128, parent: u128) -> bool {
    child != parent
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_be_parent(child, parent),
))]
pub(super) fn distinct(child: u128, parent: u128) -> bool {
    parent != child
}
