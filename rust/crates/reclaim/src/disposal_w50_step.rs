//! A retirement may omit the parent field or explicitly name a root database without a parent.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn parent_field<T>(names_parent: bool, parent: Option<T>) -> Option<Option<T>> {
    if names_parent { Some(parent) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == parent_field(names_parent, parent),
))]
pub(super) fn tombstone_parent<T>(names_parent: bool, parent: Option<T>) -> Option<Option<T>> {
    if names_parent { Some(parent) } else { None }
}
