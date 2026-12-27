//! An expiry scan must have exactly one order key, ascending on the expiry column.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn by_expiry(keys: usize, expires: bool, descending: bool) -> bool {
    keys == 1 && expires && !descending
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires keys > 0,
    ensures out == by_expiry(keys, expires, descending),
))]
pub(super) fn expiry_order(keys: usize, expires: bool, descending: bool) -> bool {
    expires && !descending && keys == 1
}
