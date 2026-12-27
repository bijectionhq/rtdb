//! A database page is bound to the read permit and both clocks must still admit its release.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn bound(read: bool, same_token: bool) -> bool {
    read && same_token
}

pub(super) open spec fn fresh(before_root_deadline: bool, wall: i64, expiry: i64) -> bool {
    before_root_deadline && wall < expiry
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(read, same_token),
))]
pub(super) fn read_bound(read: bool, same_token: bool) -> bool {
    same_token && read
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh(before_root_deadline, wall, expiry),
))]
pub(super) fn page_fresh(before_root_deadline: bool, wall: i64, expiry: i64) -> bool {
    expiry > wall && before_root_deadline
}
