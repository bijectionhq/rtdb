//! A zero resident series reservation leaves the register's own byte count in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reservation(bytes: usize) -> Option<usize> {
    if bytes > 0 { Some(bytes) } else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reservation(bytes),
))]
pub(super) fn series_bytes(bytes: usize) -> Option<usize> {
    if bytes == 0 { None } else { Some(bytes) }
}
