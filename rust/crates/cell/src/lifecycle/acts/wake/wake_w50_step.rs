//! The handed predecessor pins both the wake decision and the version that the seat compares.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn pinned(located: u64, handed: Option<u64>) -> u64 {
    match handed { Some(version) => version, None => located }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pinned(located, handed),
))]
pub(super) fn seat_version(located: u64, handed: Option<u64>) -> u64 {
    match handed {
        Some(version) => version,
        None => located,
    }
}
