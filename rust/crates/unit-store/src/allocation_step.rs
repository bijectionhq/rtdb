//! Which sequence numbers an allocation takes, and what each number of a file names.
//!
//! `verification/verus/w28_c09_steps` mounts this file and `rust/crates/unit-store` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The numbers from `next` on that stay free after `count` of them are taken. The last number is never given.
pub(crate) open spec fn left_after(next: u64, count: u64) -> Option<u64> {
    if next + count <= u64::MAX { Some((next + count) as u64) } else { None }
}

/// The three numbers of the file that starts at `start` exist.
pub(crate) open spec fn has_file(start: u64) -> bool {
    start <= u64::MAX - 3
}

} // verus!

/// The counter after `count` numbers are taken, none if they are not all there. Then none is taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == left_after(next, count)))]
pub(super) fn advanced(next: u64, count: u64) -> Option<u64> {
    if count > u64::MAX - next { None } else { Some(next + count) }
}

/// The numbers that one object takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 1))]
pub(super) fn object_span() -> u64 {
    1
}

/// The numbers that one file takes, with that of a unit set which it may not have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 3))]
pub(super) fn file_span() -> u64 {
    3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires has_file(start),
    ensures out == start,
))]
pub(super) fn data_at(start: u64) -> u64 {
    start
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires has_file(start),
    ensures out == start + 1,
))]
pub(super) fn metadata_at(start: u64) -> u64 {
    start + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires has_file(start),
    ensures out == start + 2,
))]
pub(super) fn unit_set_at(start: u64) -> u64 {
    start + 2
}
