//! Scratch charges for reading a prefix of a series value.
//!
//! `verification/verus/w42_a07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn first(length: u64, width: u64) -> u64 {
    if length <= width { length } else { width }
}

pub(super) open spec fn copy(length: u64, width: u64, prefix: u64) -> Option<u64> {
    if first(length, width) == length { None } else { Some(prefix) }
}

}

/// Reserve the part of the value available to the prefix selector.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first(length, width)))]
pub(super) fn first_charge(length: u64, width: u64) -> u64 {
    if length < width { length } else { width }
}

/// A value spanning pages needs a separate copy even when the selector keeps zero bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == copy(length, width, prefix)))]
pub(super) fn copy_charge(length: u64, width: u64, prefix: u64) -> Option<u64> {
    if length > width { Some(prefix) } else { None }
}
