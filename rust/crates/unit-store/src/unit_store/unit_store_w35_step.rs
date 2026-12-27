//! How far one part of a composed view reaches.
//!
//! `verification/verus/w35_c10_steps` mounts this file and `rust/crates/unit-store` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first of the end of the range and the end of the page.
pub open spec fn ends_at(range_end: u64, page_end: u64) -> u64 {
    if range_end <= page_end { range_end } else { page_end }
}

}

/// Where the part of a range that lies in one page ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends_at(range_end, page_end)))]
pub(super) fn part_end(range_end: u64, page_end: u64) -> u64 {
    if page_end < range_end { page_end } else { range_end }
}
