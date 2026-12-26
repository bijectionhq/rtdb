//! Whether an output records a length for its meta file, and whether memory can hold that many bytes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Stated {
    /// The output records no length.
    Missing,
    /// No address reaches the end of so long a file.
    TooLong,
    Fits { length: u64, stored: usize },
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn fits(length: u64) -> bool { length <= usize::MAX }

}

/// The length as a size in memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(stored) => stored == length,
        None => !fits(length),
    },
))]
pub(super) fn addressable(length: u64) -> Option<usize> {
    if length > usize::MAX as u64 { None } else { Some(length as usize) }
}

/// What the recorded length says. A length that fits is kept in both widths, unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Stated::Missing => recorded is None,
        Stated::TooLong => recorded matches Some(length) && !fits(length),
        Stated::Fits { length, stored } => recorded == Some(length) && stored == length,
    },
))]
pub(super) fn stated(recorded: Option<u64>) -> Stated {
    match recorded {
        None => Stated::Missing,
        Some(length) => match addressable(length) {
            None => Stated::TooLong,
            Some(stored) => Stated::Fits { length, stored },
        },
    }
}
