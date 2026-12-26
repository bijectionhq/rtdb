//! Which times a time basis holds, and how the nanoseconds of one are written and read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The seconds of Java's `Instant`.
pub open spec fn held(seconds: int) -> bool {
    -31_557_014_167_219_200 <= seconds <= 31_556_889_864_403_199
}

}

/// Whether a time basis holds an instant of this second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held(seconds as int)))]
pub(super) fn is_supported(seconds: i64) -> bool {
    -31_557_014_167_219_200 <= seconds && seconds <= 31_556_889_864_403_199
}

/// The nanoseconds within a second, as the wire holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nanos < 1_000_000_000,
    ensures out == nanos,
))]
pub(super) fn written_nanos(nanos: u32) -> i32 {
    nanos as i32
}

/// The nanoseconds that the wire holds, or none where they are below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(read) ==> read == nanos,
    out is None <==> nanos < 0,
))]
pub(super) fn read_nanos(nanos: i32) -> Option<u32> {
    if nanos >= 0 { Some(nanos as u32) } else { None }
}
