//! Where a time zone region stands behind a timestamp, and the instant that an offset gives.
//!
//! `verification/verus/w29_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The brackets of a region stand around its name.
pub open spec fn region_end(end: int, name: int) -> int { end + name + 2 }

pub open spec fn utc_of(local: int, east: int) -> int { local - east }

}

/// A bracket behind the date, the clock and the offset opens a region.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> next == Some(91u8)))]
pub(super) fn opens_region(next: Option<u8>) -> bool {
    match next {
        Some(byte) => byte == b'[',
        None => false,
    }
}

/// The first byte behind a region whose name has `name` bytes. No text is long enough for the last answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    region_end(end as int, name as int) <= usize::MAX ==> out as int == region_end(end as int, name as int),
    region_end(end as int, name as int) > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn behind_region(end: usize, name: usize) -> usize {
    if name <= usize::MAX - 2 && end <= usize::MAX - 2 - name {
        end + name + 2
    } else {
        usize::MAX
    }
}

/// A timestamp is the whole text, so nothing may stand behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> end == length))]
pub(super) fn reads_whole(end: usize, length: usize) -> bool {
    end == length
}

/// The second in UTC of a local second that lies `east` seconds east of it. Past the ends of the range stands the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    i64::MIN <= utc_of(local as int, east as int) <= i64::MAX ==> out as int == utc_of(local as int, east as int),
    utc_of(local as int, east as int) < i64::MIN ==> out == i64::MIN,
    utc_of(local as int, east as int) > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn utc_second(local: i64, east: i32) -> i64 {
    let shift = east as i64;
    if shift > 0 && local < i64::MIN + shift {
        i64::MIN
    } else if shift < 0 && local > i64::MAX + shift {
        i64::MAX
    } else {
        local - shift
    }
}
