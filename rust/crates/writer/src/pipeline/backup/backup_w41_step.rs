//! The time at which a cursor pin holds history.
//!
//! `verification/verus/w41_c01_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time of a cursor. The one before the first commit has none, and stands before every time.
pub open spec fn standing_at(time: Option<i64>) -> i64 {
    match time {
        Some(time) => time,
        None => i64::MIN,
    }
}

}

/// The time that the pin of a cursor holds, which is the time of the commit that the cursor names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing_at(time)))]
pub(super) fn held_time(time: Option<i64>) -> i64 {
    match time {
        Some(time) => time,
        None => i64::MIN,
    }
}
