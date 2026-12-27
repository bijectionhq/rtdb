//! From when an undated lane holds history, and whether the lane tells the time of the projected floor.
//!
//! `verification/verus/w36_c05_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the recorded time of a floor comes from.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FloorTime {
    /// The lane stands at the floor and tells its time, or that it has none.
    Told(Option<i64>),
    /// The floor lies elsewhere, so its time is still to be read.
    Unread,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A lane without a time holds everything.
pub(crate) open spec fn holds_from(recorded: Option<i64>) -> i64 {
    match recorded {
        Some(time) => time,
        None => i64::MIN,
    }
}

/// Whether the lane stands at `position`.
pub(crate) open spec fn stands_at(lane: Option<(u64, Option<i64>)>, position: u64) -> bool {
    match lane {
        Some((after, _)) => after == position,
        None => false,
    }
}

}

/// The time from which a lane holds history. One without a recorded time holds all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds_from(recorded)))]
pub(super) fn held_from(recorded: Option<i64>) -> i64 {
    match recorded {
        Some(time) => time,
        None => i64::MIN,
    }
}

/// The recorded time of the floor at `position`, as far as the lane tells it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Told <==> stands_at(lane, position),
    out matches FloorTime::Told(time) ==> lane == Some((position, time)),
))]
pub(super) fn floor_time(lane: Option<(u64, Option<i64>)>, position: u64) -> FloorTime {
    match lane {
        Some((after, time)) => if after == position { FloorTime::Told(time) } else { FloorTime::Unread },
        None => FloorTime::Unread,
    }
}
