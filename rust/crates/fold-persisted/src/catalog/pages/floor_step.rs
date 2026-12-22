//! Every move of a catalog's history floor.
//!
//! The floor is the first time from which the files of the catalog hold every version. A merge drops what ended before it,
//! so a floor that fell would serve a history with versions missing. An image records the floor of its cut. Between two
//! images a later floor stands beside the recorded one, and the next image records it.
//!
//! The Verus area `compaction_step` mounts this file. Its law `no_rewrite_dropped_from_the_floor_on` says what a history
//! has from it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The floor of a catalog: the one raised since its image, else the one its image records, else the first time.
pub open spec fn floor_is(live: Option<i64>, recorded: Option<i64>) -> i64 {
    match live {
        Some(at) => at,
        None => match recorded { Some(at) => at, None => i64::MIN },
    }
}

pub open spec fn later(left: i64, right: i64) -> i64 { if left < right { right } else { left } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == floor_is(live, recorded)))]
pub(super) fn floor(live: Option<i64>, recorded: Option<i64>) -> i64 {
    match live {
        Some(at) => at,
        None => match recorded { Some(at) => at, None => i64::MIN },
    }
}

/// What stands beside the recorded floor once the floor is asked to rise to `time`: it rises, or stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures floor_is(out, recorded) == later(floor_is(live, recorded), time),
))]
pub(super) fn raised(live: Option<i64>, recorded: Option<i64>, time: i64) -> Option<i64> {
    if time > floor(live, recorded) { Some(time) } else { live }
}

/// What the next image records, with nothing left beside it: the same floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures floor_is(None, out) == floor_is(live, recorded)))]
pub(super) fn recorded(live: Option<i64>, recorded: Option<i64>) -> Option<i64> {
    if live.is_some() { live } else { recorded }
}

/// Where a root asks the floor to rise: to the start of the window, and no further than the oldest pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= start, pin is Some ==> out <= pin->Some_0, out == start || pin == Some(out),
))]
pub(super) fn trailing(start: i64, pin: Option<i64>) -> i64 {
    match pin {
        Some(at) => if at < start { at } else { start },
        None => start,
    }
}
