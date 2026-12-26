//! The independent clocks of a live census and the summary installed at genesis.
//! Mounted by `verification/verus/w26_c01_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Clocks {
    pub(super) time: i64,
    pub(super) moment: i64,
}

enum Coordinate { Time, Moment }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn coordinates(time: i64, moment: i64) -> Clocks {
    Clocks { time: time, moment: moment }
}

pub(super) open spec fn fields<A>(at: Clocks, aggregate: A) -> (i64, i64, A) {
    (at.time, at.moment, aggregate)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == coordinates(time, moment)))]
pub(super) fn clocks(time: i64, moment: i64) -> Clocks {
    Clocks { time, moment }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if coordinate is Time { at.time } else { at.moment },
))]
fn coordinate_at(at: Clocks, coordinate: Coordinate) -> i64 {
    match coordinate {
        Coordinate::Time => at.time,
        Coordinate::Moment => at.moment,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at.time))]
pub(super) fn time(at: Clocks) -> i64 {
    coordinate_at(at, Coordinate::Time)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at.moment))]
pub(super) fn moment_time(at: Clocks) -> i64 {
    coordinate_at(at, Coordinate::Moment)
}

/// The empty census predates every possible row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == i64::MIN))]
fn origin() -> i64 {
    i64::MIN
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == coordinates(i64::MIN, i64::MIN)))]
fn initial_clocks() -> Clocks {
    clocks(origin(), origin())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fields(at, aggregate)))]
fn summary_fields<A>(at: Clocks, aggregate: A) -> (i64, i64, A) {
    (time(at), moment_time(at), aggregate)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (i64::MIN, i64::MIN, aggregate)))]
pub(super) fn genesis<A>(aggregate: A) -> (i64, i64, A) {
    summary_fields(initial_clocks(), aggregate)
}
