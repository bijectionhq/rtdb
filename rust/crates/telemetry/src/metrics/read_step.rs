//! What a reader makes of a meter of values: the poll that its look counts as, and the value that it gets.
//!
//! `verification/verus/w26_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::carry_step::shown_after;
use super::counter_step::reader_rolls;
#[cfg(verus_keep_ghost)]
use super::counter_step::{in_time, position_after, stands};
use super::sample_step::{Meter, shown, started, stepped, tally_shown, tally_stepped};
use super::turn_step::{Observation, Turn, observation};
#[cfg(verus_keep_ghost)]
use super::rollover_step::{larger, step_at};

/// The meter that a reader leaves behind, and what it was told.
pub(super) struct Reading<T> {
    pub(super) meter: Meter<T>,
    pub(super) value: T,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The last whole step as a reader at `now` finds it. A step that no poll closed in time is empty.
pub(super) open spec fn last_step<T>(meter: Meter<T>, now: i64, zero: T) -> T {
    if stands(meter.position, now, false) { meter.previous }
    else { shown_after(in_time(meter.position, now, false), meter.current, zero) }
}

/// What the open step holds once a reader at `now` looked.
pub(super) open spec fn open_step<T>(meter: Meter<T>, now: i64, zero: T) -> T {
    if stands(meter.position, now, false) { meter.current } else { zero }
}

}

/// The meter after the look of a reader at `now`. A reader of steps counts as a poll, and a reader of totals changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.total == meter.total,
    !step ==> out == meter,
    step ==> out.position == position_after(meter.position, now, false),
    step ==> out.previous == last_step(meter, now, zero),
    step ==> out.current == open_step(meter, now, zero),
))]
pub(super) fn looked_at<T: Copy>(meter: Meter<T>, now: i64, step: bool, zero: T) -> Meter<T> {
    if reader_rolls(step, meter.position) { stepped(meter, now, false, zero) } else { meter }
}

/// The value that a reader at `now` gets, with the meter that it leaves behind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.value == if step { last_step(meter, now, zero) } else { meter.total },
    out.meter.total == meter.total,
    !step ==> out.meter == meter,
    step ==> out.meter.position == position_after(meter.position, now, false),
    step ==> out.meter.previous == last_step(meter, now, zero),
    step ==> out.meter.current == open_step(meter, now, zero),
))]
pub(super) fn read<T: Copy>(meter: Meter<T>, now: i64, step: bool, zero: T) -> Reading<T> {
    let after = looked_at(meter, now, step, zero);
    report(after, step)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.meter == meter,
    out.value == if step { meter.previous } else { meter.total },
))]
fn report<T: Copy>(meter: Meter<T>, step: bool) -> Reading<T> {
    Reading { meter, value: shown(meter, step) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == 0,
    out.1.position == step_at(now as int),
    out.1.total == zero && out.1.current == zero && out.1.previous == zero,
))]
pub(super) fn initial_observation<T: Copy>(now: i64, zero: T) -> (u64, Meter<T>) {
    (0, started(now, zero))
}

/// Credit the difference before replacing the high-water mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 == larger(previous, total),
    out.0 + previous == out.1,
))]
pub(super) fn observed_change(previous: u64, total: u64) -> (u64, u64) {
    let Observation { grown, highest } = observation(previous, total);
    (grown, highest)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn last_pair<T>(turn: Turn<(i64, T)>, now: i64, closing: bool, zero: T) -> (i64, T) {
    if stands(turn.position, now, closing) { turn.previous }
    else if in_time(turn.position, now, closing) { turn.current }
    else { (0, zero) }
}

pub(super) open spec fn open_pair<T>(turn: Turn<(i64, T)>, now: i64, closing: bool, zero: T) -> (i64, T) {
    if !stands(turn.position, now, closing) && in_time(turn.position, now, closing) { (0, zero) }
    else { turn.current }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.position == position_after(turn.position, now, closing),
    out.previous == last_pair(*turn, now, closing, zero),
    out.current == open_pair(*turn, now, closing, zero),
))]
fn tally_at<T: Copy>(turn: &Turn<(i64, T)>, now: i64, closing: bool, zero: T) -> Turn<(i64, T)> {
    tally_stepped(turn, now, closing, zero)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == turn,
    out.1 == turn.previous,
))]
fn report_tally<T: Copy>(turn: Turn<(i64, T)>) -> (Turn<(i64, T)>, (i64, T)) {
    let value = tally_shown(&turn);
    (turn, value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0.position == position_after(turn.position, now, closing),
    out.0.previous == last_pair(*turn, now, closing, zero),
    out.0.current == open_pair(*turn, now, closing, zero),
    out.1 == out.0.previous,
))]
pub(super) fn read_tally<T: Copy>(turn: &Turn<(i64, T)>, now: i64, closing: bool, zero: T) -> (Turn<(i64, T)>, (i64, T)) {
    report_tally(tally_at(turn, now, closing, zero))
}
