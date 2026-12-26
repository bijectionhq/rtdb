//! The whole state of a step meter through its life: started, credited, stepped and shown.
//!
//! A meter of values also holds a total, which no poll changes. A meter of counted pairs is its [`Turn`] alone.
//!
//! `verification/verus/w25_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::carry_step::shown_after;
use super::carry_step::reading;
#[cfg(verus_keep_ghost)]
use super::counter_step::{in_time, position_after, stands};
use super::counter_step::{no_values, opened, pairs_rolled, tallied, values_rolled};
#[cfg(verus_keep_ghost)]
use super::rollover_step::{step_at, wrapped};
use super::turn_step::Turn;

/// A meter of values. `total` is what it counted since it started, and the other fields are its [`Turn`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Meter<T> {
    pub(super) total: T,
    pub(super) current: T,
    pub(super) previous: T,
    pub(super) position: i64,
}

/// A meter that starts at `now` and has counted nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.total == zero,
    out.current == zero,
    out.previous == zero,
    out.position == step_at(now as int),
))]
pub(super) fn started<T: Copy>(now: i64, zero: T) -> Meter<T> {
    let turn = opened(now, zero);
    Meter { total: zero, current: turn.current, previous: turn.previous, position: turn.position }
}

/// The meter once a value was added to its total and to its open step. The step that ended keeps its value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.total == total,
    out.current == current,
    out.previous == meter.previous,
    out.position == meter.position,
))]
pub(super) fn credited<T: Copy>(meter: Meter<T>, total: T, current: T) -> Meter<T> {
    Meter { total, current, previous: meter.previous, position: meter.position }
}

/// The meter with the steps of `turn` and its own total.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.total == total,
    out.current == turn.current,
    out.previous == turn.previous,
    out.position == turn.position,
))]
fn turned_to<T>(total: T, turn: Turn<T>) -> Meter<T> {
    Meter { total, current: turn.current, previous: turn.previous, position: turn.position }
}

/// The meter after a poll at `now`. Whatever becomes of its step, its total stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.total == meter.total,
    out.position == position_after(meter.position, now, closing),
    stands(meter.position, now, closing) ==> out.previous == meter.previous && out.current == meter.current,
    !stands(meter.position, now, closing) ==> out.current == zero
        && out.previous == shown_after(in_time(meter.position, now, closing), meter.current, zero),
))]
pub(super) fn stepped<T: Copy>(meter: Meter<T>, now: i64, closing: bool, zero: T) -> Meter<T> {
    turned_to(meter.total, values_rolled(meter.position, now, closing, meter.previous, meter.current, zero))
}

/// What a reader gets: the last whole step, or the total.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if step { meter.previous } else { meter.total }))]
pub(super) fn shown<T: Copy>(meter: Meter<T>, step: bool) -> T {
    reading(step, meter.previous, meter.total)
}

/// A meter of counted pairs that starts at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.previous.0 == 0,
    out.previous.1 == zero,
    out.current.0 == 0,
    out.current.1 == zero,
    out.position == step_at(now as int),
))]
pub(super) fn tally_started<T: Copy>(now: i64, zero: T) -> Turn<(i64, T)> {
    opened(now, no_values(zero))
}

/// The meter once one more value came, where `sum` already holds that value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.current.0 == wrapped(turn.current.0 + 1),
    out.current.1 == sum,
    out.previous == turn.previous,
    out.position == turn.position,
))]
pub(super) fn tally_credited<T: Copy>(turn: &Turn<(i64, T)>, sum: T) -> Turn<(i64, T)> {
    Turn { previous: turn.previous, current: tallied(turn.current.0, sum), position: turn.position }
}

/// The meter after a poll at `now`. The pair of a step that no poll closed in time stays for the next whole one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.position == position_after(turn.position, now, closing),
    stands(turn.position, now, closing) ==> out.previous == turn.previous && out.current == turn.current,
    !stands(turn.position, now, closing) && in_time(turn.position, now, closing) ==> out.previous == turn.current
        && out.current.0 == 0 && out.current.1 == zero,
    !stands(turn.position, now, closing) && !in_time(turn.position, now, closing) ==> out.current == turn.current
        && out.previous.0 == 0 && out.previous.1 == zero,
))]
pub(super) fn tally_stepped<T: Copy>(turn: &Turn<(i64, T)>, now: i64, closing: bool, zero: T) -> Turn<(i64, T)> {
    pairs_rolled(turn.position, now, closing, turn.previous, turn.current, no_values(zero))
}

/// The pair of the last whole step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == turn.previous))]
pub(super) fn tally_shown<T: Copy>(turn: &Turn<(i64, T)>) -> (i64, T) {
    turn.previous
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn no_poll_changes_a_total() {
        let meter = credited(started(0, 0u64), 7, 7);
        for (now, closing) in [(1, false), (60_000, false), (600_000, false), (1, true)] {
            let after = stepped(meter, now, closing, 0);
            assert_eq!(shown(after, false), 7);
            assert_eq!(shown(after, true), if now == 60_000 || closing { 7 } else { 0 });
        }
    }

    #[test]
    fn a_skipped_step_keeps_its_pair_for_the_next_whole_one() {
        let turn = tally_credited(&tally_started(0, 0i64), 9);
        let skipped = tally_stepped(&turn, 180_000, false, 0);
        assert_eq!((tally_shown(&skipped), skipped.current), ((0, 0), (1, 9)));
        assert_eq!(tally_shown(&tally_stepped(&skipped, 240_000, false, 0)), (1, 9));
    }
}
