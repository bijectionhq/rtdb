//! The whole state of a step meter after each call, for a meter of values and for one of counted pairs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::rollover_step::{counted, is_closed, step_index};
#[cfg(verus_keep_ghost)]
use super::carry_step::{held_after, shown_after};
#[cfg(verus_keep_ghost)]
use super::rollover_step::{closed, step_at, wrapped};
use super::turn_step::{Turn, turned};

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a poll at `now` leaves the meter at `position` as it is.
pub open spec fn stands(position: i64, now: i64, closing: bool) -> bool {
    closed(position) || (!closing && step_at(now as int) <= position)
}

/// Whether the step that a poll at `now` ends was closed in time.
pub open spec fn in_time(position: i64, now: i64, closing: bool) -> bool {
    closing || step_at(now as int) == position + 1
}

/// Where a meter stands after a poll at `now`.
pub open spec fn position_after(position: i64, now: i64, closing: bool) -> int {
    if stands(position, now, closing) { position as int }
    else if closing { i64::MAX as int }
    else { step_at(now as int) }
}

}

/// A meter that starts at `now` and has counted nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.previous == empty,
    out.current == empty,
    out.position == step_at(now as int),
))]
pub(super) fn opened<T: Copy>(now: i64, empty: T) -> Turn<T> {
    Turn { previous: empty, current: empty, position: step_index(now) }
}

/// The meter after a poll: what the poll turned it into, or what it `held` where no step ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    turn is None ==> out == held,
    turn matches Some(new) ==> out == new,
))]
fn settled<T>(turn: Option<Turn<T>>, held: Turn<T>) -> Turn<T> {
    match turn {
        None => held,
        Some(new) => new,
    }
}

/// Every field of a meter after a poll at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.position == position_after(position, now, closing),
    stands(position, now, closing) ==> out.previous == previous && out.current == current,
    !stands(position, now, closing) ==> out.previous == shown_after(in_time(position, now, closing), current, empty)
        && out.current == held_after(in_time(position, now, closing), keeps, current, empty),
))]
fn rolled<T: Copy>(position: i64, now: i64, closing: bool, keeps: bool, previous: T, current: T, empty: T) -> Turn<T> {
    settled(turned(position, now, closing, keeps, current, empty), Turn { previous, current, position })
}

/// A meter of values after a poll. What it counted in a step that no poll closed in time is dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.position == position_after(position, now, closing),
    stands(position, now, closing) ==> out.previous == previous && out.current == current,
    !stands(position, now, closing) ==> out.current == empty
        && out.previous == shown_after(in_time(position, now, closing), current, empty),
))]
pub(super) fn values_rolled<T: Copy>(position: i64, now: i64, closing: bool, previous: T, current: T, empty: T) -> Turn<T> {
    rolled(position, now, closing, false, previous, current, empty)
}

/// A meter of counted pairs after a poll. What it counted in a skipped step stays for the next whole step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.position == position_after(position, now, closing),
    stands(position, now, closing) ==> out.previous == previous && out.current == current,
    !stands(position, now, closing) && in_time(position, now, closing) ==> out.previous == current && out.current == empty,
    !stands(position, now, closing) && !in_time(position, now, closing) ==> out.previous == empty && out.current == current,
))]
pub(super) fn pairs_rolled<T: Copy>(
    position: i64, now: i64, closing: bool, previous: (i64, T), current: (i64, T), empty: (i64, T),
) -> Turn<(i64, T)> {
    rolled(position, now, closing, true, previous, current, empty)
}

/// Whether a reader makes the meter roll. A reader of totals never does, and a closed meter has no further step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> step && !closed(position)))]
pub(super) fn reader_rolls(step: bool, position: i64) -> bool {
    step && !is_closed(position)
}

/// The pair of a step in which nothing was counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 0, out.1 == zero))]
pub(super) fn no_values<T>(zero: T) -> (i64, T) {
    (0, zero)
}

/// The pair with one more value, where `sum` already holds that value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == wrapped(count + 1), out.1 == sum))]
pub(super) fn tallied<T>(count: i64, sum: T) -> (i64, T) {
    (counted(count), sum)
}
