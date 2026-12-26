//! Everything that a step meter becomes when it is polled, and what an observed total adds to its counter.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::carry_step::{ended, going_on};
#[cfg(verus_keep_ghost)]
use super::carry_step::{held_after, shown_after};
use super::rollover_step::{Rollover, growth, highest, next_position, rollover, step_index};
#[cfg(verus_keep_ghost)]
use super::rollover_step::{closed, larger, step_at};

/// The state of a meter after a poll that closed its step.
pub(super) struct Turn<T> {
    pub(super) previous: T,
    pub(super) current: T,
    pub(super) position: i64,
}

/// What an observation adds, and the total that the next one is measured from.
pub(super) struct Observation {
    pub(super) grown: u64,
    pub(super) highest: u64,
}

/// Whether the step that ended has a value. Nothing where no step ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> what is Stay,
    out == Some(true) <==> what is Carry,
))]
fn carried(what: Rollover) -> Option<bool> {
    match what {
        Rollover::Stay => None,
        Rollover::Carry => Some(true),
        Rollover::Skip => Some(false),
    }
}

/// The meter at `position` after a poll at `now`, or nothing where its step goes on. A meter that `keeps` takes along what it
/// counted in a step that no poll closed in time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> closed(position) || (!closing && step_at(now as int) <= position),
    out matches Some(turn) ==> turn.previous
        == shown_after(closing || step_at(now as int) == position + 1, current, empty),
    out matches Some(turn) ==> turn.current
        == held_after(closing || step_at(now as int) == position + 1, keeps, current, empty),
    out matches Some(turn) ==> turn.position == if closing { i64::MAX as int } else { step_at(now as int) },
))]
pub(super) fn turned<T: Copy>(position: i64, now: i64, closing: bool, keeps: bool, current: T, empty: T) -> Option<Turn<T>> {
    let step = step_index(now);
    match carried(rollover(position, step, closing)) {
        None => None,
        Some(carries) => Some(Turn {
            previous: ended(carries, current, empty),
            current: going_on(carries, keeps, current, empty),
            position: next_position(step, closing),
        }),
    }
}

/// What a `total` adds to a counter that has seen `observed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.highest == larger(observed, total),
    out.highest == observed + out.grown,
))]
pub(super) fn observation(observed: u64, total: u64) -> Observation {
    Observation { grown: growth(observed, total), highest: highest(observed, total) }
}
