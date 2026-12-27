//! When a step meter rolls over, what the step that ended keeps, and how a count and an observed total go on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of the step that a meter counts in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rollover {
    /// It goes on.
    Stay,
    /// It is the last whole step, and its value is what the meter now shows.
    Carry,
    /// At least one step without a poll came after it, so the last whole step has no value.
    Skip,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The step of one minute that an instant lies in. The minute before the epoch belongs to step 0, as the one after it.
pub open spec fn step_at(ms: int) -> int {
    if ms >= 0 { ms / 60_000 } else { -((-ms) / 60_000) }
}

/// A closed meter stands at the last position and never rolls again.
pub open spec fn closed(position: i64) -> bool { position == i64::MAX }

/// The sum as a counter of 64 bits holds it.
pub open spec fn wrapped(sum: int) -> int {
    if sum > i64::MAX { sum - 0x1_0000_0000_0000_0000 }
    else if sum < i64::MIN { sum + 0x1_0000_0000_0000_0000 }
    else { sum }
}

pub open spec fn larger(one: u64, other: u64) -> u64 { if one < other { other } else { one } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == step_at(now_millis as int)))]
pub(super) fn step_index(now_millis: i64) -> i64 {
    if now_millis >= 0 {
        (now_millis as u64 / 60_000) as i64
    } else {
        // The lowest instant has no opposite, so one is added before the sign changes and taken back after it.
        let distance = (-(now_millis + 1)) as u64 + 1;
        -((distance / 60_000) as i64)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> closed(position)))]
pub(super) fn is_closed(position: i64) -> bool {
    position == i64::MAX
}

/// What a poll in `step` does with the step at `position`. The close takes the step that is still open as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stay <==> closed(position) || (!closing && step <= position),
        out is Carry <==> !closed(position) && (closing || step == position + 1),
        out is Skip <==> !closed(position) && !closing && step > position + 1,
))]
pub(super) fn rollover(position: i64, step: i64, closing: bool) -> Rollover {
    if is_closed(position) {
        Rollover::Stay
    } else if closing {
        Rollover::Carry
    } else if step <= position {
        Rollover::Stay
    } else if step == position + 1 {
        Rollover::Carry
    } else {
        Rollover::Skip
    }
}

/// Where a meter stands once it rolled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        closing ==> closed(out),
        !closing ==> out == step,
))]
pub(super) fn next_position(step: i64, closing: bool) -> i64 {
    if closing { i64::MAX } else { step }
}

/// What a total grew by since it was last observed. One that went back grew by nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if total > observed { total - observed } else { 0 },
))]
pub(super) fn growth(observed: u64, total: u64) -> u64 {
    if total > observed { total - observed } else { 0 }
}

/// The highest total observed, from which the next growth counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == larger(observed, total)))]
pub(super) fn highest(observed: u64, total: u64) -> u64 {
    if observed < total { total } else { observed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == wrapped(one + other)))]
pub(super) fn wrapping_sum(one: i64, other: i64) -> i64 {
    let sum = one as i128 + other as i128;
    if sum > i64::MAX as i128 {
        (sum - 0x1_0000_0000_0000_0000) as i64
    } else if sum < i64::MIN as i128 {
        (sum + 0x1_0000_0000_0000_0000) as i64
    } else {
        sum as i64
    }
}

/// The number of values with one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == wrapped(count + 1)))]
pub(super) fn counted(count: i64) -> i64 {
    if count == i64::MAX { i64::MIN } else { count + 1 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_step_and_a_sum_are_those_of_the_machine_operators() {
        for now in [i64::MIN, i64::MIN + 1, -60_001, -60_000, -59_999, -1, 0, 1, 59_999, 60_000, 60_001, i64::MAX] {
            assert_eq!(step_index(now), now / 60_000);
            assert_eq!(counted(now), now.wrapping_add(1));
            for other in [i64::MIN, -1, 0, 1, i64::MAX] {
                assert_eq!(wrapping_sum(now, other), now.wrapping_add(other));
            }
        }
    }
}
