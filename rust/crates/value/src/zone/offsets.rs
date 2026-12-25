//! Which offset is in force at an instant, and which one a local clock reading takes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ascending(transitions: Seq<(i64, i32)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < transitions.len() ==> (#[trigger] transitions[i]).0 < (#[trigger] transitions[j]).0
}

/// The transition `at` is the last one at or before `second`.
pub open spec fn last_by(transitions: Seq<(i64, i32)>, second: i64, at: int) -> bool {
    0 <= at < transitions.len() && transitions[at].0 <= second
        && forall|later: int| at < later < transitions.len() ==> second < (#[trigger] transitions[later]).0
}

} // verus!

/// The offset after the last of the ascending `transitions` at or before `second`, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ascending(transitions@) ==> match out {
    Some(offset) => exists|at: int| #[trigger] last_by(transitions@, second, at) && offset == transitions@[at].1,
    None => forall|at: int| 0 <= at < transitions@.len() ==> second < (#[trigger] transitions@[at]).0,
}))]
pub(super) fn in_force(transitions: &[(i64, i32)], second: i64) -> Option<i32> {
    let (mut low, mut high) = (0usize, transitions.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= transitions@.len(),
            ascending(transitions@) ==> {
                &&& forall|at: int| 0 <= at < low ==> (#[trigger] transitions@[at]).0 <= second
                &&& forall|at: int| high <= at < transitions@.len() ==> second < (#[trigger] transitions@[at]).0
            },
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        if transitions[middle].0 <= second { low = middle + 1; } else { high = middle; }
    }
    if low == 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if ascending(transitions@) { assert(last_by(transitions@, second, low - 1)); }
    }
    Some(transitions[low - 1].1)
}

/// The offset that a local reading takes between the one in force before it and the one after it. `before_shows` and
/// `after_shows` say whether a clock at that offset showed the reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    before_shows && !after_shows ==> out == before,
    !before_shows && after_shows ==> out == after,
    !before_shows && !after_shows ==> out == before,
    before_shows && after_shows ==> out == (if preferred == Some(after) { after } else { before }),
))]
pub(super) fn chosen(before: i32, after: i32, before_shows: bool, after_shows: bool, preferred: Option<i32>) -> i32 {
    let asked = match preferred {
        Some(offset) => offset == after,
        None => false,
    };
    if after_shows && (!before_shows || asked) { after } else { before }
}

/// Whether no clock showed `local`, because the transition at `second` moved the clock past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (second + before <= local < second + after)))]
pub(super) fn skips(second: i64, before: i32, after: i32, local: i64) -> bool {
    let passed = local as i128 - second as i128;
    before as i128 <= passed && passed < after as i128
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_offset_in_force_is_that_of_the_last_transition() {
        let transitions = [(-5, 1), (0, 2), (7, 3)];
        for second in -8..10 {
            let expected = transitions.iter().rev().find(|(at, _)| *at <= second).map(|(_, offset)| *offset);
            assert_eq!(in_force(&transitions, second), expected);
        }
        assert_eq!(in_force(&[], 0), None);
        assert_eq!([99, 100, 109, 110].map(|local| skips(100, 0, 10, local)), [false, true, true, false]);
        assert!(!skips(100, 10, 0, 105), "an overlap skips nothing");
    }
}
