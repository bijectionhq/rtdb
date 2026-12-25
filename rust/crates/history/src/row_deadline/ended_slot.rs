//! Whether a deadline has ended because its row showed an erased version: the one question of everything that lists a
//! deadline, fires it, brings it back at a restore or a birth, or writes to its row.
//!
//! A version can hold in a slice of valid time that begins long after an erase took it. So a row can come to show an erased
//! version by the clock alone, at an instant without a record. The question looks at every instant since the arm. A record
//! that writes to the row asks it before its own change and writes the end down, so a slice may be compacted away afterwards.
//! `verification/verus/ended_slot` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The valid time of one stored version of a row, a put or a delete.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Slice {
    /// It holds from `from` until before `until`.
    pub from: i64,
    pub until: i64,
    /// The system time of the commit that wrote it.
    pub written: i64,
    /// The time from which an erase takes it. `i64::MIN` where the mark of the erase is retired: its entry stays while a row
    /// that it names has a deadline, so that erase came before every arm that still stands.
    pub taken: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn least(one: int, other: int) -> int { if one <= other { one } else { other } }

/// The row has the version `slice` at `at`, whatever newer one hides it.
pub open spec fn holds(slice: Slice, at: int) -> bool {
    slice.written <= at && slice.from <= at && at < slice.until
}

/// One of the versions of `slices` from `first` on holds at `at`.
pub open spec fn covered(slices: Seq<Slice>, first: int, at: int) -> bool {
    exists|i: int| first <= i < slices.len() && holds(#[trigger] slices[i], at)
}

/// The version that the row shows at `at`, the newest one that holds, is erased then, as one knows it at `now`. An erase that
/// was committed after `now`, where a restore goes back to, holds from `now` on.
pub open spec fn erased_at(slices: Seq<Slice>, v: int, at: int, now: int) -> bool {
    0 <= v < slices.len() && holds(slices[v], at) && !covered(slices, v + 1, at)
        && (slices[v].taken matches Some(taken) && least(taken as int, now) <= at)
}

pub open spec fn shows_erased(slices: Seq<Slice>, at: int, now: int) -> bool {
    exists|v: int| erased_at(slices, v, at, now)
}

/// The deadline armed at `armed` has ended at `now`.
pub open spec fn ended(armed: int, now: int, slices: Seq<Slice>) -> bool {
    exists|at: int| armed <= at <= now && #[trigger] shows_erased(slices, at, now)
}

}

/// Whether a deadline armed at the time `armed` has ended at `now`, because its row showed an erased version at an instant
/// between them, both included. `slices` are the versions of the row in the order of their commits, the oldest first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ended(armed as int, now as int, slices@)))]
pub fn has_ended(armed: i64, now: i64, slices: &[Slice]) -> bool {
    let mut v = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            v <= slices@.len(),
            forall|w: int, at: int| w < v && armed <= at <= now ==> !#[trigger] erased_at(slices@, w, at, now as int),
        decreases slices@.len() - v,
    ))]
    while v < slices.len() {
        if shown_erased(armed, now, slices, v) {
            #[cfg(verus_keep_ghost)]
            proof! {
                let at = choose|at: int| armed <= at <= now && erased_at(slices@, v as int, at, now as int);
                assert(shows_erased(slices@, at, now as int));
            }
            return true;
        }
        v += 1;
    }
    false
}

/// Whether the row shows the version `v` at an instant from `armed` through `now` at which an erase takes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires v < slices@.len(),
    ensures out <==> exists|at: int| armed <= at <= now && #[trigger] erased_at(slices@, v as int, at, now as int),
))]
fn shown_erased(armed: i64, now: i64, slices: &[Slice], v: usize) -> bool {
    let _ = slices.len();
    let slice = &slices[v];
    let Some(taken) = slice.taken else { return false };
    let taken = if taken < now { taken } else { now };
    let mut at = later(later(armed, taken), later(slice.from, slice.written));
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            v < slices@.len(),
            slices@.len() <= usize::MAX,
            *slice == slices@[v as int],
            slice.taken is Some,
            taken as int == least(slice.taken->0 as int, now as int),
            armed <= at,
            taken <= at,
            slice.from <= at,
            slice.written <= at,
            forall|before: int| armed <= before < at ==> !#[trigger] erased_at(slices@, v as int, before, now as int),
        decreases if slice.until > at { slice.until as int - at as int } else { 0 },
    ))]
    while at <= now && at < slice.until {
        match hidden_until(slices, v + 1, at) {
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(erased_at(slices@, v as int, at as int, now as int)); }
                return true;
            }
            Some(until) => at = until,
        }
    }
    false
}

/// The end of a version from `first` on that holds at `at`, and `None` where none does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first <= slices@.len(),
    ensures
        out is None ==> !covered(slices@, first as int, at as int),
        out matches Some(until) ==> until > at
            && forall|then: int| at <= then < until ==> #[trigger] covered(slices@, first as int, then),
))]
fn hidden_until(slices: &[Slice], first: usize, at: i64) -> Option<i64> {
    let mut i = first;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first <= i <= slices@.len(),
            forall|j: int| first <= j < i ==> !holds(#[trigger] slices@[j], at as int),
        decreases slices@.len() - i,
    ))]
    while i < slices.len() {
        let slice = &slices[i];
        if slice.written <= at && slice.from <= at && at < slice.until {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|then: int| at <= then < slice.until implies #[trigger] covered(slices@, first as int, then) by {
                    assert(holds(slices@[i as int], then));
                }
            }
            return Some(slice.until);
        }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if one >= other { one } else { other }))]
fn later(one: i64, other: i64) -> i64 { if one >= other { one } else { other } }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const FOREVER: i64 = i64::MAX;

    fn slice(from: i64, until: i64, written: i64, taken: Option<i64>) -> Slice { Slice { from, until, written, taken } }

    #[test]
    fn an_erased_version_ends_a_deadline_where_the_row_shows_it() {
        // A holds in [0, 100) and stands. B was erased at 50 and holds in [200, 300).
        let slices = [slice(0, 100, 1, None), slice(200, 300, 2, Some(50))];
        assert!(!has_ended(10, 199, &slices), "erased, but not shown yet");
        assert!(has_ended(10, 200, &slices));
        assert!(has_ended(10, 500, &slices), "it stays ended after the slice");
        assert!(!has_ended(300, 500, &slices), "armed after the row showed it");
    }

    #[test]
    fn an_erase_after_the_version_was_shown_ends_nothing() {
        let slices = [slice(0, 100, 1, Some(150)), slice(100, FOREVER, 2, None)];
        assert!(!has_ended(10, 500, &slices));
        assert!(has_ended(10, 500, &[slice(0, 100, 1, Some(99)), slice(100, FOREVER, 2, None)]));
        assert!(!has_ended(100, 500, &[slice(0, 100, 1, Some(99)), slice(100, FOREVER, 2, None)]));
    }

    #[test]
    fn an_older_version_that_comes_back_ends_the_deadline_then() {
        // Version 10 holds from the start, version 11 hides it in [100, 200), and version 10 is erased at 150.
        let slices = [slice(0, FOREVER, 10, Some(150)), slice(100, 200, 11, None)];
        assert!(!has_ended(100, 199, &slices));
        assert!(has_ended(100, 200, &slices));
        // A later version takes the place of it from 200 on.
        let kept = [slices[0], slices[1], slice(200, FOREVER, 180, None)];
        assert!(!has_ended(100, 400, &kept));
        let late = [slices[0], slices[1], slice(200, FOREVER, 201, None)];
        assert!(has_ended(100, 400, &late), "the row showed the erased version for one instant");
        assert!(!has_ended(201, 400, &late));
    }

    #[test]
    fn an_erase_above_the_cut_of_a_restore_holds_from_the_cut_on() {
        let slices = [slice(0, FOREVER, 1, Some(900))];
        assert!(has_ended(10, 100, &slices));
        assert!(has_ended(100, 100, &slices), "also a deadline of the cut itself");
        assert!(has_ended(10, 100, &[slice(0, FOREVER, 1, Some(i64::MIN))]), "the mark is retired");
    }

    #[test]
    fn a_slice_of_no_instant_shows_nothing() {
        assert!(!has_ended(0, 500, &[slice(100, 100, 1, Some(5)), slice(300, 200, 2, Some(5))]));
    }
}
