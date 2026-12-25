//! At which instants a series read looks, and which changes of a series reach it.
//!
//! A sample holds at its own instant alone. A read of all times or of a window takes the samples whose instant lies there. A
//! read at an instant takes the latest one that is seen up to it, however far back, and a read of the present also the first
//! one behind it, since that one ends the answer. A gap is no answer and no fault: the read says nothing of it, and what it
//! depends on holds the gap, so that a sample that comes into it is met.
//!
//! `verification/verus/series_window` mounts this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::ptr_arg, reason = "The contracts speak of the vector that a read keeps.")]

use crate::{filter::ValidSelect, instant::extent};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{filter::valid::admitted, instant::within, model::ValidTime};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// The first and the last instant, and whether the walk begins at the last.
pub(super) type Probe = (i64, i64, bool);

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The valid time of a sample: `Sample::into_row`.
pub open spec fn instant(at: i64) -> ValidTime {
    ValidTime { from: at, to: if at < i64::MAX { Some((at + 1) as i64) } else { None } }
}

pub open spec fn over(probe: Option<(i64, i64, bool)>) -> Option<(i64, i64)> {
    match probe { Some(probe) => Some((probe.0, probe.1)), None => None }
}

/// `back` is the latest start up to `t`.
pub open spec fn back_of(starts: spec_fn(i64) -> bool, t: i64, back: Option<i64>) -> bool {
    match back {
        Some(found) => found <= t && starts(found) && forall|at: i64| #[trigger] starts(at) && at <= t ==> at <= found,
        None => forall|at: i64| #[trigger] starts(at) ==> t < at,
    }
}

/// `ahead` is the first start behind `t`.
pub open spec fn ahead_of(starts: spec_fn(i64) -> bool, t: i64, ahead: Option<i64>) -> bool {
    match ahead {
        Some(found) => t < found && starts(found) && forall|at: i64| #[trigger] starts(at) && t < at ==> found <= at,
        None => forall|at: i64| #[trigger] starts(at) ==> at <= t,
    }
}

pub open spec fn listed(times: Seq<i64>) -> spec_fn(i64) -> bool { |at: i64| times.contains(at) }

}

/// Where the read of one series looks, in the order in which it looks.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out.0 matches Some(probe) ==> probe.0 <= probe.1,
        out.1 matches Some(probe) ==> probe.0 <= probe.1,
        match valid {
            ValidSelect::At(t) => {
                &&& forall|at: i64| #[trigger] within(over(out.0), at) == (at <= t)
                &&& (out.0 matches Some(probe) ==> probe.2)
                &&& out.1 is None
            },
            ValidSelect::Present(t) => {
                &&& forall|at: i64| #[trigger] within(over(out.0), at) == (at <= t)
                &&& forall|at: i64| #[trigger] within(over(out.1), at) == (t < at)
                &&& (out.0 matches Some(probe) ==> probe.2)
                &&& (out.1 matches Some(probe) ==> !probe.2)
            },
            _ => {
                &&& forall|at: i64| #[trigger] within(over(out.0), at) == admitted(valid, instant(at))
                &&& (out.0 matches Some(probe) ==> !probe.2)
                &&& out.1 is None
            },
        },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(super) fn probes(valid: ValidSelect) -> (Option<Probe>, Option<Probe>) {
    match valid {
        ValidSelect::All => (Some((i64::MIN, i64::MAX, false)), None),
        ValidSelect::Overlaps(window) => match extent(window.from, window.to) {
            Some((first, last)) => (Some((first, last, false)), None),
            None => (None, None),
        },
        ValidSelect::At(t) => (Some((i64::MIN, t, true)), None),
        ValidSelect::Present(t) => (Some((i64::MIN, t, true)), if t < i64::MAX { Some((t + 1, i64::MAX, false)) } else { None }),
    }
}

/// The latest of the instants up to `t`, and the first one behind it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures back_of(listed(times@), t, out.0), ahead_of(listed(times@), t, out.1),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
pub(super) fn around(times: &Vec<i64>, t: i64) -> (Option<i64>, Option<i64>) {
    let mut back: Option<i64> = None;
    let mut ahead: Option<i64> = None;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= times@.len(),
            back matches Some(found) ==> found <= t && times@.contains(found),
            ahead matches Some(found) ==> t < found && times@.contains(found),
            forall|k: int| 0 <= k < i && #[trigger] times@[k] <= t ==> (back matches Some(found) && times@[k] <= found),
            forall|k: int| 0 <= k < i && t < #[trigger] times@[k] ==> (ahead matches Some(found) && found <= times@[k]),
        decreases times@.len() - i,
    ))]
    while i < times.len() {
        let at = times[i];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(times@.contains(at)) by { assert(times@[i as int] == at); } }
        if at <= t {
            let nearer = match back { Some(found) => found < at, None => true };
            if nearer { back = Some(at); }
        } else {
            let nearer = match ahead { Some(found) => at < found, None => true };
            if nearer { ahead = Some(at); }
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        let starts = listed(times@);
        assert forall|at: i64| #[trigger] starts(at) implies
            (at <= t ==> (back matches Some(found) && at <= found)) && (t < at ==> (ahead matches Some(found) && found <= at)) by {
            assert(times@.contains(at));
            let k = choose|k: int| 0 <= k < times@.len() && times@[k] == at;
            assert(times@[k] == at);
        }
        if let Some(found) = back { assert(starts(found)); }
        if let Some(found) = ahead { assert(starts(found)); }
    }
    (back, ahead)
}

/// The instants that the answer over one series depends on. A read at an instant depends on the gap between the sample that it
/// shows and that instant, and the present on the one up to the next sample too.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures forall|at: i64| #[trigger] within(out, at) == match valid {
        ValidSelect::At(t) => at <= t && (back matches Some(found) ==> found <= at),
        ValidSelect::Present(_) => (back matches Some(found) ==> found <= at) && (ahead matches Some(found) ==> at <= found),
        _ => admitted(valid, instant(at)),
    },
))]
pub(super) fn dependency(valid: ValidSelect, back: Option<i64>, ahead: Option<i64>) -> Option<(i64, i64)> {
    let first = match back { Some(found) => found, None => i64::MIN };
    match valid {
        ValidSelect::All => Some((i64::MIN, i64::MAX)),
        ValidSelect::Overlaps(window) => extent(window.from, window.to),
        ValidSelect::At(t) => Some((first, t)),
        ValidSelect::Present(_) => Some((first, match ahead { Some(found) => found, None => i64::MAX })),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (exists|at: i64| #[trigger] within(Some(a), at) && within(Some(b), at)),
))]
pub(super) fn touches(a: (i64, i64), b: (i64, i64)) -> bool {
    let first = if a.0 < b.0 { b.0 } else { a.0 };
    let out = first <= a.1 && first <= b.1;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if out { assert(within(Some(a), first) && within(Some(b), first)); }
    }
    out
}

/// Whether the present answer of one series is still that of `commit`: no sample that the read met begins in between.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures forall|starts: spec_fn(i64) -> bool| #[trigger] ahead_of(starts, t, ahead) ==>
        out == (forall|at: i64| #[trigger] starts(at) && t < at ==> commit < at),
))]
pub(super) fn holds_until(t: i64, ahead: Option<i64>, commit: i64) -> bool {
    let out = match ahead { Some(found) => commit < found, None => true };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|starts: spec_fn(i64) -> bool| #[trigger] ahead_of(starts, t, ahead) implies
            out == (forall|at: i64| #[trigger] starts(at) && t < at ==> commit < at) by {
            if let Some(found) = ahead { assert(starts(found)); }
        }
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::model::ValidTime;

    const MIN: i64 = i64::MIN;
    const MAX: i64 = i64::MAX;

    fn window(from: i64, to: Option<i64>) -> ValidSelect { ValidSelect::Overlaps(ValidTime { from, to }) }

    #[test]
    fn a_window_leaves_out_its_end_and_a_present_has_both_sides() {
        assert_eq!(probes(window(3, Some(5))), (Some((3, 4, false)), None));
        assert_eq!([probes(window(3, Some(3))), probes(window(3, None))], [(None, None), (Some((3, MAX, false)), None)]);
        assert_eq!(probes(ValidSelect::At(7)), (Some((MIN, 7, true)), None));
        assert_eq!(probes(ValidSelect::Present(7)), (Some((MIN, 7, true)), Some((8, MAX, false))));
        assert_eq!(probes(ValidSelect::Present(MAX)), (Some((MIN, MAX, true)), None));
    }

    #[test]
    fn an_answer_depends_on_the_gap_that_it_passed() {
        assert_eq!([around(&vec![20, 5, 3], 10), around(&vec![10], 10), around(&vec![], 10)], [(Some(5), Some(20)), (Some(10), None), (None, None)]);
        assert_eq!(dependency(ValidSelect::At(10), Some(5), Some(20)), Some((5, 10)));
        assert_eq!(dependency(ValidSelect::Present(10), Some(5), Some(20)), Some((5, 20)));
        assert_eq!(dependency(ValidSelect::Present(10), None, None), Some((MIN, MAX)));
        assert!(touches((5, 10), (10, 12)) && touches((5, 10), (0, 20)) && !touches((5, 10), (11, 12)) && !touches((5, 10), (0, 4)));
        assert!(holds_until(10, Some(20), 19) && !holds_until(10, Some(20), 20) && holds_until(10, None, MAX));
    }
}
