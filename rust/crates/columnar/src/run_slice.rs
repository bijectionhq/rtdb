//! Which runs of a run-end encoded column hold a slice of its rows, and where they end in the slice.
//!
//! A run ends behind its last row, so the ends rise. The runs of a slice are those that end behind its first row, up to
//! the first one that reaches its end. The first and the last of them may hold rows outside, which the slice cuts off.
//! `verification/verus/run_slice` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type EndOf<T> = spec_fn(T) -> int;

/// `end_of` answers according to `meaning`.
pub open spec fn reads_end<T, E: Fn(&T) -> usize>(end_of: E, meaning: EndOf<T>) -> bool {
    forall|run: &T, said: usize| #[trigger] call_ensures(end_of, (run,), said) ==> said == meaning(*run)
}

/// Each run ends behind the one before it.
pub open spec fn rising<T>(ends: Seq<T>, meaning: spec_fn(T) -> int) -> bool {
    forall|i: int, j: int| 0 <= i < j < ends.len() ==> meaning(#[trigger] ends[i]) < meaning(#[trigger] ends[j])
}

/// The runs `first..stop` are those that hold a row of `start..end`, and they hold all of these rows.
pub open spec fn selects<T>(ends: Seq<T>, meaning: spec_fn(T) -> int, start: int, end: int, first: int, stop: int) -> bool {
    &&& 0 <= first < stop <= ends.len()
    &&& forall|i: int| 0 <= i < first ==> meaning(#[trigger] ends[i]) <= start
    &&& forall|i: int| first <= i < stop ==> start < meaning(#[trigger] ends[i])
    &&& forall|i: int| first <= i < stop - 1 ==> meaning(#[trigger] ends[i]) < end
    &&& end <= meaning(ends[stop - 1])
}

/// The end of a run, cut to `start..end` and counted from `start`.
pub open spec fn within(run_end: int, start: int, end: int) -> int { (if run_end < end { run_end } else { end }) - start }

}

/// The runs that hold the rows `start..end`. No runs hold no rows. `None` where the last run ends before `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|run: &T| #[trigger] call_requires(end_of, (run,)),
    ensures
        out matches Some(runs) ==> runs.end <= ends@.len(),
        start >= end ==> (out matches Some(runs) && runs.start == 0 && runs.end == 0),
        forall|meaning: EndOf<T>| #[trigger] reads_end(end_of, meaning) && start < end && rising(ends@, meaning) ==> match out {
            Some(runs) => selects(ends@, meaning, start as int, end as int, runs.start as int, runs.end as int),
            None => forall|i: int| 0 <= i < ends@.len() ==> meaning(#[trigger] ends@[i]) < end,
        },
))]
pub fn runs_of_rows<T, E: Fn(&T) -> usize>(ends: &[T], start: usize, end: usize, end_of: E) -> Option<Range<usize>> {
    if start >= end { return Some(0..0); }
    let end_of_ref = &end_of;
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held =>
            ensures forall|meaning: EndOf<T>| #[trigger] reads_end(*end_of_ref, meaning) ==> held == (meaning(*run) <= start)
        ))]
        |run: &T| -> bool { end_of_ref(run) <= start }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_run: T| false) }
    let first = cut::partition_point(ends, before);
    let inside = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held =>
            ensures forall|meaning: EndOf<T>| #[trigger] reads_end(*end_of_ref, meaning) ==> held == (meaning(*run) < end)
        ))]
        |run: &T| -> bool { end_of_ref(run) < end }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_run: T| false) }
    let last = cut::partition_point(ends, inside);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|meaning: EndOf<T>| #[trigger] reads_end(end_of, meaning) && rising(ends@, meaning) implies {
            let count = ends@.len() as int;
            &&& (last >= ends@.len() || first > last ==> forall|i: int| 0 <= i < count ==> meaning(#[trigger] ends@[i]) < end)
            &&& (last < ends@.len() && first <= last ==> selects(ends@, meaning, start as int, end as int, first as int, last as int + 1))
        } by {
            let count = ends@.len() as int;
            let ended = |run: T| meaning(run) <= start;
            let within = |run: T| meaning(run) < end;
            assert(cut::tests(before, ended));
            assert(cut::tests(inside, within));
            assert(cut::descends(ends@, ended, 0, count)) by {
                assert forall|i: int, j: int| 0 <= i < j < count && ended(#[trigger] ends@[j])
                    implies ended(#[trigger] ends@[i]) by { assert(meaning(ends@[i]) < meaning(ends@[j])); }
            }
            assert(cut::descends(ends@, within, 0, count)) by {
                assert forall|i: int, j: int| 0 <= i < j < count && within(#[trigger] ends@[j])
                    implies within(#[trigger] ends@[i]) by { assert(meaning(ends@[i]) < meaning(ends@[j])); }
            }
            assert(cut::cut(ends@, ended, 0, first as int, count));
            assert(cut::cut(ends@, within, 0, last as int, count));
            if last < first { assert(ended(ends@[last as int]) && !within(ends@[last as int])); }
            assert forall|i: int| 0 <= i < first implies meaning(#[trigger] ends@[i]) <= start by {
                assert(ended(ends@[i]));
            }
            assert forall|i: int| first <= i < count implies start < meaning(#[trigger] ends@[i]) by {
                assert(!ended(ends@[i]));
            }
            assert forall|i: int| 0 <= i < last implies meaning(#[trigger] ends@[i]) < end by {
                assert(within(ends@[i]));
            }
            if last < count { assert(!within(ends@[last as int])); }
        }
    }
    if last >= ends.len() || first > last { return None; }
    Some(first..last + 1)
}

/// Where a run that ends at `run_end` ends in the slice `start..end`, counted from the first row of the slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= run_end, start <= end,
    ensures out == (if run_end < end { run_end } else { end }) - start,
))]
pub fn run_end_within(run_end: usize, start: usize, end: usize) -> usize {
    if run_end < end { run_end - start } else { end - start }
}

/// Where each of `ends`, the runs that [`runs_of_rows`] takes, ends in the slice `start..end`, in the form that `kept` gives
/// it. `None` where `kept` refuses one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        start <= end,
        forall|run: &T| #[trigger] call_requires(end_of, (run,)),
        forall|i: int, said: usize| 0 <= i < ends@.len() && #[trigger] call_ensures(end_of, (&ends@[i],), said) ==> start <= said,
        forall|run_end: usize| #[trigger] call_requires(kept, (run_end,)),
    ensures
        forall|meaning: EndOf<T>| #[trigger] reads_end(end_of, meaning) ==> {
            &&& out matches Some(own) ==> (own@.len() == ends@.len() && forall|i: int| 0 <= i < ends@.len()
                ==> #[trigger] call_ensures(kept, (within(meaning(ends@[i]), start as int, end as int) as usize,), Some(own@[i])))
            &&& out is None ==> (exists|i: int| 0 <= i < ends@.len()
                && #[trigger] call_ensures(kept, (within(meaning(ends@[i]), start as int, end as int) as usize,), None::<K>))
        },
))]
pub fn run_ends_within<T, K, E: Fn(&T) -> usize, F: Fn(usize) -> Option<K>>(
    ends: &[T], start: usize, end: usize, end_of: E, kept: F,
) -> Option<Vec<K>> {
    let mut own: Vec<K> = Vec::with_capacity(ends.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            own@.len() <= ends@.len(), start <= end,
            forall|run: &T| #[trigger] call_requires(end_of, (run,)),
            forall|i: int, said: usize| 0 <= i < ends@.len() && #[trigger] call_ensures(end_of, (&ends@[i],), said) ==> start <= said,
            forall|run_end: usize| #[trigger] call_requires(kept, (run_end,)),
            forall|meaning: EndOf<T>| #[trigger] reads_end(end_of, meaning) ==>
                forall|i: int| 0 <= i < own@.len()
                    ==> #[trigger] call_ensures(kept, (within(meaning(ends@[i]), start as int, end as int) as usize,), Some(own@[i])),
        decreases ends@.len() - own@.len(),
    ))]
    while own.len() < ends.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = own@; }
        let run_end = end_of(&ends[own.len()]);
        let one = match kept(run_end_within(run_end, start, end)) {
            Some(one) => one,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let i = before.len() as int;
                    assert forall|meaning: EndOf<T>| #[trigger] reads_end(end_of, meaning) implies
                        exists|j: int| 0 <= j < ends@.len()
                            && #[trigger] call_ensures(kept, (within(meaning(ends@[j]), start as int, end as int) as usize,), None::<K>) by {
                        assert(run_end == meaning(ends@[i]));
                        assert(call_ensures(kept, (within(meaning(ends@[i]), start as int, end as int) as usize,), None::<K>));
                    }
                }
                return None;
            }
        };
        own.push(one);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(own@ == before.push(one));
            assert forall|meaning: EndOf<T>| #[trigger] reads_end(end_of, meaning) implies
                forall|i: int| 0 <= i < own@.len()
                    ==> #[trigger] call_ensures(kept, (within(meaning(ends@[i]), start as int, end as int) as usize,), Some(own@[i])) by {
                assert(run_end == meaning(ends@[before.len() as int]));
                assert forall|i: int| 0 <= i < own@.len() implies
                    #[trigger] call_ensures(kept, (within(meaning(ends@[i]), start as int, end as int) as usize,), Some(own@[i])) by {
                    if i < before.len() { assert(own@[i] == before[i]); }
                }
            }
        }
    }
    Some(own)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_slice_keeps_the_run_of_each_row() {
        let ends = [2usize, 3, 7];
        let run = |row: usize, ends: &[usize]| ends.iter().position(|end| row < *end).unwrap();
        for start in 0..7 {
            for end in start + 1..=7 {
                let runs = runs_of_rows(&ends, start, end, |end| *end).unwrap();
                let kept = run_ends_within(&ends[runs.clone()], start, end, |end| *end, Some).unwrap();
                assert_eq!(kept.last(), Some(&(end - start)));
                for row in start..end { assert_eq!(run(row, &ends), runs.start + run(row - start, &kept), "{start}..{end} {row}"); }
            }
        }
        assert_eq!((runs_of_rows(&ends, 3, 3, |end| *end), runs_of_rows(&ends, 3, 8, |end| *end)), (Some(0..0), None));
        assert_eq!(runs_of_rows(&[], 0, 1, |end: &usize| *end), None);
    }
}
