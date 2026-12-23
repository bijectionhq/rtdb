//! Which rows of a block a retraction takes, and which rows a read still sees.
//!
//! [`named_rows`] finds every row at a named timestamp and no other. [`next_live`] and [`live_rows`] pass over the retracted
//! rows and over nothing else. `verification/verus/retracted_rows` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use rtdb_value::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::time_rows::ascending;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn is_named(named: Seq<i64>, at: i64) -> bool {
    exists|j: int| 0 <= j < named.len() && #[trigger] named[j] == at
}

/// Whether one of `runs` holds `row`.
pub open spec fn taken(runs: Seq<Range<usize>>, row: int) -> bool {
    exists|k: int| 0 <= k < runs.len() && (#[trigger] runs[k]).start <= row < runs[k].end
}

proof fn one_run_more(runs: Seq<Range<usize>>, run: Range<usize>, row: int)
    ensures taken(runs.push(run), row) == (taken(runs, row) || run.start <= row < run.end),
{
    let more = runs.push(run);
    assert(more[runs.len() as int] == run);
    if taken(runs, row) {
        let k = choose|k: int| 0 <= k < runs.len() && (#[trigger] runs[k]).start <= row < runs[k].end;
        assert(more[k] == runs[k]);
    }
    if taken(more, row) {
        let k = choose|k: int| 0 <= k < more.len() && (#[trigger] more[k]).start <= row < more[k].end;
        if k < runs.len() { assert(runs[k] == more[k]); }
    }
}

}

/// The first row from `from` on whose timestamp is `at` or later. It looks near `from` first, so a walk over many
/// timestamps passes each row about once.
#[cfg_attr(verus_keep_ghost, verus_spec(row =>
    requires ascending(held@), from <= held@.len(),
    ensures
        from <= row <= held@.len(),
        forall|i: int| from <= i < row ==> #[trigger] held@[i] < at,
        forall|i: int| row <= i < held@.len() ==> at <= #[trigger] held@[i],
))]
fn first_from(held: &[i64], from: usize, at: i64) -> usize {
    let mut low = from;
    let mut high = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ascending(held@),
            from <= low <= high <= held@.len(),
            forall|i: int| from <= i < low ==> #[trigger] held@[i] < at,
        decreases held@.len() - high,
    ))]
    while high < held.len() && held[high] < at {
        let step = high - from;
        low = high + 1;
        high = if step < held.len() - low { low + step } else { held.len() };
    }
    let early = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*ts < at)))]
        |ts: &i64| -> bool { *ts < at }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before: cut::Test<i64> = |ts: i64| ts < at; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(before) }
    let row = cut::partition_within(held, low, high, early);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(cut::descends(held@, before, low as int, high as int));
        assert forall|i: int| from <= i < row implies #[trigger] held@[i] < at by {
            if low <= i { assert(before(held@[i])); }
        }
        assert forall|i: int| row <= i < held@.len() implies at <= #[trigger] held@[i] by {
            if i < high { assert(!before(held@[i])); } else { assert(held@[high as int] <= held@[i]); }
        }
    }
    row
}

/// The rows of `held` whose timestamp is among `named`, as runs of rows. Both ascend, and either can name a timestamp more
/// than once.
#[cfg_attr(verus_keep_ghost, verus_spec(runs =>
    requires ascending(held@), ascending(named@),
    ensures
        forall|k: int| 0 <= k < runs@.len() ==> (#[trigger] runs@[k]).start < runs@[k].end <= held@.len(),
        forall|i: int| 0 <= i < held@.len() ==> (#[trigger] taken(runs@, i)) == is_named(named@, held@[i]),
))]
pub fn named_rows(held: &[i64], named: &[i64]) -> Vec<Range<usize>> {
    let mut runs: Vec<Range<usize>> = Vec::new();
    let mut from = 0;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ascending(held@), ascending(named@),
            from <= held@.len(), next <= named@.len(),
            forall|k: int| 0 <= k < runs@.len() ==> (#[trigger] runs@[k]).start < runs@[k].end <= from,
            forall|i: int| 0 <= i < from ==> (#[trigger] taken(runs@, i)) == is_named(named@, held@[i]),
            forall|j: int, i: int| 0 <= j < next && from <= i < held@.len() ==> #[trigger] named@[j] < #[trigger] held@[i],
        decreases named@.len() - next,
    ))]
    while next < named.len() && from < held.len() {
        let at = named[next];
        let start = first_from(held, from, at);
        let mut end = start;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                start <= end <= held@.len(),
                forall|i: int| start <= i < end ==> #[trigger] held@[i] == at,
            decreases held@.len() - end,
        ))]
        while end < held.len() && held[end] == at { end += 1; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost earlier = runs@; }
        if start < end { runs.push(start..end); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < end implies (#[trigger] taken(runs@, i)) == is_named(named@, held@[i]) by {
                if start < end { one_run_more(earlier, Range { start, end }, i); }
                if i < from {
                    assert(taken(earlier, i) == is_named(named@, held@[i]));
                } else {
                    if taken(earlier, i) {
                        let k = choose|k: int| 0 <= k < earlier.len() && (#[trigger] earlier[k]).start <= i < earlier[k].end;
                        assert(earlier[k].end <= from);
                    }
                    if start <= i {
                        assert(named@[next as int] == held@[i]);
                    } else if is_named(named@, held@[i]) {
                        let j = choose|j: int| 0 <= j < named@.len() && #[trigger] named@[j] == held@[i];
                        if j < next { assert(named@[j] < held@[i]); } else { assert(named@[next as int] <= named@[j]); }
                    }
                }
            }
            assert forall|j: int, i: int| 0 <= j < next + 1 && end <= i < held@.len()
                implies #[trigger] named@[j] < #[trigger] held@[i] by {
                assert(held@[end as int] <= held@[i]);
                assert(at <= held@[end as int]);
                assert(named@[j] <= named@[next as int]);
            }
        }
        from = end;
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < held@.len() implies (#[trigger] taken(runs@, i)) == is_named(named@, held@[i]) by {
            if from <= i {
                if taken(runs@, i) {
                    let k = choose|k: int| 0 <= k < runs@.len() && (#[trigger] runs@[k]).start <= i < runs@[k].end;
                    assert(runs@[k].end <= from);
                }
                if is_named(named@, held@[i]) {
                    let j = choose|j: int| 0 <= j < named@.len() && #[trigger] named@[j] == held@[i];
                    assert(named@[j] < held@[i]);
                }
            }
        }
    }
    runs
}

/// The first row of `from..to` that is not `gone`, or `to`.
#[cfg_attr(verus_keep_ghost, verus_spec(live =>
    requires from <= to, forall|row: usize| from <= row < to ==> #[trigger] call_requires(gone, (row,)),
    ensures
        from <= live <= to,
        forall|row: usize| from <= row < live ==> #[trigger] call_ensures(gone, (row,), true),
        live < to ==> call_ensures(gone, (live,), false),
))]
pub fn next_live<P: Fn(usize) -> bool>(from: usize, to: usize, gone: P) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to,
            forall|row: usize| from <= row < to ==> #[trigger] call_requires(gone, (row,)),
            forall|row: usize| from <= row < at ==> #[trigger] call_ensures(gone, (row,), true),
        decreases to - at,
    ))]
    while at < to {
        if !gone(at) { return at; }
        at += 1;
    }
    at
}

/// The rows of `from..to` that are not `gone`, in order.
#[cfg_attr(verus_keep_ghost, verus_spec(live =>
    requires from <= to, forall|row: usize| from <= row < to ==> #[trigger] call_requires(gone, (row,)),
    ensures
        forall|k: int| 0 <= k < live@.len() ==> from <= #[trigger] live@[k] < to,
        forall|a: int, b: int| 0 <= a < b < live@.len() ==> #[trigger] live@[a] < #[trigger] live@[b],
        forall|row: usize| from <= row < to ==> call_ensures(gone, (row,), !(#[trigger] live@.contains(row))),
))]
pub fn live_rows<P: Fn(usize) -> bool>(from: usize, to: usize, gone: P) -> Vec<usize> {
    let mut live: Vec<usize> = Vec::with_capacity(to - from);
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to,
            forall|row: usize| from <= row < to ==> #[trigger] call_requires(gone, (row,)),
            forall|k: int| 0 <= k < live@.len() ==> from <= #[trigger] live@[k] < at,
            forall|a: int, b: int| 0 <= a < b < live@.len() ==> #[trigger] live@[a] < #[trigger] live@[b],
            forall|row: usize| from <= row < at ==> call_ensures(gone, (row,), !(#[trigger] live@.contains(row))),
        decreases to - at,
    ))]
    while at < to {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost earlier = live@; }
        let retracted = gone(at);
        if !retracted { live.push(at); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if !retracted { assert(live@[earlier.len() as int] == at); }
            assert forall|row: usize| from <= row < at + 1 implies
                call_ensures(gone, (row,), !(#[trigger] live@.contains(row))) by {
                if row < at {
                    if earlier.contains(row) {
                        let k = choose|k: int| 0 <= k < earlier.len() && earlier[k] == row;
                        assert(live@[k] == row);
                    }
                    if live@.contains(row) {
                        let k = choose|k: int| 0 <= k < live@.len() && live@[k] == row;
                        assert(earlier[k] == row);
                    }
                    assert(earlier.contains(row) == live@.contains(row));
                } else if retracted {
                    assert(!live@.contains(row));
                } else {
                    assert(live@.contains(row));
                }
            }
        }
        at += 1;
    }
    live
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_takes_each_of_its_rows_and_no_other() {
        let held = [-5, 0, 0, 0, 7, 9, 9, 20, 21, 22, i64::MAX];
        let names = [i64::MIN, -5, -1, 0, 7, 9, 20, 22, 23, i64::MAX];
        for chosen in 0..(1_u32 << names.len()) {
            let mut named: Vec<i64> = (0..names.len()).filter(|&j| chosen & (1 << j) != 0).map(|j| names[j]).collect();
            if let Some(&first) = named.first() { named.insert(0, first); }
            let rows: Vec<usize> = named_rows(&held, &named).into_iter().flatten().collect();
            let expected: Vec<usize> = (0..held.len()).filter(|&row| named.contains(&held[row])).collect();
            assert_eq!(rows, expected, "{named:?}");
        }
        assert!(named_rows(&[], &names).is_empty());
    }

    #[test]
    fn a_read_passes_over_retracted_rows_only() {
        for gone in 0..(1_u32 << 6) {
            let retracted = |row: usize| gone & (1 << row) != 0;
            for from in 0..=6 {
                let expected: Vec<usize> = (from..6).filter(|&row| !retracted(row)).collect();
                assert_eq!(live_rows(from, 6, retracted), expected);
                assert_eq!(next_live(from, 6, retracted), expected.first().copied().unwrap_or(6));
            }
        }
    }
}
