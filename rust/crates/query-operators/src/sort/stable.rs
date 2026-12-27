//! The stable order of rows by their keys, by merging.
//!
//! A row is known by its place in the input, so rows of equal keys keep their order when the lower place stands first.
//! That makes the order strict ([`placed`]): one result is right for each input, it holds every row once, and it is stable.
//! `verification/verus/stable_order` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the key of the left row stands after the key of the right one.
pub type Later = spec_fn(usize, usize) -> bool;

/// Which comparator states still read the same input keys.
pub type Valid<S> = spec_fn(S) -> bool;

/// The comparator can update its cache and cancellation counter without changing the order.
/// Only comparisons between rows of this input need to be defined.
pub open spec fn compares<S, E, F: Fn(S, usize, usize) -> Result<(S, bool), E>>(
    compare: F, valid: Valid<S>, later: Later, len: int,
) -> bool {
    &&& forall|s: S, a: usize, b: usize| valid(s) && a < len && b < len
        ==> #[trigger] call_requires(compare, (s, a, b))
    &&& forall|s: S, a: usize, b: usize, result: Result<(S, bool), E>|
        valid(s) && a < len && b < len && #[trigger] call_ensures(compare, (s, a, b), result)
        ==> (result matches Ok((next, after)) ==> valid(next) && after == later(a, b))
}

/// The keys stand in one total order, in which equal keys tie.
pub open spec fn lawful(later: Later) -> bool {
    &&& forall|a: usize, b: usize| #[trigger] later(a, b) ==> !later(b, a)
    &&& forall|a: usize, b: usize, c: usize| !(#[trigger] later(a, b)) && !(#[trigger] later(b, c)) ==> !later(a, c)
}

/// A lawful order witnessed by the comparator and its initial state.
pub open spec fn ranking<S, E, F: Fn(S, usize, usize) -> Result<(S, bool), E>>(
    compare: F, state: S, len: usize,
) -> (Later, Valid<S>) {
    choose|model: (Later, Valid<S>)| lawful(model.0) && (model.1)(state)
        && #[trigger] compares(compare, model.1, model.0, len as int)
}

/// Row `a` stands before row `b`: by its key, or by its place when the keys tie.
pub open spec fn leads(later: Later, a: usize, b: usize) -> bool { later(b, a) || (!later(a, b) && a < b) }

/// The places `from..to` hold rows `from..to`, each before the next ones.
pub open spec fn placed(later: Later, rows: Seq<usize>, from: int, to: int) -> bool {
    &&& forall|i: int| from <= i < to ==> from <= #[trigger] rows[i] < to
    &&& forall|i: int, j: int| from <= i < j < to ==> leads(later, #[trigger] rows[i], #[trigger] rows[j])
}

pub proof fn chained(later: Later, a: usize, b: usize, c: usize)
    requires lawful(later), leads(later, a, b), leads(later, b, c),
    ensures leads(later, a, c),
{
    assert(!later(a, b) && !later(b, c));
    assert(!later(a, c));
    if !later(c, a) {
        if later(b, a) { assert(!later(b, c) && !later(c, a)); }
        if later(c, b) { assert(!later(c, a) && !later(a, b)); }
    }
}

proof fn kept(later: Later, rows: Seq<usize>, now: Seq<usize>, from: int, to: int)
    requires placed(later, rows, from, to), forall|p: int| from <= p < to ==> #[trigger] now[p] == rows[p],
    ensures placed(later, now, from, to),
{
    assert forall|i: int, j: int| from <= i < j < to implies leads(later, #[trigger] now[i], #[trigger] now[j]) by {
        assert(leads(later, rows[i], rows[j]));
    }
}

/// The merge of the runs `from..mid` and `mid..to` of `runs` has taken the left one up to `left` and the right one up to
/// `right`. What it wrote stands in order before every row it has not taken.
spec fn merging(later: Later, runs: Seq<usize>, now: Seq<usize>, from: int, mid: int, to: int, left: int, right: int) -> bool {
    let end = left + right - mid;
    &&& now.len() == runs.len()
    &&& 0 <= from <= left <= mid <= right <= to <= runs.len()
    &&& forall|p: int| 0 <= p < from || right <= p < runs.len() ==> #[trigger] now[p] == runs[p]
    &&& placed_within(later, now, from, end, to)
    &&& forall|p: int, q: int| from <= p < end && (left <= q < mid || right <= q < to)
        ==> leads(later, #[trigger] now[p], #[trigger] runs[q])
}

spec fn placed_within(later: Later, rows: Seq<usize>, from: int, end: int, to: int) -> bool {
    &&& forall|i: int| from <= i < end ==> from <= #[trigger] rows[i] < to
    &&& forall|i: int, j: int| from <= i < j < end ==> leads(later, #[trigger] rows[i], #[trigger] rows[j])
}

proof fn merge_takes(later: Later, runs: Seq<usize>, now: Seq<usize>, from: int, mid: int, to: int, left: int, right: int, takes_right: bool)
    requires
        lawful(later), placed(later, runs, from, mid), placed(later, runs, mid, to),
        merging(later, runs, now, from, mid, to, left, right), left < mid,
        takes_right ==> right < to && later(runs[left], runs[right]),
        !takes_right && right < to ==> !later(runs[left], runs[right]),
    ensures
        takes_right ==> merging(later, runs, now.update(left + right - mid, runs[right]), from, mid, to, left, right + 1),
        !takes_right ==> merging(later, runs, now.update(left + right - mid, runs[left]), from, mid, to, left + 1, right),
{
    let end = left + right - mid;
    let from_left = if takes_right { left } else { left + 1 };
    let from_right = if takes_right { right + 1 } else { right };
    let taken = if takes_right { runs[right] } else { runs[left] };
    let after = now.update(end, taken);
    assert forall|q: int| from_left <= q < mid || from_right <= q < to implies leads(later, taken, #[trigger] runs[q]) by {
        if takes_right {
            assert(leads(later, taken, runs[left]));
            if left < q < mid {
                assert(leads(later, runs[left], runs[q]));
                chained(later, taken, runs[left], runs[q]);
            }
        } else if q >= mid {
            assert(runs[left] < mid && mid <= runs[right]);
            assert(leads(later, taken, runs[right]));
            if right < q {
                assert(leads(later, runs[right], runs[q]));
                chained(later, taken, runs[right], runs[q]);
            }
        }
    }
    assert forall|i: int, j: int| from <= i < j < end + 1 implies leads(later, #[trigger] after[i], #[trigger] after[j]) by {
        assert(after[i] == now[i]);
        if j == end {
            assert(leads(later, now[i], runs[if takes_right { right } else { left }]));
        } else {
            assert(after[j] == now[j]);
        }
    }
    assert forall|p: int, q: int| from <= p < end + 1 && (from_left <= q < mid || from_right <= q < to)
        implies leads(later, #[trigger] after[p], #[trigger] runs[q]) by {
        if p < end { assert(after[p] == now[p]); }
    }
}

proof fn merge_ends(later: Later, runs: Seq<usize>, now: Seq<usize>, from: int, mid: int, to: int, right: int)
    requires placed(later, runs, mid, to), merging(later, runs, now, from, mid, to, mid, right),
    ensures placed(later, now, from, to),
{
    assert forall|i: int| from <= i < to implies from <= #[trigger] now[i] < to by {
        if right <= i { assert(now[i] == runs[i]); }
    }
    assert forall|i: int, j: int| from <= i < j < to implies leads(later, #[trigger] now[i], #[trigger] now[j]) by {
        if right <= j {
            assert(now[j] == runs[j]);
            if right <= i { assert(now[i] == runs[i]); }
        }
    }
}

}

/// Rows `0..len` in the order of their keys, where rows of equal keys keep their order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exists|model: (Later, Valid<S>)| lawful(model.0) && (model.1)(state)
        && #[trigger] compares(compare, model.1, model.0, len as int),
    ensures out matches Ok(rows) ==> rows@.len() == len && placed(ranking(compare, state, len).0, rows@, 0, len as int),
))]
pub fn stable_order<S, E, F: Fn(S, usize, usize) -> Result<(S, bool), E> + Copy>(
    len: usize, state: S, compare: F,
) -> Result<Vec<usize>, E> {
    let mut rows: Vec<usize> = Vec::with_capacity(len);
    let mut row = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant row == rows@.len(), row <= len, forall|p: int| 0 <= p < row ==> #[trigger] rows@[p] == p,
        decreases len - row,
    ))]
    while row < len {
        rows.push(row);
        row += 1;
    }
    if len < 2 { return Ok(rows); }
    let mut scratch: Vec<usize> = vec![0; len];
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost model = ranking(compare, state, len); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(model.0), Ghost(model.1) }
    let ordered = sort(&mut rows, &mut scratch, 0, len, state, compare);
    match ordered { Ok(_) => Ok(rows), Err(error) => Err(error) }
}

/// Orders the rows `from..to`, which stand at their own places.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(later): Ghost<Later>, Ghost(valid): Ghost<Valid<S>>
    requires
        valid(state), compares(compare, valid, later, old(rows)@.len() as int),
        lawful(later), from <= to <= old(rows)@.len(), old(scratch)@.len() == old(rows)@.len(),
        forall|p: int| from <= p < to ==> #[trigger] old(rows)@[p] == p,
    ensures
        out matches Ok(next) ==> valid(next),
        final(rows)@.len() == old(rows)@.len(), final(scratch)@.len() == old(scratch)@.len(),
        forall|p: int| 0 <= p < from || to <= p < old(rows)@.len() ==> #[trigger] final(rows)@[p] == old(rows)@[p],
        out is Ok ==> placed(later, final(rows)@, from as int, to as int),
    decreases to - from,
))]
fn sort<S, E, F: Fn(S, usize, usize) -> Result<(S, bool), E> + Copy>(
    rows: &mut Vec<usize>, scratch: &mut Vec<usize>, from: usize, to: usize, state: S, compare: F,
) -> Result<S, E> {
    if to - from < 2 { return Ok(state); }
    let mid = from + (to - from) / 2;
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(later), Ghost(valid) }
    let first = sort(rows, scratch, from, mid, state, compare);
    let state = match first { Ok(next) => next, Err(error) => return Err(error) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost half = rows@; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(later), Ghost(valid) }
    let second = sort(rows, scratch, mid, to, state, compare);
    let state = match second { Ok(next) => next, Err(error) => return Err(error) };
    #[cfg(verus_keep_ghost)]
    proof! { kept(later, half, rows@, from as int, mid as int); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(later), Ghost(valid) }
    let merged = merge(rows, scratch, from, mid, to, state, compare);
    merged
}

/// Merges two runs that stand beside each other. A row of the left run goes first when the keys tie.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(later): Ghost<Later>, Ghost(valid): Ghost<Valid<S>>
    requires
        valid(state), compares(compare, valid, later, old(rows)@.len() as int),
        lawful(later), from <= mid <= to <= old(rows)@.len(), old(scratch)@.len() == old(rows)@.len(),
        placed(later, old(rows)@, from as int, mid as int),
        placed(later, old(rows)@, mid as int, to as int),
    ensures
        out matches Ok(next) ==> valid(next),
        final(rows)@.len() == old(rows)@.len(), final(scratch)@.len() == old(scratch)@.len(),
        forall|p: int| 0 <= p < from || to <= p < old(rows)@.len() ==> #[trigger] final(rows)@[p] == old(rows)@[p],
        out is Ok ==> placed(later, final(rows)@, from as int, to as int),
))]
fn merge<S, E, F: Fn(S, usize, usize) -> Result<(S, bool), E> + Copy>(
    rows: &mut Vec<usize>, scratch: &mut Vec<usize>, from: usize, mid: usize, to: usize, mut state: S, compare: F,
) -> Result<S, E> {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= mid <= rows@.len(), scratch@.len() == rows@.len(), old(scratch)@.len() == rows@.len(),
            forall|p: int| from <= p < at ==> #[trigger] scratch@[p] == rows@[p],
        decreases mid - at,
    ))]
    while at < mid {
        scratch[at] = rows[at];
        at += 1;
    }
    let mut left = from;
    let mut right = mid;
    // The right run is read from where it stands: a row is written below every row of it that is still to be read.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            lawful(later), valid(state), compares(compare, valid, later, old(rows)@.len() as int),
            scratch@.len() == old(rows)@.len(), old(scratch)@.len() == old(rows)@.len(),
            placed(later, old(rows)@, from as int, mid as int),
            placed(later, old(rows)@, mid as int, to as int),
            forall|p: int| from <= p < mid ==> #[trigger] scratch@[p] == old(rows)@[p],
            merging(later, old(rows)@, rows@, from as int, mid as int, to as int, left as int, right as int),
        decreases (mid - left) + (to - right),
    ))]
    while left < mid {
        let end = left + (right - mid);
        let takes_right = if right < to {
            match compare(state, scratch[left], rows[right]) {
                Ok((next, stands)) => { state = next; stands }
                Err(error) => return Err(error),
            }
        } else {
            false
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            merge_takes(later, old(rows)@, rows@, from as int, mid as int, to as int, left as int, right as int, takes_right);
        }
        if takes_right {
            rows[end] = rows[right];
            right += 1;
        } else {
            rows[end] = scratch[left];
            left += 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { merge_ends(later, old(rows)@, rows@, from as int, mid as int, to as int, right as int); }
    Ok(state)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn comparator_state_reaches_both_halves_and_the_first_merge_refusal() {
        let result = stable_order(4, Vec::new(), |mut calls, left, right| {
            calls.push((left, right));
            if calls.len() == 3 { Err(calls) } else { Ok((calls, false)) }
        });
        assert_eq!(result, Err(vec![(0, 1), (2, 3), (0, 2)]));
    }

    #[test]
    fn every_short_input_is_ordered_as_a_stable_sort_orders_it() {
        for len in 0..8u32 {
            for code in 0..3u32.pow(len) {
                let keys: Vec<u32> = (0..len).map(|at| code / 3u32.pow(at) % 3).collect();
                let mut expected: Vec<usize> = (0..keys.len()).collect();
                expected.sort_by_key(|&row| keys[row]);
                let sorted = stable_order(keys.len(), (), |(), left, right| Ok(((), keys[left] > keys[right])));
                assert_eq!(sorted, Ok::<_, ()>(expected), "{keys:?}");
            }
        }
    }
}
