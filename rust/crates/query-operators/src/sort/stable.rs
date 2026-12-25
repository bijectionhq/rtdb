//! The stable order of rows by their keys, by merging.
//!
//! A row is known by its place in the input, so rows of equal keys keep their order when the lower place stands first.
//! That makes the order strict ([`placed`]): one result is right for each input, it holds every row once, and it is stable.
//! `verification/verus/stable_order` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Ranked {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T> Ranked for T {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Whether the key of the left row stands after the key of the right one.
pub type Later = spec_fn(usize, usize) -> bool;

pub trait Ranked {
    spec fn later(&self) -> Later;
}

/// The keys stand in one total order, in which equal keys tie.
pub open spec fn lawful(later: Later) -> bool {
    &&& forall|a: usize, b: usize| #[trigger] later(a, b) ==> !later(b, a)
    &&& forall|a: usize, b: usize, c: usize| !(#[trigger] later(a, b)) && !(#[trigger] later(b, c)) ==> !later(a, c)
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

/// Reads the keys of rows. The first failure ends the sort.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Ranks<E>: Ranked {
    /// Whether row `left` stands after row `right` by their keys alone.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        final(self).later() == old(self).later(),
        out matches Ok(stands) ==> stands == (old(self).later())(left, right),
    ))]
    fn stands_after(&mut self, left: usize, right: usize) -> Result<bool, E>;
}

/// Rows `0..len` in the order of their keys, where rows of equal keys keep their order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires lawful(old(ranks).later()),
    ensures out matches Ok(rows) ==> rows@.len() == len && placed(old(ranks).later(), rows@, 0, len as int),
))]
pub fn stable_order<E, R: Ranks<E>>(len: usize, ranks: &mut R) -> Result<Vec<usize>, E> {
    let mut rows: Vec<usize> = Vec::with_capacity(len);
    let mut row = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant row == rows@.len(), row <= len, forall|p: int| 0 <= p < row ==> #[trigger] rows@[p] == p,
        decreases len - row,
    ))]
    while row < len {
        rows.push(row);
        row += 1;
    }
    if len < 2 { return Ok(rows); }
    let mut scratch: Vec<usize> = vec![0; len];
    match sort(&mut rows, &mut scratch, 0, len, ranks) { Ok(()) => Ok(rows), Err(error) => Err(error) }
}

/// Orders the rows `from..to`, which stand at their own places.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        lawful(old(ranks).later()), from <= to <= old(rows)@.len(), old(scratch)@.len() == old(rows)@.len(),
        forall|p: int| from <= p < to ==> #[trigger] old(rows)@[p] == p,
    ensures
        final(ranks).later() == old(ranks).later(),
        final(rows)@.len() == old(rows)@.len(), final(scratch)@.len() == old(scratch)@.len(),
        forall|p: int| 0 <= p < from || to <= p < old(rows)@.len() ==> #[trigger] final(rows)@[p] == old(rows)@[p],
        out is Ok ==> placed(old(ranks).later(), final(rows)@, from as int, to as int),
    decreases to - from,
))]
fn sort<E, R: Ranks<E>>(rows: &mut Vec<usize>, scratch: &mut Vec<usize>, from: usize, to: usize, ranks: &mut R) -> Result<(), E> {
    if to - from < 2 { return Ok(()); }
    let mid = from + (to - from) / 2;
    match sort(rows, scratch, from, mid, ranks) { Ok(()) => {}, Err(error) => return Err(error) }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost half = rows@; }
    match sort(rows, scratch, mid, to, ranks) { Ok(()) => {}, Err(error) => return Err(error) }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { kept(old(ranks).later(), half, rows@, from as int, mid as int); }
    merge(rows, scratch, from, mid, to, ranks)
}

/// Merges two runs that stand beside each other. A row of the left run goes first when the keys tie.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        lawful(old(ranks).later()), from <= mid <= to <= old(rows)@.len(), old(scratch)@.len() == old(rows)@.len(),
        placed(old(ranks).later(), old(rows)@, from as int, mid as int),
        placed(old(ranks).later(), old(rows)@, mid as int, to as int),
    ensures
        final(ranks).later() == old(ranks).later(),
        final(rows)@.len() == old(rows)@.len(), final(scratch)@.len() == old(scratch)@.len(),
        forall|p: int| 0 <= p < from || to <= p < old(rows)@.len() ==> #[trigger] final(rows)@[p] == old(rows)@[p],
        out is Ok ==> placed(old(ranks).later(), final(rows)@, from as int, to as int),
))]
fn merge<E, R: Ranks<E>>(
    rows: &mut Vec<usize>, scratch: &mut Vec<usize>, from: usize, mid: usize, to: usize, ranks: &mut R,
) -> Result<(), E> {
    let mut at = from;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            ranks.later() == old(ranks).later(), lawful(old(ranks).later()),
            scratch@.len() == old(rows)@.len(), old(scratch)@.len() == old(rows)@.len(),
            placed(old(ranks).later(), old(rows)@, from as int, mid as int),
            placed(old(ranks).later(), old(rows)@, mid as int, to as int),
            forall|p: int| from <= p < mid ==> #[trigger] scratch@[p] == old(rows)@[p],
            merging(old(ranks).later(), old(rows)@, rows@, from as int, mid as int, to as int, left as int, right as int),
        decreases (mid - left) + (to - right),
    ))]
    while left < mid {
        let end = left + (right - mid);
        let takes_right = if right < to {
            match ranks.stands_after(scratch[left], rows[right]) { Ok(stands) => stands, Err(error) => return Err(error) }
        } else {
            false
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            merge_takes(old(ranks).later(), old(rows)@, rows@, from as int, mid as int, to as int, left as int, right as int, takes_right);
        }
        if takes_right {
            rows[end] = rows[right];
            right += 1;
        } else {
            rows[end] = scratch[left];
            left += 1;
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { merge_ends(old(ranks).later(), old(rows)@, rows@, from as int, mid as int, to as int, right as int); }
    Ok(())
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    struct Keys<'a>(&'a [u32]);
    impl Ranks<()> for Keys<'_> {
        fn stands_after(&mut self, left: usize, right: usize) -> Result<bool, ()> { Ok(self.0[left] > self.0[right]) }
    }

    #[test]
    fn every_short_input_is_ordered_as_a_stable_sort_orders_it() {
        for len in 0..8u32 {
            for code in 0..3u32.pow(len) {
                let keys: Vec<u32> = (0..len).map(|at| code / 3u32.pow(at) % 3).collect();
                let mut expected: Vec<usize> = (0..keys.len()).collect();
                expected.sort_by_key(|&row| keys[row]);
                assert_eq!(stable_order(keys.len(), &mut Keys(&keys)), Ok::<_, ()>(expected), "{keys:?}");
            }
        }
    }
}
