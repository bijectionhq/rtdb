//! What an event writes into an index for one version of its row: which entries it takes back and which it puts in.
//!
//! An index keeps a version in one of three ways ([`Holding`]). Whatever one event leaves out here, or takes back twice, stays
//! wrong in every later sum. So each function says what its changes add up to: what the version has in the index afterwards,
//! less what it had. The Verus area is `entry_changes`.

#![allow(unexpected_cfgs)]

use super::{ended::Ended, instant};
#[cfg(verus_keep_ghost)]
use super::ended::{after, met, one};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::valid_coverage::{held, inside, separate};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The slice of an entry whose key names none.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ALL_TIME: (i64, i64) = (i64::MIN, i64::MAX);

/// How an index keeps a version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Holding {
    /// One entry, for as long as anything is left of the version.
    Whole,
    /// One entry for each slice of valid time that the version still shows.
    Slices,
    /// One entry, for as long as the version shows the time of the last write.
    Present,
}

/// An entry that is put in, or taken back.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Change {
    pub asserts: bool,
    pub slice: (i64, i64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// How many of the spans hold the instant.
#[verifier::opaque]
pub(super) open spec fn count(spans: Seq<(i64, i64)>, at: int) -> int
    decreases spans.len(),
{
    if spans.len() == 0 { 0 } else { count(spans.drop_last(), at) + if inside(spans.last(), at) { 1int } else { 0 } }
}

/// How many entries of a version with these slices an index has at the instant `at`, where the last write was at `now`.
pub(super) open spec fn stands(holding: Holding, slices: Seq<(i64, i64)>, now: int, at: int) -> int {
    match holding {
        Holding::Whole => if slices.len() > 0 { 1 } else { 0 },
        Holding::Slices => count(slices, at),
        Holding::Present => count(slices, now),
    }
}

/// What the changes add up to at the instant.
#[verifier::opaque]
pub(super) open spec fn net(changes: Seq<Change>, at: int) -> int
    decreases changes.len(),
{
    if changes.len() == 0 {
        0
    } else {
        let last = changes.last();
        net(changes.drop_last(), at) + if !inside(last.slice, at) { 0int } else if last.asserts { 1 } else { -1 }
    }
}

/// An instant that a slice can hold. No slice holds the last one.
pub(super) open spec fn instant_of_time(at: int) -> bool { i64::MIN <= at < i64::MAX }

/// `part` is what an edit over `[lo, hi)` ends of `slices`, as [`super::ended::ended`] gives it.
pub(super) open spec fn parts(slices: Seq<(i64, i64)>, part: Ended, lo: i64, hi: i64) -> bool {
    &&& lo < hi
    &&& part.start < part.end <= slices.len()
    &&& forall|i: int| 0 <= i < slices.len() ==> met(#[trigger] slices[i], lo, hi) == (part.start <= i < part.end)
    &&& part.left == (if slices[part.start as int].0 < lo { Some((slices[part.start as int].0, lo)) } else { None })
    &&& part.right == (if hi < slices[part.end - 1].1 { Some((hi, slices[part.end - 1].1)) } else { None })
}

pub(super) proof fn count_joined(first: Seq<(i64, i64)>, then: Seq<(i64, i64)>, at: int)
    ensures count(first + then, at) == count(first, at) + count(then, at),
    decreases then.len(),
{
    reveal(count);
    if then.len() == 0 {
        assert(first + then =~= first);
    } else {
        assert((first + then).drop_last() =~= first + then.drop_last());
        count_joined(first, then.drop_last(), at);
    }
}

/// Of spans that do not touch, one at most holds an instant.
pub(super) proof fn count_is_held(spans: Seq<(i64, i64)>, at: int)
    requires separate(spans),
    ensures count(spans, at) == (if held(spans, at) { 1int } else { 0 }),
    decreases spans.len(),
{
    reveal(count);
    if spans.len() > 0 {
        let rest = spans.drop_last();
        let last = spans.len() - 1;
        assert forall|i: int, j: int| 0 <= i < j < rest.len() implies (#[trigger] rest[i]).1 < (#[trigger] rest[j]).0 by {
            assert(spans[i].1 < spans[j].0);
        }
        assert forall|i: int| 0 <= i < rest.len() implies (#[trigger] rest[i]).0 < rest[i].1 by { assert(spans[i].0 < spans[i].1); }
        count_is_held(rest, at);
        if held(rest, at) {
            let i = choose|i: int| 0 <= i < rest.len() && #[trigger] inside(rest[i], at);
            assert(spans[i].1 < spans[last].0);
            assert(inside(spans[i], at));
        }
        if inside(spans[last], at) { assert(held(spans, at)); }
        if held(spans, at) && !held(rest, at) {
            let i = choose|i: int| 0 <= i < spans.len() && #[trigger] inside(spans[i], at);
            if i < last { assert(inside(rest[i], at)); }
        }
    }
}

proof fn one_counts(slice: Option<(i64, i64)>, at: int)
    ensures count(one(slice), at) == (match slice { Some(slice) => if inside(slice, at) { 1int } else { 0 }, None => 0 }),
{
    reveal(count);
    if let Some(slice) = slice {
        assert(one(Some(slice)).drop_last() =~= Seq::empty());
        assert(count(Seq::<(i64, i64)>::empty(), at) == 0);
    }
}

/// An edit changes the count by what it ends and what survives of it.
pub(super) proof fn an_edit_changes_the_count(slices: Seq<(i64, i64)>, part: Ended, at: int)
    requires part.start <= part.end <= slices.len(),
    ensures
        count(after(slices, part), at) == count(slices, at) - count(slices.subrange(part.start as int, part.end as int), at)
            + count(one(part.left), at) + count(one(part.right), at),
{
    let (start, end, len) = (part.start as int, part.end as int, slices.len() as int);
    let (before, middle, behind) = (slices.subrange(0, start), slices.subrange(start, end), slices.subrange(end, len));
    assert(slices =~= before + middle + behind);
    count_joined(before + middle, behind, at);
    count_joined(before, middle, at);
    count_joined(before + one(part.left) + one(part.right), behind, at);
    count_joined(before + one(part.left), one(part.right), at);
    count_joined(before, one(part.left), at);
}

/// Of the slices that an edit ends, those edges survive that hold an instant outside it. An instant inside it is held by none.
proof fn the_edges_survive(slices: Seq<(i64, i64)>, part: Ended, lo: i64, hi: i64, at: int)
    requires separate(slices), parts(slices, part, lo, hi),
    ensures
        separate(slices.subrange(part.start as int, part.end as int)),
        count(one(part.left), at) + count(one(part.right), at)
            == (if lo <= at < hi { 0 } else { count(slices.subrange(part.start as int, part.end as int), at) }),
{
    let (start, end) = (part.start as int, part.end as int);
    let middle = slices.subrange(start, end);
    assert forall|i: int| 0 <= i < middle.len() implies (#[trigger] middle[i]).0 < middle[i].1 by {
        assert(slices[start + i].0 < slices[start + i].1);
    }
    assert forall|i: int, j: int| 0 <= i < j < middle.len() implies (#[trigger] middle[i]).1 < (#[trigger] middle[j]).0 by {
        assert(slices[start + i].1 < slices[start + j].0);
    }
    count_is_held(middle, at);
    one_counts(part.left, at);
    one_counts(part.right, at);
    assert(met(slices[start], lo, hi));
    assert(met(slices[end - 1], lo, hi));
    if at < lo {
        if held(middle, at) {
            let i = choose|i: int| 0 <= i < middle.len() && #[trigger] inside(middle[i], at);
            if i > 0 { assert(slices[start].1 < slices[start + i].0); }
        }
        if slices[start].0 <= at { assert(inside(middle[0], at)); }
    } else if hi <= at {
        if held(middle, at) {
            let i = choose|i: int| 0 <= i < middle.len() && #[trigger] inside(middle[i], at);
            if start + i < end - 1 { assert(slices[start + i].1 < slices[end - 1].0); }
        }
        if at < slices[end - 1].1 { assert(inside(middle[middle.len() - 1], at)); }
    }
}

proof fn one_more_change(changes: Seq<Change>, change: Change)
    ensures
        forall|at: int| #[trigger] net(changes.push(change), at)
            == net(changes, at) + if !inside(change.slice, at) { 0int } else if change.asserts { 1 } else { -1 },
{
    reveal(net);
    assert(changes.push(change).drop_last() =~= changes);
}

}

/// The changes of an edit over `[lo, hi)`, written at `now`, to a version that held `slices`. `part` is what the edit ends of them.
/// Each slice that ends is taken back whole, and what is left of it is put in again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires separate(slices@), parts(slices@, part, lo, hi),
    ensures
        forall|at: int| instant_of_time(at) ==> #[trigger] net(out@, at)
            == stands(holding, after(slices@, part), now as int, at) - stands(holding, slices@, now as int, at),
))]
pub(super) fn edited(holding: Holding, slices: &[(i64, i64)], part: Ended, lo: i64, hi: i64, now: i64) -> Vec<Change> {
    let mut changes: Vec<Change> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(forall|at: int| #[trigger] net(changes@, at) == 0) by { reveal(net); }
    }
    match holding {
        Holding::Whole => {
            if part.whole(slices.len()) {
                changes.push(Change { asserts: false, slice: ALL_TIME });
                #[cfg(verus_keep_ghost)]
                proof! { one_more_change(Seq::empty(), Change { asserts: false, slice: ALL_TIME }); }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(after(slices@, part).len() == part.start + one(part.left).len() + one(part.right).len() + slices@.len() - part.end);
            }
        }
        Holding::Slices => {
            let mut next = part.start;
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal(count);
                assert(slices@.subrange(part.start as int, part.start as int) =~= Seq::empty());
            }
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    part.start <= next <= part.end <= slices@.len(),
                    forall|at: int| #[trigger] net(changes@, at) == -count(slices@.subrange(part.start as int, next as int), at),
                decreases part.end - next,
            ))]
            while next < part.end {
                let ends = Change { asserts: false, slice: slices[next] };
                #[cfg(verus_keep_ghost)]
                proof! {
                    reveal(count);
                    one_more_change(changes@, ends);
                    assert(slices@.subrange(part.start as int, next + 1).drop_last() =~= slices@.subrange(part.start as int, next as int));
                }
                changes.push(ends);
                next += 1;
            }
            if let Some(left) = part.left {
                #[cfg(verus_keep_ghost)]
                proof! { one_more_change(changes@, Change { asserts: true, slice: left }); }
                changes.push(Change { asserts: true, slice: left });
            }
            if let Some(right) = part.right {
                #[cfg(verus_keep_ghost)]
                proof! { one_more_change(changes@, Change { asserts: true, slice: right }); }
                changes.push(Change { asserts: true, slice: right });
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|at: int| instant_of_time(at) implies #[trigger] net(changes@, at)
                    == stands(holding, after(slices@, part), now as int, at) - stands(holding, slices@, now as int, at) by {
                    an_edit_changes_the_count(slices@, part, at);
                    one_counts(part.left, at);
                    one_counts(part.right, at);
                }
            }
        }
        Holding::Present => {
            let ends = slices.split_at(part.end).0.split_at(part.start).1;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(ends@ =~= slices@.subrange(part.start as int, part.end as int));
                an_edit_changes_the_count(slices@, part, now as int);
                the_edges_survive(slices@, part, lo, hi, now as int);
                count_is_held(ends@, now as int);
            }
            if lo <= now && now < hi && instant::contains_instant(ends, now) {
                changes.push(Change { asserts: false, slice: ALL_TIME });
                #[cfg(verus_keep_ghost)]
                proof! { one_more_change(Seq::empty(), Change { asserts: false, slice: ALL_TIME }); }
            }
        }
    }
    changes
}

/// The entry that a new version over the slice puts in. An index that keeps the present is asked only of a table without valid
/// time, where every slice holds the time of its write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires slice.0 < slice.1,
    ensures
        forall|now: int, at: int| instant_of_time(at) && (holding is Present ==> inside(slice, now)) ==>
            #[trigger] net(seq![out], at) == #[trigger] stands(holding, seq![slice], now, at),
))]
pub(super) fn put(holding: Holding, slice: (i64, i64)) -> Change {
    let out = Change { asserts: true, slice: match holding { Holding::Slices => slice, _ => ALL_TIME } };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(forall|at: int| #[trigger] net(Seq::empty(), at) == 0) by { reveal(net); }
        assert(seq![out] =~= Seq::<Change>::empty().push(out));
        one_more_change(Seq::empty(), out);
        assert forall|at: int| #[trigger] count(seq![slice], at) == (if inside(slice, at) { 1int } else { 0 }) by {
            assert(seq![slice] =~= one(Some(slice)));
            one_counts(Some(slice), at);
        }
    }
    out
}
