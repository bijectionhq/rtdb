//! One page of several listings that are read side by side under one order.
//!
//! Every listing is read after the same position and gives a [`Part`]: its rows, and how far it was read. A part can stop
//! before the page is full. Then rows of it can stand between its own stop and the rows that another part told, so the
//! merged page goes no further than the first stop.
//!
//! The reader passes its page through [`Part::moved_on`], also where one listing alone gave it. A page that neither ends nor
//! moves on would keep the reader going round for ever, so it is refused.
//!
//! `verification/verus/paging` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{pervasive::cloned, prelude::*, std_specs::iter::IteratorSpec};

use crate::page::PageSize;

/// The rows of a listing up to a position. With a `stop`, every row at or before it was told, and rows can follow. Without
/// one the listing was read to its end. A part without rows can have a stop, and the next page goes on there.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Part<K, R> {
    pub rows: Vec<(K, R)>,
    pub stop: Option<K>,
}

/// Why a page can't follow the position after which it was read. The listing that gave it is damaged.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Stands {
    /// It stops at or before that position, so its reader would ask the same again.
    Stop,
    /// It tells a row at or before that position, which an earlier page told.
    Row,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K, R> Default for Part<K, R> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rows@.len() == 0, out.stop is None))]
    fn default() -> Self { Self { rows: Vec::new(), stop: None } }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Which of two positions comes first in a listing. The order can go up or down.
pub type First<K> = spec_fn(K, K) -> bool;

/// `a` comes before `b`.
pub open spec fn less<K>(first: First<K>, a: K, b: K) -> bool { first(a, b) }

/// `first` orders all positions. Two positions of which neither comes first are one position.
pub open spec fn orders<K>(first: First<K>) -> bool {
    &&& forall|a: K, b: K| #[trigger] less(first, a, b) ==> !less(first, b, a)
    &&& forall|a: K, b: K, c: K| #[trigger] less(first, a, b) && !#[trigger] less(first, c, b) ==> less(first, a, c)
}

/// The caller's comparison answers for all positions, and answers with `first`.
pub open spec fn tells<K, F: Fn(&K, &K) -> bool>(before: F, first: First<K>) -> bool {
    &&& forall|a: K, b: K| #[trigger] before.requires((&a, &b))
    &&& forall|a: K, b: K, out: bool| #[trigger] before.ensures((&a, &b), out) ==> out == less(first, a, b)
}

/// `before` tells a total order `first` under which both input sequences are ordered.
pub open spec fn merge_order<K, R, F: Fn(&K, &K) -> bool>(
    left: Seq<(K, R)>, right: Seq<(K, R)>, before: F, first: First<K>,
) -> bool {
    orders(first) && tells(before, first) && in_order(left, first) && in_order(right, first)
}

pub open spec fn copies<K: Clone>() -> bool { forall|a: K, b: K| #[trigger] cloned(a, b) ==> a == b }

pub open spec fn in_order<K, R>(rows: Seq<(K, R)>, first: First<K>) -> bool {
    forall|i: int, j: int| #![trigger rows[i], rows[j]] 0 <= i <= j < rows.len() ==> !less(first, rows[j].0, rows[i].0)
}

/// A page that stops at `stop` tells of position `at`.
pub open spec fn within<K>(at: K, stop: Option<K>, first: First<K>) -> bool {
    stop matches Some(stop) ==> !less(first, stop, at)
}

/// A page that stops at `stop` tells the first `count` rows of `rows`, and the next page tells the others.
pub open spec fn splits<K, R>(rows: Seq<(K, R)>, count: int, stop: Option<K>, first: First<K>) -> bool {
    &&& 0 <= count <= rows.len()
    &&& forall|i: int| 0 <= i < rows.len() ==> (within((#[trigger] rows[i]).0, stop, first) <==> i < count)
}

/// All rows come after `after`.
pub open spec fn past<K, R>(rows: Seq<(K, R)>, after: K, first: First<K>) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> less(first, after, (#[trigger] rows[i]).0)
}

/// The two parts hold together what the merged rows hold, each row as often.
pub open spec fn shared<K, R>(left: Seq<(K, R)>, right: Seq<(K, R)>, merged: Seq<(K, R)>) -> bool {
    merged.to_multiset() == left.to_multiset().add(right.to_multiset())
}

/// The rows from place `size - 1` on have one position.
pub open spec fn fits<K, R>(rows: Seq<(K, R)>, size: int, first: First<K>) -> bool {
    forall|i: int| size <= i < rows.len() ==> !less(first, rows[size - 1].0, (#[trigger] rows[i]).0)
}

impl<K, R> Part<K, R> {
    /// The part goes on past `after`, so a reader that resumes at its stop gets further.
    pub open spec fn advances(self, after: K, first: First<K>) -> bool {
        past(self.rows@, after, first) && (self.stop matches Some(stop) ==> less(first, after, stop))
    }

    /// `self` stops no later than `part`.
    pub open spec fn no_further(self, part: Self, first: First<K>) -> bool {
        part.stop matches Some(stop) ==> self.stop is Some && !less(first, stop, self.stop->0)
    }

    /// `self` is one page of `left` and `right`.
    pub open spec fn merges(self, left: Self, right: Self, first: First<K>) -> bool {
        &&& in_order(self.rows@, first)
        &&& self.no_further(left, first)
        &&& self.no_further(right, first)
        &&& exists|n: int, m: int| {
            &&& #[trigger] splits(left.rows@, n, self.stop, first)
            &&& #[trigger] splits(right.rows@, m, self.stop, first)
            &&& shared(left.rows@.take(n), right.rows@.take(m), self.rows@)
        }
    }
}

/// The rows after the one at `at`, which was taken out already.
spec fn after_head<T>(rows: Seq<T>, at: int) -> Seq<T> { if at < rows.len() { rows.skip(at + 1) } else { Seq::empty() } }

spec fn head<T>(rows: Seq<T>, at: int) -> Option<T> { if at < rows.len() { Some(rows[at]) } else { None } }

/// The first `count` rows are told in `told`, and the others come no earlier than what was told.
spec fn placed<K, R>(
    rows: Seq<(K, R)>, count: int, told: Seq<(K, R)>, stop: Option<K>, first: First<K>,
) -> bool {
    &&& 0 <= count <= rows.len()
    &&& forall|i: int| 0 <= i < count ==> {
        &&& told.len() > 0
        &&& !less(first, told.last().0, (#[trigger] rows[i]).0)
        &&& within(rows[i].0, stop, first)
    }
    &&& forall|i: int, j: int| #![trigger rows[i], told[j]]
        count <= i < rows.len() && 0 <= j < told.len() ==> !less(first, rows[i].0, told[j].0)
}

proof fn nothing_is_shared<K, R>()
    ensures shared(Seq::<(K, R)>::empty(), Seq::<(K, R)>::empty(), Seq::<(K, R)>::empty()),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    let none = Seq::<(K, R)>::empty();
    vstd::seq_lib::to_multiset_len(none);
    vstd::multiset::lemma_multiset_empty_len(none.to_multiset());
    assert(none.to_multiset() =~= none.to_multiset().add(none.to_multiset()));
}

/// Not after, twice, is not after.
proof fn not_after<K>(first: First<K>, a: K, b: K, c: K)
    requires orders(first), !less(first, b, a), !less(first, c, b),
    ensures !less(first, c, a),
{
    if less(first, c, a) {
        assert(!less(first, b, a));
        assert(less(first, c, b));
    }
}

/// Before, and then not after, is before.
proof fn before_all<K>(first: First<K>, a: K, b: K, c: K)
    requires orders(first), less(first, a, b), !less(first, c, b),
    ensures less(first, a, c),
{
}

/// Where the first row comes after `after`, all rows do.
proof fn all_past<K, R>(rows: Seq<(K, R)>, after: K, first: First<K>)
    requires orders(first), in_order(rows, first), rows.len() > 0 ==> less(first, after, rows[0].0),
    ensures past(rows, after, first),
{
    assert forall|i: int| 0 <= i < rows.len() implies less(first, after, (#[trigger] rows[i]).0) by {
        before_all(first, after, rows[0].0, rows[i].0);
    }
}

/// The row at `count` joins what was told.
proof fn takes<K, R>(
    rows: Seq<(K, R)>, count: int, other: Seq<(K, R)>, passed: int, told: Seq<(K, R)>, stop: Option<K>, first: First<K>,
)
    requires
        orders(first), in_order(rows, first), in_order(other, first), in_order(told, first),
        placed(rows, count, told, stop, first), placed(other, passed, told, stop, first),
        count < rows.len(), within(rows[count].0, stop, first),
        passed < other.len() ==> !less(first, other[passed].0, rows[count].0),
    ensures
        in_order(told.push(rows[count]), first),
        placed(rows, count + 1, told.push(rows[count]), stop, first),
        placed(other, passed, told.push(rows[count]), stop, first),
        rows.take(count + 1).to_multiset() == rows.take(count).to_multiset().insert(rows[count]),
        told.push(rows[count]).to_multiset() == told.to_multiset().insert(rows[count]),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;
    let row = rows[count];
    let next = told.push(row);
    assert(rows.take(count + 1) =~= rows.take(count).push(row));
    assert(next.last() == row);
    assert(!less(first, row.0, row.0));
    assert forall|i: int, j: int| #![trigger next[i], next[j]] 0 <= i <= j < next.len()
        implies !less(first, next[j].0, next[i].0) by {
        if i < told.len() {
            assert(next[i] == told[i]);
            if j < told.len() { assert(next[j] == told[j]); } else { assert(next[j] == rows[count]); }
        }
    }
    assert forall|i: int| 0 <= i < count + 1 implies {
        &&& next.len() > 0
        &&& !less(first, next.last().0, (#[trigger] rows[i]).0)
        &&& within(rows[i].0, stop, first)
    } by { if i < count { assert(!less(first, rows[count].0, rows[i].0)); } }
    assert forall|i: int, j: int| #![trigger rows[i], next[j]]
        count + 1 <= i < rows.len() && 0 <= j < next.len() implies !less(first, rows[i].0, next[j].0) by {
        if j < told.len() { assert(next[j] == told[j]); } else { assert(!less(first, rows[i].0, rows[count].0)); }
    }
    assert forall|i: int| 0 <= i < passed implies {
        &&& next.len() > 0
        &&& !less(first, next.last().0, (#[trigger] other[i]).0)
        &&& within(other[i].0, stop, first)
    } by {
        assert(!less(first, told.last().0, other[i].0));
        assert(told[told.len() - 1] == told.last());
        assert(!less(first, rows[count].0, told[told.len() - 1].0));
        not_after(first, other[i].0, told.last().0, row.0);
    }
    assert forall|i: int, j: int| #![trigger other[i], next[j]]
        passed <= i < other.len() && 0 <= j < next.len() implies !less(first, other[i].0, next[j].0) by {
        if j < told.len() {
            assert(next[j] == told[j]);
        } else {
            assert(!less(first, other[i].0, other[passed].0));
            not_after(first, row.0, other[passed].0, other[i].0);
        }
    }
}

/// A row past a full page has the position of its last row.
proof fn still_fits<K, R>(told: Seq<(K, R)>, row: (K, R), size: int, first: First<K>)
    requires
        orders(first), size >= 1, fits(told, size, first),
        told.len() >= size ==> !less(first, told.last().0, row.0),
    ensures fits(told.push(row), size, first),
{
    let next = told.push(row);
    assert forall|i: int| size <= i < next.len() implies !less(first, next[size - 1].0, (#[trigger] next[i]).0) by {
        assert(next[size - 1] == told[size - 1]);
        if i < told.len() {
            assert(next[i] == told[i]);
        } else if less(first, told[size - 1].0, row.0) {
            before_all(first, told[size - 1].0, row.0, told.last().0);
            assert(told[told.len() - 1] == told.last());
        }
    }
}

/// Where the next row lies behind `stop`, what was told is what the page tells of `rows`.
proof fn split_at<K, R>(
    rows: Seq<(K, R)>, count: int, told: Seq<(K, R)>, held: Option<K>, stop: Option<K>, least: K, first: First<K>,
)
    requires
        orders(first), in_order(rows, first), placed(rows, count, told, held, first),
        stop == held || (told.len() > 0 && stop == Some(told.last().0)),
        count < rows.len() ==> stop is Some && less(first, stop->0, least) && !less(first, rows[count].0, least),
    ensures splits(rows, count, stop, first),
{
    assert forall|i: int| 0 <= i < rows.len() implies (within((#[trigger] rows[i]).0, stop, first) <==> i < count) by {
        if i >= count {
            assert(!less(first, rows[i].0, rows[count].0));
            not_after(first, least, rows[count].0, rows[i].0);
            before_all(first, stop->0, least, rows[i].0);
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|x: K, y: K| #[trigger] before.requires((&x, &y)),
    ensures forall|first: First<K>| #[trigger] tells(*before, first) ==> out == less(first, *a, *b),
))]
fn comes_first<K, F: Fn(&K, &K) -> bool>(before: &F, a: &K, b: &K) -> bool {
    let out = before(a, b);
    #[cfg(verus_keep_ghost)]
    proof! { assert(before.ensures((a, b), out)); }
    out
}

/// The first of two stops.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|x: K, y: K| #[trigger] before.requires((&x, &y)),
    ensures
        out == left || out == right,
        forall|first: First<K>| orders(first) && #[trigger] tells(*before, first) ==> {
            &&& left matches Some(stop) ==> out is Some && !less(first, stop, out->0)
            &&& right matches Some(stop) ==> out is Some && !less(first, stop, out->0)
        },
))]
fn first_stop<K, F: Fn(&K, &K) -> bool>(left: Option<K>, right: Option<K>, before: &F) -> Option<K> {
    match (left, right) {
        (Some(left), Some(right)) => {
            let is_right = comes_first(before, &right, &left);
            if is_right { Some(right) } else { Some(left) }
        }
        (Some(left), None) => Some(left),
        (None, right) => right,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|x: K, y: K| #[trigger] before.requires((&x, &y)),
    ensures forall|first: First<K>| #[trigger] tells(*before, first) ==> out == !within(*at, *stop, first),
))]
fn is_behind<K, F: Fn(&K, &K) -> bool>(stop: &Option<K>, at: &K, before: &F) -> bool {
    match stop {
        Some(stop) => {
            let out = comes_first(before, stop, at);
            out
        }
        None => false,
    }
}

/// The last position of a full page that ends before `at`. A row at that same position belongs to the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|x: K, y: K| #[trigger] before.requires((&x, &y)), copies::<K>(),
    ensures
        out matches Some(stop) ==> rows@.len() > 0 && stop == rows@.last().0,
        forall|first: First<K>| #[trigger] tells(*before, first) ==> match out {
            Some(stop) => rows@.len() > 0 && stop == rows@.last().0 && less(first, stop, *at),
            None => rows@.len() < size || rows@.len() == 0 || !less(first, rows@.last().0, *at),
        },
))]
fn full_before<K: Clone, R, F: Fn(&K, &K) -> bool>(rows: &[(K, R)], size: usize, at: &K, before: &F) -> Option<K> {
    let last = rows.last()?;
    if rows.len() < size { return None; }
    let is_past = comes_first(before, &last.0, at);
    if !is_past { return None; }
    let stop = last.0.clone();
    #[cfg(verus_keep_ghost)]
    proof! { assert(cloned(last.0, stop)); }
    Some(stop)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K, R> Part<K, R> {
    /// The page itself, where it moved on from the position `after` that it was read after. A first page has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|x: K, y: K| #[trigger] before.requires((&x, &y)),
        ensures
            out matches Ok(page) ==> page == self,
            forall|first: First<K>| orders(first) && #[trigger] tells(before, first) && in_order(self.rows@, first) ==> match out {
                Ok(page) => page == self && (after is Some ==> self.advances(*after->0, first)),
                Err(_) => after is Some && !self.advances(*after->0, first),
            },
    ))]
    pub fn moved_on<F: Fn(&K, &K) -> bool>(self, after: Option<&K>, before: F) -> Result<Self, Stands> {
        let after = match after {
            Some(after) => after,
            None => return Ok(self),
        };
        if let Some(stop) = &self.stop {
            let stop_moved = comes_first(&before, after, stop);
            if !stop_moved { return Err(Stands::Stop); }
        }
        if let Some(row) = self.rows.as_slice().first() {
            let row_moved = comes_first(&before, after, &row.0);
            if !row_moved {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|first: First<K>| orders(first) && #[trigger] tells(before, first) && in_order(self.rows@, first)
                        implies !less(first, *after, self.rows@[0].0) by {}
                }
                return Err(Stands::Row);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|first: First<K>| orders(first) && #[trigger] tells(before, first) && in_order(self.rows@, first)
                implies past(self.rows@, *after, first) by {
                all_past(self.rows@, *after, first);
            }
        }
        Ok(self)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Clone, R> Part<K, R> {
    /// One page of two parts that were read after the same position. `before` tells which position comes first, in the
    /// direction of the listing.
    ///
    /// The page ends at the first stop of a part, or once it is full. Rows of one position stay together, so a page can hold
    /// more than `size` rows where the last ones share their position.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|x: K, y: K| #[trigger] before.requires((&x, &y)),
            copies::<K>(),
        ensures
            forall|first: First<K>| #[trigger] merge_order(self.rows@, other.rows@, before, first) ==> {
                &&& out.merges(self, other, first)
                &&& fits(out.rows@, size.holds(), first)
                &&& forall|after: K| #[trigger] self.advances(after, first) && #[trigger] other.advances(after, first)
                    ==> out.advances(after, first)
            },
    ))]
    pub fn merge<F: Fn(&K, &K) -> bool>(self, other: Self, size: PageSize, before: F) -> Self {
        let Self { rows: left_rows, stop: left_stop } = self;
        let Self { rows: right_rows, stop: right_stop } = other;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost l = left_rows@;
            let ghost r = right_rows@;
            let ghost mut n: int = 0;
            let ghost mut m: int = 0;
        }
        let stop = first_stop(left_stop, right_stop, &before);
        let most = size.most();
        let mut left = left_rows.into_iter();
        let mut right = right_rows.into_iter();
        let mut next_left = left.next();
        let mut next_right = right.next();
        let mut rows: Vec<(K, R)> = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(after_head(l, 0) =~= IteratorSpec::remaining(&left));
            assert(after_head(r, 0) =~= IteratorSpec::remaining(&right));
            assert(l.take(0) =~= Seq::empty());
            assert(r.take(0) =~= Seq::empty());
            assert(rows@ =~= Seq::empty());
            nothing_is_shared::<K, R>();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                l == self.rows@, r == other.rows@,
                forall|x: K, y: K| #[trigger] before.requires((&x, &y)),
                copies::<K>(),
                most == size.holds(), most >= 1,
                stop == self.stop || stop == other.stop,
                0 <= n <= l.len(), 0 <= m <= r.len(),
                next_left == head(l, n), IteratorSpec::remaining(&left) == after_head(l, n),
                next_right == head(r, m), IteratorSpec::remaining(&right) == after_head(r, m),
                shared(l.take(n), r.take(m), rows@),
                forall|first: First<K>| #[trigger] merge_order(l, r, before, first) ==> {
                    &&& self.stop matches Some(held) ==> stop is Some && !less(first, held, stop->0)
                    &&& other.stop matches Some(held) ==> stop is Some && !less(first, held, stop->0)
                    &&& placed(l, n, rows@, stop, first)
                    &&& placed(r, m, rows@, stop, first)
                    &&& in_order(rows@, first)
                    &&& fits(rows@, most as int, first)
                    &&& forall|i: int| 0 <= i < rows@.len() ==> within((#[trigger] rows@[i]).0, stop, first)
                    &&& forall|after: K| #[trigger] past(l, after, first) && #[trigger] past(r, after, first)
                        ==> past(rows@, after, first)
                },
            decreases l.len() - n + r.len() - m,
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost mut from_left: bool = false;
                let ghost told = rows@;
            }
            let row = match (next_left, next_right) {
                (Some(a), Some(b)) => {
                    let is_right = comes_first(&before, &b.0, &a.0);
                    if is_right {
                        next_left = Some(a);
                        next_right = right.next();
                        #[cfg(verus_keep_ghost)]
                        proof! { from_left = false; }
                        b
                    } else {
                        next_right = Some(b);
                        next_left = left.next();
                        #[cfg(verus_keep_ghost)]
                        proof! { from_left = true; }
                        a
                    }
                }
                (Some(a), None) => {
                    next_right = None;
                    next_left = left.next();
                    #[cfg(verus_keep_ghost)]
                    proof! { from_left = true; }
                    a
                }
                (None, Some(b)) => {
                    next_left = None;
                    next_right = right.next();
                    #[cfg(verus_keep_ghost)]
                    proof! { from_left = false; }
                    b
                }
                (None, None) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|first: First<K>| #[trigger] merge_order(l, r, before, first) implies
                            splits(l, n, stop, first) && splits(r, m, stop, first) by {}
                    }
                    return Self { rows, stop };
                }
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(from_left ==> n < l.len() && row == l[n]);
                assert(!from_left ==> m < r.len() && row == r[m]);
                assert forall|first: First<K>| #[trigger] merge_order(l, r, before, first) implies
                    (n < l.len() ==> !less(first, l[n].0, row.0))
                    && (m < r.len() ==> !less(first, r[m].0, row.0)) by {}
            }
            let behind = is_behind(&stop, &row.0, &before);
            if behind {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|first: First<K>| #[trigger] merge_order(l, r, before, first) implies
                        splits(l, n, stop, first) && splits(r, m, stop, first) by {
                        split_at(l, n, rows@, stop, stop, row.0, first);
                        split_at(r, m, rows@, stop, stop, row.0, first);
                    }
                }
                return Self { rows, stop };
            }
            let full = full_before(rows.as_slice(), most, &row.0, &before);
            if full.is_some() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|first: First<K>| #[trigger] merge_order(l, r, before, first) implies {
                        &&& splits(l, n, full, first)
                        &&& splits(r, m, full, first)
                        &&& self.stop matches Some(held) ==> !less(first, held, full->0)
                        &&& other.stop matches Some(held) ==> !less(first, held, full->0)
                        &&& forall|after: K| #[trigger] self.advances(after, first) && #[trigger] other.advances(after, first)
                            ==> less(first, after, full->0)
                    } by {
                        split_at(l, n, rows@, stop, full, row.0, first);
                        split_at(r, m, rows@, stop, full, row.0, first);
                        assert(rows@[rows@.len() - 1] == rows@.last());
                        assert(within(rows@[rows@.len() - 1].0, stop, first));
                        if self.stop is Some { not_after(first, full->0, stop->0, self.stop->0); }
                        if other.stop is Some { not_after(first, full->0, stop->0, other.stop->0); }
                    }
                }
                return Self { rows, stop: full };
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|first: First<K>| #[trigger] merge_order(l, r, before, first) implies {
                    &&& in_order(told.push(row), first)
                    &&& placed(l, if from_left { n + 1 } else { n }, told.push(row), stop, first)
                    &&& placed(r, if from_left { m } else { m + 1 }, told.push(row), stop, first)
                    &&& fits(told.push(row), most as int, first)
                    &&& forall|i: int| 0 <= i < told.push(row).len() ==> within((#[trigger] told.push(row)[i]).0, stop, first)
                    &&& forall|after: K| #[trigger] past(l, after, first) && #[trigger] past(r, after, first)
                        ==> past(told.push(row), after, first)
                } by {
                    if from_left { takes(l, n, r, m, told, stop, first); } else { takes(r, m, l, n, told, stop, first); }
                    assert forall|after: K| #[trigger] past(l, after, first) && #[trigger] past(r, after, first)
                        implies past(told.push(row), after, first) by {
                        assert(past(told, after, first));
                        assert(less(first, after, row.0));
                        assert forall|i: int| 0 <= i < told.len() + 1
                            implies less(first, after, (#[trigger] told.push(row)[i]).0) by {
                            if i < told.len() { assert(told.push(row)[i] == told[i]); }
                        }
                    }
                    still_fits(told, row, most as int, first);
                }
            }
            rows.push(row);
            #[cfg(verus_keep_ghost)]
            proof! {
                broadcast use vstd::multiset::group_multiset_axioms;
                broadcast use vstd::seq_lib::group_to_multiset_ensures;
                if from_left {
                    assert(l.take(n + 1) =~= l.take(n).push(row));
                    assert(l.take(n + 1).to_multiset().add(r.take(m).to_multiset())
                        =~= l.take(n).to_multiset().add(r.take(m).to_multiset()).insert(row));
                    assert(after_head(l, n).len() > 0 ==> after_head(l, n)[0] == l[n + 1]);
                    n = n + 1;
                    assert(IteratorSpec::remaining(&left) =~= after_head(l, n));
                } else {
                    assert(r.take(m + 1) =~= r.take(m).push(row));
                    assert(l.take(n).to_multiset().add(r.take(m + 1).to_multiset())
                        =~= l.take(n).to_multiset().add(r.take(m).to_multiset()).insert(row));
                    assert(after_head(r, m).len() > 0 ==> after_head(r, m)[0] == r[m + 1]);
                    m = m + 1;
                    assert(IteratorSpec::remaining(&right) =~= after_head(r, m));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The pages of two listings in one order, up to the end. `cap` is the most rows that one part gives.
    fn read(listings: [&[u32]; 2], cap: usize, size: usize, before: fn(&u32, &u32) -> bool) -> Vec<(u32, usize)> {
        let (mut told, mut after) = (Vec::new(), None);
        loop {
            let [left, right] = [0, 1].map(|from| {
                let left: Vec<_> = listings[from].iter().filter(|at| after.is_none_or(|after| before(&after, at))).collect();
                let rows: Vec<_> = left.iter().take(cap).map(|at| (**at, from)).collect();
                Part { stop: rows.last().filter(|_| left.len() > cap).map(|(at, _)| *at), rows }
            });
            let page = left.merge(right, PageSize(size), before).moved_on(after.as_ref(), before).unwrap();
            told.extend(page.rows);
            after = page.stop;
            if after.is_none() { return told; }
        }
    }

    #[test]
    fn all_merged_pages_tell_each_row_once_where_the_parts_stop_early() {
        for cap in 1..6 {
            for size in 1..8 {
                assert_eq!(read([&[10, 9, 8, 7], &[6, 5, 4]], cap, size, |a, b| a > b),
                    [(10, 0), (9, 0), (8, 0), (7, 0), (6, 1), (5, 1), (4, 1)], "cap {cap}, size {size}");
                assert_eq!(read([&[1, 3, 5], &[1, 2, 5, 6]], cap, size, |a, b| a < b),
                    [(1, 0), (1, 1), (2, 1), (3, 0), (5, 0), (5, 1), (6, 1)], "cap {cap}, size {size}");
            }
        }
    }

    #[test]
    fn a_part_that_stopped_without_a_row_holds_the_page_back() {
        let stopped = || Part::<u32, ()> { rows: vec![], stop: Some(4) };
        let page = stopped().merge(Part { rows: vec![(6, ())], stop: None }, PageSize(8), |a, b| a < b);
        assert_eq!(page, stopped());
        let page = stopped().merge(Part { rows: vec![(3, ()), (4, ()), (6, ())], stop: None }, PageSize(8), |a, b| a < b);
        assert_eq!(page, Part { rows: vec![(3, ()), (4, ())], stop: Some(4) });
    }

    #[test]
    fn a_page_that_neither_ends_nor_moves_on_is_refused() {
        let up = |a: &u32, b: &u32| a < b;
        let part = |rows: &[u32], stop| Part { rows: rows.iter().map(|at| (*at, ())).collect(), stop };
        for stop in [3, 4] {
            let page = part(&[], Some(stop)).merge(part(&[6], None), PageSize(8), up);
            assert_eq!(page.moved_on(Some(&4), up), Err(Stands::Stop), "a part that stands holds the whole page back");
        }
        assert_eq!(part(&[4, 6], Some(6)).moved_on(Some(&4), up), Err(Stands::Row));
        assert_eq!(part(&[4], None).moved_on(Some(&4), up), Err(Stands::Row));
        for page in [part(&[], None), part(&[], Some(5)), part(&[5, 6], Some(6))] {
            assert_eq!(page.clone().moved_on(Some(&4), up), Ok(page));
        }
        assert_eq!(part(&[1], Some(1)).moved_on(None, up), Ok(part(&[1], Some(1))));
    }

    #[test]
    fn rows_of_one_position_are_told_on_one_page() {
        let page = Part { rows: vec![(5, 'a'), (6, 'a')], stop: None }
            .merge(Part { rows: vec![(5, 'b')], stop: None }, PageSize(1), |a: &u32, b| a < b);
        assert_eq!(page, Part { rows: vec![(5, 'a'), (5, 'b')], stop: Some(5) });
    }
}
