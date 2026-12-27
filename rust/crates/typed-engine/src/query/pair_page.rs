//! The page of pairs of an equality join.
//!
//! A left slot gives [`emissions`] pairs once its right run is known. [`PairPage`] takes the left slots one after another from a
//! position and ends at its limit with the position of the next pair. The Verus area `pair_page` proves that pages which follow
//! each other's positions give every pair of the join once and in order.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed_model::query::equijoin::{left_alone, shows_right, Mode};
#[cfg(verus_keep_ghost)]
use rtdb_typed_model::query::join_mode::{right_shown, stands_alone};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Pair {
    pub left: usize,
    pub right: Option<usize>,
}

/// The next pair: a left ordinal and the number of its pairs already
/// emitted. It depends only on the inputs and the logical order, never on
/// the strategy.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Eq, PartialEq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Resume {
    pub left: usize,
    pub emitted: usize,
}

/// The position names no pair that is still to emit.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct StalePosition;

/// The pairs of one page from a position on, and the position of the next pair once the page is full.
pub(super) struct PairPage {
    pub(super) pairs: Vec<Pair>,
    pub(super) resume: Option<Resume>,
    pub(super) from: Resume,
    pub(super) limit: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The left slot gives a pair in `pairs`, or gave one on an earlier page, as the slot `from` did if it has `begun`.
pub open spec fn shown(pairs: Seq<Pair>, from: int, begun: bool, left: int) -> bool {
    (begun && left == from) || exists|i: int| 0 <= i < pairs.len() && (#[trigger] pairs[i]).left == left
}

/// How many left slots of `from..to` give no pair.
pub open spec fn unshown(pairs: Seq<Pair>, from: int, begun: bool, to: int) -> int
    decreases to - from,
{
    if to <= from { 0 } else { unshown(pairs, from, begun, to - 1) + if shown(pairs, from, begun, to - 1) { 0int } else { 1int } }
}

pub open spec fn left_ascending(pairs: Seq<Pair>) -> bool {
    forall|i: int, j: int| 0 <= i < j < pairs.len() ==> (#[trigger] pairs[i]).left <= (#[trigger] pairs[j]).left
}

pub open spec fn emitted(mode: Mode, matches: int) -> int {
    if matches > 0 && right_shown(mode) { matches } else if stands_alone(mode, matches > 0) { 1 } else { 0 }
}

/// The first pair that a page from `from` on takes of the left slot.
pub open spec fn first_of(from: Resume, left: int) -> int {
    if left == from.left { from.emitted as int } else { 0 }
}

/// Where a page with `room` for more pairs ends in a left slot that gives `count` pairs.
pub open spec fn end_of(first: int, count: int, room: int) -> int {
    if count - first > room { first + room } else { count }
}

impl PairPage {
    pub closed spec fn from(self) -> Resume { self.from }

    pub closed spec fn limit(self) -> int { self.limit as int }

    pub(super) open spec fn open(self) -> bool { self.resume is None && self.pairs@.len() <= self.limit() }
}
}

/// Pairs one left slot emits once its right run is known. Semi and anti
/// need only whether the run is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == emitted(mode, matches as int)))]
pub fn emissions(mode: Mode, matches: usize) -> usize {
    let matched = matches > 0;
    if matched && shows_right(mode) { matches } else if left_alone(mode, matched) { 1 } else { 0 }
}

/// How many left slots of `from..to` give no pair. `pairs` follow the left order, and `begun` says that an earlier page gave a
/// pair of `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left_ascending(pairs@), from <= to,
    ensures out == unshown(pairs@, from as int, begun, to as int),
))]
pub(super) fn slots_without_pair(pairs: &[Pair], from: usize, begun: bool, to: usize) -> usize {
    let (mut left, mut next, mut count): (usize, usize, usize) = (from, 0, 0);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left_ascending(pairs@),
            from <= left <= to,
            next <= pairs@.len(),
            count <= left - from,
            count == unshown(pairs@, from as int, begun, left as int),
            forall|i: int| 0 <= i < next ==> (#[trigger] pairs@[i]).left < left,
        decreases to - left,
    ))]
    while left < to {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= pairs@.len(),
                forall|i: int| 0 <= i < next ==> (#[trigger] pairs@[i]).left < left,
            ensures next < pairs@.len() ==> pairs@[next as int].left >= left,
            decreases pairs@.len() - next,
        ))]
        while next < pairs.len() && pairs[next].left < left { next += 1; }
        let gives = (begun && left == from) || (next < pairs.len() && pairs[next].left == left);
        if !gives { count += 1; }
        left += 1;
    }
    count
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PairPage {
    /// An empty page from `from` on. The start is a position of every join, also of one without left slots.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Err == (from.left >= lefts && (from.left > 0 || from.emitted > 0)),
            out matches Ok(page) ==> page.open() && page.pairs@.len() == 0 && page.from() == from && page.limit() == limit,
    ))]
    pub(super) fn starting(from: Resume, lefts: usize, limit: usize) -> Result<Self, StalePosition> {
        if from.left >= lefts && (from.left > 0 || from.emitted > 0) {
            return Err(StalePosition);
        }
        Ok(Self { pairs: Vec::with_capacity(limit), resume: None, from, limit })
    }

    /// How many pairs of the left slot earlier pages hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_of(self.from(), left as int)))]
    pub(super) fn skipped(&self, left: usize) -> usize {
        if left == self.from.left { self.from.emitted } else { 0 }
    }

    /// Takes the pairs of the left slot that fit. `right` gives the right slot of its `nth` pair. The answer is whether the page
    /// goes on with the next left slot. A position inside the slot always names a pair still to emit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).open(),
            forall|nth: usize| nth < count ==> #[trigger] call_requires(right, (nth,)),
        ensures
            final(self).from() == old(self).from(),
            final(self).limit() == old(self).limit(),
            ({
                let first = first_of(old(self).from(), left as int);
                let end = end_of(first, count as int, old(self).limit() - old(self).pairs@.len());
                let held = old(self).pairs@.len() as int;
                &&& out is Err == (first > 0 && first >= count)
                &&& out is Err ==> *final(self) == *old(self)
                &&& out matches Ok(on) ==> {
                    &&& on == (end == count)
                    &&& final(self).resume == if on { None } else { Some(Resume { left, emitted: end as usize }) }
                    &&& final(self).pairs@.len() == held + (end - first)
                    &&& final(self).pairs@.take(held) == old(self).pairs@
                    &&& forall|i: int| held <= i < final(self).pairs@.len() ==> {
                        let pair = #[trigger] final(self).pairs@[i];
                        pair.left == left && call_ensures(right, ((first + (i - held)) as usize,), pair.right)
                    }
                }
            }),
    ))]
    pub(super) fn take<R: Fn(usize) -> Option<usize>>(&mut self, left: usize, count: usize, right: R) -> Result<bool, StalePosition> {
        let first = self.skipped(left);
        if first > 0 && first >= count {
            return Err(StalePosition);
        }
        let room = self.limit - self.pairs.len();
        let more = count - first > room;
        let end = if more { first + room } else { count };
        let mut nth = first;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                forall|nth: usize| nth < count ==> #[trigger] call_requires(right, (nth,)),
                first <= nth <= end <= count,
                self.from() == old(self).from(),
                self.limit() == old(self).limit(),
                self.resume is None,
                self.pairs@.len() == old(self).pairs@.len() + (nth - first),
                self.pairs@.take(old(self).pairs@.len() as int) =~= old(self).pairs@,
                forall|i: int| old(self).pairs@.len() <= i < self.pairs@.len() ==> {
                    let pair = #[trigger] self.pairs@[i];
                    pair.left == left
                        && call_ensures(right, ((first + (i - old(self).pairs@.len())) as usize,), pair.right)
                },
            decreases end - nth,
        ))]
        while nth < end {
            let slot = right(nth);
            self.pairs.push(Pair { left, right: slot });
            nth += 1;
        }
        if more {
            self.resume = Some(Resume { left, emitted: end });
        }
        Ok(!more)
    }
}
