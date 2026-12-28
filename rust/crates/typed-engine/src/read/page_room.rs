//! What a primary page may still read: its candidates, one past the page, and the edits of the histories that it resolves.
//!
//! The Verus area is `page_room`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A stopped source can resume after an observed key, even if none of its rows counted.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WindowStop<'a> {
    Resume,
    Unmarked,
    TooLarge(&'a [u8]),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        WindowStop::Resume => frontier is Some,
        WindowStop::Unmarked => frontier is None && blocked is None,
        WindowStop::TooLarge(key) => frontier is None && blocked == Some(key),
    },
))]
pub(super) fn window_stop<'a>(frontier: Option<&[u8]>, blocked: Option<&'a [u8]>) -> WindowStop<'a> {
    match (frontier, blocked) {
        (Some(_), _) => WindowStop::Resume,
        (None, None) => WindowStop::Unmarked,
        (None, Some(key)) => WindowStop::TooLarge(key),
    }
}

/// Where a walk of a page's ranges stands: the range it reads and the rows it holds.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct WalkCount {
    ranges: usize,
    next: usize,
    limit: usize,
    candidates: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
impl WalkCount {
    pub closed spec fn ranges(self) -> int { self.ranges as int }
    pub closed spec fn at(self) -> int { self.next as int }
    pub closed spec fn limit(self) -> int { self.limit as int }
    pub closed spec fn held(self) -> int { self.candidates as int }

    /// A walk never leaves its ranges, and never holds more than one row past the page.
    pub(super) open spec fn sound(self) -> bool { 0 <= self.at() <= self.ranges() && 0 <= self.held() <= self.limit() + 1 }

    /// The rows that the walk still asks for.
    pub(super) open spec fn room(self) -> int {
        if self.at() < self.ranges() && self.held() <= self.limit() { self.limit() + 1 - self.held() } else { 0 }
    }

    /// Only the held rows and the range that is read change during a walk.
    pub(super) open spec fn same_page(self, other: Self) -> bool {
        self.ranges() == other.ranges() && self.limit() == other.limit()
    }
}

/// The edits that a history of `edits` edits costs. In valid time an edit adds at most two bounds, and the first adds one
/// slice.
pub open spec fn cost(edits: int, temporal: bool) -> int {
    if temporal && edits > 0 { 2 * edits - 1 } else { edits }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WalkCount {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.sound(), out.ranges() == ranges, out.limit() == limit, out.at() == 0, out.held() == 0,
    ))]
    pub(super) fn new(ranges: usize, limit: usize) -> Self { Self { ranges, next: 0, limit, candidates: 0 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub(super) fn next(&self) -> usize { self.next }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.held()))]
    pub(super) fn candidates(&self) -> usize { self.candidates }

    /// The rows that the walk still asks for: none once every range is read or the row past the page is held. The largest
    /// number stands for one more than it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == 0 <==> self.room() == 0,
            out <= self.room(),
            self.room() <= usize::MAX ==> out == self.room(),
    ))]
    pub(super) fn wants(&self) -> usize {
        if self.next >= self.ranges || self.candidates > self.limit { return 0; }
        let left = self.limit - self.candidates;
        if left == usize::MAX { left } else { left + 1 }
    }

    /// Holds a row that `counts`, or refuses one that the walk did not ask for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).same_page(*old(self)), final(self).at() == old(self).at(),
            out ==> old(self).room() > 0 && final(self).held() == old(self).held() + (if counts { 1int } else { 0int }),
            !out ==> final(self).held() == old(self).held(),
            old(self).room() > 0 && old(self).held() < usize::MAX ==> out,
    ))]
    pub(super) fn hold(&mut self, counts: bool) -> bool {
        if self.wants() == 0 || self.candidates == usize::MAX { return false; }
        if counts { self.candidates += 1; }
        true
    }

    /// Goes on to the next range, or refuses where every range is read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).same_page(*old(self)), final(self).held() == old(self).held(),
            out == (old(self).at() < old(self).ranges()),
            final(self).at() == old(self).at() + (if out { 1int } else { 0int }),
    ))]
    pub(super) fn advance(&mut self) -> bool {
        if self.next >= self.ranges { return false; }
        self.next += 1;
        true
    }
}

/// The most edits of one history that `left` pays for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        cost(out as int, temporal) <= left,
        forall|edits: int| out < edits ==> #[trigger] cost(edits, temporal) > left,
))]
pub(super) fn most_edits(left: u64, temporal: bool) -> u64 {
    if temporal { left / 2 + left % 2 } else { left }
}

/// What a history costs, or `None` where `left` does not pay for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (cost(edits as int, temporal) <= left),
        out matches Some(work) ==> work == cost(edits as int, temporal),
))]
pub(super) fn history_cost(edits: u64, temporal: bool, left: u64) -> Option<u64> {
    if edits > most_edits(left, temporal) { return None; }
    if temporal && edits > 0 { Some(edits - 1 + edits) } else { Some(edits) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_walk_holds_one_row_past_its_page_and_then_asks_for_none() {
        let mut walk = WalkCount::new(2, 1);
        assert_eq!(walk.wants(), 2);
        assert!(walk.hold(false) && walk.wants() == 2);
        assert!(walk.hold(true) && walk.advance() && walk.wants() == 1);
        assert!(walk.hold(true) && walk.wants() == 0 && !walk.hold(true));
        assert_eq!((walk.next(), walk.candidates()), (1, 2));
        assert!(walk.advance() && !walk.advance());
        assert_eq!(WalkCount::new(1, usize::MAX).wants(), usize::MAX);
    }

    #[test]
    fn a_history_is_paid_for_up_to_the_most_edits() {
        for temporal in [false, true] {
            for left in [0, 1, 2, 3, 1025, u64::MAX - 1] {
                let most = most_edits(left, temporal);
                assert!(history_cost(most, temporal, left).is_some_and(|cost| cost <= left));
                assert_eq!(history_cost(most + 1, temporal, left), None);
            }
        }
    }
}
