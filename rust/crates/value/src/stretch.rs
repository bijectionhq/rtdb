//! The positions from a base through an end, as a log segment, a pack or an archived suffix holds them.
//!
//! Both ends belong to the stretch, and the first position of a log is 1. A segment that holds no record yet has its end
//! just before its base, so an empty stretch still has a place. A base of 0 and an end further below the base are no
//! stretch, and [`Stretch::new`] alone tells it. No sum here passes the last number.
//!
//! `verification/verus/numbers` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Every position after `before` through `end`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stretch { before: u64, end: u64 }

#[cfg(verus_keep_ghost)]
verus! {

impl Stretch {
    /// The position before the first one, and the last one. They are equal where the stretch is empty.
    pub closed spec fn edges(self) -> (int, int) { (self.before as int, self.end as int) }

    pub open spec fn wf(self) -> bool { self.edges().0 <= self.edges().1 }

    pub open spec fn holds(self, at: int) -> bool { self.edges().0 < at <= self.edges().1 }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Stretch {
    /// The positions `base` through `end`, or none where no stretch has these ends.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (0 < base && base <= end + 1),
        out matches Some(all) ==> all.wf() && all.edges() == (base - 1, end as int),
        out matches Some(all) ==> forall|at: int| #[trigger] all.holds(at) == (base <= at <= end),
    ))]
    pub fn new(base: u64, end: u64) -> Option<Self> {
        if base == 0 || end < base - 1 { return None; }
        Some(Self { before: base - 1, end })
    }

    /// The positions after `before` through `end`, or none where `end` is not later: what a reader that saw `before` has
    /// still to see.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.wf(), out.edges() == (before as int, if end < before { before as int } else { end as int }),
        forall|at: int| #[trigger] out.holds(at) == (before < at <= end),
    ))]
    pub fn past(before: u64, end: u64) -> Self {
        Self { before, end: if end < before { before } else { end } }
    }

    /// How many positions it holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out == self.edges().1 - self.edges().0,
    ))]
    pub fn len(self) -> u64 { self.end.saturating_sub(self.before) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(exists|at: int| self.holds(at))))]
    pub fn is_empty(self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { if self.before < self.end { assert(self.holds(self.end as int)); } }
        self.end <= self.before
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(at as int)))]
    pub fn contains(self, at: u64) -> bool { self.before < at && at <= self.end }

    /// The first position and the last one, or none where it is empty.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self.edges().0 < self.edges().1),
        out matches Some((first, last)) ==> first == self.edges().0 + 1 && last == self.edges().1,
    ))]
    pub fn ends(self) -> Option<(u64, u64)> {
        if self.before < self.end { Some((self.before + 1, self.end)) } else { None }
    }

    /// Whether `next` starts right after this one ends, with no position between them or in both.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.edges().1 == next.edges().0)))]
    pub fn touches(self, next: Self) -> bool { self.end == next.before }

    /// Both together, where `next` starts right after this one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(), next.wf(),
        ensures
            (out is Some) == (self.edges().1 == next.edges().0),
            out matches Some(both) ==> both.wf() && both.edges() == (self.edges().0, next.edges().1),
            out matches Some(both) ==>
                forall|at: int| #[trigger] both.holds(at) == (self.holds(at) || next.holds(at)),
    ))]
    pub fn join(self, next: Self) -> Option<Self> {
        if !self.touches(next) { return None; }
        Some(Self { before: self.before, end: next.end })
    }

    /// Its first `count` positions, or all where it has no more, and the ones after them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out.0.wf(), out.1.wf(),
            out.0.edges().0 == self.edges().0, out.0.edges().1 == out.1.edges().0, out.1.edges().1 == self.edges().1,
            out.0.edges().1 == if self.edges().0 + count < self.edges().1 { self.edges().0 + count } else { self.edges().1 },
            forall|at: int| #[trigger] self.holds(at) == (out.0.holds(at) || out.1.holds(at)),
    ))]
    pub fn cut(self, count: u64) -> (Self, Self) {
        let at = if self.before < self.end && count < self.end - self.before { self.before + count } else { self.end };
        (Self { before: self.before, end: at }, Self { before: at, end: self.end })
    }
}

#[cfg(test)]
mod tests {
    use super::Stretch;

    #[test]
    fn an_end_just_before_the_base_is_empty_and_one_further_below_is_none() {
        assert!(Stretch::new(1, 0).unwrap().is_empty());
        assert!(Stretch::new(5, 4).unwrap().is_empty());
        assert_eq!(Stretch::new(5, 3), None);
        assert_eq!(Stretch::new(0, 0), None);
        assert_eq!(Stretch::new(0, u64::MAX), None);
    }

    #[test]
    fn the_last_position_is_counted() {
        let last = Stretch::new(u64::MAX, u64::MAX).unwrap();
        assert_eq!((last.len(), last.contains(u64::MAX), last.contains(u64::MAX - 1)), (1, true, false));
        assert_eq!(Stretch::new(1, u64::MAX).unwrap().len(), u64::MAX);
    }

    #[test]
    fn what_is_past_a_position_ends_at_the_last_and_leaves_that_position_out() {
        assert_eq!(Stretch::past(4, 7).ends(), Some((5, 7)));
        assert_eq!(Stretch::past(6, 7).ends(), Some((7, 7)));
        let past = Stretch::past(4, 7);
        assert_eq!([4, 5, 7, 8].map(|at| past.contains(at)), [false, true, true, false]);
        for none in [Stretch::past(7, 7), Stretch::past(8, 7), Stretch::past(u64::MAX, u64::MAX)] {
            assert_eq!((none.ends(), none.len()), (None, 0));
        }
    }

    #[test]
    fn only_neighbours_join_and_a_cut_gives_neighbours() {
        let (low, high) = (Stretch::new(3, 5).unwrap(), Stretch::new(6, 9).unwrap());
        assert_eq!(low.join(high), Stretch::new(3, 9));
        assert_eq!((high.join(low), low.join(low)), (None, None));
        assert_eq!(Stretch::new(3, 9).unwrap().cut(3), (low, high));
        let (all, none) = low.cut(u64::MAX);
        assert_eq!((all, none.is_empty(), none.ends()), (low, true, None));
    }
}
