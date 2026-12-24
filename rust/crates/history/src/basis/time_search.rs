//! Which version a search by time asks for next, and which versions its answer leaves.
//!
//! The versions of one surviving span carry times that never go down. Those that no data time reaches come first.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The versions, both ends included, among which the one that a search looks for still lies.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Candidates {
    pub(super) first: u64,
    pub(super) last: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Candidates {
    /// The version to ask for in a search for the last one that a time has seen. Power-of-two steps keep the probes for a fixed
    /// pin stable as the head advances. None where one candidate is left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> self.last <= self.first,
            out matches Some(at) ==> self.first < at <= self.last,
    ))]
    pub(super) fn far(self) -> Option<u64> {
        if self.last <= self.first { return None; }
        let width = self.last - self.first;
        let mut step: u64 = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant 1 <= step <= width,
            decreases width - step,
        ))]
        while step <= width / 2 {
            step *= 2;
        }
        Some(self.first + step)
    }

    /// The version to ask for in a search for the first one that reaches a time. None where one candidate is left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> self.last <= self.first,
            out matches Some(at) ==> self.first <= at < self.last,
    ))]
    pub(super) fn middle(self) -> Option<u64> {
        if self.last <= self.first { return None; }
        Some(self.first + (self.last - self.first) / 2)
    }

    /// What is left of a search for the last version that a time has seen, where `seen` says whether it has seen `at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            seen ==> out.first == at && out.last == self.last,
            !seen ==> out.first == self.first && out.last == if at == 0 { 0 } else { (at - 1) as u64 },
    ))]
    pub(super) fn after_seen(self, at: u64, seen: bool) -> Self {
        if seen { return Self { first: at, last: self.last }; }
        Self { first: self.first, last: if at == 0 { 0 } else { at - 1 } }
    }

    /// What is left of a search for the first version that reaches a time, where `reached` says whether `at` does. The last
    /// candidate stays even where it does not, because then none does.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            reached ==> out.first == self.first && out.last == at,
            !reached && at < self.last ==> out.first == at + 1 && out.last == self.last,
            !reached && at >= self.last ==> out == self,
    ))]
    pub(super) fn after_reached(self, at: u64, reached: bool) -> Self {
        if reached { return Self { first: self.first, last: at }; }
        if at < self.last { Self { first: at + 1, last: self.last } } else { self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_searches_find_the_edge_wherever_it_lies() {
        for last in 0..40_u64 {
            for edge in 0..=last {
                let mut left = Candidates { first: 0, last };
                while let Some(at) = left.far() { left = left.after_seen(at, at <= edge); }
                assert_eq!((left.first, left.last), (edge, edge));
                let mut left = Candidates { first: 0, last };
                while let Some(at) = left.middle() { left = left.after_reached(at, at >= edge); }
                assert_eq!((left.first, left.last), (edge, edge));
            }
        }
    }

    #[test]
    fn a_far_probe_steps_by_a_power_of_two() {
        for (last, step) in [(1, 1), (2, 2), (3, 2), (4, 4), (7, 4), (u64::MAX, 1 << 63)] {
            assert_eq!(Candidates { first: 0, last }.far(), Some(step));
        }
        assert_eq!(Candidates { first: 5, last: 5 }.far(), None);
    }

    #[test]
    fn a_last_candidate_that_is_not_reached_stays() {
        let left = Candidates { first: 3, last: 5 };
        assert_eq!(left.after_reached(5, false), left);
        assert_eq!(left.after_reached(4, false), Candidates { first: 5, last: 5 });
    }
}
