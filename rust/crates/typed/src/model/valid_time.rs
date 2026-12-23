//! When a row version holds: `[from, to)`, or from `from` on where it has no end.
//!
//! An index stores an open end as the greatest instant, so no version is made that would hold there alone.

#![allow(unexpected_cfgs)]

use crate::filter::instants;

#[cfg(verus_keep_ghost)]
use crate::filter::instants::{meets, shown};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A row version's valid time `[from, to)` in microseconds; a table without valid time keeps [`ValidTime::ALWAYS`].
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
// lean-link: valid_selection
pub struct ValidTime {
    pub from: i64,
    pub to: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The version holds at `at`.
// lean-link: valid_selection
pub open spec fn holds(valid: ValidTime, at: i64) -> bool { shown(valid.from, valid.to, at) }

/// Where an index stores the end: the greatest instant for an open one.
pub open spec fn stored_end(to: Option<i64>) -> i64 { match to { Some(end) => end, None => i64::MAX } }

/// The version of these edges, where it holds at an instant before the greatest one.
pub open spec fn made(from: i64, to: Option<i64>) -> Option<ValidTime> {
    if from < stored_end(to) { Some(ValidTime { from, to }) } else { None }
}

pub open spec fn later(a: i64, b: i64) -> i64 { if a < b { b } else { a } }

/// The earlier of two ends. An open end is later than every other.
pub open spec fn sooner(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(left), Some(right)) => Some(if left < right { left } else { right }),
        (Some(left), None) => Some(left),
        (None, right) => right,
    }
}

pub open spec fn shared(held: ValidTime, edit: ValidTime) -> Option<ValidTime> {
    made(later(held.from, edit.from), sooner(held.to, edit.to))
}

/// What is left of `held` before `both`, the part that it shares with an edit.
pub open spec fn left_before(held: ValidTime, both: ValidTime) -> Option<ValidTime> { made(held.from, Some(both.from)) }

/// What is left of `held` after `both`.
pub open spec fn left_after(held: ValidTime, both: ValidTime) -> Option<ValidTime> {
    match both.to { Some(end) => made(end, held.to), None => None }
}

/// The part exists and holds at `at`.
pub open spec fn part_holds(part: Option<ValidTime>, at: i64) -> bool {
    match part { Some(valid) => holds(valid, at), None => false }
}

/// The two parts hold at exactly the instants of `held` that the edit does not cover. The greatest instant is no instant.
pub proof fn an_overwrite_leaves_the_rest(held: ValidTime, edit: ValidTime, at: i64)
    requires at < i64::MAX,
    ensures
        shared(held, edit) is None ==> !(holds(held, at) && holds(edit, at)),
        shared(held, edit) matches Some(both) ==>
            (part_holds(left_before(held, both), at) || part_holds(left_after(held, both), at))
                == (holds(held, at) && !holds(edit, at)),
{
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValidTime {
    /// The open end is the last instant and is not part of the valid time, so a version that starts there holds nowhere.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == made(from, to)))]
    pub fn new(from: i64, to: Option<i64>) -> Option<Self> {
        if from < to.unwrap_or(i64::MAX) { Some(Self { from, to }) } else { None }
    }

    /// The valid time that is stored as `[from, end)`, with the greatest instant for an open end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.from == from, stored_end(out.to) == end, out.to != Some(i64::MAX),
    ))]
    pub fn stored(from: i64, end: i64) -> Self {
        Self { from, to: if end == i64::MAX { None } else { Some(end) } }
    }

    /// The first instant the version holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.from))]
    pub fn from(&self) -> i64 { self.from }

    /// The instant the version stops holding (`None`: never).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.to))]
    pub fn to(&self) -> Option<i64> { self.to }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(*self, instant)))]
    pub fn contains(&self, instant: i64) -> bool { instants::contains(self.from, self.to, instant) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == meets(self.from, self.to, other.from, other.to)))]
    pub fn overlaps(&self, other: &Self) -> bool {
        instants::overlaps(self.from, self.to, other.from, other.to)
    }

    /// What an overwrite by `edit` leaves of the version, before the edit and after it. A disjoint edit has no effect.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None == (shared(self, edit) is None),
            out matches Some(edges) ==> edges@[0] == left_before(self, shared(self, edit)->Some_0),
            out matches Some(edges) ==> edges@[1] == left_after(self, shared(self, edit)->Some_0),
    ))]
    pub fn overwrite_edges(self, edit: Self) -> Option<[Option<Self>; 2]> {
        let overlap = self.intersection(edit)?;
        let before = Self::new(self.from, Some(overlap.from));
        let after = match overlap.to {
            Some(end) => Self::new(end, self.to),
            None => None,
        };
        Some([before, after])
    }

    /// What `other` leaves of this valid time around `at`: it ends where `other` begins, or begins where `other` ends.
    /// A version that holds at `at` leaves nothing there, so then this is unchanged.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            holds(self, at) && !holds(other, at) ==> {
                &&& holds(out, at)
                &&& forall|i: i64| #[trigger] holds(out, i) ==> holds(self, i) && !holds(other, i)
                &&& forall|i: i64| #[trigger] holds(self, i) && !holds(out, i) && i < at ==> (other.to matches Some(end) && i < end)
                &&& forall|i: i64| #[trigger] holds(self, i) && !holds(out, i) && at < i ==> other.from <= i
            },
            holds(other, at) ==> out == self,
    ))]
    pub fn beside(self, other: Self, at: i64) -> Self {
        if at < other.from {
            let to = match self.to { Some(to) if to < other.from => to, _ => other.from };
            return Self { from: self.from, to: Some(to) };
        }
        match other.to {
            Some(end) if end <= at => Self { from: if self.from < end { end } else { self.from }, to: self.to },
            _ => self,
        }
    }

    /// The instants at which both versions hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == shared(self, other),
            out matches Some(both) ==> forall|at: i64| #[trigger] holds(both, at) == (holds(self, at) && holds(other, at)),
            out is None ==> forall|at: i64| at < i64::MAX && #[trigger] holds(self, at) ==> !holds(other, at),
    ))]
    pub fn intersection(self, other: Self) -> Option<Self> {
        let from = if self.from < other.from { other.from } else { self.from };
        let to = match (self.to, other.to) {
            (Some(left), Some(right)) => Some(if left < right { left } else { right }),
            (Some(left), None) => Some(left),
            (None, right) => right,
        };
        Self::new(from, to)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid(from: i64, to: Option<i64>) -> ValidTime { ValidTime { from, to } }

    #[test]
    fn a_new_version_takes_the_gap_between_its_neighbours() {
        let gap = |held: &[ValidTime], at| held.iter().fold(ValidTime::ALWAYS, |free, other| free.beside(*other, at));
        let held = [valid(30, None), valid(-9, Some(2)), valid(10, Some(20)), valid(2, Some(5))];
        assert_eq!(gap(&held, 7), valid(5, Some(10)));
        assert_eq!(gap(&held, 5), valid(5, Some(10)));
        assert_eq!(gap(&held, 25), valid(20, Some(30)));
        assert_eq!(gap(&held, -10), valid(i64::MIN, Some(-9)));
        assert_eq!(gap(&held[1..], 25), valid(20, None));
        assert_eq!(gap(&[], 7), ValidTime::ALWAYS);
    }

    #[test]
    fn an_overwrite_leaves_what_the_edit_does_not_cover() {
        for from in -2..3 {
            for to in [Some(1), Some(3), None] {
                for edit in [valid(0, Some(2)), valid(-5, None), valid(1, None), valid(-5, Some(0)), valid(7, Some(9))] {
                    let held = valid(from, to);
                    let left = held.overwrite_edges(edit);
                    for at in -4..12 {
                        let kept = match left {
                            Some(edges) => edges.iter().flatten().any(|edge| edge.contains(at)),
                            None => held.contains(at),
                        };
                        assert_eq!(kept, held.contains(at) && !edit.contains(at), "{held:?} {edit:?} {at}");
                    }
                }
            }
        }
    }
}
