//! When a row version holds: `[from, to)`, or from `from` on where it has no end.
//!
//! An index stores an open end as the greatest instant, so no version is made that would hold there alone.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A row version's valid time `[from, to)` in microseconds; a table without valid time keeps [`ValidTime::ALWAYS`].
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
// lean-link: valid_selection
pub struct ValidTime {
    pub from: i64,
    pub to: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {
/// `[from, to)` holds the instant `at`. Lean `RTDB.Transaction.GuardAnswers.shown`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.shown
// lean-link: valid_selection
pub open spec fn shown(from: i64, to: Option<i64>, at: i64) -> bool {
    &&& from <= at
    &&& to matches Some(end) ==> at < end
}

/// `[from, to)` and `[since, until)` each start before the other ends. Lean `GuardAnswers.meets`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.meets
// lean-link: valid_selection
pub open spec fn meets(from: i64, to: Option<i64>, since: i64, until: Option<i64>) -> bool {
    &&& to matches Some(end) ==> since < end
    &&& until matches Some(end) ==> from < end
}

/// The version holds at `at`.
// lean-link: valid_selection
pub open spec fn holds(valid: ValidTime, at: i64) -> bool { shown(valid.from, valid.to, at) }

/// Where an index stores the end: the greatest instant for an open one.
pub open spec fn stored_end(to: Option<i64>) -> i64 { match to { Some(end) => end, None => i64::MAX } }

/// The version ends after `i` and not after `at`.
pub open spec fn ends_between(valid: ValidTime, i: i64, at: i64) -> bool { valid.to matches Some(end) && i < end && end <= at }

/// The version starts after `at` and not after `i`.
pub open spec fn starts_between(valid: ValidTime, at: i64, i: i64) -> bool { at < valid.from && valid.from <= i }

/// Where none of the first `count` versions of `held` holds at `at`, `free` holds there and at no instant of theirs, and an
/// instant that it lacks has one of them between itself and `at`.
pub open spec fn fills_the_gap(free: ValidTime, held: Seq<ValidTime>, count: int, at: i64) -> bool {
    (forall|k: int| 0 <= k < count ==> !holds(#[trigger] held[k], at)) ==> {
        &&& holds(free, at)
        &&& forall|k: int, i: i64| 0 <= k < count && #[trigger] holds(held[k], i) ==> !holds(free, i)
        &&& forall|i: i64| i < at && !#[trigger] holds(free, i)
            ==> exists|k: int| 0 <= k < count && #[trigger] ends_between(held[k], i, at)
        &&& forall|i: i64| at < i < i64::MAX && !#[trigger] holds(free, i)
            ==> exists|k: int| 0 <= k < count && #[trigger] starts_between(held[k], at, i)
    }
}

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

/// A part of the slice at `index` holds at `at`.
pub open spec fn part_of(parts: Seq<(usize, ValidTime)>, index: int, at: i64) -> bool {
    exists|k: int| 0 <= k < parts.len() && (#[trigger] parts[k]).0 as int == index && holds(parts[k].1, at)
}

pub proof fn one_more_part(parts: Seq<(usize, ValidTime)>, more: (usize, ValidTime))
    ensures
        forall|index: int, at: i64| #[trigger] part_of(parts.push(more), index, at)
            == (part_of(parts, index, at) || (more.0 as int == index && holds(more.1, at))),
{
    let all = parts.push(more);
    assert(all[parts.len() as int] == more);
    assert forall|index: int, at: i64| #[trigger] part_of(all, index, at)
        == (part_of(parts, index, at) || (more.0 as int == index && holds(more.1, at))) by {
        if part_of(parts, index, at) {
            let k = choose|k: int| 0 <= k < parts.len() && (#[trigger] parts[k]).0 as int == index && holds(parts[k].1, at);
            assert(all[k] == parts[k]);
        }
        if part_of(all, index, at) {
            let k = choose|k: int| 0 <= k < all.len() && (#[trigger] all[k]).0 as int == index && holds(all[k].1, at);
            if k < parts.len() { assert(all[k] == parts[k]); }
        }
    }
}
}

/// What an overwrite by `edit` leaves of the slices of a row, each part with the index of its slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|k: int| 0 <= k < out@.len() ==> (#[trigger] out@[k]).0 < held@.len(),
        forall|index: int, at: i64| 0 <= index < held@.len() && at < i64::MAX ==>
            #[trigger] part_of(out@, index, at) == (holds(held@[index], at) && !holds(edit, at)),
))]
pub fn kept_parts(held: &[ValidTime], edit: ValidTime) -> Vec<(usize, ValidTime)> {
    let mut kept: Vec<(usize, ValidTime)> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= held@.len(),
            forall|k: int| 0 <= k < kept@.len() ==> (#[trigger] kept@[k]).0 < next,
            forall|index: int, at: i64| 0 <= index < next && at < i64::MAX ==>
                #[trigger] part_of(kept@, index, at) == (holds(held@[index], at) && !holds(edit, at)),
        decreases held@.len() - next,
    ))]
    while next < held.len() {
        let slice = held[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: i64| !(#[trigger] part_of(kept@, next as int, at)) by {}
            assert forall|at: i64| at < i64::MAX implies
                (shared(slice, edit) is None ==> !(#[trigger] holds(slice, at) && holds(edit, at)))
                && (shared(slice, edit) matches Some(both) ==>
                    (part_holds(left_before(slice, both), at) || part_holds(left_after(slice, both), at))
                        == (holds(slice, at) && !holds(edit, at))) by {
                an_overwrite_leaves_the_rest(slice, edit, at);
            }
        }
        match slice.overwrite_edges(edit) {
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { one_more_part(kept@, (next, slice)); }
                kept.push((next, slice));
            }
            Some(edges) => {
                if let Some(before) = edges[0] {
                    #[cfg(verus_keep_ghost)]
                    proof! { one_more_part(kept@, (next, before)); }
                    kept.push((next, before));
                }
                if let Some(after) = edges[1] {
                    #[cfg(verus_keep_ghost)]
                    proof! { one_more_part(kept@, (next, after)); }
                    kept.push((next, after));
                }
            }
        }
        next += 1;
    }
    kept
}

/// The valid time of a version that is made at `at`, beside the versions of the row that `held` lists: the whole gap around `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures at < i64::MAX ==> fills_the_gap(out, held@, held@.len() as int, at)))]
pub fn gap_at(held: &[ValidTime], at: i64) -> ValidTime {
    let mut free = ValidTime { from: i64::MIN, to: None };
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= held@.len(),
            at < i64::MAX ==> fills_the_gap(free, held@, next as int, at),
        decreases held@.len() - next,
    ))]
    while next < held.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = free; }
        let other = held[next];
        free = free.beside(other, at);
        #[cfg(verus_keep_ghost)]
        proof! {
            let count = next as int + 1;
            if at < i64::MAX && (forall|k: int| 0 <= k < count ==> !holds(#[trigger] held@[k], at)) {
                assert(!holds(held@[next as int], at));
                assert(holds(before, at));
                assert forall|k: int, i: i64| 0 <= k < count && #[trigger] holds(held@[k], i) implies !holds(free, i) by {
                    if holds(free, i) {
                        assert(holds(before, i) && !holds(other, i));
                    }
                }
                assert forall|i: i64| i < at && !#[trigger] holds(free, i) implies
                    exists|k: int| 0 <= k < count && #[trigger] ends_between(held@[k], i, at) by {
                    if holds(before, i) {
                        assert(ends_between(held@[next as int], i, at));
                    } else {
                        let k = choose|k: int| 0 <= k < next && #[trigger] ends_between(held@[k], i, at);
                        assert(0 <= k < count && ends_between(held@[k], i, at));
                    }
                }
                assert forall|i: i64| at < i < i64::MAX && !#[trigger] holds(free, i) implies
                    exists|k: int| 0 <= k < count && #[trigger] starts_between(held@[k], at, i) by {
                    if holds(before, i) {
                        assert(starts_between(held@[next as int], at, i));
                    } else {
                        let k = choose|k: int| 0 <= k < next && #[trigger] starts_between(held@[k], at, i);
                        assert(0 <= k < count && starts_between(held@[k], at, i));
                    }
                }
            }
        }
        next += 1;
    }
    free
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValidTime {
    /// An open span contains the last instant but cannot start there. The stored form reserves that endpoint for infinity.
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
    pub fn contains(&self, instant: i64) -> bool { contains(self.from, self.to, instant) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == meets(self.from, self.to, other.from, other.to)))]
    pub fn overlaps(&self, other: &Self) -> bool {
        overlaps(self.from, self.to, other.from, other.to)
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
                &&& forall|i: i64| #[trigger] holds(self, i) && !holds(out, i) && i < at ==> ends_between(other, i, at)
                &&& forall|i: i64| #[trigger] holds(self, i) && !holds(out, i) && at < i ==> starts_between(other, at, i)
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

impl ValidTime {
    pub const ALWAYS: Self = Self { from: i64::MIN, to: None };
}

impl Default for ValidTime {
    fn default() -> Self { Self::ALWAYS }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shown(from, to, at),
))]
pub fn contains(from: i64, to: Option<i64>, at: i64) -> bool {
    from <= at && match to {
        Some(end) => at < end,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == meets(from, to, since, until),
))]
pub fn overlaps(from: i64, to: Option<i64>, since: i64, until: Option<i64>) -> bool {
    (match to {
        Some(end) => since < end,
        None => true,
    }) && match until {
        Some(end) => from < end,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid(from: i64, to: Option<i64>) -> ValidTime { ValidTime { from, to } }

    #[test]
    fn a_new_version_takes_the_gap_between_its_neighbours() {
        let held = [valid(30, None), valid(-9, Some(2)), valid(10, Some(20)), valid(2, Some(5))];
        assert_eq!(gap_at(&held, 7), valid(5, Some(10)));
        assert_eq!(gap_at(&held, 5), valid(5, Some(10)));
        assert_eq!(gap_at(&held, 25), valid(20, Some(30)));
        assert_eq!(gap_at(&held, -10), valid(i64::MIN, Some(-9)));
        assert_eq!(gap_at(&held[1..], 25), valid(20, None));
        assert_eq!(gap_at(&[], 7), ValidTime::ALWAYS);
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
                    let parts = kept_parts(&[valid(-9, Some(-7)), held], edit);
                    assert_eq!(parts[0], (0, valid(-9, Some(-7))));
                    let edges = left.map_or(vec![held], |edges| edges.into_iter().flatten().collect());
                    assert_eq!(parts[1..], edges.into_iter().map(|part| (1, part)).collect::<Vec<_>>());
                }
            }
        }
    }
}
