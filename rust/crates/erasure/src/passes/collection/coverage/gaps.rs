//! Which generations of an ended database nothing certifies.
//!
//! A drop with such a range is disposed of only once an incident names it, so a position that this misses would be destroyed
//! without a word. Every position up to the end is therefore certified or in a gap.
//!
//! Verus area `generation_gaps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Both ends of a range belong to it.
pub(crate) open spec fn within(range: (u64, u64), at: int) -> bool { range.0 <= at <= range.1 }

/// Some range of `ranges` holds the position.
pub(crate) open spec fn holds(ranges: Seq<(u64, u64)>, at: int) -> bool {
    exists|i: int| 0 <= i < ranges.len() && within(#[trigger] ranges[i], at)
}

/// No range starts before the one in front of it.
pub(crate) open spec fn ascending(ranges: Seq<(u64, u64)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ranges.len() ==> (#[trigger] ranges[i]).0 <= (#[trigger] ranges[j]).0
}

/// One more range holds its own positions and takes none away.
pub(crate) proof fn one_more(ranges: Seq<(u64, u64)>, range: (u64, u64), at: int)
    ensures holds(ranges.push(range), at) == (holds(ranges, at) || within(range, at)),
{
    let more = ranges.push(range);
    if holds(ranges, at) {
        let i = choose|i: int| 0 <= i < ranges.len() && within(#[trigger] ranges[i], at);
        assert(more[i] == ranges[i]);
    }
    if within(range, at) {
        assert(more[ranges.len() as int] == range);
    }
    if holds(more, at) {
        let i = choose|i: int| 0 <= i < more.len() && within(#[trigger] more[i], at);
        if i < ranges.len() {
            assert(ranges[i] == more[i]);
        }
    }
}

}

/// The ranges of `[1, end]` that no range of `certified` holds. A range that ends before it starts holds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|at: int| 1 <= at <= end ==> holds(certified@, at) || #[trigger] holds(out@, at),
        forall|at: int| #[trigger] holds(out@, at) ==> 1 <= at <= end,
        ascending(certified@) ==> forall|at: int| #[trigger] holds(out@, at) ==> !holds(certified@, at),
))]
pub(super) fn gaps(certified: &[(u64, u64)], end: u64) -> Vec<(u64, u64)> {
    let mut gaps: Vec<(u64, u64)> = Vec::new();
    // Every position below it is judged.
    let mut next: u64 = 1;
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= certified@.len(),
            1 <= next,
            forall|at: int| 1 <= at < next && at <= end ==> holds(certified@, at) || #[trigger] holds(gaps@, at),
            forall|at: int| #[trigger] holds(gaps@, at) ==> 1 <= at <= end,
            forall|i: int| 0 <= i < read && (#[trigger] certified@[i]).0 <= certified@[i].1 ==>
                certified@[i].1 < next,
            ascending(certified@) ==>
                forall|at: int| #[trigger] holds(gaps@, at) ==> !holds(certified@, at),
        decreases certified@.len() - read,
    ))]
    while read < certified.len() {
        let (first, last) = certified[read];
        if first <= last {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = gaps@; let ghost from = next; }
            if first > next && next <= end {
                let gap = (next, if first - 1 <= end { first - 1 } else { end });
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|at: int| #[trigger] holds(before.push(gap), at) == (holds(before, at) || within(gap, at)) by {
                        one_more(before, gap, at);
                    }
                    if ascending(certified@) {
                        assert forall|at: int| within(gap, at) implies !holds(certified@, at) by {
                            if holds(certified@, at) {
                                let i = choose|i: int| 0 <= i < certified@.len() && within(#[trigger] certified@[i], at);
                                if read < i { assert(certified@[read as int].0 <= certified@[i].0); }
                                assert(false);
                            }
                        }
                    }
                }
                gaps.push(gap);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|at: int| 1 <= at <= end && (at < from || at <= last) implies holds(certified@, at) || #[trigger] holds(gaps@, at) by {
                    if at < from {
                        assert(holds(certified@, at) || holds(before, at));
                    } else if first <= at {
                        assert(within(certified@[read as int], at));
                    }
                }
            }
            // No position lies past the largest one, so nothing is left to judge.
            if last == u64::MAX { return gaps; }
            if last >= next { next = last + 1; }
        }
        read += 1;
    }
    if next <= end {
        let gap = (next, end);
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = gaps@;
            assert forall|at: int| #[trigger] holds(before.push(gap), at) == (holds(before, at) || within(gap, at)) by {
                one_more(before, gap, at);
            }
            if ascending(certified@) {
                assert forall|at: int| within(gap, at) implies !holds(certified@, at) by {
                    if holds(certified@, at) {
                        let i = choose|i: int| 0 <= i < certified@.len() && within(#[trigger] certified@[i], at);
                        assert(certified@[i].1 < next);
                        assert(false);
                    }
                }
            }
        }
        gaps.push(gap);
    }
    gaps
}

/// Whether what is stored stays within the end of the log: neither a sealed pack nor a root reaches past `through`.
/// Evidence past the end contradicts it, and then no gap may be excused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sealed_through <= through && (newest_root matches Some(root) ==> root <= through)),
))]
pub(super) fn stays_within(sealed_through: u64, newest_root: Option<u64>, through: u64) -> bool {
    match newest_root {
        Some(root) => sealed_through <= through && root <= through,
        None => sealed_through <= through,
    }
}

/// The range of a last segment that was opened from `held_from`. A start of zero or past the end names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(range) => held_from == Some(range.0) && 1 <= range.0 <= end && range.1 == end,
        None => held_from matches Some(first) ==> first == 0 || end < first,
    },
))]
pub(super) fn last_segment(held_from: Option<u64>, end: u64) -> Option<(u64, u64)> {
    match held_from {
        Some(first) => if first != 0 && first <= end { Some((first, end)) } else { None },
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_position_is_in_a_range_or_in_a_gap_and_never_in_both() {
        let held = |ranges: &[(u64, u64)], at: u64| ranges.iter().any(|&(first, last)| first <= at && at <= last);
        for certified in [vec![], vec![(1, 0)], vec![(1, 4), (7, 9), (12, 12)], vec![(1, 9), (3, 4), (8, 20)], vec![(5, 5), (30, 40)]] {
            let gaps = gaps(&certified, 15);
            for at in 1..=15 { assert_ne!(held(&certified, at), held(&gaps, at), "{certified:?} at {at}"); }
            assert!(!held(&gaps, 0) && !held(&gaps, 16));
        }
        // Out of order a gap can be named too much, and none is missed.
        assert_eq!(gaps(&[(7, 9), (1, 4)], 9), [(1, 6)]);
        assert_eq!(gaps(&[(1, u64::MAX)], 9), []);
        assert_eq!(gaps(&[(1, u64::MAX)], u64::MAX), []);
        assert_eq!(gaps(&[(1, 4), (9, u64::MAX), (20, 30)], u64::MAX), [(5, 8)]);
    }

    #[test]
    fn evidence_past_the_end_is_a_contradiction() {
        assert!(stays_within(9, None, 9) && stays_within(9, Some(9), 9));
        assert!(!stays_within(10, None, 9) && !stays_within(9, Some(10), 9));
        assert_eq!([Some(3), Some(9), Some(0), Some(10), None].map(|first| last_segment(first, 9)),
            [Some((3, 9)), Some((9, 9)), None, None, None]);
    }
}
