//! What the stored evidence of one database certifies, and when that is all of it.
//!
//! A database is destroyed over a Known answer, so Known has one meaning, stated over the manifest itself: the retired
//! prefix and the packs follow each other without an overlap, each generation from the first one owed to the last one asked
//! for is retired, packed or below the newest root, and nothing of the evidence lies past the end. The root may lie over
//! packs. That is no overlap, because collection retires them after it.
//!
//! A declared loss is the one end that a root may pass. The root is stored before it is registered, and the lost tail of the
//! log is what would have named it. It contradicts nothing there. It holds data past the end, so the answer names it, and
//! the disposal is finished only once it is gone.
//!
//! The decoder of the manifest refuses any other order. The answers below don't rest on that: they judge the order themselves.
//!
//! Verus area `generation_gaps`.
#![allow(unexpected_cfgs)]

use super::gaps::gaps;
#[cfg(verus_keep_ghost)]
use super::gaps::{ascending, holds, within};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The position of the newest root, the archive's retired prefix and the inclusive ranges of its packs in manifest order.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
pub(super) struct Certified {
    pub(super) root: Option<u64>,
    pub(super) retired: u64,
    pub(super) packs: Vec<(u64, u64)>,
}

/// What the evidence says of a declared loss.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
pub(super) struct Loss {
    /// Whether every generation that the loss still owes is certified.
    pub(super) known: bool,
    /// The position of the newest root, where that lies past the end.
    pub(super) leftover: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Every pack starts past the retired prefix and past the pack in front of it, and holds a generation.
pub(crate) open spec fn in_order(retired: u64, packs: Seq<(u64, u64)>) -> bool {
    &&& forall|i: int| 0 <= i < packs.len() ==> retired < (#[trigger] packs[i]).0 && packs[i].0 <= packs[i].1
    &&& forall|i: int, j: int| 0 <= i < j < packs.len() ==> (#[trigger] packs[i]).1 < (#[trigger] packs[j]).0
}

/// The generation is retired, below the newest root or in a pack.
pub(crate) open spec fn certifies(root: Option<u64>, retired: u64, packs: Seq<(u64, u64)>, at: int) -> bool {
    at <= retired || (root matches Some(through) && at <= through) || holds(packs, at)
}

/// The position that the archive reaches.
pub(crate) open spec fn sealed(retired: u64, packs: Seq<(u64, u64)>) -> u64 {
    if packs.len() == 0 { retired } else { packs[packs.len() - 1].1 }
}

/// The meaning of Known: each generation of `[from, through]` is certified, by one pack or the retired prefix where the root
/// does not hold it, and nothing certified lies past `last`.
pub(crate) open spec fn known(
    root: Option<u64>, retired: u64, packs: Seq<(u64, u64)>, from: int, through: int, last: int,
) -> bool {
    &&& in_order(retired, packs)
    &&& forall|at: int| from <= at <= through ==> #[trigger] certifies(root, retired, packs, at)
    &&& forall|at: int| last < at ==> !#[trigger] certifies(root, retired, packs, at)
}

pub(crate) open spec fn later(one: u64, other: u64) -> u64 { if one < other { other } else { one } }

pub(crate) open spec fn prefix_of(root: Option<u64>, retired: u64) -> u64 {
    match root { Some(through) => later(through, retired), None => retired }
}

pub(crate) open spec fn ranges_of(root: Option<u64>, retired: u64, packs: Seq<(u64, u64)>) -> Seq<(u64, u64)> {
    seq![(1u64, prefix_of(root, retired))] + packs
}

/// The first generation that a database still stores evidence for. Without a root the packs below the first one are gone.
pub(crate) open spec fn first_stored(root: Option<u64>, packs: Seq<(u64, u64)>) -> u64 {
    if root is None && packs.len() > 0 { packs[0].0 } else { 1 }
}

/// The newest root, where it lies past `end`.
pub(crate) open spec fn leftover_of(root: Option<u64>, end: u64) -> Option<u64> {
    match root { Some(at) => if at > end { Some(at) } else { None }, None => None }
}

proof fn the_ranges_hold_what_is_certified(root: Option<u64>, retired: u64, packs: Seq<(u64, u64)>, at: int)
    requires 1 <= at,
    ensures holds(ranges_of(root, retired, packs), at) == certifies(root, retired, packs, at),
{
    let ranges = ranges_of(root, retired, packs);
    assert(ranges[0] == (1u64, prefix_of(root, retired)));
    if at <= prefix_of(root, retired) {
        assert(within(ranges[0], at));
    } else if holds(packs, at) {
        let i = choose|i: int| 0 <= i < packs.len() && within(#[trigger] packs[i], at);
        assert(ranges[i + 1] == packs[i]);
    }
    if holds(ranges, at) {
        let i = choose|i: int| 0 <= i < ranges.len() && within(#[trigger] ranges[i], at);
        if i > 0 { assert(packs[i - 1] == ranges[i]); }
    }
}

proof fn the_ranges_ascend(root: Option<u64>, retired: u64, packs: Seq<(u64, u64)>)
    requires in_order(retired, packs),
    ensures ascending(ranges_of(root, retired, packs)),
{
    let ranges = ranges_of(root, retired, packs);
    assert forall|i: int, j: int| 0 <= i < j < ranges.len() implies (#[trigger] ranges[i]).0 <= (#[trigger] ranges[j]).0 by {
        assert(ranges[j] == packs[j - 1]);
        if i > 0 {
            assert(ranges[i] == packs[i - 1]);
            assert(packs[i - 1].1 < packs[j - 1].0);
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Certified {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == prefix_of(self.root, self.retired)))]
    fn prefix(&self) -> u64 {
        match self.root {
            Some(through) => if through < self.retired { self.retired } else { through },
            None => self.retired,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sealed(self.retired, self.packs@)))]
    pub(super) fn sealed_through(&self) -> u64 {
        if self.packs.is_empty() { self.retired } else { self.packs[self.packs.len() - 1].1 }
    }

    /// The rooted or retired prefix, then each pack.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == ranges_of(self.root, self.retired, self.packs@)))]
    pub(super) fn ranges(&self) -> Vec<(u64, u64)> {
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        ranges.push((1, self.prefix()));
        let mut read = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                read <= self.packs@.len(),
                ranges@ =~= ranges_of(self.root, self.retired, self.packs@.take(read as int)),
            decreases self.packs@.len() - read,
        ))]
        while read < self.packs.len() {
            ranges.push(self.packs[read]);
            read += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.packs@.take(read as int) =~= self.packs@); }
        ranges
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_order(self.retired, self.packs@)))]
    fn ordered(&self) -> bool {
        let mut above = self.retired;
        let mut read = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                read <= self.packs@.len(),
                self.retired <= above,
                above == (if read == 0 { self.retired } else { self.packs@[read - 1].1 }),
                forall|i: int| 0 <= i < read ==> self.retired < (#[trigger] self.packs@[i]).0
                    && self.packs@[i].0 <= self.packs@[i].1 && self.packs@[i].1 <= above,
                forall|i: int, j: int| 0 <= i < j < read ==> (#[trigger] self.packs@[i]).1 < (#[trigger] self.packs@[j]).0,
            decreases self.packs@.len() - read,
        ))]
        while read < self.packs.len() {
            let (first, last) = self.packs[read];
            if first <= above || last < first {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let here = self.packs@[read as int];
                    assert(here.0 == first && here.1 == last);
                    if read > 0 { assert(self.packs@[read - 1].1 == above); }
                }
                return false;
            }
            above = last;
            read += 1;
        }
        true
    }

    /// Whether every generation of `[from, through]` is certified and nothing certified lies past `last`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_order(self.retired, self.packs@) ==> 1 <= from,
        ensures out == known(self.root, self.retired, self.packs@, from as int, through as int, last as int),
    ))]
    fn reaches(&self, from: u64, through: u64, last: u64) -> bool {
        if !self.ordered() { return false; }
        let sealed_through = self.sealed_through();
        if sealed_through > last {
            #[cfg(verus_keep_ghost)]
            proof! {
                let packs = self.packs@;
                if packs.len() > 0 { assert(within(packs[packs.len() - 1], sealed_through as int)); }
                assert(certifies(self.root, self.retired, packs, sealed_through as int));
            }
            return false;
        }
        if self.prefix() > last {
            #[cfg(verus_keep_ghost)]
            proof! { assert(certifies(self.root, self.retired, self.packs@, prefix_of(self.root, self.retired) as int)); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let packs = self.packs@;
            assert forall|at: int| last < at implies !#[trigger] certifies(self.root, self.retired, packs, at) by {
                if holds(packs, at) {
                    let i = choose|i: int| 0 <= i < packs.len() && within(#[trigger] packs[i], at);
                    if i < packs.len() - 1 { assert(packs[i].1 < packs[packs.len() - 1].0); }
                }
            }
            the_ranges_ascend(self.root, self.retired, packs);
        }
        let ranges = self.ranges();
        let missing = gaps(ranges.as_slice(), through);
        let mut read = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                read <= missing@.len(),
                1 <= from,
                ranges@ == ranges_of(self.root, self.retired, self.packs@),
                forall|at: int| #[trigger] holds(missing@, at) ==> 1 <= at <= through && !holds(ranges@, at),
                forall|i: int| 0 <= i < read ==> (#[trigger] missing@[i]).1 < missing@[i].0 || missing@[i].1 < from,
            decreases missing@.len() - read,
        ))]
        while read < missing.len() {
            let (first, end) = missing[read];
            if first <= end && from <= end {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(within(missing@[read as int], end as int));
                    assert(holds(missing@, end as int));
                    the_ranges_hold_what_is_certified(self.root, self.retired, self.packs@, end as int);
                    assert(!certifies(self.root, self.retired, self.packs@, end as int));
                }
                return false;
            }
            read += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| from <= at <= through implies #[trigger] certifies(self.root, self.retired, self.packs@, at) by {
                the_ranges_hold_what_is_certified(self.root, self.retired, self.packs@, at);
                assert(holds(ranges@, at) || holds(missing@, at));
            }
        }
        true
    }

    /// Whether every generation is certified that the database still stores evidence for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures ({
            let through = later(prefix_of(self.root, self.retired), sealed(self.retired, self.packs@)) as int;
            out == known(self.root, self.retired, self.packs@, first_stored(self.root, self.packs@) as int, through, through)
        }),
    ))]
    pub(super) fn stored(&self) -> bool {
        let from = match self.root {
            Some(_) => 1,
            None => if self.packs.is_empty() { 1 } else { self.packs[0].0 },
        };
        let (prefix, sealed_through) = (self.prefix(), self.sealed_through());
        let through = if prefix < sealed_through { sealed_through } else { prefix };
        self.reaches(from, through, through)
    }

    /// Whether every generation is certified through `end` and through all that is sealed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures ({
            let through = later(end, sealed(self.retired, self.packs@)) as int;
            out == known(self.root, self.retired, self.packs@, 1, through, through)
        }),
    ))]
    pub(super) fn through_end(&self, end: u64) -> bool {
        let sealed_through = self.sealed_through();
        let through = if end < sealed_through { sealed_through } else { end };
        self.reaches(1, through, through)
    }

    /// Whether every generation is certified through `live_through`, the last one that a declared loss with the end `end` owes,
    /// and the newest root if it lies past `end`. No evidence past the end contradicts a loss.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.known == known(self.root, self.retired, self.packs@, 1, live_through as int,
                later(prefix_of(self.root, self.retired), sealed(self.retired, self.packs@)) as int),
            out.leftover == leftover_of(self.root, end),
    ))]
    pub(super) fn through_loss(&self, live_through: u64, end: u64) -> Loss {
        let (prefix, sealed_through) = (self.prefix(), self.sealed_through());
        let stored_through = if prefix < sealed_through { sealed_through } else { prefix };
        Loss {
            known: self.reaches(1, live_through, stored_through),
            leftover: match self.root {
                Some(at) => if at > end { Some(at) } else { None },
                None => None,
            },
        }
    }

    /// Whether every generation is certified in front of a last segment that was opened over `[first, end]`. Evidence inside
    /// the segment must be whole too, and none may lie past its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (1 <= first <= end && known(self.root, self.retired, self.packs@, 1,
            later((first - 1) as u64, sealed(self.retired, self.packs@)) as int, end as int)),
    ))]
    pub(super) fn through_held_end(&self, first: u64, end: u64) -> bool {
        if first == 0 || first > end { return false; }
        let sealed_through = self.sealed_through();
        self.reaches(1, if first - 1 < sealed_through { sealed_through } else { first - 1 }, end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn certified(root: Option<u64>, retired: u64, packs: &[(u64, u64)]) -> Certified {
        Certified { root, retired, packs: packs.to_vec() }
    }

    /// Whether the packs and the retired prefix hold each generation at most once, `[from, through]` is certified and nothing past `last` is.
    fn meant(evidence: &Certified, from: u64, through: u64, last: u64) -> bool {
        const TOP: u64 = 9;
        let holders = |at: u64| usize::from(at <= evidence.retired)
            + evidence.packs.iter().filter(|&&(first, end)| first <= at && at <= end).count();
        let certified = |at: u64| holders(at) > 0 || evidence.root.is_some_and(|root| at <= root);
        (1..=TOP).all(|at| holders(at) <= 1) && (from..=through).all(certified) && !(last + 1..=TOP).any(certified)
    }

    #[test]
    fn an_answer_is_known_exactly_when_each_generation_is_certified_once_and_none_past_the_end() {
        const MOST: u64 = 6;
        let ranges: Vec<(u64, u64)> = (1..=MOST).flat_map(|first| (first..=MOST).map(move |last| (first, last))).collect();
        let mut manifests: Vec<Vec<(u64, u64)>> = vec![vec![]];
        manifests.extend(ranges.iter().map(|&pack| vec![pack]));
        // The second pack starts no earlier than the first: a list out of that order is refused even where nothing overlaps.
        manifests.extend(ranges.iter().flat_map(|&one| ranges.iter().filter(move |other| one.0 <= other.0).map(move |&other| vec![one, other])));
        for packs in &manifests {
            for (root, retired) in [None, Some(0), Some(2), Some(6)].into_iter().flat_map(|root| (0..=MOST).map(move |retired| (root, retired))) {
                let evidence = certified(root, retired, packs);
                let sealed = evidence.sealed_through();
                let from = if root.is_none() { packs.first().map_or(1, |pack| pack.0) } else { 1 };
                let stored = sealed.max(root.unwrap_or(0)).max(retired);
                assert_eq!(evidence.stored(), meant(&evidence, from, stored, stored), "{evidence:?}");
                for end in 0..=MOST {
                    let last = end.max(sealed);
                    assert_eq!(evidence.through_end(end), meant(&evidence, 1, last, last), "{evidence:?} through {end}");
                    for at in 0..=end {
                        let loss = evidence.through_loss(at, end);
                        assert_eq!(loss.known, meant(&evidence, 1, at, stored), "{evidence:?} lost at {at} of {end}");
                        assert_eq!(loss.leftover, root.filter(|&root| root > end), "{evidence:?} lost at {at} of {end}");
                        if at > 0 {
                            assert_eq!(evidence.through_held_end(at, end), meant(&evidence, 1, sealed.max(at - 1), end), "{evidence:?} held {at} to {end}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_gap_is_unknown_and_a_whole_range_is_known() {
        assert!(!certified(None, 0, &[(1, 1), (3, 3)]).through_end(3), "generation 2 is a gap");
        assert!(!certified(None, 0, &[(1, 1), (3, 3)]).through_end(1), "what is sealed past the end is owed too");
        assert!(certified(None, 0, &[(1, 1), (2, 2), (3, 3)]).through_end(3));
        assert!(certified(None, 2, &[(3, 3)]).through_end(3), "the retired prefix stands for its packs");
        assert!(certified(None, 6, &[(7, 12)]).through_end(12) && certified(None, 8, &[(9, 12)]).through_end(12));
        assert!(!certified(None, 8, &[(10, 12)]).through_end(12), "a gap at the beginning");
        assert!(certified(None, 8, &[(10, 12)]).stored(), "what is stored starts at the first pack");
        assert!(certified(None, 0, &[]).through_end(0) && !certified(None, 0, &[]).through_end(1));
    }

    #[test]
    fn packs_that_overlap_are_never_known() {
        for (retired, packs) in [(0, vec![(1, 2), (1, 1)]), (0, vec![(1, 4), (4, 6)]), (2, vec![(2, 6)]), (0, vec![(4, 6), (1, 3)]), (0, vec![(1, 3), (4, 0)])] {
            for root in [None, Some(6)] {
                let evidence = certified(root, retired, &packs);
                assert!(!evidence.stored() && !evidence.through_end(6) && !evidence.through_loss(1, 6).known && !evidence.through_held_end(6, 6), "{evidence:?}");
            }
        }
    }

    #[test]
    fn a_root_past_the_end_is_a_leftover_of_a_loss_and_a_contradiction_of_any_other_end() {
        let evidence = certified(Some(9), 0, &[]);
        assert_eq!(evidence.through_loss(3, 5), Loss { known: true, leftover: Some(9) });
        assert_eq!(evidence.through_loss(3, 9), Loss { known: true, leftover: None });
        assert!(!evidence.through_end(5) && !evidence.through_held_end(1, 5));
        assert_eq!(certified(None, 0, &[(1, 2)]).through_loss(3, 5), Loss { known: false, leftover: None }, "nothing certifies 3");
    }

    #[test]
    fn the_largest_position_is_no_gap() {
        const MOST: u64 = u64::MAX;
        for evidence in [certified(Some(MOST), 0, &[]), certified(None, MOST, &[]), certified(None, 3, &[(4, MOST)]), certified(Some(3), 0, &[(4, 9), (10, MOST)])] {
            assert!(evidence.stored() && evidence.through_end(MOST) && evidence.through_loss(MOST, MOST).known && evidence.through_held_end(MOST, MOST), "{evidence:?}");
        }
        assert!(!certified(None, 0, &[(1, 9), (11, MOST)]).through_end(MOST));
    }
}
