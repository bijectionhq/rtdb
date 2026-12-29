//! What a feed may say of the samples that an edit ended.
//!
//! The deltas name the edit that ended a sample. The base mask does not: the floor folded those ends in, and the edits of the
//! floor commit are still told. So an edit at the floor can have ended each sample that the base hides in its extent. One of
//! them that an erase reached counts as the edit's own, because a feed names an edit only where no erased sample can stand
//! behind it.

#![allow(unexpected_cfgs)]

use super::SlotEnd;
use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the samples are now that an edit displaced.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Displaced {
    /// One is in the history, and no erase reached it.
    Standing,
    /// An erase reached each one that is known to be there, and there is one.
    Erased,
    /// The floor folded in the end of each one that is there. No erase reached them, and which edit ended them is not known.
    Folded,
    Nothing,
}

/// One sample in the extent of an edit that this edit ended, or can have ended.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Ended {
    /// A delta says that the edit ended it.
    pub(super) surely: bool,
    pub(super) erased: bool,
}

/// What the samples seen so far say together.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Found {
    pub(super) stands: bool,
    pub(super) erased: bool,
    pub(super) folded: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The edit is known to have ended a sample that stands.
pub(super) open spec fn one_stands(seen: Seq<Ended>) -> bool {
    exists|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).surely && !seen[i].erased
}

/// An erase reached a sample that the edit can have ended.
pub(super) open spec fn one_is_erased(seen: Seq<Ended>) -> bool {
    exists|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).erased
}

/// The edit can have ended a sample that stands.
pub(super) open spec fn one_is_folded(seen: Seq<Ended>) -> bool {
    exists|i: int| 0 <= i < seen.len() && !(#[trigger] seen[i]).surely && !seen[i].erased
}

impl Found {
    pub(super) open spec fn tells(self, seen: Seq<Ended>) -> bool {
        &&& self.stands == one_stands(seen)
        &&& self.erased == one_is_erased(seen)
        &&& self.folded == one_is_folded(seen)
    }
}

}

/// Whether the base mask of a series at `floor` can hide a sample that an edit at `at` ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (SlotEnd::At(at).absorbed(floor.0) is Sealed)))]
pub(super) fn absorbs(floor: Version, at: Version) -> bool { at.0 <= floor.0 }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Found {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.tells(Seq::empty())))]
    pub(super) fn none() -> Self { Self { stands: false, erased: false, folded: false } }

    /// This with one more sample.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.stands == (self.stands || (one.surely && !one.erased)),
            out.erased == (self.erased || one.erased),
            out.folded == (self.folded || (!one.surely && !one.erased)),
            forall|seen: Seq<Ended>| #[trigger] self.tells(seen) ==> out.tells(seen.push(one)),
    ))]
    pub(super) fn with(self, one: Ended) -> Self {
        let next = Self {
            stands: self.stands || (one.surely && !one.erased),
            erased: self.erased || one.erased,
            folded: self.folded || (!one.surely && !one.erased),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|seen: Seq<Ended>| #[trigger] self.tells(seen) implies next.tells(seen.push(one)) by {
                let grown = seen.push(one);
                let last = seen.len() as int;
                assert(grown[last] == one);
                assert forall|i: int| 0 <= i < seen.len() implies #[trigger] grown[i] == seen[i] by {}
                if one_stands(seen) {
                    let i = choose|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).surely && !seen[i].erased;
                    assert(grown[i].surely && !grown[i].erased);
                }
                if one_is_erased(seen) {
                    let i = choose|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).erased;
                    assert(grown[i].erased);
                }
                if one_is_folded(seen) {
                    let i = choose|i: int| 0 <= i < seen.len() && !(#[trigger] seen[i]).surely && !seen[i].erased;
                    assert(!grown[i].surely && !grown[i].erased);
                }
                if one_stands(grown) {
                    let i = choose|i: int| 0 <= i < grown.len() && (#[trigger] grown[i]).surely && !grown[i].erased;
                    if i < last { assert(seen[i].surely && !seen[i].erased); }
                }
                if one_is_erased(grown) {
                    let i = choose|i: int| 0 <= i < grown.len() && (#[trigger] grown[i]).erased;
                    if i < last { assert(seen[i].erased); }
                }
                if one_is_folded(grown) {
                    let i = choose|i: int| 0 <= i < grown.len() && !(#[trigger] grown[i]).surely && !grown[i].erased;
                    if i < last { assert(!seen[i].surely && !seen[i].erased); }
                }
            }
        }
        next
    }

    /// The answer for all of them. Only a sample that the edit surely ended outweighs an erased one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Standing) == self.stands,
            (out is Erased) == (!self.stands && self.erased),
            (out is Folded) == (!self.stands && !self.erased && self.folded),
            (out is Nothing) == (!self.stands && !self.erased && !self.folded),
            forall|seen: Seq<Ended>| #[trigger] self.tells(seen) ==> {
                &&& (out is Standing) <==> one_stands(seen)
                &&& (out is Erased) <==> one_is_erased(seen) && !one_stands(seen)
                &&& (out is Folded) <==> seen.len() > 0 && !one_is_erased(seen) && !one_stands(seen)
                &&& (out is Nothing) <==> seen.len() == 0
            },
    ))]
    pub(super) fn answer(self) -> Displaced {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|seen: Seq<Ended>| #[trigger] self.tells(seen) implies
                ((seen.len() > 0) == (self.stands || self.erased || self.folded)) by {
                if seen.len() > 0 {
                    let first = seen[0];
                    if first.erased { assert(one_is_erased(seen)); }
                    else if first.surely { assert(one_stands(seen)); }
                    else { assert(one_is_folded(seen)); }
                }
            }
        }
        if self.stands { Displaced::Standing }
        else if self.erased { Displaced::Erased }
        else if self.folded { Displaced::Folded }
        else { Displaced::Nothing }
    }
}

/// The last instant of a point removal in a fork. A reversed interval selects no sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == at,
    out.1 <= limit,
    at <= limit ==> out.1 == at,
    at > limit ==> out.1 == limit,
))]
pub(super) fn capped_point(at: i64, limit: i64) -> (i64, i64) {
    (at, if at < limit { at } else { limit })
}

/// Intersect the exclusive end of a removal with the inclusive fork cap.
/// At the last representable instant an unbounded end stays unbounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (to is None && limit == i64::MAX),
    out matches Some(end) ==> (
        end <= limit as int + 1
        && (to matches Some(old) ==> end <= old)
        && (end == limit as int + 1 || to == Some(end))
    ),
))]
pub(super) fn capped_end(to: Option<i64>, limit: i64) -> Option<i64> {
    if limit == i64::MAX { return to; }
    match to {
        Some(end) if end <= limit => Some(end),
        _ => Some(limit + 1),
    }
}

/// Convert the clipped end to the inclusive bound used for the displacement lookup.
/// Preserve saturation at the minimum instant, even for an empty input span.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    to is None ==> out == i64::MAX,
    to == Some(i64::MIN) ==> out == i64::MIN,
    to matches Some(end) ==> (end > i64::MIN ==> out as int + 1 == end),
))]
pub(super) fn last_instant(to: Option<i64>) -> i64 {
    match to {
        None => i64::MAX,
        Some(end) => if end == i64::MIN { i64::MIN } else { end - 1 },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod fork_tests {
    use super::*;

    #[test]
    fn fork_intersects_half_open_removals_with_an_inclusive_cap() {
        for limit in [i64::MIN, -1, 0, i64::MAX - 1, i64::MAX] {
            for at in [i64::MIN, -1, 0, i64::MAX - 1, i64::MAX] {
                assert_eq!(capped_point(at, limit), (at, at.min(limit)));
                for to in [None, Some(at)] {
                    let end = capped_end(to, limit);
                    let expected = limit.checked_add(1).map_or(to, |cap| Some(to.unwrap_or(cap).min(cap)));
                    assert_eq!(end, expected);
                    assert_eq!(last_instant(end), expected.map_or(i64::MAX, |t| t.saturating_sub(1)));
                }
            }
        }
    }
}
