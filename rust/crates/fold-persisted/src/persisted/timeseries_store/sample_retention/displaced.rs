//! What a feed may say of the samples that an edit ended.
//!
//! The deltas name the edit that ended a sample. The base mask does not: the floor folded those ends in, and the edits of the
//! floor commit are still told. So an edit at the floor can have ended each sample that the base hides in its extent. One of
//! them that an erase reached counts as the edit's own, because a feed names an edit only where no erased sample can stand
//! behind it.

#![allow(unexpected_cfgs)]

use super::super::SlotEnd;
use rtdb_value::coord::Version;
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
        with Ghost(seen): Ghost<Seq<Ended>>
        requires self.tells(seen),
        ensures out.tells(seen.push(one)),
    ))]
    pub(super) fn with(self, one: Ended) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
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
        Self {
            stands: self.stands || (one.surely && !one.erased),
            erased: self.erased || one.erased,
            folded: self.folded || (!one.surely && !one.erased),
        }
    }

    /// The answer for all of them. Only a sample that the edit surely ended outweighs an erased one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(seen): Ghost<Seq<Ended>>
        requires self.tells(seen),
        ensures
            out is Standing <==> one_stands(seen),
            out is Erased <==> one_is_erased(seen) && !one_stands(seen),
            out is Folded <==> seen.len() > 0 && !one_is_erased(seen) && !one_stands(seen),
            out is Nothing <==> seen.len() == 0,
    ))]
    pub(super) fn answer(self) -> Displaced {
        #[cfg(verus_keep_ghost)]
        proof! {
            if seen.len() > 0 {
                let first = seen[0];
                assert(first.erased || first.surely || !first.surely);
            }
        }
        if self.stands { Displaced::Standing }
        else if self.erased { Displaced::Erased }
        else if self.folded { Displaced::Folded }
        else { Displaced::Nothing }
    }
}
