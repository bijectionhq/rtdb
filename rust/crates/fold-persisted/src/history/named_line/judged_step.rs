//! How a firing gets past changes that nobody can name.
//!
//! The caller states what it gives up. Only the exact loss of its range is taken: every version that the line cannot name, and
//! none that it can. The Verus area `stated_loss` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::named_step::{Line, Unnamed};

/// What becomes of a firing over a range, given what its caller states as lost.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Judged {
    /// Nothing is lost and nothing is stated. The whole range is judged.
    Whole,
    /// The caller gives up exactly what is lost, through this version. The rest of the range is judged.
    After(u64),
    /// The caller gives up history, and the line can name all of it.
    NothingLost,
    /// This is lost, and the caller states nothing or something else.
    Owed(u64, Unnamed),
}

#[cfg(verus_keep_ghost)]
verus! {

impl Line {
    /// The versions of the range that the line cannot name are those through `last`, and `why` is the reason of `last`.
    pub open spec fn loses(self, first: int, through: int, last: int, why: Unnamed) -> bool {
        &&& first <= last <= through
        &&& forall|version: int| first <= version <= last ==> !#[trigger] self.names(version)
        &&& forall|version: int| last < version <= through ==> #[trigger] self.names(version)
        &&& why == self.reason(last)
    }

    pub open spec fn names_all(self, first: int, through: int) -> bool {
        forall|version: int| first <= version <= through ==> #[trigger] self.names(version)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unnamed {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    fn same_as(self, other: Unnamed) -> bool {
        match (self, other) {
            (Unnamed::BelowFloor, Unnamed::BelowFloor) => true,
            (Unnamed::Inherited, Unnamed::Inherited) => true,
            (Unnamed::Unsigned, Unnamed::Unsigned) => true,
            _ => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Line {
    /// Judges what the caller states as lost of the versions from `first` through `through`: the last version, and its reason.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Judged::Whole => stated is None && self.names_all(first as int, through as int),
            Judged::NothingLost => stated is Some && self.names_all(first as int, through as int),
            Judged::After(last) => stated matches Some((end, why)) && end == last
                && self.loses(first as int, through as int, last as int, why),
            Judged::Owed(last, why) => stated != Some((last, why))
                && self.loses(first as int, through as int, last as int, why),
        },
    ))]
    pub fn judged(self, first: u64, through: u64, stated: Option<(u64, Unnamed)>) -> Judged {
        match self.lost(first, through) {
            None => if stated.is_none() { Judged::Whole } else { Judged::NothingLost },
            Some((last, why)) => {
                let exact = match stated {
                    Some((end, reason)) => end == last && reason.same_as(why),
                    None => false,
                };
                if exact { Judged::After(last) } else { Judged::Owed(last, why) }
            }
        }
    }
}
