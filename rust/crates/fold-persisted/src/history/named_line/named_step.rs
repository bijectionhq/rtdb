//! Which versions a line can name the changes of, and what a range over it loses.
//!
//! A line names a version if it kept it and signed its addresses. The versions that it cannot name lie together at the start
//! of a range, so one version and one reason state the whole loss. The Verus area `named_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What decides whether a line can name a version.
#[derive(Clone, Copy)]
pub struct Line {
    /// No history is kept below it. Zero while no floor is raised.
    pub floor: u64,
    /// The last version taken from a parent, zero for none.
    pub inherited: u64,
    /// The first version whose addresses the line signed, and none for a line that signs nothing.
    pub signed_from: Option<u64>,
}

/// Why a line cannot name a version, by the first reason that holds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Unnamed {
    BelowFloor,
    Inherited,
    Unsigned,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Line {
    pub open spec fn names(self, version: int) -> bool {
        self.floor <= version && match self.signed_from { Some(from) => from <= version, None => false }
    }

    pub open spec fn reason(self, version: int) -> Unnamed {
        if version < self.floor { Unnamed::BelowFloor }
        else if version <= self.inherited { Unnamed::Inherited }
        else { Unnamed::Unsigned }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Line {
    /// The last version from `first` through `through` that the line cannot name, and why. It names every one after it and
    /// none before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some((last, why)) => {
                &&& first <= last <= through
                &&& forall|version: int| first <= version <= last ==> !#[trigger] self.names(version)
                &&& forall|version: int| last < version <= through ==> #[trigger] self.names(version)
                &&& why == self.reason(last as int)
            },
            None => forall|version: int| first <= version <= through ==> #[trigger] self.names(version),
        },
    ))]
    pub fn lost(self, first: u64, through: u64) -> Option<(u64, Unnamed)> {
        if through < first { return None; }
        let last = match self.signed_from {
            Some(signed) => {
                let from = if signed < self.floor { self.floor } else { signed };
                if from <= first { return None; }
                if from <= through { from - 1 } else { through }
            }
            None => through,
        };
        let why = if last < self.floor {
            Unnamed::BelowFloor
        } else if last <= self.inherited {
            Unnamed::Inherited
        } else {
            Unnamed::Unsigned
        };
        Some((last, why))
    }
}
