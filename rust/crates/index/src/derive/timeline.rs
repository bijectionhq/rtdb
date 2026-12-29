//! The timeline a row shows: at each valid instant the newest version that defines it, or nothing.
//!
//! Every reader of a row's versions folds them here, so no reader has its own rule for which version an instant shows
//! (`RTDB.Read.VisibleWindow.show_`).

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::valid_coverage::ValidCoverage;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::valid_coverage::{held, separate};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One version of a row as the timeline reads it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Edit {
    pub lo: i64,
    pub hi: i64,
    /// The reader may see the version's row. A delete, a redaction, an expired row and one outside the reader's
    /// clearance define their instants and show nothing there.
    pub shows: bool,
    /// An erase of the whole row defines every instant, whatever its bounds.
    pub erases: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Edit {
    pub open spec fn defines(self, at: int) -> bool { self.erases || self.lo <= at < self.hi }
}

/// The version at `i`, counted from the newest, is the newest that defines the instant, and the reader may see it.
pub open spec fn shown(edits: Seq<Edit>, i: int, at: int) -> bool {
    &&& 0 <= i < edits.len()
    &&& edits[i].defines(at) && edits[i].shows && !edits[i].erases
    &&& forall|newer: int| 0 <= newer < i ==> !(#[trigger] edits[newer]).defines(at)
}

impl Timeline {
    pub closed spec fn wf(self) -> bool { self.covered.wf() }

    /// A version taken so far defines the instant.
    pub closed spec fn taken(self, at: int) -> bool { self.erased || self.covered.defines(at) }
}

}

/// The versions of one row taken so far, newest first.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct Timeline {
    covered: ValidCoverage,
    erased: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Timeline {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.wf(), forall|at: int| !#[trigger] out.taken(at),
    ))]
    pub fn new() -> Self { Self { covered: ValidCoverage::new(), erased: false } }

    /// Takes the next older version and answers the slices of valid time that show it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            separate(out@),
            forall|at: int| #[trigger] held(out@, at) == (edit.shows && !edit.erases && edit.defines(at) && !old(self).taken(at)),
            forall|at: int| #[trigger] final(self).taken(at) == (old(self).taken(at) || edit.defines(at)),
    ))]
    pub fn take(&mut self, edit: Edit) -> Vec<(i64, i64)> {
        if self.erased { return Vec::new(); }
        if edit.erases {
            self.erased = true;
            return Vec::new();
        }
        let slices = if edit.shows { self.covered.uncovered(edit.lo, edit.hi) } else { Vec::new() };
        self.covered.cover(edit.lo, edit.hi);
        slices
    }

    /// Whether the versions taken define every instant of `[from, to)`, so that no older one shows any of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out == (forall|at: int| from <= at < to ==> #[trigger] self.taken(at)),
    ))]
    pub fn settled(&self, from: i64, to: i64) -> bool {
        let covers = self.covered.covers(from, to);
        #[cfg(verus_keep_ghost)]
        proof! {
            if covers {
                assert forall|at: int| from <= at < to implies #[trigger] self.taken(at) by { assert(self.covered.defines(at)); }
            } else if !self.erased {
                let at = choose|at: int| from <= at < to && !#[trigger] self.covered.defines(at);
                assert(!self.taken(at));
            }
        }
        self.erased || covers
    }
}
