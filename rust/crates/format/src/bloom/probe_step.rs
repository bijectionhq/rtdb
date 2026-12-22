//! How a Bloom filter marks a value and looks for one.
//!
//! A value marks one place for each of its probes, and it is looked for at the same places. No place is ever unmarked. So a
//! filter answers no only for a value that nobody added, which is why an erase by unit may leave a file unread
//! (`rtdb_catalog`'s `SegmentUnits`). `verification/verus/dated_file` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
pub trait Marked {}
#[cfg(not(verus_keep_ghost))]
impl<M> Marked for M {}

#[cfg(verus_keep_ghost)]
verus! {
    pub trait Marked {
        spec fn holds(&self, place: u32) -> bool;
    }
}

/// A set of marked places. That the bitmap behind it is one is a premise.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Marks: Marked {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|other: u32| #[trigger] final(self).holds(other) == (other == place || old(self).holds(other)),
    ))]
    fn mark(&mut self, place: u32);

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(place)))]
    fn is_marked(&self, place: u32) -> bool;
}

/// Marks every place of `places`, and unmarks none.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    forall|other: u32| old(marks).holds(other) ==> #[trigger] final(marks).holds(other),
    forall|i: int| 0 <= i < K ==> final(marks).holds(#[trigger] places[i]),
))]
pub fn mark_all<M: Marks, const K: usize>(marks: &mut M, places: &[u32; K]) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = *marks; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= K,
            forall|other: u32| before.holds(other) ==> #[trigger] marks.holds(other),
            forall|j: int| 0 <= j < i ==> marks.holds(#[trigger] places[j]),
        decreases K - i,
    ))]
    while i < K {
        marks.mark(places[i]);
        i += 1;
    }
}

/// Whether every place of `places` is marked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> forall|i: int| 0 <= i < K ==> marks.holds(#[trigger] places[i]),
))]
pub fn all_marked<M: Marks, const K: usize>(marks: &M, places: &[u32; K]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= K, forall|j: int| 0 <= j < i ==> marks.holds(#[trigger] places[j]),
        decreases K - i,
    ))]
    while i < K {
        if !marks.is_marked(places[i]) { return false; }
        i += 1;
    }
    true
}
