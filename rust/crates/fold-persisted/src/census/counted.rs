//! Which events of a table the census of a cut counts.
//!
//! A filtered fork counts the rows it copies at its cut, and a capped fork, a restore and a register edit rebuild the count from
//! the retained history. Both ask here, so a child counts what its parent's cut held whichever way it was born.
//!
//! `verification/verus/cut_census` mounts this file; the link area `cut_census` proves `stale` and `counted` equal to those of Lean
//! `RTDB.Read.CutCensus`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the census asks about one stored event.
#[derive(Clone, Copy)]
pub struct CensusEvent {
    pub erase: bool,
    pub put: bool,
    /// The event was committed after the cut.
    pub after_cut: bool,
    /// The position its image was written at, where the image records one.
    pub written: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The image was written before the table's present generation began.
// lean-link: cut_census = RTDB.Read.CutCensus.stale
pub open spec fn stale(generation: u64, written: Option<u64>) -> bool {
    generation > 0 && match written { Some(at) => at < generation, None => true }
}

/// An erase counts from any position: the row it removed is gone at every cut.
// lean-link: cut_census = RTDB.Read.CutCensus.counted
pub open spec fn counted(erase: bool, put: bool, after_cut: bool, stale: bool) -> bool {
    (erase || !after_cut) && !(put && stale)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(event.erase, event.put, event.after_cut, stale(generation, event.written)),
))]
pub fn census_counts(event: CensusEvent, generation: u64) -> bool {
    let stale = generation > 0 && match event.written { Some(at) => at < generation, None => true };
    (event.erase || !event.after_cut) && !(event.put && stale)
}
