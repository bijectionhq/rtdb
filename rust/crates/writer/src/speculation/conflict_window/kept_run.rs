//! Whether the decisions kept in the window follow one another without a gap. `verification/verus/kept_run` mounts this file.
//!
//! A read moves forward over the kept decisions because it was checked against each of them. One that is missing or out of
//! order was not checked, so the read could miss a write that it conflicts with.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A walk over the positions of kept decisions, from the position that a snapshot was taken at.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct KeptRun {
    /// The last position of the walk, or nothing once a decision did not follow the one before it.
    end: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The end of a walk after one more decision, at `position`.
pub(super) open spec fn after(end: Option<u64>, position: u64) -> Option<u64> {
    match end {
        Some(at) => if position == at + 1 { Some(position) } else { None },
        None => None,
    }
}

impl KeptRun {
    pub(super) closed spec fn at(self) -> Option<u64> { self.end }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeptRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == Some(position)))]
    pub(super) fn from(position: u64) -> Self { Self { end: Some(position) } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == after(self.at(), position)))]
    pub(super) fn then(self, position: u64) -> Self {
        let end = match self.end {
            Some(at) => if at < position && position - at == 1 { Some(position) } else { None },
            None => None,
        };
        Self { end }
    }

    /// Whether every decision followed the one before it and the last one is at `position`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.at() == Some(position))))]
    pub(super) fn reaches(self, position: u64) -> bool {
        match self.end {
            Some(at) => at == position,
            None => false,
        }
    }
}
