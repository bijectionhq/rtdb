//! Where a database's own history begins, and what its birth record says of an older cut. Every fact was read before.
//!
//! `verification/verus/own_birth` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a birth record says of a cut that lies below it.
#[derive(Clone, Copy)]
pub enum BirthWord {
    /// The record states exactly this cut.
    States,
    /// The record states a later cut, and the history through that one holds this one.
    Holds,
    /// The cut is later than the one that the record states, so the record says nothing of it. Refused.
    Silent,
}

/// The position of the birth record in every log. A log begins at position 0, whatever its database was born of.
pub const BIRTH: u64 = 1;

/// What a birth record that states `stated` says of `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is States <==> cut == stated,
        out is Holds <==> cut < stated,
))]
pub fn says(stated: u64, cut: u64) -> BirthWord {
    if cut == stated {
        BirthWord::States
    } else if cut < stated {
        BirthWord::Holds
    } else {
        BirthWord::Silent
    }
}
