//! Whether a record on the lineage ends the segment that a reader served from, and which claims its end keeps.
//!
//! `verification/verus/w38_c07_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A record speaks of the served segment only where it names it. Any other name sends the walk further back.
pub(super) open spec fn ends(named: u128, served: u128) -> bool {
    named == served
}

/// An end keeps the claims at or below it.
pub(super) open spec fn kept(claim: u64, end: u64) -> bool {
    claim <= end
}

}

/// Whether the record that names `named` ends the segment `served`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends(named, served)))]
pub(super) fn names_served(named: u128, served: u128) -> bool {
    named == served
}

/// Whether an end recorded without a loss keeps a claim at `claim`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(claim, end)))]
pub(super) fn covers(claim: u64, end: u64) -> bool {
    claim <= end
}
