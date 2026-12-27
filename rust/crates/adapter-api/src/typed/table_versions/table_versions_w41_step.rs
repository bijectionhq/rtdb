//! When a wire table is named, and what one observed version of an expected table says.
//!
//! `verification/verus/w41_c10_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why an observed entry is refused.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EntryProblem {
    /// It stands at the place of another table.
    OtherTable,
    Unversioned,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The version of the entry at the place of an expected table. An entry of another table is refused as such, whatever else it lacks.
pub(super) open spec fn observed(aligned: bool, version: Option<u64>) -> Result<u64, EntryProblem> {
    if !aligned {
        Err(EntryProblem::OtherTable)
    } else {
        match version {
            Some(told) => Ok(told),
            None => Err(EntryProblem::Unversioned),
        }
    }
}

}

/// Whether a table of the wire is named, by the lengths of its schema and its name. Neither has a default.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> schema > 0 && name > 0))]
pub(super) fn is_named(schema: usize, name: usize) -> bool {
    schema != 0 && name != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == observed(aligned, version)))]
pub(super) fn observation(aligned: bool, version: Option<u64>) -> Result<u64, EntryProblem> {
    match (aligned, version) {
        (false, _) => Err(EntryProblem::OtherTable),
        (true, Some(told)) => Ok(told),
        (true, None) => Err(EntryProblem::Unversioned),
    }
}
