//! What a point guard asks of a row, and when a request needs a feature that its caller did not state.
//!
//! `verification/verus/w29_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The version that a guard expects of its row.
pub(super) enum Expected {
    Absent,
    Present,
    /// Written at the basis that the guard names.
    Written,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn stands(expected: Expected, found: bool, at_basis: bool) -> bool {
    match expected {
        Expected::Absent => !found,
        Expected::Present => found,
        Expected::Written => found && at_basis,
    }
}

}

/// Whether the row that was found, or none, is what the guard expects. `at_basis` says that the named basis wrote it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands(expected, found, at_basis)))]
pub(super) fn version_stands(expected: Expected, found: bool, at_basis: bool) -> bool {
    match expected {
        Expected::Absent => !found,
        Expected::Present => found,
        Expected::Written => found && at_basis,
    }
}

/// A guard without a valid time tests the row at the time of the decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    valid_at matches Some(stated) ==> out == stated,
    valid_at is None ==> out == decision,
))]
pub(super) fn guard_time<T>(valid_at: Option<T>, decision: T) -> T {
    match valid_at { Some(stated) => stated, None => decision }
}

/// A request that uses a feature is refused unless its caller knows the feature.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> used && !known))]
pub(super) fn lacks_feature(used: bool, known: bool) -> bool {
    used && !known
}
