//! What a pass over an erase leaves owed.
//!
//! `verification/verus/w31_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the search that a pass did not finish is why its erase stays owed. A reason that is told already stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unsearched && loaded))]
pub(super) fn waits_for_search(unsearched: bool, loaded: bool) -> bool {
    unsearched && loaded
}

/// Whether an archived receipt still waits for its evidence: the issuer is not covered, or no audit passed under its mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !uncovered && !unaudited))]
pub(super) fn lacks_evidence(uncovered: bool, unaudited: bool) -> bool {
    uncovered || unaudited
}
