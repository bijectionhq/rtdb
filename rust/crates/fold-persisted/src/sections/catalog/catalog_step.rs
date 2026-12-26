//! Which publications owe a commitment, and what the numbers of a root and the tables of a drop must say.
//!
//! `verification/verus/w19_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a root that covers the version `covered` holds a history floor.
pub(super) open spec fn covering(floor: int, covered: int) -> bool {
    floor <= covered
}

}

/// Whether a publication commits to its bytes: it puts a cold file in the place of another, or names what follows one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !replaces && !succeeds))]
pub(super) fn owes_commitment(replaces: bool, succeeds: bool) -> bool {
    replaces || succeeds
}

/// Whether a root covers the history floor of its writer. The floor is a version, so the covered version bounds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covering(floor as int, covered as int)))]
pub(super) fn covers_floor(floor: u64, covered: u64) -> bool {
    floor <= covered
}

/// Whether a drop of sketches says anything: it names a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> tables == 0))]
pub(super) fn drops_some(tables: usize) -> bool {
    tables > 0
}
