//! Which guards, cursors and pages an embedded database takes before it reads or signs.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a guard is short enough to be opened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len <= most))]
pub(super) fn may_open(len: usize, most: usize) -> bool {
    len <= most
}

/// Whether a cursor is of this database and of the cut that it is sealed for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_database || !same_cut)))]
pub(super) fn is_of_cut(same_database: bool, same_cut: bool) -> bool {
    same_database && same_cut
}

/// Whether a question asks for one primary page of this database, with a bound of at least one byte that its scan can reach.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && primary && 0 < page <= scan))]
pub(super) fn is_primary_page(same_database: bool, primary: bool, page: usize, scan: usize) -> bool {
    same_database && primary && page != 0 && page <= scan
}
