//! Which rows of a commit lose their deadlines, and when the interests of a state and their slots belong together.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn removed(in_table: bool, in_row: bool) -> bool { in_table || in_row }

pub(super) open spec fn paired(slots: int, declared: int, kept: bool) -> bool { slots == declared && kept }

}

/// Whether a commit that removes `rows` rows and `tables` tables ends no deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rows == 0 && tables == 0))]
pub(super) fn ends_none(rows: usize, tables: usize) -> bool {
    rows == 0 && tables == 0
}

/// Whether a commit removes a row: by its table, or by itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> removed(in_table, in_row)))]
pub(super) fn is_removed(in_table: bool, in_row: bool) -> bool {
    in_table || in_row
}

/// Whether interests and slots belong together. `kept` says that each interest has its slot. With as many slots as interests, no
/// slot is left that nobody declared.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> paired(slots as int, declared as int, kept)))]
pub(super) fn is_paired(slots: usize, declared: usize, kept: bool) -> bool {
    slots == declared && kept
}
