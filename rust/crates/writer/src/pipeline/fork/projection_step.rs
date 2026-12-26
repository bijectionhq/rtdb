//! Which tables a projected birth writes, and what it counts and derives of one.
//!
//! `verification/verus/w27_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a birth leaves a table out. The receipts of a filtered fork are its parent's. A replacement continues its source,
/// so it keeps them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> holds_receipts && filtered))]
pub(super) fn is_omitted(holds_receipts: bool, filtered: bool) -> bool {
    holds_receipts && filtered
}

/// Whether a table has no row to write, so that no file is put for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rows == 0))]
pub(super) fn is_empty(rows: u32) -> bool {
    rows == 0
}

/// The rows that a written file states. One that states none counts for none, so its table is refused as short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stated is None ==> out == 0,
    stated matches Some(rows) ==> out == rows,
))]
pub(super) fn held_rows(stated: Option<i64>) -> i64 {
    match stated {
        Some(rows) => rows,
        None => 0,
    }
}

/// The generation under which the index sections of a table are derived. A table without a definition is in its first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    defined is None ==> out == 0,
    defined matches Some(generation) ==> out == generation,
))]
pub(super) fn section_generation(defined: Option<u64>) -> u64 {
    match defined {
        Some(generation) => generation,
        None => 0,
    }
}
