//! Which changes of a record gate an erase.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an effect names a row by a key that can be read. `row` is `None` for an effect that names no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> row == Some(true)))]
pub(super) fn is_keyed(row: Option<bool>) -> bool {
    match row {
        Some(keyed) => keyed,
        None => false,
    }
}
