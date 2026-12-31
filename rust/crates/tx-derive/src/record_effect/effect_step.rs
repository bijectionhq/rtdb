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

/// The newest version among the events read so far. An event without one answers for no cut, so it stands above every other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= newest,
    version is None ==> out == u64::MAX,
    version matches Some(at) ==> out >= at && (out == newest || out == at),
))]
pub(super) fn newest_version(newest: u64, version: Option<u64>) -> u64 {
    match version {
        Some(at) => if at > newest { at } else { newest },
        None => u64::MAX,
    }
}
