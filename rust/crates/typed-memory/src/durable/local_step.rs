//! What a local database decides about its files and its journal.
//!
//! `verification/verus/w22_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Only a matching receipt supplies an observed end.
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.receiptThrough
pub open spec fn receipt_through_spec(observed: Option<u64>, through: u64) -> bool {
    observed == Some(through)
}

/// No writer, or one whose last write is known to stand.
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.canServe
pub open spec fn certain(stopped: Option<bool>) -> bool { stopped != Some(true) }

}

/// Whether the database may still answer. `stopped` is that of its writer, and `None` for a database in memory alone. After a
/// failed barrier nobody knows what the file holds, so only a fresh open answers again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> certain(stopped)))]
pub(crate) fn may_answer(stopped: Option<bool>) -> bool {
    match stopped {
        Some(stopped) => !stopped,
        None => true,
    }
}

/// A missing receipt and an end on either side of the requested decision all fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == receipt_through_spec(observed, through)))]
pub(crate) fn receipt_through(observed: Option<u64>, through: u64) -> bool {
    match observed {
        Some(end) => end == through,
        None => false,
    }
}
