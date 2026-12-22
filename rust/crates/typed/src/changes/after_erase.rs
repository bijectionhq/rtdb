//! What an erase leaves of one version of a key.
//!
//! An erase marker clears the key over all valid time, so the feed puts again every slice the key still holds.
//! The hosted and embedded feeds decide here which versions still hold a slice.
//!
//! `verification/verus/after_erase` mounts this file; the link area `after_erase` proves the decision equal to
//! Lean `RTDB.Read.EraseRepair.afterErase`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a version still holds its slice of valid time: `Some(true)` when its image stands, `Some(false)` when it only
/// covers the older versions of the slice, and none when the erase removed it with everything below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if gone { None } else { Some(put && !masked) },
))]
// lean-link: after_erase = RTDB.Read.EraseRepair.afterErase
pub(super) fn after_erase(gone: bool, masked: bool, put: bool) -> Option<bool> {
    if gone { None } else { Some(put && !masked) }
}
