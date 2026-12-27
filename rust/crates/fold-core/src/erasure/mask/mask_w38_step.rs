//! What the closure evidence of the erasure masks commits to about a ledger and about a closed unit.
//!
//! `verification/verus/w38_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn marker(opened: bool) -> u8 {
    if opened { 1 } else { 0 }
}

}

/// The byte before the reach of an opened run. A ledger without a run has the other byte and no reach, so the two never
/// hash the same bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == marker(opened),
        out == 1 <==> opened,
))]
pub(super) fn run_marker(opened: bool) -> u8 {
    if opened { 1 } else { 0 }
}

/// Whether a closed unit goes into the commitment of the prefix `held`. The units come in order, so those of a prefix follow
/// one another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unit == held,
))]
pub(super) fn same_prefix(unit: u16, held: u16) -> bool {
    unit == held
}
