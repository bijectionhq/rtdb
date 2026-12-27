//! Which markers a birth gate may activate.
//!
//! `verification/verus/w31_c08_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a marker belongs to the gate that is read after it. Every helper raises the gate before it creates a marker, so
/// one of a later generation is of no birth that this gate knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> marked <= gate))]
pub(super) fn marker_stands(marked: u64, gate: u64) -> bool {
    marked <= gate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_key && birth),
))]
pub(super) fn initial_slot(same_key: bool, birth: bool) -> bool {
    same_key && birth
}
