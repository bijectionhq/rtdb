//! When the descriptors of a caller belong to the entries of a fork selection.
//!
//! `verification/verus/w38_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Each entry has its own descriptor, and none is left over. Pairing the two lists would drop the rest of the longer one
/// in silence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> entries == descriptors,
))]
pub(super) fn descriptors_align(entries: usize, descriptors: usize) -> bool {
    entries == descriptors
}
