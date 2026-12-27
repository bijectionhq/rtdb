//! How many bindings a carrier may name, and which stored attachment a binding meets.
//!
//! `verification/verus/w30_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of the identity of a database.
pub open spec fn names_database(bytes: Option<usize>) -> bool { bytes == Some(16usize) }

}

/// Whether a carrier can bind so many units. One that names no binding is no carrier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < bindings <= most))]
pub(super) fn bindings_admitted(bindings: usize, most: usize) -> bool {
    bindings != 0 && bindings <= most
}

/// Whether the stored attachment is that of the binding: its unit, its subject and a descendant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_unit && same_subject && names_database(descendant)))]
pub(super) fn attachment_agrees(same_unit: bool, same_subject: bool, descendant: Option<usize>) -> bool {
    match descendant {
        Some(bytes) => same_unit && same_subject && bytes == 16,
        None => false,
    }
}

/// Whether an erasure unit has a length that no row can carry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(0 < bytes <= most)))]
pub(super) fn misses_unit_length(bytes: usize, most: usize) -> bool {
    bytes == 0 || bytes > most
}
