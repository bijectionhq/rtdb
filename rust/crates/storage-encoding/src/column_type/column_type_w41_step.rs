//! The time zone of a column.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/storage-encoding` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of the time zone that a type names, and `unzoned` for a type that names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    named matches Some(zone) ==> out == zone,
    named is None ==> out == unzoned,
))]
pub(super) fn zone_or<'a>(named: Option<&'a [u8]>, unzoned: &'a [u8]) -> &'a [u8] {
    match named {
        Some(zone) => zone,
        None => unzoned,
    }
}
