//! Which ids name an offset, and which spellings leave a digit of the hour out.
//!
//! `verification/verus/w35_c01_steps` mounts this file and `rust/crates/storage-encoding` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A spelling of a sign and one digit.
pub open spec fn short(length: int) -> bool { length == 2 }

pub open spec fn offset_named(several: bool, signed: bool) -> bool { several ==> signed }
}

/// Whether the hour of an offset has one digit, so that a zero goes before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> short(length as int)))]
pub(crate) fn lacks_a_digit(length: usize) -> bool {
    length == 2
}

/// Whether an id without a prefix is an offset. An id of at most one unit is never a region, and a longer one is an offset
/// only behind a sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> offset_named(several, signed)))]
pub(crate) fn names_offset(several: bool, signed: bool) -> bool {
    !several || signed
}
