//! How the names of signing domains are told apart.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/crypto` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn fits(prefix: int, bytes: int) -> bool { prefix <= bytes }

/// No name of an envelope ends in a NUL, so none is taken for the front of a raw statement.
pub(super) open spec fn ends(raw: bool, last: u8) -> bool { raw <==> last == 0 }

}

/// Whether a name of `prefix` bytes can begin one of `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fits(prefix as int, bytes as int)))]
pub(super) const fn can_begin(prefix: usize, bytes: usize) -> bool {
    prefix <= bytes
}

/// Whether a name ends as its kind does: that of a statement signed as `raw` bytes in a NUL, and no other one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ends(raw, last)))]
pub(super) const fn ends_as_signed(raw: bool, last: u8) -> bool {
    raw == (last == 0)
}
