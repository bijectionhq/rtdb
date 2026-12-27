//! What one signed entry adds to a corpus, and which netted counts a commit keeps.
//!
//! `verification/verus/w38_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn signed(sign: int, length: int) -> int { if sign < 0 { -length } else { length } }

}

/// The length that a document adds under its sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == signed(sign as int, length as int),
))]
pub(super) fn signed_length(sign: i128, length: i64) -> i128 {
    if sign < 0 { -(length as i128) } else { length as i128 }
}

/// Whether a netted count is a change. The two signs of an unchanged row leave zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> net != 0))]
pub(super) fn is_change(net: i128) -> bool {
    net != 0
}
