//! Whether a part has room where an audited read says that it stands.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn room(held: int, start: int, part: int) -> bool { start + part <= held }
}

/// Whether `held` bytes have room for `part` of them from `start`. No sum here can overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == room(held as int, start as int, part as int)))]
pub(super) fn has_room(held: usize, start: usize, part: usize) -> bool {
    start <= held && part <= held - start
}
