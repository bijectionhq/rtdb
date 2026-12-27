//! Operations keep their submitted mutation slots.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if (ordinal as int) < count { Some(ordinal) } else { None }),
))]
pub(super) fn bounded_slot(ordinal: u32, count: usize) -> Option<u32> {
    if (ordinal as usize) < count { Some(ordinal) } else { None }
}
