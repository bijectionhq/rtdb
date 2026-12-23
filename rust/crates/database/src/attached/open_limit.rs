//! How many databases may be opened at once. Verus area `read_selection`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one open takes: replay also needs space for decoding and applying a log record.
pub const PLACED_OPEN_FOOTPRINT: u64 = 67_108_864;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    1 <= out,
    out > 1 ==> out * PLACED_OPEN_FOOTPRINT <= memory_bytes,
    out < usize::MAX ==> memory_bytes < (out + 1) * PLACED_OPEN_FOOTPRINT,
))]
pub fn placed_opens_for(memory_bytes: u64) -> usize {
    let opens = memory_bytes / PLACED_OPEN_FOOTPRINT;
    if opens == 0 {
        1
    } else if opens > usize::MAX as u64 {
        usize::MAX
    } else {
        opens as usize
    }
}
