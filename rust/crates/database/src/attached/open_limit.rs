//! How many databases may be opened at once. Verus area `read_selection`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Allow 128 KiB for inline handles and metadata (checked by the layout test) and 384 KiB for
/// seat, task, channel and map allocations. Variable head and cache bytes use the node budget.
pub const AWAKE_IDLE_FOOTPRINT: u64 = 524_288;

/// An opening can hold two heads while decoding and applying records.
/// The node shares this transient capacity across opens.
/// The catalog driver releases its permit on attach.
const REPLAY_SCRATCH: u64 = 15_728_640;
pub const PLACED_OPEN_FOOTPRINT: u64 = 2 * AWAKE_IDLE_FOOTPRINT + REPLAY_SCRATCH;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    PLACED_OPEN_FOOTPRINT == 16_777_216,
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
