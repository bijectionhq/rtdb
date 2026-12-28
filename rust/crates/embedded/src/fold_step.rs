//! Pure decisions shared by the embedded fold, its local journal and checkpoint images.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floor <= position))]
pub(crate) fn retained(position: u64, floor: u64) -> bool {
    position >= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (sequence == expected && ordinal == slot)))]
pub(crate) fn image_tip(sequence: u64, ordinal: u32, expected: u64, slot: u32) -> bool {
    sequence == expected && ordinal == slot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_database && at == expected)))]
pub(crate) fn matches_cut(same_database: bool, at: u64, expected: u64) -> bool {
    same_database && at == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!orphaned && match last { Some(at) => at == version, None => version == 0 })))]
pub(crate) fn complete_batches(orphaned: bool, last: Option<u64>, version: u64) -> bool {
    !orphaned && match last { Some(at) => at == version, None => version == 0 }
}
