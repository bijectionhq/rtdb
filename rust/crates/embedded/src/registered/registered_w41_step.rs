//! Rotation counts accepted samples since the last checkpoint, including samples in a shared append.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> sequence < checkpoint,
    out matches Some(count) ==> count as int + checkpoint == sequence,
))]
pub(super) fn since_checkpoint(sequence: u64, checkpoint: u64) -> Option<u64> {
    sequence.checked_sub(checkpoint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> limit <= since))]
pub(super) fn needs_maintenance(since: u64, limit: u64) -> bool {
    since >= limit
}
