//! Sequence allocation within a group of clock samples.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> (changed && sequence == u64::MAX),
    out matches Some(next) ==> next as int == sequence as int + (if changed { 1int } else { 0int }),
))]
pub(super) fn clock_work(sequence: u64, changed: bool) -> Option<u64> {
    if changed { sequence.checked_add(1) } else { Some(sequence) }
}
