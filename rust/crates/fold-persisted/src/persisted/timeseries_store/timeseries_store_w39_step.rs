//! What the samples of an inline block are charged when they are packed, which values are stored by reference, and
//! when a replay is over.
//!
//! `verification/verus/w39_c05_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn capped(total: int) -> int {
    if total > u64::MAX { u64::MAX as int } else { total }
}

}

/// The sum, held at the greatest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(held as int + more as int)))]
pub(super) fn saturated(held: u64, more: u64) -> u64 {
    if held > u64::MAX - more { u64::MAX } else { held + more }
}

/// The packing charge of a block after one more sample, whose value is `length` bytes long and whose units cost `units`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(held as int + 512 + label as int + units as int + 3 * (length as int)),
))]
pub(super) fn packed_bytes(held: u64, label: u64, units: u64, length: u64) -> u64 {
    let content = saturated(saturated(512, label), units);
    let value = if length > u64::MAX / 3 { u64::MAX } else { length * 3 };
    saturated(saturated(held, content), value)
}

/// Whether a value is stored by its reference. Origin 0 has no commit, and no value past `through` is stored apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (0 < origin && origin <= through)))]
pub(super) fn is_referenced(origin: u64, through: u64) -> bool {
    origin != 0 && origin <= through
}

/// Whether the replay of a history used all that is retained: every block and every end of a sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(block_left || end_left)))]
pub(super) fn is_spent(block_left: bool, end_left: bool) -> bool {
    !block_left && !end_left
}
