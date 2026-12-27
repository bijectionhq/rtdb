//! Bounds shared by transaction-local reads and the final footprint.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MAX_REGIONS_PER_TABLE: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MAX_FOOTPRINT_BYTES: usize = 16 * 1024;
#[cfg_attr(verus_keep_ghost, verus_spec)]
const MAX_REGION_BYTES: usize = 1024;
#[cfg_attr(verus_keep_ghost, verus_spec)]
const MAX_CLAIM_TABLES: usize = 32;

/// A vacant entry costs a table slot. Revisiting an occupied entry costs none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count + 1 <= 32))]
pub(super) fn may_open_table(count: usize) -> bool {
    count < MAX_CLAIM_TABLES
}

/// At the limit the individual regions are still retained.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 16))]
pub fn coarsen_table(count: usize) -> bool {
    count > MAX_REGIONS_PER_TABLE
}

/// The same byte allowance covers the name and both index bounds together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> name + lower + upper <= 1024))]
pub(super) fn region_fits(name: usize, lower: usize, upper: usize) -> bool {
    name <= MAX_REGION_BYTES && lower <= MAX_REGION_BYTES - name && upper <= MAX_REGION_BYTES - name - lower
}

/// Count every chunk without letting an oversized encoding wrap back under the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if total + chunk <= usize::MAX { total + chunk } else { usize::MAX as int },
    out <= 16384 <==> total + chunk <= 16384,
))]
pub(super) fn encoded_after(total: usize, chunk: usize) -> usize {
    total.saturating_add(chunk)
}

/// A failed measurement cannot establish that the footprint fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (measured matches Some(bytes) && bytes <= 16384)))]
pub(super) fn footprint_fits(measured: Option<usize>) -> bool {
    match measured {
        Some(bytes) => bytes <= MAX_FOOTPRINT_BYTES,
        None => false,
    }
}
