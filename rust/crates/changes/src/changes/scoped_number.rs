//! The number that a label scope knows a cut by.
//!
//! A scope sees how many of its own batches came before a cut, and nothing of the others. A restore takes batches back, so
//! that count alone would fall and give old numbers to new batches. The count starts again at the record of each restore, at
//! the position of that record, which is above every number given before it. So one number names one batch for good.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `restored` is the position of the newest restore record at or below the cut, or 0. `seen` counts the batches above that
/// record, through the cut, that name a label of the scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures restored + seen <= u64::MAX ==> out == restored + seen,
))]
pub fn scoped_number(restored: u64, seen: u64) -> u64 { restored.saturating_add(seen) }
