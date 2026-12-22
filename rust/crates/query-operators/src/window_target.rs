//! Which row LEAD and LAG read: the decision every window path makes for one output row.
//!
//! A row at position `index` of a sorted partition `[lower, upper)` reads, for `LEAD(x, offset)`, the row `offset`
//! places after it and, for `LAG(x, offset)`, the row `offset` places before it, and NULL when that row lies outside
//! the partition (`lead_reads`, `lag_reads`). The target never leaves the partition, so no window answer reads a row
//! of another partition, and `LAG` by the same offset leads back to the row `LEAD` came from.
//!
//! Lean `RTDB.Query.Aggregates` states the same targets (`leadReads`/`leadTarget`, `lagReads`/`lagTarget`) and proves
//! a target stays within its partition (`leadTarget_within`, `lagTarget_within`) and `LAG` undoes `LEAD`
//! (`lag_undoes_lead`). Verus area `window_target` checks the code against the specs, and link area `window_target`
//! proves the specs equal to the Lean decisions. The refusal of a `LEAD` offset past the signed 64-bit range is
//! separate (`window::refuse_offset`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `LEAD` reads a row of the partition: the row `offset` places after `index` lies before `upper`.
pub open spec fn lead_reads(upper: u64, index: u64, offset: u64) -> bool {
    index + offset < upper
}

/// `LAG` reads a row of the partition: the row `offset` places before `index` lies at or after `lower`.
pub open spec fn lag_reads(lower: u64, index: u64, offset: u64) -> bool {
    lower + offset <= index
}

}

/// The row `LEAD(x, offset)` reads for the row at `index` of a partition ending before `upper`, `None` (NULL) when it
/// lies outside the partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lead_reads(upper, index, offset) ==> out == Some((index + offset) as u64),
        !lead_reads(upper, index, offset) ==> out == Option::<u64>::None,
))]
pub fn lead(upper: u64, index: u64, offset: u64) -> Option<u64> {
    match index.checked_add(offset) {
        Some(target) => if target < upper { Some(target) } else { None },
        None => None,
    }
}

/// The row `LAG(x, offset)` reads for the row at `index` of a partition starting at `lower`, `None` (NULL) when it
/// lies outside the partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lag_reads(lower, index, offset) ==> out == Some((index - offset) as u64),
        !lag_reads(lower, index, offset) ==> out == Option::<u64>::None,
))]
pub fn lag(lower: u64, index: u64, offset: u64) -> Option<u64> {
    if offset <= index && lower <= index - offset { Some(index - offset) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_target_stays_in_its_partition_and_lag_undoes_lead() {
        assert_eq!(lead(10, 3, 2), Some(5));
        assert_eq!(lead(10, 8, 2), None);
        assert_eq!(lead(u64::MAX, u64::MAX - 1, 2), None);
        assert_eq!(lag(4, 7, 3), Some(4));
        assert_eq!(lag(4, 6, 3), None);
        assert_eq!(lag(0, 1, 2), None);
        for index in 4..10 {
            for offset in 0..8 {
                if let Some(target) = lead(10, index, offset) {
                    assert_eq!(lag(4, target, offset), Some(index));
                }
            }
        }
    }
}
