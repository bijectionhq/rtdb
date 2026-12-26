//! A built array pays for its descriptors and the distinct allocations that no source lends.

use crate::{charge_step, funded_step};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_charge = RTDB.Read.ColumnCharge.contribution
pub open spec fn owed_bytes_spec(capacity: nat, lent: bool) -> nat {
    if lent { 0 } else { capacity }
}

// lean-link: column_charge = RTDB.Read.ColumnCharge.builtTotal
pub open spec fn built_bytes_spec(before: nat, array: nat, buffers: nat, allocated: nat) -> nat {
    before + (if array < buffers { 0 } else { (array - buffers) as nat }) + allocated
}

pub proof fn a_part_weighs_no_more(before: nat, array: nat, buffers: nat, part: nat, whole: nat)
    requires
        part <= whole,
        built_bytes_spec(before, array, buffers, whole) <= usize::MAX,
    ensures
        before + part <= built_bytes_spec(before, array, buffers, part),
        built_bytes_spec(before, array, buffers, part) <= built_bytes_spec(before, array, buffers, whole),
        built_bytes_spec(before, array, buffers, part) <= usize::MAX,
{
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == owed_bytes_spec(capacity as nat, lent),
    out > 0 <==> capacity > 0 && !lent,
))]
pub(super) fn owed_bytes(capacity: usize, lent: bool) -> usize {
    if charge_step::new_backing(capacity, lent) { capacity } else { 0 }
}

/// Keep the allocation base as the deduplication key, even for an interior slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> capacity > 0 && !lent,
    out matches Some((key, bytes)) ==> key == base && bytes == capacity,
))]
pub(super) fn backing(base: usize, capacity: usize, lent: bool) -> Option<(usize, usize)> {
    let bytes = owed_bytes(capacity, lent);
    if bytes == 0 { None } else { Some((base, bytes)) }
}

/// One more distinct allocation in the checked sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held + bytes <= usize::MAX,
    out matches Some(total) ==> total == held + bytes,
))]
pub(super) fn added(held: usize, bytes: usize) -> Option<usize> {
    held.checked_add(bytes)
}

/// Charge the descriptors on top of the bytes already committed to other objects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> built_bytes_spec(before as nat, array as nat, buffers as nat, 0) <= usize::MAX,
    out matches Some(total) ==> total == built_bytes_spec(before as nat, array as nat, buffers as nat, 0),
))]
pub(super) fn descriptor_bytes(before: usize, array: usize, buffers: usize) -> Option<usize> {
    let overhead = funded_step::relayout_descriptors_bytes(array, buffers);
    added(before, overhead)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> built_bytes_spec(before as nat, array as nat, buffers as nat, allocated as nat) <= usize::MAX,
    out matches Some(total) ==> total == built_bytes_spec(before as nat, array as nat, buffers as nat, allocated as nat),
))]
pub(super) fn built_bytes(before: usize, array: usize, buffers: usize, allocated: usize) -> Option<usize> {
    let Some(base) = descriptor_bytes(before, array, buffers) else { return None };
    added(base, allocated)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn descriptors_and_nonborrowed_allocations_share_one_limit() {
        assert_eq!(backing(5, 64, true), None);
        assert_eq!(backing(5, 0, false), None);
        assert_eq!(backing(5, 64, false), Some((5, 64)));
        assert_eq!(built_bytes(7, 3, 5, 2), Some(9));
        assert_eq!(built_bytes(7, 5, 3, 2), Some(11));
        assert_eq!(built_bytes(usize::MAX - 2, 5, 3, 0), Some(usize::MAX));
        assert_eq!(built_bytes(usize::MAX - 2, 5, 3, 1), None);
        assert_eq!(built_bytes(usize::MAX, 1, 0, 0), None);
        assert_eq!([1, usize::MAX].into_iter().try_fold(0, added), None);
    }
}
