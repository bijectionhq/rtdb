//! Ordered layout comparisons and retained bytes for a live schema declaration.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::byte_sum::ByteSum;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::byte_sum::addressable;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A zip alone would miss trailing struct fields or union legs on either side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.sameExtent
pub(super) fn same_arity(left: usize, right: usize) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
pub(super) fn same_name(left: &[u8], right: &[u8]) -> bool {
    let equal = left == right;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(left@ =~= right@); }
        if left@ == right@ { assert(equal); }
    }
    equal
}

/// Both layouts may be live during replacement. Include the field name and the fixed declaration allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == addressable((current as nat + prior as nat + name as nat + 512) * 8),
))]
pub(super) fn document_charge(current: usize, prior: usize, name: usize) -> Option<usize> {
    let retained = ByteSum::of(current).plus(prior).plus(name).plus(512);
    let total = retained.times(8);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(retained.stands_for(current as nat + prior as nat + name as nat + 512));
        assert(total.stands_for((current as nat + prior as nat + name as nat + 512) * 8));
    }
    total.get()
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn declared_layouts_charge_the_old_and_new_types_up_to_the_last_whole_reservation() {
        let last = usize::MAX / 8;
        assert_eq!(document_charge(last - 519, 4, 3), Some(last * 8));
        assert_eq!(document_charge(last - 519, 5, 3), None);
        assert_eq!(document_charge(1, usize::MAX, 1), None);
        assert_eq!(document_charge(0, 0, usize::MAX), None);
    }

    #[test]
    fn a_matching_prefix_does_not_identify_a_layout_or_a_field() {
        assert!(same_arity(0, 0));
        assert!(!same_arity(2, 1));
        assert!(!same_arity(1, 2));
        assert!(same_name(b"id", b"id"));
        assert!(!same_name(b"id", b"ix"));
        assert!(!same_name(b"id", b"iid"));
    }
}
