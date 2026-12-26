//! Shared argument null propagation and checked temporary storage for temporal series.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The optional inclusive flag is checked separately, before evaluating the three operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (start_null || end_null || step_null),
))]
pub(crate) fn null_series(start_null: bool, end_null: bool, step_null: bool) -> bool {
    start_null || end_null || step_null
}

/// Fold retained bytes into the scratch charge in argument order, refusing the first overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held + retained <= usize::MAX,
    out matches Some(total) ==> total == held + retained,
))]
pub(crate) fn scratch_total(held: usize, retained: usize) -> Option<usize> {
    held.checked_add(retained)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_missing_endpoint_or_step_propagates_before_type_dispatch() {
        assert!(!null_series(false, false, false));
        assert!(null_series(true, false, false));
        assert!(null_series(false, true, false));
        assert!(null_series(false, false, true));
    }

    #[test]
    fn retained_bytes_are_added_to_the_full_scratch_charge() {
        assert_eq!(scratch_total(512, 16), Some(528));
        assert_eq!(scratch_total(512, usize::MAX - 512), Some(usize::MAX));
        assert_eq!(scratch_total(512, usize::MAX - 511), None);
    }
}
