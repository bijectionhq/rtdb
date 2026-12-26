//! Which unit dependencies a captured lineage must consult.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (receipt || closures),
))]
pub(super) fn needs_columns(receipt: bool, closures: bool) -> bool {
    receipt || closures
}

/// Only receipts resolve dependencies at their decision version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if receipt { Some(recorded) } else { None },
))]
pub(super) fn seen_of(receipt: bool, recorded: u64) -> Option<u64> {
    if receipt { Some(recorded) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!masked && closures),
))]
pub(super) fn opens_delete(masked: bool, closures: bool) -> bool {
    !masked && closures
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_receipts_consult_dependencies_without_a_closed_unit() {
        assert!(needs_columns(true, false));
        assert_eq!(seen_of(true, u64::MAX), Some(u64::MAX));
        assert!(!needs_columns(false, false));
        assert_eq!(seen_of(false, 0), None);
        assert!(!opens_delete(false, false));
        assert!(!opens_delete(true, true));
        assert!(opens_delete(false, true));
    }
}
