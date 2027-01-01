//! Erasure history selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: erase_part = RTDB.Erase.PartRead.expirySource
pub closed spec fn expiry_source_spec<T>(expires: bool, missing: usize, ended: Option<T>) -> Option<T> {
    if expires && missing == 0 { ended } else { None }
}

// lean-link: erase_part = RTDB.Erase.PartRead.countDebt
pub closed spec fn count_debt_spec(missing: usize, erased: usize) -> bool {
    missing > 0 && erased > 0
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!defined && index_dropped),
))]
// lean-link: erase_part = RTDB.Erase.PartRead.droppedWithIndex
pub(crate) fn dropped_with_index(defined: bool, index_dropped: bool) -> bool {
    !defined && index_dropped
}

/// Only a complete image can supply the group for an expiry fold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expiry_source_spec(expires, missing, ended),
))]
pub(crate) fn expiry_source<T>(expires: bool, missing: usize, ended: Option<T>) -> Option<T> {
    if missing != 0 || !expires { None } else { ended }
}

/// A damaged version matters to the count only where the erase takes a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count_debt_spec(missing, erased),
))]
pub(crate) fn count_debt(missing: usize, erased: usize) -> bool {
    missing != 0 && erased != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!erase),
))]
pub(crate) fn above_erase(erase: bool) -> bool {
    !erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put || delete),
))]
pub(crate) fn carries_units(put: bool, delete: bool) -> bool {
    put || delete
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incomplete_images_leave_count_debt_without_supplying_an_expiry_group() {
        assert_eq!(expiry_source(true, 1, Some(11)), None);
        assert!(count_debt(1, 1));
        assert!(!count_debt(1, 0));
        assert!(!count_debt(0, 1));
        assert_eq!(expiry_source(true, 0, Some(11)), Some(11));
        assert_eq!(expiry_source(false, 0, Some(11)), None);
        assert_eq!(expiry_source::<u64>(true, 0, None), None);
    }

}
