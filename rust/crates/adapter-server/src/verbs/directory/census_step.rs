//! A logical census reports each database in request order and each measurement under one name.

use rtdb_value::lex;
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A batch entry can answer only its own slot, including a refusal at that slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> requested@ == answered@ && outcome is Some,
        out is Some ==> out == outcome,
))]
pub(super) fn slot<T>(requested: &[u8], answered: &[u8], outcome: Option<T>) -> Option<T> {
    if matches!(lex::compare(requested, answered), Ordering::Equal) { outcome } else { None }
}

/// The wire order is the strict order of the names' UTF-8 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lex::before(left@, right@),
))]
pub(super) fn names_advance(left: &[u8], right: &[u8]) -> bool {
    matches!(lex::compare(left, right), Ordering::Less)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0 && complete,
))]
pub(super) fn group_fits(bytes: usize, complete: bool) -> bool {
    complete && bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> epoch > 0 && key,
))]
pub(super) fn suspension_bound(epoch: u64, key: bool) -> bool {
    key && epoch != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_reordered_database_cannot_supply_a_census_or_a_refusal() {
        assert_eq!(slot(b"db1", b"db1", Some(7)), Some(7));
        assert_eq!(slot(b"db1", b"db2", Some(7)), None);
        assert_eq!(slot(b"db1", b"db1", None::<u8>), None);
    }

    #[test]
    fn census_names_use_strict_byte_order_including_prefixes() {
        assert!(names_advance(b"a", b"a\0"));
        assert!(!names_advance(b"a\0", b"a"));
        assert!(!names_advance(b"a", b"a"));
        assert!(names_advance(b"z", "é".as_bytes()));
        assert!(!group_fits(0, true));
        assert!(!group_fits(1, false));
        assert!(group_fits(1, true));
    }

    #[test]
    fn a_suspension_has_a_real_epoch_and_a_valid_key() {
        assert!(!suspension_bound(0, true));
        assert!(!suspension_bound(1, false));
        assert!(suspension_bound(u64::MAX, true));
    }
}
