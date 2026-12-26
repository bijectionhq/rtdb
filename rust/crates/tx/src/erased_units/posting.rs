//! A cell with no decodable list has no count. Only an explicit zero count proves absence.
//! A receipt can depend on units without posting them. A delete has no such exception.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: record_shape = RTDB.Writer.RecordShape.noUnits
pub open spec fn no_units_spec(count: Option<usize>) -> bool {
    match count { Some(n) => n == 0, None => false }
}

// lean-link: record_shape = RTDB.Writer.RecordShape.putUnits
pub open spec fn put_units_spec(count: Option<usize>, receipt: bool, posts: bool) -> bool {
    match count { Some(n) => n == 0 || posts || receipt, None => false }
}

// lean-link: record_shape = RTDB.Writer.RecordShape.deleteUnits
pub open spec fn delete_units_spec(count: usize, posts: bool) -> bool {
    posts || count == 0
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == no_units_spec(count),
))]
pub(crate) fn no_units(count: Option<usize>) -> bool {
    matches!(count, Some(0))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == put_units_spec(count, receipt, posts),
))]
pub(crate) fn put_units(count: Option<usize>, receipt: bool, posts: bool) -> bool {
    if receipt || posts { count.is_some() } else { no_units(count) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == delete_units_spec(count, posts),
))]
pub(crate) fn delete_units(count: usize, posts: bool) -> bool {
    count == 0 || posts
}

#[test]
fn malformed_is_never_empty_and_only_receipt_puts_can_bypass_posting() {
    assert!(!no_units(None));
    for receipt in [false, true] {
        for posts in [false, true] {
            assert!(!put_units(None, receipt, posts));
            assert!(put_units(Some(0), receipt, posts));
            assert_eq!(put_units(Some(usize::MAX), receipt, posts), receipt || posts);
        }
    }
    assert!(delete_units(0, false));
    assert!(!delete_units(1, false));
    assert!(delete_units(1, true));
}
