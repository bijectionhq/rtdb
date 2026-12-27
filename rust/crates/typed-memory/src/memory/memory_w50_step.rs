//! Merge schema and key positions in commit order, retaining the original event ordinals.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.schemaFirst
pub(super) open spec fn schema_before(schema: u64, schema_index: u64, key: u64, key_index: u64) -> bool {
    schema < key || (schema == key && schema_index < key_index)
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.sameGroup
pub(super) open spec fn same_group(previous: Option<u64>, incoming: u64) -> bool {
    previous == Some(incoming)
}

pub(super) open spec fn precedes(schema: Option<(u64, u64)>, key: Option<(u64, u64)>) -> bool {
    match (schema, key) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some((a, i)), Some((b, j))) => schema_before(a, i, b, j),
    }
}

pub(super) open spec fn opens(last: Option<u64>, at: u64) -> bool {
    !same_group(last, at)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == precedes(schema, key)))]
pub(super) fn schema_first(schema: Option<(u64, u64)>, key: Option<(u64, u64)>) -> bool {
    match (schema, key) {
        (Some((a, i)), Some((b, j))) => if a == b { i < j } else { a < b },
        (Some(_), None) => true,
        (None, _) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opens(last, at)))]
pub(super) fn new_group(last: Option<u64>, at: u64) -> bool {
    match last {
        None => true,
        Some(previous) => previous != at,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn keyed_merge_and_partial_group_boundaries() {
    assert!(schema_first(Some((4, 9)), Some((5, 1))));
    assert!(schema_first(Some((5, 1)), Some((5, 2))));
    assert!(!schema_first(Some((5, 1)), Some((5, 1))));
    assert!(!schema_first(None, Some((5, 1))));
    assert!(schema_first(Some((5, 1)), None));
    assert!(new_group(None, 5));
    assert!(!new_group(Some(5), 5));
    assert!(new_group(Some(5), 6));
}
