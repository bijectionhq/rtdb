//! Charging a staged page, rolling it back and combining nullable slots.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped(total: int, maximum: int) -> int {
    if total > maximum { maximum } else { total }
}

pub open spec fn rollback(merged: Option<bool>) -> bool {
    merged != Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rollback(merged),
))]
pub(crate) fn release_page(merged: Option<bool>) -> bool {
    !matches!(merged, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before <= charged,
    ensures out + before == charged,
))]
pub(crate) fn pending_bytes(before: u64, charged: u64) -> u64 {
    charged - before
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct <= limit),
))]
pub(crate) fn within_limit(distinct: usize, limit: usize) -> bool {
    distinct <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(total + bytes, u64::MAX as int),
))]
pub(crate) fn account(total: u64, bytes: usize) -> u64 {
    let size = bytes as u64;
    if size > u64::MAX - total { u64::MAX } else { total + size }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(total + bytes, usize::MAX as int),
))]
pub(crate) fn group_storage(total: usize, bytes: usize) -> usize {
    if bytes > usize::MAX - total { usize::MAX } else { total + bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fragment + value + heap <= usize::MAX,
    ensures out == fragment + value + heap,
))]
pub(crate) fn measure_storage(fragment: usize, value: usize, heap: usize) -> usize {
    fragment + value + heap
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match count { Some(n) => n, None => 0i64 },
))]
pub(crate) fn count_base(count: Option<i64>) -> i64 {
    match count { Some(n) => n, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left_null { Some(true) } else if right_null { Some(false) } else { None },
))]
pub(crate) fn null_extreme(left_null: bool, right_null: bool) -> Option<bool> {
    if left_null { return Some(true); }
    if right_null { return Some(false); }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_committed_page_keeps_its_charge() {
    assert!(release_page(None));
    assert!(release_page(Some(false)));
    assert!(!release_page(Some(true)));
    assert_eq!(pending_bytes(5, 12), 7);
    assert_eq!(account(u64::MAX - 1, 2), u64::MAX);
    assert_eq!(null_extreme(true, true), Some(true));
    assert_eq!(null_extreme(false, false), None);
}
