//! Canonical generation leases and the order of their protection identifiers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn agrees(left: Seq<u8>, right: Seq<u8>, n: int) -> bool {
    forall|i: int| 0 <= i < n ==> #[trigger] left[i] == right[i]
}

pub(crate) open spec fn earlier(left: Seq<u8>, right: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < 32 && #[trigger] agrees(left, right, i) && left[i] < right[i]
}

pub(crate) open spec fn complete(bytes: int) -> bool { bytes % 40 == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 0,
))]
pub(super) fn no_floors(count: usize) -> bool {
    count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> i64::MIN < before < i64::MAX,
))]
pub(super) fn finite_cutoff(before: i64) -> bool {
    before != i64::MIN && before != i64::MAX
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> replaced is None,
))]
pub(super) fn fresh_protection(replaced: Option<u64>) -> bool {
    replaced.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> complete(bytes as int),
))]
pub(super) fn whole_units(bytes: usize) -> bool {
    bytes % 40 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires complete(bytes as int),
    ensures out * 40 == bytes,
))]
pub(super) fn unit_count(bytes: usize) -> usize {
    bytes / 40
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 32,
        agrees(left@, right@, out as int),
        out < 32 ==> left@[out as int] != right@[out as int],
))]
pub(super) fn first_difference(left: &[u8; 32], right: &[u8; 32]) -> usize {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= 32, agrees(left@, right@, at as int),
        decreases 32 - at,
    ))]
    while at < 32 {
        if left[at] != right[at] { return at; }
        at += 1;
    }
    at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> earlier(left@, right@),
))]
pub(super) fn precedes(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let at = first_difference(left, right);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < 32 && #[trigger] agrees(left@, right@, i) && left@[i] < right@[i]
            implies i == at by {
            if i < at { assert(left@[i] == right@[i]); }
            if i > at { assert(left@[at as int] == right@[at as int]); }
        }
    }
    at < 32 && left[at] < right[at]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match previous {
        None => true,
        Some(held) => earlier(held@, next@),
    },
))]
pub(super) fn follows(previous: Option<&[u8; 32]>, next: &[u8; 32]) -> bool {
    match previous {
        None => true,
        Some(held) => precedes(held, next),
    }
}
