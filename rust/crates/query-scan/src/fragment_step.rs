//! Trie limits, predicate portability and the coordinator's admitted basis.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(length: int, maximum: u8) -> bool { 0 <= length <= maximum }

pub open spec fn split(depth: u8, maximum: u8) -> bool {
    depth != 0 && fits(depth as int, maximum)
}

pub open spec fn lower_bound(lower: i64, cut: i64) -> i64 {
    if lower <= cut { lower } else { cut }
}

pub open spec fn portable_call(immutable: bool, names: bool) -> bool { immutable && !names }

pub open spec fn permitted(held: bool, local: bool) -> bool { held && local }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits(length as int, maximum)),
))]
pub(super) fn prefix_fits(length: usize, maximum: u8) -> bool {
    length <= maximum as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bucket <= 3),
))]
pub(super) fn valid_bucket(bucket: u8) -> bool {
    bucket < 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (split(depth, maximum)),
))]
pub(super) fn split_depth(depth: u8, maximum: u8) -> bool {
    depth > 0 && depth <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (portable_call(immutable, names)),
))]
pub(super) fn call_can_travel(immutable: bool, names: bool) -> bool {
    !names && immutable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (permitted(held, local)),
))]
pub(super) fn keep_predicate(held: bool, local: bool) -> bool {
    local && held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (upper > limit),
))]
pub(super) fn needs_cap(upper: i64, limit: i64) -> bool {
    upper > limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lower_bound(lower, cut),
))]
pub(super) fn capped_start(lower: i64, cut: i64) -> i64 {
    if cut < lower { cut } else { lower }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!overlays && cap == Some(basis)),
))]
pub(super) fn can_serve(overlays: bool, cap: Option<i64>, basis: i64) -> bool {
    !overlays && match cap { Some(time) => time == basis, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !bound_here && !needs_catalog,
))]
pub(super) fn portable_value(bound_here: bool, needs_catalog: bool) -> bool {
    !(bound_here || needs_catalog)
}

#[cfg(test)]
#[test]
fn local_bindings_and_catalog_names_stay_at_the_coordinator() {
    assert!(!portable_value(true, false));
    assert!(!portable_value(false, true));
    assert!(portable_value(false, false));
}
