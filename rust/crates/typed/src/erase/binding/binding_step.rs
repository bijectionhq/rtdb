//! Binding row integrity and lossless issue versions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn unique_unit_rule(another: bool, count: usize, contains_unit: bool) -> bool {
    !another && count == 1 && contains_unit
}

pub open spec fn place_admitted_rule(len: usize, bound: usize) -> bool {
    len > 0 && len <= bound
}

pub open spec fn live_metadata_rule(system: bool, always: bool, expires: bool) -> bool {
    system && always && !expires
}

pub open spec fn subject_columns_rule(width: usize, issued: bool) -> bool {
    width == 32 && issued
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unique_unit_rule(another, count, contains_unit),
))]
pub(crate) fn unique_unit(another: bool, count: usize, contains_unit: bool) -> bool {
    !another && count == 1 && contains_unit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected is None || expected == Some(cell)),
))]
pub(crate) fn point_matches(cell: u64, expected: Option<u64>) -> bool {
    match expected {
        Some(value) => cell == value,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> place_admitted_rule(len, bound),
))]
pub(crate) fn place_admitted(len: usize, bound: usize) -> bool {
    len > 0 && len <= bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> live_metadata_rule(system, always, expires),
))]
pub(crate) fn live_metadata(system: bool, always: bool, expires: bool) -> bool {
    system && always && !expires
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> subject_columns_rule(width, issued),
))]
pub(crate) fn subject_columns(width: usize, issued: bool) -> bool {
    width == 32 && issued
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (anchor_matches && descendant_bytes == Some(16usize)),
))]
pub(crate) fn attachment_identity(anchor_matches: bool, descendant_bytes: Option<usize>) -> bool {
    anchor_matches && matches!(descendant_bytes, Some(16))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (issued < 0 ==> out is None),
        (issued >= 0 ==> out == Some(issued as u64)),
))]
pub(crate) fn issued_version(issued: i64) -> Option<u64> {
    if issued < 0 { None } else { Some(issued as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ms as int * 1_000,
))]
pub(crate) fn mint_time(ms: u64) -> i128 {
    (ms as i128) * 1_000
}
