//! Scalar decoding and field admission for node configuration.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(value: i64) -> bool {
    i32::MIN <= value <= i32::MAX
}

pub open spec fn keep(nullable: bool, null: bool) -> bool {
    !nullable || !null
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if yes { Some(true) } else if no { Some(false) } else { None },
))]
pub(super) fn boolean(yes: bool, no: bool) -> Option<bool> {
    if yes { Some(true) } else { negative(no) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(value),
))]
pub(super) fn in_range(value: i64) -> bool {
    value >= i32::MIN as i64 && value <= i32::MAX as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits(value) { Some(value as i32) } else { None },
))]
pub(super) fn integer(value: i64) -> Option<i32> {
    if in_range(value) { Some(value as i32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> keep(nullable, null),
))]
pub(super) fn retain_field(nullable: bool, null: bool) -> bool {
    !(nullable && null)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tagged && null),
))]
pub(super) fn empty_mapping(tagged: bool, null: bool) -> bool {
    null && tagged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mapping || (tagged && null)),
))]
pub(super) fn mapping_allowed(mapping: bool, tagged: bool, null: bool) -> bool {
    mapping || empty_mapping(tagged, null)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !replaced,
))]
pub(super) fn fresh(replaced: bool) -> bool {
    !replaced
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if no { Some(false) } else { None },
))]
pub(super) fn negative(no: bool) -> Option<bool> {
    if no { Some(false) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        mapping matches Some(m) ==> out == Some(m),
        mapping is None ==> out == if tagged && null { Some(empty) } else { None },
))]
pub(super) fn take_mapping<T>(mapping: Option<T>, tagged: bool, null: bool, empty: T) -> Option<T> {
    if !mapping_allowed(mapping.is_some(), tagged, null) { return None; }
    match mapping { Some(m) => Some(m), None => Some(empty) }
}
