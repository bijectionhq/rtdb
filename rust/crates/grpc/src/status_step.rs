//! Preservation of native error details.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn foreign(native: bool, code: i32) -> Option<i32> {
    if native { None } else { Some(code) }
}

pub open spec fn contextual(continues: bool, native: bool) -> bool {
    continues && native
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == foreign(native, code),
))]
pub(crate) fn unmapped(native: bool, code: i32) -> Option<i32> {
    if native { None } else { Some(code) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == contextual(continues, native),
))]
pub(crate) fn page_context(continues: bool, native: bool) -> bool {
    continues && native
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if not_applied { None } else { Some(!native) },
))]
pub(crate) fn write_action(not_applied: bool, native: bool) -> Option<bool> {
    if not_applied { None } else { Some(!native) }
}
