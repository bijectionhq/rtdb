//! Receipt policy admission and publication outcomes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn covers(held: (u64, u64, u32), asked: (u64, u64, u32)) -> bool {
    asked.0 <= held.0 && asked.1 <= held.1 && asked.2 <= held.2
}

pub open spec fn needs_write(same: Option<bool>) -> bool {
    same != Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covers(held, asked),
))]
pub(crate) fn policy_covers(held: (u64, u64, u32), asked: (u64, u64, u32)) -> bool {
    held.0 >= asked.0 && held.1 >= asked.1 && held.2 >= asked.2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> pending == Some(true),
))]
pub(crate) fn help_before_join(pending: Option<bool>) -> bool {
    matches!(pending, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_write(same),
))]
pub(crate) fn write_cell(same: Option<bool>) -> bool {
    match same { None => true, Some(equal) => !equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_write(same),
))]
pub(crate) fn publish_pool(same: Option<bool>) -> bool {
    write_cell(same)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !contended,
))]
pub(crate) fn watermark_settled(contended: bool) -> bool {
    !contended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !uncovered,
))]
pub(crate) fn birth_settled(uncovered: bool) -> bool {
    !uncovered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> applied == Some(true),
))]
pub(crate) fn registration_settled(applied: Option<bool>) -> bool {
    match applied { Some(landed) => landed, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held is Some && covers(held->Some_0, asked)),
))]
pub(crate) fn reopen(held: Option<(u64, u64, u32)>, asked: (u64, u64, u32)) -> bool {
    match held { Some(bounds) => policy_covers(bounds, asked), None => false }
}
