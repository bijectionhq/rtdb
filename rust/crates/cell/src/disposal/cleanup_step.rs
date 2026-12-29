//! Storage completion and route ownership before register cleanup.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> *step == Ok(None),
))]
pub(super) fn storage_complete<E>(step: &Result<Option<i64>, E>) -> bool {
    match step { Ok(None) => true, Ok(Some(_)) | Err(_) => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (next is Some) || !unborn,
))]
pub(super) fn check_unborn_name(next: Option<i64>, unborn: bool) -> bool {
    unborn && match next { None => true, Some(_) => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> local == Some(false),
))]
pub(super) fn route_allows_cleanup(local: Option<bool>) -> bool {
    match local { Some(here) => here, None => true }
}
