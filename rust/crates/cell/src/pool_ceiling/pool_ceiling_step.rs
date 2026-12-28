//! Which pools the ceiling of a capability covers.
//!
//! `verification/verus/w22_c18_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn allowed(listed: Option<bool>, cell_wide: bool) -> bool {
    listed == Some(true) || (listed is None && cell_wide)
}

pub open spec fn exclusive(only: Option<bool>) -> bool {
    only == Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> allowed(listed, cell_wide),
))]
pub(crate) fn covers(listed: Option<bool>, cell_wide: bool) -> bool {
    match listed { Some(admits) => admits, None => cell_wide }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exclusive(only),
))]
pub(crate) fn covers_only(only: Option<bool>) -> bool {
    match only { Some(equal) => equal, None => false }
}
