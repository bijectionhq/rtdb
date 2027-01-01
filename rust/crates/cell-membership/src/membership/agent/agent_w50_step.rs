//! Capacity estimates and placement observations share one admission decision.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn load_eligible(node_draining: Option<bool>) -> bool {
    node_draining == Some(false)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == load_eligible(node_draining),
))]
pub(super) fn reports_load(node_draining: Option<bool>) -> bool {
    match node_draining {
        Some(draining) => !draining,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (opened && !entered),
))]
pub(crate) fn pending_entry(opened: bool, entered: bool) -> bool {
    opened && !entered
}
