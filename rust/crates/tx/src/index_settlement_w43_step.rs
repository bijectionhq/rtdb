//! Only a row-changing write with a maintained SQL vector index needs routers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn router_read(observation: Option<bool>) -> bool {
    observation == Some(true)
}
}

// None means no definition or no index change, so the index scan was skipped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == router_read(vector),
))]
pub(super) fn needs_routers(vector: Option<bool>) -> bool {
    matches!(vector, Some(true))
}
