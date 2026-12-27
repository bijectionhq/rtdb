//! The removal walk and the register evidence that can rank a root.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn walk_required(known: bool, unsettled: bool) -> bool {
    known && !unsettled
}

pub(super) open spec fn in_register(membership: Option<bool>) -> bool {
    membership == Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> walk_required(known, unsettled),
))]
pub(super) fn needs_reach(known: bool, unsettled: bool) -> bool {
    known && !unsettled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> in_register(membership),
))]
pub(super) fn published(membership: Option<bool>) -> bool {
    matches!(membership, Some(true))
}
