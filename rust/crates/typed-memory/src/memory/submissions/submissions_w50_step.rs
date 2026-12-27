//! Only admitted fresh requests in the database scope may resolve outstanding erases.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum FreshRoute {
    Reject,
    Resolve,
    CheckScope,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn route(admitted: bool, in_scope: bool) -> FreshRoute {
    if !admitted { FreshRoute::Reject }
    else if in_scope { FreshRoute::Resolve }
    else { FreshRoute::CheckScope }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires in_scope ==> admitted,
    ensures out == route(admitted, in_scope), (out == FreshRoute::Resolve) <==> in_scope,
))]
pub(super) fn fresh_route(admitted: bool, in_scope: bool) -> FreshRoute {
    if !admitted { return FreshRoute::Reject; }
    if in_scope { FreshRoute::Resolve } else { FreshRoute::CheckScope }
}
