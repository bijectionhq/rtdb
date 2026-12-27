//! Membership defaults for cache peers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> member == Some(true),
))]
pub(crate) fn admitted(member: Option<bool>) -> bool {
    match member { Some(live) => live, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match view { Some(route) => route, None => None },
))]
pub(crate) fn routed<T>(view: Option<Option<T>>) -> Option<T> {
    match view { Some(route) => route, None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == match view { Some(peers) => peers@, None => Seq::empty() },
))]
pub(crate) fn roster<T>(view: Option<Vec<T>>) -> Vec<T> {
    match view { Some(peers) => peers, None => Vec::new() }
}
