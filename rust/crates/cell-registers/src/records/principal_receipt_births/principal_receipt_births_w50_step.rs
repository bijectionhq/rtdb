//! Only an admitted member with the proposed birth feed may check its route.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn may_route_rule(feed_matches: bool, admitted: bool) -> bool {
    feed_matches && admitted
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == may_route_rule(feed_matches, admitted),
))]
pub(super) fn may_route(feed_matches: bool, admitted: bool) -> bool {
    admitted && feed_matches
}
