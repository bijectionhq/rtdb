//! Mechanical rules after projection of a read and one answer.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same && (exact matches Some(at) ==> at == position)
        && (least matches Some(at) ==> at <= position)),
))]
pub(super) fn selector(same: bool, exact: Option<u64>, least: Option<u64>, position: u64) -> bool {
    same && match exact { Some(at) => at == position, None => true }
        && match least { Some(at) => at <= position, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (token == recipe && (token ==> eligible) && (eligible && !may_stop ==> token)),
))]
pub(super) fn record(eligible: bool, may_stop: bool, token: bool, recipe: bool) -> bool {
    token == recipe && (!token || eligible) && (!eligible || may_stop || token)
}
