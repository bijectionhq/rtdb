//! A standalone statement carries no suspension evidence, even from a caller.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn owner_evidence_rule(suspension: bool, caller: bool) -> Option<bool> {
    if !suspension { None } else { Some(caller) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owner_evidence_rule(suspension, caller),
))]
pub(super) fn owner_evidence(suspension: bool, caller: bool) -> Option<bool> {
    if suspension { Some(caller) } else { None }
}
