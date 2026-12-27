//! Retired authority cutoffs and bounded issuer diagnostics. Logkeeper judges the evidence itself.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn covered(at_ms: u64, through_ms: u64) -> bool {
    at_ms <= through_ms
}

pub open spec fn report(count: usize, limit: usize, known: bool) -> bool {
    count < limit && !known
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covered(at_ms, through_ms),
))]
pub(crate) fn covers(at_ms: u64, through_ms: u64) -> bool {
    at_ms <= through_ms
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !accepted,
))]
pub(crate) fn needs_diagnosis(accepted: bool) -> bool {
    !accepted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(live || retired),
))]
pub(crate) fn issuer_missing(live: bool, retired: bool) -> bool {
    !live && !retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named < limit,
))]
pub(crate) fn has_room(named: usize, limit: usize) -> bool {
    named < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> report(count, limit, known),
))]
pub(crate) fn report_issuer(count: usize, limit: usize, known: bool) -> bool {
    has_room(count, limit) && !known
}
