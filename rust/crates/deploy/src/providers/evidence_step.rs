//! Retired authority cutoffs, fallback eligibility and bounded issuer diagnostics.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn covered(at_ms: u64, through_ms: u64) -> bool {
    at_ms <= through_ms
}

pub open spec fn fallback(kept: bool, accepted: bool) -> bool {
    kept && !accepted
}

pub open spec fn report(count: usize, limit: usize, known: bool) -> bool {
    count < limit && !known
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !shares_live_key,
))]
pub(crate) fn retired_only(shares_live_key: bool) -> bool {
    !shares_live_key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (now_ms matches Some(now) && through_ms <= now),
))]
pub(crate) fn retirement_due(now_ms: Option<u128>, through_ms: u64) -> bool {
    match now_ms {
        Some(now) => (through_ms as u128) <= now,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covered(at_ms, through_ms),
))]
pub(crate) fn covers(at_ms: u64, through_ms: u64) -> bool {
    at_ms <= through_ms
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fallback(kept, accepted),
))]
pub(crate) fn try_retired(kept: bool, accepted: bool) -> bool {
    kept && !accepted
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires millis < 1000,
    ensures out == seconds as int * 1000 + millis,
))]
pub(crate) fn evidence_time(seconds: u64, millis: u32) -> u128 {
    seconds as u128 * 1000 + millis as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < _count,
    ensures out == index, out < _count,
))]
pub(crate) fn prior_issuers(index: usize, _count: usize) -> usize {
    index
}
