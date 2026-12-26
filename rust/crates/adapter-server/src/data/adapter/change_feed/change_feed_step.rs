//! Pure decisions for change feed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PrincipalSource {
    Deny,
    Opener,
    Chain,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CursorFailure {
    Expired,
    Forward,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeldFailure {
    Bytes,
    Forward,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SealPlan<T> {
    Skip,
    Incomplete,
    Inspect(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn source(length: usize, capability: bool) -> PrincipalSource {
    if length > 0 { PrincipalSource::Chain }
    else if capability { PrincipalSource::Deny }
    else { PrincipalSource::Opener }
}
pub(crate) open spec fn accepts_pool(same: Option<bool>) -> bool { same != Some(false) }
pub(crate) open spec fn plan<T>(evidence: bool, through: Option<T>) -> SealPlan<T> {
    if evidence {
        match through {
            Some(cut) => SealPlan::Inspect(cut),
            None => SealPlan::Incomplete,
        }
    } else { SealPlan::Skip }
}
pub(crate) open spec fn opens(position: u64) -> bool { position != 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == source(length, capability),
))]
pub(crate) fn principal_source(length: usize, capability: bool) -> PrincipalSource {
    if length != 0 { PrincipalSource::Chain }
    else if capability { PrincipalSource::Deny }
    else { PrincipalSource::Opener }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepts_pool(same),
))]
pub(crate) fn pool_permitted(same: Option<bool>) -> bool {
    match same { Some(matches_pool) => matches_pool, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_key && same_range),
))]
pub(crate) fn lane_matches(same_key: bool, same_range: bool) -> bool {
    same_key && same_range
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= cut, out >= lower, out == cut || out == lower,
))]
pub(crate) fn witness_stamp(cut: i64, lower: i64) -> i64 {
    if lower > cut { lower } else { cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Expired) <==> retired,
))]
pub(crate) fn cursor_failure(retired: bool) -> CursorFailure {
    if retired { CursorFailure::Expired } else { CursorFailure::Forward }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Bytes) <==> over_memory,
))]
pub(crate) fn held_failure(over_memory: bool) -> HeldFailure {
    if over_memory { HeldFailure::Bytes } else { HeldFailure::Forward }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ended > 0),
))]
pub(crate) fn lapse_redefined(ended: usize) -> bool {
    ended > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (collected > observed),
))]
pub(crate) fn floor_advanced(collected: u64, observed: u64) -> bool {
    collected > observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan(evidence, through),
))]
pub(crate) fn seal_plan<T>(evidence: bool, through: Option<T>) -> SealPlan<T> {
    if !evidence { SealPlan::Skip }
    else {
        match through {
            Some(cut) => SealPlan::Inspect(cut),
            None => SealPlan::Incomplete,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == opens(position),
))]
pub(crate) fn needs_opening(position: u64) -> bool {
    position > 0
}
