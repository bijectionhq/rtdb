//! Writer admission, observation lifetime and certified recovery cut projections.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Answer { Allow, Fenced, Unreachable }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CoverageRead<T, E> {
    Unavailable(E),
    Missing,
    Invalid(E),
    Verified(T),
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Cut {
    pub version: u64,
    pub census_us: i64,
    pub open_erase: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: region_answer = RTDB.Read.ReturnedRegion.replacedAfter
pub open spec fn replaced_after_spec(replaced: bool, serving: bool) -> bool {
    replaced || !serving
}

// lean-link: region_answer = RTDB.Read.ReturnedRegion.refreshServing
pub open spec fn refresh_serving_spec(serving: bool, older: Option<bool>) -> bool {
    match older {
        Some(before) => serving && before,
        None => serving,
    }
}

pub(crate) open spec fn decision(same_cell: bool, serving: Option<bool>) -> Answer {
    if !same_cell || serving == Some(false) { Answer::Fenced }
    else if serving == Some(true) { Answer::Allow }
    else { Answer::Unreachable }
}

pub(crate) open spec fn limited(value: u128) -> u64 {
    if value > u64::MAX { u64::MAX } else { value as u64 }
}

pub(crate) open spec fn sample(age: Option<u128>) -> (bool, u64) {
    match age {
        Some(value) => (true, limited(value)),
        None => (false, u64::MAX),
    }
}

pub(crate) open spec fn version(cut: Option<Cut>) -> Option<u64> {
    match cut { Some(item) => Some(item.version), None => None }
}

pub(crate) open spec fn census(cut: Option<Cut>) -> Option<i64> {
    match cut { Some(item) => Some(item.census_us), None => None }
}

pub(crate) open spec fn erase(cut: Option<Cut>) -> Option<u64> {
    match cut { Some(item) => item.open_erase, None => None }
}

pub(crate) open spec fn replacement<T, E>(read: CoverageRead<T, E>) -> Result<Option<T>, E> {
    match read {
        CoverageRead::Verified(cut) => Ok(Some(cut)),
        CoverageRead::Missing => Ok(None),
        CoverageRead::Invalid(_) => Ok(None),
        CoverageRead::Unavailable(error) => Err(error),
    }
}
}

/// An unanswered read preserves the previous cut. An answered read replaces it, possibly with no coverage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replacement(read),
))]
pub(crate) fn coverage_update<T, E>(read: CoverageRead<T, E>) -> Result<Option<T>, E> {
    match read {
        CoverageRead::Unavailable(failure) => Err(failure),
        CoverageRead::Missing | CoverageRead::Invalid(_) => Ok(None),
        CoverageRead::Verified(living) => Ok(Some(living)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replaced_after_spec(replaced, serving),
))]
pub(crate) fn replaced_after(replaced: bool, serving: bool) -> bool {
    if serving { replaced } else { true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refresh_serving_spec(serving, older),
))]
pub(crate) fn refresh_serving(serving: bool, older: Option<bool>) -> bool {
    serving && !matches!(older, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decision(same_cell, serving),
))]
pub(crate) fn write_answer(same_cell: bool, serving: Option<bool>) -> Answer {
    if !same_cell { return Answer::Fenced; }
    match serving {
        Some(true) => Answer::Allow,
        Some(false) => Answer::Fenced,
        None => Answer::Unreachable,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if serving { (false, Some(begun)) } else { (true, None) },
))]
pub(crate) fn initial<T>(serving: bool, begun: T) -> (bool, Option<T>) {
    if serving { (false, Some(begun)) } else { (true, None) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == limited(value),
))]
pub(crate) fn micros(value: u128) -> u64 {
    if value > u64::MAX as u128 { u64::MAX } else { value as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sample(age),
))]
pub(crate) fn observation(age: Option<u128>) -> (bool, u64) {
    match age {
        Some(value) => (true, micros(value)),
        None => (false, u64::MAX),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == version(cut),
))]
pub(crate) fn covered_version(cut: Option<Cut>) -> Option<u64> {
    match cut {
        Some(item) => Some(item.version),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == census(cut),
))]
pub(crate) fn census_time(cut: Option<Cut>) -> Option<i64> {
    match cut {
        Some(item) => Some(item.census_us),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == erase(cut),
))]
pub(crate) fn open_erase(cut: Option<Cut>) -> Option<u64> {
    match cut {
        Some(item) => item.open_erase,
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version(cut), erase(cut), census(cut)),
))]
pub(crate) fn coverage(cut: Option<Cut>) -> (Option<u64>, Option<u64>, Option<i64>) {
    (covered_version(cut), open_erase(cut), census_time(cut))
}
