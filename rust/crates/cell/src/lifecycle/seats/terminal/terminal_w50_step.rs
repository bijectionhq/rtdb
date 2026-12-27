//! Select the authenticated frontier for a successor and check its published cut.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn frontier(root: Option<u64>, inherited: Option<u64>, forked: bool, recorded: u64, basis: u64) -> u64 {
    match (root, inherited) {
        (Some(version), _) => version,
        (None, Some(birth)) if forked && recorded == 0 => birth,
        _ => basis,
    }
}

pub open spec fn same_cut(actual: u64, time: Option<i64>, expected: u64, expected_time: Option<i64>) -> bool {
    actual == expected && time == expected_time
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frontier(root, inherited, forked, recorded, basis),
))]
pub(super) fn fork_version(root: Option<u64>, inherited: Option<u64>, forked: bool, recorded: u64, basis: u64) -> u64 {
    if let Some(version) = root { return version; }
    if forked && recorded == 0 {
        if let Some(birth) = inherited { return birth; }
    }
    basis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_cut(actual, time, expected, expected_time),
))]
pub(super) fn published_at(actual: u64, time: Option<i64>, expected: u64, expected_time: Option<i64>) -> bool {
    if actual != expected { return false; }
    match (time, expected_time) {
        (None, None) => true,
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}
