//! Which pace of a domain is missing, and how a rate passes through a signed setting.
//!
//! `verification/verus/w29_c04_steps` mounts this file and `rust/crates/host-config` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A loop of the domain that must not run without a pause.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Pace {
    Collection,
    Jobs,
}

/// The first loop whose interval is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> !collection_zero && !jobs_zero,
        out == Some(Pace::Collection) <==> collection_zero,
        out == Some(Pace::Jobs) <==> !collection_zero && jobs_zero,
))]
pub(crate) fn unpaced(collection_zero: bool, jobs_zero: bool) -> Option<Pace> {
    if collection_zero {
        Some(Pace::Collection)
    } else if jobs_zero {
        Some(Pace::Jobs)
    } else {
        None
    }
}

/// The nearest signed setting that stands for `rate`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        rate <= i64::MAX ==> out == rate,
        rate > i64::MAX ==> out == i64::MAX,
))]
pub(crate) fn signed_rate(rate: u64) -> i64 {
    if rate <= i64::MAX as u64 { rate as i64 } else { i64::MAX }
}

/// The rate that a setting states, or none where the setting is negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        setting < 0 ==> out is None,
        setting >= 0 ==> out == Some(setting as u64),
))]
pub(crate) fn stated_rate(setting: i64) -> Option<u64> {
    if setting >= 0 { Some(setting as u64) } else { None }
}
