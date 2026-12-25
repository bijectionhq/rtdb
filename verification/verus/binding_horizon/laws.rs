// What the caller of `is_within` relies on.
use crate::binding_horizon::*;
use vstd::prelude::*;

verus! {

/// A key that the writer admits at `sample` is bound by a process whose clock lies at most `skew` behind that sample.
pub(crate) fn an_admitted_key_can_be_bound(horizon: i64, sample: i64, wall: i64, longest: u64, skew: u64) -> (bound: bool)
    requires
        horizon - sample <= longest,
        sample - wall <= skew,
        longest + skew <= u64::MAX,
    ensures bound,
{
    is_within(horizon, wall, longest + skew)
}

/// A key that is bound will expire: its horizon passes at the latest `ahead` after the binding.
pub(crate) fn a_bound_key_expires(horizon: i64, wall: i64, later: i64, ahead: u64) -> (bound: bool)
    requires later - wall >= ahead,
    ensures bound ==> horizon <= later,
{
    is_within(horizon, wall, ahead)
}

}
