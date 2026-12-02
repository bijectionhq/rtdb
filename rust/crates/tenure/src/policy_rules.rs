#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Decision {
    Stay,
    Quiet,
    Direct { expect: Option<u64> },
    Release { retire: bool },
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn plan_from_inputs(active: bool, holding: bool, eligible: bool, displaced: bool,
        retiring: bool, expected: Option<u64>, custody: bool) -> Option<Result<(bool, Option<u64>), bool>> {
        if !active {
            None
        } else if holding {
            if retiring || displaced { Some(Err(retiring)) } else { None }
        } else if !eligible {
            None
        } else if custody || expected.is_some() {
            Some(Ok((false, expected)))
        } else {
            Some(Ok((true, None)))
        }
    }

    pub(crate) open spec fn encode(out: Decision) -> Option<Result<(bool, Option<u64>), bool>> {
        match out {
            Decision::Stay => None,
            Decision::Quiet => Some(Ok((true, None))),
            Decision::Direct { expect } => Some(Ok((false, expect))),
            Decision::Release { retire } => Some(Err(retire)),
        }
    }

    pub open spec fn clock_sample_accurate(
        requested: int, checked_at: int, expires: int, observed: int, attested_low: int, attested_high: int,
    ) -> bool {
        requested <= checked_at && checked_at < expires
            && attested_low <= observed && observed <= attested_high
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encode(out) == plan_from_inputs(active, holding, eligible, displaced, retiring, expected, custody),
))]
pub(crate) fn choose(
    active: bool,
    holding: bool,
    eligible: bool,
    displaced: bool,
    retiring: bool,
    expected: Option<u64>,
    custody: bool,
) -> Decision {
    if !active {
        Decision::Stay
    } else if holding {
        if retiring || displaced {
            Decision::Release { retire: retiring }
        } else {
            Decision::Stay
        }
    } else if !eligible {
        Decision::Stay
    } else if expected.is_some() || custody {
        Decision::Direct { expect: expected }
    } else {
        Decision::Quiet
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (control_reached && pgwire_reached),
))]
pub fn member_reachable(control_reached: bool, pgwire_reached: bool) -> bool {
    control_reached && pgwire_reached
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (predecessor < installed && installed == observed),
))]
pub fn handoff_observed(predecessor: u64, installed: u64, observed: u64) -> bool {
    predecessor < installed && installed == observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clock_sample_accurate(requested as int, checked_at as int, expires as int,
        observed as int, attested_low as int, attested_high as int),
))]
pub fn accurate_clock_sample(
    requested: i64,
    checked_at: i64,
    expires: i64,
    observed: i64,
    attested_low: i64,
    attested_high: i64,
) -> bool {
    requested <= checked_at
        && checked_at < expires
        && attested_low <= observed
        && observed <= attested_high
}
