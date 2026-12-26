//! From where the records of a lost segment are given up, and what a refused seal says of the loss.
//!
//! `verification/verus/w20_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the refusal of the seal of a loss means for its caller.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SealRefusal {
    /// A quorum answered the fence.
    NothingLost,
    /// A keeper that the evidence names answered.
    Contradicted,
    /// It says nothing of the loss.
    Other,
}

/// Whether the head still stands at the version over which the loss is judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found == expected))]
pub(super) fn holds_version(found: u64, expected: u64) -> bool {
    found == expected
}

/// The position that the durable point has to reach: the base of the older segment where one was given up, or else that of the
/// hot one. A database without either starts at 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        older matches Some(base) ==> out == base,
        older is None && hot is Some ==> out == hot->Some_0,
        older is None && hot is None ==> out == 0,
))]
pub(super) fn frontier(older: Option<u64>, hot: Option<u64>) -> u64 {
    match (older, hot) {
        (Some(base), _) => base,
        (None, Some(base)) => base,
        (None, None) => 0,
    }
}

/// The first position that is given up above the `surviving` one, `None` where no position follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> surviving == u64::MAX,
        out matches Some(first) ==> first == surviving + 1,
))]
pub(super) fn first_given_up(surviving: u64) -> Option<u64> {
    if surviving < u64::MAX { Some(surviving + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NothingLost <==> not_lost,
        out is Contradicted <==> !not_lost && unproven,
))]
pub(super) fn seal_refusal(not_lost: bool, unproven: bool) -> SealRefusal {
    if not_lost {
        SealRefusal::NothingLost
    } else if unproven {
        SealRefusal::Contradicted
    } else {
        SealRefusal::Other
    }
}

/// Whether a birth root carries the terms of the birth record. `same` compares the two, and is `None` for a root without terms.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true)))]
pub(super) fn terms_stand(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}
