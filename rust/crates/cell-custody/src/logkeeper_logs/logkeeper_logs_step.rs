//! What a node keeps of its log tier.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who keeps what a process serves from unended tails.
#[derive(Clone, Copy)]
pub(crate) enum ClaimPlan {
    /// Its own served log.
    Own,
    /// A node of its pool, which it asks.
    Pool,
    Refused,
}

/// Whether the tier ships its segments for recovery.
#[derive(Clone, Copy)]
pub(crate) enum RecoveryPlan {
    Off,
    Ship,
    Refused,
}

/// Append capacity belongs only to a member writing its own pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (own && member),
))]
pub(crate) fn append_capacity_step(own: bool, member: bool) -> bool {
    own && member
}

/// A pool member keeps its own claims, and any other process asks its pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Own <==> member && !asks_pool,
    out is Pool <==> !member && asks_pool,
))]
pub(crate) fn claim_plan(member: bool, asks_pool: bool) -> ClaimPlan {
    match (member, asks_pool) {
        (true, false) => ClaimPlan::Own,
        (false, true) => ClaimPlan::Pool,
        (true, true) | (false, false) => ClaimPlan::Refused,
    }
}

/// Recovery history needs the segments of standard keepers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Off <==> !history,
    out is Ship <==> history && standard,
))]
pub(crate) fn recovery_plan(history: bool, standard: bool) -> RecoveryPlan {
    if !history { RecoveryPlan::Off }
    else if standard { RecoveryPlan::Ship }
    else { RecoveryPlan::Refused }
}

/// The seconds between two passes of the served-log settler.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if failed { retry } else { idle }))]
pub(crate) fn settling_pause(failed: bool, idle: u64, retry: u64) -> u64 {
    if failed { retry } else { idle }
}
