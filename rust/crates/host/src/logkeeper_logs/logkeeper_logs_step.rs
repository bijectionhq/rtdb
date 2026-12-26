//! What a node keeps of its log tier, and how it goes on in a pool feed.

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

/// Why the key home gave no page.
#[derive(Clone, Copy)]
pub(crate) enum KeyFault {
    Denied,
    Invalid,
    Corrupt,
    Diverged,
    Other,
}

/// What a caller of the log hears of it.
#[derive(Clone, Copy)]
pub(crate) enum KeyRefusal {
    Denied,
    InvalidBasis,
    Corrupted,
    Unreachable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn newest(held: Option<u64>, seen: u64) -> u64 {
    match held {
        Some(held) => if held >= seen { held } else { seen },
        None => seen,
    }
}
}

/// The sequence that a delivery vector holds of a source after `seen`: it never goes back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == newest(held, seen),
    out >= seen,
    held matches Some(held) ==> out >= held,
))]
pub(crate) fn later_sequence(held: Option<u64>, seen: u64) -> u64 {
    match held {
        Some(held) => if seen < held { held } else { seen },
        None => seen,
    }
}

/// Whether an owner gave anything at a cursor, so that its replay vector can be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sequence > 0))]
pub(crate) fn issued(sequence: u64) -> bool {
    sequence != 0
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

/// Whether a lookup takes a route: it is active and meets a selected interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (active && selected)))]
pub(crate) fn route_taken(active: bool, selected: bool) -> bool {
    if active { selected } else { false }
}

/// Whether the hull of two intervals has an end: each of them has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (left && right)))]
pub(crate) fn hull_ends(left: bool, right: bool) -> bool {
    left && right
}

/// Whether the range of a page goes on under the same owner. Otherwise its successors take over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (successors == 0)))]
pub(crate) fn range_continues(successors: usize) -> bool {
    successors == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Denied <==> fault is Denied,
    out is InvalidBasis <==> fault is Invalid,
    out is Corrupted <==> fault is Corrupt || fault is Diverged,
    out is Unreachable <==> fault is Other,
))]
pub(crate) fn key_refusal(fault: KeyFault) -> KeyRefusal {
    match fault {
        KeyFault::Denied => KeyRefusal::Denied,
        KeyFault::Invalid => KeyRefusal::InvalidBasis,
        KeyFault::Corrupt | KeyFault::Diverged => KeyRefusal::Corrupted,
        KeyFault::Other => KeyRefusal::Unreachable,
    }
}

/// The seconds between two passes of the served-log settler.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if failed { retry } else { idle }))]
pub(crate) fn settling_pause(failed: bool, idle: u64, retry: u64) -> u64 {
    if failed { retry } else { idle }
}

/// The name of an owner in a feed: the low half of its keeper's id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owner % 0x1_0000_0000_0000_0000))]
pub(crate) fn owner_name(owner: u128) -> u64 {
    (owner % 0x1_0000_0000_0000_0000) as u64
}
