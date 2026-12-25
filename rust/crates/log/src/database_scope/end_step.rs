//! When a head may give way: which route may write which head, what a park carries over, when an earlier wake counts as this
//! one, and how a restore that another caller left ends.
//!
//! `verification/verus/head_gives_way` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a head is replaced, as far as it bounds the head that comes after.
#[derive(Clone, Copy)]
pub(super) enum Act {
    Any,
    Wake,
    Move,
    Park,
    End,
}

#[derive(Clone, Copy)]
pub(super) enum After {
    Hot,
    Moved,
    Parked,
    Ended,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match act {
        Act::Any => true,
        Act::Wake => after is Hot,
        Act::Move => after is Moved,
        Act::Park => after is Parked,
        Act::End => after is Ended,
    },
))]
pub(super) fn admits(act: Act, after: After) -> bool {
    match (act, after) {
        (Act::Any, _) | (Act::Wake, After::Hot) | (Act::Move, After::Moved) | (Act::Park, After::Parked)
        | (Act::End, After::Ended) => true,
        (Act::Wake | Act::Move | Act::Park | Act::End, _) => false,
    }
}

/// How a park treats a head that moved.
pub(super) enum Park {
    Refused,
    /// The park carries a decision about the exact head that the caller read, so it never goes over another one.
    Exact,
    /// The park may be prepared again over a later annex.
    Follows,
}

/// `restoring` says that a restore parks its private head. Its versions were reserved before its record, so a refusal here
/// would leave a committed record hidden for ever.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refused <==> restoring && (standing matches Some(standing) && !standing),
        out is Exact <==> !restoring && standing is Some,
))]
pub(super) fn parks(standing: Option<bool>, restoring: bool) -> Park {
    match (standing, restoring) {
        (Some(false), true) => Park::Refused,
        (Some(_), false) => Park::Exact,
        (Some(true), true) | (None, _) => Park::Follows,
    }
}

/// Whether the head that stands is the one that this Resume wanted to install, by an earlier send. `landed` is Logkeeper's
/// judgment of the seal. Another epoch or pool is another writer's head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (epoch == installed && same_pool && landed)))]
pub(super) fn is_this_wake(epoch: u64, installed: u64, same_pool: bool, landed: bool) -> bool {
    epoch == installed && same_pool && landed
}

/// The private head of a restore that another caller left.
#[derive(Clone, Copy)]
pub(super) enum Working {
    /// It has an open segment. `decided` says that a stored receipt or a word already settled this very restore.
    Open { decided: bool },
    Parked,
    Ended,
}

pub(super) enum Standing {
    /// No writer was ever named, so nobody can be asked and nothing can be lost.
    Withdraw,
    Corrupt,
    /// Only the fence of its segment tells whether its record is committed.
    AskFence,
    Committed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Withdraw <==> unstarted,
        out is AskFence <==> !unstarted && working == (Working::Open { decided: false }),
        out is Corrupt <==> !unstarted && working is Ended,
))]
pub(super) fn standing(unstarted: bool, working: Working) -> Standing {
    if unstarted { return Standing::Withdraw; }
    match working {
        Working::Ended => Standing::Corrupt,
        Working::Open { decided: false } => Standing::AskFence,
        Working::Open { decided: true } | Working::Parked => Standing::Committed,
    }
}

/// Whether a head may only be written by the sender that puts its control into the same write. `scoped` says that heads carry
/// controls. A wake over a Hot head selects none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (scoped && !(after is Hot))))]
pub(super) fn needs_its_control(scoped: bool, after: After) -> bool {
    match after {
        After::Hot => false,
        After::Moved | After::Parked | After::Ended => scoped,
    }
}
