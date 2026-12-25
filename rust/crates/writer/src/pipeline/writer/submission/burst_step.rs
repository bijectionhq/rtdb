//! When a burst may send a group, and what follows a group that failed. `verification/verus/burst_step` mounts this file.
//!
//! The groups in flight land oldest first, and each takes the positions after the one sent before it. So nothing behind a group
//! that failed was applied for its caller, and the groups are sent again only when no member of the log holds any of them.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::ending::WriteState;

/// A full seat can accept another claim after one landing. A refusal may reflect
/// a failed predecessor, so drain the entire suffix before trying that claim again.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: burst_step
pub(super) enum SendGate {
    Open,
    Busy,
    Drain,
}

/// How a group in flight ended, from the first one that failed on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: burst_step
pub(super) enum Ended {
    /// No member of the log holds any of it, and its sealed frames can be sent again.
    Absent,
    /// No member holds any of it. Its frames are sealed for a segment that takes no later append, so only a new decision can
    /// land on the next one.
    Spent,
    /// It landed, or a member may hold it. Only the writer's recovery settles it.
    MayHold,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a group goes out behind those in flight.
// lean-link: burst_step = RTDB.Writer.BurstStep.maySend
pub(super) open spec fn sends_next(gate: Option<SendGate>, in_flight: usize, depth: usize, held: bool) -> bool {
    &&& match gate {
        Some(SendGate::Busy) => false,
        Some(SendGate::Drain) => false,
        _ => true,
    }
    &&& depth == 0 || in_flight < depth
    &&& !held
}

// lean-link: burst_step = RTDB.Writer.BurstStep.holdsNone
pub(super) open spec fn none_held(ends: Seq<Ended>) -> bool {
    forall|i: int| 0 <= i < ends.len() ==> !((#[trigger] ends[i]) is MayHold)
}

// lean-link: burst_step = RTDB.Writer.BurstStep.everyAbsent
pub(super) open spec fn every_absent(ends: Seq<Ended>) -> bool {
    forall|i: int| 0 <= i < ends.len() ==> (#[trigger] ends[i]) is Absent
}

/// Whether a failed group and those behind it are sent again.
// lean-link: burst_step = RTDB.Writer.BurstStep.sendsAgain
pub(super) open spec fn goes_again(ends: Seq<Ended>, rewinds: bool, resent: bool, stopped: bool) -> bool {
    every_absent(ends) && (rewinds || (!resent && !stopped))
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SendGate {
    /// The gate once a group landed and `remaining` others are still in flight.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Drain <==> self is Drain && remaining > 0,
        out is Open <==> !(self is Drain && remaining > 0),
    ))]
    pub(super) fn after_landing(self, remaining: usize) -> Self {
        match self {
            Self::Drain if remaining > 0 => Self::Drain,
            Self::Open | Self::Busy | Self::Drain => Self::Open,
        }
    }
}

/// Whether the burst may send its next group. `gate` is absent before the burst holds an authority, `depth` is the most groups
/// in flight or zero for no bound, and `held` says that the newest group in flight lets nothing be sent behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sends_next(gate, in_flight, depth, held)))]
pub(super) fn may_send(gate: Option<SendGate>, in_flight: usize, depth: usize, held: bool) -> bool {
    let open = match gate {
        None | Some(SendGate::Open) => true,
        Some(SendGate::Busy | SendGate::Drain) => false,
    };
    open && (depth == 0 || in_flight < depth) && !held
}

/// How far the writes of a group that ended so came. Its effect is what they are told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is MaybeHeld <==> end is MayHold,
    out is NotSent <==> !(end is MayHold),
))]
pub(super) fn write_state(end: Ended) -> WriteState {
    match end {
        Ended::Absent | Ended::Spent => WriteState::NotSent,
        Ended::MayHold => WriteState::MaybeHeld,
    }
}

/// Whether no member of the log holds any of these groups.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == none_held(ends@)))]
pub(super) fn holds_none(ends: &[Ended]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ends@.len(),
            forall|i: int| 0 <= i < at ==> !((#[trigger] ends@[i]) is MayHold),
        decreases ends@.len() - at,
    ))]
    while at < ends.len() {
        if matches!(ends[at], Ended::MayHold) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ends@[at as int] is MayHold); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the failed group and every group behind it are sent again. Each of them must be absent. `rewinds` says that a keeper
/// refused the time of one, so the writes are decided afresh. Without that, the same frames go again, once in a burst
/// (`resent`), and not when a later preparation already failed (`stopped`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == goes_again(ends@, rewinds, resent, stopped)))]
pub(super) fn sends_again(ends: &[Ended], rewinds: bool, resent: bool, stopped: bool) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ends@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] ends@[i]) is Absent,
        decreases ends@.len() - at,
    ))]
    while at < ends.len() {
        if !matches!(ends[at], Ended::Absent) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!(ends@[at as int] is Absent)); }
            return false;
        }
        at += 1;
    }
    rewinds || (!resent && !stopped)
}

#[cfg(test)]
mod tests;
