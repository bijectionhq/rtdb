//! When a burst may send a group, and what follows a group that failed. `verification/verus/burst_step` mounts this file.
//!
//! The groups in flight land oldest first, and each takes the positions after the one sent before it. So nothing behind a group
//! that failed was applied for its caller, and the groups are sent again only when no member of the log holds any of them.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::ending::WriteState;

/// A refusal can reflect a failed predecessor, so the groups in flight drain before the refused one is tried again.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: burst_step
pub(super) enum SendGate {
    Open,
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
    /// It landed, or a member may hold it. Only the writer's recovery settles it.
    MayHold,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a group goes out behind those in flight.
// lean-link: burst_step = RTDB.Writer.BurstStep.maySend
pub(super) open spec fn sends_next(gate: Option<SendGate>, in_flight: usize, depth: usize) -> bool {
    &&& match gate {
        Some(SendGate::Drain) => false,
        _ => true,
    }
    &&& depth == 0 || in_flight < depth
}

// lean-link: burst_step = RTDB.Writer.BurstStep.holdsNone
pub(super) open spec fn none_held(ends: Seq<Ended>) -> bool {
    forall|i: int| 0 <= i < ends.len() ==> !((#[trigger] ends[i]) is MayHold)
}

/// Whether a failed group and those behind it are sent again.
// lean-link: burst_step = RTDB.Writer.BurstStep.sendsAgain
pub(super) open spec fn goes_again(ends: Seq<Ended>, resent: bool, stopped: bool) -> bool {
    none_held(ends) && !resent && !stopped
}

// lean-link: burst_step = RTDB.Writer.BurstStep.retryAllowed
pub(super) open spec fn retry_allowed(ends: Seq<Ended>, rolled: bool, resent: bool, stopped: bool) -> bool {
    none_held(ends) && !stopped && (rolled || !resent)
}

// lean-link: burst_step = RTDB.Writer.BurstStep.windowOpen
pub(super) open spec fn window_open(batches: usize, bytes: u64, slots: usize, budget: u64) -> bool {
    batches < slots && bytes < budget
}

} // verus!

/// A group can cross the byte limit only if both counters were below their bounds before dispatch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == window_open(batches, bytes, slots, budget)))]
pub(super) fn has_room(batches: usize, bytes: u64, slots: usize, budget: u64) -> bool {
    bytes < budget && batches < slots
}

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
            Self::Open | Self::Drain => Self::Open,
        }
    }
}

/// Whether the burst may send its next group. `gate` is absent before the burst holds an authority, and `depth` is the most
/// groups in flight or zero for no bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sends_next(gate, in_flight, depth)))]
pub(super) fn may_send(gate: Option<SendGate>, in_flight: usize, depth: usize) -> bool {
    let open = match gate {
        None | Some(SendGate::Open) => true,
        Some(SendGate::Drain) => false,
    };
    open && (depth == 0 || in_flight < depth)
}

/// How far the writes of a group that ended so came. Its effect is what they are told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is MaybeHeld <==> end is MayHold,
    out is NotSent <==> !(end is MayHold),
))]
pub(super) fn write_state(end: Ended) -> WriteState {
    match end {
        Ended::Absent => WriteState::NotSent,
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

/// Whether the failed group and every group behind it are sent again. The same frames go again, once in a burst (`resent`), and not when a later preparation already failed (`stopped`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == goes_again(ends@, resent, stopped)))]
pub(super) fn sends_again(ends: &[Ended], resent: bool, stopped: bool) -> bool {
    holds_none(ends) && !resent && !stopped
}

/// Return the retry budget after a permitted resend. A roll preserves the previous
/// budget, even if an earlier definite refusal already spent it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if retry_allowed(ends@, rolled, resent, stopped) {
        Some(resent || !rolled)
    } else { None },
))]
pub(super) fn retry_step(ends: &[Ended], rolled: bool, resent: bool, stopped: bool) -> Option<bool> {
    if !sends_again(ends, resent && !rolled, stopped) { return None; }
    Some(if rolled { resent } else { true })
}

#[cfg(test)]
mod tests;
