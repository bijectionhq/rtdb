//! What a burst of the writer holds: its append authority, the group that is prepared beside the ones in flight, or the
//! failure that ends it. Verus area `burst_step` mounts this file.
//!
//! The states that must not exist cannot be written: nobody holds the authority while a preparation has it, and a burst that
//! stopped neither prepares nor sends. Every group that a change of state takes in is in the state it leaves or among the
//! unclaimed groups, so each of its writes is answered.

#![allow(unexpected_cfgs)]

use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::burst_step::{SendGate, may_send};

pub(super) enum BurstStage<A, P, W, E> {
    /// No authority acquired yet, or cleared after refresh failure or wall-ahead rewind.
    Idle,
    /// Owns the append authority locally with its current send gate.
    Ready { authority: A, gate: SendGate },
    /// Authority is lent to an off-actor preparation task while earlier batches are in flight.
    Preparing { preparing: P, gate: SendGate },
    /// A failure occurred before claim; no further preparation or sends start until `flight` drains.
    Stopped { waiters: Vec<W>, error: E },
}

#[cfg(verus_keep_ghost)]
verus! {

impl<A, P, W, E> BurstStage<A, P, W, E> {
    pub(super) open spec fn gate(self) -> Option<SendGate> {
        match self {
            Self::Ready { gate, .. } => Some(gate),
            Self::Preparing { gate, .. } => Some(gate),
            _ => None,
        }
    }

    /// An idle burst holds nothing, and the gate of a burst with nothing in flight is open.
    pub(super) open spec fn fits(self, in_flight: usize, unclaimed: usize) -> bool {
        &&& self is Idle ==> in_flight == 0 && unclaimed == 0
        &&& in_flight == 0 ==> (self.gate() matches Some(gate) ==> gate is Open)
    }

    pub(super) open spec fn sends(self, in_flight: usize, depth: usize, held: bool) -> bool {
        &&& self is Idle || self is Ready
        &&& self.gate() matches Some(gate) ==> gate is Open
        &&& depth == 0 || in_flight < depth
        &&& !held
    }

    /// The same state behind another gate.
    pub(super) open spec fn behind(self, to: SendGate) -> Self {
        match self {
            Self::Ready { authority, .. } => Self::Ready { authority, gate: to },
            Self::Preparing { preparing, .. } => Self::Preparing { preparing, gate: to },
            other => other,
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<A, P, W, E> BurstStage<A, P, W, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *old(self), *final(self) is Idle))]
    fn take(&mut self) -> Self {
        let mut left = Self::Idle;
        core::mem::swap(self, &mut left);
        left
    }

    /// Whether the burst may send its next group. `held` says that the newest group in flight lets nothing be sent behind it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.sends(in_flight, depth, held)))]
    pub(super) fn can_dispatch(&self, in_flight: usize, depth: usize, held: bool) -> bool {
        let gate = match self {
            Self::Idle => None,
            Self::Ready { gate, .. } => Some(*gate),
            Self::Preparing { .. } | Self::Stopped { .. } => return false,
        };
        may_send(gate, in_flight, depth, held)
    }

    /// Whether the burst takes in fresh writes. It does not after a failure, nor while a refusal waits for the groups before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self is Idle || (self.gate() matches Some(gate) && !(gate is Drain))),
    ))]
    pub(super) fn allows_intake(&self) -> bool {
        match self {
            Self::Idle => true,
            Self::Ready { gate, .. } | Self::Preparing { gate, .. } => !matches!(gate, SendGate::Drain),
            Self::Stopped { .. } => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Idle)))]
    pub(super) fn is_idle(&self) -> bool { matches!(self, Self::Idle) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Preparing)))]
    pub(super) fn is_preparing(&self) -> bool { matches!(self, Self::Preparing { .. }) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Stopped)))]
    pub(super) fn is_stopped(&self) -> bool { matches!(self, Self::Stopped { .. }) }

    /// Whether the state fits what is in flight and what waits to be claimed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.fits(in_flight, unclaimed)))]
    pub(super) fn agrees(&self, in_flight: usize, unclaimed: usize) -> bool {
        match self {
            Self::Idle => in_flight == 0 && unclaimed == 0,
            Self::Ready { gate, .. } | Self::Preparing { gate, .. } => in_flight > 0 || matches!(gate, SendGate::Open),
            Self::Stopped { .. } => true,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures *final(self) == (Self::Ready { authority, gate: SendGate::Open })))]
    pub(super) fn acquire(&mut self, authority: A) {
        *self = Self::Ready { authority, gate: SendGate::Open };
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures *final(self) == (Self::Stopped { waiters, error })))]
    pub(super) fn stop(&mut self, waiters: Vec<W>, error: E) {
        *self = Self::Stopped { waiters, error };
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        Self::Ready { authority, .. } => out matches Some(held) && *held == authority,
        _ => out is None,
    }))]
    pub(super) fn authority(&self) -> Option<&A> {
        match self {
            Self::Ready { authority, .. } => Some(authority),
            Self::Idle | Self::Preparing { .. } | Self::Stopped { .. } => None,
        }
    }

    /// Lends the authority to the preparation that `build` starts. `false` if the burst holds none, and nothing changes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires *old(self) matches Self::Ready { authority, .. } ==> call_requires(build, (authority,)),
        ensures
            out == (*old(self) is Ready),
            !out ==> *final(self) == *old(self),
            *old(self) matches Self::Ready { authority, gate } ==> (*final(self) matches Self::Preparing { preparing, gate: kept }
                && kept == gate && call_ensures(build, (authority,), preparing)),
    ))]
    pub(super) fn start_preparing<F: FnOnce(A) -> P>(&mut self, build: F) -> bool {
        match self.take() {
            Self::Ready { authority, gate } => {
                *self = Self::Preparing { preparing: build(authority), gate };
                true
            }
            other => {
                *self = other;
                false
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *old(self) {
        Self::Preparing { preparing, gate } => out == Some((preparing, gate)) && *final(self) is Idle,
        other => out is None && *final(self) == other,
    }))]
    pub(super) fn take_preparing(&mut self) -> Option<(P, SendGate)> {
        match self.take() {
            Self::Preparing { preparing, gate } => Some((preparing, gate)),
            other => {
                *self = other;
                None
            }
        }
    }

    /// Files what a preparation gave. Its group waits behind the unclaimed ones, or stops the burst with its writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures match outcome {
        Ok((authority, Ok(batch))) => {
            &&& *final(self) == (Self::Ready { authority, gate })
            &&& final(unclaimed)@ == old(unclaimed)@.push((waiters, batch))
        },
        Ok((_, Err(error))) => *final(self) == (Self::Stopped { waiters, error }) && final(unclaimed)@ == old(unclaimed)@,
        Err(error) => *final(self) == (Self::Stopped { waiters, error }) && final(unclaimed)@ == old(unclaimed)@,
    }))]
    pub(super) fn finish_preparing<B>(
        &mut self,
        gate: SendGate,
        waiters: Vec<W>,
        outcome: Result<(A, Result<B, E>), E>,
        unclaimed: &mut VecDeque<(Vec<W>, B)>,
    ) {
        match outcome {
            Ok((authority, Ok(batch))) => {
                unclaimed.push_back((waiters, batch));
                *self = Self::Ready { authority, gate };
            }
            Ok((_, Err(error))) => *self = Self::Stopped { waiters, error },
            Err(error) => *self = Self::Stopped { waiters, error },
        }
    }

    /// The seat had no place for this group. It is the next one that is sent, once a group in flight has landed.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(unclaimed)@ == seq![(waiters, batch)] + old(unclaimed)@,
        *final(self) == if behind_others { old(self).behind(SendGate::Busy) } else { *old(self) },
    ))]
    pub(super) fn on_send_busy<B>(
        &mut self, waiters: Vec<W>, batch: B, behind_others: bool, unclaimed: &mut VecDeque<(Vec<W>, B)>,
    ) {
        if behind_others { self.set_gate(SendGate::Busy); }
        unclaimed.push_front((waiters, batch));
    }

    /// The seat refused this group. It is tried again once the groups before it are settled. With none before it the refusal is
    /// its own, and stops the burst.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        behind_others ==> final(unclaimed)@ == seq![(waiters, batch)] + old(unclaimed)@
            && *final(self) == old(self).behind(SendGate::Drain),
        !behind_others ==> final(unclaimed)@ == old(unclaimed)@ && *final(self) == (Self::Stopped { waiters, error }),
    ))]
    pub(super) fn on_send_refused<B>(
        &mut self, waiters: Vec<W>, batch: B, error: E, behind_others: bool, unclaimed: &mut VecDeque<(Vec<W>, B)>,
    ) {
        if behind_others {
            self.set_gate(SendGate::Drain);
            unclaimed.push_front((waiters, batch));
        } else {
            *self = Self::Stopped { waiters, error };
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures *final(self) == old(self).behind(to)))]
    fn set_gate(&mut self, to: SendGate) {
        match self.take() {
            Self::Ready { authority, .. } => *self = Self::Ready { authority, gate: to },
            Self::Preparing { preparing, .. } => *self = Self::Preparing { preparing, gate: to },
            other => *self = other,
        }
    }

    /// A group landed, and `remaining` others are in flight.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        *final(self) == old(self).behind(
            if old(self).gate() == Some(SendGate::Drain) && remaining > 0 { SendGate::Drain } else { SendGate::Open }),
    ))]
    pub(super) fn on_landing(&mut self, remaining: usize) {
        let gate = match self {
            Self::Ready { gate, .. } => gate.after_landing(remaining),
            Self::Preparing { gate, .. } => gate.after_landing(remaining),
            Self::Idle | Self::Stopped { .. } => return,
        };
        self.set_gate(gate);
    }

    /// Nothing is in flight any more.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures *final(self) == old(self).behind(SendGate::Open)))]
    pub(super) fn reopen_gate(&mut self) { self.set_gate(SendGate::Open); }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures *final(self) is Idle))]
    pub(super) fn clear_to_idle(&mut self) { *self = Self::Idle; }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *old(self) {
        Self::Stopped { waiters, error } => out == Some((waiters, error)) && *final(self) is Idle,
        other => out is None && *final(self) == other,
    }))]
    pub(super) fn take_stopped(&mut self) -> Option<(Vec<W>, E)> {
        match self.take() {
            Self::Stopped { waiters, error } => Some((waiters, error)),
            other => {
                *self = other;
                None
            }
        }
    }

    /// Ends the burst, and gives the writes that it holds outside its queues.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires *old(self) matches Self::Preparing { preparing, .. } ==> call_requires(preparing_waiters, (preparing,)),
        ensures
            *final(self) is Idle,
            match *old(self) {
                Self::Preparing { preparing, .. } => call_ensures(preparing_waiters, (preparing,), out),
                Self::Stopped { waiters, .. } => out == waiters,
                _ => out@.len() == 0,
            },
    ))]
    pub(super) fn drain_pending_waiters<F: FnOnce(P) -> Vec<W>>(&mut self, preparing_waiters: F) -> Vec<W> {
        match self.take() {
            Self::Idle | Self::Ready { .. } => Vec::new(),
            Self::Preparing { preparing, .. } => preparing_waiters(preparing),
            Self::Stopped { waiters, .. } => waiters,
        }
    }
}
