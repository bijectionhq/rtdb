//! One journal row orders live admission, retries, terminal disposal,
//! withdrawal and settlement for a single fenced segment.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(not(verus_keep_ghost), serde(rename_all = "snake_case"))]
pub enum SegmentRetirementState<D> {
    /// Recovery found work with no prepared sender.
    Pending,
    /// Only this live admission can withdraw on a definite Needed refusal.
    First(u128),
    /// A competing live send may have taken effect.
    Shared,
    /// Fresh preparation is required before another live send.
    Withdrawn,
    /// A terminal operation can reconcile a key but confers no live authority.
    Terminal,
    /// The regional acknowledgement and recovery retirement are durable.
    Settled(D),
}

use SegmentRetirementState::*;

#[derive(Clone, Copy)]
pub(super) enum Live {
    Prepared(u128),
    Retry,
}

#[derive(Clone, Copy)]
pub(super) enum Edit<E, D> {
    Observe(E),
    Send(E, Live),
    End(E),
    Withdraw(u128),
    Settle(D),
}

impl<D: Copy> SegmentRetirementState<D> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self is First || self is Shared),
    ))]
    pub fn prepared(self) -> bool {
        matches!(self, First(_) | Shared)
    }

    /// Pending work stays in the retry window even when a live send is barred.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (!(self is Withdrawn) && !(self is Settled)),
    ))]
    pub fn pending(self) -> bool {
        matches!(self, Pending | First(_) | Shared | Terminal)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match self {
            Settled(until) => out == Some(until),
            _ => out is None,
        },
    ))]
    pub fn deadline(self) -> Option<D> {
        match self {
            Settled(until) => Some(until),
            _ => None,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn edit_phase<E, D>(
    before: SegmentRetirementState<D>, edit: Edit<E, D>,
) -> Option<SegmentRetirementState<D>> {
    match edit {
        Edit::Observe(_) => Some(before),
        Edit::Send(_, request) => match before {
            Pending | Withdrawn => match request {
                Live::Prepared(owner) => Some(First(owner)),
                Live::Retry => Some(before),
            },
            First(_) | Shared => Some(Shared),
            _ => Some(before),
        },
        Edit::End(_) => if before is Settled { Some(before) } else { Some(Terminal) },
        Edit::Withdraw(owner) => if before == First(owner) { Some(Withdrawn) } else { Some(before) },
        Edit::Settle(until) => match before {
            Withdrawn => None,
            Settled(_) => Some(before),
            _ => Some(Settled(until)),
        },
    }
}

pub(super) open spec fn next<E, D>(
    previous: Option<SegmentRetirementState<D>>, edit: Edit<E, D>,
) -> Option<SegmentRetirementState<D>> {
    match previous {
        Some(state) => edit_phase(state, edit),
        None => match edit {
            Edit::Observe(_) => Some(Pending),
            Edit::Send(_, Live::Prepared(owner)) => Some(First(owner)),
            Edit::End(_) => Some(Terminal),
            _ => None,
        },
    }
}

}

/// Retry authority must survive until this very edit. Never recreate it
/// from a caller's earlier observation or a terminal key operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == next(previous, edit),
))]
pub(super) fn transition<E: Copy, D: Copy>(
    previous: Option<SegmentRetirementState<D>>, edit: Edit<E, D>,
) -> Option<SegmentRetirementState<D>> {
    let before = match previous {
        Some(state) => state,
        None => match edit {
            Edit::Withdraw(_) | Edit::Settle(_) | Edit::Send(_, Live::Retry) => return None,
            _ => Pending,
        },
    };
    Some(match (before, edit) {
        (Settled(_), _) | (_, Edit::Observe(_)) => before,
        (_, Edit::End(_)) => Terminal,
        (Withdrawn, Edit::Settle(_)) => return None,
        (_, Edit::Settle(until)) => Settled(until),
        (First(held), Edit::Withdraw(owner)) if held == owner => Withdrawn,
        (_, Edit::Withdraw(_)) => before,
        (First(_) | Shared, Edit::Send(_, _)) => Shared,
        (Terminal, Edit::Send(_, _)) => Terminal,
        (_, Edit::Send(_, Live::Prepared(owner))) => First(owner),
        (_, Edit::Send(_, Live::Retry)) => before,
    })
}
