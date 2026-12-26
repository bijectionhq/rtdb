//! Which head a database handle answers from, what it says of a lost writer and how it reports erase holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a seat's applied head comes from, once its writer was asked to confirm one.
pub(crate) enum SeatHead<H, E> {
    Confirmed(H),
    /// The seat writes nothing, so its log is replayed.
    Replayed,
    Refused(E),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: standing_holds = RTDB.Erase.StandingHolds.complete
pub(crate) open spec fn hold_scan_complete_spec(ledger: bool, wakes: Option<bool>) -> bool {
    ledger && wakes == Some(true)
}

// lean-link: standing_holds = RTDB.Erase.StandingHolds.more
pub(crate) open spec fn more_holds_spec(whole: bool, found: usize, limit: usize) -> bool {
    !whole || limit < found
}

pub(crate) open spec fn finished(ended: bool, faulted: bool) -> bool {
    ended || faulted
}

pub(crate) open spec fn writes(epoch: Option<u64>) -> bool {
    epoch is Some
}

} // verus!

/// An unavailable wake index is different from a complete index containing no wakes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == hold_scan_complete_spec(ledger, wakes)))]
pub(crate) fn hold_scan_complete(ledger: bool, wakes: Option<bool>) -> bool {
    match wakes {
        Some(whole) => whole && ledger,
        None => false,
    }
}

/// Count distinct holds before truncation. An exactly full answer can be complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == more_holds_spec(whole, found, limit)))]
pub(crate) fn more_holds(whole: bool, found: usize, limit: usize) -> bool {
    found > limit || !whole
}

/// Whether a followed replica applies nothing more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> finished(ended, faulted),
))]
pub(crate) fn follower_finished(ended: bool, faulted: bool) -> bool {
    ended || faulted
}

/// Only a seat without a writer replays its log. Any other refusal stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        reply matches Ok(head) ==> out == SeatHead::<H, E>::Confirmed(head),
        reply is Err && no_writer ==> out is Replayed,
        reply matches Err(error) ==> !no_writer ==> out == SeatHead::<H, E>::Refused(error),
))]
pub(crate) fn seat_head<H, E>(reply: Result<H, E>, no_writer: bool) -> SeatHead<H, E> {
    match reply {
        Ok(head) => SeatHead::Confirmed(head),
        Err(error) => if no_writer { SeatHead::Replayed } else { SeatHead::Refused(error) },
    }
}

/// The clock bounds of the followed replica come before those of this handle's own log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        followed is Some ==> out == followed,
        followed is None ==> out == own,
))]
pub(crate) fn governing<T>(followed: Option<T>, own: Option<T>) -> Option<T> {
    match followed {
        Some(bounds) => Some(bounds),
        None => own,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> writes(epoch),
))]
pub(crate) fn holds_writer(epoch: Option<u64>) -> bool {
    epoch.is_some()
}

/// What a reader hears of a failed confirmation: the refusal itself, or none where the writer is gone and the handle says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        no_writer ==> out is None,
        !no_writer ==> out == Some(error),
))]
pub(crate) fn kept_refusal<E>(error: E, no_writer: bool) -> Option<E> {
    if no_writer { None } else { Some(error) }
}

/// Keyed changes need a single receipt history with a known signing boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (placed || !signed),
))]
pub(crate) fn keyed_history(placed: bool, signed: bool) -> bool {
    signed && !placed
}
