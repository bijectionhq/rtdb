//! Which head a database handle answers from and what it says of a lost writer.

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

pub(crate) open spec fn finished(ended: bool, faulted: bool) -> bool {
    ended || faulted
}

pub(crate) open spec fn writes(epoch: Option<u64>) -> bool {
    epoch is Some
}

} // verus!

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

/// Both the writer and the lineage ledger can shorten the delivery window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        own is None ==> out == ledger,
        ledger is None ==> out == own,
        own matches Some(a) ==> (ledger matches Some(b) ==>
            out == Some(if a <= b { a } else { b })),
))]
pub(crate) fn delivery_deadline(own: Option<i64>, ledger: Option<i64>) -> Option<i64> {
    match (own, ledger) {
        (Some(a), Some(b)) => Some(if a < b { a } else { b }),
        (Some(a), None) => Some(a),
        (None, other) => other,
    }
}

#[cfg(test)]
#[test]
fn delivery_uses_the_first_known_deadline() {
    assert_eq!(delivery_deadline(None, None), None);
    assert_eq!(delivery_deadline(Some(3), None), Some(3));
    assert_eq!(delivery_deadline(None, Some(-2)), Some(-2));
    assert_eq!(delivery_deadline(Some(3), Some(-2)), Some(-2));
    assert_eq!(delivery_deadline(Some(-2), Some(3)), Some(-2));
    assert_eq!(delivery_deadline(Some(3), Some(3)), Some(3));
}
