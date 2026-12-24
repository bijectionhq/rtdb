//! The small judgements of a tenure: why a writer still recovers, when a due roll starts, how far a reader follows the log,
//! and how far the fence of a move got.
//!
//! `verification/verus/seat_tenure` mounts this file.

#![allow(unexpected_cfgs)]

use super::occupancy::FenceSent;
use super::recovery_cause::RecoveryCause;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a writer rolls its segment in place.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum RollCause {
    /// The segment is at its lifetime or record count, or lost a member ([`super::SeatStatus::needs_reseal`]).
    Segment,
    /// The log must release bytes.
    Space,
    /// The root of the unpublished cut is too large to store, and a raise after the cut makes it smaller.
    Raise,
}

/// The cause of a recovery that `cause` asks for, where the writer recovers from `held` already. A reservation owed to the
/// head stays the cause until a recovery ends: only its roll settles it, and a later failure must not hide it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held == Some(RecoveryCause::Reservation) ==> out is Reservation,
        held != Some(RecoveryCause::Reservation) ==> out == cause,
))]
pub(crate) fn next_cause(held: Option<RecoveryCause>, cause: RecoveryCause) -> RecoveryCause {
    match held {
        Some(RecoveryCause::Reservation) => RecoveryCause::Reservation,
        _ => cause,
    }
}

/// Whether a due roll waits: only one the segment's age or the log's bytes call for, while a cut is unpublished, since the fresh
/// segment's boundary cut would supersede that cut and discard its upload. A liveness rule; safety never rests on it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forced ==> !out,
        !forced ==> out == cut_pending,
))]
pub(crate) fn roll_waits(cut_pending: bool, forced: bool) -> bool {
    cut_pending && !forced
}

/// Whether a roll for `cause` starts now. `due` says that the segment must be sealed, and `forced` that it must be whatever is
/// in flight. A roll for the segment starts only when it is due, and one that ends the unpublished cut never waits for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        cause is Segment && !due ==> !out,
        cause is Raise ==> out,
        (cause is Space || due) && (forced || !cut_pending) ==> out,
        cut_pending && !forced && !(cause is Raise) ==> !out,
))]
pub(crate) fn roll_starts(cause: RollCause, due: bool, cut_pending: bool, forced: bool) -> bool {
    match cause {
        RollCause::Segment => due && !roll_waits(cut_pending, forced),
        RollCause::Space => !roll_waits(cut_pending, forced),
        RollCause::Raise => true,
    }
}

/// Whether an opened reader at `head` reads its log on to `through`. One at a recorded cut only ever reads up to it. A prefix
/// with no segment has no log to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> seated && head != through,
        out && recorded ==> head < through,
        seated && head < through ==> out,
        seated && !recorded && head != through ==> out,
))]
pub(crate) fn reads_on(recorded: bool, seated: bool, head: u64, through: u64) -> bool {
    seated && (head < through || !recorded && head != through)
}

/// Whether a reader that stopped at `head` may answer. One opened at a recorded cut answers at exactly that cut, never below
/// it and never past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded ==> out == (head == through),
        !recorded ==> out,
))]
pub(crate) fn read_stands(recorded: bool, head: u64, through: u64) -> bool {
    !recorded || head == through
}

/// How far the fence of a move got. `confirmed` says that its end came back and follows the writer, and `seen` that the seat
/// marked a fence: it does so before one is sent. Without an answer a marked fence may still land.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        confirmed ==> out is Confirmed,
        !confirmed && seen ==> out is Unconfirmed,
        out is NotSent <==> !confirmed && !seen,
))]
pub(crate) fn fence_sent(confirmed: bool, seen: bool) -> FenceSent {
    if confirmed {
        FenceSent::Confirmed
    } else if seen {
        FenceSent::Unconfirmed
    } else {
        FenceSent::NotSent
    }
}
