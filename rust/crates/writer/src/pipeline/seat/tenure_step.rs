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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What the log said of the segment that a reader opens on, in a round after its head register was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EndHeard {
    /// The segment still takes the records of its database, and holds every one up to here.
    At(u64),
    /// Another segment took its place, by a roll of the same writer or by a successor.
    Replaced,
}

/// The position through which an opening reader reads its log, or `None` where it must not open. One at a recorded cut, or with
/// no segment (`seated`), reads through what its head recorded. Any other one reads through the end that a round named: where
/// the segment was replaced it does not know which records followed its root, and the root is no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded || !seated ==> out == Some(cut),
        !recorded && seated ==> (out matches Some(through) ==> heard == Some(EndHeard::At(through))),
        !recorded && seated ==> (heard matches Some(EndHeard::At(end)) ==> out == Some(end)),
))]
pub(crate) fn read_through(recorded: bool, seated: bool, cut: u64, heard: Option<EndHeard>) -> Option<u64> {
    if recorded || !seated {
        return Some(cut);
    }
    match heard {
        Some(EndHeard::At(end)) => Some(end),
        Some(EndHeard::Replaced) | None => None,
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
/// it and never past it. Any other one holds at least what it was to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded ==> out == (head == through),
        !recorded ==> out == (head >= through),
))]
pub(crate) fn read_stands(recorded: bool, head: u64, through: u64) -> bool {
    if recorded { head == through } else { head >= through }
}

/// How far the fence of a move got. `confirmed` says that its end came back and follows the writer, and `seen` that the seat
/// marked a fence: it does so before one is sent. Without an answer a marked fence may still land.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if confirmed { FenceSent::Confirmed } else if seen { FenceSent::Unconfirmed } else { FenceSent::NotSent },
))]
// lean-link: seat_machine = RTDB.System.SuccessorCut.fenceSent
pub(crate) fn fence_sent(confirmed: bool, seen: bool) -> FenceSent {
    if confirmed {
        FenceSent::Confirmed
    } else if seen {
        FenceSent::Unconfirmed
    } else {
        FenceSent::NotSent
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_reader_never_takes_its_root_for_the_end_of_a_replaced_segment() {
        assert_eq!(read_through(false, true, 3, Some(EndHeard::At(9))), Some(9));
        assert_eq!(read_through(false, true, 3, Some(EndHeard::Replaced)), None);
        assert_eq!(read_through(false, true, 3, None), None);
        assert_eq!(read_through(true, true, 3, None), Some(3));
        assert_eq!(read_through(false, false, 3, None), Some(3));
        assert!(!read_stands(false, 3, 9) && read_stands(false, 9, 9));
    }
}
