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

/// What the log said of the segment that a reader opens on, in a round after its head register was read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum EndHeard {
    /// The segment still takes the records of its database, and holds every one up to here.
    At(u64),
    /// Another segment took its place, by a roll of the same writer or by a successor.
    Replaced,
}

/// How far a reader that opens has to read before it may answer. Only [`read_through`] makes one, so nobody else says where the
/// reading ends: neither the root that it opened from nor the start of its segment.
#[derive(Clone, Copy)]
pub(crate) struct ReadGoal {
    recorded: bool,
    seated: bool,
    through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl ReadGoal {
        /// The reader answers for the cut that its head recorded, and for nothing later.
        pub(crate) closed spec fn at_recorded(self) -> bool { self.recorded }
        /// There is a segment to read on.
        pub(crate) closed spec fn on_segment(self) -> bool { self.seated }
        /// The last position that the reader has to hold.
        pub(crate) closed spec fn end(self) -> u64 { self.through }
    }
}

/// How far an opening reader reads its log, or `None` where it must not open. One at a recorded cut, or with no segment (`seated`),
/// reads through what its head recorded. Any other one reads through the end that a round named: where the segment was replaced
/// it does not know which records followed its root, and the root is no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded || !seated ==> out is Some,
        heard matches Some(EndHeard::At(_)) ==> out is Some,
        out matches Some(goal) ==> {
            &&& goal.at_recorded() == recorded
            &&& goal.on_segment() == seated
            &&& recorded || !seated ==> goal.end() == cut
            &&& !recorded && seated ==> heard == Some(EndHeard::At(goal.end()))
        },
))]
pub(crate) fn read_through(recorded: bool, seated: bool, cut: u64, heard: Option<EndHeard>) -> Option<ReadGoal> {
    let through = if recorded || !seated {
        cut
    } else {
        match heard {
            Some(EndHeard::At(end)) => end,
            Some(EndHeard::Replaced) | None => return None,
        }
    };
    Some(ReadGoal { recorded, seated, through })
}

/// The position that a reader with this goal reads on to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == goal.end()))]
pub(crate) fn goal_end(goal: ReadGoal) -> u64 { goal.through }

/// Whether an opened reader at `head` reads its log on. One at a recorded cut only ever reads up to it. A prefix with no segment
/// has no log to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> goal.on_segment() && head != goal.end(),
        out && goal.at_recorded() ==> head < goal.end(),
        goal.on_segment() && head < goal.end() ==> out,
        goal.on_segment() && !goal.at_recorded() && head != goal.end() ==> out,
))]
pub(crate) fn reads_on(goal: ReadGoal, head: u64) -> bool {
    goal.seated && (head < goal.through || !goal.recorded && head != goal.through)
}

/// Whether a reader that stopped at `head` may answer. One opened at a recorded cut answers at exactly that cut, never below
/// it and never past it. Any other one holds at least what it was to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        goal.at_recorded() ==> out == (head == goal.end()),
        !goal.at_recorded() ==> out == (head >= goal.end()),
))]
pub(crate) fn read_stands(goal: ReadGoal, head: u64) -> bool {
    if goal.recorded { head == goal.through } else { head >= goal.through }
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_reader_never_takes_its_root_for_the_end_of_a_replaced_segment() {
        let through = |recorded, seated, heard| read_through(recorded, seated, 3, heard).map(goal_end);
        assert_eq!(through(false, true, Some(EndHeard::At(9))), Some(9), "not where its segment began");
        assert_eq!(through(false, true, Some(EndHeard::Replaced)), None);
        assert_eq!(through(false, true, None), None);
        assert_eq!(through(true, true, None), Some(3));
        assert_eq!(through(false, false, None), Some(3));
        let goal = read_through(false, true, 3, Some(EndHeard::At(9))).unwrap();
        assert!(reads_on(goal, 3) && !read_stands(goal, 3));
        assert!(!reads_on(goal, 9) && read_stands(goal, 9));
    }
}
