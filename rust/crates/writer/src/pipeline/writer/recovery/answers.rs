//! What the refusal of a log write that settles a seat leaves the recovery to do. `verification/verus/seat_recovery` mounts
//! this file.
//!
//! No refusal lets the writer go on: it tries again only while its seat still holds the capability to write.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::attempt_error::AttemptError;
use super::failure::AttemptFailureKind;
use super::machine::RollOutcome;

/// Only a definite segment refusal may be interpreted by its diagnostic.
/// A refusal behind a committed group is evidence of uncertainty even if it names a fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Ok(kind) => !(*error is SegmentLog)
            && (kind.may_hold() == !(*error).excludes())
            && (kind is Reserving <==> *error is Reserving)
            && (kind is MayHold <==> *error is MayHold)
            && (kind is Indefinite <==> *error is Unresolved)
            && (kind is Unsent <==> *error is BeforeAppend)
            && (kind is Absent <==> *error is Local),
        Err(reason) => *error == AttemptError::SegmentLog(*reason),
    },
))]
pub(super) fn attempt<A, S>(error: &AttemptError<A, S>) -> Result<AttemptFailureKind, &S> {
    match error {
        AttemptError::BeforeAppend(_) => Ok(AttemptFailureKind::Unsent),
        AttemptError::Local(_) => Ok(AttemptFailureKind::Absent),
        AttemptError::Unresolved(_) => Ok(AttemptFailureKind::Indefinite),
        AttemptError::MayHold(_) => Ok(AttemptFailureKind::MayHold),
        AttemptError::Reserving(_) => Ok(AttemptFailureKind::Reserving),
        AttemptError::SegmentLog(reason) => Err(reason),
    }
}

/// Why the log refused the write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refused {
    /// Another writer holds the head, or the segment is fenced.
    Taken,
    /// The head register keeps the head of a quarantined writer.
    Quarantined,
    /// The write may have landed.
    Unknown,
    Other,
}

/// Where the settled append ends.
#[derive(Clone, Copy)]
pub(super) enum Settled {
    /// On a fresh segment. `recorded` is the end that the seat keeps of the segment the recovery began on.
    Rolled { recorded: Option<u64>, end: u64 },
    /// On the segment the seat stands on now.
    Resumed { same_segment: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterAppend {
    /// The writer is withdrawn.
    Withdraw,
    /// The writer stays recovering, and a later recovery asks again.
    Fail,
}

/// Whether the settled end belongs to the segment that the recovery began on, and then whether the seat rolled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match settled {
        Settled::Rolled { recorded, end } => if recorded == Some(end) { Some(true) } else { None },
        Settled::Resumed { same_segment } => if same_segment { Some(false) } else { None },
    },
))]
pub(super) fn settled_here(settled: Settled) -> Option<bool> {
    match settled {
        Settled::Rolled { recorded: Some(recorded), end } => if recorded == end { Some(true) } else { None },
        Settled::Rolled { recorded: None, .. } => None,
        Settled::Resumed { same_segment } => if same_segment { Some(false) } else { None },
    }
}

/// A seat can give up its capability inside the call, whatever the refusal says. A writer without one never writes again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Fail == (holds && !(refused is Taken)),
))]
pub(super) fn after_append(refused: Refused, holds: bool) -> AfterAppend {
    if holds && !matches!(refused, Refused::Taken) { AfterAppend::Fail } else { AfterAppend::Withdraw }
}

/// `doubtful` says that the seat counts the roll as unknown, so the append path settles it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is UnknownWithUnknownSeen == (refused is Unknown && doubtful),
    out is LostHold <==> !holds && !(refused is Unknown && doubtful),
    out is FencedOrHeadMoved <==> holds && (refused is Taken || refused is Quarantined),
    out is OtherError <==> holds && (refused is Other || (refused is Unknown && !doubtful)),
    !(out is Rolled),
))]
pub(super) fn after_roll(refused: Refused, doubtful: bool, holds: bool) -> RollOutcome {
    match refused {
        Refused::Unknown if doubtful => RollOutcome::UnknownWithUnknownSeen,
        _ if !holds => RollOutcome::LostHold,
        Refused::Taken | Refused::Quarantined => RollOutcome::FencedOrHeadMoved,
        Refused::Unknown | Refused::Other => RollOutcome::OtherError,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [Refused; 4] = [Refused::Taken, Refused::Quarantined, Refused::Unknown, Refused::Other];

    #[test]
    fn a_seat_without_its_capability_asks_no_more() {
        for refused in ALL {
            assert_eq!(after_append(refused, false), AfterAppend::Withdraw);
            assert_eq!(after_roll(refused, false, false), RollOutcome::LostHold);
        }
        assert_eq!(after_append(Refused::Taken, true), AfterAppend::Withdraw);
        assert_eq!(after_append(Refused::Quarantined, true), AfterAppend::Fail);
    }

    #[test]
    fn a_doubtful_roll_is_settled_before_anything_is_told() {
        for holds in [false, true] {
            assert_eq!(after_roll(Refused::Unknown, true, holds), RollOutcome::UnknownWithUnknownSeen);
        }
        assert_eq!(after_roll(Refused::Unknown, false, true), RollOutcome::OtherError);
        assert_eq!(after_roll(Refused::Quarantined, true, true), RollOutcome::FencedOrHeadMoved);
    }

    #[test]
    fn a_settled_end_of_another_segment_settles_nothing() {
        assert_eq!(settled_here(Settled::Rolled { recorded: Some(7), end: 7 }), Some(true));
        assert_eq!(settled_here(Settled::Rolled { recorded: Some(6), end: 7 }), None);
        assert_eq!(settled_here(Settled::Rolled { recorded: None, end: 7 }), None);
        assert_eq!(settled_here(Settled::Resumed { same_segment: true }), Some(false));
        assert_eq!(settled_here(Settled::Resumed { same_segment: false }), None);
    }
}
