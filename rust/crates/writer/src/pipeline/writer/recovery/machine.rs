//! The steps that settle a failed write on the seat before the writer reads its prefix again. `verification/verus/seat_recovery`
//! mounts this file.
//!
//! The writer goes on only from a head that it read after the last step that could change the log. A deadline reservation is
//! settled by a head write alone, so a recovery for one rolls the segment first. A fence or a lost hold ends the writer.
//!
//! The step asked for is the whole state of a recovery. The seat's phase owns the cause, and the seat's stand owns what is
//! known of its segment, so neither is kept here.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::RecoveryCause;

/// Pure snapshot of the seated log's stand flags read at the start of prefix recovery.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct StandFlags {
    pub(super) unknown_seen: bool,
    pub(super) fence_seen: bool,
    pub(super) reseal_forced: bool,
}

/// Outcome of rolling the writer's segment during seat recovery.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RollOutcome {
    Rolled,
    UnknownWithUnknownSeen,
    LostHold,
    FencedOrHeadMoved,
    OtherError,
}

/// What a step came to, given to [`SeatRecoveryStep::after`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StepOutcome {
    /// The unknown appends are settled, by a roll or on the segment the writer keeps.
    AppendRecovered { rolled: bool },
    AppendFencedOrHeadMoved,
    Unfenced { unfenced: bool, fence_seen: bool },
    Roll(RollOutcome),
    /// The position of the head read, or `None` when another writer holds it.
    FreshHead(Option<u64>),
}

/// What the recovery does next.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SeatRecoveryStep {
    /// `after_roll`: this recovery asked for a roll already, so it asks for no second one.
    RecoverAppend { after_roll: bool },
    CheckUnfenced,
    RollSegment,
    ReadFreshHead,
    Proceed(u64),
    Withdraw,
    FailUnreachable,
    FailRollError,
    /// No step asks for the outcome given. What the log holds is not known, so the writer does not go on.
    Unasked,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The head was written, or no reservation waits for that.
pub(super) open spec fn settles(outcome: StepOutcome, needs_roll: bool) -> bool {
    ||| outcome == StepOutcome::Roll(RollOutcome::Rolled)
    ||| outcome == StepOutcome::AppendRecovered { rolled: true }
    ||| outcome == StepOutcome::AppendRecovered { rolled: false } && !needs_roll
}

/// The recovery waits for the outcome of `step`.
pub(super) open spec fn asks(step: SeatRecoveryStep) -> bool {
    step is RecoverAppend || step is CheckUnfenced || step is RollSegment || step is ReadFreshHead
}

/// The most steps a recovery that stands at `step` can still ask for, this one included.
pub(super) open spec fn left(step: SeatRecoveryStep) -> nat {
    match step {
        SeatRecoveryStep::RecoverAppend { after_roll } => if after_roll { 2 } else { 5 },
        SeatRecoveryStep::CheckUnfenced => 4,
        SeatRecoveryStep::RollSegment => 3,
        SeatRecoveryStep::ReadFreshHead => 1,
        _ => 0,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SeatRecoveryStep {
    /// The first step of a recovery for `cause`. An append with no known outcome is settled before anything else, also
    /// behind a fence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is RecoverAppend <==> (stand matches Some(flags) && flags.unknown_seen),
        out is Withdraw <==> (stand matches Some(flags) && !flags.unknown_seen && flags.fence_seen),
        out is ReadFreshHead ==> (stand matches Some(flags) ==>
            !flags.unknown_seen && !flags.fence_seen && !(cause is Reservation) && !(cause is Other && flags.reseal_forced)),
        asks(out) || out is Withdraw,
    ))]
    pub(super) fn first(cause: RecoveryCause, stand: Option<StandFlags>) -> Self {
        match stand {
            None => Self::ReadFreshHead,
            Some(flags) => {
                let rolls_in_place = match cause {
                    RecoveryCause::Reservation => true,
                    RecoveryCause::Other => flags.reseal_forced,
                    RecoveryCause::Expired => false,
                };
                if flags.unknown_seen {
                    Self::RecoverAppend { after_roll: false }
                } else if flags.fence_seen {
                    Self::Withdraw
                } else if rolls_in_place {
                    Self::CheckUnfenced
                } else {
                    Self::ReadFreshHead
                }
            }
        }
    }

    /// The step after this one came to `outcome`, in a recovery for `cause`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Proceed <==> (self is ReadFreshHead && (outcome matches StepOutcome::FreshHead(Some(_)))),
        out matches SeatRecoveryStep::Proceed(head) ==> outcome == StepOutcome::FreshHead(Some(head)),
        out is ReadFreshHead ==> settles(outcome, cause is Reservation),
        out is RollSegment ==> outcome matches StepOutcome::Unfenced { unfenced: true, .. },
        outcome is AppendFencedOrHeadMoved ==> out is Withdraw || out is Unasked,
        asks(out) ==> left(out) < left(self),
    ))]
    pub(super) fn after(self, cause: RecoveryCause, outcome: StepOutcome) -> Self {
        match (self, outcome) {
            (Self::RecoverAppend { after_roll }, StepOutcome::AppendRecovered { rolled }) => {
                if rolled || !matches!(cause, RecoveryCause::Reservation) {
                    Self::ReadFreshHead
                } else if after_roll {
                    // The head was not written, so a reservation still stands on it or can land. The next recovery rolls again.
                    Self::FailUnreachable
                } else {
                    Self::CheckUnfenced
                }
            }
            (Self::RecoverAppend { .. }, StepOutcome::AppendFencedOrHeadMoved) => Self::Withdraw,
            (Self::CheckUnfenced, StepOutcome::Unfenced { unfenced, fence_seen }) => {
                if unfenced {
                    Self::RollSegment
                } else if fence_seen {
                    Self::Withdraw
                } else {
                    Self::FailUnreachable
                }
            }
            (Self::RollSegment, StepOutcome::Roll(roll)) => match roll {
                RollOutcome::Rolled => Self::ReadFreshHead,
                RollOutcome::UnknownWithUnknownSeen => Self::RecoverAppend { after_roll: true },
                RollOutcome::LostHold | RollOutcome::FencedOrHeadMoved => Self::Withdraw,
                RollOutcome::OtherError => Self::FailRollError,
            },
            (Self::ReadFreshHead, StepOutcome::FreshHead(read)) => match read {
                Some(head) => Self::Proceed(head),
                None => Self::Withdraw,
            },
            _ => Self::Unasked,
        }
    }
}

#[cfg(test)]
mod tests;
