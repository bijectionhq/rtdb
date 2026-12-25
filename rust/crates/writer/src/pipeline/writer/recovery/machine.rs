//! The steps that settle a failed write on the seat before the writer reads its prefix again. `verification/verus/seat_recovery`
//! mounts this file.
//!
//! The writer goes on only from a head that it read after the last step that could change the log. A deadline reservation is
//! settled by a head write alone, so a recovery for one rolls the segment first. A fence or a lost hold ends the writer.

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

/// What a step came to, given to [`SeatRecoveryMachine::advance`].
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
    RecoverAppend,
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

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum SeatRecoveryPhase {
    AwaitingRecoverAppend,
    AwaitingUnfenced,
    AwaitingRoll,
    AwaitingFreshHead,
    Done,
}

/// The recovery between two steps.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct SeatRecoveryMachine {
    cause: RecoveryCause,
    phase: SeatRecoveryPhase,
    /// This recovery asked for a roll already, so it asks for no second one.
    rolls: bool,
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

impl SeatRecoveryMachine {
    pub(super) closed spec fn awaits_head(self) -> bool { self.phase is AwaitingFreshHead }

    /// Only a write of the head settles what this recovery is for.
    pub(super) closed spec fn needs_roll(self) -> bool { self.cause is Reservation }

    pub(super) closed spec fn sound(self) -> bool { self.phase is AwaitingRoll ==> self.rolls }

    /// The most steps this recovery can still ask for.
    pub(super) closed spec fn left(self) -> nat {
        match self.phase {
            SeatRecoveryPhase::AwaitingRecoverAppend => if self.rolls { 2 } else { 5 },
            SeatRecoveryPhase::AwaitingUnfenced => 4,
            SeatRecoveryPhase::AwaitingRoll => 3,
            SeatRecoveryPhase::AwaitingFreshHead => 1,
            SeatRecoveryPhase::Done => 0,
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SeatRecoveryMachine {
    /// The recovery for `cause` and its first step. An append with no known outcome is settled before anything else, also
    /// behind a fence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0.sound(), out.0.left() <= 5,
        out.0.needs_roll() == (cause is Reservation),
        out.0.awaits_head() == (out.1 is ReadFreshHead),
        out.1 is RecoverAppend <==> (stand matches Some(flags) && flags.unknown_seen),
        out.1 is Withdraw <==> (stand matches Some(flags) && !flags.unknown_seen && flags.fence_seen),
        out.1 is ReadFreshHead ==> (stand matches Some(flags) ==>
            !flags.unknown_seen && !flags.fence_seen && !(cause is Reservation) && !(cause is Other && flags.reseal_forced)),
        asks(out.1) || out.1 is Withdraw,
        asks(out.1) ==> out.0.left() > 0,
    ))]
    pub(super) fn start(cause: RecoveryCause, stand: Option<StandFlags>) -> (Self, SeatRecoveryStep) {
        let (phase, step) = match stand {
            None => (SeatRecoveryPhase::AwaitingFreshHead, SeatRecoveryStep::ReadFreshHead),
            Some(flags) => {
                let rolls_in_place = match cause {
                    RecoveryCause::Reservation => true,
                    RecoveryCause::Other => flags.reseal_forced,
                    RecoveryCause::Expired => false,
                };
                if flags.unknown_seen {
                    (SeatRecoveryPhase::AwaitingRecoverAppend, SeatRecoveryStep::RecoverAppend)
                } else if flags.fence_seen {
                    (SeatRecoveryPhase::Done, SeatRecoveryStep::Withdraw)
                } else if rolls_in_place {
                    (SeatRecoveryPhase::AwaitingUnfenced, SeatRecoveryStep::CheckUnfenced)
                } else {
                    (SeatRecoveryPhase::AwaitingFreshHead, SeatRecoveryStep::ReadFreshHead)
                }
            }
        };
        (Self { cause, phase, rolls: false }, step)
    }

    /// The step after `outcome`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).needs_roll() == old(self).needs_roll(),
        out is Proceed <==> (old(self).awaits_head() && (outcome matches StepOutcome::FreshHead(Some(_)))),
        out matches SeatRecoveryStep::Proceed(head) ==> outcome == StepOutcome::FreshHead(Some(head)),
        final(self).awaits_head() == (out is ReadFreshHead),
        out is ReadFreshHead ==> settles(outcome, old(self).needs_roll()),
        out is RollSegment ==> outcome matches StepOutcome::Unfenced { unfenced: true, .. },
        outcome is AppendFencedOrHeadMoved ==> out is Withdraw || out is Unasked,
        old(self).sound() ==> final(self).sound() && (asks(out) ==> 0 < final(self).left() < old(self).left()),
    ))]
    pub(super) fn advance(&mut self, outcome: StepOutcome) -> SeatRecoveryStep {
        let (phase, step) = match (self.phase, outcome) {
            (SeatRecoveryPhase::AwaitingRecoverAppend, StepOutcome::AppendRecovered { rolled }) => {
                if rolled || !matches!(self.cause, RecoveryCause::Reservation) {
                    (SeatRecoveryPhase::AwaitingFreshHead, SeatRecoveryStep::ReadFreshHead)
                } else if self.rolls {
                    // The head was not written, so a reservation still stands on it or can land. The next recovery rolls again.
                    (SeatRecoveryPhase::Done, SeatRecoveryStep::FailUnreachable)
                } else {
                    (SeatRecoveryPhase::AwaitingUnfenced, SeatRecoveryStep::CheckUnfenced)
                }
            }
            (SeatRecoveryPhase::AwaitingRecoverAppend, StepOutcome::AppendFencedOrHeadMoved) => {
                (SeatRecoveryPhase::Done, SeatRecoveryStep::Withdraw)
            }
            (SeatRecoveryPhase::AwaitingUnfenced, StepOutcome::Unfenced { unfenced, fence_seen }) => {
                if unfenced {
                    (SeatRecoveryPhase::AwaitingRoll, SeatRecoveryStep::RollSegment)
                } else if fence_seen {
                    (SeatRecoveryPhase::Done, SeatRecoveryStep::Withdraw)
                } else {
                    (SeatRecoveryPhase::Done, SeatRecoveryStep::FailUnreachable)
                }
            }
            (SeatRecoveryPhase::AwaitingRoll, StepOutcome::Roll(roll)) => match roll {
                RollOutcome::Rolled => (SeatRecoveryPhase::AwaitingFreshHead, SeatRecoveryStep::ReadFreshHead),
                RollOutcome::UnknownWithUnknownSeen => {
                    (SeatRecoveryPhase::AwaitingRecoverAppend, SeatRecoveryStep::RecoverAppend)
                }
                RollOutcome::LostHold | RollOutcome::FencedOrHeadMoved => {
                    (SeatRecoveryPhase::Done, SeatRecoveryStep::Withdraw)
                }
                RollOutcome::OtherError => (SeatRecoveryPhase::Done, SeatRecoveryStep::FailRollError),
            },
            (SeatRecoveryPhase::AwaitingFreshHead, StepOutcome::FreshHead(read)) => match read {
                Some(head) => (SeatRecoveryPhase::Done, SeatRecoveryStep::Proceed(head)),
                None => (SeatRecoveryPhase::Done, SeatRecoveryStep::Withdraw),
            },
            _ => (SeatRecoveryPhase::Done, SeatRecoveryStep::Unasked),
        };
        self.rolls = self.rolls || matches!(step, SeatRecoveryStep::RollSegment);
        self.phase = phase;
        step
    }
}

#[cfg(test)]
mod tests;
