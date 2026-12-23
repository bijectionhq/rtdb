// The recovery of a writer over any answers that its steps can get.
use crate::RecoveryCause;
use crate::machine::{SeatRecoveryMachine, SeatRecoveryStep, StandFlags, StepOutcome, asks, settles};
use vstd::prelude::*;

verus! {

/// The recovery asks for at most five steps. It goes on for a seated writer whose reservation or unknown append is open
/// only after an answer that settled it, and only from the head that the last answer read.
fn a_recovery_ends_and_goes_on_from_a_settled_head(
    cause: RecoveryCause, stand: Option<StandFlags>, answers: &Vec<StepOutcome>,
) {
    let (mut machine, mut step) = SeatRecoveryMachine::start(cause, stand);
    let mut at: usize = 0;
    let ghost owes = (stand matches Some(flags) && (flags.unknown_seen || cause is Reservation));
    let ghost mut settled = false;
    while at < answers.len() && matches!(step, SeatRecoveryStep::RecoverAppend | SeatRecoveryStep::CheckUnfenced
        | SeatRecoveryStep::RollSegment | SeatRecoveryStep::ReadFreshHead)
        invariant
            at <= answers.len(),
            machine.sound(),
            asks(step) ==> machine.left() > 0 && at + machine.left() <= 5,
            at <= 5,
            machine.needs_roll() == (cause is Reservation),
            machine.awaits_head() ==> !owes || settled,
            step is Proceed ==> !owes || settled,
            step matches SeatRecoveryStep::Proceed(head) ==> at > 0 && answers[at - 1] == StepOutcome::FreshHead(Some(head)),
        decreases answers.len() - at,
    {
        let ghost before = machine;
        step = machine.advance(answers[at]);
        proof { settled = settled || settles(answers[at as int], before.needs_roll()); }
        at = at + 1;
    }
    assert(step is Proceed ==> !owes || settled);
}

}
