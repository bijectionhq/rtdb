// The recovery of a writer over any answers that its steps can get.
use crate::attempt_error::AttemptError;
use crate::RecoveryCause;
use crate::{failure::AttemptFailureKind, outcome::{Retry, classify}};
use crate::answers::{AfterAppend, Refused, after_append, after_roll};
use crate::machine::{SeatRecoveryMachine, SeatRecoveryStep, StandFlags, StepOutcome, asks, settles};
use vstd::prelude::*;

verus! {

/// No diagnostic of a doubtful batch can recover a definite refusal after the uncertainty was recorded.
fn an_unresolved_attempt_is_never_reclassified<A, S>(error: AttemptError<A, S>) {
    let uncertain = error.unresolved();
    let answer = crate::answers::attempt(&uncertain);
    match answer {
        Ok(kind) => {
            let state = kind.write_state();
            assert(state is MaybeHeld);
        }
        Err(_) => assert(false),
    }
}

/// A batch that the log may hold is read as an unknown fate, whatever the error advises about a retry, so no client is told
/// a refusal or sends it again without its key. A batch that it cannot hold is told as not applied.
fn a_batch_the_log_may_hold_is_never_told_as_refused(kind: AttemptFailureKind, retry: Retry) {
    let effect = kind.write_state().effect();
    let fate = classify(effect, retry, false, false);
    assert(kind is Indefinite || kind is MayHold || kind is Reserving ==> fate is Unknown);
    assert(kind is Unsent || kind is Expired || kind is Absent ==> effect is NotApplied);
}

/// After a refused append or roll the recovery withdraws the writer, fails, or settles the roll first. It never reads the
/// head on the strength of a write that was refused, at whatever step it stands.
fn a_refused_write_never_reads_the_head(at: SeatRecoveryMachine, refused: Refused, doubtful: bool, holds: bool) {
    let mut appended = at;
    if let AfterAppend::Withdraw = after_append(refused, holds) {
        let step = appended.advance(StepOutcome::AppendFencedOrHeadMoved);
        assert(step is Withdraw || step is Unasked);
    }
    let mut rolled = at;
    let step = rolled.advance(StepOutcome::Roll(after_roll(refused, doubtful, holds)));
    assert(!(step is ReadFreshHead) && !(step is Proceed));
}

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
