// What the attempts of one checkpoint keep (`rtdb_writer` `CutTask::checkpoint`).
use crate::cut_action::{CutEvent, CutPhase, cut_next};
use crate::cut_attempt::{CheckpointWork, CutIntake, checkpoint_intake, closes_intake, intake_of};
use crate::cut_slot::{CutStep, CutTask, cut_phase};
use vstd::prelude::*;

verus! {

/// A search whose next attempt would be refused runs with intake closed, so no write can make that attempt necessary.
proof fn the_last_search_runs_alone(attempt: usize, limit: usize, next: CheckpointWork)
    requires
        attempt < limit,
        attempt + 1 <= usize::MAX,
        intake_of((attempt + 1) as usize, limit, next) is None,
    ensures intake_of(attempt, limit, CheckpointWork::Retention) == Some(CutIntake::FinalRetention),
{
}

/// Every earlier attempt leaves intake open, so a checkpoint closes it for one search at most.
proof fn an_earlier_attempt_leaves_intake_open(attempt: usize, limit: usize, work: CheckpointWork)
    requires attempt + 1 < limit,
    ensures intake_of(attempt, limit, work) == Some(CutIntake::Concurrent),
{
}

/// A published root can always proceed to trim, even after the preparation budget runs out.
proof fn trim_is_never_refused(attempt: usize, limit: usize)
    ensures intake_of(attempt, limit, CheckpointWork::Trim) == Some(CutIntake::Concurrent),
{
}

fn only_trim_survives_exhaustion(attempt: usize, limit: usize, work: CheckpointWork)
    requires attempt >= limit,
{
    let intake = checkpoint_intake(attempt, limit, work);
    assert(intake is Some <==> work is Trim);
    if let Some(mode) = intake {
        let running = closes_intake(mode, false);
        let finished = closes_intake(mode, true);
        assert(!running && finished);
    }
}

fn only_a_checkpoint_can_hand_off<T>(prior: Option<CutPhase>, successor: T) {
    let (task, event) = CutStep::Handoff(successor).taken(prior);
    assert(task is Some <==> prior == Some(CutPhase::Checkpoint));
    assert(event is Handoff <==> task is Some);
    assert(event is Retire <==> task is None);
}

/// No cut begins in a slot that holds one, so no cut in flight is replaced.
fn a_cut_in_flight_is_never_replaced<E, F, C>(task: &CutTask<E, F, C>) {
    let next = cut_phase(Some(task)).next(CutEvent::Begin);
    assert(next is None);
}

/// A task goes on only by a step that the cut machine takes, and the slot is told as retired exactly where none does.
fn a_task_goes_on_only_where_the_machine_does<T>(step: CutStep<T>, prior: CutPhase) {
    let (task, event) = step.taken(Some(prior));
    assert(task is Some ==> cut_next(prior, event) is Some);
    assert(task is None <==> event is Retire);
}

}
