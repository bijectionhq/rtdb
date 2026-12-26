//! Composition of the production decisions across a writer turn and its observers.

use vstd::prelude::*;

verus! {

proof fn a_park_failure_follows_a_successful_act<T, E>(value: T, error: E)
    ensures
        writer::settled(Ok(value), Err(error)) == Err(writer::Failure::Park(error)),
        apply::partition::<T, E>(true, Err(error)) == Err(error),
{
}

proof fn the_act_failure_takes_precedence<T, E>(error: E, park: Result<bool, E>)
    ensures
        writer::settled::<T, E>(Err(error), park) == Err(writer::Failure::Act(error)),
        apply::partition::<T, E>(false, Err(error)) == Ok(Err(error)),
{
}

proof fn a_live_parked_database_needs_slots_and_a_wake()
    ensures
        birth::work(birth::state(true, false)) == birth::Work::SlotsAndStages,
        writer::selected(false, false) == writer::Seat::Wake,
{
}

proof fn an_ended_unheld_database_neither_arms_nor_wakes()
    ensures
        birth::work(birth::state(false, false)) == birth::Work::None,
        writer::selected(false, true) == writer::Seat::Ended,
        standing::standing::<u64>(standing::Service::Ended) == Some(None),
        standing::mark(false, true) == Some(false),
{
}

proof fn selecting_a_resume_keeps_the_suspension<F>(cut: F)
    ensures
        standing::standing(standing::Service::Suspending(cut))
            == standing::standing(standing::Service::Suspended(cut)),
        standing::standing(standing::Service::Resuming(cut)) == Some(Some(cut)),
{
}

proof fn only_a_failure_behind_the_write_needs_marking<T, E>(stands: bool, result: Result<T, E>)
    ensures
        (apply::partition(stands, result) is Err) <==> (stands && result is Err),
        apply::classified(if stands { apply::Write::Applied } else { apply::Write::Skipped }, result) is Ok
            <==> result is Ok,
{
}

proof fn a_successor_refusal_names_the_same_successor<S, R>(id: S, reason: R)
    ensures
        loss::code_for(loss::Wait::Unrooted(id)) == loss::Code::SuccessorUnrooted,
        loss::detail_for(loss::Wait::Unrooted(id), reason) == loss::Detail::Successor(id),
{
}

proof fn coverage_and_other_holds_are_distinct<S, R>(reason: R)
    ensures
        loss::code_for::<S>(loss::Wait::Uncertified) != loss::code_for::<S>(loss::Wait::Other),
        loss::detail_for::<S, R>(loss::Wait::Other, reason) == loss::Detail::Reason(reason),
{
}

proof fn a_register_never_reuses_a_version(current: u64, next: u64)
    requires witness::successor(Some(current)) == Some(next),
    ensures next > current, next > 0,
{
}

proof fn the_last_version_cannot_wrap()
    ensures witness::successor(Some(u64::MAX)) == None, witness::successor(None) == Some(1),
{
}

}
