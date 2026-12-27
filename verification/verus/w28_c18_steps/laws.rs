//! Consequences of combining the production decisions.

use crate::{equivocation_step};
use vstd::prelude::*;

verus! {

/// LAW: a failed try is told by the next one that finds the budget spent, whatever paused between them.
proof fn a_spent_budget_tells_the_error_of_the_last_try<E, P>(error: E, before: Option<(E, P)>, pause: P)
    ensures
        equivocation_step::judgement(Some(Err(error)), before)
            == (equivocation_step::Judged::Failed { error, paused: equivocation_step::pause_of(before) }),
        equivocation_step::judgement(None, Some((error, pause)))
            == (equivocation_step::Judged::<E, P>::Spent { last: Some(error) }),
{
}

/// LAW: only an answer of the register ends the tries as recorded.
proof fn only_an_answer_records<E, P>(answer: Option<Result<(), E>>, before: Option<(E, P)>)
    ensures equivocation_step::judgement(answer, before) is Recorded <==> (answer is Some && answer->0 is Ok),
{
}

}
