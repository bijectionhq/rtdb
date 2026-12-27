//! Boundary cases shared by the lifecycle desk, the unbound timer and disposal.

use crate::admission_w50_step::{admissible, alone};
use crate::disposal_w50_step::covered;
use crate::operations_w50_step::winner;
use crate::terminal_w50_step::{Action, HeadState, Observation, classify, selected};
use crate::unbound_run::Act;
use vstd::prelude::*;

verus! {

proof fn foreign_receipt_cannot_settle<T>(recorded: Option<T>)
    ensures winner(false, recorded) == None, !alone(None),
{
}

proof fn repeated_order_can_only_replay<T>(outcome: T)
    ensures winner(true, Some(outcome)) == Some(outcome), !alone(Some(true)),
{
}

proof fn terminal_scope_and_incident(same: bool, duration: u64, limit: u64, incident: Option<bool>)
    requires admissible(same, duration, limit), covered(incident),
    ensures same, duration <= limit, incident is Some ==> incident == Some(true),
{
}

proof fn inspection_preserves_the_head<R, N, V>(view: V, unbound: bool)
    ensures
        selected(Act::<R, N, V>::Head) == Action::Observe(Observation::Head),
        classify(true, unbound) == HeadState::Ended,
        selected(Act::<R, N, V>::Finish(view)) == Action::Finish(view),
{
}

proof fn published_is_never_unbound(ended: bool)
    ensures classify(ended, false) != HeadState::Unpublished,
{
}

}
