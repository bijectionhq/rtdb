//! Composition of the decisions as their production callers chain them.

use crate::{fold_step, text_erase_step, visit_step};
use vstd::prelude::*;

verus! {

/// The cohort is asked exactly where its answer can change what the event is.
proof fn a_cohort_is_asked_only_where_it_decides(erase: bool)
    ensures
        visit_step::marked(erase, None) ==> forall|answer: Option<bool>| #[trigger] visit_step::marked(erase, answer),
        !visit_step::marked(erase, None) ==> visit_step::marked(erase, Some(true)) != visit_step::marked(erase, Some(false)),
{
}

/// An event that an erase covers is never dated, and one in front keeps the date that it was given.
proof fn a_covered_event_is_never_current(erase: bool, until: Option<i64>)
    ensures
        visit_step::told(erase, None).0 && visit_step::told(erase, None).2 is None,
        visit_step::told(erase, Some(until)) == (false, erase, until),
{
}

/// The walk over the arguments starts from a call without any, which has nothing left to learn.
proof fn a_call_without_arguments_is_known()
    ensures fold_step::all_known(true, Seq::empty()),
{
}

/// An argument that is not known keeps every longer list from being evaluated.
proof fn one_unknown_argument_keeps_the_call(before: Seq<bool>, after: Seq<bool>)
    ensures !fold_step::all_known(true, before.push(false) + after),
{
    let whole = before.push(false) + after;
    assert(whole[before.len() as int] == false);
}

/// Nothing is evaluated below a condition, whatever its operands are.
proof fn a_condition_keeps_every_node(operands: Seq<bool>)
    ensures !fold_step::all_known(false, operands),
{
}

/// A place that a checkpoint holds keeps its correction, whatever its partials say.
proof fn a_checkpoint_keeps_its_correction(partials: Option<bool>)
    ensures text_erase_step::held(true, partials),
{
}

/// One checkpoint without history keeps the erase from correcting any at its place.
proof fn one_lost_history_corrects_nothing(before: Seq<bool>, after: Seq<bool>)
    ensures
        text_erase_step::every_live(Seq::empty()),
        !text_erase_step::every_live(before.push(false) + after),
{
    let whole = before.push(false) + after;
    assert(whole[before.len() as int] == false);
}

}
