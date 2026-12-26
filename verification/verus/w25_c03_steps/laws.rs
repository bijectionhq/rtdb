//! Composition of the decisions as their production callers chain them.

use crate::{decision, fold_step, text_erase_step, visit_step};
use vstd::prelude::*;

verus! {

/// A file admitted at birth and an archived run on or below the cut both belong to the parent.
fn files_and_runs_agree_on_the_parent(through: u64, birth: u64, cap: Option<u64>, edge: Option<u64>)
    requires through <= birth,
{
    let file = decision::Held::file(through, 0);
    let run = decision::Held::archived(through, Some(birth));
    assert(run == file);
    let file_waits = file.waits_for(cap, edge);
    let run_waits = run.waits_for(cap, edge);
    assert(file_waits == run_waits);
}

/// Every earlier archived coordinate needs the same birth edge as the inherited run.
fn what_the_parent_owns_has_no_gap(first: u64, last: u64, birth: u64, edge: u64)
    requires first <= last, last <= birth,
{
    let waits = decision::archive_waits(first, Some(birth), None, Some(edge));
    assert(waits);
}

fn the_archive_is_asked_only_where_it_decides(
    through: u64, birth: Option<u64>, cap: Option<u64>, edge: Option<u64>, blocked: bool,
) {
    let candidate = decision::archive_waits(through, birth, cap, edge);
    let ask = || -> (answer: bool) ensures answer == blocked { blocked };
    let delay = decision::defer_offload(through, birth, cap, edge, ask);
    assert(delay <==> candidate && !blocked);
}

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
    ensures text_erase_step::still_held_spec(true, partials),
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
