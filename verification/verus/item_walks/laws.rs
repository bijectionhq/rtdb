//! What a caller holds whose step keeps a rule, and what a judge keeps of a list.

use crate::walks::*;
use vstd::prelude::*;

verus! {

/// The step keeps `rule` where it answers `out`.
#[verifier::prophetic]
pub open spec fn keeps<S, T, R, F: Fn(&mut S, T) -> R>(one: F, rule: spec_fn(S) -> bool, out: R) -> bool {
    forall|start: S, item: T, end: S| rule(start) && #[trigger] did(one, start, item, end, out) ==> rule(end)
}

/// ITEM-WALKS-1. A rule that holds at the start and that each step keeps holds at every place of the walk, so also at its end.
proof fn a_rule_that_each_step_keeps_holds_throughout<S, T, R, F: Fn(&mut S, T) -> R>(
    one: F, states: Seq<S>, items: Seq<T>, start: S, out: R, rule: spec_fn(S) -> bool, at: int,
)
    requires
        walked(one, states, items, start, out),
        rule(start),
        keeps::<S, T, R, F>(one, rule, out),
        0 <= at <= items.len(),
    ensures
        rule(states[at]),
    decreases at,
{
    if at > 0 {
        a_rule_that_each_step_keeps_holds_throughout(one, states, items, start, out, rule, at - 1);
        assert(passed(one, states, items, at - 1, out));
        assert(did(one, states[at - 1], items[at - 1], states[at], out));
    }
}

/// ITEM-WALKS-2. The list that a judge leaves holds just the rows that it kept.
proof fn a_list_holds_just_what_was_kept<K>(answers: Seq<Option<K>>, row: K)
    ensures
        kept(answers).contains(row) <==> answers.contains(Some(row)),
    decreases answers.len(),
{
    reveal(kept);
    if answers.len() > 0 {
        let before = answers.drop_last();
        a_list_holds_just_what_was_kept(before, row);
        assert(answers =~= before.push(answers.last()));
        vstd::seq_lib::lemma_seq_contains_after_push(before, answers.last(), Some(row));
        if answers.last() is Some {
            vstd::seq_lib::lemma_seq_contains_after_push(kept(before), answers.last()->0, row);
        }
    }
}

}
