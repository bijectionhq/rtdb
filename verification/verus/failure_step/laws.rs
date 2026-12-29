//! What the step says of AND, OR, IN and BETWEEN beside their meaning in `rtdb_scalar::truth`.

use crate::failure_step::*;
use crate::truth::{chained, connective};
use vstd::prelude::*;

verus! {

/// What AND and OR read of an operand (`crate::truth::truth_read`): a value that is no truth value is a failure.
pub open spec fn truth_of(got: Got, held: bool) -> Option<Option<bool>> {
    match got {
        Got::Value { class: Class::Absent, .. } => Some(None),
        Got::Value { class: Class::Truth, .. } => Some(Some(held)),
        _ => None,
    }
}

/// FAILURE-STEP-1. An AND or an OR that the step passes has a truth value for the row, whichever truths its operands hold.
pub proof fn a_passed_connective_has_a_truth_value(conjunctive: bool, gots: Seq<Got>, held: Seq<bool>)
    requires
        !may_fail(Asks::Truths, gots),
        held.len() == gots.len(),
    ensures
        chained(conjunctive, Seq::new(gots.len(), |at: int| truth_of(gots[at], held[at]))) is Some,
    decreases gots.len(),
{
    reveal(chained);
    let operands = Seq::new(gots.len(), |at: int| truth_of(gots[at], held[at]));
    if gots.len() > 0 {
        let less = gots.drop_last();
        let fewer = held.drop_last();
        assert forall|at: int| 0 <= at < less.len() implies !refuses(Asks::Truths, #[trigger] less[at]) by {
            assert(less[at] == gots[at]);
        }
        a_passed_connective_has_a_truth_value(conjunctive, less, fewer);
        assert(Seq::new(less.len(), |at: int| truth_of(less[at], fewer[at])) =~= operands.drop_last());
        assert(!refuses(Asks::Truths, gots[gots.len() - 1]));
        assert(operands.last() is Some);
        assert(connective(conjunctive, chained(conjunctive, operands.drop_last()), operands.last()) is Some);
    }
}

} // verus!
