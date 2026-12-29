//! What the rewritten tests answer beside the ones that they come from.

use crate::tests_beneath::Beneath;
use crate::truth::{chained, conjunction, connective, disjunction};
use vstd::prelude::*;

verus! {

/// TESTS-BENEATH-1. A row passes a list of equalities joined by OR just where it passes one of them, whatever the others
/// answer and wherever they fail. The mark of a list of constants is that OR, so the order and the grouping are free.
pub proof fn a_row_is_listed_where_one_equality_holds(equalities: Seq<Option<Option<bool>>>)
    ensures
        chained(false, equalities) == Some(Some(true))
            <==> exists|at: int| 0 <= at < equalities.len() && #[trigger] equalities[at] == Some(Some(true)),
    decreases equalities.len(),
{
    reveal(chained);
    if equalities.len() > 0 {
        let fewer = equalities.drop_last();
        a_row_is_listed_where_one_equality_holds(fewer);
        let last = equalities.len() - 1;
        assert(equalities.last() == equalities[last]);
        assert(chained(false, equalities) == connective(false, chained(false, fewer), equalities.last()));
        if exists|at: int| 0 <= at < fewer.len() && #[trigger] fewer[at] == Some(Some(true)) {
            let at = choose|at: int| 0 <= at < fewer.len() && #[trigger] fewer[at] == Some(Some(true));
            assert(equalities[at] == Some(Some(true)));
        }
        if exists|at: int| 0 <= at < equalities.len() && #[trigger] equalities[at] == Some(Some(true)) {
            let at = choose|at: int| 0 <= at < equalities.len() && #[trigger] equalities[at] == Some(Some(true));
            if at < last { assert(fewer[at] == Some(Some(true))); }
        }
    }
}

/// The cell that a scan shows: the backfill where it `stands` for the row's cell.
pub open spec fn shown(cell: Option<int>, stands: bool, backfill: int) -> Option<int> {
    if stands { Some(backfill) } else { cell }
}

pub open spec fn truth_beneath(form: Beneath, test: spec_fn(Option<int>) -> Option<bool>, cell: Option<int>, backfill: int) -> Option<bool> {
    let missing = conjunction(Some(cell is None), test(Some(backfill)));
    match form {
        Beneath::Missing => missing,
        Beneath::StoredOrMissing => disjunction(test(cell), missing),
    }
}

/// TESTS-BENEATH-2. A row whose shown cell passes the test passes the one beneath, so the scan leaves out no row of the
/// answer. A row that shows the backfill has no cell, and a comparison beside NULL is not true.
pub proof fn no_row_of_the_answer_is_left_out(
    form: Beneath, stores: bool, test: spec_fn(Option<int>) -> Option<bool>, cell: Option<int>, stands: bool, backfill: int,
)
    requires
        form == (if stores { Beneath::StoredOrMissing } else { Beneath::Missing }),
        !stores ==> cell is None,
        stands ==> cell is None,
        test(None) != Some(true),
        test(shown(cell, stands, backfill)) == Some(true),
    ensures truth_beneath(form, test, cell, backfill) == Some(true),
{
}

} // verus!
