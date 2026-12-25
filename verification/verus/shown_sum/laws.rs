// A live query and a fresh read show one answer for one set of rows, or the live query refuses. The state behind both
// depends on the rows and not on their order or their retractions (area `exact_sum`, laws 1 to 7).

use crate::production::{Exact, Shown, fresh_of, holds};
use vstd::prelude::*;

verus! {

// LAW: a live query shows null only where no row contributes. A fresh read also shows it for an integer sum that the
// answer's type does not hold.
pub(crate) proof fn a_live_null_has_no_row(sum: Exact)
    requires holds(sum), fresh_of(sum) == Shown::Null,
    ensures sum == Exact::Empty,
{
}

// LAW: two sums that a live query shows alike are one sum, so a delta that leaves the answer as it was hides no change.
pub(crate) proof fn one_answer_has_one_sum(left: Exact, right: Exact)
    requires holds(left), holds(right), fresh_of(left) == fresh_of(right),
    ensures left == right,
{
}

} // verus!
