use crate::answer_rules::{entries_answer, misses, posting, uneven, Needs, Operand, Posting};
use vstd::prelude::*;

verus! {

// LAW INDEX-ANSWER-1. A SQL row whose vector no router places is still in the index: a learned generation that has no entry
// for it leaves it to the flat generation, which has one for each row.
pub(crate) fn each_row_has_an_entry(operand: Operand, dimensions: usize)
{
    let flat = posting(operand, dimensions, true);
    let learned = posting(operand, dimensions, false);
    assert(!(flat is Flat));
    assert(learned is Flat ==> flat is Null || flat is Residual);
    assert(learned is Cell == flat is Cell);
}

// LAW INDEX-ANSWER-2. An index that answers alone answers alone too where less is asked of the rows.
pub(crate) fn less_is_answered_too(needs: Needs) -> (out: bool)
    ensures !uneven(needs) && !misses(needs) ==> out,
{
    entries_answer(Needs { units: false, foreign_origin: false, unheld_column: false, ..needs })
}

}
