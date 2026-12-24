//! What holds over many answers of one segment.

use crate::turn::{Answer, Mark, Standing, Told, extends_lease, in_doubt, leaves_nothing, mark, standing, told};
use vstd::prelude::*;

verus! {

/// Whether an answer takes a segment out of ordinary use.
spec fn speaks_against(answer: Answer) -> bool {
    answer is Fenced || answer is Equivocated || answer is EquivocatedInDoubt || answer is Unknown
}

/// The standing after any answers. One that is in doubt, or that shows another writer, keeps the seat from sending, whatever
/// came after it.
fn a_seat_sends_only_if_no_answer_spoke_against_it(answers: &Vec<Answer>) -> (out: Standing)
    ensures
        out is Open <==> forall|i: int| 0 <= i < answers@.len() ==> !speaks_against(#[trigger] answers@[i]),
{
    let mut fenced = false;
    let mut unknown = false;
    let mut i = 0;
    while i < answers.len()
        invariant
            i <= answers@.len(),
            !fenced && !unknown <==> forall|j: int| 0 <= j < i ==> !speaks_against(#[trigger] answers@[j]),
        decreases answers@.len() - i,
    {
        match mark(answers[i]) {
            Mark::Nothing => {}
            Mark::Fenced => { fenced = true; }
            Mark::Doubtful => { unknown = true; }
        }
        i += 1;
    }
    standing(fenced, false, unknown)
}

/// An append in doubt is told as unknown, is counted as owed, and extends no lease.
fn an_append_in_doubt_is_told_as_unknown(answer: Answer, verified: bool, cell_holds: bool, seen: Standing) -> (out: (Told, bool, bool))
    requires in_doubt(answer),
    ensures out.0 is Unknown, !out.1, !out.2,
{
    let heard = told(answer, verified, cell_holds);
    (heard, leaves_nothing(answer), extends_lease(heard, seen))
}

}
