use vstd::prelude::*;

use crate::submitted_step::{refusal_answer, refusal_parts, told, Answer, Refusal, Told};

verus! {

/// A write that the log holds, or whose answer is gone, is never told as refused.
pub(crate) fn a_change_that_stands_is_never_told_as_refused(answer: Answer)
    requires answer is Applied || answer is AnswerErased || answer is ErasedLate,
{
    let out = told(answer);
    assert(!(out is RecordedRefusal) && !(out is Refusal));
}

/// A refusal is never told as a change, and only one that has a cut is told as recorded.
pub(crate) fn a_refusal_is_told_as_itself(answer: Answer)
    requires answer is RefusedAtCut || answer is Refused,
{
    let out = told(answer);
    assert(out is RecordedRefusal || out is Refusal);
    assert(out is RecordedRefusal <==> answer is RefusedAtCut);
}

/// The reply keeps the submitted details and selects exactly the original cut or the original exchange.
pub(crate) fn refusal_keeps_its_source<C, E, D>(cut: Option<C>, exchange: E, details: D) {
    let tag = refusal_answer(&cut);
    let verdict = told(tag);
    let parts = refusal_parts(verdict, cut, exchange, details);
    assert(parts == match cut {
        Some(at) => Some((Refusal::Recorded(at), details)),
        None => Some((Refusal::Unrecorded(exchange), details)),
    });
}

pub(crate) fn mismatched_source_is_never_released<C, E, D>(verdict: Told, cut: Option<C>, exchange: E, details: D) {
    let parts = refusal_parts(verdict, cut, exchange, details);
    assert(parts is Some <==> (verdict is RecordedRefusal && cut is Some) || (verdict is Refusal && cut is None));
}

}
