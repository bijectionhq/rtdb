use super::ship_step::*;
use vstd::prelude::*;

verus! {

/// Readback and retirement agree on which observation permanently reserves a name.
fn observed_copy<T>(length: usize, tag: T, equal: bool)
    -> (out: (Result<bool, ReadbackFailure>, Retirement<T>))
    ensures
        length == 0 ==> out == (Err(ReadbackFailure::Erased), Retirement::Already),
        length > 0 ==> out.1 == Retirement::Replace(tag),
        out.0 == Ok(true) <==> length > 0 && equal,
        out.0 == Err(ReadbackFailure::Conflict) <==> length > 0 && !equal,
{
    let standing = stands(Some((!payload(length), equal)));
    (readback(standing), retirement(Some((length, tag))))
}

/// A later comparison loss and an ordinary refusal cannot clear an unanswered put.
fn unanswered_then_lost(prior: bool) -> (unknown: bool)
    ensures unknown,
{
    match retirement_reply_step(prior, RetirementReply::Ambiguous) {
        None => false,
        Some(first) => match retirement_reply_step(first, RetirementReply::Lost) {
            None => false,
            Some(next) => prior_unknown(next, false),
        },
    }
}

}
