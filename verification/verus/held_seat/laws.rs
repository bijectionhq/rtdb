use crate::held_step::{Asking, AskingNews};
use vstd::prelude::*;

verus! {

/// A request that released a stale seat is accepted only by a seat it entered and checked afterwards.
pub(crate) fn a_released_seat_never_answers(first: AskingNews, second: AskingNews)
{
    let next = Asking::Releasing.turn(first).turn(second);
    assert(!(next is Accepted));
}

/// An answer is final.
pub(crate) fn an_answer_is_final(news: AskingNews) -> (out: Asking)
    ensures out is Elsewhere,
{
    Asking::Checking.turn(AskingNews::Settled).turn(news)
}

} // verus!
