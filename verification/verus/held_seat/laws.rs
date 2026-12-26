use crate::held_step::{Asking, AskingAct, AskingNews};
use crate::residency_step::held_seat_serves;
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

pub(crate) fn a_park_must_finish_before_a_withdrawal_is_followed() {
    let news = AskingNews::unentered(true, true);
    assert(news == Some(AskingNews::Parking));
    if let Some(heard) = news {
        let parked = Asking::Entering.turn(heard);
        let next = parked.next_act();
        assert(next == Some(AskingAct::AwaitPark));
        let again = parked.turn(AskingNews::LookAgain).next_act();
        assert(again == Some(AskingAct::Enter));
    }
}

pub(crate) fn a_request_checks_the_observed_head_and_the_current_holding(
    serves: bool, occupied: bool, same: bool, epoch: bool,
) {
    let entered = Asking::Entering.turn(AskingNews::Entered);
    let check = entered.next_act();
    assert(check == Some(AskingAct::Check));
    let active = held_seat_serves(serves, occupied, same, epoch);
    let judged = entered.turn(AskingNews::checked_head(Some(active)));
    let next = judged.next_act();
    assert(judged is Accepted <==> serves && occupied && same && epoch);
    assert(next == Some(AskingAct::Release) <==> !(serves && occupied && same && epoch));
    let missing = entered.turn(AskingNews::checked_head(None)).next_act();
    assert(missing == Some(AskingAct::Release));
}

} // verus!
