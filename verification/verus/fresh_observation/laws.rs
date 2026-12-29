//! What an accepted observation shows of the request and of its own age.
use crate::observation::{Asked, Stale, answers};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

fn an_undated_answer_is_checked_for_its_challenge_first(request: &Asked, echoed: Option<&[u8]>)
{
    let asked = *request;
    let result = asked.judge(echoed, None);
    assert(result is Err);
    if let Err(reason) = &result {
        let refusal: Stale = *reason;
        assert((refusal is Unanswered) <==> (echoed is None));
        assert((refusal is OtherChallenge) <==> (echoed matches Some(bytes) && bytes@ != request.challenge@));
        assert((refusal is Undated) <==> (echoed matches Some(bytes) && bytes@ == request.challenge@));
    }
}

/// One answer counts for one challenge. A reader that draws a new one for each request never accepts an earlier answer.
pub proof fn an_answer_counts_for_one_challenge(
    first: Asked, second: Asked, echoed: Option<Seq<u8>>, first_time: Option<Timestamp>, second_time: Option<Timestamp>,
)
    requires
        answers(first, echoed, first_time),
        answers(second, echoed, second_time),
    ensures first.challenge@ == second.challenge@,
{
}

/// If neither clock is wrong by more than `error`, an accepted observation is truly no older than the limit and twice that
/// error. `observed` and `judged` are the true times of the two clock readings.
pub proof fn an_accepted_observation_is_truly_young(
    asked: Asked, echoed: Option<Seq<u8>>, stated: Timestamp, observed: int, judged: int, error: int,
)
    requires
        answers(asked, echoed, Some(stated)),
        observed - error <= stated.0 <= observed + error,
        judged - error <= asked.now.0 <= judged + error,
    ensures judged - observed <= asked.max_age_micros + 2 * error,
{
}

/// The answer to this request is accepted if it is truly young enough and the reader allows for the errors of both clocks.
pub proof fn a_young_answer_is_accepted(
    asked: Asked, stated: Timestamp, observed: int, judged: int, error: int,
)
    requires
        observed <= judged,
        observed - error <= stated.0 <= observed + error,
        judged - error <= asked.now.0 <= judged + error,
        judged - observed + 2 * error <= asked.max_age_micros,
        2 * error <= asked.max_ahead_micros,
    ensures answers(asked, Some(asked.challenge@), Some(stated)),
{
}

}
