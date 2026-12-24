// What a writer decides after a replay does not depend on where the replay began (`rtdb_log::signed_time::WitnessedTime`).
use crate::replayed::{floor, later, within};
use vstd::prelude::*;

verus! {

/// What the two readers of the seat's bound answer: the time of `WriterCore::reservation_now`, which ends lapsed turns, and
/// whether `Authority::prepare_inner` refuses an append because its `admit_before` has passed.
pub open spec fn answers(lower: Option<i64>, wall: i64, admit_before: i64) -> (i64, bool) {
    let known = match lower { Some(lower) => lower, None => i64::MIN };
    (if wall >= known { wall } else { known }, known >= admit_before)
}

/// No decision depends on what a replay may miss. At one position the head's bound `head` is the same for a replay from the
/// start of the log and for one from any root. Their newest facts `whole` and `cut` may differ, and neither is later than
/// `head`. Both writers go on from the same bound, so for every wall clock and every deadline they answer alike.
pub fn no_decision_depends_on_what_a_replay_may_miss(whole: Option<i64>, cut: Option<i64>, head: Option<i64>) -> (out: (Option<i64>, Option<i64>))
    requires
        within(whole, head),
        within(cut, head),
    ensures
        out.0 == head,
        out.0 == out.1,
        forall|wall: i64, admit_before: i64| #[trigger] answers(out.0, wall, admit_before) == answers(out.1, wall, admit_before),
{
    (floor(whole, head), floor(cut, head))
}

/// A writer that goes on after a replay forgets neither bound that the replay knew.
pub fn a_takeover_forgets_no_time(fact: Option<i64>, head: Option<i64>) -> (out: Option<i64>)
    ensures
        fact matches Some(fact) ==> (out matches Some(out) && out >= fact),
        head matches Some(head) ==> (out matches Some(out) && out >= head),
        out is None ==> fact is None && head is None,
{
    floor(fact, head)
}

}
