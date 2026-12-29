// When a published prefix answers a fresh read without the writer (`rtdb_writer` `CommittedPrefix::answers`).
use crate::prefix_step::{Answers, Asked, after_masks, captured_through, doubted, in_flight};
use vstd::prelude::*;

verus! {

/// When the prefix answers now, every required position is in the captured head, with neither an
/// outstanding erase notice nor uncertainty on either stand.
pub(crate) fn a_captured_answer_is_clear(
    asked: Asked, head: u64, owed_notice: bool, fenced: bool, unknown: bool, now_fenced: bool, now_unknown: bool,
) {
    let captured = captured_through(head, owed_notice);
    let suspect = doubted(fenced, unknown, now_fenced, now_unknown);
    let answer = asked.answers();
    assert(captured == Some(asked.through) && asked.doubted == suspect && (answer is Now) ==> {
        &&& !owed_notice && !fenced && !unknown && !now_fenced && !now_unknown
        &&& asked.target <= head
    });
}

/// A read answered from the prefix sees every record up to its target, and so every erase of its cut.
pub(crate) fn an_answered_read_misses_no_record_and_no_erase(asked: Asked, record: u64)
    requires record <= asked.target,
{
    let answer = asked.answers();
    assert(answer is Now ==> record <= asked.through);
}

/// A replaced or uncertain seat or a withdrawn decision rules out both serving and waiting.
pub(crate) fn a_doubted_seat_answers_nothing(asked: Asked)
    requires !asked.leads || asked.doubted || !asked.live,
{
    let answer = asked.answers();
    assert(answer is Never);
}

/// A short prefix on a standing seat waits exactly while a newer decision is pending.
pub(crate) fn a_short_prefix_waits_for_a_newer_decision(asked: Asked, decided: u64, applied: u64)
    requires asked.stands(), asked.through < asked.target,
{
    let current = Asked { in_flight: in_flight(decided, applied), ..asked };
    let answer = current.answers();
    assert((answer is Later) <==> applied < decided);
}

/// After reading masks, the captured generation must still answer the target on a live seat.
pub(crate) fn release_rechecks_the_captured_generation(asked: Asked, same_generation: bool, closed: bool) {
    let answer = if same_generation { Some(asked.answers()) } else { None };
    let release = after_masks(answer, closed);
    assert(release <==> {
        &&& same_generation && !closed
        &&& asked.leads && !asked.doubted && asked.live
        &&& asked.target <= asked.through
    });
}

/// The answer to a cut stays while the prefix grows and the seat stands.
pub(crate) fn a_longer_prefix_still_answers(asked: Asked, longer: Asked)
    requires
        longer.stands(), asked.through <= longer.through,
        longer.target == asked.target,
{
    let (before, after) = (asked.answers(), longer.answers());
    assert(before is Now ==> after is Now);
}

}
