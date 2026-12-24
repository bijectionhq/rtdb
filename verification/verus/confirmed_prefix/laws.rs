// When a published prefix answers a fresh read without the writer (`rtdb_writer` `CommittedPrefix::answers`).
use crate::prefix_step::{Answers, Asked};
use vstd::prelude::*;

verus! {

/// A read answered from the prefix sees every record up to its target and every erase of its cut.
pub(crate) fn an_answered_read_misses_no_record_and_no_erase(asked: Asked, record: u64)
    requires record <= asked.target || record <= asked.last_masking,
{
    let answer = asked.answers();
    assert(answer is Now ==> record <= asked.through);
}

/// A seat that lost its segment, saw a fence or has an append without an answer serves no read and lets none wait.
pub(crate) fn a_doubted_seat_answers_nothing(asked: Asked)
    requires !asked.owns_segment || asked.doubted || !asked.live,
{
    let answer = asked.answers();
    assert(answer is Never);
}

/// The answer to a cut stays while the prefix grows and the seat stands.
pub(crate) fn a_longer_prefix_still_answers(asked: Asked, longer: Asked)
    requires
        longer.stands(), asked.through <= longer.through,
        longer.target == asked.target, longer.last_masking == asked.last_masking,
{
    let (before, after) = (asked.answers(), longer.answers());
    assert(before is Now ==> after is Now);
}

}
