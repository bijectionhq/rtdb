// What a caller hears of a mutation that was sent once or more often.
use crate::answer_step::*;
use vstd::prelude::*;

verus! {

/// REGISTER-ANSWER-1: a caller hears that nothing was written only where no send was carried out. `before` says that an
/// earlier send was, and `now` that the last one was. Premises: a send that was carried out and answered ends the mutation, so
/// `before` leaves a doubt, and a store refuses or fails only what it did not do.
fn a_refusal_is_told_only_where_nothing_was_written(
    answer: Answer<u64, u64>, doubt: bool, Ghost(before): Ghost<bool>, Ghost(now): Ghost<bool>,
)
    requires before ==> doubt, answer is Refused || answer is Failed ==> !now,
{
    let out = told(answer, doubt);
    assert(out is NotDone || out is Failed ==> !before && !now);
}

/// REGISTER-ANSWER-2: once an answer was lost, no later refusal and no later error takes the doubt away. Only an answer that
/// says what stands does.
fn a_lost_answer_stays_unknown(first: Answer<u64, u64>, later: Answer<u64, u64>)
    requires first is Unanswered,
{
    let doubt = first.is_missing();
    let at_once = told(first, false);
    assert(at_once is Unknown);
    let after = told(later, doubt);
    assert(after is Done || after is Unknown);
    assert(after is Done ==> later is Done);
}

/// REGISTER-ANSWER-3: a write is told as applied only with the record that shows it, and as not applied only by the proof that
/// another write holds a record for good. A record that did not change yet proves neither.
fn a_reading_tells_no_more_than_it_shows(proof: Proof, shown: Option<u64>) {
    let out = proved(proof, shown);
    assert(out matches Standing::Applied(record) ==> shown == Some(record) && proof is Landed);
    assert(out is NotApplied ==> proof is Lost);
    assert(proof is Resend || proof is Superseded ==> !(out is Applied) && !(out is NotApplied));
}

/// REGISTER-ANSWER-4: a record with an earlier tag and another write is not the record that was read before.
fn an_equal_tag_is_not_the_same_record(same_tag: bool) {
    let same = same_record(same_tag, false);
    assert(!same);
}

}
