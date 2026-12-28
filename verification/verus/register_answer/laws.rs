// What a caller hears of a mutation that was sent once or more often.
use crate::answer_step::*;
use crate::mutation_step::{Sent, after_send, settle_tagged_mutation};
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

/// REGISTER-ANSWER-4: a replacement with a distinct identity cannot mistake its predecessor for its own write.
/// A reused tag alone cannot establish that the predecessor still stands.
fn an_equal_tag_is_not_the_same_record(same_tag: bool, proposed: u128, previous: u128, held: u128) {
    let collision = same_write_id(proposed, previous);
    let same = same_record(same_tag, same_write_id(held, previous));
    let evidence = write_evidence(proposed, Some(held), Some((previous, same_tag)));
    assert(held != previous ==> !same && !(evidence is Predecessor));
    assert(!collision && same ==> evidence is Predecessor && !(evidence is Own));
    assert(evidence is Own <==> held == proposed);
    assert(evidence is Other <==> !same && held != proposed);
}

/// REGISTER-ANSWER-4: a tagged delete and a replacement recognize the same predecessor.
/// The delete keeps the complete reading even when the target has been superseded.
fn a_delete_retries_only_the_observed_write<S>(target: u128, proposed: u128, held: u128, same_tag: bool, record: S)
    requires proposed != target,
{
    let evidence = write_evidence(proposed, Some(held), Some((target, same_tag)));
    let present = settle_tagged_delete(target, Some((held, same_tag, record)));
    assert(present is Pending <==> evidence is Predecessor);
    assert(present is Superseded <==> held != target || !same_tag);
    assert(present matches DeleteStanding::Pending(saved) ==> saved == record);
    assert(present matches DeleteStanding::Superseded(saved) ==> saved == record);
    let absent = settle_tagged_delete::<S>(target, None);
    assert(absent is Absent);
}

/// REGISTER-ANSWER-5: send classification, exchange landing, envelope format checks, and non-nil
/// write identity checks agree with their specifications.
fn answer_helpers_preserve_doubt_and_identity(
    unknown_write: bool, err: u64, tag: Option<u64>, del_reply: DeleteReply,
    proof: Proof, shown: Option<u64>,
    found_fmt: u32, expected_fmt: u32, id: &[u8; 16],
) {
    let ans = unwritten_answer::<u64, u64>(unknown_write, err);
    let ans_kind = ans.send_kind();
    assert(ans_kind is Unknown <==> unknown_write);
    let cas_ans = cas_reply_answer::<u64, u64>(tag);
    let cas_kind = cas_ans.send_kind();
    assert(cas_kind is Committed <==> tag is Some);
    let del_ans = delete_reply_answer::<u64>(del_reply);
    let del_kind = del_ans.send_kind();
    assert(del_kind is Refused <==> del_reply is Conflict);
    let land = settled_landing(proof, shown);
    assert(land is Landed ==> proof is Landed && shown is Some);
    assert(land is NotLanded ==> proof is Lost);
    let decision = write_decision(proof, true, false);
    assert((decision == Some(true) && shown is Some) <==> land is Landed);
    assert(decision == Some(false) <==> land is NotLanded);
    assert(decision is None ==> land is Unknown);
    let fmt_ok = format_matches(found_fmt, expected_fmt);
    assert(fmt_ok <==> found_fmt == expected_fmt);
    let non_nil = is_non_nil_bytes(id);
    assert(non_nil <==> non_nil_bytes(id@));
}

/// REGISTER-ANSWER-6: a reading settles a write by identity. Only the record of the write itself shows that it landed. A
/// create is lost only to a record that nothing replaces or deletes. A write is sent again only while its predecessor stands
/// with the tag that was read, or while a name that is never deleted is still absent.
fn a_reading_settles_the_write_by_identity(
    replaceable: bool, deletable: bool, proposed: u128, observed: Option<u128>, predecessor: Option<(u128, bool)>,
) {
    let evidence = write_evidence(proposed, observed, predecessor);
    let present = !matches!(evidence, WriteEvidence::Absent);
    let own = matches!(evidence, WriteEvidence::Own);
    let stands = matches!(evidence, WriteEvidence::Predecessor);
    let settled = settle_tagged_mutation(predecessor.is_none(), replaceable, deletable, present, own, stands);
    assert(settled is Landed <==> observed == Some(proposed));
    assert(settled is Lost ==> predecessor is None && observed is Some && !replaceable && !deletable);
    assert(settled is Resend && observed is None ==> predecessor is None && !deletable);
    assert(settled is Resend && observed is Some ==> predecessor == Some((observed->0, true)));
}

/// REGISTER-ANSWER-7: a send without an answer leaves a doubt that no later send takes away, and a refusal decides the write
/// only where there is none.
fn a_refusal_decides_only_a_write_without_doubt(first: Sent, later: Sent) {
    let (doubt, _) = after_send(false, first);
    let (left, attempt) = after_send(doubt, later);
    assert(first is Unknown ==> left);
    assert(attempt is Refused ==> later is Refused && !(first is Unknown));
}

}
