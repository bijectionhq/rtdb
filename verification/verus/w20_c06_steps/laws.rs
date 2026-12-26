//! Composition laws for the decisions used by the six production callers.

use crate::{admission_step, join_key_step, messages_step, register_step, submission_time_step};
use crate::submission_time_step::WriteStage;
use crate::reply_step::{erased_form, unrecorded_refusal, MAY_HAVE_APPLIED, NOT_APPLIED};
use vstd::prelude::*;

verus! {

/// Without a pending submission, even a current confirmation must be exactly at application.
fn no_tail_leaves_no_room_for_another_confirmation(epoch: u64, decided: u64, applied: u64, owner: u64, at: u64) {
    let positions = submission_time_step::frontier_positions(epoch, decided, applied, None, Some((owner, at)));
    assert(positions is Some <==> owner == epoch && at == applied && applied <= decided);
    assert(positions is Some ==> positions == Some((applied, applied)));
}

/// Retrying a decided write preserves both times until the replacement decision arrives.
fn retry_preserves_service_and_replaces_only_readiness(offered: u64, first: u64, ready: u64, again: u64, last: u64) {
    let serving = submission_time_step::dequeued(WriteStage::Queued(offered), first);
    let decided = submission_time_step::decided(serving, ready);
    let retry = submission_time_step::dequeued(decided, again);
    let previous = submission_time_step::ready_at(retry);
    assert(previous == Some(ready));
    let replaced = submission_time_step::decided(retry, last);
    let start = submission_time_step::serving_since(replaced);
    let current = submission_time_step::ready_at(replaced);
    let queued = submission_time_step::queued_at(replaced);
    assert(start == Some(first) && current == Some(last) && queued is None);
}

/// A write that is dequeued again and decided again keeps the start of its service, and has the time of the last decision.
proof fn service_starts_once<T>(offered: T, first: T, second: T, third: T, last: T)
    ensures ({
        let decided = submission_time_step::after_decision(
            submission_time_step::after_dequeue(WriteStage::Queued(offered), first), second);
        let again = submission_time_step::after_decision(submission_time_step::after_dequeue(decided, third), last);
        &&& submission_time_step::service_start(again) == Some(first)
        &&& submission_time_step::decision_time(again) == Some(last)
        &&& submission_time_step::queue_entry(again) is None
    }),
{
}

/// A write in the queue has nothing to send, whatever is decided about it.
proof fn a_queued_write_is_never_ready<T>(offered: T, now: T)
    ensures submission_time_step::decision_time(submission_time_step::after_decision(WriteStage::Queued(offered), now)) is None,
{
}

/// The deepest pipeline of a burst does not depend on the order of its sends.
proof fn the_peak_ignores_the_order_of_sends(peak: usize, one: usize, other: usize)
    ensures
        submission_time_step::higher(submission_time_step::higher(peak, one), other)
            == submission_time_step::higher(submission_time_step::higher(peak, other), one),
{
}

/// An instant that is left to be checked has no range beside it.
proof fn a_checked_instant_stands_alone<T>(instant: Option<T>, ranged: bool)
    ensures
        admission_step::instant_asks(instant, ranged) is Conflict <==> !admission_step::exclusive(instant is Some, ranged),
        admission_step::instant_asks(instant, ranged) is Unset <==> instant is None,
{
}

/// The later of two statements sets the clock, as if the former had not been there.
proof fn the_last_statement_sets_the_clock<T>(held: T, one: Option<T>, other: T)
    ensures admission_step::stated(Some(other), admission_step::stated(one, held)) == other,
{
}

/// No field takes back what an earlier one was charged.
proof fn a_charge_never_falls(held: usize, counts: bool, each: usize, span: usize)
    ensures messages_step::with_field(held as int, counts, each as int, span as int) >= held,
{
}

/// A string is charged for however short it is, and for all of its bytes unless the charge has reached its end.
proof fn every_string_is_charged(string: usize, span: usize)
    ensures
        messages_step::string_bytes(messages_step::entry(string as int), span as int) >= 64,
        messages_step::string_bytes(messages_step::entry(string as int), span as int) < usize::MAX
            ==> messages_step::string_bytes(messages_step::entry(string as int), span as int) == 4 * string + 64 + 2 * span,
{
}

/// The paths of a descriptor are not in the field that names an action.
proof fn holders_use_different_fields()
    ensures
        messages_step::holds_strings_in(messages_step::StringHolder::Action)
            != messages_step::holds_strings_in(messages_step::StringHolder::Descriptor),
{
}

/// Once a signed decision reaches the final gate, a caller asking for votes always needs those votes.
fn no_quorum_downgrade(replayed: bool, writer: bool, quorum: bool) {
    let standard = crate::reply_step::proof_suffices(false, quorum);
    let strict = crate::reply_step::proof_suffices(true, quorum);
    assert((replayed || writer || quorum) && strict <==> quorum);
    assert((replayed || writer || quorum) && standard <==> replayed || writer || quorum);
}

/// Even one half of an opening prevents treating a reply as an unsigned decision.
fn an_unsigned_answer_claims_nothing(
    position: u64, sealed: Option<u64>, frame: Option<u64>, commit: bool, timed: bool,
) {
    let form = erased_form(position, sealed, frame, commit, timed);
    assert(form is Unsigned ==> position > 0 && !commit && !timed && sealed is None && frame is None);
    assert(position == 0 || (sealed is Some) != (frame is Some) ==> form is Malformed);
}

/// Non-append in this exchange never denies an earlier attempt under the same key.
fn nothing_appended_is_no_denial(recorded: bool, reason: bool, effect: i32) {
    let answer = unrecorded_refusal(recorded, reason, effect, true);
    assert(!(answer is NotApplied));
    assert(answer is NothingAppended <==> !recorded && reason && effect == MAY_HAVE_APPLIED);
    assert(effect == NOT_APPLIED || recorded || !reason ==> answer is Malformed);
}

/// Stored declarations that each come after the one before stand in one order, and no two at one position.
proof fn declarations_stand_in_one_order(one: u64, middle: u64, last: u64)
    requires register_step::follows(one, middle), register_step::follows(middle, last),
    ensures register_step::follows(one, last), !register_step::follows(last, one), one != last,
{
}

/// The refusal of a stored group names a field that is absent.
proof fn a_refused_group_lacks_what_is_named(live: Option<u64>, key: Option<u64>, value: Option<u64>, index: Option<u64>)
    ensures
        register_step::totals_stated(live, key, value, index) is NoLiveKeys ==> live is None,
        register_step::totals_stated(live, key, value, index) is NoKeyBytes ==> key is None,
        register_step::totals_stated(live, key, value, index) is NoValueBytes ==> value is None,
        register_step::totals_stated(live, key, value, index) is NoIndexBytes ==> index is None,
{
}

/// A deferred error marks its own key, while compaction keeps the earliest error on the source row.
fn a_deferred_failure_stays_on_its_row(
    row: usize, first: Option<u32>, error: u32, local: bool, mask: &mut [bool], index: usize,
) {
    match join_key_step::key_failure(error, local) {
        join_key_step::KeyFailure::Abort(fatal) => assert(!local && fatal == error),
        join_key_step::KeyFailure::Defer(deferred) => {
            assert(local);
            let mut seen = first;
            join_key_step::record_failure(&mut seen, mask, index, deferred);
            assert(index < mask@.len() ==> mask@[index as int]);
            let pick = join_key_step::failed_row(row, seen);
            assert(pick == match first {
                None => Some(((0usize, row), error)),
                Some(earlier) => Some(((0usize, row), earlier)),
            });
        }
    }
}

/// No input column may alias either of two successive fresh keys.
fn a_key_column_is_new(left: Option<u32>, right: Option<u32>) {
    if let Some(first) = join_key_step::first_free_id(left, right) {
        assert(Some(first) != left && Some(first) != right);
        if let Some(second) = join_key_step::id_after(first) {
            assert(first < second);
            assert(Some(second) != left && Some(second) != right);
        }
    }
}

/// A type change may grow the charge but cannot release a still-live reservation.
fn a_resolved_layout_keeps_its_charge(a: usize, b: usize, left: usize, right: usize, held: usize) {
    if let Some(originals) = join_key_step::sum_of(a, b) {
        if let Some(bytes) = join_key_step::resolved_bytes(originals, left, right, held) {
            assert(bytes >= held);
            assert(bytes - held == (a + b + left + right) * 4);
        }
    }
}

}
