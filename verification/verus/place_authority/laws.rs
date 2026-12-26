use vstd::prelude::*;

use crate::authority_step::{attributed, change, describes, guard, lineage_swap, part_guards, reads_every_place, renews, submits, Guard, Held};
use crate::lapse_step::micros_until_lapse;
use crate::authority_step::{ReadScope, WorkRefusal, after_scope, read_scope, refusal_work};
use crate::authority_step::{submission_epochs, submit_actor, submit_failure};
use crate::renewal_step::{after_asking, retry_micros, AfterAsking};

verus! {

/// A new writer may answer for an earlier order but can never serve under stale authority.
pub fn submit_after_handoff<A>(earlier: u64, now: u64, basis: bool, actor: Option<A>)
    requires earlier != now,
{
    let (ordering, scope) = submission_epochs(Some(earlier), now, basis);
    assert(ordering == earlier && scope == Some(now) && scope != Some(ordering));
    let principal = submit_actor(true, actor);
    assert(principal is Ok ==> actor is Some && principal == Ok(actor));
}

pub fn no_definitive_refusal_without_lookup(late: bool) {
    let failure = submit_failure(late, true);
    assert(!(failure is Refusal));
    assert(late ==> failure is RecoverErase);
}

/// A pre-scan structural failure survives only a successful second scope check.
pub fn scope_takes_precedence<S, T, E>(at: S, captured: T, revoked: E) {
    let opening = read_scope::<S>(false, None);
    let page = read_scope(false, Some(at));
    assert(opening is Bound);
    assert(page == ReadScope::Captured(at));
    let result = after_scope(captured, Err(revoked));
    assert(result == Err::<T, E>(revoked));
}

/// Even an admitted basis and a report cannot authorize disclosure after a denial.
pub fn no_denied_work<B, W>(basis: B, work: W, unauthorized: bool) {
    let why = if unauthorized { WorkRefusal::Unauthorized } else { WorkRefusal::Protected };
    let report = refusal_work(Some(basis), Some(work), Some(why));
    assert(report is None);
}

/// Saturating the two durations can end a wait at the clock horizon, but can never reopen a spent wait.
pub fn retry_before_both_limits(waited: u128, patience: u128, unjudged: bool, error: u64) {
    let elapsed = retry_micros(waited);
    let limit = retry_micros(patience);
    let failure = after_asking(Err(error), unjudged, elapsed, limit);
    assert((failure is AskAgain) == (unjudged && waited < patience && (waited as int) < u64::MAX as int));
    assert(!(failure is AskAgain) ==> failure == AfterAsking::End(error));
    let success = after_asking(Ok::<(), u64>(()), false, elapsed, limit);
    assert(success is Release);
}

/// Without the writer epoch, no caller that some label hides a row from reads every place.
pub(crate) fn a_hidden_row_hides_every_place(held: Held)
    requires !held.every_row,
{
    let out = reads_every_place(false, held);
    assert(!out);
}

/// Without the writer epoch, a guard over every place needs Write, Span and a read of every place.
pub(crate) fn a_spanned_guard_needs_all_its_rights(at_epoch: bool, held: Held) {
    let out = guard(true, at_epoch, held);
    let reads = reads_every_place(false, held);
    assert(out is Spanned ==> !at_epoch && held.writes && held.spans && reads);
}

/// Only the right to span admits a guard over every place that names no epoch.
pub(crate) fn no_guard_over_every_place_passes_unnoticed(held: Held)
    requires !held.spans,
{
    let out = guard(true, false, held);
    assert(out is Refused);
}

/// A publication part never spans. Where a Submit needs the right to span, a part is refused.
pub(crate) fn a_part_never_spans(every: bool, at_epoch: bool, held: Held) {
    let submit = guard(every, at_epoch, held);
    let part = part_guards(every, at_epoch);
    assert(part == (submit is Plain));
}

/// The writer epoch alone describes no table.
pub(crate) fn an_epoch_alone_describes_nothing(at_epoch: bool, held: Held)
    requires !held.writes && !held.hands_off,
{
    let out = describes(at_epoch, held);
    assert(!out);
}

/// No call swaps a lineage under a verb that reads, or without Write over every label.
pub fn a_swap_needs_a_change_and_every_label(changes: bool, every_label: bool) {
    let swap = match change(changes) {
        Some(change) => lineage_swap(change, every_label),
        None => None,
    };
    assert(swap is Some == (changes && every_label));
}

/// Without Write, a submission that does more than erase is never decided.
pub fn only_an_erasure_goes_without_write(erases_only: bool) {
    let out = submits(false, erases_only);
    assert(out == erases_only);
}

/// A caller that waits as long as it is told finds the authority lapsed, and one that waits less finds it alive.
pub fn a_wait_ends_when_the_authority_lapses(at: i64, now: i64, later: i64)
    requires now <= later,
{
    let wait = micros_until_lapse(at, now);
    let left = micros_until_lapse(at, later);
    assert((left == 0) == (later - now >= wait));
}

/// No renewal lets a feed read every place that could not before, or under another epoch.
pub fn a_renewal_gains_nothing(same_epoch: bool, same_caller: bool, read_every: bool, reads_every: bool)
    requires reads_every && !read_every || !same_epoch || !same_caller,
{
    let out = renews(same_epoch, same_caller, read_every, reads_every);
    assert(!out);
}

/// No page leaves for a caller whose account does not hold, however long it has waited and whoever was silent.
pub fn no_page_leaves_without_the_right_of_now(error: u64, unjudged: bool, waited_us: u64, patience_us: u64) {
    let out = after_asking(Err::<(), u64>(error), unjudged, waited_us, patience_us);
    assert(!(out is Release));
}

/// A withdrawn account ends the answer at once, with the reason that the asking gave.
pub fn a_withdrawn_right_ends_at_once(error: u64, waited_us: u64, patience_us: u64) {
    let out = after_asking(Err::<(), u64>(error), false, waited_us, patience_us);
    assert(out == AfterAsking::<u64>::End(error));
}

/// A silent provider holds a page back no longer than its caller's patience.
pub fn a_silent_provider_is_waited_for_no_longer_than_patience(error: u64, waited_us: u64, patience_us: u64)
    requires waited_us >= patience_us,
{
    let out = after_asking(Err::<(), u64>(error), true, waited_us, patience_us);
    assert(out is End);
}

/// A client learns of a tag that cannot be recorded.
pub fn no_tag_is_dropped(grant: Option<u64>, tag: u64) {
    let out = attributed(grant, Some(tag));
    assert(match out {
        Ok(Some(held)) => held.1 == Some(tag),
        Ok(None) => false,
        Err(_) => grant is None,
    });
}

}
