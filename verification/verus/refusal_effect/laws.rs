// What a refusal may claim about its attempts (RTDB `Core.PinSettlement`: the register frees a request's
// refusal-armed pins only on a definite NOT_APPLIED). The caller, `protocol::status::effect_for`, answers
// what `WriteState::effect` says of the state that `write_behind` gives.
use crate::class::{number, outcome_unknown, retry_is_final, told, unbinds, Class, Told};
use crate::effect::{behind_error, detail_leaves_key_open, ends_session, feed_write, write_behind, FeedPin};
use crate::effect::{order_settled, order_unappended, replay_knowledge, OrderKnowledge};
use crate::effect::{has_read_evidence, pin_needs_write, requested_pin};
use crate::table::{is_keyed_write, is_mutating, is_order, order_is_open, work, Verb};
use crate::outcome::OutcomeEffect;
use vstd::prelude::*;

verus! {

/// Neither a used key nor a spent fork id excludes a previous successful attempt.
pub(crate) fn a_replay_with_prior_use_cannot_settle_an_order(verb: Verb, spent: bool, used: bool, unknown: bool)
    requires work(verb) is ChangesByOrder,
{
    let known = replay_knowledge(spent);
    let settled = order_settled(known, false, used);
    let open = order_is_open(verb, settled);
    let effect = write_behind(false, open, is_keyed_write(verb), is_mutating(verb), true, unknown).effect();
    let local = order_unappended(known, matches!(effect, OutcomeEffect::MayHaveApplied));
    assert((effect is MayHaveApplied) == (spent || used || unknown));
    assert(!local);
}

/// A pre-order refusal may exclude this attempt only while the whole order stays open.
pub(crate) fn a_local_refusal_reports_only_its_own_attempt(verb: Verb, decided: bool, used: bool, unknown: bool)
    requires work(verb) is ChangesByOrder,
{
    let known = OrderKnowledge::ThisOne;
    let settled = order_settled(known, decided, used);
    let open = order_is_open(verb, settled);
    let effect = write_behind(false, open, is_keyed_write(verb), is_mutating(verb), true, unknown).effect();
    let local = order_unappended(known, matches!(effect, OutcomeEffect::MayHaveApplied));
    assert(local == (!decided || unknown));
    assert(local ==> effect is MayHaveApplied);
}

/// A keyed write refused before hand-off never claims that nothing applied: no receipt of its key was compared.
pub(crate) fn a_keyed_write_refused_before_handoff_may_have_applied(ended_submit: bool, mutating: bool, unknown: bool) {
    let effect = write_behind(ended_submit, false, true, mutating, false, unknown).effect();
    assert(effect is MayHaveApplied);
}

/// A Submit whose basis ended may have applied whether or not it reached the writer.
pub(crate) fn an_ended_submit_may_have_applied_at_every_boundary(keyed: bool, mutating: bool, after: bool, unknown: bool) {
    let effect = write_behind(true, false, keyed, mutating, after, unknown).effect();
    assert(effect is MayHaveApplied);
}

/// The refusal of a lifecycle order never claims that nothing applied, before and after hand-off, unless the order is settled.
pub(crate) fn an_order_that_is_not_settled_may_have_applied(verb: Verb, after: bool, unknown: bool)
    requires work(verb) is ChangesByOrder,
{
    let open = order_is_open(verb, false);
    let effect = write_behind(false, open, is_keyed_write(verb), is_mutating(verb), after, unknown).effect();
    assert(effect is MayHaveApplied);
}

/// A settled order is refused definitely, unless its reason leaves the outcome of this attempt unknown.
pub(crate) fn a_settled_order_is_not_applied(verb: Verb, unknown: bool)
    requires work(verb) is ChangesByOrder,
{
    let open = order_is_open(verb, true);
    let effect = write_behind(false, open, is_keyed_write(verb), is_mutating(verb), true, unknown).effect();
    assert((effect is NotApplied) == !unknown);
}

/// The orders of a client that end, move or bear a database are all of them orders. A new verb has to be put in the table.
pub(crate) fn every_order_over_a_database_is_one(verb: Verb)
    requires verb is Create || verb is Drop || verb is Fork || verb is DiscardFork || verb is Attach || verb is Restore
        || verb is SealTerminal || verb is Suspend || verb is Resume || verb is RetirePool || verb is CreateDatabase
        || verb is DeleteDatabase || verb is ForkDatabase || verb is RestoreDatabase || verb is SuspendDatabase
        || verb is ResumeDatabase,
{
    let open = order_is_open(verb, false);
    assert(open);
}

/// A refusal after hand-off whose reason leaves the backend's outcome unknown never claims that nothing applied.
pub(crate) fn an_unknown_outcome_after_handoff_may_have_applied(ended_submit: bool, keyed: bool) {
    let effect = write_behind(ended_submit, false, keyed, true, true, true).effect();
    assert(effect is MayHaveApplied);
}

/// An error that cannot exclude an earlier use of its key is never told as NOT_APPLIED, whatever the verb and the reason say.
pub(crate) fn an_error_with_unknown_prior_use_may_have_applied(open: bool) {
    let effect = behind_error(true, open).effect();
    assert(effect is MayHaveApplied);
}

/// The detail of a refused order and its effect agree: an open order never has a detail that says its key is unused.
pub(crate) fn an_open_order_says_so_in_its_detail(verb: Verb, prior_use_unknown: bool, after: bool, unknown: bool)
    requires work(verb) is ChangesByOrder,
{
    let by_verb = write_behind(false, order_is_open(verb, false), is_keyed_write(verb), is_mutating(verb), after, unknown).effect();
    let effect = behind_error(prior_use_unknown, matches!(by_verb, OutcomeEffect::MayHaveApplied)).effect();
    let detail = detail_leaves_key_open(is_order(verb), matches!(effect, OutcomeEffect::MayHaveApplied));
    assert(effect is MayHaveApplied);
    assert(detail);
}

/// A verb that neither mutates nor writes under a key always refuses definitely.
pub(crate) fn a_read_refusal_is_definite(after: bool, unknown: bool) {
    let effect = write_behind(false, false, false, false, after, unknown).effect();
    assert(effect is NotApplied);
}

/// After hand-off, a refusal whose reason is definite is NOT_APPLIED, keyed or not.
pub(crate) fn a_definite_reason_after_handoff_is_not_applied(keyed: bool, mutating: bool) {
    let effect = write_behind(false, false, keyed, mutating, true, false).effect();
    assert(effect is NotApplied);
}

/// A keyed write changes state, so its refusal after hand-off is judged by its reason.
pub(crate) fn a_keyed_write_is_a_change(verb: Verb) {
    let keyed = is_keyed_write(verb);
    let changes = is_mutating(verb);
    assert(keyed ==> changes);
}

/// Before hand-off, only a Submit and an order leave open whether an attempt applied.
pub(crate) fn before_handoff_only_a_keyed_write_or_an_order_is_open(verb: Verb, unknown: bool) {
    let open = order_is_open(verb, false);
    let effect = write_behind(false, open, is_keyed_write(verb), is_mutating(verb), false, unknown).effect();
    assert((effect is MayHaveApplied)
        == (verb is Submit || work(verb) is ChangesByOrder));
}

/// A verb that changes state never answers an unknown outcome as NOT_APPLIED.
pub(crate) fn a_lost_change_is_never_settled(verb: Verb)
    requires !(work(verb) is Reads),
{
    let effect = write_behind(false, false, is_keyed_write(verb), is_mutating(verb), true, true).effect();
    assert(effect is MayHaveApplied);
}

/// A submit session that goes on leaves behind no request that a retry can still apply.
pub(crate) fn a_session_goes_on_only_past_a_closed_request(unbound: bool, open: bool, retry_is_final: bool) {
    let ends = ends_session(unbound, open, retry_is_final);
    assert(!ends ==> !unbound && (open ==> retry_is_final));
}

/// A Submit whose outcome is lost ends its session, unless its reason says that no retry of it applies.
pub(crate) fn a_lost_submit_ends_its_session(unbound: bool) {
    let open = write_behind(false, false, is_keyed_write(Verb::Submit), is_mutating(Verb::Submit), true, true).effect();
    let ends = ends_session(unbound, matches!(open, OutcomeEffect::MayHaveApplied), false);
    assert(ends);
}

/// A definite refusal under a live binding leaves the session open.
pub(crate) fn a_settled_refusal_keeps_the_session(retry_is_final: bool) {
    let ends = ends_session(false, false, retry_is_final);
    assert(!ends);
}

/// A lost open on the writer path is unsettled exactly when admission demanded the pin right.
pub(crate) fn a_lost_open_preserves_the_pin_claim(cursor: Option<u64>) {
    let needs_write = pin_needs_write(false, cursor);
    let effect = feed_write(requested_pin(cursor), true).effect();
    assert(needs_write == (effect is MayHaveApplied));
    assert((cursor is None) == (effect is NotApplied));
}

/// Adding dependencies to a refusal cannot erase the evidence already owed.
pub(crate) fn refusal_evidence_is_monotone(covered: bool, before: usize, after: usize)
    requires before <= after,
{
    let owed = has_read_evidence(covered, before);
    let retained = has_read_evidence(covered, after);
    assert(owed ==> retained);
    assert(!retained ==> !covered && after == 0);
}

/// A feed never denies a pin that its writer granted.
pub(crate) fn a_held_pin_is_never_denied(unknown: bool) {
    let effect = feed_write(FeedPin::Held, unknown).effect();
    assert(effect is MayHaveApplied);
}

/// An open of Changes that enrols a pin answers a refused enrolment as PinFeed does.
pub(crate) fn an_enrolment_answers_as_pin_feed(unknown: bool) {
    let feed = feed_write(FeedPin::Asked, unknown).effect();
    let pin_feed = write_behind(false, false, is_keyed_write(Verb::PinFeed), is_mutating(Verb::PinFeed), true, unknown).effect();
    assert((feed is MayHaveApplied) == (pin_feed is MayHaveApplied));
}

/// An open that enrols no pin is a read.
pub(crate) fn a_feed_without_a_pin_is_a_read(unknown: bool) {
    let effect = feed_write(FeedPin::Unasked, unknown).effect();
    assert(effect is NotApplied);
}

/// A client may read these codes as "nothing happened, and the request is at fault". No class of an open outcome has one.
pub(crate) fn an_open_outcome_is_never_told_as_a_fault_of_the_request(class: Class) {
    let open = outcome_unknown(class);
    let code = told(class);
    assert(open ==> code is Unavailable || code is Cancelled || code is Internal || code is FailedPrecondition);
}

/// A transport sends a request again on Unavailable alone, so no reason that is final for its key is told so.
pub(crate) fn a_final_reason_does_not_invite_a_retry(class: Class) {
    let last = retry_is_final(class);
    let code = told(class);
    assert(last ==> !(code is Unavailable));
}

/// A client never reads a refusal as an answer, whose code is 0, nor as an unknown code, which is 2.
pub(crate) fn no_refusal_is_told_as_success(class: Class) {
    let code = number(told(class));
    assert(1 <= code && code <= 16 && code != 2);
}

/// Two codes never share a number.
pub(crate) fn a_number_names_one_code(a: Told, b: Told)
    requires a != b,
{
    let (x, y) = (number(a), number(b));
    assert(x != y);
}

/// The gRPC code alone cannot say whether the writer binding survived the fence.
pub(crate) fn a_fence_keeps_only_a_settled_named_session(named: bool, unresolved: bool) {
    let class = crate::class::fenced(named);
    let code = told(class);
    let detached = unbinds(class);
    let ends = ends_session(detached, unresolved, retry_is_final(class));
    assert(code is FailedPrecondition);
    assert(detached == crate::class::writer_fenced(named));
    assert(!ends <==> named && !unresolved);
}

/// A session ends with the writer that it is bound to, whatever became of the submit.
pub(crate) fn a_session_ends_with_its_writer(class: Class, open: bool)
    requires class is Lost || class is EpochOver || class is DatabaseLeft || class is NotTheWriter,
{
    let ends = ends_session(unbinds(class), open, retry_is_final(class));
    assert(ends);
}

/// Whatever the class, a session never goes on over a submit whose retry can still apply.
pub(crate) fn a_session_never_passes_an_open_submit(class: Class) {
    let unknown = outcome_unknown(class);
    let write = write_behind(false, false, is_keyed_write(Verb::Submit), is_mutating(Verb::Submit), true, unknown);
    let open = matches!(write.effect(), OutcomeEffect::MayHaveApplied);
    let last = retry_is_final(class);
    let ends = ends_session(unbinds(class), open, last);
    assert(!ends && unknown ==> last);
    assert(unbinds(class) ==> ends);
}

}
