// What a refusal may claim about its attempts (RTDB `Core.PinSettlement`: the register frees a request's
// refusal-armed pins only on a definite NOT_APPLIED). The caller, `protocol::status::effect_for`, answers
// MAY_HAVE_APPLIED exactly when `may_have_applied` holds.
use crate::effect::{ends_session, feed_may_have_applied, may_have_applied, FeedPin};
use crate::table::{is_keyed_write, is_mutating, work, Verb};
use vstd::prelude::*;

verus! {

/// A keyed write refused before hand-off never claims that nothing applied: no receipt of its key was compared.
pub fn a_keyed_write_refused_before_handoff_may_have_applied(ended_submit: bool, mutating: bool, unknown: bool) {
    let effect = may_have_applied(ended_submit, true, mutating, false, unknown);
    assert(effect);
}

/// A Submit whose basis ended may have applied whether or not it reached the writer.
pub fn an_ended_submit_may_have_applied_at_every_boundary(keyed: bool, mutating: bool, after: bool, unknown: bool) {
    let effect = may_have_applied(true, keyed, mutating, after, unknown);
    assert(effect);
}

/// A refusal after hand-off whose reason leaves the backend's outcome unknown never claims that nothing applied.
pub fn an_unknown_outcome_after_handoff_may_have_applied(ended_submit: bool, keyed: bool) {
    let effect = may_have_applied(ended_submit, keyed, true, true, true);
    assert(effect);
}

/// A verb that neither mutates nor writes under a key always refuses definitely.
pub fn a_read_refusal_is_definite(after: bool, unknown: bool) {
    let effect = may_have_applied(false, false, false, after, unknown);
    assert(!effect);
}

/// After hand-off, a refusal whose reason is definite is NOT_APPLIED, keyed or not.
pub fn a_definite_reason_after_handoff_is_not_applied(keyed: bool, mutating: bool) {
    let effect = may_have_applied(false, keyed, mutating, true, false);
    assert(!effect);
}

/// A keyed write changes state, so its refusal after hand-off is judged by its reason.
pub fn a_keyed_write_is_a_change(verb: Verb) {
    let keyed = is_keyed_write(verb);
    let changes = is_mutating(verb);
    assert(keyed ==> changes);
}

/// Before hand-off, only the two publications and a Submit leave open whether an attempt applied.
pub fn before_handoff_only_a_keyed_write_is_open(verb: Verb, unknown: bool) {
    let effect = may_have_applied(false, is_keyed_write(verb), is_mutating(verb), false, unknown);
    assert(effect == (verb is Submit || verb is Publish || verb is PublishPages));
}

/// A verb that changes state never answers an unknown outcome as NOT_APPLIED.
pub fn a_lost_change_is_never_settled(verb: Verb)
    requires !(work(verb) is Reads),
{
    let effect = may_have_applied(false, is_keyed_write(verb), is_mutating(verb), true, true);
    assert(effect);
}

/// A submit session that goes on leaves behind no request that a retry can still apply.
pub fn a_session_goes_on_only_past_a_closed_request(unbound: bool, open: bool, retry_is_final: bool) {
    let ends = ends_session(unbound, open, retry_is_final);
    assert(!ends ==> !unbound && (open ==> retry_is_final));
}

/// A Submit whose outcome is lost ends its session, unless its reason says that no retry of it applies.
pub fn a_lost_submit_ends_its_session(unbound: bool) {
    let open = may_have_applied(false, is_keyed_write(Verb::Submit), is_mutating(Verb::Submit), true, true);
    let ends = ends_session(unbound, open, false);
    assert(ends);
}

/// A definite refusal under a live binding leaves the session open.
pub fn a_settled_refusal_keeps_the_session(retry_is_final: bool) {
    let ends = ends_session(false, false, retry_is_final);
    assert(!ends);
}

/// A feed never denies a pin that its writer granted.
pub fn a_held_pin_is_never_denied(unknown: bool) {
    let effect = feed_may_have_applied(FeedPin::Held, unknown);
    assert(effect);
}

/// An open of Changes that enrols a pin answers a refused enrolment as PinFeed does.
pub fn an_enrolment_answers_as_pin_feed(unknown: bool) {
    let feed = feed_may_have_applied(FeedPin::Asked, unknown);
    let pin_feed = may_have_applied(false, is_keyed_write(Verb::PinFeed), is_mutating(Verb::PinFeed), true, unknown);
    assert(feed == pin_feed);
}

/// An open that enrols no pin is a read.
pub fn a_feed_without_a_pin_is_a_read(unknown: bool) {
    let effect = feed_may_have_applied(FeedPin::Unasked, unknown);
    assert(!effect);
}

}
