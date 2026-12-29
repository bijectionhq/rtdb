use vstd::prelude::*;

use crate::ingress_call_step as feed;
use crate::ingress_step::{destination, Destination, key_claim, handed_on, loss, needs_witness, KeyClaim, Loss};
use crate::pool_connections_step::{slot_action, Slot};
use crate::table::{is_mutating, is_repeatable, work, Verb};

use crate::pool_relay_step as relay;

verus! {

/// Only a known read rules out a write when the pool does not answer.
fn a_lost_reply_keeps_the_forwarded_effect(verb: Option<Verb>, expired: bool) {
    let changes = match verb {
        Some(v) => Some(is_mutating(v)),
        None => None,
    };
    let effect = handed_on(changes).effect();
    let reported = match loss(expired, effect, ()) {
        Loss::Deadline(value) => {
            assert(expired);
            value
        },
        Loss::Channel(value, _) => {
            assert(!expired);
            value
        },
    };
    assert(reported is NotApplied <==> (verb matches Some(v) && work(v) is Reads));
}

/// Only an unsent exchange under a retry key can claim that this attempt appended nothing.
fn a_retry_claim_tracks_dispatch(verb: Verb, sent: bool) {
    let claim = key_claim(is_repeatable(verb), sent);
    assert(claim is Unappended <==> !sent && (work(verb) is ChangesUnderKey || work(verb) is ChangesByOrder));
    assert(claim is Unkeyed <==> work(verb) is Reads || work(verb) is Changes);
}

/// The service prefix cannot shift the method boundary, even when it contains other slashes.
fn method_frame_round_trip(path: &[u8], start: usize)
    requires
        0 < start <= path@.len(),
        path@[start as int - 1] == 47,
        forall|i: int| start <= i < path@.len() ==> #[trigger] path@[i] != 47,
{
    match crate::ingress_step::method_start(path) {
        None => assert(false),
        Some(found) => {
            if found < start { assert(path@[start as int - 1] != 47); }
            if start < found { assert(path@[found as int - 1] != 47); }
            assert(found == start);
        },
    }
}

/// A failed command ends the forwarded feed with that command's error.
fn feed_failure_keeps_the_error(error: u64) -> (out: Result<(), u64>)
    ensures out == Err::<(), u64>(error),
{
    feed::feed_end::<u64, ()>(Ok(error))
}

/// A full cache shares the in-flight dial and its live connection, then demands eviction on closure.
fn closed_slots_cannot_reuse_a_handshake(key: u64, limit: usize) {
    let pending = slot_action(Some((key, None)), limit, limit);
    let live = slot_action(Some((key, Some(false))), limit, limit);
    let closed = slot_action(Some((key, Some(true))), limit, limit);
    assert(pending == Slot::Reuse(key) && live == pending);
    assert(closed is EvictOldest);
}

/// A bounded writer reply can keep its body only after checking a unique witness.
pub(crate) fn a_writer_body_requires_a_unique_witness(first: Option<u64>, extra: bool, terminal: bool) {
    let bounded = needs_witness(Verb::Query);
    let out = crate::ingress_step::answer(first, extra, bounded, terminal);
    assert(!(out is Plain));
    assert(out is StatusOnly ==> terminal && first is None);
    assert(extra ==> out is Refuse);
    assert(out is Check ==> first is Some && !extra);
}

/// The ingress never settles a lost call that can change state.
pub(crate) fn a_lost_change_is_never_settled(verb: Verb)
    requires !(work(verb) is Reads),
{
    let out = handed_on(Some(is_mutating(verb))).effect();
    assert(out is MayHaveApplied);
}

/// The ingress does not know what a path without a verb does.
pub(crate) fn an_unknown_path_is_never_settled() {
    let out = handed_on(None).effect();
    assert(out is MayHaveApplied);
}

/// A keyed write and an order stay unsettled, and once one is sent the ingress does not claim that nothing was appended.
pub(crate) fn a_keyed_write_is_never_settled(verb: Verb, sent: bool)
    requires work(verb) is ChangesUnderKey || work(verb) is ChangesByOrder,
{
    let out = key_claim(is_repeatable(verb), sent);
    assert(!(out is Unkeyed));
    assert(sent ==> out is Unsettled);
}

/// A named request cannot use cell entry, even on the capabilities path.
fn database_calls_keep_their_identity(id: u64, name: u64, capabilities: bool) {
    let by_id = destination::<u64, u64>(false, capabilities, Some(id), None);
    let by_name = destination::<u64, u64>(false, capabilities, None, Some(name));
    let both = destination(false, capabilities, Some(id), Some(name));
    assert(by_id == Destination::Id(id));
    assert(by_name == Destination::Name(name));
    assert(both is Refuse);
}

/// Only creation and discovery admit a request without a database.
fn cell_entry_is_limited(create: bool, capabilities: bool) {
    let empty = destination::<u64, u64>(create, capabilities, None, None);
    assert(empty is Cell <==> create || capabilities);
    assert(empty is Refuse <==> !create && !capabilities);
}

/// No selector can steer an order to create a database.
fn creation_refuses_a_destination(id: Option<u64>, name: Option<u64>)
    requires id is Some || name is Some,
{
    let out = destination(true, false, id, name);
    assert(out is Refuse);
}

/// Every read of a writer port leaves only under a keeper witness.
pub(crate) fn a_writer_read_needs_a_witness() {
    let out = needs_witness(Verb::Query);
    assert(out);
}

/// No answer of a call that changes state waits for a witness.
pub(crate) fn only_a_read_needs_a_witness(verb: Verb) {
    let out = needs_witness(verb);
    assert(out ==> work(verb) is Reads);
}

/// The executor of a writer read hands its handler a call that cannot append, so its verb is a read.
pub(crate) fn a_writer_read_changes_nothing() {
    let out = is_mutating(Verb::Query);
    assert(!out);
}

}
