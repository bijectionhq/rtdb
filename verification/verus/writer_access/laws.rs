use vstd::prelude::*;

use crate::table::is_mutating;
use crate::writer_step::{enter, needs, read_needs, reopens, verb_of, WriterVerb};

verus! {

/// Exactly the operation whose refusal speaks for a retry key may look up a receipt on a successor.
fn publication_routing_and_refusal_agree(step: crate::publication_step::Step, epoch: u64) {
    let writer = crate::writer_step::publication_verb(step);
    let verb = verb_of(writer);
    let access = needs(writer);
    let keyed = crate::table::is_keyed_write(verb);
    let asked = crate::publication_step::asks_at(step, Some(epoch));
    assert(access.grant is Write && access.opens is Serving);
    assert(verb is AdmitPublicationPart <==> step is Stage);
    assert(verb is Abandon <==> step is Abandon);
    assert(verb is Publish <==> step is Publish);
    assert(keyed <==> asked is None);
    assert(!keyed ==> asked == Some(epoch));
}

/// A call that changes state asks for more than the right to read or to erase. A session that only erases asks for Erase.
pub(crate) fn a_change_asks_for_a_writing_grant(call: WriterVerb) {
    let out = needs(call);
    let changes = is_mutating(verb_of(call));
    assert(changes ==> out.grant is Write || out.grant is HandoffWriter || (call == (WriterVerb::Submit { writes: false }) && out.grant is Erase));
}

/// The Read grant opens nothing at a writer but the place of a row.
pub(crate) fn a_reader_only_places(call: WriterVerb) {
    let out = needs(call);
    assert(out.grant is Read ==> call is Place);
}

/// Only the status of an erasure that names no writer epoch wakes a suspended database at once.
pub(crate) fn only_an_erasure_wakes(call: WriterVerb) {
    let out = needs(call);
    assert(out.opens is Erasure ==> call == (WriterVerb::EraseStatus { at_epoch: false }) && out.grant is Erase);
}

/// A refused call wakes a suspended database only for a submit session that begins with an erasure under the database's
/// own authority. A session that begins with a write wakes nothing.
pub(crate) fn a_refusal_wakes_only_for_an_erasing_session(call: WriterVerb, suspended: bool, at_epoch: bool)
    requires call matches WriterVerb::EraseStatus { at_epoch: named } ==> named == at_epoch,
{
    let first = needs(call);
    let out = reopens(first, suspended, at_epoch);
    assert(out is Some == (suspended && !at_epoch && call == (WriterVerb::Submit { writes: false })));
}

/// A read asks its writer once, reads only, and wakes no suspended database.
pub(crate) fn a_read_never_wakes_for_erasure(speculative: bool, suspended: bool, at_epoch: bool) {
    let asked = read_needs(speculative);
    let out = reopens(asked, suspended, at_epoch);
    assert(asked.grant is Read && !(asked.opens is Erasure));
    assert(out is None);
}

/// Only a speculative read asks a writer for what is not yet durable.
pub(crate) fn no_writer_verb_opens_speculatively(call: WriterVerb) {
    let out = needs(call);
    let read = read_needs(false);
    assert(!(out.opens is Speculative) && !(read.opens is Speculative));
}

/// A caller that sees only some rows neither moves the writer nor reads or changes the holds of others, whatever its grant
/// gives and at every door.
pub(crate) fn holds_and_handoff_are_for_the_whole_database(call: WriterVerb)
    requires call is PinFeed || call is ReleaseFeedPin || call is ReadPinRegister || call is Handoff,
{
    let out = needs(call);
    let named: Option<bool> = None;
    let direct = enter(true, out.whole, false, named, true);
    let pooled = enter(true, out.whole, false, Some(true), true);
    assert(out.whole);
    assert(direct is HidesRows && pooled is HidesRows);
}

/// No call passes without its grant.
pub(crate) fn nothing_passes_without_its_grant(whole: bool, every_row: bool, named: Option<bool>, of_pool: bool) {
    let out = enter(false, whole, every_row, named, of_pool);
    assert(out is LacksRight);
}

/// Pool ingress serves no capability of another pool, whatever it grants.
pub(crate) fn a_capability_of_another_pool_is_refused(holds: bool, whole: bool, every_row: bool, named: bool) {
    let out = enter(holds, whole, every_row, Some(named), false);
    assert(!(out is Admitted));
}

/// The right to move the writer opens the handoff, and nothing else opens it.
pub fn only_the_handoff_asks_to_move_the_writer(call: WriterVerb) {
    let out = needs(call);
    let verb = verb_of(call);
    assert((out.grant is HandoffWriter) == (verb is Handoff));
}

}
