use vstd::prelude::*;

use crate::table::is_mutating;
use crate::writer_step::{enter, needs, verb_of, WriterVerb};

verus! {

/// A call that changes state asks for more than the right to read or to erase. A session that only erases asks for Erase.
pub fn a_change_asks_for_a_writing_grant(call: WriterVerb) {
    let out = needs(call);
    let changes = is_mutating(verb_of(call));
    assert(changes ==> out.grant is Write || out.grant is HandoffWriter || (call == (WriterVerb::Submit { writes: false }) && out.grant is Erase));
}

/// The Read grant opens nothing at a writer but the place of a row.
pub fn a_reader_only_places(call: WriterVerb) {
    let out = needs(call);
    assert(out.grant is Read ==> call is Place);
}

/// Only the status of an erasure that names no writer epoch wakes a suspended database.
pub fn only_an_erasure_wakes(call: WriterVerb) {
    let out = needs(call);
    assert(out.wakes ==> call == (WriterVerb::EraseStatus { at_epoch: false }) && out.grant is Erase);
}

/// A caller that sees only some labels neither moves the writer nor reads or changes the holds of others.
pub fn holds_and_handoff_are_for_the_whole_database(call: WriterVerb)
    requires call is PinFeed || call is ReleaseFeedPin || call is ReadPinRegister || call is Handoff,
{
    let out = needs(call);
    assert(out.whole);
}

/// No call passes without its grant.
pub fn nothing_passes_without_its_grant(named: Option<bool>, of_pool: bool) {
    let out = enter(false, named, of_pool);
    assert(out is LacksRight);
}

/// Pool ingress serves no capability of another pool, whatever it grants.
pub fn a_capability_of_another_pool_is_refused(holds: bool, named: bool) {
    let out = enter(holds, Some(named), false);
    assert(!(out is Admitted));
}

}
