use vstd::prelude::*;

use crate::table::{is_keyed_write, is_mutating, is_order, is_repeatable, Verb};
use crate::writer_step::{enter, needs, read_needs, reopens, verb_of, WriterVerb};

verus! {

/// Even an erase-only submit carries a retry key. Neither status nor a floor advance carries one.
pub(crate) fn writer_refusals_follow_the_call(call: WriterVerb) {
    let verb = verb_of(call);
    let keyed = is_keyed_write(verb);
    let repeatable = is_repeatable(verb);
    let order = is_order(verb);
    let changes = is_mutating(verb);
    assert(!order && repeatable == keyed);
    match call {
        WriterVerb::Submit { .. } => assert(verb == Verb::Transact && keyed && changes),
        WriterVerb::AdvanceRetentionFloor => assert(verb == Verb::AdvanceRetentionFloor && !keyed && changes),
        WriterVerb::EraseStatus { .. } => assert(verb == Verb::Query && !keyed && !changes),
    }
}

/// A call that changes state asks for more than the right to read or to erase. A session that only erases asks for Erase.
pub(crate) fn a_change_asks_for_a_writing_grant(call: WriterVerb) {
    let out = needs(call);
    let changes = is_mutating(verb_of(call));
    assert(changes ==> out.grant is Write || (call == (WriterVerb::Submit { writes: false }) && out.grant is Erase));
}

pub(crate) fn a_writer_call_never_uses_read(call: WriterVerb) {
    let out = needs(call);
    assert(!(out.grant is Read));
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

pub(crate) fn a_partial_view_cannot_satisfy_whole_access() {
    let direct = enter(true, true, false, None, true);
    let pooled = enter(true, true, false, Some(true), true);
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

}
