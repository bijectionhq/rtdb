use vstd::prelude::*;

use crate::access_step::{admits, admitted, lifecycle_admits, lifecycle_admitted, AccessVerb, Reach};
use crate::call_step::{audience, carriage, to_capability, CellCall};
use crate::verb_step::{copies, gate, needed, Verb};

verus! {

/// A capability that may not read learns only the limits of its pool.
pub(crate) fn a_capability_without_read_gets_only_the_envelope(call: CellCall) {
    let out = to_capability(call, false);
    assert(out is Served ==> call is PoolEnvelope);
}

/// The chain of restores is for a configured principal, and no right of a capability opens it.
pub(crate) fn no_capability_reads_a_restore_chain(reads: bool) {
    let out = to_capability(CellCall::RestoreChain, reads);
    assert(out is Refused);
}

/// Every other call asks for a credential.
pub(crate) fn only_the_root_set_and_its_rotation_are_public(call: CellCall) {
    let out = carriage(call);
    assert(out is Public ==> call is GrantRoots || call is RotateGrantRoot);
}

/// The check of the directory never serves a lifecycle order, which its own route judges.
pub(crate) fn a_lifecycle_order_is_not_judged_as_a_read(call: CellCall, reads: bool)
    requires audience(call) is Lifecycle,
{
    let out = to_capability(call, reads);
    assert(out is Refused);
}

/// Without a further check, a verb is served only under its access and over what the grant covers. The one further check is
/// for a copy, under the access of a fork.
pub(crate) fn a_served_verb_has_its_access(verb: Verb, reach: Reach, bits: u8) {
    if let Some(access) = needed(verb) {
        let covers = lifecycle_admits(reach, bits, access);
        let holds = admits(bits, access);
        let out = gate(verb, covers, holds);
        assert(out is Admitted ==> lifecycle_admitted(reach, bits, access));
        assert(out is AtParent ==> copies(verb) && access is Fork && admitted(bits, access));
    }
}

/// Read and Write together order nothing of a database.
pub(crate) fn a_reader_and_writer_orders_nothing(verb: Verb, reach: Reach) {
    if let Some(access) = needed(verb) {
        assert(3u8 & 4u8 == 0 && 3u8 & 8u8 == 0 && 3u8 & 64u8 == 0) by (bit_vector);
        let covers = lifecycle_admits(reach, 3, access);
        let holds = admits(3, access);
        let out = gate(verb, covers, holds);
        assert(out is Refused);
    }
}

/// Only a verb that copies a database, or attaches one, asks for the access that a grant gets for its shape.
pub(crate) fn only_a_copy_or_an_attach_asks_for_a_fork(verb: Verb) {
    let out = needed(verb);
    assert((out matches Some(access) && access is Fork) ==> copies(verb) || verb is Attach);
}

/// Who may drop a database may list the forks that outlive it.
pub(crate) fn who_drops_a_database_lists_its_forks(reach: Reach, bits: u8) {
    if let (Some(list), Some(end)) = (needed(Verb::ListForks), needed(Verb::Drop)) {
        let lists = lifecycle_admits(reach, bits, list);
        let ends = lifecycle_admits(reach, bits, end);
        assert(lists == ends);
    }
}

/// Everything else that a grant can hold, over the cell or over the database, neither decides about a loss nor learns of it.
pub fn no_other_access_decides_about_a_loss(reach: Reach, bits: u8)
    requires bits & 64 == 0,
{
    if let Some(access) = needed(Verb::LossHolds) {
        let covers = lifecycle_admits(reach, bits, access);
        let holds = admits(bits, access);
        let out = gate(Verb::LossHolds, covers, holds);
        assert(out is Refused);
    }
}

/// Nobody seals a database for good without naming the children that take its rows.
pub(crate) fn nobody_seals_a_terminal_without_children() {
    let access = needed(Verb::SealTerminal);
    assert(access is None);
}

/// A grant without Recover orders no act that ends, stops or rewinds a database. What each access needs is the proved table of
/// `rtdb-trust`.
pub(crate) fn without_recover_only_a_copy_an_attach_or_a_split_is_ordered(verb: Verb, reach: Reach)
    requires !copies(verb), !(verb is Attach), !(verb is Split),
{
    if let Some(access) = needed(verb) {
        assert(7u8 & 8u8 == 0 && 7u8 & 64u8 == 0) by (bit_vector);
        let out = lifecycle_admits(reach, 7, access);
        assert(!out);
    }
}

}
