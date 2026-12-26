use vstd::prelude::*;

use crate::access_step::{held, lifecycle_admits, lifecycle_admitted, lifecycle_holds, orders, AccessVerb, Reach};
use crate::call_step::{audience, carriage, to_capability, CellCall};
use crate::verb_step::{attachment, copies, gate, needed, terminal, Verb};

verus! {

pub(crate) fn only_a_fresh_attachment_reaches_the_copy_gate(fresh: bool) {
    let verb = attachment(fresh);
    let decision = gate(verb, false, true);
    assert(decision is AtParent <==> fresh);
    assert(decision is Refused <==> !fresh);
}

pub(crate) fn split_access_requires_children(children: usize) {
    let verb = terminal(children);
    let access = needed(verb);
    assert(children == 0 ==> access is None);
    assert(children > 0 ==> access == Some(AccessVerb::Split));
}

/// A capability that may not read learns only the limits of its pool.
pub(crate) fn a_capability_without_read_gets_only_the_envelope(call: CellCall) {
    let out = to_capability(call, false);
    assert(out is Served ==> call is PoolEnvelope);
}

/// The chain of restores opens to a capability with Read, as the heads and the seals do, and to no other.
pub(crate) fn a_restore_chain_opens_with_read_alone(reads: bool) {
    let chain = to_capability(CellCall::RestoreChain, reads);
    let seals = to_capability(CellCall::SealsAfter, reads);
    let heads = to_capability(CellCall::Heads, reads);
    assert(chain is Served <==> reads);
    assert(chain == seals && chain == heads);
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
pub(crate) fn a_served_verb_has_its_access(verb: Verb, reach: Reach, rights: u16, bits: u16) {
    if let Some(access) = needed(verb) {
        let covers = lifecycle_admits(reach, rights, bits, access);
        let holds = lifecycle_holds(rights, bits, access);
        let out = gate(verb, covers, holds);
        assert(out is Admitted ==> lifecycle_admitted(reach, rights, bits, access));
        assert(out is AtParent ==> copies(verb) && access is Fork && held(rights, bits, access));
    }
}

/// Read and Write together order nothing of a database.
pub(crate) fn a_reader_and_writer_orders_nothing(verb: Verb, reach: Reach, rights: u16) {
    if let Some(access) = needed(verb) {
        assert(3u16 & 4u16 == 0 && 3u16 & 8u16 == 0 && 3u16 & 0x40u16 == 0 && 3u16 & 0x80u16 == 0 && 3u16 & 0x100u16 == 0
            && 3u16 & 0x200u16 == 0 && 3u16 & 0x400u16 == 0 && 3u16 & 0x800u16 == 0 && 3u16 & 0x1000u16 == 0 && 3u16 & 0x2000u16 == 0) by (bit_vector);
        let covers = lifecycle_admits(reach, rights, 3, access);
        let holds = lifecycle_holds(rights, 3, access);
        let out = gate(verb, covers, holds);
        assert(out is Refused);
    }
}

/// Only a verb that copies a database, or attaches one, asks for the access that a grant gets for its shape.
pub(crate) fn only_a_copy_or_an_attach_asks_for_a_fork(verb: Verb) {
    let out = needed(verb);
    assert((out matches Some(access) && access is Fork) ==> copies(verb) || verb is Attach);
}

/// The list of the forks of a database has the right of the read of its suspension, and the Drop has another. Each is had
/// exactly with its own bit over exactly one database.
pub(crate) fn the_list_of_forks_and_the_drop_are_two_rights(reach: Reach, rights: u16, bits: u16) {
    match (needed(Verb::ListForks), needed(Verb::ReadSuspension), needed(Verb::Drop)) {
        (Some(list), Some(read), Some(end)) => {
            let lists = lifecycle_admits(reach, rights, bits, list);
            let reads = lifecycle_admits(reach, rights, bits, read);
            let ends = lifecycle_admits(reach, rights, bits, end);
            assert(lists == reads);
            assert(lists == (reach is Database && orders(rights) && bits & 0x80 != 0));
            assert(ends == (reach is Database && orders(rights) && bits & 0x400 != 0));
        }
        _ => { assert(false); }
    }
}

/// So a grant for the Drop alone lists no forks, one for the list alone drops nothing, and a caller that must see which forks
/// outlive a database before it drops it needs both. One grant can hold both.
pub(crate) fn who_drops_a_database_and_lists_its_forks_holds_both_rights(reach: Reach, rights: u16) {
    match (needed(Verb::ListForks), needed(Verb::Drop)) {
        (Some(list), Some(end)) => {
            assert(0x400u16 & 0x80u16 == 0 && 0x80u16 & 0x400u16 == 0 && 0x480u16 & 0x80u16 != 0 && 0x480u16 & 0x400u16 != 0)
                by (bit_vector);
            let dropper_lists = lifecycle_admits(reach, rights, 0x400, list);
            let lister_drops = lifecycle_admits(reach, rights, 0x80, end);
            assert(!dropper_lists && !lister_drops);
            let lists = lifecycle_admits(reach, rights, 0x480, list);
            let drops = lifecycle_admits(reach, rights, 0x480, end);
            assert(reach is Database && orders(rights) ==> lists && drops);
        }
        _ => { assert(false); }
    }
}

/// A grant that only retires pools is refused every lifecycle verb at the first check, so no copy of it reaches the parent.
pub(crate) fn who_only_retires_pools_orders_nothing(verb: Verb, reach: Reach, bits: u16) {
    if let Some(access) = needed(verb) {
        assert(0x40u16 & !0x40u16 == 0) by (bit_vector);
        let covers = lifecycle_admits(reach, 0x40, bits, access);
        let holds = lifecycle_holds(0x40, bits, access);
        let out = gate(verb, covers, holds);
        assert(out is Refused);
    }
}

/// Everything else that a grant can hold, over the cell or over the database, does not decide about a loss.
pub(crate) fn no_other_access_decides_about_a_loss(reach: Reach, rights: u16, bits: u16)
    requires bits & 0x800 == 0,
{
    match needed(Verb::DecideLossHolds) {
        Some(access) => {
            let covers = lifecycle_admits(reach, rights, bits, access);
            let holds = lifecycle_holds(rights, bits, access);
            let out = gate(Verb::DecideLossHolds, covers, holds);
            assert(out is Refused);
        }
        None => { assert(false); }
    }
}

/// Nor does anything but the bit of the question tell how a loss stands. The right to decide does not.
pub(crate) fn no_other_access_learns_of_a_loss(reach: Reach, rights: u16, bits: u16)
    requires bits & 0x2000 == 0,
{
    match needed(Verb::ReadLossHolds) {
        Some(access) => {
            let covers = lifecycle_admits(reach, rights, bits, access);
            let holds = lifecycle_holds(rights, bits, access);
            let out = gate(Verb::ReadLossHolds, covers, holds);
            assert(out is Refused);
        }
        None => { assert(false); }
    }
}

/// Nobody seals a database for good without naming the children that take its rows.
pub(crate) fn nobody_seals_a_terminal_without_children() {
    let access = needed(Verb::SealTerminal);
    assert(access is None);
}

/// Read, Write and Shape order nothing but a copy or an attach. What each access needs is the proved table of `rtdb-trust`.
pub(crate) fn a_shaper_orders_only_a_copy_or_an_attach(verb: Verb, reach: Reach, rights: u16)
    requires !copies(verb), !(verb is Attach),
{
    if let Some(access) = needed(verb) {
        assert(7u16 & 8u16 == 0 && 7u16 & 0x40u16 == 0 && 7u16 & 0x80u16 == 0 && 7u16 & 0x100u16 == 0 && 7u16 & 0x200u16 == 0
            && 7u16 & 0x400u16 == 0 && 7u16 & 0x800u16 == 0 && 7u16 & 0x1000u16 == 0 && 7u16 & 0x2000u16 == 0) by (bit_vector);
        let out = lifecycle_admits(reach, rights, 7, access);
        assert(!out);
    }
}

/// The access bit that a grant signs for each act on a database that exists.
pub open spec fn act_bit(verb: Verb) -> Option<u16> {
    match verb {
        Verb::Suspend => Some(0x40u16),
        Verb::ReadSuspension | Verb::ListForks => Some(0x80u16),
        Verb::Resume => Some(0x100u16),
        Verb::Restore => Some(0x200u16),
        Verb::Drop => Some(0x400u16),
        Verb::DecideLossHolds => Some(0x800u16),
        Verb::Split => Some(0x1000u16),
        Verb::ReadLossHolds => Some(0x2000u16),
        Verb::Create | Verb::Fork | Verb::DiscardFork | Verb::Attach | Verb::CopyAttach | Verb::SealTerminal => None,
    }
}

/// Each act is ordered exactly with its own bit over exactly one database. So a grant for a Resume drops nothing.
pub(crate) fn each_act_is_ordered_with_its_own_bit(verb: Verb, reach: Reach, rights: u16, bits: u16)
    requires act_bit(verb) is Some,
{
    match needed(verb) {
        Some(access) => {
            let covers = lifecycle_admits(reach, rights, bits, access);
            assert(covers == (reach is Database && orders(rights) && bits & act_bit(verb)->0 != 0));
        }
        None => { assert(false); }
    }
}

}
