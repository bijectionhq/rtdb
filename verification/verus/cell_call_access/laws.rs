use vstd::prelude::*;

use crate::access_step::{lifecycle_admits, lifecycle_admitted, orders, Reach};
use crate::call_step::{audience, carriage, to_capability, CellCall};
use crate::verb_step::{needed, Verb};

verus! {

/// Directory access requires Read.
pub(crate) fn a_capability_without_read_gets_no_directory_access(call: CellCall) {
    let out = to_capability(call, false);
    assert(!(out is Served));
}

/// The chain of restores opens to a capability with Read, as the heads and the seals do, and to no other.
pub(crate) fn a_restore_chain_opens_with_read_alone(reads: bool) {
    let chain = to_capability(CellCall::RestoreChain, reads);
    let seals = to_capability(CellCall::SealsAfter, reads);
    let heads = to_capability(CellCall::Heads, reads);
    assert(chain is Served <==> reads);
    assert(chain == seals && chain == heads);
}

/// Only a watch requires a watch connection.
pub(crate) fn only_watch_needs_a_watch_connection(call: CellCall) {
    let out = carriage(call);
    assert(out is Watch <==> call is WatchSession);
}

/// The check of the directory never serves a lifecycle order, which its own route judges.
pub(crate) fn a_lifecycle_order_is_not_judged_as_a_read(call: CellCall, reads: bool)
    requires audience(call) is Lifecycle,
{
    let out = to_capability(call, reads);
    assert(out is Refused);
}

pub(crate) fn a_served_verb_has_its_access(verb: Verb, reach: Reach, rights: u16, bits: u16) {
    let access = needed(verb);
    let allowed = lifecycle_admits(reach, rights, bits, access);
    assert(allowed ==> lifecycle_admitted(reach, rights, bits, access) && reach is Database);
}

pub(crate) fn a_reader_and_writer_orders_nothing(verb: Verb, reach: Reach, rights: u16) {
    let access = needed(verb);
    assert(3u16 & 0x40u16 == 0 && 3u16 & 0x80u16 == 0 && 3u16 & 0x100u16 == 0
        && 3u16 & 0x200u16 == 0 && 3u16 & 0x400u16 == 0) by (bit_vector);
    let allowed = lifecycle_admits(reach, rights, 3, access);
    assert(!allowed);
}

pub(crate) fn who_only_retires_pools_orders_nothing(verb: Verb, reach: Reach, bits: u16) {
    let access = needed(verb);
    assert(0x40u16 & !0x40u16 == 0) by (bit_vector);
    let allowed = lifecycle_admits(reach, 0x40, bits, access);
    assert(!allowed);
}

pub open spec fn act_bit(verb: Verb) -> u16 {
    match verb {
        Verb::Suspend => 0x40u16,
        Verb::ReadSuspension => 0x80u16,
        Verb::Resume => 0x100u16,
        Verb::Restore => 0x200u16,
        Verb::Drop => 0x400u16,
    }
}

pub(crate) fn each_act_is_ordered_with_its_own_bit(verb: Verb, reach: Reach, rights: u16, bits: u16) {
    let access = needed(verb);
    let allowed = lifecycle_admits(reach, rights, bits, access);
    assert(allowed == (reach is Database && orders(rights) && bits & act_bit(verb) != 0));
}

}
