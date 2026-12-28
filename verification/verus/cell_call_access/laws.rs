use vstd::prelude::*;

use crate::access_step::{lifecycle_admits, lifecycle_admitted, orders, Reach};
use crate::verb_step::{needed, Verb};

verus! {

pub(crate) fn a_served_verb_has_its_access(verb: Verb, reach: Reach, rights: u16, bits: u16) {
    let access = needed(verb);
    let allowed = lifecycle_admits(reach, rights, bits, access);
    assert(allowed ==> lifecycle_admitted(reach, rights, bits, access) && reach is Database);
}

pub(crate) fn a_reader_and_writer_orders_nothing(verb: Verb, reach: Reach, rights: u16) {
    let access = needed(verb);
    assert(3u16 & 0x40u16 == 0 && 3u16 & 0x100u16 == 0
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
