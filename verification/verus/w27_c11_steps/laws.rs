//! Composition across the decisions made by each production caller.

use crate::{hash_step, journal_step, providers_step, slot_order_step, stamp_step, store_admission_step};
use journal_step::Slot;
use providers_step::{Role, RoutingRole, StorageRole};
use stamp_step::Rise;
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

proof fn rotation_flips_the_marker_and_round_trips(slot: Slot)
    ensures
        journal_step::second(journal_step::alternate(slot)) != journal_step::second(slot),
        journal_step::alternate(journal_step::alternate(slot)) == slot,
{
}

proof fn one_byte_then_length(byte: u8, seed: u64)
    ensures
        hash_step::mixed(hash_step::keyed(hash_step::prefix(seq![byte], 1, seed), 1))
            == hash_step::mixed(hash_step::keyed(hash_step::appended(seed, byte), 1)),
{
    assert(seq![byte][0] == byte);
    reveal_with_fuel(hash_step::prefix, 2);
}

proof fn holding_never_moves_the_wall_back(wall: i64, lag: u64)
    ensures
        store_admission_step::latest(wall, store_admission_step::lag(lag)) >= wall,
        store_admission_step::latest(wall, store_admission_step::lag(lag)) <= i64::MAX,
{
}

proof fn a_larger_clock_bound_never_shortens_the_hold(wall: i64, small: u64, large: u64)
    requires small <= large,
    ensures store_admission_step::latest(wall, store_admission_step::lag(small))
        <= store_admission_step::latest(wall, store_admission_step::lag(large)),
{
}

proof fn a_new_stamp_covers_its_retry(tip: Option<(u64, u64)>, at: u64, value: u64)
    requires stamp_step::ordinary(tip, at, value) == Rise::Higher,
    ensures stamp_step::ordinary(Some((at, value)), at, value) == Rise::Held,
{
}

proof fn a_second_increase_needs_the_birth_path(at: u64, held: u64, raised: u64)
    requires at > 0, held < raised,
    ensures
        stamp_step::ordinary(Some((at, held)), at, raised) == Rise::Twice,
        stamp_step::ordinary(Some((at, raised)), at, held) == Rise::Held,
{
}

proof fn storage_diagnostics_preserve_the_port_role(role: StorageRole)
    ensures providers_step::text(Role::Storage(role)) == providers_step::storage_text(role),
{
}

proof fn routing_diagnostics_preserve_the_port_role(role: RoutingRole)
    ensures providers_step::text(Role::Routing(role)) == providers_step::routing_text(role),
{
}

proof fn absent_and_named_neither_match_nor_reach_the_word(a: usize, b: usize)
    ensures
        !slot_order_step::compatible(false, true, a, b),
        slot_order_step::by_presence(false, true) == Some(Ordering::Less),
        slot_order_step::by_presence(true, false) == Some(Ordering::Greater),
        !slot_order_step::tied(Ordering::Less),
        !slot_order_step::tied(Ordering::Greater),
{
}

proof fn compatible_slots_need_a_name_comparison_or_a_word(left: bool, right: bool, a: usize, b: usize)
    requires slot_order_step::compatible(left, right, a, b),
    ensures match slot_order_step::by_presence(left, right) {
        Some(order) => slot_order_step::tied(order),
        None => left && right,
    },
{
}

}
