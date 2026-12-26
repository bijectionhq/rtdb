//! Composition of the admission, sizing and continuation rules used by the callers.

use vstd::prelude::*;
use crate::{authority_step, fork_filter_step, front_step, members_step, sort_step, tier_step};

verus! {

fn another_database_cannot_supply_a_regional_key(
    name: &[u8], held: (u128, u64), region: &[u8], asked: (u128, u64),
)
    requires held.0 != asked.0,
{
    let admitted = authority_step::regional_key(name, held, region, asked);
    assert(!admitted);
}

fn exposure_needs_both_observations(
    before: Option<(u64, &[u8])>, after: Option<(u64, &[u8])>, observed: (u64, &[u8]),
) {
    let first = authority_step::still_current(before, observed);
    let last = authority_step::still_current(after, observed);
    assert(first && last ==> (before matches Some(a) && after matches Some(b)
        && a.0 == b.0 && b.0 == observed.0 && (a.1@ =~= b.1@) && (b.1@ =~= observed.1@)));
}

proof fn whole_place_includes_every_id(any: bool, whole: bool)
    requires fork_filter_step::summary(any, whole) == Some(true),
    ensures fork_filter_step::selected(any, None) && whole,
{
}

proof fn an_absent_place_has_neither_rows_nor_summary(test: Option<bool>)
    ensures
        !fork_filter_step::selected(false, test),
        fork_filter_step::summary(false, false) == Some(false),
{
}

proof fn an_offered_protocol_survives_exact_negotiation(offers: Seq<&[u8]>, offered: Seq<u8>, chosen: Seq<u8>)
    requires members_step::listed(offers, offered), members_step::agrees(offered, chosen),
    ensures members_step::listed(offers, chosen),
{
}

proof fn an_override_survives_inheritance(first: usize, second: usize)
    ensures tier_step::depth(None, tier_step::depth(Some(second), first)) == second,
{
}

proof fn a_shorter_hold_still_fits(call: int, held: int, shorter: int, deadline: int)
    requires 0 <= shorter <= held, tier_step::fits(call, held, deadline),
    ensures tier_step::fits(call, shorter, deadline),
{
}

proof fn the_type_reservation_covers_the_cache(bytes: int, count: usize)
    requires 0 <= bytes, bytes * 17 <= usize::MAX, sort_step::evicts(count),
    ensures
        sort_step::retained(bytes) == bytes * (count + 1),
        sort_step::fits(sort_step::retained(bytes)) is Some,
{
}

proof fn a_version_of_the_same_row_never_exhausts_the_page(left: usize)
    ensures front_step::page(left, front_step::changes(Some(true)), None) == Some(left),
{
}

proof fn exhaustion_leaves_the_previous_key(left: usize, key: Seq<u8>)
    ensures
        front_step::page(left, front_step::changes(Some(false)), None) == None,
        front_step::stop(Some(key), front_step::page(left, true, None) is None) == Some(key),
{
}



}
