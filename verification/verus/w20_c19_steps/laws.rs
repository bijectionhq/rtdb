//! Composition of the admission, sizing and continuation rules used by the callers.

use vstd::prelude::*;

verus! {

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
