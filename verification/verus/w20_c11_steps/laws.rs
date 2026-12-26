//! Consequences of combining the decisions used by each caller.

use std::cmp::Ordering;
use vstd::prelude::*;

verus! {



proof fn the_chosen_issuer_meets_the_floor(order: Option<Ordering>)
    ensures
        authority_step::pick(order) == authority_step::admission(order),
        authority_step::fits(order) && authority_step::pick(order) == Some(true)
            <==> order == Some(Ordering::Equal),
{
}

proof fn a_single_bit_exhausts_the_iterator(bits: u64)
    requires segment_bitmap_step::remaining(bits), (bits & ((bits - 1) as u64)) == 0,
    ensures !segment_bitmap_step::remaining(segment_bitmap_step::rest(bits)),
{
}

proof fn full_and_single_headers_are_distinct(words: u64, bit: u64)
    ensures segment_bitmap_step::header(words, 2) != segment_bitmap_step::header(bit, 0),
{
    assert(((words << 2) | 2u64) != ((bit << 2) | 0u64)) by (bit_vector);
}

proof fn a_complete_buffer_accounts_for_every_examined_row(examined: u64, beyond: u64, buffered: u64)
    requires
        vector_top_k_step::inside(true, examined, beyond) is Some,
        vector_top_k_step::fits(vector_top_k_step::inside(true, examined, beyond)->Some_0, buffered, true),
    ensures buffered + beyond == examined,
{
}


proof fn a_new_slot_cannot_alias_an_apply_binding(parameters: usize, last: usize)
    requires constants_step::successor(last) is Some,
    ensures
        constants_step::first(parameters, constants_step::successor(last)->Some_0) >= parameters,
        !constants_step::leaked(constants_step::first(parameters, constants_step::successor(last)->Some_0), Some(last)),
{
}

}
