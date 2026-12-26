//! Consequences of the contracts used by the production encoders and readers.

use crate::{decoded_schema_step, fetch_step, layout_step, operand_step, reaction_cuts_step};
use vstd::prelude::*;

verus! {

fn signed_words_identify_the_statistic(left: i128, right: i128) {
    let a = layout_step::high_word(left);
    let b = layout_step::low_word(left);
    let c = layout_step::high_word(right);
    let d = layout_step::low_word(right);
    if a == c && b == d {
        assert(left == right) by (bit_vector)
            requires ((left as u128) >> 64u128) as u64 == ((right as u128) >> 64u128) as u64,
                     left as u64 == right as u64;
    }
}

fn one_item_consumes_one_ordinal(index: usize, length: usize) {
    if layout_step::has_item(index, length) {
        let next = layout_step::after_item(index);
        let before = layout_step::ordinal_word(index);
        let after = layout_step::ordinal_word(next);
        assert(next <= length && after == before + 1);
    }
}

proof fn empty_list_covers_no_runs(first: usize, last: usize)
    ensures
        decoded_schema_step::reuse_runs(
            decoded_schema_step::window(true, first, last).0, 0, 0, 0,
            decoded_schema_step::window(true, first, last).1),
{
}

proof fn hidden_held_unit_is_refused(bytes: usize, limit: usize)
    ensures
        !operand_step::visible(operand_step::prefix_fits(bytes, limit) && bytes > 0, true, false),
        operand_step::reason(false, true, true) == operand_step::Refusal::HeldUnit,
{
}



proof fn checkpoint_order_and_rewind(version: u64, marker: u64)
    ensures
        reaction_cuts_step::reversed(reaction_cuts_step::reversed(version)) == version,
        reaction_cuts_step::debt(Some(version), marker)
            <==> reaction_cuts_step::reversed(marker) < reaction_cuts_step::reversed(version),
        reaction_cuts_step::eligible(version, marker)
            <==> reaction_cuts_step::reversed(marker) <= reaction_cuts_step::reversed(version),
{
}

proof fn a_full_nonempty_batch_continues(limit: usize)
    requires limit > 0,
    ensures reaction_cuts_step::batch(limit, limit) == Some(false),
{
}


proof fn delay_cannot_evade_the_read_bound(requested: u128, minimum: u128, bound: u128)
    requires requested > bound || minimum > bound,
    ensures fetch_step::pause(true, requested, minimum, bound) == fetch_step::Pause::Stop,
{
}

}
