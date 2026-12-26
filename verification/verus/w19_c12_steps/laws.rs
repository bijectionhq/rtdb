//! Consequences of the contracts used by the production encoders and readers.

use vstd::prelude::*;

verus! {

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
