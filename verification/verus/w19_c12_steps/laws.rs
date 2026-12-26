//! Consequences of the contracts used by the production encoders and readers.

use crate::{decoded_schema_step, fetch_step, layout_step, operand_step, reaction_cuts_step, retired_wire_step};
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



fn reads_share_the_query_bound(maximum: usize) {
    let ordinary = retired_wire_step::query_limit(".rtdb.data.v1.ReadRequest", "queries", maximum);
    let sealed = retired_wire_step::query_limit(".rtdb.data.v1.SealedReadRequest", "queries", maximum);
    assert(ordinary == Some(maximum) && sealed == ordinary);
}

fn a_longer_retained_frame_never_frees_memory(walked: usize, frame: usize, longer: usize, message: usize, overhead: usize) {
    let first = retired_wire_step::request_memory(walked, frame, message, overhead);
    let second = retired_wire_step::request_memory(walked, longer, message, overhead);
    assert(first >= frame && first >= walked && first >= message && first >= overhead);
    assert(frame <= longer ==> first <= second);
}

fn an_unread_reply_never_proves_nonexecution(mode: retired_wire_step::Check) {
    let admits = retired_wire_step::admit_evidence(mode);
    let uncertain = retired_wire_step::unread_effect_unknown(mode);
    assert(admits ==> uncertain);
    assert(!admits && uncertain <==> mode is Refusal);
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
