//! Consequences of the contracts used by the production encoders and readers.

use crate::{decoded_schema_step, fetch_step, operand_step, retired_wire_step};
use vstd::prelude::*;

verus! {

proof fn empty_list_covers_no_runs(first: usize, last: usize)
    ensures
        decoded_schema_step::reuse_runs(
            decoded_schema_step::window(true, first, last).0, 0, 0, 0,
            decoded_schema_step::window(true, first, last).1),
{
}

fn absent_fields_allow_null_without_a_missing_value_error() {
    let nullable = operand_step::field_holds_null(None);
    let missing = operand_step::missing_required(false, nullable);
    assert(nullable && !missing);
}

fn a_read_has_the_query_bound(maximum: usize) {
    let read = retired_wire_step::query_limit(".rtdb.v1.QueryRequest", "queries", maximum);
    assert(read == Some(maximum));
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


proof fn delay_cannot_evade_the_read_bound(requested: u128, minimum: u128, bound: u128)
    requires requested > bound || minimum > bound,
    ensures fetch_step::pause(true, requested, minimum, bound) == fetch_step::Pause::Stop,
{
}

}
