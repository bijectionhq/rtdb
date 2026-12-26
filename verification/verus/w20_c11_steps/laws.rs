//! Consequences of combining the decisions used by each caller.

use std::cmp::Ordering;
use crate::admission_step::{lower_hex, map_name_char};
use crate::operations_step::{kernel_dimension, PureKernel};
use crate::{authority_step, constants_step, segment_bitmap_step, vector_top_k_step};
use crate::date_shift::{series_unit, tick};
use crate::logical::TimeUnit;
use crate::series_args_step::scratch_total;
use vstd::prelude::*;

verus! {

fn the_finest_unit_survives_both_comparisons(start: TimeUnit, end: TimeUnit, stride: TimeUnit) {
    let forward = series_unit(start, end, stride);
    let reversed = series_unit(stride, end, start);
    assert(tick(forward) == tick(reversed));
    assert(tick(forward) <= tick(start) && tick(forward) <= tick(end) && tick(forward) <= tick(stride));
}

fn scratch_charges_are_independent_of_order(held: usize, a: usize, b: usize) {
    let forward = match scratch_total(held, a) {
        Some(next) => scratch_total(next, b),
        None => None,
    };
    let reversed = match scratch_total(held, b) {
        Some(next) => scratch_total(next, a),
        None => None,
    };
    assert(forward == reversed);
    assert((forward is Some) <==> held + a + b <= usize::MAX);
}

proof fn the_chosen_issuer_meets_the_floor(order: Option<Ordering>)
    ensures
        authority_step::pick(order) == authority_step::admission(order),
        authority_step::fits(order) && authority_step::pick(order) == Some(true)
            <==> order == Some(Ordering::Equal),
{
    if let Some(o) = order {
        match o { Ordering::Less | Ordering::Equal | Ordering::Greater => {} }
    }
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


proof fn every_digest_digit_is_a_resource_character(byte: u8)
    ensures lower_hex(byte) ==> map_name_char(byte),
{
}

fn projection_and_measurement_have_complementary_dimensions(ground: bool) {
    let project = kernel_dimension(Some(PureKernel::<u8>::GroundProjection), ground);
    let measure = kernel_dimension(Some(PureKernel::Measure(0u8)), ground);
    assert(project != measure);
}

proof fn a_new_slot_cannot_alias_an_apply_binding(parameters: usize, last: usize)
    requires constants_step::successor(last) is Some,
    ensures
        constants_step::first(parameters, constants_step::successor(last)->Some_0) >= parameters,
        !constants_step::leaked(constants_step::first(parameters, constants_step::successor(last)->Some_0), Some(last)),
{
}

}
