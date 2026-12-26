//! Composition laws for admission, representation, forwarding and sample differences.

use crate::{operation_space_step as space, pool_acts_step as pool, processor_step as cpu};
use crate::operations_step::{kernel_dimension, PureKernel};
use crate::{raw_cell_step as cell, total_step as total, verdict_step as binding};
use vstd::prelude::*;

verus! {

fn a_planar_input_cannot_run_a_projection(rule: space::SpaceRule, ground: bool)
    requires rule is Xy || rule is Wgs84Xy, ground,
{
    let planar = space::requires_ground(rule);
    let flat_allowed = space::height_dimension(rule, false);
    let measure = kernel_dimension(Some(PureKernel::Measure(0u8)), ground);
    let project = kernel_dimension(Some(PureKernel::<u8>::GroundProjection), ground);
    assert(planar && flat_allowed && measure && !project);
}

proof fn a_mask_hides_both_bit_values()
    ensures cell::visible(false, Some(false)) == cell::visible(true, Some(false)),
{
}

fn a_wider_read_changes_exactly_the_high_half(byte: u8, short: u16, word: u32) {
    let b = cell::signed_byte(byte);
    let wide_b = cell::signed_short(byte as u16);
    let s = cell::signed_short(short);
    let wide_s = cell::signed_word(short as u32);
    let w = cell::signed_word(word);
    let wide_w = cell::signed_long(word as u64);
    assert((b as int == wide_b as int) <==> byte < 128);
    assert((s as int == wide_s as int) <==> short < 32768);
    assert((w as int == wide_w as int) <==> word < 2147483648);
}

proof fn every_signed_cell_fits_the_final_total(value: u64, sign: int, clamp: bool)
    requires 1 <= sign <= 9223372036854775808, (value as int) < 2 * sign,
    ensures
        i64::MIN <= cell::decode_signed_spec(value as int, sign) <= i64::MAX,
        total::observed(Some(cell::decode_signed_spec(value as int, sign) as i128), clamp, false)
            == Some(cell::decode_signed_spec(value as int, sign) as i128),
{
}

proof fn pending_carries_stay_outside_the_window(a: i64, b: i64, until: i64)
    requires !total::admitted_at(a, until), !total::admitted_at(b, until),
    ensures
        !total::admitted_at(total::earliest(Some(a), b), until),
        total::earliest(Some(a), b) == total::earliest(Some(b), a),
{
}

proof fn overflow_is_resolved_only_at_observation(negative: bool)
    ensures
        total::observed(None, false, negative) is None,
        total::observed(None, true, negative) == Some(total::limit(negative)),
{
}

proof fn a_timely_issue_replaces_exactly_the_old_attachment(attach: bool, creates: bool, attached: bool)
    requires binding::issuing(attach, creates),
    ensures
        binding::effect(attach, creates, attached, true) == Some(binding::Effect::Bind(attached)),
        binding::effect(attach, creates, attached, false) is None,
{
}

proof fn a_repeated_attachment_writes_nothing(creates: bool, in_time: bool)
    ensures
        !binding::issuing(true, creates),
        binding::effect(true, creates, true, in_time) == Some(binding::Effect::Keep),
{
}

proof fn an_answer_belongs_to_only_one_request_kind<A, R, E>(reply: pool::Reply<A, R, E>, not_here: bool)
    requires !(reply is Refused),
    ensures pool::act_result(reply, not_here) is None || pool::read_result(reply) is None,
{
}

proof fn only_an_act_retries_a_writer_seat_loss<A, R, E>(error: E)
    ensures
        pool::act_result(pool::Reply::<A, R, E>::Refused(error), true) == Some(Ok(pool::Sent::NotHere(error))),
        pool::read_result(pool::Reply::<A, R, E>::Refused(error)) == Some(Err(error)),
{
}

proof fn a_busy_counter_reset_cannot_inflate_usage(old_busy: u64, old_total: u64, busy: u64, total: u64, sample: Option<(u64, u64)>)
    requires cpu::measured(old_busy, old_total, busy, total, sample), busy <= old_busy, total > old_total,
    ensures sample == Some((0u64, (total - old_total) as u64)),
{
    match sample { Some(_) => {}, None => {} }
}

}
