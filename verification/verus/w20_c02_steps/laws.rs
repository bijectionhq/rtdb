//! Composition laws for the decisions used by the four production callers.

use crate::{balancer_step, decimal_step, pressure_step, units_step};
use vstd::prelude::*;

verus! {

spec fn any_closed<T>(units: Seq<T>, closed: spec_fn(T) -> bool) -> bool {
    exists|i: int| 0 <= i < units.len() && closed(#[trigger] units[i])
}

/// A page can name a closed attachment exactly when the catalog supplied it.
proof fn only_readable_units_can_close_a_page_row<T>(read: Option<Vec<T>>, closed: spec_fn(T) -> bool)
    ensures any_closed(units_step::evidence(read), closed) <==>
        (match read { Some(units) => any_closed(units@, closed), None => false }),
{
}

fn demand_ignores_the_order_of_members(held: u64, a: u64, b: u64) {
    let first = balancer_step::load_sum(held, a);
    let second = balancer_step::load_sum(held, b);
    let ab = balancer_step::load_sum(first, b);
    let ba = balancer_step::load_sum(second, a);
    assert(ab == ba);
    let largest_ab = pressure_step::larger(a, b);
    let largest_ba = pressure_step::larger(b, a);
    assert(largest_ab == largest_ba);
}

fn a_missed_writer_stays_missed(writers: u64, samples: u64, target: u64, offered: u64)
    requires samples < writers, writers < u64::MAX,
{
    let next = pressure_step::lower_target(target, offered);
    let complete = balancer_step::complete_load(writers + 1, samples + 1);
    let bounded = balancer_step::has_read_capacity(writers + 1, samples + 1, next);
    assert(!complete && !bounded);
}

fn an_admitted_window_is_the_true_time(sampled: i64, now: i64, previous: u64, tip: u64) {
    let span = pressure_step::elapsed(sampled, now);
    if balancer_step::rate_sample(span, previous, tip) {
        assert(span == now - sampled);
        assert(20_000 <= now - sampled <= 120_000);
        let settled = pressure_step::is_settled(previous, tip);
        assert(settled);
    }
}

fn a_later_clock_tells_no_shorter_time(sampled: i64, now: i64, later: i64)
    requires now <= later,
{
    let first = pressure_step::elapsed(sampled, now);
    let second = pressure_step::elapsed(sampled, later);
    assert(first <= second);
}

/// The first byte of the filled number has the sign that its first digit had.
proof fn a_filled_coefficient_keeps_its_sign(held: Seq<u8>, start: int)
    requires held.len() == 32, 0 <= start <= 32,
    ensures decimal_step::filled(held, start, 0) >= 128 <==> decimal_step::sign_byte(held, start) >= 128,
{
}

/// No digit changes where the bytes before it are filled.
proof fn a_filled_coefficient_keeps_its_digits(held: Seq<u8>, start: int, at: int)
    requires held.len() == 32, 0 <= start <= at < 32,
    ensures decimal_step::filled(held, start, at) == held[at],
{
}

}
