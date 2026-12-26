//! Laws of the geodesic, buffer, diagnostic, exact sum and expiry page decisions.

use crate::{construction_w29_step as form, diagnostics_w29_step as shape, exact_sum_w29_step as digits, float, local_w29_step as local, offset_w29_step as bounds};
use local::PageEnd;
use shape::Wrapper;
use vstd::prelude::*;

verus! {

/// Two ordinates that are each the same as a third are the same, so no direction is lost through a position between them.
proof fn one_place_is_one_through_another(x: f64, y: f64, z: f64)
    requires form::one_number(x, y), form::one_number(y, z),
    ensures form::one_number(x, z), form::one_number(z, x),
{
    float::in_order(x, y, z);
    float::in_order(z, y, x);
}

/// A larger answer never reserves less.
proof fn a_larger_answer_reserves_no_less(size: int, larger: int)
    requires size <= larger,
    ensures form::capped(size) <= form::capped(larger),
{
}

/// Fewer vertices never reserve more bytes, also where the size stops.
fn fewer_positions_reserve_no_more(fewer: usize, more: usize)
    requires fewer <= more,
{
    let (small, large) = (bounds::ring_bytes(fewer), bounds::ring_bytes(more));
    assert(small <= large);
}

/// A bound that allows no deviation is exceeded by each one above zero.
fn no_bound_is_exceeded_by_any_deviation(budget: f64, deviation: f64)
    requires float::ieee(), float::above(deviation, 0.0f64),
{
    let none = bounds::allows_none(budget);
    let beyond = bounds::exceeds(deviation, budget);
    proof {
        if none {
            float::in_order(budget, 0.0f64, deviation);
            if deviation.ieee_le(budget) { float::in_order(deviation, budget, 0.0f64); }
        }
    }
    assert(none ==> beyond);
}

/// A keyword and a symbol are read as the text that they wrap.
proof fn a_name_keeps_its_text<T, V, L>(text: T, list: Option<L>, value: V)
    ensures
        shape::name(shape::held::<T, V, L>(Wrapper::Keyword, Some(text), list, value)) == Some(text),
        shape::name(shape::held::<T, V, L>(Wrapper::Symbol, Some(text), list, value)) == Some(text),
{
}

/// No wrapper that a tag names is ever read as a name, so a set or a type is no key of a plain map.
proof fn a_tagged_value_is_no_name<T, V, L>(wrapper: Wrapper, text: Option<T>, list: Option<L>, value: V)
    requires wrapper is Set || wrapper is VectorType,
    ensures shape::held::<T, V, L>(wrapper, text, list, value) is Some, shape::name(shape::held::<T, V, L>(wrapper, text, list, value)) is None,
{
}

/// A size of four limbs leaves the sign limb clear, so an addend is below zero only by its own sign.
fn a_size_never_reads_as_negative(product: [u64; 4]) {
    let size = digits::widened(product);
    assert(size@[5] == 0);
}

/// Only a refusal ends a sweep without an answer.
proof fn only_a_refusal_fails_a_sweep<H, R>(end: PageEnd<H, R>)
    ensures local::swept(end) is Err <==> end is Refused, local::swept(end) == Ok::<Option<H>, R>(None) <==> end is Validated,
{
}

}
