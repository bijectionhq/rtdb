//! Composition laws for the decisions used by the six production callers.

use crate::{engine_step, fences_step, pages_step, prepared_step, row_deadlines_step, text_step};
use vstd::prelude::*;

verus! {

/// A split commit requires a cursor after the last fragment, even if it spent only one slot.
fn fragment_cursor(shown: usize, fragments: usize, held: usize, at: u64, through: u64, key: u64) {
    let prefix = pages_step::take_delivery(shown, 1, fragments, held);
    if let Some((end, left)) = prefix {
        assert(left == 0 && shown < end);
        let tail = pages_step::Tail { at, shown: end, held, delivery: Some(key) };
        let resume = pages_step::prefix_end(1, 2, through, Some(tail));
        assert(resume == Some((at, if end < held { Some(key) } else { None })));
        let more = pages_step::take_delivery(end, left, 1, held);
        assert(more is None);
    }
}

/// The sealed reply gets a fresh transport check even if its groups fit the caller's budget.
fn sealed_delivery_budget(count: usize, groups: usize, requested: usize, reply: usize, transport: usize)
    requires count <= u32::MAX, groups <= requested, groups <= transport,
{
    let prepared = pages_step::delivery_budget(count, groups, requested, transport);
    assert(prepared is Fits);
    let sealed = pages_step::delivery_budget(count, reply, transport, transport);
    assert(sealed is Fits <==> reply <= transport);
    assert(sealed is TooLarge <==> reply > transport && count <= 1);
    if let pages_step::DeliveryBudget::Retry(next) = sealed {
        assert(0 < next < count && next <= u32::MAX);
        assert(2 * next <= count < 2 * next + 2);
    }
}

/// Every shrinking byte retry must take its cursor from the new prefix.
fn retry_end<D>(count: usize, bytes: usize, target: usize, through: u64, at: u64, shown: usize, held: usize, delivery: D)
    requires 0 < shown <= held,
{
    let budget = pages_step::delivery_budget(count, bytes, target, target);
    if let pages_step::DeliveryBudget::Retry(next) = budget {
        let tail = pages_step::Tail { at, shown, held, delivery: Some(delivery) };
        let end = pages_step::prefix_end(next, count, through, Some(tail));
        assert(end == Some((at, if shown < held { Some(delivery) } else { None })));
        let missing = pages_step::Tail::<D> { at, shown, held, delivery: None };
        let without = pages_step::prefix_end(next, count, through, Some(missing));
        assert(without is None <==> shown < held);
    }
}

/// The order in which a page reads its tables does not change where it ends.
proof fn a_page_end_ignores_the_order(held: Option<u64>, one: u64, other: u64)
    ensures
        pages_step::earlier(Some(pages_step::earlier(held, one)), other)
            == pages_step::earlier(Some(pages_step::earlier(held, other)), one),
{
}

/// A page of rows that also waits for a restore still ends at its own cut.
proof fn a_restore_never_shortens_a_page(cut: u64, restored_at: Option<u64>)
    ensures
        row_deadlines_step::position_after(cut, restored_at) >= cut,
        pages_step::earlier(Some(row_deadlines_step::position_after(cut, restored_at)), cut) == cut,
{
}

/// A cursor that stands past a restore is not moved by the same restore again.
proof fn a_restore_moves_a_cursor_once(cut: u64, restored_at: Option<u64>)
    ensures
        row_deadlines_step::position_after(row_deadlines_step::position_after(cut, restored_at), restored_at)
            == row_deadlines_step::position_after(cut, restored_at),
{
}

/// A page shows what opens its cut exactly where it states a cut.
proof fn a_stated_cut_is_opened(raw: bool, cut: u64)
    ensures row_deadlines_step::opens_cut(raw, cut) <==> row_deadlines_step::stated_cut(raw, cut) > 0,
{
}

/// What is known of the samples under an edit does not depend on the order in which they are seen.
proof fn covered_samples_ignore_the_order(covered: engine_step::Covered, one: bool, other: bool)
    ensures
        engine_step::sees(engine_step::sees(covered, one), other) == engine_step::sees(engine_step::sees(covered, other), one),
{
}

/// A sample that was seen says one thing at least, and nothing that was seen is forgotten.
proof fn a_seen_sample_stays_known(covered: engine_step::Covered, erased: bool)
    ensures
        engine_step::sees(covered, erased).stands || engine_step::sees(covered, erased).reached,
        covered.stands ==> engine_step::sees(covered, erased).stands,
        covered.reached ==> engine_step::sees(covered, erased).reached,
{
}

/// Two slices that meet at an end share no instant.
proof fn adjacent_slices_are_disjoint(from: i64, between: i64, to: Option<i64>, at: i64)
    ensures !(engine_step::within(from, Some(between), at) && engine_step::within(between, to, at)),
{
}

/// The incarnation of a restored database is a new one until the last.
proof fn a_restore_changes_the_incarnation(held: u64)
    ensures
        engine_step::following(held) >= held,
        engine_step::following(held) == held <==> held == u64::MAX,
{
}

/// A charge that is capped at each step is the charge that is capped once.
proof fn capped_charges_add_up(one: int, two: int, three: int)
    requires 0 <= one, 0 <= two, 0 <= three,
    ensures
        prepared_step::capped(prepared_step::capped(one + two) + three) == prepared_step::capped(one + two + three),
        prepared_step::capped(one) <= prepared_step::capped(one + two),
{
}

/// No text says both true and false.
proof fn a_boolean_word_says_one_thing(text: Seq<u8>)
    ensures !(text_step::says_true(text) && text_step::says_false(text)),
{
}

/// A text with the word for infinity is not the one for what is no number.
proof fn an_infinity_is_a_number(text: Seq<u8>, at: int)
    requires at >= 0, text_step::infinity_at(text, at),
    ensures !text_step::not_a_number(text),
{
}

/// Both written forms of a byte hold every value that they state.
proof fn written_digits_fit_a_byte(high: u8, middle: u8, low: u8)
    ensures
        text_step::octal(high, middle, low) ==> 0 <= text_step::octal_value(high, middle, low) <= 255,
        text_step::hex_value(high) >= 0 && text_step::hex_value(low) >= 0
            ==> 0 <= text_step::hex_value(high) * 16 + text_step::hex_value(low) <= 255,
{
}

/// The end of the identifiers is the only one without bytes, where no lineage ends at the empty identifier.
proof fn only_the_last_end_is_empty(upper: Option<&[u8]>)
    ensures fences_step::end_bytes(upper).len() == 0 <==> (upper matches Some(bytes) ==> bytes@.len() == 0),
{
}

} // verus!
