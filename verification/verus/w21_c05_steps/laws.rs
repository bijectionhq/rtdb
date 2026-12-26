//! Composition laws for the decisions used by the six production callers.

use crate::{change_step, rollover_step, unit_set_step, upload_step, witness_step};
use vstd::prelude::*;

verus! {

fn the_cut_of_an_image_ignores_the_order_of_drops(
    through: u64, written: Option<u64>, a: u64, b: u64, gen_a: u64, gen_b: u64,
) {
    let first = change_step::image_limit(through, gen_a, a, written);
    let second = change_step::image_limit(through, gen_b, b, written);
    let ab = change_step::image_limit(first, gen_b, b, written);
    let ba = change_step::image_limit(second, gen_a, a, written);
    assert(ab == ba);
    assert(ab <= first && ab <= second);
}

fn an_image_is_shown_before_every_drop(through: u64, written: u64, at: u64)
    requires written < at, written <= through,
{
    let cut = change_step::image_limit(through, at, at, Some(written));
    assert(written <= cut && cut < at && cut <= through);
    let same = change_step::image_limit(through, at, at, Some(at));
    assert(same == through);
}

fn the_end_of_a_feed_ignores_the_order_of_tables(first: Option<u64>, a: u64, b: u64) {
    let x = change_step::earliest(first, a);
    let y = change_step::earliest(first, b);
    let ab = change_step::earliest(Some(x), b);
    let ba = change_step::earliest(Some(y), a);
    assert(ab == ba);
    let stop = change_step::is_past(Some(ab), a);
    assert(stop);
}

fn a_position_is_passed_by_one_page(start: u64, last: u64, next: u64, upper: u64, at: u64)
    requires start < last, last < next, next <= upper, start < at, at <= upper,
{
    let forward = change_step::resumes_at(false, Some(next), Some(last), true);
    let backward = change_step::resumes_at(true, Some(next), Some(last), true);
    assert(forward == Some(last) && backward == Some(next));
    let left = change_step::drops_within(at, at, start, last);
    let right = change_step::drops_within(at, at, last, upper);
    assert(left != right);
    let low = change_step::drops_within(at, at, start, next);
    let high = change_step::drops_within(at, at, next, upper);
    assert(low != high);
}

/// The memory for a decoded command is never less than that for a frame of the same length.
proof fn a_command_takes_no_less_than_its_frame(length: nat)
    ensures upload_step::transport(length as int) <= upload_step::decoded(length as int),
{
}

/// A command that fits leaves room for every shorter one.
proof fn a_shorter_command_fits_too(shorter: nat, longer: nat)
    requires shorter <= longer, upload_step::fits(upload_step::decoded(longer as int)) is Some,
    ensures upload_step::fits(upload_step::decoded(shorter as int)) is Some,
{
}

/// Time that goes on never leads back to an earlier step, also over the epoch.
proof fn steps_never_go_back(one: int, other: int)
    requires one <= other,
    ensures rollover_step::step_at(one) <= rollover_step::step_at(other),
{
}

/// A count that wraps holds the same number in whatever order its parts were added.
proof fn a_wrapped_sum_ignores_the_order_of_its_parts(one: i64, two: i64, three: i64)
    ensures
        i64::MIN <= rollover_step::wrapped(one + two) <= i64::MAX,
        rollover_step::wrapped(rollover_step::wrapped(one + two) + three)
            == rollover_step::wrapped(one + rollover_step::wrapped(two + three)),
{
}

/// What a total grew by, added to what was observed, is the highest total.
proof fn growth_leads_to_the_highest_total(observed: u64, total: u64)
    ensures
        observed + (if total > observed { total - observed } else { 0 }) == rollover_step::larger(observed, total),
{
}

/// A change and its undoing leave a net count as it was.
proof fn an_undone_change_leaves_the_count(count: i128, delta: i128)
    requires witness_step::summed(count as int, delta as int) is Some,
    ensures witness_step::summed(witness_step::summed(count as int, delta as int)->Some_0 as int, -(delta as int)) == Some(count),
{
}

/// Only a higher fingerprint may follow the one that was read, so a set never holds one twice.
proof fn a_read_fingerprint_moves_the_bound(previous: Option<u64>, fingerprint: u64)
    requires unit_set_step::least_after(previous) <= fingerprint,
    ensures unit_set_step::least_after(previous) < unit_set_step::least_after(Some(fingerprint)),
{
}

}
