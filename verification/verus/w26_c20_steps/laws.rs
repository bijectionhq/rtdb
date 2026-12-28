//! Composition of the production steps at their callers' boundaries.

use crate::{earliest_end, incidents_step, keeper_premises_step, keeper_time_step, rows_only_step, lifetime_step};
use vstd::prelude::*;

verus! {

proof fn a_published_identity_is_reused(id: u128, saved: u128)
    requires lifetime_step::publication::<u128, ()>(id, Ok(())) == Ok(saved),
    ensures lifetime_step::recovery(Some(Some(saved))) == lifetime_step::Lifetime::Reuse(id),
{
}

fn copy_charges_do_not_depend_on_row_order(field: usize, rows: usize, a: usize, b: usize) {
    if let Some(base) = rows_only_step::base_charge(field, rows) {
        let ab = match rows_only_step::add_estimate(base, a) {
            Some(first) => rows_only_step::add_estimate(first, b),
            None => None,
        };
        let ba = match rows_only_step::add_estimate(base, b) {
            Some(first) => rows_only_step::add_estimate(first, a),
            None => None,
        };
        assert(ab == ba);
        assert(ab is Some <==> base + a + b <= usize::MAX);
    }
}

proof fn the_fallback_follows_every_registered_key(keys: usize, count: usize)
    requires incidents_step::slots(keys) == Some(count),
    ensures count > 0, incidents_step::last(count) == keys,
{
}

proof fn registration_overhead_is_part_of_the_charge(count: usize, size: usize, bytes: usize, total: usize)
    requires
        incidents_step::storage(count, size) == Some(bytes),
        incidents_step::charged(bytes) == Some(total),
    ensures total == count * size + 256,
{
}

proof fn each_wall_reading_keeps_its_label(names: (u8, u8), gap: (i64, i64))
    ensures keeper_premises_step::ordered(
        keeper_premises_step::reading(true, names, gap),
        keeper_premises_step::reading(false, names, gap),
    ) == seq![(names.0, gap.0), (names.1, gap.1)],
{
}

fn a_wall_clock_is_never_both_behind_and_ahead(before: i64, after: i64, lower: i64, upper: i64)
    requires before <= after, lower <= upper,
{
    let error = keeper_time_step::wall_error(before, after, lower, upper);
    assert(error.behind_us == 0 || error.ahead_us == 0);
}

fn the_order_of_two_rounds_does_not_change_what_has_passed(held: Option<i64>, a: i64, b: i64) {
    let ab = keeper_time_step::raised(Some(keeper_time_step::raised(held, a)), b);
    let ba = keeper_time_step::raised(Some(keeper_time_step::raised(held, b)), a);
    assert(ab == ba);
    assert(ab >= a && ab >= b);
}

fn a_fixed_window_ends_strictly_after_mint(mint: i64, window: u64)
    requires window > 0,
{
    if let Some(end) = earliest_end::fixed_expiry(mint, window) {
        let finite = earliest_end::finite(end);
        assert(finite && end > mint);
        assert(end as int == mint as int + window as int);
    }
}

fn a_larger_window_cannot_recover_an_overflow(mint: i64, first: u64, larger: u64)
    requires first <= larger,
{
    let before = earliest_end::fixed_expiry(mint, first);
    let after = earliest_end::fixed_expiry(mint, larger);
    assert(mint as int + first as int >= i64::MAX as int ==> before is None && after is None);
    assert(earliest_end::finite_spec(mint) && before is None ==> after is None);
}

}
