//! Composition laws for the decisions used by the six production callers.

use crate::{alp_step, bound_step, certificate_step, conform_step, query_step};
use vstd::prelude::*;

verus! {

/// At a tied family revision only the certified digest admits the inclusive first instant.
/// No family can use the exclusive expiry as its witness.
fn recovery_family_witness(
    route: certificate_step::Route<'_>, checked: certificate_step::Family<'_>, certified: certificate_step::Family<'_>,
    start: i64, expires: i64,
)
    requires start < expires, checked.revision == certified.revision,
{
    let first = certificate_step::attested_time((1, 1), route, route, checked, certified, (start, expires), start);
    let after = certificate_step::attested_time((1, 1), route, route, checked, certified, (start, expires), expires);
    assert(first == Some(start) <==> checked.digest@ == certified.digest@);
    assert(after is None);
}

/// Charging more subjects cannot release a reservation, including when either product overflows.
fn more_masks_are_charged_no_less(subjects: usize, more: usize, size: usize)
    requires subjects <= more,
{
    let before = crate::census_step::masks_bytes(subjects, size);
    let after = crate::census_step::masks_bytes(more, size);
    proof {
        vstd::arithmetic::mul::lemma_mul_inequality(subjects as int, more as int, size as int);
        assert(subjects * size <= more * size);
    }
    assert(before <= after);
    assert(before == usize::MAX ==> after == usize::MAX);
    assert(after < usize::MAX ==> before == subjects * size && after == more * size);
}

/// Missing evidence cannot excuse a live expiry entry at either stage.
fn unread_expiry_survives_without_a_root(live: usize) {
    let unread = crate::census_step::holds_unread(false, live);
    let absent = crate::census_step::holds_without_root(live);
    let review = crate::census_step::may_reach(None);
    assert(review);
    assert(unread == absent);
    assert(live > 0 ==> unread);
}

/// A token that was sealed later, or lives longer, never lapses earlier.
proof fn a_later_token_lapses_no_earlier(now: int, later: int, ttl: int, longer: int)
    requires now <= later, ttl <= longer,
    ensures query_step::lapse(now, ttl) <= query_step::lapse(later, longer),
{
}

/// A token never lapses before the moment it was sealed at.
proof fn a_token_outlives_its_seal(now: i64, ttl: u128)
    ensures query_step::lapse(now as int, ttl as int) >= now,
{
}

/// A schema that has room for a field had room before it.
proof fn a_schema_with_a_field_had_room_without_it(held: usize, size: usize)
    requires conform_step::addressed(held + size * 4) is Some,
    ensures
        conform_step::addressed(held as int) == Some(held),
        conform_step::addressed(held + size * 4)->0 >= held,
{
}

/// No scalar is stored in the signed one of its width twice: what is stored is signed.
proof fn a_stored_scalar_is_stored_as_it_is(declared: conform_step::Whole, stored: conform_step::Whole, next: conform_step::Whole)
    requires conform_step::holds_bits(declared, stored),
    ensures !conform_step::holds_bits(stored, next),
{
}

/// A longer range ends no earlier in any page.
proof fn a_later_row_is_no_earlier_in_a_page(at: int, later: int, start: int, rows: int)
    requires at <= later, 0 <= rows,
    ensures 0 <= alp_step::in_page(at, start, rows) <= alp_step::in_page(later, start, rows) <= rows,
{
}

/// Two pages that follow each other hold each row before `at` once.
proof fn pages_in_a_row_hold_each_row_once(at: int, start: int, one: int, other: int)
    requires 0 <= one, 0 <= other,
    ensures
        alp_step::in_page(at, start, one) + alp_step::in_page(at, start + one, other)
            == alp_step::in_page(at, start, one + other),
{
}

/// A counter that stays at the last number does not depend on the order of its parts.
proof fn a_counter_ignores_the_order_of_its_parts(total: u64, one: u64, other: u64)
    ensures
        bound_step::at_most_all(bound_step::at_most_all(total + one) + other)
            == bound_step::at_most_all(bound_step::at_most_all(total + other) + one),
{
}

/// A cut that a bucket covers was passed before the bucket expires.
proof fn a_covered_cut_is_before_the_expiry(cut: i64, start: i64, at: i64, end: i64, expires: i64)
    requires certificate_step::covers(cut, start, at, end, expires),
    ensures cut < expires, start < expires,
{
}

/// A bucket that covers a cut covers each earlier one.
proof fn a_bucket_covers_each_earlier_cut(cut: i64, earlier: i64, start: i64, at: i64, end: i64, expires: i64)
    requires certificate_step::covers(cut, start, at, end, expires), earlier <= cut,
    ensures certificate_step::covers(earlier, start, at, end, expires),
{
}


}
