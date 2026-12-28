//! Consequences of composing the field, queue, interval and retention decisions.

use crate::{appender_step, fingerprint_step, key_step, write_intent_step, scoped_hold_step, unread_step};
use vstd::prelude::*;

verus! {

fn a_new_owner_needs_a_fresh_fence(held: Option<u128>, first: u128, next: u128, tag: u64)
    requires first != next,
{
    let before = appender_step::acquisition(true, first, Some((held, tag)));
    let after = appender_step::acquisition(true, next, Some((held, tag)));
    let moved = appender_step::acquisition(false, first, Some((held, tag)));
    assert(before is Held ==> after == appender_step::Acquisition::Fence(tag));
    assert(moved is Moved);
}

fn a_verb_tells_its_write(one: write_intent_step::ArrowDocumentWrite, other: write_intent_step::ArrowDocumentWrite) {
    let first = write_intent_step::document_verb(one);
    let second = write_intent_step::document_verb(other);
    assert((first == second) == (one == other));
}

proof fn decoded_singleton_preserves_the_document_count(
    verb: write_intent_step::IntentVerb, from: Option<i64>, to: Option<i64>, count: usize,
)
    requires write_intent_step::single(count as int),
    ensures write_intent_step::fields(verb, from, to, count)
        == write_intent_step::fields(verb, from, to, 1),
{
}

proof fn a_retry_consumes_exactly_one_attempt(left: usize, rest: usize)
    requires appender_step::take_next(left) == Some(rest),
    ensures
        rest < left,
        appender_step::can_retry(rest) <==> left > 1,
        appender_step::take_next(rest) is None <==> left == 1,
{
}

proof fn a_settlement_never_retires_a_pool(reply: appender_step::Reply)
    requires reply is Settled,
    ensures appender_step::retired(reply) is None,
{
}

proof fn coverage_survives_two_narrowings(
    low: u64, high: u64, from: u64, through: u64, start: u64, end: u64,
)
    requires
        unread_step::contains_range(low, high, from, through),
        unread_step::contains_range(from, through, start, end),
    ensures unread_step::contains_range(low, high, start, end),
{
}

proof fn a_new_relative_invalidates_a_repeat(recorded: u64, end: u64)
    ensures unread_step::needs_write(Some(unread_step::same_pass(recorded, end, false))),
{
}

proof fn a_present_digest_cannot_encode_absence(field: Option<Vec<u8>>, digest: [u8; 32])
    requires fingerprint_step::optional(field, Some(digest)),
    ensures
        fingerprint_step::encoded(field, digest@),
        !fingerprint_step::optional(field, None),
{
}

proof fn listing_a_child_uses_the_qualified_path(base: Option<u64>, child: u64)
    ensures key_step::listing(base, Some(child)) == Some(key_step::qualified(base, child)),
{
}

proof fn a_directory_delimiter_can_be_counted_before_the_suffix(base: usize, suffix: usize)
    ensures key_step::capped(key_step::capped(base as int + 1) + suffix as int)
        == key_step::capped(base as int + 1 + suffix as int),
{
}

proof fn holds_on_different_databases_never_share_a_view(
    a: u128, b: u128, position: u64, now: i64, expiry: i64,
)
    requires a != b,
    ensures !scoped_hold_step::usable(now, expiry, scoped_hold_step::same_cut((a, position), (b, position))),
{
}

proof fn floor_selection_ignores_iteration_order(previous: Option<i64>, a: i64, b: i64)
    ensures scoped_hold_step::floor_of(Some(scoped_hold_step::floor_of(previous, a)), b)
        == scoped_hold_step::floor_of(Some(scoped_hold_step::floor_of(previous, b)), a),
{
}

}
