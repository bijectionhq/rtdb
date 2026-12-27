//! Erase routing, aggregation of bucket silence, and the digits of a ring position.

use crate::key_home_w42_step::longest;
use crate::registers_w42_step::{digit, encoded};
use vstd::prelude::*;

verus! {

fn a_pool_review_always_keeps_its_database<T>(work: crate::due_step::Evidence<T, ()>) {
    let (kind, rewrite, _) = crate::due_step::evidence_fields(work);
    assert(kind is Review ==> rewrite is None);
}

fn a_rewrite_keeps_its_issuer_at_the_reader<T>(issuer: T) {
    let work = crate::due_step::Evidence::<T, ()>::Rewrite(issuer);
    let (kind, rewrite, _) = crate::due_step::evidence_fields(work);
    assert(kind is Rewrite && rewrite == Some(issuer));
}

proof fn the_longest_silence_is_independent_of_bucket_order(
    held: (u64, u32), one: (u64, u32), other: (u64, u32),
)
    ensures longest(longest(held, one), other) == longest(longest(held, other), one),
{
}

proof fn a_zero_reading_never_shortens_the_longest_silence(held: (u64, u32))
    ensures longest(held, (0, 0)) == held, longest((0, 0), held) == held,
{
}

proof fn equal_digits_name_equal_nibbles(a: int, b: int)
    requires 0 <= a < 16, 0 <= b < 16, digit(a) == digit(b),
    ensures a == b,
{
}

proof fn equal_digit_pairs_name_equal_prefix_bytes(a: u8, b: u8)
    requires encoded(a) == encoded(b),
    ensures a == b,
{
    equal_digits_name_equal_nibbles(a as int / 16, b as int / 16);
    equal_digits_name_equal_nibbles(a as int % 16, b as int % 16);
}

}
