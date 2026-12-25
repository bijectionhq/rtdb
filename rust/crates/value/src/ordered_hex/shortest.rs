//! Numbers in keys that sort as the numbers do: one digit for the length, then the fewest digits that write the number.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

use super::fixed::push_digit;
#[cfg(verus_keep_ghost)]
use super::fixed::{ascii, digits, extent, spelling};
#[cfg(verus_keep_ghost)]
use crate::lex::{before, before_extends, shared, shifted, smaller};

#[cfg(verus_keep_ghost)]
verus! {

/// How many digits write `value`.
pub open spec fn size(value: u64) -> int
    decreases value,
{
    if value < 16 { 1 } else { 1 + size(value / 16) }
}

pub open spec fn text(value: u64) -> Seq<u8> { seq![ascii(size(value) - 1)] + digits(value, size(value)) }

proof fn sizes(value: u64, most: int)
    requires 1 <= most, value < extent(most),
    ensures 1 <= size(value) <= most, value < extent(size(value)),
    decreases most,
{
    if value < 16 {
        assert(extent(1) == 16) by { reveal_with_fuel(extent, 2); }
    } else {
        assert(extent(most) == 16 * extent(most - 1));
        if most == 1 { assert(extent(0) == 1); }
        sizes(value / 16, most - 1);
        assert(extent(size(value)) == 16 * extent(size(value / 16)));
    }
}

proof fn a_number_is_short(value: u64)
    ensures 1 <= size(value) <= 16, value < extent(size(value)),
{
    assert(extent(16) == 18446744073709551616int) by (compute_only);
    sizes(value, 16);
}

proof fn a_longer_number_is_greater(a: u64, b: u64)
    requires a <= b,
    ensures size(a) <= size(b),
    decreases b,
{
    if b < 16 {} else if a < 16 { a_number_is_short(b); } else { a_longer_number_is_greater(a / 16, b / 16); }
}

proof fn digits_are_sorted(a: u64, b: u64, n: int)
    requires 0 <= n, a < b, b < extent(n),
    ensures before(digits(a, n), digits(b, n)),
    decreases n,
{
    if n == 0 { assert(extent(0) == 1); return; }
    let (left, right) = (digits(a, n), digits(b, n));
    spelling(a, n);
    spelling(b, n);
    assert(left.drop_last() =~= digits(a / 16, n - 1));
    assert(right.drop_last() =~= digits(b / 16, n - 1));
    if a / 16 < b / 16 {
        assert(extent(n) == 16 * extent(n - 1));
        digits_are_sorted(a / 16, b / 16, n - 1);
        before_extends(left, right);
    } else {
        assert(a / 16 == b / 16 && a % 16 < b % 16);
        assert forall|i: int| 0 <= i < n - 1 implies left[i] == right[i] by {
            assert(left.drop_last()[i] == right.drop_last()[i]);
        }
        assert(shared(left, right, n - 1) && smaller(left, right, n - 1));
    }
}

/// The texts sort as the numbers.
pub proof fn sorted(a: u64, b: u64)
    requires a < b,
    ensures before(text(a), text(b)),
{
    a_number_is_short(a);
    a_number_is_short(b);
    a_longer_number_is_greater(a, b);
    if size(a) < size(b) {
        assert(text(a)[0] < text(b)[0]);
        assert(shared(text(a), text(b), 0) && smaller(text(a), text(b), 0));
    } else {
        let n = size(a);
        digits_are_sorted(a, b, n);
        shifted(seq![ascii(n - 1)], digits(a, n), digits(b, n));
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == size(value), 1 <= out <= 16, decreases value))]
fn count(value: u64) -> u8 {
    #[cfg(verus_keep_ghost)]
    proof! { a_number_is_short(value); }
    if value < 16 { 1 } else { 1 + count(value / 16) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures encode_utf8(final(out)@) == encode_utf8(old(out)@) + digits(value, n as int),
    decreases n,
))]
fn push_digits(out: &mut String, value: u64, n: u8) {
    if n == 0 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + digits(value, 0)); }
        return;
    }
    push_digits(out, value / 16, n - 1);
    push_digit(out, (value % 16) as u8);
    #[cfg(verus_keep_ghost)]
    proof! { assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + digits(value, n as int)); }
}

/// Append the text of `value` ([`text`]).
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures encode_utf8(final(out)@) == encode_utf8(old(out)@) + text(value),
))]
pub fn append(out: &mut String, value: u64) {
    let n = count(value);
    push_digit(out, n - 1);
    push_digits(out, value, n);
    #[cfg(verus_keep_ghost)]
    proof! { assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + text(value)); }
}
