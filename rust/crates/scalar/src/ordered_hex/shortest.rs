//! Numbers in keys that sort as the numbers do: one digit for the length, then the fewest digits that write the number.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

use super::fixed::{decode_digits, push_digit, write_digit};
#[cfg(verus_keep_ghost)]
use super::fixed::{ascii, digits, extent, spelling, unique, valid};
#[cfg(verus_keep_ghost)]
use crate::lex::{before, before_extends, shared, shifted, smaller};

#[cfg(verus_keep_ghost)]
verus! {

/// How many digits write `value`.
#[verifier::opaque]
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
    reveal(size);
    if value < 16 {
        assert(extent(1) == 16) by { reveal_with_fuel(extent, 2); }
    } else {
        reveal(extent);
        assert(extent(most) == 16 * extent(most - 1));
        if most == 1 { assert(extent(0) == 1); }
        sizes(value / 16, most - 1);
        assert(extent(size(value)) == 16 * extent(size(value / 16)));
    }
}

proof fn a_number_is_short(value: u64)
    ensures 1 <= size(value) <= 16, value < extent(size(value)),
{
    reveal(extent);
    assert(extent(16) == 18446744073709551616int) by (compute_only);
    sizes(value, 16);
}

proof fn text_size(value: u64)
    ensures 2 <= text(value).len() <= 17, text(value).len() == size(value) + 1,
{
    a_number_is_short(value);
    spelling(value, size(value));
}

pub open spec fn folded(bytes: Seq<u8>) -> Seq<u8> {
    Seq::new(bytes.len(), |i: int| if 65 <= bytes[i] <= 70 { (bytes[i] + 32) as u8 } else { bytes[i] })
}

proof fn a_longer_number_is_greater(a: u64, b: u64)
    requires a <= b,
    ensures size(a) <= size(b),
    decreases b,
{
    reveal(size);
    if b < 16 {} else if a < 16 { a_number_is_short(b); } else { a_longer_number_is_greater(a / 16, b / 16); }
}

proof fn digits_are_sorted(a: u64, b: u64, n: int)
    requires 0 <= n, a < b, b < extent(n),
    ensures before(digits(a, n), digits(b, n)),
    decreases n,
{
    reveal(extent);
    reveal(digits);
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

/// Distinct numbers differ before either spelling ends, even when the keys continue.
pub proof fn sorted_with_tails(a: u64, b: u64, x: Seq<u8>, y: Seq<u8>)
    requires a < b,
    ensures before(text(a) + x, text(b) + y),
{
    sorted(a, b);
    a_number_is_short(a);
    a_number_is_short(b);
    spelling(a, size(a));
    spelling(b, size(b));
    let (left, right) = (text(a), text(b));
    let i = choose|i: int| #[trigger] shared(left, right, i) && smaller(left, right, i);
    if i == left.len() {
        assert(left[0] == right[0]);
        assert(ascii(size(a) - 1) == ascii(size(b) - 1));
        assert(size(a) == size(b));
        assert(false);
    }
    assert forall|j: int| 0 <= j < i implies (left + x)[j] == (right + y)[j] by {
        assert(left[j] == right[j]);
    }
    assert(shared(left + x, right + y, i));
    assert(smaller(left + x, right + y, i));
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == size(value), 1 <= out <= 16, decreases value))]
fn count(value: u64) -> u8 {
    #[cfg(verus_keep_ghost)]
    proof! {
        a_number_is_short(value);
        assert(size(value) == if value < 16 { 1 } else { 1 + size(value / 16) }) by { reveal(size); }
    }
    if value < 16 { 1 } else { 1 + count(value / 16) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures encode_utf8(final(out)@) == encode_utf8(old(out)@) + digits(value, n as int),
    decreases n,
))]
fn push_digits(out: &mut String, value: u64, n: u8) {
    if n == 0 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + digits(value, 0)) by { reveal(digits); } }
        return;
    }
    push_digits(out, value / 16, n - 1);
    push_digit(out, (value % 16) as u8);
    #[cfg(verus_keep_ghost)]
    proof! { assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + digits(value, n as int)) by { reveal(digits); } }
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

/// Write the length and shortest lowercase spelling used in ordered keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures encode_utf8(out@) == text(value)))]
pub fn lex_hex(value: u64) -> String {
    let mut out = String::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ =~= Seq::<char>::empty());
        assert(encode_utf8(out@) =~= Seq::<u8>::empty());
        assert(Seq::<u8>::empty() + text(value) =~= text(value));
    }
    append(&mut out, value);
    out
}

/// The unique number written by `lex_hex`, with exactly its length digit and no padding.
#[allow(clippy::indexing_slicing, reason = "The size check leaves a header and one to sixteen digits.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(value) ==> input@ == text(value),
        forall|v: u64| input@ == #[trigger] text(v) ==> out == Some(v),
))]
pub fn read(input: &[u8]) -> Option<u64> {
    if input.len() < 2 || input.len() > 17 {
        #[cfg(verus_keep_ghost)]
        proof! { assert forall|v: u64| input@ != #[trigger] text(v) by { text_size(v); } }
        return None;
    }
    let tail = &input[1..];
    let parsed = decode_digits(tail);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|v: u64| input@ == #[trigger] text(v) implies
            parsed == Some(v) && input@.len() == size(v) + 1 && input@[0] == ascii(size(v) - 1) by {
            a_number_is_short(v);
            spelling(v, size(v));
            assert(tail@ =~= digits(v, size(v)));
            assert forall|i: int| 0 <= i < tail@.len() implies valid(#[trigger] tail@[i]) by {
                assert(valid(digits(v, size(v))[i]));
            }
            assert(parsed is Some);
            unique(parsed->Some_0, v, size(v));
        }
    }
    let Some(value) = parsed else { return None; };
    let width = count(value);
    if input.len() != width as usize + 1 || input[0] != write_digit(width - 1) { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= seq![input@[0]] + tail@); }
    Some(value)
}

/// The standalone component reader also accepts capitals in either the header or the digits.
#[allow(clippy::indexing_slicing, reason = "The input fits the seventeen-byte scratch array.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(value) ==> folded(input@) == text(value),
        forall|v: u64| folded(input@) == #[trigger] text(v) ==> out == Some(v),
))]
pub fn read_either_case(input: &[u8]) -> Option<u64> {
    if input.len() > 17 {
        #[cfg(verus_keep_ghost)]
        proof! { assert forall|v: u64| folded(input@) != #[trigger] text(v) by { text_size(v); } }
        return None;
    }
    let mut lower = [0u8; 17];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= input.len() <= 17,
            forall|j: int| 0 <= j < i ==> #[trigger] lower@[j] == folded(input@)[j],
        decreases input.len() - i,
    ))]
    while i < input.len() {
        let byte = input[i];
        lower[i] = if b'A' <= byte && byte <= b'F' { byte + 32 } else { byte };
        i += 1;
    }
    let component = &lower[..i];
    #[cfg(verus_keep_ghost)]
    proof! { assert(component@ =~= folded(input@)); }
    read(component)
}
