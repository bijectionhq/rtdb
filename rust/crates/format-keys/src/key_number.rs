//! The numbers in the names of table files: with the fewest digits, with their length before them, or with a fixed width.
//!
//! Each reader takes exactly the texts that the writer gives, so a number has one text and a text one number.
//! `verification/verus/table_name` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn width(hex: bool) -> int { if hex { 16 } else { 10 } }

pub open spec fn times(value: int, hex: bool) -> int { if hex { 16 * value } else { 10 * value } }

pub open spec fn over(value: int, hex: bool) -> int { if hex { value / 16 } else { value / 10 } }

pub open spec fn last_of(value: int, hex: bool) -> int { if hex { value % 16 } else { value % 10 } }

pub open spec fn digit(value: int) -> u8 { if value < 10 { (48 + value) as u8 } else { (87 + value) as u8 } }

/// What a digit counts, 16 for a byte that is none.
pub open spec fn counts(byte: u8) -> int {
    if 48 <= byte <= 57 { byte - 48 } else if 97 <= byte <= 102 { byte - 87 } else { 16 }
}

pub open spec fn all_digits(text: Seq<u8>, hex: bool) -> bool {
    forall|i: int| 0 <= i < text.len() ==> counts(#[trigger] text[i]) < width(hex)
}

#[verifier::opaque]
pub open spec fn number(text: Seq<u8>, hex: bool) -> int
    decreases text.len(),
{
    if text.len() == 0 { 0 } else { times(number(text.drop_last(), hex), hex) + counts(text.last()) }
}

/// The fewest digits that write `value`.
#[verifier::opaque]
pub open spec fn numeral(value: int, hex: bool) -> Seq<u8>
    decreases value,
{
    if value < width(hex) { seq![digit(value)] } else { numeral(over(value, hex), hex).push(digit(last_of(value, hex))) }
}

/// Digits without a needless zero before them.
pub open spec fn plain(text: Seq<u8>, hex: bool) -> bool {
    text.len() > 0 && all_digits(text, hex) && (text.len() == 1 || text[0] != 48)
}

pub open spec fn power(size: int, hex: bool) -> int
    decreases size,
{
    if size <= 0 { 1 } else { times(power(size - 1, hex), hex) }
}

/// The last `size` decimal digits of `value`.
#[verifier::opaque]
pub open spec fn padded(value: int, size: int) -> Seq<u8>
    decreases size,
{
    if size <= 0 { Seq::empty() } else { padded(value / 10, size - 1).push(digit(value % 10)) }
}

/// A number behind the count of its hexadecimal digits, so that the texts sort as the numbers and each ends by itself.
pub open spec fn counted(value: u64) -> Seq<u8> {
    seq![digit(numeral(value as int, true).len() - 1)] + numeral(value as int, true)
}

pub proof fn a_numeral_is_plain(value: int, hex: bool)
    requires 0 <= value,
    ensures
        plain(numeral(value, hex), hex), number(numeral(value, hex), hex) == value, value > 0 ==> numeral(value, hex)[0] != 48,
    decreases value,
{
    reveal(numeral);
    reveal(number);
    let text = numeral(value, hex);
    if value < width(hex) {
        assert(text.drop_last() =~= Seq::<u8>::empty());
        assert(number(text.drop_last(), hex) == 0);
        assert(counts(text[0]) == value);
    } else {
        let before = numeral(over(value, hex), hex);
        a_numeral_is_plain(over(value, hex), hex);
        assert(text.drop_last() =~= before);
        assert(counts(text.last()) == last_of(value, hex));
        assert forall|i: int| 0 <= i < text.len() implies counts(#[trigger] text[i]) < width(hex) by {
            if i < before.len() { assert(text[i] == before[i]); }
        }
        assert(text[0] == before[0]);
    }
}

pub proof fn a_plain_text_is_the_numeral(text: Seq<u8>, hex: bool)
    requires plain(text, hex),
    ensures
        0 <= number(text, hex), text[0] != 48 ==> number(text, hex) >= 1, text == numeral(number(text, hex), hex),
    decreases text.len(),
{
    reveal(number);
    reveal(numeral);
    let before = text.drop_last();
    let end = counts(text.last());
    assert(digit(end) == text.last() && 0 <= end < width(hex));
    if text.len() == 1 {
        assert(number(before, hex) == 0);
        assert(text =~= seq![digit(end)]);
    } else {
        assert forall|i: int| 0 <= i < before.len() implies counts(#[trigger] before[i]) < width(hex) by {
            assert(before[i] == text[i]);
        }
        assert(before[0] == text[0]);
        a_plain_text_is_the_numeral(before, hex);
        let whole = number(text, hex);
        assert(over(whole, hex) == number(before, hex) && last_of(whole, hex) == end);
        assert(text =~= before.push(text.last()));
    }
}

/// No number has a text that is not plain or that counts too far.
proof fn no_numeral(text: Seq<u8>, hex: bool)
    requires !plain(text, hex) || number(text, hex) > u64::MAX,
    ensures forall|value: u64| text != #[trigger] numeral(value as int, hex),
{
    assert forall|value: u64| text != #[trigger] numeral(value as int, hex) by { a_numeral_is_plain(value as int, hex); }
}

proof fn a_longer_text_counts_no_less(text: Seq<u8>, size: int, hex: bool)
    requires 0 <= size <= text.len(),
    ensures 0 <= number(text.take(size), hex) <= number(text, hex),
    decreases text.len(),
{
    reveal(number);
    if size == text.len() {
        assert(text.take(size) =~= text);
        if size > 0 { a_longer_text_counts_no_less(text.drop_last(), size - 1, hex); }
    } else {
        assert(text.drop_last().take(size) =~= text.take(size));
        a_longer_text_counts_no_less(text.drop_last(), size, hex);
    }
}

pub proof fn a_numeral_is_short(value: int, size: int, hex: bool)
    requires 1 <= size, 0 <= value < power(size, hex),
    ensures 1 <= numeral(value, hex).len() <= size,
    decreases size,
{
    reveal(numeral);
    if value >= width(hex) {
        if size == 1 { assert(power(0, hex) == 1); }
        assert(over(value, hex) < power(size - 1, hex));
        a_numeral_is_short(over(value, hex), size - 1, hex);
    }
}

pub proof fn a_count_is_a_digit(value: u64)
    ensures 1 <= numeral(value as int, true).len() <= 16,
{
    assert(power(16, true) == 18446744073709551616int) by (compute_only);
    a_numeral_is_short(value as int, 16, true);
}

/// Digits of one width count less than the next power.
pub proof fn digits_are_below(text: Seq<u8>)
    requires all_digits(text, false),
    ensures 0 <= number(text, false) < power(text.len() as int, false), text == padded(number(text, false), text.len() as int),
    decreases text.len(),
{
    reveal(number);
    reveal(padded);
    if text.len() == 0 {
        assert(text =~= padded(0, 0));
    } else {
        let before = text.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies counts(#[trigger] before[i]) < 10 by { assert(before[i] == text[i]); }
        digits_are_below(before);
        let end = counts(text.last());
        assert(digit(end) == text.last());
        assert(number(text, false) / 10 == number(before, false) && number(text, false) % 10 == end);
        assert(text =~= before.push(text.last()));
    }
}

pub proof fn padded_digits_count(value: int, size: int)
    requires 0 <= size, 0 <= value < power(size, false),
    ensures padded(value, size).len() == size, all_digits(padded(value, size), false), number(padded(value, size), false) == value,
    decreases size,
{
    reveal(padded);
    reveal(number);
    if size > 0 {
        let (text, before) = (padded(value, size), padded(value / 10, size - 1));
        padded_digits_count(value / 10, size - 1);
        assert(text.drop_last() =~= before);
        assert(counts(text.last()) == value % 10);
        assert forall|i: int| 0 <= i < text.len() implies counts(#[trigger] text[i]) < 10 by {
            if i < size - 1 { assert(text[i] == before[i]); }
        }
    }
}

pub proof fn small_powers()
    ensures
        power(0, false) == 1, power(1, false) == 10, power(2, false) == 100, power(3, false) == 1_000, power(4, false) == 10_000,
{
    reveal_with_fuel(power, 5);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires value < 16, ensures out == digit(value as int)))]
fn digit_of(value: u8) -> u8 { if value < 10 { b'0' + value } else { b'a' - 10 + value } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counts(byte)))]
fn count_of(byte: u8) -> u8 {
    if b'0' <= byte && byte <= b'9' { byte - b'0' } else if b'a' <= byte && byte <= b'f' { byte - b'a' + 10 } else { 16 }
}

/// Writes the fewest digits of `value`.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + numeral(value as int, hex), decreases value))]
pub(crate) fn push_numeral(out: &mut Vec<u8>, value: u64, hex: bool) {
    let (before, last) = if hex { (value / 16, value % 16) } else { (value / 10, value % 10) };
    if before > 0 { push_numeral(out, before, hex); }
    out.push(digit_of(last as u8));
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + numeral(value as int, hex)) by { reveal(numeral); } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == numeral(value as int, true).len(), 1 <= out <= 16,
    decreases value,
))]
fn digit_count(value: u64) -> u8 {
    #[cfg(verus_keep_ghost)]
    proof! {
        a_count_is_a_digit(value);
        reveal(numeral);
    }
    if value < 16 { 1 } else { digit_count(value / 16) + 1 }
}

/// Writes `value` behind the count of its digits.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + counted(value)))]
pub(crate) fn push_counted(out: &mut Vec<u8>, value: u64) {
    out.push(digit_of(digit_count(value) - 1));
    push_numeral(out, value, true);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + counted(value)); }
}

/// Writes the last `size` decimal digits of `value`.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + padded(value as int, size as int), decreases size))]
pub(crate) fn push_padded(out: &mut Vec<u8>, value: u32, size: u8) {
    if size > 0 {
        push_padded(out, value / 10, size - 1);
        out.push(digit_of((value % 10) as u8));
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + padded(value as int, size as int)) by { reveal(padded); } }
}

/// Where the digits that start at `from` end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= text@.len(),
    ensures
        from <= out <= text@.len(), forall|i: int| from <= i < out ==> counts(#[trigger] text@[i]) < 10,
        out < text@.len() ==> counts(text@[out as int]) >= 10,
))]
pub(crate) fn digits_end(text: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant from <= at <= text@.len(), forall|i: int| from <= i < at ==> counts(#[trigger] text@[i]) < 10,
        decreases text@.len() - at,
    ))]
    while at < text.len() && count_of(text[at]) < 10 { at += 1; }
    at
}

/// Where the digits that end before `to` start, but not before `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= to <= text@.len(),
    ensures
        from <= out <= to, forall|i: int| out <= i < to ==> counts(#[trigger] text@[i]) < 10,
        from < out ==> counts(text@[out - 1]) >= 10,
))]
pub(crate) fn digits_start(text: &[u8], from: usize, to: usize) -> usize {
    let mut at = to;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant from <= at <= to <= text@.len(), forall|i: int| at <= i < to ==> counts(#[trigger] text@[i]) < 10,
        decreases at,
    ))]
    while from < at && count_of(text[at - 1]) < 10 { at -= 1; }
    at
}

/// The number that these bytes write with the fewest digits, `None` for bytes that write none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= to <= text@.len(),
    ensures
        out matches Some(value) ==> text@.subrange(from as int, to as int) == numeral(value as int, hex),
        forall|value: u64| text@.subrange(from as int, to as int) == #[trigger] numeral(value as int, hex) ==> out == Some(value),
))]
pub(crate) fn read_numeral(text: &[u8], from: usize, to: usize, hex: bool) -> Option<u64> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = text@.subrange(from as int, to as int); }
    if from == to || (to - from > 1 && text[from] == b'0') {
        #[cfg(verus_keep_ghost)]
        proof! {
            if from < to { assert(whole[0] == 48); }
            no_numeral(whole, hex);
        }
        return None;
    }
    let mut value = 0u64;
    let mut at = from;
    #[cfg(verus_keep_ghost)]
    proof! { assert(number(text@.subrange(from as int, at as int), hex) == 0) by { reveal(number); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to <= text@.len(), whole == text@.subrange(from as int, to as int),
            all_digits(text@.subrange(from as int, at as int), hex),
            value == number(text@.subrange(from as int, at as int), hex),
        decreases to - at,
    ))]
    while at < to {
        let next = count_of(text[at]);
        #[cfg(verus_keep_ghost)]
        proof! {
            let held = text@.subrange(from as int, at as int);
            let more = text@.subrange(from as int, at + 1);
            assert(more =~= held.push(text@[at as int]));
            assert(more.drop_last() =~= held);
            assert(number(more, hex) == times(value as int, hex) + next) by { reveal(number); }
            assert(whole[at - from] == text@[at as int]);
            assert(whole.take(at + 1 - from) =~= more);
        }
        if next >= (if hex { 16 } else { 10 }) {
            #[cfg(verus_keep_ghost)]
            proof! { no_numeral(whole, hex); }
            return None;
        }
        let sum = (if hex { value as u128 * 16 } else { value as u128 * 10 }) + next as u128;
        if sum > u64::MAX as u128 {
            #[cfg(verus_keep_ghost)]
            proof! {
                a_longer_text_counts_no_less(whole, at + 1 - from, hex);
                no_numeral(whole, hex);
            }
            return None;
        }
        value = sum as u64;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(text@.subrange(from as int, at as int) == whole);
        assert(whole.len() > 1 ==> whole[0] != 48);
        a_plain_text_is_the_numeral(whole, hex);
        assert forall|other: u64| whole == #[trigger] numeral(other as int, hex) implies value == other by {
            a_numeral_is_plain(other as int, hex);
        }
    }
    Some(value)
}

/// The number of a few digits of a fixed width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= to <= text@.len(), to - from <= 4, forall|i: int| from <= i < to ==> counts(#[trigger] text@[i]) < 10,
    ensures
        out == number(text@.subrange(from as int, to as int), false), out < power(to - from, false),
        text@.subrange(from as int, to as int) == padded(out as int, to - from),
))]
pub(crate) fn read_padded(text: &[u8], from: usize, to: usize) -> u32 {
    let mut value = 0u32;
    let mut at = from;
    #[cfg(verus_keep_ghost)]
    proof! {
        small_powers();
        assert(number(text@.subrange(from as int, at as int), false) == 0) by { reveal(number); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to <= text@.len(), to - from <= 4, forall|i: int| from <= i < to ==> counts(#[trigger] text@[i]) < 10,
            value == number(text@.subrange(from as int, at as int), false), value < power(at - from, false),
        decreases to - at,
    ))]
    while at < to {
        #[cfg(verus_keep_ghost)]
        proof! {
            let more = text@.subrange(from as int, at + 1);
            assert(more.drop_last() =~= text@.subrange(from as int, at as int));
            assert(more.last() == text@[at as int]);
            assert(number(more, false) == 10 * value + counts(text@[at as int])) by { reveal(number); }
            small_powers();
            let done = at - from;
            assert(done == 0 || done == 1 || done == 2 || done == 3);
            assert(power(done + 1, false) == 10 * power(done, false));
        }
        value = value * 10 + count_of(text[at]) as u32;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let whole = text@.subrange(from as int, to as int);
        assert forall|i: int| 0 <= i < whole.len() implies counts(#[trigger] whole[i]) < 10 by { assert(whole[i] == text@[from + i]); }
        digits_are_below(whole);
    }
    value
}

/// The number at `at` that has its count before it, and where it ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some((value, end)) ==> at < end <= text@.len()
            && text@.skip(at as int) == counted(value) + text@.skip(end as int),
        forall|value: u64, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (counted(value) + rest)
            ==> (out matches Some((read, end)) && read == value && text@.skip(end as int) == rest),
))]
pub(crate) fn read_counted(text: &[u8], at: usize) -> Option<(u64, usize)> {
    #[cfg(verus_keep_ghost)]
    proof! {
        // Where the text has a number here, its count and its digits stand here.
        assert forall|value: u64, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (counted(value) + rest) implies
            at < text@.len() && counts(text@[at as int]) == numeral(value as int, true).len() - 1
            && numeral(value as int, true).len() <= 16
            && at + 1 + numeral(value as int, true).len() <= text@.len()
            && text@.subrange(at + 1, at + 1 + numeral(value as int, true).len()) == numeral(value as int, true)
            && text@.skip(at + 1 + numeral(value as int, true).len()) == rest by {
            let (tail, own) = (text@.skip(at as int), numeral(value as int, true));
            a_count_is_a_digit(value);
            assert(tail.len() == 1 + own.len() + rest.len());
            assert(tail[0] == digit(own.len() - 1) && tail[0] == text@[at as int]);
            assert(text@.subrange(at + 1, at + 1 + own.len()) =~= own) by {
                assert forall|i: int| 0 <= i < own.len() implies text@[at + 1 + i] == own[i] by { assert(tail[1 + i] == own[i]); }
            }
            assert(text@.skip(at + 1 + own.len()) =~= rest) by {
                assert forall|i: int| 0 <= i < rest.len() implies text@[at + 1 + own.len() + i] == rest[i] by {
                    assert(tail[1 + own.len() + i] == rest[i]);
                }
            }
        }
    }
    if at >= text.len() { return None; }
    let count = count_of(text[at]) as usize;
    if count >= 16 || text.len() - at - 1 < count + 1 { return None; }
    let end = at + 1 + count + 1;
    let value = match read_numeral(text, at + 1, end, true) { Some(value) => value, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        let own = numeral(value as int, true);
        assert(own.len() == count + 1);
        assert(digit(counts(text@[at as int])) == text@[at as int]);
        assert(text@.skip(at as int) =~= counted(value) + text@.skip(end as int)) by {
            assert forall|i: int| 0 <= i < own.len() implies text@[at + 1 + i] == own[i] by {
                assert(text@.subrange(at + 1, end as int)[i] == own[i]);
            }
        }
    }
    Some((value, end))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_number_has_one_text() {
        for value in [0, 1, 9, 10, 15, 16, 255, 1 << 40, u64::MAX] {
            let mut text = Vec::new();
            push_counted(&mut text, value);
            assert_eq!(text, rtdb_storage_encoding::ordered_hex::lex_hex(value).into_bytes());
            assert_eq!(read_counted(&text, 0), Some((value, text.len())));
            let mut text = Vec::new();
            push_numeral(&mut text, value, false);
            assert_eq!(text, value.to_string().into_bytes());
            assert_eq!(read_numeral(&text, 0, text.len(), false), Some(value));
        }
        for bad in ["", "0", "100", "0A", "1f", "g0", "f0000000000000001"] { assert_eq!(read_counted(bad.as_bytes(), 0), None, "{bad}"); }
        for bad in ["", "00", "01", "a", "18446744073709551616"] { assert_eq!(read_numeral(bad.as_bytes(), 0, bad.len(), false), None, "{bad}"); }
    }
}
