#![allow(unexpected_cfgs)]

//! A number written with twenty decimal digits, as it stands in the names of stored objects.
//!
//! A store lists objects by the bytes of their names. With one fixed width the names of two positions stand in the order of
//! the positions, and each position has one name. The Verus area `decimal20` mounts this file.

#[cfg(verus_keep_ghost)]
use crate::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn spelled(text: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < text.len() ==> 48 <= #[trigger] text[i] <= 57
}

/// The number that the digits spell, the first highest.
#[verifier::opaque]
pub open spec fn number(text: Seq<u8>) -> int
    decreases text.len(),
{
    if text.len() == 0 { 0 } else { 10 * number(text.drop_last()) + (text.last() - 48) }
}

/// Ten to the power of `size`.
#[verifier::opaque]
pub open spec fn extent(size: int) -> int
    decreases size,
{
    if size <= 0 { 1 } else { 10 * extent(size - 1) }
}

proof fn room(size: int)
    requires 0 <= size <= 20,
    ensures extent(size) <= 100000000000000000000int,
    decreases 20 - size,
{
    reveal(extent);
    if size == 20 {
        assert(extent(20) == 100000000000000000000int) by (compute_only);
    } else {
        room(size + 1);
        assert(extent(size + 1) == 10 * extent(size));
        extent_is_positive(size);
    }
}

proof fn extent_is_positive(size: int)
    ensures extent(size) >= 1,
    decreases size,
{
    reveal(extent);
    if size > 0 { extent_is_positive(size - 1); }
}

/// Of two names of one width, the one that comes first spells the smaller number.
pub proof fn number_order(a: Seq<u8>, b: Seq<u8>)
    requires a.len() == b.len(), spelled(a), spelled(b),
    ensures lex::before(a, b) == (number(a) < number(b)), (a == b) == (number(a) == number(b)),
    decreases a.len(),
{
    reveal(number);
    lex::order(a, b);
    if a.len() == 0 {
        assert(a =~= b);
    } else {
        let (x, y) = (a.drop_last(), b.drop_last());
        let end = a.len() - 1;
        assert forall|i: int| 0 <= i < end implies 48 <= #[trigger] x[i] <= 57 by { assert(x[i] == a[i]); }
        assert forall|i: int| 0 <= i < end implies 48 <= #[trigger] y[i] <= 57 by { assert(y[i] == b[i]); }
        assert(48 <= a[end] <= 57 && 48 <= b[end] <= 57);
        number_order(x, y);
        lex::order(x, y);
        if x == y {
            assert forall|i: int| 0 <= i < end implies a[i] == b[i] by { assert(x[i] == y[i]); }
            assert(lex::shared(a, b, end));
            if a[end] == b[end] { assert(a =~= b); } else { lex::first_difference(a, b, end); }
        } else if lex::before(x, y) {
            lex::before_extends(a, b);
        } else {
            lex::before_extends(b, a);
        }
    }
}

/// The last `size` digits of `value`.
#[verifier::opaque]
pub open spec fn digits(value: int, size: int) -> Seq<u8>
    decreases size,
{
    if size <= 0 { Seq::empty() } else { digits(value / 10, size - 1).push((48 + value % 10) as u8) }
}

proof fn digits_spell(value: int, size: int)
    requires 0 <= size, 0 <= value < extent(size),
    ensures digits(value, size).len() == size, spelled(digits(value, size)), number(digits(value, size)) == value,
    decreases size,
{
    reveal(digits);
    reveal(number);
    reveal(extent);
    if size > 0 {
        let before = digits(value / 10, size - 1);
        let text = digits(value, size);
        assert(extent(size) == 10 * extent(size - 1));
        digits_spell(value / 10, size - 1);
        assert(text.drop_last() =~= before);
        assert(text.last() == (48 + value % 10) as u8);
        assert forall|i: int| 0 <= i < text.len() implies 48 <= #[trigger] text[i] <= 57 by {
            if i < size - 1 { assert(text[i] == before[i]); }
        }
    }
}

/// The twenty digits that a name has for a number, and that they spell it.
pub proof fn text_of_a_number(value: u64)
    ensures
        digits(value as int, 20).len() == 20, spelled(digits(value as int, 20)), number(digits(value as int, 20)) == value,
{
    reveal(extent);
    assert(extent(20) == 100000000000000000000int) by (compute_only);
    digits_spell(value as int, 20);
}

/// Twenty digits that spell a number are the ones that a name has for it.
pub proof fn one_text(text: Seq<u8>, value: u64)
    requires text.len() == 20, spelled(text), number(text) == value,
    ensures text == digits(value as int, 20),
{
    text_of_a_number(value);
    number_order(text, digits(value as int, 20));
}

}

/// The twenty digits of `value`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == digits(value as int, 20)))]
pub fn encode(value: u64) -> [u8; 20] {
    let mut out = [0u8; 20];
    let mut rest = value;
    let mut n = 20usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(digits(rest as int, 20) + out@.skip(20) =~= digits(value as int, 20)); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant n <= 20, digits(rest as int, n as int) + out@.skip(n as int) == digits(value as int, 20),
        decreases n,
    ))]
    while n > 0 {
        let byte = b'0' + (rest % 10) as u8;
        n -= 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(byte == (48 + rest as int % 10) as u8);
            assert(digits(rest as int, n as int + 1) == digits(rest as int / 10, n as int).push(byte)) by {
                reveal(digits);
            }
            assert(digits(value as int, 20) =~= digits(rest as int / 10, n as int) + out@.update(n as int, byte).skip(n as int));
        }
        out[n] = byte;
        rest /= 10;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digits(rest as int, 0) + out@.skip(0) =~= out@) by { reveal(digits); } }
    out
}

/// The number that twenty decimal digits spell. None for any other text and for a number beyond 64 bits, whose name would
/// sort after every name in use.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (text@.len() == 20 && spelled(text@) && number(text@) <= u64::MAX),
        out matches Some(value) ==> value == number(text@),
))]
pub fn parse(text: &[u8]) -> Option<u64> {
    if text.len() != 20 { return None; }
    let mut value = 0u128;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(number(text@.take(0)) == 0) by { reveal(number); }
        assert(extent(0) == 1) by { reveal(extent); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            text@.len() == 20, i <= 20,
            value == number(text@.take(i as int)), value < extent(i as int),
            forall|j: int| 0 <= j < i ==> 48 <= #[trigger] text@[j] <= 57,
        decreases 20 - i,
    ))]
    while i < 20 {
        let byte = text[i];
        if byte < b'0' || b'9' < byte {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!spelled(text@)) by { assert(text@[i as int] == byte); } }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = text@.take(i as int + 1);
            assert(next.drop_last() =~= text@.take(i as int));
            assert(next.last() == byte);
            assert(number(next) == 10 * number(text@.take(i as int)) + (byte - 48)) by { reveal(number); }
            assert(extent(i as int + 1) == 10 * extent(i as int)) by { reveal(extent); }
            room(i as int + 1);
        }
        value = value * 10 + (byte - b'0') as u128;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@.take(20) =~= text@); }
    if value <= u64::MAX as u128 { Some(value as u64) } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_of_another_width_or_beyond_the_range_is_no_number() {
        for value in [0, 1, 9, 10, 1 << 63, u64::MAX] {
            assert_eq!(encode(value), format!("{value:020}").as_bytes());
            assert_eq!(parse(&encode(value)), Some(value));
        }
        for text in ["", "7", "18446744073709551616", "99999999999999999999", "+0000000000000000007", "000000000000000000007", "0000000000000000000a"] {
            assert_eq!(parse(text.as_bytes()), None, "{text}");
        }
    }
}
