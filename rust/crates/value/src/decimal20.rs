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
pub open spec fn number(text: Seq<u8>) -> int
    decreases text.len(),
{
    if text.len() == 0 { 0 } else { 10 * number(text.drop_last()) + (text.last() - 48) }
}

/// Ten to the power of `size`.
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
    if size > 0 { extent_is_positive(size - 1); }
}

/// Of two names of one width, the one that comes first spells the smaller number.
pub proof fn number_order(a: Seq<u8>, b: Seq<u8>)
    requires a.len() == b.len(), spelled(a), spelled(b),
    ensures lex::before(a, b) == (number(a) < number(b)), (a == b) == (number(a) == number(b)),
    decreases a.len(),
{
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
            assert(extent(i as int + 1) == 10 * extent(i as int));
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
            assert_eq!(parse(format!("{value:020}").as_bytes()), Some(value));
        }
        for text in ["", "7", "18446744073709551616", "99999999999999999999", "+0000000000000000007", "000000000000000000007", "0000000000000000000a"] {
            assert_eq!(parse(text.as_bytes()), None, "{text}");
        }
    }
}
