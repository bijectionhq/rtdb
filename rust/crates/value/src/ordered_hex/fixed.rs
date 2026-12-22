//! Fixed-width lowercase hexadecimal for physical key components.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn ascii(value: int) -> u8 {
        if value < 10 { (48 + value) as u8 } else { (87 + value) as u8 }
    }

    pub open spec fn valid(byte: u8) -> bool {
        48 <= byte <= 57 || 97 <= byte <= 102
    }

    pub open spec fn digits(value: u64, size: int) -> Seq<u8>
        decreases size,
    {
        if size <= 0 { Seq::empty() }
        else { digits(value / 16, size - 1).push(ascii((value % 16) as int)) }
    }

    pub open spec fn extent(size: int) -> int
        decreases size,
    {
        if size <= 0 { 1 } else { 16 * extent(size - 1) }
    }

    proof fn room(size: int)
        requires 0 <= size <= 16,
        ensures extent(size) <= 18446744073709551616int,
        decreases 16 - size,
    {
        if size == 16 {
            assert(extent(16) == 18446744073709551616int) by (compute_only);
        } else {
            room(size + 1);
            assert(extent(size + 1) == 16 * extent(size));
        }
    }

    proof fn unique(a: u64, b: u64, size: int)
        requires size >= 0, a < extent(size), b < extent(size), digits(a, size) == digits(b, size),
        ensures a == b,
        decreases size,
    {
        if size > 0 {
            let text = digits(a, size);
            assert(text.drop_last() =~= digits(a / 16, size - 1));
            assert(text.drop_last() =~= digits(b / 16, size - 1));
            assert(text.last() == ascii((a % 16) as int));
            assert(text.last() == ascii((b % 16) as int));
            assert(a % 16 == b % 16);
            unique(a / 16, b / 16, size - 1);
        }
    }

    pub proof fn spelling(value: u64, size: int)
        requires 0 <= size,
        ensures
            digits(value, size).len() == size,
            forall|i: int| 0 <= i < size ==> valid(#[trigger] digits(value, size)[i]),
        decreases size,
    {
        if size > 0 {
            spelling(value / 16, size - 1);
            let digit = ascii(value as int % 16);
            assert(valid(digit));
            assert forall|i: int| 0 <= i < size implies valid(#[trigger] digits(value, size)[i]) by {
                if i < size - 1 {
                    assert(digits(value, size)[i] == digits(value / 16, size - 1)[i]);
                }
            }
        }
    }

    pub proof fn same(a: u64, b: u64)
        requires digits(a, 16) == digits(b, 16),
        ensures a == b,
    {
        assert(extent(16) == 18446744073709551616int) by (compute_only);
        unique(a, b, 16);
    }
    pub open spec fn hex(bytes: Seq<u8>) -> Seq<u8>
        decreases bytes.len(),
    {
        if bytes.len() == 0 { Seq::empty() }
        else { hex(bytes.drop_last()).push(ascii(bytes.last() as int / 16)).push(ascii(bytes.last() as int % 16)) }
    }

    pub proof fn width(bytes: Seq<u8>)
        ensures hex(bytes).len() == 2 * bytes.len(),
        decreases bytes.len(),
    {
        if bytes.len() > 0 { width(bytes.drop_last()); }
    }

    pub proof fn equal_bytes(left: Seq<u8>, right: Seq<u8>)
        requires hex(left) == hex(right),
        ensures left == right,
        decreases left.len(),
    {
        width(left);
        width(right);
        if left.len() > 0 {
            let text = hex(left);
            assert(text.drop_last().drop_last() =~= hex(left.drop_last()));
            assert(text.drop_last().drop_last() =~= hex(right.drop_last()));
            assert(text.last() == ascii(left.last() as int % 16));
            assert(text.last() == ascii(right.last() as int % 16));
            assert(text.drop_last().last() == ascii(left.last() as int / 16));
            assert(text.drop_last().last() == ascii(right.last() as int / 16));
            assert(left.last() == right.last());
            equal_bytes(left.drop_last(), right.drop_last());
            assert(left =~= left.drop_last().push(left.last()));
            assert(right =~= right.drop_last().push(right.last()));
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires digit < 16,
    ensures out == ascii(digit as int), valid(out),
))]
fn write_digit(digit: u8) -> u8 {
    if digit < 10 { b'0' + digit } else { b'a' - 10 + digit }
}

/// Append two lowercase digits for each byte, preserving the prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(out)@ == old(out)@ + hex(bytes@),
        final(out)@.len() == old(out)@.len() + 2 * bytes@.len(),
        forall|i: int| old(out)@.len() <= i < final(out)@.len() ==> valid(#[trigger] final(out)@[i]),
))]
pub fn append(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes.len(), out@ == old(out)@ + hex(bytes@.take(i as int)),
            out@.len() == old(out)@.len() + 2 * i,
            forall|j: int| old(out)@.len() <= j < out@.len() ==> valid(#[trigger] out@[j]),
        decreases bytes.len() - i,
    ))]
    while i < bytes.len() {
        let byte = bytes[i];
        out.push(write_digit(byte / 16));
        out.push(write_digit(byte % 16));
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let part = bytes@.take(i as int);
            assert(part.drop_last() =~= bytes@.take(i as int - 1));
            assert(part.last() == byte);
            assert(out@ =~= old(out)@ + hex(part));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(i as int) =~= bytes@); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == digits(value, 16),
        forall|i: int| 0 <= i < 16 ==> valid(#[trigger] out@[i]),
))]
pub fn encode(value: u64) -> [u8; 16] {
    let mut out = [0u8; 16];
    let mut rest = value;
    let mut n = 16usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= 16,
            digits(rest, n as int) + out@.skip(n as int) == digits(value, 16),
            forall|i: int| n <= i < 16 ==> valid(#[trigger] out@[i]),
        decreases n,
    ))]
    while n > 0 {
        let digit = (rest % 16) as u8;
        let byte = write_digit(digit);
        n -= 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(byte == ascii((rest % 16) as int));
            assert(digits(rest, n as int + 1) == digits(rest / 16, n as int).push(byte));
            assert(digits(value, 16) =~= digits(rest / 16, n as int)
                + out@.update(n as int, byte).skip(n as int));
        }
        out[n] = byte;
        rest /= 16;
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (text.len() == 16 && forall|i: int| 0 <= i < 16 ==> valid(#[trigger] text@[i])),
        out matches Some(value) ==> text@ == digits(value, 16),
))]
pub fn decode(text: &[u8]) -> Option<u64> {
    if text.len() != 16 { return None; }
    let mut value = 0u64;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            text.len() == 16, i <= 16,
            value < extent(i as int),
            text@.take(i as int) == digits(value, i as int),
            forall|j: int| 0 <= j < i ==> valid(#[trigger] text@[j]),
        decreases 16 - i,
    ))]
    while i < 16 {
        let byte = text[i];
        let digit = if b'0' <= byte && byte <= b'9' {
            byte - b'0'
        } else if b'a' <= byte && byte <= b'f' {
            byte - b'a' + 10
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!valid(text@[i as int])); }
            return None;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            room(i as int + 1);
            assert(extent(i as int + 1) == 16 * extent(i as int));
            assert(digit < 16 && byte == ascii(digit as int));
            assert(text@.take(i as int + 1) =~= text@.take(i as int).push(byte));
        }
        value = value * 16 + digit as u64;
        i += 1;
    }
    Some(value)
}
