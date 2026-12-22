//! Fixed-width lowercase hexadecimal for 64-bit physical key components.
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

    pub proof fn same(a: u64, b: u64)
        requires digits(a, 16) == digits(b, 16),
        ensures a == b,
    {
        assert(extent(16) == 18446744073709551616int) by (compute_only);
        unique(a, b, 16);
    }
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
        let byte = if digit < 10 { b'0' + digit } else { b'a' - 10 + digit };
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
