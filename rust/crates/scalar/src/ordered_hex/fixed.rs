//! Fixed-width lowercase hexadecimal for physical key components.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::{self, encode_utf8}};

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn ascii(value: int) -> u8 {
        if value < 10 { (48 + value) as u8 } else { (87 + value) as u8 }
    }

    pub open spec fn valid(byte: u8) -> bool {
        48 <= byte <= 57 || 97 <= byte <= 102
    }

    #[verifier::opaque]
    pub open spec fn digits(value: u64, size: int) -> Seq<u8>
        decreases size,
    {
        if size <= 0 { Seq::empty() }
        else { digits(value / 16, size - 1).push(ascii((value % 16) as int)) }
    }

    #[verifier::opaque]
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
        reveal(extent);
        if size == 16 {
            assert(extent(16) == 18446744073709551616int) by (compute_only);
        } else {
            room(size + 1);
            assert(extent(size + 1) == 16 * extent(size));
        }
    }

    pub(super) proof fn unique(a: u64, b: u64, size: int)
        requires size >= 0, a < extent(size), b < extent(size), digits(a, size) == digits(b, size),
        ensures a == b,
        decreases size,
    {
        reveal(extent);
        reveal(digits);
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
        reveal(digits);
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
        reveal(extent);
        assert(extent(16) == 18446744073709551616int) by (compute_only);
        unique(a, b, 16);
    }

    #[verifier::opaque]
    pub open spec fn hex(bytes: Seq<u8>) -> Seq<u8>
        decreases bytes.len(),
    {
        if bytes.len() == 0 { Seq::empty() }
        else { hex(bytes.drop_last()).push(ascii(bytes.last() as int / 16)).push(ascii(bytes.last() as int % 16)) }
    }

    pub proof fn width(bytes: Seq<u8>)
        ensures
            hex(bytes).len() == 2 * bytes.len(),
            forall|i: int| 0 <= i < 2 * bytes.len() ==> valid(#[trigger] hex(bytes)[i]),
        decreases bytes.len(),
    {
        reveal(hex);
        if bytes.len() > 0 {
            width(bytes.drop_last());
            let n = 2 * bytes.len() - 2;
            assert forall|i: int| 0 <= i < 2 * bytes.len() implies valid(#[trigger] hex(bytes)[i]) by {
                if i < n {
                    assert(hex(bytes)[i] == hex(bytes.drop_last())[i]);
                } else if i == n {} else { assert(i == n + 1); }
            }
        }
    }

    pub proof fn equal_bytes(left: Seq<u8>, right: Seq<u8>)
        requires hex(left) == hex(right),
        ensures left == right,
        decreases left.len(),
    {
        width(left);
        width(right);
        if left.len() > 0 {
            reveal(hex);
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
pub(super) fn write_digit(digit: u8) -> u8 {
    if digit < 10 { b'0' + digit } else { b'a' - 10 + digit }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub proof fn ascii_push(text: Seq<char>, code: u8)
        requires code < 128,
        ensures encode_utf8(text.push(code as char)) == encode_utf8(text).push(code),
    {
        utf8::encode_utf8_push(text, code as char);
        assert(utf8::leading_byte_width_1(code as u32) == code) by (bit_vector)
            requires code < 128;
        assert(utf8::encode_scalar(code as u32) =~= seq![code]);
        assert(encode_utf8(text.push(code as char)) =~= encode_utf8(text).push(code));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires digit < 16,
    ensures
        encode_utf8(final(out)@) == encode_utf8(old(out)@).push(ascii(digit as int)),
        final(out)@.len() == old(out)@.len() + 1,
))]
pub(super) fn push_digit(out: &mut String, digit: u8) {
    let code = write_digit(digit);
    out.push(code as char);
    #[cfg(verus_keep_ghost)]
    proof! { ascii_push(old(out)@, code); }
}

/// The length of the text that [`append`] writes for `bytes`. A slice holds at most `isize::MAX` bytes, so twice its length
/// always fits and the bound is never reached.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        2 * bytes@.len() <= usize::MAX ==> out == hex(bytes@).len(),
        2 * bytes@.len() > usize::MAX ==> out == usize::MAX,
))]
pub fn text_len(bytes: &[u8]) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! { width(bytes@); }
    bytes.len().saturating_mul(2)
}

/// Append two lowercase digits for each byte, preserving the prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        encode_utf8(final(out)@) == encode_utf8(old(out)@) + hex(bytes@),
        encode_utf8(final(out)@).len() == encode_utf8(old(out)@).len() + 2 * bytes@.len(),
        forall|i: int| encode_utf8(old(out)@).len() <= i < encode_utf8(final(out)@).len() ==>
            valid(#[trigger] encode_utf8(final(out)@)[i]),
        final(out)@.len() == old(out)@.len() + 2 * bytes@.len(),
))]
pub fn append(out: &mut String, bytes: &[u8]) {
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(hex(bytes@.take(0)) == Seq::<u8>::empty()) by { reveal(hex); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes.len(), encode_utf8(out@) == encode_utf8(old(out)@) + hex(bytes@.take(i as int)),
            out@.len() == old(out)@.len() + 2 * i,
        decreases bytes.len() - i,
    ))]
    while i < bytes.len() {
        let byte = bytes[i];
        push_digit(out, byte / 16);
        push_digit(out, byte % 16);
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let part = bytes@.take(i as int);
            assert(part.drop_last() =~= bytes@.take(i as int - 1));
            assert(part.last() == byte);
            assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + hex(part)) by { reveal(hex); }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(i as int) =~= bytes@);
        width(bytes@);
        let start = encode_utf8(old(out)@).len();
        assert forall|j: int| start <= j < encode_utf8(out@).len() implies
            valid(#[trigger] encode_utf8(out@)[j]) by {
            assert(encode_utf8(out@)[j] == hex(bytes@)[j - start]);
        }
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
        let byte = write_digit(digit);
        n -= 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(byte == ascii((rest % 16) as int));
            assert(digits(rest, n as int + 1) == digits(rest / 16, n as int).push(byte)) by { reveal(digits); }
            assert(digits(value, 16) =~= digits(rest / 16, n as int)
                + out@.update(n as int, byte).skip(n as int));
        }
        out[n] = byte;
        rest /= 16;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digits(rest, 0) + out@.skip(0) =~= out@) by { reveal(digits); } }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (text.len() == 16 && forall|i: int| 0 <= i < 16 ==> valid(#[trigger] text@[i])),
        out matches Some(value) ==> text@ == digits(value, 16),
))]
pub fn decode(text: &[u8]) -> Option<u64> {
    if text.len() != 16 { return None; }
    decode_digits(text)
}

/// Read up to sixteen digits. The caller checks the width of its particular component.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires text.len() <= 16,
    ensures
        out.is_some() == (forall|i: int| 0 <= i < text.len() ==> valid(#[trigger] text@[i])),
        out matches Some(value) ==> value < extent(text.len() as int) && text@ == digits(value, text.len() as int),
))]
pub(super) fn decode_digits(text: &[u8]) -> Option<u64> {
    let mut value = 0u64;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(extent(0) == 1) by { reveal(extent); }
        assert(text@.take(0) =~= digits(0, 0)) by { reveal(digits); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= text.len() <= 16,
            value < extent(i as int),
            text@.take(i as int) == digits(value, i as int),
            forall|j: int| 0 <= j < i ==> valid(#[trigger] text@[j]),
        decreases text.len() - i,
    ))]
    while i < text.len() {
        let byte = text[i];
        let Some(digit) = digit_of(byte) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!valid(text@[i as int])); }
            return None;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            room(i as int + 1);
            assert(extent(i as int + 1) == 16 * extent(i as int)) by { reveal(extent); }
            assert(digit < 16 && byte == ascii(digit as int));
            assert(text@.take(i as int + 1) =~= text@.take(i as int).push(byte));
            assert(digits((value * 16 + digit) as u64, i as int + 1) == digits(value, i as int).push(byte)) by {
                reveal(digits);
            }
        }
        value = value * 16 + digit as u64;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= text@.take(i as int)); }
    Some(value)
}

/// The value of one digit, or none for another byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == valid(byte), out matches Some(digit) ==> digit < 16 && byte == ascii(digit as int),
))]
fn digit_of(byte: u8) -> Option<u8> {
    if b'0' <= byte && byte <= b'9' {
        Some(byte - b'0')
    } else if b'a' <= byte && byte <= b'f' {
        Some(byte - b'a' + 10)
    } else {
        None
    }
}

/// The bytes that [`append`] wrote as `text`, or none where it writes no such text for `N` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (text@.len() == 2 * N && forall|i: int| 0 <= i < text@.len() ==> valid(#[trigger] text@[i])),
        out matches Some(bytes) ==> text@ == hex(bytes@),
))]
pub fn decode_bytes<const N: usize>(text: &[u8]) -> Option<[u8; N]> {
    if text.len() / 2 != N || text.len() % 2 != 0 { return None; }
    let mut out = [0u8; N];
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@.take(0) =~= hex(out@.take(0))) by { reveal(hex); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= N, text@.len() == 2 * N, 2 * N <= usize::MAX,
            text@.take(2 * i as int) == hex(out@.take(i as int)),
            forall|j: int| 0 <= j < 2 * i ==> valid(#[trigger] text@[j]),
        decreases N - i,
    ))]
    while i < N {
        let Some(high) = digit_of(text[2 * i]) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!valid(text@[2 * i as int])); }
            return None;
        };
        let Some(low) = digit_of(text[2 * i + 1]) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!valid(text@[2 * i as int + 1])); }
            return None;
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = out@.take(i as int); }
        out[i] = high * 16 + low;
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let part = out@.take(i as int);
            assert(part.drop_last() =~= held);
            assert(part.last() == high * 16 + low);
            assert(part.last() as int / 16 == high && part.last() as int % 16 == low);
            assert(hex(part) == hex(held).push(text@[2 * i as int - 2]).push(text@[2 * i as int - 1])) by {
                reveal(hex);
            }
            assert(text@.take(2 * i as int) =~= text@.take(2 * i as int - 2).push(text@[2 * i as int - 2]).push(text@[2 * i as int - 1]));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(text@.take(2 * i as int) =~= text@);
        assert(out@.take(i as int) =~= out@);
    }
    Some(out)
}

/// A storage identifier is any sixteen bytes in their unique lowercase spelling.
/// Producer version and variant requirements apply separately when resolving a history name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(id) ==> text@ == hex(id@),
        forall|id: Seq<u8>| id.len() == 16 && text@ == #[trigger] hex(id) ==>
            (out matches Some(bytes) && bytes@ == id),
))]
pub fn decode_id(text: &[u8]) -> Option<[u8; 16]> {
    let decoded = decode_bytes::<16>(text);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|id: Seq<u8>| id.len() == 16 && text@ == #[trigger] hex(id)
            implies decoded is Some && decoded->Some_0@ == id by {
            width(id);
            assert forall|i: int| 0 <= i < text@.len() implies valid(#[trigger] text@[i]) by {
                assert(valid(hex(id)[i]));
            }
            assert(decoded is Some);
            equal_bytes(decoded->Some_0@, id);
        }
    }
    decoded
}
