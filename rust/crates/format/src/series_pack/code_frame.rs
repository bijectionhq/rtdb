//! The packed codes of one series page: read from bytes that are not trusted yet, and written.
//!
//! The codes of a page stand side by side at the width that the page names. The bytes end within the last code or right
//! behind it, and the bits past that code are clear. So codes that fit their width have one stored form, and bytes that are
//! refused do not begin with the form of any. `verification/verus/page_codes` mounts this file.

#![allow(unexpected_cfgs)]

use super::{bit_lanes::{Carry, eight}, page_codes::ROWS};
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use super::bit_lanes::{bit, bits_of, stream};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::word_bits::{narrow, no_bit_of_zero, one, same_value};
#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::lemma_fundamental_div_mod, prelude::*, std_specs::bits::{axiom_u64_trailing_zeros, u64_trailing_zeros}};

/// The bytes of a page's codes. Every bit past the last code is clear.
pub(crate) struct Packed<'a> {
    data: &'a [u8],
    count: usize,
    width: usize,
}

/// Why bytes hold no codes of a page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Misread {
    /// No page has so many codes, or codes so wide.
    Shape,
    Truncated,
    /// A bit is set past the last code.
    Padding,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `data` is as long as `count` bits need, and clear past them.
pub open spec fn holds_bits(data: Seq<u8>, count: int) -> bool {
    &&& count <= 8 * data.len() < count + 8
    &&& forall|at: int| count <= at < 8 * data.len() ==> !#[trigger] bit(data, at)
}

/// `data` is the stored form of `codes` at `width`.
pub open spec fn packs(data: Seq<u8>, codes: Seq<u64>, width: int) -> bool {
    &&& holds_bits(data, codes.len() * width)
    &&& forall|i: int, k: int| 0 <= i < codes.len() && 0 <= k < width ==> bit(data, i * width + k) == #[trigger] one(codes[i], k)
}

pub open spec fn all_narrow(codes: Seq<u64>, width: int) -> bool {
    forall|i: int| 0 <= i < codes.len() ==> narrow(#[trigger] codes[i], width)
}

impl Packed<'_> {
    pub closed spec fn bytes(self) -> Seq<u8> { self.data@ }

    pub closed spec fn rows(self) -> int { self.count as int }

    pub closed spec fn wide(self) -> int { self.width as int }

    pub closed spec fn well(self) -> bool {
        self.count <= 128 && self.width <= 64 && holds_bits(self.data@, self.count * self.width)
    }
}

/// The low `width` bits of each code, one behind the other.
#[verifier::opaque]
spec fn code_bits(codes: Seq<u64>, width: int) -> Seq<bool>
    decreases codes.len(),
{
    if codes.len() == 0 { Seq::empty() } else { code_bits(codes.drop_last(), width) + bits_of(codes.last(), width) }
}

proof fn code_bits_length(codes: Seq<u64>, width: int)
    requires 0 <= width,
    ensures code_bits(codes, width).len() == codes.len() * width,
    decreases codes.len(),
{
    reveal(code_bits);
    let n = codes.len() as int;
    if n == 0 {
        assert(n * width == 0) by (nonlinear_arith) requires n == 0;
    } else {
        code_bits_length(codes.drop_last(), width);
        assert(n * width == (n - 1) * width + width) by (nonlinear_arith);
    }
}

/// Bit `k` of code `i` stands before the code after it.
proof fn place(i: int, k: int, count: int, width: int)
    requires 0 <= i < count, 0 <= k < width,
    ensures 0 <= i * width + k < count * width,
{
    assert(0 <= i * width + k < count * width) by (nonlinear_arith) requires 0 <= i, i + 1 <= count, 0 <= k < width;
}

proof fn code_bit(codes: Seq<u64>, width: int, i: int, k: int)
    requires 0 <= i < codes.len(), 0 <= k < width,
    ensures
        0 <= i * width + k < code_bits(codes, width).len(),
        code_bits(codes, width)[i * width + k] == one(codes[i], k),
    decreases codes.len(),
{
    reveal(code_bits);
    let before = codes.drop_last();
    code_bits_length(codes, width);
    code_bits_length(before, width);
    place(i, k, codes.len() as int, width);
    if i < before.len() {
        place(i, k, before.len() as int, width);
        code_bit(before, width, i, k);
        assert(before[i] == codes[i]);
    } else {
        assert(bits_of(codes.last(), width)[k] == one(codes[i], k));
    }
}

/// Bytes are known by their bits.
pub proof fn same_bytes(a: Seq<u8>, b: Seq<u8>)
    requires a.len() == b.len(), forall|at: int| 0 <= at < 8 * a.len() ==> #[trigger] bit(a, at) == bit(b, at),
    ensures a == b,
{
    assert forall|j: int| 0 <= j < a.len() implies a[j] == b[j] by {
        let (x, y) = (a[j] as u64, b[j] as u64);
        assert(x >> 8u64 == 0) by (bit_vector) requires x <= 0xff;
        assert(y >> 8u64 == 0) by (bit_vector) requires y <= 0xff;
        assert forall|k: int| 0 <= k < 8 implies one(x, k) == one(y, k) by {
            let at = 8 * j + k;
            assert(at / 8 == j && at % 8 == k);
            assert(bit(a, at) == bit(b, at));
        }
        same_value(x, y, 8);
    }
    assert(a =~= b);
}

/// A byte has a bit past its first `kept` exactly where something is left behind them.
proof fn tail_of_a_byte(byte: u8, kept: u64) -> (k: int)
    requires 0 < kept < 8,
    ensures
        byte as u64 >> kept != 0 ==> kept <= k < 8 && one(byte as u64, k),
        byte as u64 >> kept == 0 ==> forall|j: int| kept <= j < 8 ==> !#[trigger] one(byte as u64, j),
{
    let word = byte as u64;
    let tail = word >> kept;
    if tail != 0 {
        axiom_u64_trailing_zeros(tail);
        let at = u64_trailing_zeros(tail) as u64;
        let k = add(kept, at);
        assert(kept <= k && k < 8 && (word >> k) & 1u64 == 1u64) by (bit_vector)
            requires
                word <= 0xff, tail == word >> kept, (tail >> at) & 1u64 == 1u64, kept < 8, at < 64, k == add(kept, at);
        k as int
    } else {
        assert forall|j: int| kept <= j < 8 implies !#[trigger] one(word, j) by {
            let j = j as u64;
            assert((word >> j) & 1u64 != 1u64) by (bit_vector) requires word >> kept == 0, kept <= j, j < 8;
        }
        0
    }
}

/// Codes have one stored form.
pub proof fn one_form_of_codes(a: Seq<u8>, b: Seq<u8>, codes: Seq<u64>, width: int)
    requires 0 <= width, packs(a, codes, width), packs(b, codes, width),
    ensures a == b,
{
    let bits = codes.len() * width;
    assert forall|at: int| 0 <= at < 8 * a.len() implies #[trigger] bit(a, at) == bit(b, at) by {
        if at < bits {
            assert(width > 0) by (nonlinear_arith) requires 0 <= at, at < codes.len() * width, 0 <= width;
            let (i, k) = (at / width, at % width);
            lemma_fundamental_div_mod(at, width);
            vstd::arithmetic::div_mod::lemma_mod_pos_bound(at, width);
            assert(0 <= i < codes.len()) by (nonlinear_arith)
                requires at == width * i + k, 0 <= k < width, 0 <= at, at < codes.len() * width;
            assert(i * width + k == at) by (nonlinear_arith) requires at == width * i + k;
            assert(bit(a, i * width + k) == one(codes[i], k) && bit(b, i * width + k) == one(codes[i], k));
        }
    }
    same_bytes(a, b);
}

/// A stored form is that of one list of codes.
pub proof fn one_reading_of_codes(data: Seq<u8>, a: Seq<u64>, b: Seq<u64>, width: int)
    requires
        0 <= width <= 64, a.len() == b.len(), packs(data, a, width), packs(data, b, width),
        all_narrow(a, width), all_narrow(b, width),
    ensures a == b,
{
    assert forall|i: int| 0 <= i < a.len() implies a[i] == b[i] by {
        assert forall|k: int| 0 <= k < width implies one(a[i], k) == one(b[i], k) by {
            assert(bit(data, i * width + k) == one(a[i], k) && bit(data, i * width + k) == one(b[i], k));
        }
        assert(narrow(a[i], width) && narrow(b[i], width));
        same_value(a[i], b[i], width);
    }
    assert(a =~= b);
}

}

/// Writes the first `count` codes at `width` behind what `out` holds. Bits of a code past the width are not stored.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires count <= 128, width <= 64,
    ensures
        old(out)@.len() <= final(out)@.len(),
        final(out)@.take(old(out)@.len() as int) == old(out)@,
        packs(final(out)@.skip(old(out)@.len() as int), codes@.take(count as int), width as int),
))]
pub(crate) fn pack(out: &mut Vec<u8>, codes: &[u64; ROWS], count: usize, width: u8) {
    let mut carry = Carry::new();
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(code_bits(codes@.take(0), width as int) =~= Seq::empty()) by { reveal(code_bits); }
        assert(carry.written(out@) =~= stream(old(out)@) + code_bits(codes@.take(0), width as int));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count <= 128, width <= 64, carry.well(),
            carry.written(out@) == stream(old(out)@) + code_bits(codes@.take(at as int), width as int),
        decreases count - at,
    ))]
    while at < count {
        carry.push(out, codes[at], width as u32);
        #[cfg(verus_keep_ghost)]
        proof! {
            let more = codes@.take(at + 1);
            assert(more.drop_last() =~= codes@.take(at as int) && more.last() == codes@[at as int]);
            assert(carry.written(out@) =~= stream(old(out)@) + code_bits(more, width as int)) by { reveal(code_bits); }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost written = carry.written(out@); }
    carry.finish(out);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (before, end) = (old(out)@, out@);
        let start = before.len() as int;
        let stored = codes@.take(count as int);
        let bits = code_bits(stored, width as int);
        code_bits_length(stored, width as int);
        assert(written == stream(before) + bits);
        assert forall|at: int| 0 <= at < written.len() implies #[trigger] bit(end, at) == written[at] by {
            assert(stream(end).take(written.len() as int)[at] == stream(end)[at]);
        }
        assert forall|at: int| 0 <= at < 8 * start implies #[trigger] bit(end.take(start), at) == bit(before, at) by {
            assert(end.take(start)[at / 8] == end[at / 8]);
            assert(bit(end, at) == written[at] && written[at] == stream(before)[at]);
        }
        same_bytes(end.take(start), before);
        let data = end.skip(start);
        assert forall|at: int| 0 <= at < 8 * data.len() implies #[trigger] bit(data, at) == bit(end, 8 * start + at) by {
            assert((8 * start + at) / 8 == start + at / 8 && (8 * start + at) % 8 == at % 8);
        }
        assert forall|i: int, k: int| 0 <= i < stored.len() && 0 <= k < width implies
            bit(data, i * width + k) == #[trigger] one(stored[i], k) by {
            code_bit(stored, width as int, i, k);
            let at = i * width + k;
            assert(bit(data, at) == bit(end, 8 * start + at));
            assert(bit(end, 8 * start + at) == written[8 * start + at]);
        }
        assert forall|at: int| bits.len() <= at < 8 * data.len() implies !#[trigger] bit(data, at) by {
            assert(bit(data, at) == bit(end, 8 * start + at));
        }
        assert(packs(data, stored, width as int));
    }
}

/// Takes the bytes of the next `count` codes at `width`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(packed) ==> width <= 64 && packed.well() && packed.rows() == count && packed.wide() == width
        && (*old(input))@ == packed.bytes() + (*final(input))@,
    out is Err && width <= 64 && count <= 128 ==> forall|data: Seq<u8>, codes: Seq<u64>, tail: Seq<u8>|
        codes.len() == count && #[trigger] packs(data, codes, width as int) ==> (*old(input))@ != #[trigger] (data + tail),
))]
pub(crate) fn unpack<'a>(input: &mut &'a [u8], count: usize, width: u8) -> Result<Packed<'a>, Misread> {
    if width > 64 || count > ROWS { return Err(Misread::Shape); }
    let width = width as usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 <= count * width <= 128 * 64) by (nonlinear_arith) requires count <= 128, width <= 64; }
    let bits = count * width;
    let spare = (bits % 8) as u64;
    let length = if spare == 0 { bits / 8 } else { bits / 8 + 1 };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = (*input)@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        field::a_take_splits(whole, length as int);
        assert forall|data: Seq<u8>, codes: Seq<u64>, tail: Seq<u8>|
            codes.len() == count && #[trigger] packs(data, codes, width as int) && whole == #[trigger] (data + tail) implies
            field::taken(whole, length as int) == Some((data, tail)) by {
            assert(data.len() == length);
            field::a_part_is_taken(data, tail);
        }
    }
    let data = match field::take(input, length) {
        Some(data) => data,
        None => return Err(Misread::Truncated),
    };
    if spare != 0 {
        let last = data[length - 1];
        #[cfg(verus_keep_ghost)]
        proof! {
            let start = 8 * (length - 1);
            let k = tail_of_a_byte(last, spare);
            assert(bits == start + spare);
            if last as u64 >> spare != 0 {
                assert((start + k) / 8 == length - 1 && (start + k) % 8 == k);
                assert(bit(data@, start + k));
            } else {
                assert forall|at: int| bits <= at < 8 * data@.len() implies !#[trigger] bit(data@, at) by {
                    assert(at / 8 == length - 1 && at % 8 == at - start);
                    assert(!one(last as u64, at - start));
                }
            }
        }
        if last as u64 >> spare != 0 { return Err(Misread::Padding); }
    }
    Ok(Packed { data, count, width })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Packed<'_> {
    /// The codes. What stands past the last one is zero.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            packs(self.bytes(), out@.take(self.rows()), self.wide()),
            all_narrow(out@, self.wide()),
            forall|i: int| self.rows() <= i < 128 ==> #[trigger] out@[i] == 0,
    ))]
    pub(crate) fn codes(&self) -> [u64; ROWS] {
        let mut codes = [0u64; ROWS];
        let width = self.width;
        if width == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(0u64 >> 0u64 == 0) by (bit_vector);
                assert(self.count * self.width == 0) by (nonlinear_arith) requires self.width == 0;
            }
            return codes;
        }
        let mut rest: &[u8] = self.data;
        let mut at = 0usize;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost mut start = 0int; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rest@ =~= self.data@.skip(0));
            assert(at * width == 0) by (nonlinear_arith) requires at == 0;
            assert forall|i: int| 0 <= i < 128 implies narrow(#[trigger] codes@[i], width as int) by { zero_is_narrow(width as int); }
        }
        // Eight codes fill exactly `width` bytes.
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), width == self.width, 1 <= width <= 64, at % 8 == 0, at <= 128,
                0 <= start <= self.data@.len(), rest@ == self.data@.skip(start), at < self.count ==> 8 * start == at * width,
                all_narrow(codes@, width as int),
                forall|i: int, k: int| 0 <= i < at && 0 <= k < width ==> #[trigger] one(codes@[i], k)
                    == (i * width + k < 8 * self.data@.len() && bit(self.data@, i * width + k)),
                forall|i: int| at <= i < 128 ==> #[trigger] codes@[i] == 0,
            decreases 128 - at,
        ))]
        while at < self.count {
            let size = if rest.len() < width { rest.len() } else { width };
            let (group, after) = rest.split_at(size);
            let values = eight(group, width);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost done = codes@; }
            let mut lane = 0usize;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    lane <= 8, at + 8 <= 128,
                    forall|i: int| 0 <= i < 128 ==>
                        #[trigger] codes@[i] == if at <= i < at + lane { values@[i - at] } else { done[i] },
                decreases 8 - lane,
            ))]
            while lane < 8 {
                codes[at + lane] = values[lane];
                lane += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                let data = self.data@;
                assert(group@ =~= data.subrange(start, start + size));
                assert forall|i: int| 0 <= i < 128 implies narrow(#[trigger] codes@[i], width as int) by {
                    if at <= i < at + 8 { assert(narrow(values@[i - at], width as int)); } else { assert(narrow(done[i], width as int)); }
                }
                assert forall|i: int, k: int| 0 <= i < at + 8 && 0 <= k < width implies #[trigger] one(codes@[i], k)
                    == (i * width + k < 8 * data.len() && bit(data, i * width + k)) by {
                    if i < at {
                        assert(one(done[i], k) == (i * width + k < 8 * data.len() && bit(data, i * width + k)));
                    } else {
                        let lane = i - at;
                        let p = lane * width + k;
                        place(lane, k, 8, width as int);
                        assert(i * width + k == at * width + p) by (nonlinear_arith)
                            requires i == at + lane, p == lane * width + k;
                        assert(one(values@[lane], k) == (p < 8 * group@.len() && bit(group@, p)));
                        if p < 8 * size {
                            assert((8 * start + p) / 8 == start + p / 8 && (8 * start + p) % 8 == p % 8);
                            assert(group@[p / 8] == data[start + p / 8]);
                        }
                    }
                }
                if at + 8 < self.count {
                    assert(self.count * width >= at * width + 8 * width + width) by (nonlinear_arith)
                        requires self.count >= at + 9, width >= 0;
                    assert(size == width);
                    assert((at + 8) * width == at * width + 8 * width) by (nonlinear_arith);
                }
                assert(after@ =~= data.skip(start + size));
                start = start + size;
            }
            rest = after;
            at += 8;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let bits = self.count * width;
            assert forall|i: int| self.count <= i < 128 implies #[trigger] codes@[i] == 0 by {
                if i < at {
                    assert forall|k: int| 0 <= k < width implies one(codes@[i], k) == one(0, k) by {
                        assert(i * width + k >= self.count * width) by (nonlinear_arith)
                            requires i >= self.count, k >= 0, width >= 0;
                        no_bit_of_zero(k as u64);
                    }
                    zero_is_narrow(width as int);
                    assert(narrow(codes@[i], width as int));
                    same_value(codes@[i], 0, width as int);
                }
            }
            let page = codes@.take(self.count as int);
            assert forall|i: int, k: int| 0 <= i < page.len() && 0 <= k < width implies
                bit(self.data@, i * width + k) == #[trigger] one(page[i], k) by {
                place(i, k, self.count as int, width as int);
                assert(one(codes@[i], k) == (i * width + k < 8 * self.data@.len() && bit(self.data@, i * width + k)));
            }
        }
        codes
    }
}

#[cfg(verus_keep_ghost)]
verus! {

proof fn zero_is_narrow(width: int)
    requires 0 <= width <= 64,
    ensures narrow(0, width),
{
    let w = width as u64;
    if w < 64 { assert(0u64 >> w == 0) by (bit_vector) requires w < 64; }
}

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_read_back_at_every_width_and_the_rest_is_left() {
        for width in 0..=64u8 {
            let mask = u64::MAX.checked_shr(64 - u32::from(width)).unwrap_or(0);
            for count in [0, 1, 7, 8, 9, 127, ROWS] {
                let mut codes = [0; ROWS];
                for (i, code) in codes.iter_mut().enumerate().take(count) {
                    *code = (i as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) & mask;
                }
                let mut bytes = vec![0xa5];
                pack(&mut bytes, &codes, count, width);
                assert_eq!(bytes.len(), 1 + (count * usize::from(width)).div_ceil(8));
                bytes.push(0xff);
                let mut input = &bytes[1..];
                assert!(unpack(&mut input, count, width).ok().unwrap().codes() == codes, "{count} codes of {width} bits");
                assert_eq!((bytes[0], input), (0xa5, &[0xff][..]));
            }
        }
    }

    #[test]
    fn codes_that_no_page_stores_are_refused() {
        let refusal = |mut input: &[u8], count, width| unpack(&mut input, count, width).err();
        assert_eq!(refusal(&[0; 2000], 1, 65), Some(Misread::Shape));
        assert_eq!(refusal(&[0; 2000], ROWS + 1, 1), Some(Misread::Shape));
        assert_eq!(refusal(&[0], 3, 3), Some(Misread::Truncated));
        assert_eq!(refusal(&[0xff, 0b10], 3, 3), Some(Misread::Padding));
        assert_eq!(refusal(&[0xff, 0b1], 3, 3), None);
    }
}
