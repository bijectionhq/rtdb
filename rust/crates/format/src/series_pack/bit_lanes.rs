//! Values of one width, side by side, lowest bit first.
//!
//! [`Carry`] appends the low bits of each value behind those before it. Eight values fill `width` whole bytes, so
//! [`eight`] takes such a group apart by itself. What it takes off is what was appended. `verification/verus/bit_lanes`
//! mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{
    prelude::*,
    std_specs::bits::{axiom_u64_trailing_zeros, u64_trailing_zeros},
};

/// The bits that do not fill a byte yet.
pub(super) struct Carry {
    bits: u128,
    used: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Bit `at` of `word`, counted from the lowest.
pub open spec fn one(word: u64, at: int) -> bool { (word >> (at as u64)) & 1u64 == 1u64 }

spec fn wide(word: u128, at: int) -> bool { (word >> (at as u128)) & 1u128 == 1u128 }

/// Bit `at` of a stream of bytes.
pub open spec fn bit(bytes: Seq<u8>, at: int) -> bool { one(bytes[at / 8] as u64, at % 8) }

pub open spec fn stream(bytes: Seq<u8>) -> Seq<bool> { Seq::new(8 * bytes.len(), |at: int| bit(bytes, at)) }

/// The low `count` bits of `value`, lowest first.
pub open spec fn bits_of(value: u64, count: int) -> Seq<bool> { Seq::new(count as nat, |k: int| one(value, k)) }

/// `value` has no bit past its low `count`.
pub open spec fn narrow(value: u64, count: int) -> bool { count >= 64 || value >> (count as u64) == 0 }

spec fn low(word: u128, count: int) -> Seq<bool> { Seq::new(count as nat, |k: int| wide(word, k)) }

impl Carry {
    /// The bits in `bytes` and those behind them.
    pub closed spec fn written(self, bytes: Seq<u8>) -> Seq<bool> { stream(bytes) + low(self.bits, self.used as int) }

    pub closed spec fn well(self) -> bool { self.used < 8 && self.bits >> (self.used as u128) == 0 }
}

/// The low `width` bits of `value` put behind the `used` bits of `bits`.
proof fn joined(bits: u128, used: u32, value: u64, width: u32, at: u32)
    requires used < 8, 1 <= width <= 64, bits >> (used as u128) == 0, at < used + width,
    ensures ({
        let mask = 0xffff_ffff_ffff_ffffu64 >> sub(64, width);
        let word = bits | (((value & mask) as u128) << used);
        &&& word >> ((used + width) as u128) == 0
        &&& wide(word, at as int) == if at < used { wide(bits, at as int) } else { one(value, at - used) }
    }),
{
    let mask = 0xffff_ffff_ffff_ffffu64 >> sub(64, width);
    let word = bits | (((value & mask) as u128) << used);
    let (u, w, a) = (used as u128, width as u128, at as u128);
    assert(word >> add(u, w) == 0) by (bit_vector)
        requires
            word == bits | (((value & mask) as u128) << used), mask == 0xffff_ffff_ffff_ffffu64 >> sub(64, width),
            u == used as u128, w == width as u128, used < 8, 1 <= width, width <= 64, bits >> u == 0;
    if at < used {
        assert((word >> a) & 1u128 == (bits >> a) & 1u128) by (bit_vector)
            requires
                word == bits | (((value & mask) as u128) << used), u == used as u128, a < u, used < 8;
    } else {
        let k = (at - used) as u64;
        assert(((word >> a) & 1u128 == 1u128) == ((value >> k) & 1u64 == 1u64)) by (bit_vector)
            requires
                word == bits | (((value & mask) as u128) << used), mask == 0xffff_ffff_ffff_ffffu64 >> sub(64, width),
                u == used as u128, w == width as u128, used < 8, 1 <= width, width <= 64, bits >> u == 0,
                a == at as u128, used <= at, k == sub(at, used) as u64, k < w as u64;
    }
}

/// The lowest byte of `word` and what is left of it.
proof fn split(word: u128, used: u32, at: u32)
    requires used < 72, word >> (used as u128) == 0,
    ensures
        used >= 8 ==> (word >> 8u128) >> ((used - 8) as u128) == 0,
        at < 8 ==> one((word as u8) as u64, at as int) == wide(word, at as int),
        at < 64 ==> wide(word >> 8u128, at as int) == wide(word, at + 8),
{
    let (u, a) = (used as u128, at as u128);
    if used >= 8 {
        assert((word >> 8u128) >> sub(u, 8) == 0) by (bit_vector) requires word >> u == 0, 8 <= u, u < 72;
    }
    if at < 8 {
        let k = at as u64;
        assert(((((word as u8) as u64) >> k) & 1u64 == 1u64) == ((word >> a) & 1u128 == 1u128)) by (bit_vector)
            requires a < 8, k == a as u64;
    }
    if at < 64 {
        assert((word >> 8u128) >> a == word >> add(a, 8)) by (bit_vector) requires a < 64;
    }
}

proof fn no_bit_past(word: u128, used: u32, at: u32)
    requires word >> (used as u128) == 0, used <= at < 72,
    ensures !wide(word, at as int),
{
    let (u, a) = (used as u128, at as u128);
    assert((word >> a) & 1u128 != 1u128) by (bit_vector) requires word >> u == 0, u <= a, a < 72;
}

pub proof fn no_bit_of_zero(at: u64)
    requires at < 64,
    ensures !one(0, at as int),
{
    assert((0u64 >> at) & 1u64 != 1u64) by (bit_vector);
}

/// Eight bytes as one word, the first lowest.
spec fn word_of(b: Seq<u64>) -> u64 {
    b[0] | (b[1] << 8u64) | (b[2] << 16u64) | (b[3] << 24u64) | (b[4] << 32u64) | (b[5] << 40u64) | (b[6] << 48u64)
        | (b[7] << 56u64)
}

/// The value that begins at bit `shift` of nine bytes.
proof fn taken(b: Seq<u64>, word: u64, shift: u64, width: u64, k: u64)
    requires
        b.len() == 9, forall|i: int| 0 <= i < 9 ==> #[trigger] b[i] <= 0xff,
        word == word_of(b), shift < 8, 1 <= width <= 64, k < width,
    ensures ({
        let value = ((word >> shift) | ((b[8] << 1u64) << sub(63, shift))) & (0xffff_ffff_ffff_ffffu64 >> sub(64, width));
        &&& narrow(value, width as int)
        &&& one(value, k as int) == one(b[(shift + k) / 8], (shift + k) % 8)
    }),
{
    let (b0, b1, b2, b3, b4, b5, b6, b7, b8) = (b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8]);
    let joined = (word >> shift) | ((b8 << 1u64) << sub(63, shift));
    let value = joined & (0xffff_ffff_ffff_ffffu64 >> sub(64, width));
    let p = (shift + k) as u64;
    if width < 64 {
        assert(value >> width == 0) by (bit_vector)
            requires value == joined & (0xffff_ffff_ffff_ffffu64 >> sub(64, width)), 1 <= width, width < 64;
    }
    assert((value >> k) & 1u64 == (joined >> k) & 1u64) by (bit_vector)
        requires value == joined & (0xffff_ffff_ffff_ffffu64 >> sub(64, width)), 1 <= width, width <= 64, k < width;
    if p >= 64 {
        assert((joined >> k) & 1u64 == (b8 >> sub(p, 64)) & 1u64) by (bit_vector)
            requires
                joined == (word >> shift) | ((b8 << 1u64) << sub(63, shift)), b8 <= 0xff, shift < 8, k < 64,
                p == add(shift, k), 64 <= p, p < 72;
        assert(p / 8 == 8 && p % 8 == p - 64);
    } else {
        assert((joined >> k) & 1u64 == (word >> p) & 1u64) by (bit_vector)
            requires
                joined == (word >> shift) | ((b8 << 1u64) << sub(63, shift)), b8 <= 0xff, shift < 8, k < 64,
                p == add(shift, k), p < 64;
        let (at, rest) = (p / 8, p % 8);
        assert(p == 8 * at + rest);
        byte_of(b, word, at, rest);
    }
}

/// Bit `rest` of byte `at` stands in the word at its place.
proof fn byte_of(b: Seq<u64>, word: u64, at: u64, rest: u64)
    requires b.len() == 9, forall|i: int| 0 <= i < 9 ==> #[trigger] b[i] <= 0xff, word == word_of(b), at < 8, rest < 8,
    ensures (word >> ((8 * at + rest) as u64)) & 1u64 == (b[at as int] >> rest) & 1u64,
{
    let (b0, b1, b2, b3, b4, b5, b6, b7) = (b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]);
    let p = (8 * at + rest) as u64;
    let byte = b[at as int];
    assert((word >> p) & 1u64 == (byte >> rest) & 1u64) by (bit_vector)
        requires
            word == b0 | (b1 << 8u64) | (b2 << 16u64) | (b3 << 24u64) | (b4 << 32u64) | (b5 << 40u64) | (b6 << 48u64)
                | (b7 << 56u64),
            b0 <= 0xff, b1 <= 0xff, b2 <= 0xff, b3 <= 0xff, b4 <= 0xff, b5 <= 0xff, b6 <= 0xff, b7 <= 0xff,
            at < 8, rest < 8, p == add(mul(8, at), rest),
            at == 0 ==> byte == b0, at == 1 ==> byte == b1, at == 2 ==> byte == b2, at == 3 ==> byte == b3,
            at == 4 ==> byte == b4, at == 5 ==> byte == b5, at == 6 ==> byte == b6, at == 7 ==> byte == b7;
}

/// A value is known by its bits.
pub proof fn same_value(a: u64, b: u64, count: int)
    requires 0 <= count <= 64, narrow(a, count), narrow(b, count), forall|k: int| 0 <= k < count ==> one(a, k) == one(b, k),
    ensures a == b,
{
    let differ = a ^ b;
    if differ != 0 {
        axiom_u64_trailing_zeros(differ);
        let at = u64_trailing_zeros(differ) as u64;
        assert((a >> at) & 1u64 == 1u64 <==> (b >> at) & 1u64 != 1u64) by (bit_vector)
            requires differ == a ^ b, (differ >> at) & 1u64 == 1u64;
        if at < count {
            assert(one(a, at as int) == one(b, at as int));
        } else {
            let count = count as u64;
            assert((a >> at) & 1u64 != 1u64 && (b >> at) & 1u64 != 1u64) by (bit_vector)
                requires a >> count == 0, b >> count == 0, count <= at, at < 64;
        }
    }
    assert(a == b) by (bit_vector) requires a ^ b == 0;
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Carry {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.well(), forall|bytes: Seq<u8>| #[trigger] out.written(bytes) == stream(bytes),
    ))]
    pub fn new() -> Self {
        let out = Self { bits: 0, used: 0 };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(0u128 >> 0u128 == 0) by (bit_vector);
            assert forall|bytes: Seq<u8>| #[trigger] out.written(bytes) == stream(bytes) by {
                assert(out.written(bytes) =~= stream(bytes));
            }
        }
        out
    }

    /// Appends the low `width` bits of `value`.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(), width <= 64,
        ensures
            final(self).well(),
            final(self).written((*final(out))@) == old(self).written((*old(out))@) + bits_of(value, width as int),
    ))]
    pub fn push(&mut self, out: &mut Vec<u8>, value: u64, width: u32) {
        if width == 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.written(out@) =~= old(self).written(old(out)@) + bits_of(value, 0)); }
            return;
        }
        let word = self.bits | (((value & (u64::MAX >> (64 - width))) as u128) << self.used);
        #[cfg(verus_keep_ghost)]
        proof! {
            joined(self.bits, self.used, value, width, 0);
            assert forall|k: int| 0 <= k < self.used + width implies
                #[trigger] low(word, self.used + width)[k]
                    == (low(self.bits, self.used as int) + bits_of(value, width as int))[k] by {
                joined(self.bits, self.used, value, width, k as u32);
            }
            assert(low(word, self.used + width) =~= low(self.bits, self.used as int) + bits_of(value, width as int));
            assert(stream(out@) + low(word, self.used + width)
                =~= self.written(out@) + bits_of(value, width as int));
        }
        self.bits = word;
        self.used += width;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.used < 72, self.bits >> (self.used as u128) == 0,
                stream(out@) + low(self.bits, self.used as int)
                    == old(self).written(old(out)@) + bits_of(value, width as int),
            decreases self.used,
        ))]
        while self.used >= 8 {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost word = self.bits;
                let ghost used = self.used;
                let ghost bytes = out@;
            }
            out.push(self.bits as u8);
            self.bits = self.bits >> 8;
            self.used -= 8;
            #[cfg(verus_keep_ghost)]
            proof! {
                split(word, used, 0);
                let before = stream(bytes) + low(word, used as int);
                let after = stream(out@) + low(self.bits, self.used as int);
                assert(before.len() == after.len());
                assert forall|at: int| 0 <= at < before.len() implies #[trigger] after[at] == before[at] by {
                    let start = 8 * bytes.len();
                    if at < start {
                        assert(out@[at / 8] == bytes[at / 8]);
                    } else if at < start + 8 {
                        assert(at / 8 == bytes.len() && at % 8 == at - start);
                        split(word, used, (at - start) as u32);
                    } else {
                        split(word, used, (at - start - 8) as u32);
                    }
                }
                assert(after =~= before);
            }
        }
    }

    /// Ends the stream with a whole byte. The bits behind the last value are clear.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.well(),
        ensures
            self.written((*old(out))@).len() <= stream((*final(out))@).len() < self.written((*old(out))@).len() + 8,
            stream((*final(out))@).take(self.written((*old(out))@).len() as int) == self.written((*old(out))@),
            forall|at: int| self.written((*old(out))@).len() <= at < stream((*final(out))@).len()
                ==> !#[trigger] bit((*final(out))@, at),
    ))]
    pub fn finish(self, out: &mut Vec<u8>) {
        if self.used != 0 { out.push(self.bits as u8); }
        #[cfg(verus_keep_ghost)]
        proof! {
            let start = 8 * old(out)@.len();
            let written = self.written(old(out)@);
            assert forall|at: int| 0 <= at < stream(out@).len() implies
                #[trigger] bit(out@, at) == (at < written.len() && written[at]) by {
                if at < start {
                    assert(out@[at / 8] == old(out)@[at / 8]);
                } else {
                    assert(at / 8 == old(out)@.len() && at % 8 == at - start);
                    split(self.bits, self.used, (at - start) as u32);
                    if at - start >= self.used { no_bit_past(self.bits, self.used, (at - start) as u32); }
                }
            }
            assert(stream(out@).take(written.len() as int) =~= written);
        }
    }
}

/// The eight values of `width` bits in `group`. A bit past its end is clear.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= width <= 64, group@.len() <= width,
    ensures
        forall|lane: int| 0 <= lane < 8 ==> narrow(#[trigger] out@[lane], width as int),
        forall|lane: int, k: int| 0 <= lane < 8 && 0 <= k < width ==> #[trigger] one(out@[lane], k)
            == (lane * width + k < 8 * group@.len() && bit(group@, lane * width + k)),
))]
pub(super) fn eight(group: &[u8], width: usize) -> [u64; 8] {
    // The last value starts by byte 56 and ends within the nine bytes from there.
    let mut padded = [0u8; 72];
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= group@.len() <= 64,
            forall|i: int| 0 <= i < 72 ==> #[trigger] padded@[i] == if i < at { group@[i] } else { 0u8 },
        decreases group@.len() - at,
    ))]
    while at < group.len() {
        padded[at] = group[at];
        at += 1;
    }
    let mask = u64::MAX >> (64 - width as u64);
    let mut out = [0u64; 8];
    let mut lane = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            lane <= 8, 1 <= width <= 64, group@.len() <= width,
            mask == u64::MAX >> ((64 - width) as u64),
            forall|i: int| 0 <= i < 72 ==> #[trigger] padded@[i] == if i < group@.len() { group@[i] } else { 0u8 },
            forall|j: int| 0 <= j < lane ==> narrow(#[trigger] out@[j], width as int),
            forall|j: int, k: int| 0 <= j < lane && 0 <= k < width ==> #[trigger] one(out@[j], k)
                == (j * width + k < 8 * group@.len() && bit(group@, j * width + k)),
        decreases 8 - lane,
    ))]
    while lane < 8 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(0 <= lane * width <= 7 * 64) by (nonlinear_arith) requires lane <= 7, 1 <= width <= 64; }
        let from = lane * width;
        // The mask changes nothing. It shows the compiler that all nine bytes lie inside the array.
        let start = ((from / 8) as u64 & 63) as usize;
        #[cfg(verus_keep_ghost)]
        proof! {
            let byte = (from / 8) as u64;
            assert(byte & 63 == byte) by (bit_vector) requires byte < 64;
        }
        let shift = (from % 8) as u64;
        let word = padded[start] as u64
            | ((padded[start + 1] as u64) << 8)
            | ((padded[start + 2] as u64) << 16)
            | ((padded[start + 3] as u64) << 24)
            | ((padded[start + 4] as u64) << 32)
            | ((padded[start + 5] as u64) << 40)
            | ((padded[start + 6] as u64) << 48)
            | ((padded[start + 7] as u64) << 56);
        let ninth = padded[start + 8] as u64;
        let value = ((word >> shift) | ((ninth << 1) << (63 - shift))) & mask;
        #[cfg(verus_keep_ghost)]
        proof! {
            let b = Seq::new(9, |i: int| padded@[start + i] as u64);
            assert(word == word_of(b) && ninth == b[8]);
            taken(b, word, shift, width as u64, 0);
            assert forall|k: int| 0 <= k < width implies #[trigger] one(value, k)
                == (from + k < 8 * group@.len() && bit(group@, from + k)) by {
                taken(b, word, shift, width as u64, k as u64);
                let p = shift + k;
                assert((from + k) / 8 == start + p / 8 && (from + k) % 8 == p % 8);
                assert(b[p / 8] == padded@[start + p / 8] as u64);
                if from + k >= 8 * group@.len() { no_bit_of_zero((p % 8) as u64); }
            }
        }
        out[lane] = value;
        lane += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{Carry, eight};

    #[test]
    fn a_group_of_every_width_reads_back() {
        for width in 1..=64u32 {
            let ones = u64::MAX >> (64 - width);
            let values: [u64; 8] = std::array::from_fn(|lane| 0xa5c3_96e1_780f_4b2du64.rotate_left(7 * lane as u32) & ones);
            for count in 1..=8 {
                let mut bytes = vec![0xee];
                let mut carry = Carry::new();
                for value in &values[..count] { carry.push(&mut bytes, *value, width); }
                carry.finish(&mut bytes);
                assert_eq!(bytes.len(), 1 + (count * width as usize).div_ceil(8));
                let read = eight(&bytes[1..], width as usize);
                assert_eq!(read[..count], values[..count], "{width}");
                assert!(read[count..].iter().all(|value| *value == 0), "{width}");
            }
        }
    }

    #[test]
    fn bits_stand_lowest_first_and_a_value_loses_what_is_past_its_width() {
        let mut bytes = Vec::new();
        let mut carry = Carry::new();
        carry.push(&mut bytes, 0b01, 2);
        carry.push(&mut bytes, u64::MAX, 0);
        carry.push(&mut bytes, 0xfff0, 7);
        carry.finish(&mut bytes);
        assert_eq!(bytes, [0b1100_0001, 0b1]);
    }
}
