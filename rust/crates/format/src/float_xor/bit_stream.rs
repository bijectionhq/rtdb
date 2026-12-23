//! A stream of bits, most significant bit first within each byte.
//!
//! What a writer appends is what a reader takes off again, whatever the widths, and the bits of the last byte that no
//! value uses are clear. `verification/verus/bit_stream` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{
    prelude::*,
    std_specs::bits::{axiom_u64_trailing_zeros, u64_trailing_zeros},
};

/// Packs values into bytes.
pub(super) struct BitWriter {
    bytes: Vec<u8>,
    /// Bits of the last byte in use, `0` when it is full or absent.
    used: u64,
}

/// Takes values off bytes.
pub(super) struct BitReader<'a> {
    bytes: &'a [u8],
    /// The byte that holds the next bit.
    next: usize,
    /// Bits of that byte that are taken already.
    used: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Bit `at` of `word`, counted from the lowest.
pub open spec fn one(word: u64, at: int) -> bool { (word >> (at as u64)) & 1u64 == 1u64 }

/// Bit `at` of a stream of bytes.
pub open spec fn bit(bytes: Seq<u8>, at: int) -> bool { one(bytes[at / 8] as u64, 7 - at % 8) }

pub open spec fn stream(bytes: Seq<u8>) -> Seq<bool> {
    Seq::new(8 * bytes.len(), |at: int| bit(bytes, at))
}

/// The low `count` bits of `value`, highest first.
pub open spec fn bits_of(value: u64, count: int) -> Seq<bool> {
    Seq::new(count as nat, |k: int| one(value, count - 1 - k))
}

/// `value` has no bit past its low `count`.
pub open spec fn narrow(value: u64, count: int) -> bool { count >= 64 || value >> (count as u64) == 0 }

impl BitWriter {
    spec fn end(self) -> int {
        if self.used == 0 { 8 * self.bytes@.len() } else { 8 * (self.bytes@.len() - 1) + self.used }
    }

    /// The bits appended so far.
    pub closed spec fn written(self) -> Seq<bool> { Seq::new(self.end() as nat, |at: int| bit(self.bytes@, at)) }

    pub closed spec fn well(self) -> bool {
        &&& self.used < 8
        &&& self.used != 0 ==> self.bytes@.len() > 0
        &&& forall|at: int| self.end() <= at < 8 * self.bytes@.len() ==> !#[trigger] bit(self.bytes@, at)
    }
}

impl BitReader<'_> {
    pub closed spec fn source(self) -> Seq<u8> { self.bytes@ }

    /// How many bits are taken.
    pub closed spec fn position(self) -> int { 8 * self.next + self.used }

    pub closed spec fn well(self) -> bool {
        &&& self.used < 8
        &&& self.next <= self.bytes@.len()
        &&& self.used != 0 ==> self.next < self.bytes@.len()
    }
}

/// The low `take` bits of `value >> low`, put `gap` places up in `byte`.
proof fn placed_piece(byte: u64, value: u64, low: u64, take: u64, gap: u64, at: u64)
    requires byte <= 0xff, 1 <= take <= 8, gap + take <= 8, low + take <= 64, at < 8,
    ensures ({
        let piece = ((value >> low) & (0xffu64 >> sub(8, take))) << gap;
        &&& (byte | piece) <= 0xff
        &&& one(byte | piece, at as int)
            == (one(byte, at as int) || (gap <= at < gap + take && one(value, low + at - gap)))
    }),
{
    let piece = ((value >> low) & (0xffu64 >> sub(8, take))) << gap;
    assert((byte | piece) <= 0xff) by (bit_vector)
        requires
            piece == ((value >> low) & (0xffu64 >> sub(8, take))) << gap, byte <= 0xff, 1 <= take, take <= 8,
            gap <= 8, add(gap, take) <= 8;
    assert((((byte | piece) >> at) & 1u64 == 1u64) == (((byte >> at) & 1u64 == 1u64)
        || (gap <= at && at < add(gap, take) && (value >> sub(add(low, at), gap)) & 1u64 == 1u64))) by (bit_vector)
        requires
            piece == ((value >> low) & (0xffu64 >> sub(8, take))) << gap, byte <= 0xff, 1 <= take, take <= 8,
            gap <= 8, add(gap, take) <= 8, low <= 63, add(low, take) <= 64, at < 8;
    if gap <= at {
        assert(sub(add(low, at), gap) == (low + at - gap) as u64);
    }
}

proof fn no_bit_of_zero(at: u64)
    requires at < 64,
    ensures !one(0, at as int),
{
    assert((0u64 >> at) & 1u64 != 1u64) by (bit_vector);
}

/// The `take` bits of `byte` above its lowest `gap`.
proof fn taken_piece(byte: u64, gap: u64, take: u64, at: u64)
    requires 1 <= take <= 8, gap + take <= 8, at < take,
    ensures one((byte >> gap) & (0xffu64 >> sub(8, take)), at as int) == one(byte, gap + at),
{
    assert((((byte >> gap) & (0xffu64 >> sub(8, take))) >> at) & 1u64 == (byte >> add(gap, at)) & 1u64) by (bit_vector)
        requires 1 <= take, take <= 8, gap <= 8, add(gap, take) <= 8, at < take;
}

/// `piece` put below `value`.
proof fn joined_piece(value: u64, piece: u64, take: u64, at: u64)
    requires 1 <= take <= 8, piece >> take == 0, at < 64,
    ensures one((value << take) | piece, at as int) == if at < take { one(piece, at as int) } else { one(value, at - take) },
{
    if at < take {
        assert((((value << take) | piece) >> at) & 1u64 == (piece >> at) & 1u64) by (bit_vector)
            requires 1 <= take, take <= 8, at < take;
    } else {
        assert((((value << take) | piece) >> at) & 1u64 == (value >> sub(at, take)) & 1u64) by (bit_vector)
            requires 1 <= take, take <= 8, piece >> take == 0, take <= at, at < 64;
    }
}

proof fn joined_is_narrow(value: u64, piece: u64, done: u64, take: u64)
    requires 1 <= take <= 8, piece >> take == 0, done < 64, value >> done == 0,
    ensures narrow((value << take) | piece, done + take),
{
    if done + take < 64 {
        assert(((value << take) | piece) >> add(done, take) == 0) by (bit_vector)
            requires 1 <= take, take <= 8, piece >> take == 0, value >> done == 0, done < 64, add(done, take) < 64;
    }
}

/// A value is known by its bits.
pub proof fn same_value(a: u64, b: u64, count: int)
    requires 0 <= count <= 64, narrow(a, count), narrow(b, count), bits_of(a, count) == bits_of(b, count),
    ensures a == b,
{
    let differ = a ^ b;
    if differ != 0 {
        axiom_u64_trailing_zeros(differ);
        let at = u64_trailing_zeros(differ) as u64;
        assert((a >> at) & 1u64 == 1u64 <==> (b >> at) & 1u64 != 1u64) by (bit_vector)
            requires differ == a ^ b, (differ >> at) & 1u64 == 1u64;
        if at < count {
            let k = count - 1 - at;
            assert(bits_of(a, count)[k] == one(a, at as int));
            assert(bits_of(b, count)[k] == one(b, at as int));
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
impl BitWriter {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.written() == Seq::<bool>::empty()))]
    pub fn new() -> Self {
        let out = Self { bytes: Vec::new(), used: 0 };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.written() =~= Seq::<bool>::empty()); }
        out
    }

    /// Appends the `take` bits of `value` above its lowest `low`, which fit the byte that is open.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(), 1 <= take, old(self).used + take <= 8, low + take <= 64,
        ensures
            final(self).well(),
            final(self).written() == old(self).written() + Seq::new(take as nat, |k: int| one(value, low + take - 1 - k)),
    ))]
    fn append(&mut self, value: u64, low: u64, take: u64) {
        let gap = 8 - self.used - take;
        if self.used == 0 { self.bytes.push(0); }
        let last = self.bytes.len() - 1;
        let byte = self.bytes[last] as u64;
        let piece = ((value >> low) & (0xffu64 >> (8 - take))) << gap;
        #[cfg(verus_keep_ghost)]
        proof! { placed_piece(byte, value, low, take, gap, 0); }
        self.bytes[last] = (byte | piece) as u8;
        self.used = (self.used + take) % 8;
        #[cfg(verus_keep_ghost)]
        proof! {
            let start = old(self).end();
            assert(start == 8 * last + old(self).used);
            assert(self.end() == start + take);
            assert forall|at: int| 0 <= at < 8 * self.bytes@.len() implies
                #[trigger] bit(self.bytes@, at) == ((at < start && bit(old(self).bytes@, at))
                    || (start <= at < start + take && one(value, low + take - 1 - (at - start)))) by {
                if at / 8 == last {
                    let place = (7 - at % 8) as u64;
                    placed_piece(byte, value, low, take, gap, place);
                    if old(self).used == 0 {
                        assert(byte == 0);
                        no_bit_of_zero(place);
                    } else {
                        assert(bit(old(self).bytes@, at) == one(byte, place as int));
                    }
                } else {
                    assert(at < start);
                    assert(self.bytes@[at / 8] == old(self).bytes@[at / 8]);
                }
            }
            assert(self.written() =~= old(self).written()
                + Seq::new(take as nat, |k: int| one(value, low + take - 1 - k)));
        }
    }

    /// Appends the low `count` bits of `value`, most significant first.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(), count <= 64,
        ensures final(self).well(), final(self).written() == old(self).written() + bits_of(value, count as int),
    ))]
    pub fn write(&mut self, value: u64, count: u64) {
        let mut left = count;
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.written() =~= old(self).written() + bits_of(value, count as int).take(0)); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), left <= count <= 64,
                self.written() == old(self).written() + bits_of(value, count as int).take(count - left),
            decreases left,
        ))]
        while left > 0 {
            let free = 8 - self.used;
            let take = if free < left { free } else { left };
            self.append(value, left - take, take);
            left -= take;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.written() =~= old(self).written() + bits_of(value, count as int).take(count - left));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(bits_of(value, count as int).take(count as int) =~= bits_of(value, count as int)); }
    }

    /// The bytes. Fewer than eight clear bits follow the last value.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            self.written().len() <= stream(out@).len() < self.written().len() + 8,
            stream(out@).take(self.written().len() as int) == self.written(),
            forall|at: int| self.written().len() <= at < stream(out@).len() ==> !#[trigger] bit(out@, at),
    ))]
    pub fn finish(self) -> Vec<u8> {
        #[cfg(verus_keep_ghost)]
        proof! { assert(stream(self.bytes@).take(self.end()) =~= self.written()); }
        self.bytes
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> BitReader<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.well(), out.position() == 0, out.source() == bytes@,
    ))]
    pub fn new(bytes: &'a [u8]) -> Self { Self { bytes, next: 0, used: 0 } }

    /// Takes `take` bits off the byte that holds the next one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(), old(self).next < old(self).bytes@.len(), 1 <= take, old(self).used + take <= 8,
        ensures
            final(self).well(),
            final(self).source() == old(self).source(),
            final(self).position() == old(self).position() + take,
            out >> take == 0,
            forall|j: int| 0 <= j < take ==>
                #[trigger] one(out, j) == bit(old(self).source(), old(self).position() + take - 1 - j),
    ))]
    fn piece(&mut self, take: u64) -> u64 {
        let gap = 8 - self.used - take;
        let byte = self.bytes[self.next] as u64;
        let piece = (byte >> gap) & (0xffu64 >> (8 - take));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(piece >> take == 0) by (bit_vector)
                requires piece == (byte >> gap) & (0xffu64 >> sub(8, take)), 1 <= take, take <= 8;
            assert forall|j: int| 0 <= j < take implies
                #[trigger] one(piece, j) == bit(self.source(), self.position() + take - 1 - j) by {
                let at = self.position() + take - 1 - j;
                assert(at / 8 == self.next && at % 8 == self.used + take - 1 - j);
                taken_piece(byte, gap, take, j as u64);
            }
        }
        if self.used + take == 8 {
            self.next += 1;
            self.used = 0;
        } else {
            self.used += take;
        }
        piece
    }

    /// The value of the next `count` bits. `None` where fewer are left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(), count <= 64,
        ensures
            final(self).well(),
            final(self).source() == old(self).source(),
            match out {
                Some(value) => {
                    &&& narrow(value, count as int)
                    &&& final(self).position() == old(self).position() + count
                    &&& final(self).position() <= stream(old(self).source()).len()
                    &&& bits_of(value, count as int)
                        == stream(old(self).source()).subrange(old(self).position(), final(self).position())
                },
                None => old(self).position() + count > stream(old(self).source()).len(),
            },
    ))]
    pub fn read(&mut self, count: u64) -> Option<u64> {
        let mut value = 0u64;
        let mut left = count;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(0u64 >> 0u64 == 0) by (bit_vector);
            assert(bits_of(value, 0) =~= stream(self.source()).subrange(self.position(), self.position()));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), self.source() == old(self).source(), left <= count <= 64,
                self.position() == old(self).position() + count - left,
                self.position() <= stream(self.source()).len(),
                0 <= old(self).position(),
                narrow(value, count - left),
                bits_of(value, count - left)
                    == stream(self.source()).subrange(old(self).position(), self.position()),
            decreases left,
        ))]
        while left > 0 {
            if self.next >= self.bytes.len() { return None; }
            let free = 8 - self.used;
            let take = if free < left { free } else { left };
            let piece = self.piece(take);
            let joined = (value << take) | piece;
            #[cfg(verus_keep_ghost)]
            proof! {
                let done = count - left;
                let from = old(self).position();
                let bits = stream(self.source());
                joined_is_narrow(value, piece, done as u64, take);
                assert forall|k: int| 0 <= k < done + take implies
                    #[trigger] bits_of(joined, done + take)[k] == bits[from + k] by {
                    let at = done + take - 1 - k;
                    joined_piece(value, piece, take, at as u64);
                    if k < done {
                        assert(bits_of(value, done)[k] == bits.subrange(from, from + done)[k]);
                    } else {
                        assert(one(piece, at) == bit(self.source(), from + done + take - 1 - at));
                    }
                }
                assert(bits_of(joined, done + take) =~= bits.subrange(from, from + done + take));
            }
            value = joined;
            left -= take;
        }
        Some(value)
    }

    /// Whether a whole byte is left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == (self.position() + 8 <= stream(self.source()).len()),
    ))]
    pub fn has_spare_byte(&self) -> bool {
        let from = if self.used == 0 { self.next } else { self.next + 1 };
        from < self.bytes.len()
    }

    /// Whether a bit is set in what is left of the byte that is begun.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures !out <==> forall|at: int| self.position() <= at < 8 * ((self.position() + 7) / 8) ==>
            !#[trigger] bit(self.source(), at),
    ))]
    pub fn has_set_padding(&self) -> bool {
        if self.used == 0 { return false; }
        let used = self.used;
        let byte = self.bytes[self.next] as u64;
        let padding = byte & (0xffu64 >> used);
        #[cfg(verus_keep_ghost)]
        proof! {
            let from = self.position();
            assert((from + 7) / 8 == self.next + 1);
            if padding == 0 {
                assert forall|at: int| from <= at < 8 * ((from + 7) / 8) implies !#[trigger] bit(self.source(), at) by {
                    assert(at / 8 == self.next);
                    let place = (7 - at % 8) as u64;
                    assert((byte >> place) & 1u64 != 1u64) by (bit_vector)
                        requires byte & (0xffu64 >> used) == 0, 0 < used, used < 8, add(place, used) < 8, place < 8;
                }
            } else {
                axiom_u64_trailing_zeros(padding);
                let place = u64_trailing_zeros(padding) as u64;
                assert(add(place, used) < 8 && place < 8 && (byte >> place) & 1u64 == 1u64) by (bit_vector)
                    requires
                        padding == byte & (0xffu64 >> used), (padding >> place) & 1u64 == 1u64, 0 < used, used < 8,
                        place < 64;
                let at = 8 * self.next + 7 - place;
                assert(at / 8 == self.next && at % 8 == 7 - place);
                assert(bit(self.source(), at));
            }
        }
        padding != 0
    }
}

#[cfg(test)]
mod tests {
    use super::{BitReader, BitWriter};

    #[test]
    fn values_of_every_width_read_back_and_the_rest_of_the_last_byte_is_clear() {
        for shift in 0..8 {
            let values = (0..=64u64).map(|count| {
                let ones = if count == 0 { 0 } else { u64::MAX >> (64 - count) };
                (0xa5c3_96e1_780f_4b2d & ones, count)
            }).collect::<Vec<_>>();
            let mut out = BitWriter::new();
            out.write(0, shift);
            for (value, count) in &values { out.write(*value, *count); }
            let bytes = out.finish();
            assert_eq!(bytes.len() as u64, (shift + 64 * 65 / 2).div_ceil(8));
            let mut input = BitReader::new(&bytes);
            assert_eq!(input.read(shift), Some(0));
            for (value, count) in values { assert_eq!(input.read(count), Some(value)); }
            assert!(!input.has_spare_byte() && !input.has_set_padding());
            assert_eq!(input.read(8), None);
        }
    }

    #[test]
    fn bits_stand_highest_first_and_a_value_loses_what_is_past_its_width() {
        let mut out = BitWriter::new();
        out.write(0b10, 2);
        out.write(0xfff, 5);
        let bytes = out.finish();
        assert_eq!(bytes, [0b1011_1110]);
        let mut input = BitReader::new(&[0b1011_1111, 0]);
        assert_eq!(input.read(7), Some(0b101_1111));
        assert!(input.has_spare_byte() && input.has_set_padding());
    }
}
