//! Where a serialized bitmap keeps its containers: the header, the tables behind it, and the bytes of each container.
//!
//! The first number says whether some containers hold runs. A bitmap with runs has one flag for each container, and a table
//! of offsets only from four containers on. A bitmap without runs always has the offsets. [`Layout::described`] gives a
//! container only where its offset is the place that the reader stands at, so no container is read from another place than
//! the table says. `verification/verus/bitmap_layout` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use {
    rtdb_storage_encoding::field::{number16, number32, taken},
    vstd::{bytes::spec_u64_from_le_bytes, prelude::*, std_specs::bits::axiom_u64_count_ones},
};

/// The first number of a bitmap without runs. The number of containers follows it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PLAIN: u32 = 12346;
/// The low half of the first number of a bitmap with runs. The high half is one less than the number of containers.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WITH_RUNS: u32 = 12347;
/// The least number of containers for which a bitmap with runs has a table of offsets.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const OFFSETS_FROM: usize = 4;
/// The most values that a container keeps as a list.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LISTED: usize = 4096;

/// The tables in front of the containers.
pub struct Layout<'a> {
    count: usize,
    flags: Option<&'a [u8]>,
    descriptions: &'a [u8],
    offsets: Option<&'a [u8]>,
}

/// What the tables say of one container.
pub struct Described {
    pub key: u16,
    /// How many values it holds.
    pub cardinality: usize,
    pub runs: bool,
}

/// The bytes of one container.
pub enum Body<'a> {
    /// Four bytes for each run.
    Runs(&'a [u8]),
    /// Two bytes for each value.
    List(&'a [u8]),
    /// One bit for each low value.
    Bits(&'a [u8]),
}

#[cfg(verus_keep_ghost)]
verus! {

pub ghost struct Tables {
    pub count: int,
    pub flags: Option<Seq<u8>>,
    pub descriptions: Seq<u8>,
    pub offsets: Option<Seq<u8>>,
}

pub open spec fn tables_in(input: Seq<u8>, count: int, flags: Option<Seq<u8>>) -> Option<(Tables, Seq<u8>)> {
    if count > 0x1_0000 {
        None
    } else {
        match taken(input, 4 * count) {
            Some((descriptions, rest)) => if flags is None || count >= OFFSETS_FROM {
                match taken(rest, 4 * count) {
                    Some((offsets, rest)) => Some((Tables { count, flags, descriptions, offsets: Some(offsets) }, rest)),
                    None => None,
                }
            } else {
                Some((Tables { count, flags, descriptions, offsets: None }, rest))
            },
            None => None,
        }
    }
}

/// The tables in front of `input` and the bytes after them.
pub open spec fn layout_in(input: Seq<u8>) -> Option<(Tables, Seq<u8>)> {
    match taken(input, 4) {
        Some((first, rest)) => {
            let cookie = number32(first);
            if cookie == PLAIN {
                match taken(rest, 4) {
                    Some((count, rest)) => tables_in(rest, number32(count) as int, None),
                    None => None,
                }
            } else if cookie % 0x1_0000 == WITH_RUNS {
                let count = cookie / 0x1_0000 + 1;
                match taken(rest, (count + 7) / 8) {
                    Some((flags, rest)) => tables_in(rest, count, Some(flags)),
                    None => None,
                }
            } else {
                None
            }
        },
        None => None,
    }
}

impl Tables {
    pub open spec fn key(self, at: int) -> u16 { number16(self.descriptions.subrange(4 * at, 4 * at + 2)) }

    pub open spec fn cardinality(self, at: int) -> int {
        number16(self.descriptions.subrange(4 * at + 2, 4 * at + 4)) + 1
    }

    pub open spec fn has_runs(self, at: int) -> bool {
        match self.flags {
            Some(flags) => (flags[at / 8] >> ((at % 8) as u8)) & 1u8 == 1u8,
            None => false,
        }
    }

    /// Whether container `at` may begin at the byte `place` of the bitmap.
    pub open spec fn begins(self, at: int, place: int) -> bool {
        match self.offsets {
            Some(offsets) => number32(offsets.subrange(4 * at, 4 * at + 4)) == place,
            None => true,
        }
    }
}

impl Layout<'_> {
    pub closed spec fn tables(self) -> Tables {
        Tables {
            count: self.count as int,
            flags: match self.flags { Some(flags) => Some(flags@), None => None },
            descriptions: self.descriptions@,
            offsets: match self.offsets { Some(offsets) => Some(offsets@), None => None },
        }
    }

    pub closed spec fn well(self) -> bool {
        &&& self.count <= 0x1_0000
        &&& self.descriptions@.len() == 4 * self.count
        &&& self.flags matches Some(flags) ==> flags@.len() == (self.count + 7) / 8
        &&& self.offsets matches Some(offsets) ==> offsets@.len() == 4 * self.count
    }
}

/// The bytes of the container that `next` describes, and the bytes after them.
pub open spec fn body_in(input: Seq<u8>, next: Described) -> Option<(Seq<u8>, Seq<u8>)> {
    if next.runs {
        match taken(input, 2) { Some((count, rest)) => taken(rest, 4 * number16(count)), None => None }
    } else if next.cardinality <= LISTED {
        taken(input, 2 * next.cardinality)
    } else {
        taken(input, 8192)
    }
}

impl Body<'_> {
    pub open spec fn bytes(self) -> Seq<u8> {
        match self { Body::Runs(bytes) => bytes@, Body::List(bytes) => bytes@, Body::Bits(bytes) => bytes@ }
    }
}

/// The bits that are set in the first `words` words of eight bytes.
#[verifier::opaque]
pub open spec fn ones_in(bits: Seq<u8>, words: nat) -> int
    decreases words,
{
    if words == 0 {
        0
    } else {
        ones_in(bits, (words - 1) as nat) + spec_u64_from_le_bytes(bits.subrange(8 * words - 8, 8 * words as int)).count_ones()
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at + 2 <= bytes@.len(),
    ensures out == number16(bytes@.subrange(at as int, at + 2)),
))]
fn number16_at(bytes: &[u8], at: usize) -> u16 {
    #[cfg(verus_keep_ghost)]
    proof! {
        let part = bytes@.subrange(at as int, at + 2);
        assert(part[0] == bytes@[at as int] && part[1] == bytes@[at + 1]);
    }
    (bytes[at] as u16) | ((bytes[at + 1] as u16) << 8u16)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at + 4 <= bytes@.len(),
    ensures out == number32(bytes@.subrange(at as int, at + 4)),
))]
fn number32_at(bytes: &[u8], at: usize) -> u32 {
    #[cfg(verus_keep_ghost)]
    proof! {
        let part = bytes@.subrange(at as int, at + 4);
        assert(part[0] == bytes@[at as int] && part[1] == bytes@[at + 1]);
        assert(part[2] == bytes@[at + 2] && part[3] == bytes@[at + 3]);
    }
    (bytes[at] as u32) | ((bytes[at + 1] as u32) << 8u32) | ((bytes[at + 2] as u32) << 16u32) | ((bytes[at + 3] as u32) << 24u32)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Layout<'a> {
    /// The tables in front of `bytes` and the bytes after them. `None` where a table is cut off or the first number is
    /// that of no bitmap.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some((layout, rest)) ==> layout.well() && layout_in(bytes@) == Some((layout.tables(), rest@)),
        out is None ==> layout_in(bytes@) is None,
    ))]
    pub fn read(bytes: &'a [u8]) -> Option<(Self, &'a [u8])> {
        let mut rest: &'a [u8] = bytes;
        let cookie = match field::u32_le(&mut rest) { Some(cookie) => cookie, None => return None };
        let mut flags: Option<&'a [u8]> = None;
        let count = if cookie == PLAIN {
            match field::u32_le(&mut rest) { Some(count) => count as usize, None => return None }
        } else if cookie % 0x1_0000 == WITH_RUNS {
            let count = (cookie / 0x1_0000) as usize + 1;
            match field::take(&mut rest, (count + 7) / 8) { Some(part) => flags = Some(part), None => return None }
            count
        } else {
            return None;
        };
        if count > 0x1_0000 { return None; }
        let descriptions = match field::take(&mut rest, 4 * count) { Some(part) => part, None => return None };
        let offsets = if flags.is_none() || count >= OFFSETS_FROM {
            match field::take(&mut rest, 4 * count) { Some(part) => Some(part), None => return None }
        } else {
            None
        };
        Some((Self { count, flags, descriptions, offsets }, rest))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.tables().count))]
    pub fn count(&self) -> usize { self.count }

    /// What the tables say of container `at`, for a reader that stands at the byte `place` of the bitmap. `None` where
    /// there is no such container or its offset is another place.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out is Some <==> at < self.tables().count && self.tables().begins(at as int, place as int),
            out matches Some(next) ==> next.key == self.tables().key(at as int)
                && next.cardinality == self.tables().cardinality(at as int) && next.runs == self.tables().has_runs(at as int),
    ))]
    pub fn described(&self, at: usize, place: usize) -> Option<Described> {
        if at >= self.count { return None; }
        if let Some(offsets) = self.offsets {
            if number32_at(offsets, 4 * at) as usize != place { return None; }
        }
        let runs = match self.flags {
            Some(flags) => (flags[at / 8] >> ((at % 8) as u8)) & 1u8 == 1u8,
            None => false,
        };
        Some(Described {
            key: number16_at(self.descriptions, 4 * at),
            cardinality: number16_at(self.descriptions, 4 * at + 2) as usize + 1,
            runs,
        })
    }
}

/// Takes the bytes of the container that `next` describes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(body) ==> body_in((*old(input))@, *next) == Some((body.bytes(), (*final(input))@))
        && (body is Runs <==> next.runs) && (body is List <==> !next.runs && next.cardinality <= LISTED),
    out is None ==> body_in((*old(input))@, *next) is None,
))]
pub fn take_body<'a>(input: &mut &'a [u8], next: &Described) -> Option<Body<'a>> {
    if next.runs {
        let count = match field::u16_le(input) { Some(count) => count as usize, None => return None };
        match field::take(input, 4 * count) { Some(runs) => Some(Body::Runs(runs)), None => None }
    } else if next.cardinality <= LISTED {
        match field::take(input, 2 * next.cardinality) { Some(list) => Some(Body::List(list)), None => None }
    } else {
        match field::take(input, 8192) { Some(bits) => Some(Body::Bits(bits)), None => None }
    }
}

/// How many low values the bitmap marks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ones_in(bits@, 1024)))]
pub fn ones(bits: &[u8; 8192]) -> usize {
    let mut word = 0usize;
    let mut count = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(ones_in(bits@, 0) == 0) by { reveal(ones_in); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant word <= 1024, count == ones_in(bits@, word as nat), count <= 64 * word,
        decreases 1024 - word,
    ))]
    while word < 1024 {
        let at = 8 * word;
        let bytes = [
            bits[at], bits[at + 1], bits[at + 2], bits[at + 3], bits[at + 4], bits[at + 5], bits[at + 6], bits[at + 7],
        ];
        let value = u64::from_le_bytes(bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@ =~= bits@.subrange(8 * (word + 1) - 8, 8 * (word + 1)));
            axiom_u64_count_ones(value);
            assert(ones_in(bits@, (word + 1) as nat) == count + value.count_ones()) by { reveal(ones_in); }
        }
        count += value.count_ones() as usize;
        word += 1;
    }
    count
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_container_is_described_only_at_its_own_offset() {
        // One container under key 3 with two values, and its offset 16.
        let bytes = [58, 48, 0, 0, 1, 0, 0, 0, 3, 0, 1, 0, 16, 0, 0, 0, 5, 0, 9, 0, 7];
        let (layout, mut body) = Layout::read(&bytes).unwrap();
        assert_eq!((layout.count(), body.len()), (1, 5));
        assert!(layout.described(0, 15).is_none() && layout.described(1, 16).is_none());
        let next = layout.described(0, 16).unwrap();
        assert_eq!((next.key, next.cardinality, next.runs), (3, 2, false));
        assert!(matches!(take_body(&mut body, &next), Some(Body::List([5, 0, 9, 0]))));
        assert_eq!(body, [7]);
        assert!((0..16).all(|end| Layout::read(&bytes[..end]).is_none()));
    }

    #[test]
    fn the_marks_of_a_bitmap_are_counted() {
        let mut bits = [0; 8192];
        assert_eq!(ones(&bits), 0);
        (bits[0], bits[8191]) = (0b101, 0x80);
        assert_eq!(ones(&bits), 3);
        assert_eq!(ones(&[0xff; 8192]), 65_536);
    }
}
