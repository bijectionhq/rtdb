//! A compressed set of 64-bit segment identifiers (`UnitSegmentBitmap`): the segments one erasure unit's rows are stored in.
//!
//! The set is a sorted sequence of 64-bit word chunks over the identifier space: identifier `id` is bit `id % 64` of word
//! `id / 64`. A word holding some but not all of its 64 identifiers is a literal chunk, and a maximal run of consecutive full
//! words is one fill chunk, so a sparse set costs one chunk per touched word and a dense range costs one chunk in all.
//! The representation is canonical: no chunk is empty, every full word belongs to a fill, and no two fills touch, so equal
//! sets have equal chunks and equal encodings.
//!
//! Wire form, `rtdb.segment-bitmap.v1`: the chunk count as a LEB128 varint, then for each chunk the number of words between
//! the end of the chunk before it (word zero for the first) and its start, and a header varint whose two low bits name its
//! kind and whose high bits carry its payload:
//!
//! * `0`: a word with one identifier, the payload its bit position;
//! * `1`: a literal word with two to sixty-three identifiers, followed by its eight little-endian bytes;
//! * `2`: a fill, the payload its word count.
//!
//! Every varint is minimal and the decoder refuses any other form, so one set has exactly one encoding.

use rtdb_value::{error::{Anomaly, Result}, varint};

use crate::field;

use chunks::{Chunk, Chunks, Merge};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod chunks;

const MAGIC: &[u8; 4] = b"RSB1";
const SINGLE: u64 = 0;
const LITERAL: u64 = 1;
const FILL: u64 = 2;

/// The compressed, canonical set of the segment identifiers one unit is stored in.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnitSegmentBitmap {
    chunks: Chunks,
}

impl UnitSegmentBitmap {
    pub fn new() -> Self { Self::default() }

    pub fn is_empty(&self) -> bool { self.chunks.as_slice().is_empty() }

    /// The number of identifiers in the set; the whole identifier space holds 2^64 of them.
    pub fn len(&self) -> u128 {
        self.chunks.as_slice().iter().map(|chunk| match *chunk {
            Chunk::Word { bits, .. } => u128::from(bits.count_ones()),
            Chunk::Fill { words, .. } => u128::from(words) * 64,
        }).sum()
    }

    /// The number of chunks the set is stored as, which bounds the cost of every set operation.
    pub fn chunk_count(&self) -> usize { self.chunks.as_slice().len() }

    pub fn contains(&self, id: u64) -> bool { self.chunks.contains(id) }

    /// Adds `id`, returning whether it was absent.
    pub fn insert(&mut self, id: u64) -> bool { self.chunks.insert(id) }

    /// Removes `id`, returning whether it was present.
    pub fn remove(&mut self, id: u64) -> bool { self.chunks.remove(id) }

    /// The identifiers, ascending.
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.chunks.as_slice().iter().flat_map(|chunk| {
            let (start, words, bits) = match *chunk {
                Chunk::Word { word, bits } => (word, 1, bits),
                Chunk::Fill { word, words } => (word, words, !0),
            };
            (start..start + words).flat_map(move |word| Bits(bits).map(move |bit| word << 6 | u64::from(bit)))
        })
    }

    /// The identifiers in either set.
    pub fn union(&self, other: &Self) -> Self { self.merged(other, Merge::Either) }

    /// The identifiers in this set and not in `other`.
    pub fn difference(&self, other: &Self) -> Self { self.merged(other, Merge::Without) }

    /// The identifiers in both sets.
    pub fn intersection(&self, other: &Self) -> Self { self.merged(other, Merge::Both) }

    fn merged(&self, other: &Self, side: Merge) -> Self { Self { chunks: self.chunks.merged(&other.chunks, side) } }

    /// Whether the sets share an identifier.
    pub fn intersects(&self, other: &Self) -> bool { !self.intersection(other).is_empty() }

    /// Adds every identifier of `other`.
    pub fn union_with(&mut self, other: &Self) {
        if other.is_empty() { return; }
        *self = self.union(other);
    }

    /// Removes every identifier of `other`.
    #[cfg(test)]
    pub fn difference_with(&mut self, other: &Self) {
        if other.is_empty() || self.is_empty() { return; }
        *self = self.difference(other);
    }

    /// Appends the set's wire form, without its magic, to `out`: the form a containing encoding embeds.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        varint::append(out, self.chunks.as_slice().len() as u64);
        let mut end = 0;
        for chunk in self.chunks.as_slice() {
            varint::append(out, chunk.start() - end);
            match *chunk {
                Chunk::Word { bits, .. } if bits.count_ones() == 1 => varint::append(out, u64::from(bits.trailing_zeros()) << 2 | SINGLE),
                Chunk::Word { bits, .. } => {
                    varint::append(out, LITERAL);
                    out.extend_from_slice(&bits.to_le_bytes());
                }
                Chunk::Fill { words, .. } => varint::append(out, words << 2 | FILL),
            }
            end = chunk.end();
        }
    }

    /// Reads one set's wire form, without its magic, from the front of `input`, advancing it past the set.
    /// On any refusal the original cursor is unchanged.
    pub fn decode_from(cursor: &mut &[u8]) -> Result<Self> {
        let mut input = *cursor;
        let count = varint::read(&mut input, corrupt)?;
        // Every chunk takes at least two bytes, so a count the bytes cannot carry is refused before it is allocated.
        if count > input.len() as u64 / 2 { return Err(corrupt("its chunk count exceeds its bytes")); }
        let mut chunks = Chunks::with_capacity(count as usize);
        for _ in 0..count {
            let gap = varint::read(&mut input, corrupt)?;
            let word = chunks.end().checked_add(gap).ok_or_else(|| corrupt("a chunk starts past the identifier space"))?;
            let header = varint::read(&mut input, corrupt)?;
            let (kind, payload) = (header & 3, header >> 2);
            let chunk = match kind {
                SINGLE if payload < 64 => Chunk::Word { word, bits: 1 << payload },
                SINGLE => return Err(corrupt("a single identifier's bit is past its word")),
                LITERAL if payload == 0 => {
                    let bits = field::u64_le(&mut input).ok_or_else(|| corrupt("a literal word is truncated"))?;
                    if bits.count_ones() == 1 { return Err(corrupt("a literal word holds a single identifier")); }
                    Chunk::Word { word, bits }
                }
                FILL => Chunk::Fill { word, words: payload },
                _ => return Err(corrupt("a chunk's kind is unknown")),
            };
            if !chunks.accept(chunk) {
                return Err(corrupt("a chunk is empty, is a full literal, touches a fill it belongs to or runs past the identifier space"));
            }
        }
        *cursor = input;
        Ok(Self { chunks })
    }

    /// The standalone wire form: the magic `RSB1` and the set.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        self.encode_into(&mut out);
        out
    }

    /// The set a standalone wire form `bytes` holds; refuses a wrong magic, a non-canonical form or a trailing byte.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes.strip_prefix(MAGIC.as_slice()).ok_or_else(|| corrupt("it does not begin with its magic"))?;
        let set = Self::decode_from(&mut rest)?;
        if !rest.is_empty() { return Err(corrupt("bytes follow its last chunk")); }
        Ok(set)
    }
}

impl FromIterator<u64> for UnitSegmentBitmap {
    fn from_iter<I: IntoIterator<Item = u64>>(ids: I) -> Self {
        let mut set = Self::new();
        set.extend(ids);
        set
    }
}

impl Extend<u64> for UnitSegmentBitmap {
    fn extend<I: IntoIterator<Item = u64>>(&mut self, ids: I) {
        for id in ids { self.insert(id); }
    }
}

/// The set bits of a word, ascending.
struct Bits(u64);

impl Iterator for Bits {
    type Item = u8;

    fn next(&mut self) -> Option<u8> {
        if self.0 == 0 { return None; }
        let bit = self.0.trailing_zeros() as u8;
        self.0 &= self.0 - 1;
        Some(bit)
    }
}

fn corrupt(message: &str) -> Anomaly {
    crate::errors::SEGMENT_BITMAP.because(format_args!("A segment bitmap is malformed: {message}"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// A deterministic pseudo-random stream (SplitMix64).
    fn stream(mut seed: u64) -> impl Iterator<Item = u64> {
        std::iter::from_fn(move || {
            seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            Some(z ^ (z >> 31))
        })
    }

    /// A mixed workload: sparse identifiers, a dense range and identifiers at the ends of the space.
    fn sample(seed: u64, spread: u64) -> BTreeSet<u64> {
        let mut ids: BTreeSet<u64> = stream(seed).take(300).map(|id| id % spread).collect();
        let base = stream(seed ^ 7).next().unwrap() % (spread - 1_000);
        ids.extend(base..base + 700);
        ids.extend([0, 63, 64, u64::MAX, u64::MAX - 64]);
        ids
    }

    fn of(ids: &BTreeSet<u64>) -> UnitSegmentBitmap { ids.iter().copied().collect() }

    fn assert_canonical(set: &UnitSegmentBitmap) {
        for pair in set.chunks.as_slice().windows(2) {
            assert!(pair[0].end() <= pair[1].start(), "chunks ascend without overlap: {pair:?}");
            assert!(!matches!(pair, [Chunk::Fill { .. }, Chunk::Fill { .. }] if pair[0].end() == pair[1].start()), "fills touch: {pair:?}");
        }
        for chunk in set.chunks.as_slice() {
            if let Chunk::Word { bits, .. } = chunk { assert!(*bits != 0 && *bits != !0, "a literal is empty or full: {chunk:?}"); }
            if let Chunk::Fill { words, .. } = chunk { assert!(*words > 0); }
        }
    }

    #[test]
    fn membership_insertion_and_removal_match_an_ordered_set() {
        for (seed, spread) in [(1, 10_000), (2, 1 << 20), (3, u64::MAX)] {
            let mut reference = sample(seed, spread);
            let mut set = of(&reference);
            assert_canonical(&set);
            assert_eq!(set.iter().collect::<Vec<_>>(), reference.iter().copied().collect::<Vec<_>>());
            assert_eq!(set.len(), reference.len() as u128);
            for id in stream(seed ^ 99).take(400).map(|id| id % spread) {
                assert_eq!(set.contains(id), reference.contains(&id));
                if id % 2 == 0 {
                    assert_eq!(set.insert(id), reference.insert(id));
                } else {
                    assert_eq!(set.remove(id), reference.remove(&id));
                }
                assert_canonical(&set);
            }
            for id in reference.iter().step_by(3).copied().collect::<Vec<_>>() {
                assert!(set.remove(id));
                reference.remove(&id);
            }
            assert_canonical(&set);
            assert_eq!(set, of(&reference), "equal sets are equal however they were built");
            assert_eq!(set.iter().collect::<BTreeSet<_>>(), reference);
        }
    }

    #[test]
    fn a_dense_range_is_one_fill_and_splits_and_heals_around_a_removal() {
        let mut set: UnitSegmentBitmap = (64..64 * 101).collect();
        assert_eq!(set.chunk_count(), 1);
        assert_eq!(set.encode().len(), 4 + 1 + 1 + 2, "a hundred full words cost a few bytes");
        assert!(set.remove(64 * 50 + 3));
        assert_eq!(set.chunk_count(), 3);
        assert!(set.insert(64 * 50 + 3));
        assert_eq!(set.chunk_count(), 1);
        assert_eq!(set, (64..64 * 101).collect());
    }

    #[test]
    fn union_difference_and_intersection_match_ordered_set_algebra() {
        for (left, right, spread) in [(10, 11, 5_000), (12, 13, 1 << 30), (14, 15, u64::MAX)] {
            let (a, b) = (sample(left, spread), sample(right, spread));
            let (x, y) = (of(&a), of(&b));
            for (got, expected) in [
                (x.union(&y), a.union(&b).copied().collect::<BTreeSet<_>>()),
                (x.difference(&y), a.difference(&b).copied().collect()),
                (y.difference(&x), b.difference(&a).copied().collect()),
                (x.intersection(&y), a.intersection(&b).copied().collect()),
            ] {
                assert_canonical(&got);
                assert_eq!(got, of(&expected));
            }
            assert!(x.intersects(&y), "both hold the ends of the space");
            let mut grown = x.clone();
            grown.union_with(&y);
            grown.difference_with(&x);
            assert_eq!(grown, y.difference(&x));
        }
        let full_words: UnitSegmentBitmap = (0..64 * 1_000).collect();
        let holes: UnitSegmentBitmap = (0..64 * 1_000).step_by(129).collect();
        assert_eq!(full_words.difference(&holes).union(&holes), full_words, "fills split and heal without expansion");
        assert!(UnitSegmentBitmap::new().union(&UnitSegmentBitmap::new()).is_empty());
    }

    #[test]
    fn the_wire_form_round_trips_and_is_deterministic() {
        for (seed, spread) in [(21, 4_096), (22, 1 << 40), (23, u64::MAX)] {
            let ids = sample(seed, spread);
            let set = of(&ids);
            let reversed: UnitSegmentBitmap = ids.iter().rev().copied().collect();
            assert_eq!(set.encode(), reversed.encode(), "insertion order does not reach the bytes");
            assert_eq!(UnitSegmentBitmap::decode(&set.encode()).unwrap(), set);
        }
        assert_eq!(UnitSegmentBitmap::decode(&UnitSegmentBitmap::new().encode()).unwrap(), UnitSegmentBitmap::new());
        let sparse: UnitSegmentBitmap = [3, 64 * 1_000 + 5].into_iter().collect();
        assert_eq!(sparse.encode(), [b"RSB1".as_slice(), &[2, 0, 3 << 2, 0xe7, 0x07, 5 << 2]].concat());
    }

    #[test]
    fn a_sparse_unit_costs_a_few_bytes_per_segment() {
        let set: UnitSegmentBitmap = (0..1_000u64).map(|n| n * 977 + 13).collect();
        let bytes = set.encode().len();
        assert!(bytes <= 4 + 2 + 1_000 * 4, "{bytes} bytes for a thousand scattered segments");
    }

    #[test]
    fn a_refusal_preserves_the_original_cursor() {
        for bytes in [&[0x80][..], &[1, 0, 0x80], &[1, 0, 1, 2], &[1, 0, 3], &[1, 0, 0x80, 0]] {
            let mut cursor = bytes;
            assert!(UnitSegmentBitmap::decode_from(&mut cursor).is_err());
            assert_eq!(cursor, bytes);
        }
        let mut cursor = &[1, 0, 0, 7, 9][..];
        UnitSegmentBitmap::decode_from(&mut cursor).unwrap();
        assert_eq!(cursor, &[7, 9]);
    }

    #[test]
    fn a_malformed_wire_form_is_refused() {
        let refused = |bytes: &[u8]| UnitSegmentBitmap::decode(&[b"RSB1".as_slice(), bytes].concat()).unwrap_err().code;
        assert_eq!(UnitSegmentBitmap::decode(b"RSB").unwrap_err().code, crate::errors::SEGMENT_BITMAP.code());
        assert_eq!(refused(&[1, 0, 0x80, 0x02]), crate::errors::SEGMENT_BITMAP.code(), "a bit past its word");
        assert_eq!(refused(&[1, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0]), crate::errors::SEGMENT_BITMAP.code(), "a literal with one identifier");
        assert_eq!(refused(&[1, 0, 1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]), crate::errors::SEGMENT_BITMAP.code(), "a full literal");
        assert_eq!(refused(&[2, 0, 1 << 2 | 2, 0, 1 << 2 | 2]), crate::errors::SEGMENT_BITMAP.code(), "two touching fills");
        assert_eq!(refused(&[1, 0, 2]), crate::errors::SEGMENT_BITMAP.code(), "an empty fill");
        assert_eq!(refused(&[1, 0, 3]), crate::errors::SEGMENT_BITMAP.code(), "an unknown kind");
        assert_eq!(refused(&[1, 0, 0x80, 0x00]), crate::errors::SEGMENT_BITMAP.code(), "a number that is not minimal");
        assert_eq!(refused(&[9, 0, 0]), crate::errors::SEGMENT_BITMAP.code(), "a count the bytes cannot carry");
        assert_eq!(refused(&[1, 0, 0, 0]), crate::errors::SEGMENT_BITMAP.code(), "a trailing byte");
        let past = [&[1u8][..], &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x04], &[0]].concat();
        assert_eq!(refused(&past), crate::errors::SEGMENT_BITMAP.code(), "a chunk past the identifier space");
    }
}
