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

const MAGIC: &[u8; 4] = b"RSB1";
/// The number of 64-bit words the identifier space spans.
const WORDS: u64 = 1 << 58;
const SINGLE: u64 = 0;
const LITERAL: u64 = 1;
const FILL: u64 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Chunk {
    /// The word `word`, holding the identifiers of `bits`: neither none nor all of them.
    Word { word: u64, bits: u64 },
    /// `words` consecutive full words starting at `word`.
    Fill { word: u64, words: u64 },
}

impl Chunk {
    const fn start(self) -> u64 {
        match self {
            Self::Word { word, .. } | Self::Fill { word, .. } => word,
        }
    }

    /// The word after the chunk's last.
    const fn end(self) -> u64 {
        match self {
            Self::Word { word, .. } => word + 1,
            Self::Fill { word, words } => word + words,
        }
    }
}

/// The compressed, canonical set of the segment identifiers one unit is stored in.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnitSegmentBitmap {
    chunks: Vec<Chunk>,
}

impl UnitSegmentBitmap {
    pub const fn new() -> Self { Self { chunks: Vec::new() } }

    pub fn is_empty(&self) -> bool { self.chunks.is_empty() }

    /// The number of identifiers in the set; the whole identifier space holds 2^64 of them.
    pub fn len(&self) -> u128 {
        self.chunks.iter().map(|chunk| match *chunk {
            Chunk::Word { bits, .. } => u128::from(bits.count_ones()),
            Chunk::Fill { words, .. } => u128::from(words) * 64,
        }).sum()
    }

    /// The number of chunks the set is stored as, which bounds the cost of every set operation.
    pub fn chunk_count(&self) -> usize { self.chunks.len() }

    /// The chunk holding word `word`, by its index.
    fn chunk_of(&self, word: u64) -> Option<usize> {
        let after = self.chunks.partition_point(|chunk| chunk.start() <= word);
        after.checked_sub(1).filter(|&index| self.chunks[index].end() > word)
    }

    fn word_bits(&self, word: u64) -> u64 {
        match self.chunk_of(word).map(|index| self.chunks[index]) {
            None => 0,
            Some(Chunk::Word { bits, .. }) => bits,
            Some(Chunk::Fill { .. }) => !0,
        }
    }

    pub fn contains(&self, id: u64) -> bool { self.word_bits(id >> 6) & (1 << (id & 63)) != 0 }

    /// Adds `id`, returning whether it was absent.
    pub fn insert(&mut self, id: u64) -> bool {
        let (word, bit) = (id >> 6, 1u64 << (id & 63));
        let bits = self.word_bits(word);
        if bits & bit != 0 { return false; }
        self.set_word(word, bits | bit);
        true
    }

    /// Removes `id`, returning whether it was present.
    pub fn remove(&mut self, id: u64) -> bool {
        let (word, bit) = (id >> 6, 1u64 << (id & 63));
        let bits = self.word_bits(word);
        if bits & bit == 0 { return false; }
        self.set_word(word, bits & !bit);
        true
    }

    /// Replaces word `word` by `bits`, restoring the canonical form around it: a cost of the chunks it moves, and constant
    /// where the word is at or past the last chunk, as identifiers registered in ascending order are.
    fn set_word(&mut self, word: u64, bits: u64) {
        let after = self.chunks.partition_point(|chunk| chunk.start() <= word);
        let (mut low, mut high) = (after, after);
        let mut pieces = Vec::with_capacity(5);
        if let Some(index) = after.checked_sub(1) && self.chunks[index].end() > word {
            low = index;
            if let Chunk::Fill { word: start, words } = self.chunks[index] {
                if start < word { pieces.push(Chunk::Fill { word: start, words: word - start }); }
                pieces.push(piece(word, bits));
                if start + words > word + 1 { pieces.push(Chunk::Fill { word: word + 1, words: start + words - word - 1 }); }
            } else {
                pieces.push(piece(word, bits));
            }
        } else {
            pieces.push(piece(word, bits));
        }
        if let Some(before) = low.checked_sub(1) {
            low = before;
            pieces.insert(0, self.chunks[before]);
        }
        if let Some(&next) = self.chunks.get(high) {
            high += 1;
            pieces.push(next);
        }
        let mut builder = Builder::default();
        for chunk in pieces {
            match chunk {
                Chunk::Word { word, bits } => builder.push(word, 1, bits),
                Chunk::Fill { word, words } => builder.push(word, words, !0),
            }
        }
        self.chunks.splice(low..high, builder.chunks);
    }

    /// The identifiers, ascending.
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.chunks.iter().flat_map(|chunk| {
            let (start, words, bits) = match *chunk {
                Chunk::Word { word, bits } => (word, 1, bits),
                Chunk::Fill { word, words } => (word, words, !0),
            };
            (start..start + words).flat_map(move |word| Bits(bits).map(move |bit| word << 6 | u64::from(bit)))
        })
    }

    /// The identifiers in either set.
    pub fn union(&self, other: &Self) -> Self { merge(self, other, |a, b| a | b) }

    /// The identifiers in this set and not in `other`.
    pub fn difference(&self, other: &Self) -> Self { merge(self, other, |a, b| a & !b) }

    /// The identifiers in both sets.
    pub fn intersection(&self, other: &Self) -> Self { merge(self, other, |a, b| a & b) }

    /// Whether the sets share an identifier.
    pub fn intersects(&self, other: &Self) -> bool { !self.intersection(other).is_empty() }

    /// Adds every identifier of `other`.
    pub fn union_with(&mut self, other: &Self) {
        if other.is_empty() { return; }
        *self = self.union(other);
    }

    /// Removes every identifier of `other`.
    pub fn difference_with(&mut self, other: &Self) {
        if other.is_empty() || self.is_empty() { return; }
        *self = self.difference(other);
    }

    /// Appends the set's wire form, without its magic, to `out`: the form a containing encoding embeds.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        varint::append(out, self.chunks.len() as u64);
        let mut end = 0;
        for chunk in &self.chunks {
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
        let count = read_varint(&mut input)?;
        // Every chunk takes at least two bytes, so a count the bytes cannot carry is refused before it is allocated.
        if count > input.len() as u64 / 2 { return Err(corrupt("its chunk count exceeds its bytes")); }
        let mut chunks = Vec::with_capacity(count as usize);
        let mut end = 0u64;
        for _ in 0..count {
            let gap = read_varint(&mut input)?;
            let word = end.checked_add(gap).filter(|&word| word < WORDS).ok_or_else(|| corrupt("a chunk starts past the identifier space"))?;
            let header = read_varint(&mut input)?;
            let (kind, payload) = (header & 3, header >> 2);
            let chunk = match kind {
                SINGLE if payload < 64 => Chunk::Word { word, bits: 1 << payload },
                SINGLE => return Err(corrupt("a single identifier's bit is past its word")),
                LITERAL if payload == 0 => {
                    let (bytes, rest) = input.split_first_chunk::<8>().ok_or_else(|| corrupt("a literal word is truncated"))?;
                    input = rest;
                    let bits = u64::from_le_bytes(*bytes);
                    if !(2..64).contains(&bits.count_ones()) { return Err(corrupt("a literal word is empty, single or full")); }
                    Chunk::Word { word, bits }
                }
                FILL if payload > 0 && payload <= WORDS - word => {
                    if gap == 0 && matches!(chunks.last(), Some(Chunk::Fill { .. })) {
                        return Err(corrupt("two fills touch"));
                    }
                    Chunk::Fill { word, words: payload }
                }
                FILL => return Err(corrupt("a fill is empty or runs past the identifier space")),
                _ => return Err(corrupt("a chunk's kind is unknown")),
            };
            end = chunk.end();
            chunks.push(chunk);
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

/// The canonical chunk of one word holding `bits`, a fill of one where it is full; an empty word is a zero-bit literal the
/// builder drops.
const fn piece(word: u64, bits: u64) -> Chunk {
    if bits == !0 { Chunk::Fill { word, words: 1 } } else { Chunk::Word { word, bits } }
}

/// Collects words in ascending order into canonical chunks.
#[derive(Default)]
struct Builder {
    chunks: Vec<Chunk>,
}

impl Builder {
    /// Appends `words` words from `word` on, each holding `bits`; a run of more than one word is empty or full.
    fn push(&mut self, word: u64, words: u64, bits: u64) {
        debug_assert!(words == 1 || bits == 0 || bits == !0, "only a uniform stretch spans words");
        if bits == 0 { return; }
        if bits != !0 {
            self.chunks.push(Chunk::Word { word, bits });
            return;
        }
        match self.chunks.last_mut() {
            Some(Chunk::Fill { word: start, words: held }) if *start + *held == word => *held += words,
            _ => self.chunks.push(Chunk::Fill { word, words }),
        }
    }
}

/// A walk over one set's words that reports, at a word, its bits and how many words from it on hold the same.
struct Cursor<'a> {
    chunks: &'a [Chunk],
    next: usize,
}

impl Cursor<'_> {
    fn done(&self) -> bool { self.next == self.chunks.len() }

    fn start(&self) -> Option<u64> { self.chunks.get(self.next).map(|chunk| chunk.start()) }

    /// The bits of word `at` and the length of the uniform stretch it begins.
    fn at(&self, at: u64) -> (u64, u64) {
        match self.chunks.get(self.next) {
            None => (0, WORDS - at),
            Some(chunk) if chunk.start() > at => (0, chunk.start() - at),
            Some(Chunk::Word { bits, .. }) => (*bits, 1),
            Some(Chunk::Fill { word, words }) => (!0, word + words - at),
        }
    }

    fn advance_to(&mut self, at: u64) {
        while self.chunks.get(self.next).is_some_and(|chunk| chunk.end() <= at) { self.next += 1; }
    }
}

/// The set whose every word is `op` of the two sets' words, in one pass over both sets' chunks: a fill is never expanded.
fn merge(a: &UnitSegmentBitmap, b: &UnitSegmentBitmap, op: impl Fn(u64, u64) -> u64) -> UnitSegmentBitmap {
    let (mut a, mut b) = (Cursor { chunks: &a.chunks, next: 0 }, Cursor { chunks: &b.chunks, next: 0 });
    let mut builder = Builder::default();
    let Some(mut at) = a.start().into_iter().chain(b.start()).min() else { return UnitSegmentBitmap::new() };
    while !(a.done() && b.done()) {
        let ((bits_a, run_a), (bits_b, run_b)) = (a.at(at), b.at(at));
        let run = run_a.min(run_b);
        builder.push(at, run, op(bits_a, bits_b));
        at += run;
        a.advance_to(at);
        b.advance_to(at);
    }
    UnitSegmentBitmap { chunks: builder.chunks }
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
    Anomaly::from_code(crate::errors::SEGMENT_BITMAP, format!("A segment bitmap is malformed: {message}"))
}

fn read_varint(rest: &mut &[u8]) -> Result<u64> {
    varint::consume(rest).map_err(|why| corrupt(match why {
        varint::Issue::Truncated => "it ends inside a number",
        varint::Issue::Overflow => "a number exceeds 64 bits",
        varint::Issue::NonMinimal => "a number is not minimal",
    }))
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
        for pair in set.chunks.windows(2) {
            assert!(pair[0].end() <= pair[1].start(), "chunks ascend without overlap: {pair:?}");
            assert!(!matches!(pair, [Chunk::Fill { .. }, Chunk::Fill { .. }] if pair[0].end() == pair[1].start()), "fills touch: {pair:?}");
        }
        for chunk in &set.chunks {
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
        assert_eq!(UnitSegmentBitmap::decode(b"RSB").unwrap_err().code, crate::errors::SEGMENT_BITMAP);
        assert_eq!(refused(&[1, 0, 0x80, 0x02]), crate::errors::SEGMENT_BITMAP, "a bit past its word");
        assert_eq!(refused(&[1, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0]), crate::errors::SEGMENT_BITMAP, "a literal with one identifier");
        assert_eq!(refused(&[1, 0, 1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]), crate::errors::SEGMENT_BITMAP, "a full literal");
        assert_eq!(refused(&[2, 0, 1 << 2 | 2, 0, 1 << 2 | 2]), crate::errors::SEGMENT_BITMAP, "two touching fills");
        assert_eq!(refused(&[1, 0, 2]), crate::errors::SEGMENT_BITMAP, "an empty fill");
        assert_eq!(refused(&[1, 0, 3]), crate::errors::SEGMENT_BITMAP, "an unknown kind");
        assert_eq!(refused(&[1, 0, 0x80, 0x00]), crate::errors::SEGMENT_BITMAP, "a number that is not minimal");
        assert_eq!(refused(&[9, 0, 0]), crate::errors::SEGMENT_BITMAP, "a count the bytes cannot carry");
        assert_eq!(refused(&[1, 0, 0, 0]), crate::errors::SEGMENT_BITMAP, "a trailing byte");
        let past = [&[1u8][..], &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x04], &[0]].concat();
        assert_eq!(refused(&past), crate::errors::SEGMENT_BITMAP, "a chunk past the identifier space");
    }
}
