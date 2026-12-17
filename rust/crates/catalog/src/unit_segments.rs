//! The exact inverted index from a unit to the physical segments that hold it (SHARD-v2 §5.1 K11).
//!
//! Every data file carries the exact set of the fingerprints of the units its rows are attached to ([`UnitSet`]). The index
//! inverts those sets: for each fingerprint, the compressed set of the segments holding it ([`SegmentSet`], one
//! [`UnitSegmentBitmap`] of sequence numbers per object space). A removal pass registers a file once, when it first reaches
//! it, retires it when compaction or an erasure rewrite replaces it, and then finds the files that hold a closed unit by
//! looking the unit up, at a cost of the segments that hold it rather than of every segment of the database.
//! Erasing a unit writes nothing to the index: closing it stays a constant-time ledger entry.
//!
//! A fingerprint collision only widens the segments a unit resolves to, exactly as it widens a file's exact set.
//!
//! Wire form, `rtdb.unit-segment-index.v1`: the four bytes `RSI1`, the set of every registered segment, the number of
//! indexed fingerprints, then for each, ascending, the fingerprint as a LEB128 varint (each after the first as its distance
//! above the one before, minus one) and the non-empty set of the segments holding it. A segment set is the number of its
//! object spaces, then for each, ascending, the space's 32 bytes and its bitmap's `rtdb.segment-bitmap.v1` form. Each unit's
//! segments are registered segments, so one index has exactly one encoding.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_format::segment_bitmap::UnitSegmentBitmap;
use rtdb_value::{error::{Anomaly, Result}, object::{ObjectName, ObjectSpace}, unit_digest::UnitDigest};

use super::{PublishedUnitSet, proto::publication, unit_set::UnitSet};

const MAGIC: &[u8; 4] = b"RSI1";

fn corrupt(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::UNIT_SEGMENT_INDEX, format!("A unit segment index is malformed: {message}"))
}

/// A set of physical segments, by the name of their data object: one compressed bitmap of sequence numbers per object space.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SegmentSet(BTreeMap<ObjectSpace, UnitSegmentBitmap>);

impl SegmentSet {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn len(&self) -> u128 { self.0.values().map(UnitSegmentBitmap::len).sum() }

    pub fn contains(&self, segment: &ObjectName) -> bool { self.0.get(&segment.space).is_some_and(|seqs| seqs.contains(segment.seq)) }

    /// Adds `segment`, returning whether it was absent.
    pub fn insert(&mut self, segment: ObjectName) -> bool { self.0.entry(segment.space).or_default().insert(segment.seq) }

    /// Removes `segment`, returning whether it was present.
    pub fn remove(&mut self, segment: &ObjectName) -> bool {
        let Some(seqs) = self.0.get_mut(&segment.space) else { return false };
        let removed = seqs.remove(segment.seq);
        if seqs.is_empty() { self.0.remove(&segment.space); }
        removed
    }

    /// The segments, ascending by space and sequence.
    pub fn iter(&self) -> impl Iterator<Item = ObjectName> + '_ {
        self.0.iter().flat_map(|(&space, seqs)| seqs.iter().map(move |seq| ObjectName { space, seq }))
    }

    /// Adds every segment of `other`.
    pub fn union_with(&mut self, other: &Self) {
        for (space, seqs) in &other.0 { self.0.entry(*space).or_default().union_with(seqs); }
    }

    /// The segments of this set that `other` does not hold.
    pub fn difference(&self, other: &Self) -> Self {
        Self(self.0.iter().filter_map(|(space, seqs)| {
            let left = other.0.get(space).map_or_else(|| seqs.clone(), |held| seqs.difference(held));
            (!left.is_empty()).then_some((*space, left))
        }).collect())
    }

    /// Whether every segment of this set is in `other`.
    pub fn is_subset(&self, other: &Self) -> bool { self.difference(other).is_empty() }

    fn encode_into(&self, out: &mut Vec<u8>) {
        varint(out, self.0.len() as u64);
        for (space, seqs) in &self.0 {
            out.extend_from_slice(&space.bytes());
            seqs.encode_into(out);
        }
    }

    fn decode_from(input: &mut &[u8]) -> Result<Self> {
        let count = read_varint(input)?;
        if count > input.len() as u64 / 33 { return Err(corrupt("a segment set's space count exceeds its bytes")); }
        let mut spaces = BTreeMap::new();
        let mut previous = None;
        for _ in 0..count {
            let (space, rest) = input.split_first_chunk::<32>().ok_or_else(|| corrupt("an object space is truncated"))?;
            *input = rest;
            let space = ObjectSpace::from_bytes(*space);
            if previous.is_some_and(|previous| previous >= space) { return Err(corrupt("object spaces do not ascend")); }
            previous = Some(space);
            let seqs = UnitSegmentBitmap::decode_from(input).map_err(|error| corrupt(error.message.as_deref().unwrap_or("a bitmap is malformed")))?;
            if seqs.is_empty() { return Err(corrupt("an object space holds no segment")); }
            spaces.insert(space, seqs);
        }
        Ok(Self(spaces))
    }
}

impl FromIterator<ObjectName> for SegmentSet {
    fn from_iter<I: IntoIterator<Item = ObjectName>>(segments: I) -> Self {
        let mut set = Self::default();
        for segment in segments { set.insert(segment); }
        set
    }
}

/// The exact index from each unit fingerprint to the registered segments whose exact sets hold it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnitSegmentIndex {
    units: BTreeMap<u64, SegmentSet>,
    /// Every registered segment and the exact set it was registered with: what retiring it prunes.
    segments: BTreeMap<ObjectName, UnitSet>,
}

impl UnitSegmentIndex {
    pub fn new() -> Self { Self::default() }

    /// The number of registered segments.
    pub fn len(&self) -> usize { self.segments.len() }

    pub fn is_empty(&self) -> bool { self.segments.is_empty() }

    /// The number of fingerprints some registered segment holds.
    pub fn unit_count(&self) -> usize { self.units.len() }

    pub fn is_registered(&self, segment: &ObjectName) -> bool { self.segments.contains_key(segment) }

    /// The exact set `segment` was registered with.
    pub fn units_of(&self, segment: &ObjectName) -> Option<&UnitSet> { self.segments.get(segment) }

    /// The registered segments, ascending.
    pub fn segments(&self) -> impl Iterator<Item = &ObjectName> + '_ { self.segments.keys() }

    /// Registers `segment` as holding exactly the units of `set`, replacing an earlier registration: the units it no longer
    /// holds stop resolving to it.
    pub fn register(&mut self, segment: ObjectName, set: UnitSet) {
        for fingerprint in set.iter() {
            self.units.entry(fingerprint).or_default().insert(segment);
        }
        if let Some(previous) = self.segments.insert(segment, set) {
            let held = &self.segments[&segment];
            for fingerprint in previous.iter().filter(|fingerprint| !held.contains(*fingerprint)) {
                Self::prune(&mut self.units, fingerprint, &segment);
            }
        }
    }

    /// Retires `segment`, returning the set it was registered with: no unit resolves to it any longer.
    pub fn retire(&mut self, segment: &ObjectName) -> Option<UnitSet> {
        let set = self.segments.remove(segment)?;
        for fingerprint in set.iter() { Self::prune(&mut self.units, fingerprint, segment); }
        Some(set)
    }

    fn prune(units: &mut BTreeMap<u64, SegmentSet>, fingerprint: u64, segment: &ObjectName) {
        if let Some(segments) = units.get_mut(&fingerprint) {
            segments.remove(segment);
            if segments.is_empty() { units.remove(&fingerprint); }
        }
    }

    /// The registered segments that hold the unit whose fingerprint is `fingerprint`.
    pub fn segments_for(&self, fingerprint: u64) -> Option<&SegmentSet> { self.units.get(&fingerprint) }

    /// The registered segments that hold any of the units whose fingerprints are `fingerprints`.
    pub fn segments_for_any(&self, fingerprints: impl IntoIterator<Item = u64>) -> SegmentSet {
        let mut segments = SegmentSet::default();
        for fingerprint in fingerprints {
            if let Some(holding) = self.units.get(&fingerprint) { segments.union_with(holding); }
        }
        segments
    }

    /// The wire form.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        self.segments.keys().copied().collect::<SegmentSet>().encode_into(&mut out);
        varint(&mut out, self.units.len() as u64);
        let mut previous = None::<u64>;
        for (&fingerprint, segments) in &self.units {
            varint(&mut out, previous.map_or(fingerprint, |previous| fingerprint - previous - 1));
            previous = Some(fingerprint);
            segments.encode_into(&mut out);
        }
        out
    }

    /// The index `bytes` encodes. Refuses [`crate::errors::UNIT_SEGMENT_INDEX`] for a wrong magic, a non-canonical form, a
    /// unit held by an unregistered segment or a trailing byte.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes.strip_prefix(MAGIC.as_slice()).ok_or_else(|| corrupt("it does not begin with its magic"))?;
        let registered = SegmentSet::decode_from(&mut rest)?;
        let count = read_varint(&mut rest)?;
        if count > rest.len() as u64 / 2 { return Err(corrupt("its unit count exceeds its bytes")); }
        let mut units = BTreeMap::new();
        let mut held: BTreeMap<ObjectName, Vec<u64>> = registered.iter().map(|segment| (segment, Vec::new())).collect();
        let mut previous = None::<u64>;
        for _ in 0..count {
            let value = read_varint(&mut rest)?;
            let fingerprint = match previous {
                None => value,
                Some(previous) => previous.checked_add(1).and_then(|next| next.checked_add(value)).ok_or_else(|| corrupt("a distance overflows"))?,
            };
            previous = Some(fingerprint);
            let segments = SegmentSet::decode_from(&mut rest)?;
            if segments.is_empty() { return Err(corrupt("a unit resolves to no segment")); }
            if !segments.is_subset(&registered) { return Err(corrupt("a unit resolves to an unregistered segment")); }
            for segment in segments.iter() { held.get_mut(&segment).expect("a subset of the registered segments").push(fingerprint); }
            units.insert(fingerprint, segments);
        }
        if !rest.is_empty() { return Err(corrupt("bytes follow its last unit")); }
        let segments = held.into_iter().map(|(segment, fingerprints)| (segment, UnitSet::of(fingerprints))).collect();
        Ok(Self { units, segments })
    }
}

/// The evidence a file is judged by when the index cannot hold it: its descriptor's Bloom filter, whose hit makes it a
/// candidate, or none, which makes it a candidate for every unit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FailSafe {
    Filter(Arc<[u8]>),
    Unbounded,
}

impl FailSafe {
    /// Whether the file may hold one of `units`.
    pub fn may_hold(&self, units: impl IntoIterator<Item = UnitDigest>) -> Result<bool> {
        match self {
            Self::Filter(filter) => super::unit_filter::may_contain_units(Some(filter.as_ref()), units),
            Self::Unbounded => Ok(units.into_iter().next().is_some()),
        }
    }
}

/// What a published file's descriptor offers the segment index of the units its rows are attached to.
#[derive(Clone, Debug, PartialEq)]
pub enum SegmentEvidence {
    /// The exact set the descriptor names, read once to register the file.
    Exact(PublishedUnitSet),
    /// An empty Bloom filter and no set: the file holds no unit, and registers with an empty set.
    Empty,
    /// No exact set to read: the file is judged by its fail-safe evidence.
    Unindexed(FailSafe),
}

impl publication::File {
    /// What this descriptor offers the segment index.
    pub fn segment_evidence(&self) -> Result<SegmentEvidence> {
        if let Some(set) = PublishedUnitSet::of(self)? { return Ok(SegmentEvidence::Exact(set)); }
        match self.unit_filter.as_deref() {
            Some(filter) if super::unit_filter::holds_no_unit(filter)? => Ok(SegmentEvidence::Empty),
            _ => Ok(SegmentEvidence::Unindexed(self.fail_safe())),
        }
    }

    /// The evidence this file is judged by where its exact set cannot be read.
    pub fn fail_safe(&self) -> FailSafe {
        self.unit_filter.as_deref().map_or(FailSafe::Unbounded, |filter| FailSafe::Filter(Arc::from(filter)))
    }

    /// Whether `other` offers the same segment evidence as this descriptor: the same exact set, or with none, the same filter.
    pub fn same_unit_evidence(&self, other: &Self) -> bool {
        self.unit_set == other.unit_set && self.unit_count == other.unit_count
            && (self.unit_set.is_some() || self.unit_filter == other.unit_filter)
    }
}

fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn read_varint(rest: &mut &[u8]) -> Result<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, tail) = rest.split_first().ok_or_else(|| corrupt("it ends inside a number"))?;
        *rest = tail;
        let bits = u64::from(byte & 0x7f);
        if shift == 63 && bits > 1 { return Err(corrupt("a number exceeds 64 bits")); }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            if bits == 0 && shift > 0 { return Err(corrupt("a number is not minimal")); }
            return Ok(value);
        }
    }
    Err(corrupt("a number exceeds 64 bits"))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use rtdb_budget::memory::MemoryBudget;

    use super::*;
    use crate::{SegmentUnits, unit_fingerprint};

    fn segment(space: u8, seq: u64) -> ObjectName { ObjectName { space: ObjectSpace::from_bytes([space; 32]), seq } }

    fn unit(seed: u32) -> UnitDigest { UnitDigest::of(&seed.to_le_bytes()) }

    fn fingerprint(seed: u32) -> u64 { unit_fingerprint(&unit(seed).0) }

    /// A deterministic workload: 400 segments over two spaces, each holding a few of 60 units.
    fn workload() -> BTreeMap<ObjectName, BTreeSet<u32>> {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        (0..400u64).map(|n| {
            let units = (0..next() % 4).map(|_| (next() % 60) as u32).collect();
            (segment(1 + (n % 2) as u8, 3 + n * 5), units)
        }).collect()
    }

    fn index_of(files: &BTreeMap<ObjectName, BTreeSet<u32>>) -> UnitSegmentIndex {
        let mut index = UnitSegmentIndex::new();
        for (name, units) in files { index.register(*name, UnitSet::of(units.iter().map(|&seed| fingerprint(seed)))); }
        index
    }

    /// Every segment the brute-force scan of each file's own set finds for `seed`.
    fn scanned(files: &BTreeMap<ObjectName, BTreeSet<u32>>, seed: u32) -> SegmentSet {
        files.iter().filter(|(_, units)| units.contains(&seed)).map(|(name, _)| *name).collect()
    }

    #[test]
    fn a_unit_resolves_to_exactly_the_segments_whose_sets_hold_it() {
        let files = workload();
        let index = index_of(&files);
        assert_eq!(index.len(), files.len());
        for seed in 0..70 {
            let found = index.segments_for(fingerprint(seed)).cloned().unwrap_or_default();
            assert_eq!(found, scanned(&files, seed), "unit {seed}: no false negative and, absent collisions, no false positive");
        }
        let any = index.segments_for_any([fingerprint(3), fingerprint(9), fingerprint(65)]);
        let mut expected = scanned(&files, 3);
        expected.union_with(&scanned(&files, 9));
        assert_eq!(any, expected);
        assert!(any.difference(&scanned(&files, 3)).is_subset(&scanned(&files, 9)));
    }

    #[test]
    fn retiring_and_re_registering_a_segment_prunes_the_units_it_no_longer_holds() {
        let mut files = workload();
        let mut index = index_of(&files);
        let (&rewritten, _) = files.iter().find(|(_, units)| units.len() >= 2).unwrap();
        let erased = *files[&rewritten].iter().next().unwrap();
        let kept: BTreeSet<u32> = files[&rewritten].iter().copied().filter(|&seed| seed != erased).collect();
        index.register(rewritten, UnitSet::of(kept.iter().map(|&seed| fingerprint(seed))));
        files.insert(rewritten, kept);
        assert!(!index.segments_for(fingerprint(erased)).is_some_and(|segments| segments.contains(&rewritten)));

        let compacted: Vec<ObjectName> = files.keys().copied().filter(|name| name.seq % 3 == 0).collect();
        let output = segment(1, 10_000);
        let mut merged = BTreeSet::new();
        for name in &compacted {
            merged.extend(index.retire(name).unwrap().iter());
            files.remove(name);
        }
        index.register(output, UnitSet::of(merged.iter().copied()));
        files.insert(output, (0..60).filter(|&seed| merged.contains(&fingerprint(seed))).collect());
        assert_eq!(index, index_of(&files), "incremental registration equals a rebuild");
        for &name in &compacted { assert!(!index.is_registered(&name)); }
        for seed in 0..60 { assert_eq!(index.segments_for(fingerprint(seed)).cloned().unwrap_or_default(), scanned(&files, seed)); }
        for name in files.keys().copied().collect::<Vec<_>>() { index.retire(&name); }
        assert_eq!(index, UnitSegmentIndex::new(), "a retired segment leaves nothing behind");
    }

    #[test]
    fn the_wire_form_round_trips_and_does_not_depend_on_registration_order() {
        let files = workload();
        let index = index_of(&files);
        let mut reversed = UnitSegmentIndex::new();
        for (name, units) in files.iter().rev() { reversed.register(*name, UnitSet::of(units.iter().map(|&seed| fingerprint(seed)))); }
        assert_eq!(index.encode(), reversed.encode());
        assert_eq!(UnitSegmentIndex::decode(&index.encode()).unwrap(), index);
        assert_eq!(UnitSegmentIndex::decode(&UnitSegmentIndex::new().encode()).unwrap(), UnitSegmentIndex::new());
        let mut empty_file = UnitSegmentIndex::new();
        empty_file.register(segment(4, 7), UnitSet::default());
        assert_eq!(UnitSegmentIndex::decode(&empty_file.encode()).unwrap(), empty_file, "a segment holding no unit stays registered");
    }

    #[test]
    fn a_malformed_index_is_refused() {
        let code = |bytes: &[u8]| UnitSegmentIndex::decode(bytes).unwrap_err().code;
        let good = index_of(&workload()).encode();
        assert_eq!(code(&good[..good.len() - 1]), crate::errors::UNIT_SEGMENT_INDEX);
        assert_eq!(code(&[good.as_slice(), &[0]].concat()), crate::errors::UNIT_SEGMENT_INDEX);
        assert_eq!(code(b"RSI0"), crate::errors::UNIT_SEGMENT_INDEX);
        let mut stray = MAGIC.to_vec();
        SegmentSet::default().encode_into(&mut stray);
        varint(&mut stray, 1);
        varint(&mut stray, 42);
        [segment(1, 1)].into_iter().collect::<SegmentSet>().encode_into(&mut stray);
        assert_eq!(code(&stray), crate::errors::UNIT_SEGMENT_INDEX, "a unit held by an unregistered segment");
        let mut descending = MAGIC.to_vec();
        varint(&mut descending, 2);
        for space in [2u8, 1] {
            descending.extend_from_slice(&[space; 32]);
            [0u64].into_iter().collect::<UnitSegmentBitmap>().encode_into(&mut descending);
        }
        varint(&mut descending, 0);
        assert_eq!(code(&descending), crate::errors::UNIT_SEGMENT_INDEX, "object spaces out of order");
    }

    #[test]
    fn a_descriptor_offers_its_exact_set_an_empty_filter_or_fail_safe_evidence() {
        let memory = MemoryBudget::new(1 << 22);
        let empty = publication::File { unit_filter: Some(SegmentUnits::default().finish().unwrap().filter), ..Default::default() };
        assert_eq!(empty.segment_evidence().unwrap(), SegmentEvidence::Empty);
        let mut units = SegmentUnits::default();
        units.observe_unit(unit(1), &memory).unwrap();
        let filtered = publication::File { unit_filter: Some(units.finish().unwrap().filter), ..Default::default() };
        let SegmentEvidence::Unindexed(filter) = filtered.segment_evidence().unwrap() else { panic!("a filter without a set") };
        assert!(filter.may_hold([unit(1)]).unwrap());
        assert!(!filter.may_hold([unit(2)]).unwrap());
        assert_eq!(publication::File::default().segment_evidence().unwrap(), SegmentEvidence::Unindexed(FailSafe::Unbounded));
        assert!(FailSafe::Unbounded.may_hold([unit(2)]).unwrap());
        assert!(!FailSafe::Unbounded.may_hold([]).unwrap());
        assert!(empty.same_unit_evidence(&empty.clone()));
        assert!(!empty.same_unit_evidence(&filtered));
        let broken = publication::File { unit_count: Some(3), ..Default::default() };
        assert!(broken.segment_evidence().is_err());
    }
}
