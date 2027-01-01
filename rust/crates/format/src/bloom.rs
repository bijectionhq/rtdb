#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bloom_step;

use std::io::{Cursor, Write};

use arrow_array::Array;
use arrow_buffer::BooleanBufferBuilder;
use arrow_schema::Field;
use roaring::RoaringBitmap;
use rtdb_columnar::{ArrowCell, Cells, Raw};
use rtdb_storage_encoding::id::StatsSeed;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod container;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod low_values;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod place_walk;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod probe_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_step;

use container::Stored;
use layout::{Body, Described, Layout, ones, take_body};
use place_walk::PlaceWalk;
use probe_step::{MarkStep, PLACES};
pub use probe_step::hashes;

fn mark_all<const K: usize>(bitmap: &mut RoaringBitmap, positions: &[u32; K]) {
    let mut step = MarkStep::new();
    while let Some(place) = step.next_place(positions) {
        bitmap.insert(place);
    }
}

fn all_marked<const K: usize>(bitmap: &RoaringBitmap, positions: &[u32; K]) -> bool {
    probe_step::all_marked(|place| bitmap.contains(place), positions)
}

pub const BLOOM_BITS: u32 = PLACES.ilog2();
pub const BLOOM_K: u32 = 5;
const RADIX_DIGIT_BITS: u32 = BLOOM_BITS.div_ceil(2);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct BloomFilter {
    bitmap: RoaringBitmap,
}

impl BloomFilter {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let mut input = Cursor::new(bytes);
        let bitmap = RoaringBitmap::deserialize_from(&mut input).map_err(|error| damaged(error.to_string()))?;
        if !bloom_step::bitmap_complete(input.position(), bytes.len() as u64) { return Err(damaged("Trailing bytes after Bloom bitmap")); }
        Ok(Self { bitmap })
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        let mut output = Vec::with_capacity(self.serialized_size());
        self.write_bytes(&mut output)?;
        Ok(output)
    }

    pub(crate) fn serialized_size(&self) -> usize {
        self.bitmap.serialized_size()
    }

    pub(crate) fn write_bytes(&self, output: impl Write) -> Result<()> {
        self.bitmap.serialize_into(output).map_err(invalid)
    }

    /// Adds bit positions in bulk; sorted and de-duplicated first, they enter the bitmap as one union.
    pub fn insert_positions(&mut self, positions: &mut Vec<u32>) {
        positions.sort_unstable();
        positions.dedup();
        if let Ok(other) = RoaringBitmap::from_sorted_iter(positions.drain(..)) { self.bitmap |= other; }
    }

    /// Adds bit positions given in strictly increasing order.
    pub fn insert_sorted_positions(&mut self, positions: impl IntoIterator<Item = u32>) {
        if let Ok(other) = RoaringBitmap::from_sorted_iter(positions) { self.bitmap |= other; }
    }

    /// The filter that may hold every value. It marks each place in one run per container, so it stays below a kilobyte.
    pub fn of_every_value() -> Self {
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert_range(0..PLACES);
        bitmap.optimize();
        Self { bitmap }
    }

    pub fn insert_hashes(&mut self, hash1: i32, hash2: i32) {
        mark_all(&mut self.bitmap, &hashes(hash1, hash2));
    }

    /// The bit positions `insert_value` sets for `value` under `seed`.
    pub fn value_positions(value: &Value, seed: StatsSeed) -> Result<[u32; BLOOM_K as usize]> {
        let (first, second) = value_hashes(value, seed)?;
        Ok(hashes(first, second))
    }

    /// Adds the five JVM vector hashes under `seed`, including the null vector's zero hashes.
    /// Struct values must retain the source vector's field order.
    pub fn insert_value(&mut self, value: &Value, seed: StatsSeed) -> Result<()> {
        let (first, second) = value_hashes(value, seed)?;
        self.insert_hashes(first, second);
        Ok(())
    }

    /// Adds the `rows` of a column of texts or binary values as `insert_cell` adds each, and enters their positions in one
    /// union. Cells of another kind are refused.
    pub fn insert_byte_cells(&mut self, cells: &Cells<'_>, rows: impl Iterator<Item = usize>, seed: StatsSeed) -> Result<()> {
        match BytePlaces::gather(cells, rows, seed)? {
            BytePlaces::Sparse(mut positions) => {
                if bloom_step::use_radix(positions.len()) {
                    let mut scratch = vec![0; positions.len()];
                    radix_pass(&positions, &mut scratch, 0);
                    radix_pass(&scratch, &mut positions, RADIX_DIGIT_BITS);
                } else {
                    positions.sort_unstable();
                }
                positions.dedup();
                self.insert_sorted_positions(positions);
            }
            BytePlaces::Dense(bits) => self.insert_sorted_positions(bits.build().set_indices().map(|at| at as u32)),
        }
        Ok(())
    }

    pub fn insert_cell(&mut self, field: &Field, array: &dyn Array, row: usize, seed: StatsSeed) -> Result<()> {
        let (first, second) = bloom_step::cell_probes(cell_hashes(field, array, row, seed)?);
        self.insert_hashes(first, second);
        Ok(())
    }

    pub fn contains_hashes(&self, hash1: i32, hash2: i32) -> bool {
        self.contains_positions(&hashes(hash1, hash2))
    }

    pub fn contains_positions(&self, positions: &[u32; BLOOM_K as usize]) -> bool {
        all_marked(&self.bitmap, positions)
    }

    /// Whether a serialized filter may hold a value of these positions. A filter that is not laid out as written denies
    /// nothing, and one that the checked decoder cannot read is refused.
    pub fn contains_serialized_positions(bytes: &[u8], positions: &[u32; BLOOM_K as usize]) -> Result<bool> {
        match probe_serialized(bytes, positions) {
            Some(matches) => Ok(matches),
            None => Self::from_bytes(bytes).map(|_| true),
        }
    }

    pub fn contains_cell(&self, field: &Field, array: &dyn Array, row: usize, seed: StatsSeed) -> Result<bool> {
        let (first, second) = bloom_step::cell_probes(cell_hashes(field, array, row, seed)?);
        Ok(self.contains_hashes(first, second))
    }

    /// Whether a byte-backed value's persisted-column hashes are all present.
    pub fn contains_value(&self, value: &Value, seed: StatsSeed) -> Result<bool> {
        Ok(self.contains_positions(&Self::byte_value_positions(value, seed)?))
    }

    /// The positions to probe in a persisted column Bloom filter written under `seed` for a byte-backed value.
    pub fn byte_value_positions(value: &Value, seed: StatsSeed) -> Result<[u32; BLOOM_K as usize]> {
        let (first, second) = byte_hashes(value, seed)?;
        Ok(hashes(first, second))
    }

    /// The positions to probe in a persisted column Bloom filter written under `seed` for raw bytes.
    pub fn byte_positions(bytes: &[u8], seed: StatsSeed) -> [u32; BLOOM_K as usize] {
        let (first, second) = hash_bytes(bytes, seed);
        hashes(first, second)
    }

    pub fn intersects(&self, other: &Self) -> bool { !self.bitmap.is_disjoint(&other.bitmap) }
    pub fn cardinality(&self) -> u64 { self.bitmap.len() }
}

// Two u32 vectors for the radix sort cost as much here as one bit per possible place.
const SORTED_PLACES: usize = PLACES as usize / (2 * u32::BITS as usize);

/// Keep all marks private until every selected cell has been checked.
enum BytePlaces {
    Sparse(Vec<u32>),
    Dense(BooleanBufferBuilder),
}

impl BytePlaces {
    fn dense() -> BooleanBufferBuilder {
        let mut bits = BooleanBufferBuilder::new(PLACES as usize);
        bits.append_n(PLACES as usize, false);
        bits
    }

    fn gather(cells: &Cells<'_>, rows: impl Iterator<Item = usize>, seed: StatsSeed) -> Result<Self> {
        let capacity = bloom_step::initial_places(rows.size_hint().0, BLOOM_K as usize);
        let mut places = if !bloom_step::fits_sparse(0, capacity, SORTED_PLACES) { Self::Dense(Self::dense()) }
            else { Self::Sparse(Vec::with_capacity(capacity)) };
        let mut previous = None;
        let mut saw_null = false;
        cells.visit(rows.map(Some), |raw| {
            let bytes = raw?.map(|cell| cell.as_bytes().ok_or_else(not_bytes)).transpose()?;
            if bloom_step::mark_cell(bytes.is_some(), previous == bytes, saw_null) {
                match bytes {
                    Some(value) => {
                        places.add(BloomFilter::byte_positions(value, seed));
                        previous = bytes;
                    }
                    None => {
                        places.add(hashes(0, 0));
                        saw_null = true;
                    }
                }
            }
            Ok::<_, Anomaly>(())
        })?;
        Ok(places)
    }

    fn add(&mut self, positions: [u32; BLOOM_K as usize]) {
        match self {
            // For an unknown selection size, switch when the sort scratch alone would cover the bits.
            Self::Sparse(pending) if bloom_step::fits_sparse(pending.len(), positions.len(), 2 * SORTED_PLACES) => {
                pending.extend(positions);
            }
            Self::Sparse(pending) => {
                let mut bits = Self::dense();
                for position in pending.iter().copied().chain(positions) { bits.set_bit(position as usize, true); }
                *self = Self::Dense(bits);
            }
            Self::Dense(bits) => for position in positions { bits.set_bit(position as usize, true); },
        }
    }
}

/// Whether every position stands in the filter, or `None` where the bytes are not the one form a writer gives them.
fn probe_serialized(bytes: &[u8], positions: &[u32; BLOOM_K as usize]) -> Option<bool> {
    let (layout, mut body) = Layout::read(bytes)?;
    let mut walk = PlaceWalk::over(positions);
    for at in 0..layout.count() {
        let next = layout.described(at, bloom_step::probe_offset(bytes.len(), body.len()))?;
        let container = read_container(&mut body, &next)?;
        if !walk.take(next.key, &container) { return None; }
    }
    bloom_step::probe_result(body.len(), walk.all())
}

fn read_container<'a>(body: &mut &'a [u8], next: &Described) -> Option<Stored<'a>> {
    match take_body(body, next)? {
        Body::Runs(runs) => container::of_runs(runs.as_chunks::<4>().0, next.cardinality),
        Body::List(values) => container::of_list(values.as_chunks::<2>().0),
        Body::Bits(bits) => {
            let bits = bits.first_chunk::<8192>()?;
            (bloom_step::cardinality_matches(ones(bits), next.cardinality)).then(|| container::of_bits(bits))
        }
    }
}

fn physical_hash_allowed(field: &Field, physical: &Field) -> bool {
    let same_type = field.data_type() == physical.data_type();
    let canonical = !same_type && rtdb_columnar::from_field(field)
        .and_then(|logical| rtdb_columnar::to_field(field.name(), &logical))
        .is_ok_and(|canonical| canonical.data_type() == field.data_type());
    bloom_step::can_hash_physical(same_type, canonical)
}

fn physical_bytes<'a>(logical: &LogicalType, array: &'a dyn Array, row: usize) -> Result<Option<&'a [u8]>> {
    let LogicalType::Scalar(ScalarType::Utf8 | ScalarType::Keyword | ScalarType::Uri
        | ScalarType::Binary | ScalarType::Uuid | ScalarType::FixedSizeBinary(_)) = logical else { return Ok(None) };
    let raw = Cells::open(array)?.map(|cells| cells.get(row)).transpose()?.flatten();
    if let (LogicalType::Scalar(ScalarType::Uri), Some(Raw::Text(uri))) = (logical, raw) {
        rtdb_storage_encoding::uri::UriParts::parse(uri)?;
    }
    Ok(raw.and_then(Raw::as_bytes))
}

fn cell_hashes(field: &Field, array: &dyn Array, row: usize, seed: StatsSeed) -> Result<Option<(i32, i32)>> {
    let cell = ArrowCell { field, array, row };
    if let Ok(physical) = cell.physical()
        && let Ok(logical) = physical.logical_type()
        && physical_hash_allowed(field, physical.field) {
        let ArrowCell { array, row, .. } = physical;
        if logical == LogicalType::Null { return Ok(None); }
        if let Some(bytes) = physical_bytes(&logical, array, row)? {
            return Ok(Some(hash_bytes(bytes, seed)));
        }
    }
    match rtdb_columnar::read_value(field, array, row)? {
        Value::Null | Value::Undefined => Ok(None),
        value => byte_hashes(&value, seed).map(Some),
    }
}

fn hash_bytes(bytes: &[u8], seed: StatsSeed) -> (i32, i32) {
    let (first, second) = seed.bloom;
    (rtdb_columnar::xxhash32(bytes, first) as i32, rtdb_scalar::murmur3::murmur3_32(bytes, second) as i32)
}

/// The JVM vector hashes of `value` under the bloom seed.
fn value_hashes(value: &Value, seed: StatsSeed) -> Result<(i32, i32)> {
    let (first, second) = seed.bloom;
    Ok((rtdb_columnar::hash_value(value, first)?, rtdb_columnar::hash_value_murmur3(value, second)?))
}

/// Both slices have one length.
#[allow(clippy::indexing_slicing, reason = "The mask keeps a bucket below BUCKETS, and the counts give each position its own place among as many.")]
fn radix_pass(source: &[u32], target: &mut [u32], shift: u32) {
    const BUCKETS: usize = 1 << RADIX_DIGIT_BITS;
    let bucket = |position: u32| bloom_step::radix_bucket(position, shift, (BUCKETS - 1) as u32) as usize;
    let mut offsets = [0usize; BUCKETS];
    for &position in source {
        let count = &mut offsets[bucket(position)];
        *count = bloom_step::advance_bucket(*count);
    }
    let mut start = 0;
    for count in &mut offsets {
        let next = bloom_step::bucket_end(start, *count);
        *count = start;
        start = next;
    }
    for &position in source {
        let offset = &mut offsets[bucket(position)];
        target[*offset] = position;
        *offset = bloom_step::advance_bucket(*offset);
    }
}

fn byte_hashes(value: &Value, seed: StatsSeed) -> Result<(i32, i32)> {
    let bytes: &[u8] = match value {
        Value::Null | Value::Undefined => return Ok((0, 0)),
        Value::Utf8(value) | Value::Uri(value) => value.as_bytes(),
        Value::Keyword(value) => value.as_str().as_bytes(),
        Value::Binary(value) | Value::FixedSizeBinary(value) => value,
        Value::Uuid(value) => value,
        _ => return Err(not_bytes()),
    };
    Ok(hash_bytes(bytes, seed))
}

pub fn from_column(field: &Field, array: &dyn Array, seed: StatsSeed) -> Result<BloomFilter> {
    let mut bloom = BloomFilter::default();
    rtdb_columnar::from_field(field)?;
    for row in 0..array.len() {
        if let Some((first, second)) = cell_hashes(field, array, row, seed)? {
            bloom.insert_hashes(first, second);
        }
    }
    Ok(bloom)
}

fn not_bytes() -> Anomaly { Anomaly::from_code(crate::errors::NON_BYTE_BLOOM, "Persisted column Bloom metadata supports byte-backed values") }
fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_BLOOM.says(message) }

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_BLOOM, error.to_string())
}

#[cfg(test)]
mod bulk_tests {
    use arrow_schema::Field;
    use roaring::RoaringBitmap;
    use rtdb_storage_encoding::id::StatsSeed;
    use rtdb_storage_encoding::{logical::LogicalType, value::Value};
    use super::{BloomFilter, Cells, byte_hashes, probe_serialized};

    #[test]
    fn a_bitmap_marks_what_a_set_holds() {
        use super::PLACES;

        // Close places fill a list and then bits, and the far ones open other containers.
        let places = (0..9_000u32).map(|i| i * 7 % 10_007).chain((0..200).map(|i| i * 65_535 % PLACES)).chain([7, 7, PLACES - 1, u32::MAX]);
        let (mut bitmap, mut set) = (RoaringBitmap::new(), std::collections::BTreeSet::new());
        for (i, place) in places.enumerate() {
            bitmap.insert(place);
            set.insert(place);
            for near in [place, place.wrapping_add(1), place.wrapping_sub(1), place ^ 0x1_0000, i as u32] {
                assert_eq!(bitmap.contains(near), set.contains(&near), "{near} after {place}");
            }
        }
        assert!(bitmap.iter().eq(set));
    }

    #[test]
    fn borrowed_probes_match_owned_probes_across_portable_layouts() {
        let mut bitmap: RoaringBitmap = [7, 65_535].into_iter()
            .chain((65_536..=73_728).step_by(2))
            .chain(131_072..196_608)
            .chain(196_623..196_628)
            .chain(196_631..196_635)
            .collect();
        let mut plain = vec![0];
        bitmap.serialize_into(&mut plain).unwrap();
        assert_eq!(&plain[1..5], &[58, 48, 0, 0]);
        assert!(bitmap.optimize());
        let mut mixed = vec![0];
        bitmap.serialize_into(&mut mixed).unwrap();
        assert_eq!(&mixed[1..6], &[59, 48, 3, 0, 0b1100]);

        for bytes in [&plain[1..], &mixed[1..]] {
            let owned = BloomFilter::from_bytes(bytes).unwrap();
            for (positions, expected) in [
                ([65_535, 73_728, 196_607, 196_623, 196_634], true),
                ([65_536; 5], true),
                ([65_537; 5], false),
                ([7, 73_728, 196_607, 196_622, 196_634], false),
                ([7, 73_728, 196_607, 196_629, 196_634], false),
                ([7, 73_728, 196_607, 196_623, 196_635], false),
                ([u32::MAX; 5], false),
            ] {
                assert_eq!(probe_serialized(bytes, &positions), Some(expected), "{positions:?}");
                assert_eq!(owned.contains_positions(&positions), expected);
            }
        }

        let empty = [58, 48, 0, 0, 0, 0, 0, 0];
        let run_without_offsets = [59, 48, 0, 0, 1, 3, 0, 4, 0, 1, 0, 2, 0, 4, 0];
        assert_eq!(probe_serialized(&empty, &[0; 5]), Some(false));
        assert_eq!(
            probe_serialized(&run_without_offsets, &[196_610, 196_611, 196_612, 196_613, 196_614]),
            Some(true),
        );
        assert_eq!(probe_serialized(&run_without_offsets, &[196_615; 5]), Some(false));
    }

    #[test]
    fn borrowed_probes_preserve_checked_errors_even_for_a_missing_key() {
        let bitmap: RoaringBitmap = (0..=8192).step_by(2).collect();
        let mut wrong_bit_count = Vec::new();
        bitmap.serialize_into(&mut wrong_bit_count).unwrap();
        wrong_bit_count[16] ^= 1;
        let duplicate_lows = [58, 48, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0, 16, 0, 0, 0, 5, 0, 5, 0];
        let duplicate_keys = [
            58, 48, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 24, 0, 0, 0, 26, 0, 0, 0, 1, 0, 2, 0,
        ];
        let overlapping_runs = [59, 48, 0, 0, 1, 0, 0, 4, 0, 2, 0, 2, 0, 2, 0, 4, 0, 1, 0];
        let overflowing_run = [59, 48, 0, 0, 1, 0, 0, 1, 0, 1, 0, 255, 255, 1, 0];
        let truncated_offset_table = [58, 48, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 0, 0];
        let probe = [u32::MAX; 5];
        for bytes in [
            wrong_bit_count.as_slice(), &duplicate_lows, &duplicate_keys, &overlapping_runs, &overflowing_run,
            &truncated_offset_table,
        ] {
            assert_eq!(probe_serialized(bytes, &probe), None);
            assert_eq!(
                BloomFilter::contains_serialized_positions(bytes, &probe).unwrap_err(),
                BloomFilter::from_bytes(bytes).unwrap_err(),
            );
        }
    }

    #[test]
    fn a_filter_that_is_not_laid_out_as_written_denies_nothing() {
        let mut bitmap = BloomFilter::default();
        bitmap.insert_sorted_positions([1, 65_538]);
        let mut wrong_offset = bitmap.to_bytes().unwrap();
        wrong_offset[16..20].copy_from_slice(&26u32.to_le_bytes());
        let wrong_run_cardinality = [59, 48, 0, 0, 1, 0, 0, 0, 0, 1, 0, 1, 0, 4, 0];
        for bytes in [wrong_offset.as_slice(), &wrong_run_cardinality] {
            for positions in [[1; 5], [77_777; 5]] {
                assert_eq!(probe_serialized(bytes, &positions), None);
                assert!(BloomFilter::contains_serialized_positions(bytes, &positions).unwrap());
            }
        }
    }

    #[test]
    fn metadata_bloom_cells_hash_active_byte_legs_and_nulls() {
        use rtdb_storage_encoding::{id::Keyword, logical::ScalarType};

        let logical = LogicalType::from_legs([LogicalType::Null, LogicalType::Scalar(ScalarType::Keyword),
            LogicalType::Scalar(ScalarType::Binary), LogicalType::Scalar(ScalarType::Uuid)]);
        let values = [Value::Null, Value::Keyword(Keyword::from_name("ns/x")), Value::Binary(vec![0, 0xff]), Value::Uuid([3; 16])];
        let field = rtdb_columnar::to_field("id", &logical).unwrap();
        let array = rtdb_columnar::build_array(&logical, &values).unwrap();
        let seed = rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]);
        let mut expected = BloomFilter::default();
        let mut actual = BloomFilter::default();
        for (row, value) in values.iter().enumerate() {
            let (first, second) = byte_hashes(value, seed).unwrap();
            expected.insert_hashes(first, second);
            actual.insert_cell(&field, array.as_ref(), row, seed).unwrap();
            assert!(actual.contains_cell(&field, array.as_ref(), row, seed).unwrap());
        }
        assert_eq!(actual.to_bytes().unwrap(), expected.to_bytes().unwrap());
    }

    #[test]
    fn metadata_bloom_rejects_aliased_physical_legs() {
        use std::sync::Arc;
        use arrow_array::{Array, BinaryArray, StringArray, UnionArray};
        use arrow_schema::{DataType, UnionFields};

        let array = UnionArray::try_new(UnionFields::try_new([0, 1], [
            Field::new("binary", DataType::Utf8, false),
            Field::new("utf8", DataType::Binary, false),
        ]).unwrap(), vec![0, 1].into(), Some(vec![0, 0].into()), vec![
            Arc::new(StringArray::from(vec!["text"])),
            Arc::new(BinaryArray::from_iter_values([b"bytes"])),
        ]).unwrap();
        let field = Field::new("id", array.data_type().clone(), false);
        let expected = rtdb_columnar::read_value(&field, &array, 0).unwrap_err();
        let actual = BloomFilter::default().insert_cell(&field, &array, 0, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32])).unwrap_err();
        assert_eq!(actual, expected);
    }

    #[test]
    fn repeated_byte_cells_and_nulls_share_marks_while_every_row_is_checked() {
        let seed = StatsSeed::from_subkey(&[7; 32]);
        let array = arrow_array::StringArray::from(vec![Some("a"), None, Some("a"), Some(""), Some("b")]);
        let cells = Cells::open(&array).unwrap().unwrap();
        let rows = [0, 0, 1, 2, 1, 3, 3, 4, 4, 1];
        let super::BytePlaces::Sparse(positions) = super::BytePlaces::gather(&cells, rows.into_iter(), seed).unwrap()
            else { panic!("small selection") };
        assert_eq!(positions.len(), 4 * super::BLOOM_K as usize);
        let mut expected = BloomFilter::default();
        let mut actual = BloomFilter::default();
        for value in [Value::Null, Value::Utf8("a".into()), Value::Utf8("".into()), Value::Utf8("b".into())] {
            expected.insert_value(&value, seed).unwrap();
        }
        actual.insert_byte_cells(&cells, rows.into_iter(), seed).unwrap();
        assert_eq!(actual.to_bytes().unwrap(), expected.to_bytes().unwrap());
        assert!(super::BytePlaces::gather(&cells, [0, 0, 5].into_iter(), seed).is_err());
    }

    #[test]
    fn dense_marks_have_the_sorted_union_bytes_and_refuse_a_bad_final_row_atomically() {
        let seed = StatsSeed::from_subkey(&[13; 32]);
        let last_sparse = super::SORTED_PLACES / super::BLOOM_K as usize;
        let count = last_sparse * 2 + 3;
        let array = arrow_array::StringArray::from_iter_values((0..count).map(|row| row.to_string()));
        let cells = Cells::open(&array).unwrap().unwrap();
        for end in [last_sparse, last_sparse + 1, count] {
            let staged = super::BytePlaces::gather(&cells, 0..end, seed).unwrap();
            assert_eq!(matches!(staged, super::BytePlaces::Dense(_)), end > last_sparse);
            let mut expected = BloomFilter::default();
            expected.insert_hashes(-1, 0);
            let mut actual = expected.clone();
            let mut positions = (0..end).flat_map(|row| BloomFilter::byte_positions(array.value(row).as_bytes(), seed)).collect();
            expected.insert_positions(&mut positions);
            actual.insert_byte_cells(&cells, 0..end, seed).unwrap();
            assert_eq!(actual.to_bytes().unwrap(), expected.to_bytes().unwrap());
        }
        let selected = || (0..count).filter(|row| *row != 1);
        assert!(matches!(super::BytePlaces::gather(&cells, selected(), seed).unwrap(), super::BytePlaces::Dense(_)));
        let mut positions = selected().flat_map(|row| BloomFilter::byte_positions(array.value(row).as_bytes(), seed)).collect();
        let mut expected = BloomFilter::default();
        expected.insert_positions(&mut positions);
        let mut actual = BloomFilter::default();
        actual.insert_byte_cells(&cells, selected(), seed).unwrap();
        assert_eq!(actual.to_bytes().unwrap(), expected.to_bytes().unwrap());
        let mut partial = BloomFilter::default();
        partial.insert_hashes(1, 2);
        let before = partial.clone();
        assert!(partial.insert_byte_cells(&cells, 0..=count, seed).is_err());
        assert_eq!(partial, before);
    }

    #[test]
    fn selected_byte_cells_produce_the_same_bloom_bytes_as_individual_inserts() {
        let field = Field::new("sku", arrow_schema::DataType::Utf8, true);
        let seed = rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]);
        for len in [128, 1024] {
            let array = arrow_array::StringArray::from_iter(
                (0..len).map(|row| (row % 7 != 0).then(|| format!("sku-{}", row % 500))),
            );
            let rows = (0..len).filter(|row| row % 4 != 0);
            let mut expected = BloomFilter::default();
            for row in rows.clone() {
                expected.insert_cell(&field, &array, row, seed).unwrap();
            }
            let mut bulk = BloomFilter::default();
            bulk.insert_byte_cells(&Cells::open(&array).unwrap().unwrap(), rows, seed).unwrap();
            assert_eq!(bulk.to_bytes().unwrap(), expected.to_bytes().unwrap());
        }
    }

    #[test]
    fn positions_added_in_bulk_set_the_same_bits_as_values_added_one_by_one() {
        let values: Vec<Value> = (0..5000).map(|index| if index % 7 == 0 { Value::Utf8(format!("k{}", index % 300)) } else { Value::I64(index % 1000) }).collect();
        let seed = rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]);
        let mut single = BloomFilter::default();
        for value in &values { single.insert_value(value, seed).unwrap(); }
        let mut bulk = BloomFilter::default();
        let mut pending = Vec::new();
        for (index, value) in values.iter().enumerate() {
            pending.extend(BloomFilter::value_positions(value, seed).unwrap());
            if index % 777 == 0 { bulk.insert_positions(&mut pending); }
        }
        bulk.insert_positions(&mut pending);
        assert_eq!(bulk, single);
    }

    #[test]
    fn two_lineages_set_different_bits_for_the_same_values_and_each_finds_its_own() {
        let field = Field::new("sku", arrow_schema::DataType::Utf8, true);
        let array = arrow_array::StringArray::from_iter_values((0..64).map(|row| format!("sku-{row}")));
        let one = StatsSeed::from_subkey(&[1; 32]);
        let two = StatsSeed::from_subkey(&[2; 32]);
        let first = super::from_column(&field, &array, one).unwrap();
        let second = super::from_column(&field, &array, two).unwrap();
        assert_ne!(first.to_bytes().unwrap(), second.to_bytes().unwrap());
        for row in 0..64 {
            let value = Value::Utf8(format!("sku-{row}"));
            assert!(first.contains_value(&value, one).unwrap(), "{value:?} under its own lineage");
            assert!(second.contains_value(&value, two).unwrap(), "{value:?} under its own lineage");
        }
        assert_ne!(BloomFilter::value_positions(&Value::I64(7), one).unwrap(), BloomFilter::value_positions(&Value::I64(7), two).unwrap());
    }
}
