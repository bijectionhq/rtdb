use std::{collections::BTreeSet, sync::Arc};

use arrow_array::RecordBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::ColumnReader;
use rtdb_format::{batch::EventBatch, bloom::{BLOOM_K, BloomFilter}, event::{EncodedEvent, PageEvent, PutColumn}};
use rtdb_typed::{erase::{HELD_POSTING_UNITS, held_erasure_units, unit_columns}, model::UNITS};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, time::EventOp, unit_digest::UnitDigest, value::Value};

use super::{proto::publication, unit_set::{UnitSet, fingerprint}};

/// What a segment's writer records of the units its rows are attached to (SHARD-v2 §5.1 K11): the Bloom filter the descriptor
/// carries, which answers a removal pass for most files without a read, and the exact set a Bloom hit is checked against.
pub struct UnitEvidence {
    pub filter: Vec<u8>,
    pub set: UnitSet,
}

/// A passive builder over the pages actually written to one immutable segment.
pub struct SegmentUnits {
    columns: &'static [&'static str],
    filter: BloomFilter,
    charge: Option<Arc<MemoryReservation>>,
    /// The fingerprint of every unit inserted, which becomes the segment's exact set.
    fingerprints: BTreeSet<u64>,
    set_charge: Option<Arc<MemoryReservation>>,
}

/// The bytes one held fingerprint is charged at: its tree node, rounded up.
const FINGERPRINT_CHARGE: usize = 48;

// Older filters over held files did not observe the complete hold and generation set.
const HELD_EVIDENCE: &[u8] = b"rtdb.held-erasure-filter.v2\0";
const IMAGE_EVIDENCE: &[u8] = b"rtdb.held-image-filter.v1\0";

impl Default for SegmentUnits {
    fn default() -> Self {
        Self { columns: &[UNITS], filter: BloomFilter::default(), charge: None, fingerprints: BTreeSet::new(), set_charge: None }
    }
}

impl SegmentUnits {
    pub fn for_table(table: &TableRef) -> Self {
        Self { columns: unit_columns(table), ..Self::default() }
    }

    pub fn observe_page(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        let events = EventBatch::new(batch.clone())?;
        for row in 0..events.len() {
            for digest in encoded_unit_digests(&events.borrow_event(row)?, self.columns, memory)? {
                self.observe_unit(digest, memory)?;
            }
        }
        Ok(())
    }

    /// Records the unit whose digest is `digest` in the filter and the exact set, as if a row attached to it were observed.
    pub fn observe_unit(&mut self, digest: UnitDigest, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.fingerprints.insert(fingerprint(&digest.0)) {
            let bytes = (self.fingerprints.len() * FINGERPRINT_CHARGE).next_power_of_two();
            match &mut self.set_charge {
                None => self.set_charge = Some(memory.reserve(bytes)?),
                Some(charge) if charge.bytes() < bytes => Arc::get_mut(charge).expect("segment set owns its charge").grow_to(bytes)?,
                Some(_) => {}
            }
        }
        self.insert_filter(digest, memory)
    }

    fn insert_filter(&mut self, digest: UnitDigest, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (first, step) = digest_hashes(digest);
        // Charge the sparse words and their containers before insertion, rounding upward to amortize growth.
        // A dense bitmap of 2^22 bits and its serialization fit below the ceiling.
        let positions = self.filter.cardinality() as usize + BLOOM_K as usize;
        let bytes = (4096 + 8 * positions).next_power_of_two().min(2 << 20);
        match &mut self.charge {
            None => self.charge = Some(memory.reserve(bytes)?),
            Some(charge) if charge.bytes() < bytes => Arc::get_mut(charge).expect("segment filter owns its charge").grow_to(bytes)?,
            Some(_) => {}
        }
        self.filter.insert_hashes(first, step);
        Ok(())
    }

    /// The Bloom filter the descriptor carries and the exact set of fingerprints beside it.
    pub fn finish(self) -> Result<UnitEvidence> {
        let bytes = self.filter.to_bytes()?;
        let filter = if self.columns == [UNITS] { bytes } else { [HELD_EVIDENCE, &bytes].concat() };
        Ok(UnitEvidence { filter, set: UnitSet::of(self.fingerprints) })
    }
}

/// The units in a put's own attachment cell, for registration before a file's table is available.
pub fn event_units(event: &PageEvent, memory: &Arc<MemoryBudget>) -> Result<Vec<UnitDigest>> {
    encoded_unit_digests(event, &[UNITS], memory)
}

/// The digests of a put's admitted attachments, including held selection.
pub fn erasure_units_of(table: &TableRef, event: &impl EncodedEvent, memory: &Arc<MemoryBudget>) -> Result<Vec<UnitDigest>> {
    encoded_unit_digests(event, unit_columns(table), memory)
}

pub(crate) fn encoded_unit_digests(
    event: &impl EncodedEvent, columns: &[&str], memory: &Arc<MemoryBudget>,
) -> Result<Vec<UnitDigest>> {
    if event.header().op != EventOp::Put { return Ok(Vec::new()); }
    let read = |column: &str| -> Result<_> {
        let Some(PutColumn::Stored(field, values, offset)) = event.put_column(column) else { return Ok(None) };
        if values.is_null(offset) { return Ok(None); }
        let charge = memory.reserve(rtdb_columnar::estimate_read_cell_bytes(field, values, offset)?)?;
        Ok(Some((ColumnReader::new(field)?.read(values, offset)?, charge)))
    };
    let [first, rest @ ..] = columns else { return Ok(Vec::new()) };
    let first = read(first)?;
    let image = rest.first().map(|column| read(column)).transpose()?.flatten();
    attachment_digests(columns, first.as_ref().map(|(value, _)| value), image.as_ref().map(|(value, _)| value))
}

pub(crate) fn attachment_digests(columns: &[&str], first: Option<&Value>, image: Option<&Value>) -> Result<Vec<UnitDigest>> {
    if columns.len() == 2 {
        let invalid = || Anomaly::from_code(crate::errors::INVALID_ROW, "A held put has no valid hold or canonical image");
        let (Some(Value::Binary(hold)), Some(Value::Binary(image))) = (first, image) else { return Err(invalid()) };
        let units = held_erasure_units(hold, image).ok_or_else(invalid)?;
        return Ok(units.iter().map(|unit| UnitDigest::of(unit)).collect());
    }
    let Some(Value::List(units)) = first else { return Ok(Vec::new()) };
    if columns == [HELD_POSTING_UNITS] {
        let invalid = || Anomaly::from_code(crate::errors::INVALID_ROW, "A held posting has an invalid erasure-unit digest");
        return units.iter().map(|unit| match unit.as_ref() {
            Value::Binary(digest) => <[u8; 32]>::try_from(digest.as_slice()).map(UnitDigest).map_err(|_| invalid()),
            _ => Err(invalid()),
        }).collect();
    }
    Ok(units.iter().filter_map(|unit| match unit.as_ref() { Value::Binary(unit) => Some(UnitDigest::of(unit)), _ => None }).collect())
}

// The input is already a domain-separated SHA-256 digest. An odd step gives distinct positions for the five probes.
fn digest_hashes(digest: UnitDigest) -> (i32, i32) {
    let [first, step, ..] = digest.0.as_chunks::<4>().0 else { unreachable!("unit digest has eight words") };
    (i32::from_le_bytes(*first), i32::from_le_bytes(*step) | 1)
}

impl publication::File {
    /// Whether this file predates evidence over held erasure attachments.
    pub fn lacks_held_unit_evidence(&self, table: &TableRef) -> bool {
        lacks_held_unit_evidence(table, self.unit_filter.as_deref())
    }

    /// False only when this segment's authenticated descriptor supplies negative evidence for every requested unit.
    pub fn may_contain_units(&self, units: impl IntoIterator<Item = UnitDigest>) -> Result<bool> {
        may_contain_units(self.unit_filter.as_deref(), units)
    }
}

pub(super) fn lacks_held_unit_evidence(table: &TableRef, filter: Option<&[u8]>) -> bool {
    unit_columns(table) != [UNITS] && !filter.is_some_and(|filter| filter.starts_with(HELD_EVIDENCE))
}

pub(super) fn may_contain_units(filter: Option<&[u8]>, units: impl IntoIterator<Item = UnitDigest>) -> Result<bool> {
    let mut units = units.into_iter();
    let Some(first) = units.next() else { return Ok(false) };
    let Some(filter) = filter else { return Ok(true) };
    let filter = BloomFilter::from_bytes(filter.strip_prefix(HELD_EVIDENCE).or_else(|| filter.strip_prefix(IMAGE_EVIDENCE)).unwrap_or(filter))?;
    Ok(std::iter::once(first).chain(units).any(|unit| {
        let (first, step) = digest_hashes(unit);
        filter.contains_hashes(first, step)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_segment_unit_filter_collects_units_from_every_written_put_version() {
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
        use rtdb_value::{id::Iid, ordered::StructFields, time::Interval, timestamp::Timestamp};

        let event = |time, operation| StoredEvent {
            iid: Iid([1; 16]), system_from: Timestamp(time), operation, valid_time: Interval::ALL,
            position: None, commit_position: 0, origin: None, recency: None, entity_key: None,
        };
        let put = |units: &[&[u8]]| StoredOperation::Put(StructFields::from([
            (UNITS.into(), Value::List(units.iter().map(|unit| Value::Binary(unit.to_vec())).collect::<Vec<_>>().into())),
        ]));
        let rows = [event(3, put(&[b"recent", b"shared"])), event(2, StoredOperation::Delete), event(1, put(&[b"old", b"shared"]))];
        let fields = StructFields::from([(UNITS.into(), Value::List(vec![Value::Binary(vec![1])].into()).logical_type())]);
        let batch = build_event_batch(&rows, Some(fields), None).unwrap();
        let mut builder = SegmentUnits::default();
        builder.observe_page(&batch, &MemoryBudget::new(1 << 20)).unwrap();
        let file = publication::File { unit_filter: Some(builder.finish().unwrap().filter), ..Default::default() };
        for unit in [b"recent".as_slice(), b"old".as_slice(), b"shared".as_slice()] {
            assert!(file.may_contain_units([UnitDigest::of(unit)]).unwrap());
        }
        assert!(!file.may_contain_units([UnitDigest::of(b"unrelated")]).unwrap());
    }

    #[test]
    fn held_files_collect_holds_and_exact_generations_and_reject_older_negative_evidence() {
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
        use rtdb_value::{id::Iid, ordered::StructFields, time::Interval, timestamp::Timestamp};

        use rtdb_typed::erase::{HELD_IMAGE, HOLD_ID, hold_unit};
        use rtdb_value::unit_digest::GenerationUnit;

        let table = TableRef::new("sys", "held");
        let old = GenerationUnit { protection: [8; 32], generation: 1 };
        let next = GenerationUnit { generation: 2, ..old };
        let image = Value::Binary(serde_json::to_vec(&serde_json::json!({"units":[b"u".to_vec(), old.to_unit()]})).unwrap());
        let hold = Value::Binary(b"standing".to_vec());
        let old_attachment = Value::list(vec![Value::Binary(b"u".to_vec())]);
        let rows = [StoredEvent {
            iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            position: None, commit_position: 0, origin: None, recency: None, entity_key: None,
            operation: StoredOperation::Put(StructFields::from([
                (HELD_IMAGE.into(), image.clone()),
                (HOLD_ID.into(), hold.clone()),
                (UNITS.into(), old_attachment.clone()),
            ])),
        }];
        let fields = StructFields::from([(HELD_IMAGE.into(), image.logical_type()), (HOLD_ID.into(), hold.logical_type()), (UNITS.into(), old_attachment.logical_type())]);
        let batch = build_event_batch(&rows, Some(fields), None).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut legacy = SegmentUnits::default();
        legacy.observe_page(&batch, &memory).unwrap();
        let mut images = SegmentUnits::for_table(&table);
        images.observe_page(&batch, &memory).unwrap();
        let legacy = publication::File { unit_filter: Some(legacy.finish().unwrap().filter), ..Default::default() };
        let images = images.finish().unwrap();
        let file = publication::File { unit_filter: Some(images.filter), ..Default::default() };
        assert!(legacy.lacks_held_unit_evidence(&table));
        assert!(!file.lacks_held_unit_evidence(&table));
        for unit in [hold_unit(b"standing"), old.to_unit()].iter().map(|unit| UnitDigest::of(unit)) {
            assert!(file.may_contain_units([unit]).unwrap());
            assert!(images.set.contains(fingerprint(&unit.0)));
        }
        for unit in [b"u".to_vec(), next.to_unit()].iter().map(|unit| UnitDigest::of(unit)) {
            assert!(!images.set.contains(fingerprint(&unit.0)));
        }
    }

    #[test]
    fn the_segment_unit_filter_preserves_membership_through_the_descriptor() {
        let memory = MemoryBudget::new(1 << 20);
        let unit = |index: u32| UnitDigest::of(&index.to_le_bytes());
        let mut builder = SegmentUnits::default();
        for i in 0..500 { builder.observe_unit(unit(i), &memory).unwrap(); }
        let file = publication::File { unit_filter: Some(builder.finish().unwrap().filter), ..Default::default() };
        let decoded = publication::File::decode_descriptor_body(&file.descriptor_body()).unwrap();
        assert!((0..500).all(|i| decoded.may_contain_units([unit(i)]).unwrap()));
        assert!(!decoded.may_contain_units([unit(500), unit(501)]).unwrap());
        assert!(publication::File::default().may_contain_units([unit(0)]).unwrap());
        let empty = publication::File { unit_filter: Some(SegmentUnits::default().finish().unwrap().filter), ..Default::default() };
        assert!(!empty.may_contain_units([unit(0)]).unwrap());
        assert!(publication::File { unit_filter: Some(vec![1]), ..Default::default() }.may_contain_units([unit(0)]).is_err());
    }
}
