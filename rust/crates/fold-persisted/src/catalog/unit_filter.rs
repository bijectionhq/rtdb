use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::ColumnReader;
use rtdb_format::{batch::EventBatch, bloom::{BLOOM_K, BloomFilter}};
use rtdb_typed::model::UNITS;
use rtdb_value::{error::Result, unit_digest::UnitDigest, value::Value};

use super::proto::publication;

/// A passive builder over the pages actually written to one immutable segment.
#[derive(Default)]
pub struct SegmentUnits {
    filter: BloomFilter,
    charge: Option<Arc<MemoryReservation>>,
}

impl SegmentUnits {
    pub fn observe_page(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        let events = EventBatch::new(batch.clone())?;
        let Some(puts) = events.put_document()? else { return Ok(()) };
        let Some(column) = puts.fields().iter().position(|field| field.name() == UNITS) else { return Ok(()) };
        let field = &puts.fields()[column];
        let values = puts.column(column).as_ref();
        let reader = ColumnReader::new(field)?;
        for row in 0..events.len() {
            let Some((_, _, offset)) = events.borrow_event(row)?.put_column(UNITS) else { continue };
            if values.is_null(offset) { continue; }
            let _cell = memory.reserve(rtdb_columnar::estimate_read_cell_bytes(field, values, offset)?)?;
            let Value::List(units) = reader.read(values, offset)? else { continue };
            for unit in units.iter() {
                if let Value::Binary(unit) = unit.as_ref() {
                    self.insert(UnitDigest::of(unit), memory)?;
                }
            }
        }
        Ok(())
    }

    fn insert(&mut self, digest: UnitDigest, memory: &Arc<MemoryBudget>) -> Result<()> {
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

    pub fn encode(self) -> Result<Vec<u8>> { self.filter.to_bytes() }
}

// The input is already a domain-separated SHA-256 digest. An odd step gives distinct positions for the five probes.
fn digest_hashes(digest: UnitDigest) -> (i32, i32) {
    let [first, step, ..] = digest.0.as_chunks::<4>().0 else { unreachable!("unit digest has eight words") };
    (i32::from_le_bytes(*first), i32::from_le_bytes(*step) | 1)
}

impl publication::File {
    /// False only when this segment's authenticated descriptor supplies negative evidence for every requested unit.
    pub fn may_contain_units(&self, units: impl IntoIterator<Item = UnitDigest>) -> Result<bool> {
        may_contain_units(self.unit_filter.as_deref(), units)
    }
}

pub(super) fn may_contain_units(filter: Option<&[u8]>, units: impl IntoIterator<Item = UnitDigest>) -> Result<bool> {
    let mut units = units.into_iter();
    let Some(first) = units.next() else { return Ok(false) };
    let Some(filter) = filter else { return Ok(true) };
    let filter = BloomFilter::from_bytes(filter)?;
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
        let file = publication::File { unit_filter: Some(builder.encode().unwrap()), ..Default::default() };
        for unit in [b"recent".as_slice(), b"old".as_slice(), b"shared".as_slice()] {
            assert!(file.may_contain_units([UnitDigest::of(unit)]).unwrap());
        }
        assert!(!file.may_contain_units([UnitDigest::of(b"unrelated")]).unwrap());
    }

    #[test]
    fn the_segment_unit_filter_preserves_membership_through_the_descriptor() {
        let memory = MemoryBudget::new(1 << 20);
        let unit = |index: u32| UnitDigest::of(&index.to_le_bytes());
        let mut builder = SegmentUnits::default();
        for i in 0..500 { builder.insert(unit(i), &memory).unwrap(); }
        let file = publication::File { unit_filter: Some(builder.encode().unwrap()), ..Default::default() };
        let decoded = publication::File::decode_descriptor_body(&file.descriptor_body()).unwrap();
        assert!((0..500).all(|i| decoded.may_contain_units([unit(i)]).unwrap()));
        assert!(!decoded.may_contain_units([unit(500), unit(501)]).unwrap());
        assert!(publication::File::default().may_contain_units([unit(0)]).unwrap());
        let empty = publication::File { unit_filter: Some(SegmentUnits::default().encode().unwrap()), ..Default::default() };
        assert!(!empty.may_contain_units([unit(0)]).unwrap());
        assert!(publication::File { unit_filter: Some(vec![1]), ..Default::default() }.may_contain_units([unit(0)]).is_err());
    }
}
