//! An erased data page re-encoded for its patch: every version an erase hides becomes a payload-free erase slot at the
//! same row, so the page keeps its row count and every address into it, and the page's leaf statistics are rebuilt
//! from what survives.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, RecordBatch, TimestampMicrosecondArray, UInt32Array, UnionArray, new_null_array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, UnionMode};
use rtdb_types::{Anomaly, EventOp, Iid, Interval, Result, StatsSeed, Timestamp, Value};

use crate::data::{ENTITY_KEY_FIELD, EventBatch};

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("rtdb.format/page-patch", message.to_string())
}

/// One event page with the versions an erase hides replaced by erase slots.
#[derive(Debug)]
pub struct PageRedaction {
    /// The page under the original's schema, row for row.
    pub batch: RecordBatch,
    /// The rows that became slots.
    pub slots: Vec<usize>,
    /// The page's leaf statistics, rebuilt from `batch`: bounds, byte bounds and blooms over the surviving rows.
    pub leaf: Vec<Value>,
}

/// `batch`, an event page, with each non-erase version `hides` names, by iid and system time, replaced by an erase of
/// the same iid at the same system time over all valid time; `None` where it hides none.
///
/// A slot keeps the row's iid, system time, recency, commit position, origin and event position, the coordinates the
/// trie and the reader order by, and nothing of its document: the put leg loses the row, so no offset, validity bit or
/// byte of the value is left, and a governed row's entity key is emptied.
pub fn redact_event_page(
    batch: &RecordBatch, hides: impl Fn(Iid, Timestamp) -> bool, calculate_blooms: bool, seed: StatsSeed,
) -> Result<Option<PageRedaction>> {
    let events = EventBatch::new(batch.clone())?;
    let mut slots = Vec::new();
    for row in 0..events.len() {
        let header = events.header(row)?;
        if header.op != EventOp::Erase && hides(header.iid, header.system_from) { slots.push(row); }
    }
    if slots.is_empty() { return Ok(None); }
    let mut slotted = vec![false; batch.num_rows()];
    for row in &slots { slotted[*row] = true; }

    let schema = batch.schema();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    let index = |name: &str| schema.index_of(name).map_err(invalid);
    columns[index("op")?] = slotted_operations(batch.column(index("op")?).as_ref(), &slotted)?;
    columns[index("_valid_from")?] = with_slot_time(batch.column(index("_valid_from")?).as_ref(), &slotted, Interval::ALL.lower())?;
    columns[index("_valid_to")?] = with_slot_time(batch.column(index("_valid_to")?).as_ref(), &slotted, Interval::ALL.upper())?;
    if let Ok(entity_keys) = schema.index_of(ENTITY_KEY_FIELD) {
        columns[entity_keys] = without_entity_keys(batch.column(entity_keys).as_ref(), &slotted)?;
    }
    let batch = RecordBatch::try_new(schema, columns).map_err(invalid)?;
    EventBatch::new(batch.clone())?;
    let leaf = crate::statistics::columns_for_event_page(&batch, calculate_blooms, seed)?;
    Ok(Some(PageRedaction { batch, slots, leaf }))
}

/// The dense operation union with each slotted row moved to the erase leg, and every other leg rebuilt from the rows it
/// keeps, so a leg's child holds no row the union no longer names.
fn slotted_operations(op: &dyn Array, slotted: &[bool]) -> Result<ArrayRef> {
    let op = op.as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Event operations must be a union"))?;
    let DataType::Union(fields, UnionMode::Dense) = op.data_type() else { return Err(invalid("Event operations must be a dense union")) };
    let erase = fields.iter().find(|(_, field)| field.name() == "erase")
        .filter(|(_, field)| field.data_type() == &DataType::Null)
        .map(|(id, _)| id).ok_or_else(|| invalid("Event operations lack a payload-free erase leg"))?;
    let offsets = op.offsets().ok_or_else(|| invalid("A dense union carries offsets"))?;
    let mut kept: Vec<(i8, Vec<u32>)> = fields.iter().map(|(id, _)| (id, Vec::new())).collect();
    let mut type_ids = Vec::with_capacity(slotted.len());
    let mut leg_offsets = Vec::with_capacity(slotted.len());
    for (row, slot) in slotted.iter().enumerate() {
        let id = if *slot { erase } else { op.type_id(row) };
        let (_, rows) = kept.iter_mut().find(|(leg, _)| *leg == id).ok_or_else(|| invalid("An operation names no leg"))?;
        leg_offsets.push(i32::try_from(rows.len()).map_err(invalid)?);
        rows.push(if *slot { 0 } else { u32::try_from(offsets[row]).map_err(invalid)? });
        type_ids.push(id);
    }
    let children = fields.iter().zip(kept).map(|((id, field), (_, rows))| {
        if field.data_type() == &DataType::Null { return Ok(new_null_array(&DataType::Null, rows.len())) }
        arrow_select::take::take(op.child(id).as_ref(), &UInt32Array::from(rows), None).map_err(invalid)
    }).collect::<Result<Vec<_>>>()?;
    let union = UnionArray::try_new(fields.clone(), ScalarBuffer::from(type_ids), Some(ScalarBuffer::from(leg_offsets)), children)
        .map_err(invalid)?;
    Ok(Arc::new(union))
}

fn with_slot_time(column: &dyn Array, slotted: &[bool], slot: Timestamp) -> Result<ArrayRef> {
    let times = column.as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(|| invalid("Valid time must be microsecond timestamps"))?;
    let values: Vec<i64> = slotted.iter().enumerate().map(|(row, slotted)| if *slotted { slot.0 } else { times.value(row) }).collect();
    Ok(Arc::new(TimestampMicrosecondArray::from(values).with_data_type(times.data_type().clone())))
}

fn without_entity_keys(column: &dyn Array, slotted: &[bool]) -> Result<ArrayRef> {
    let keys = column.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| invalid("Entity keys must be binary"))?;
    let values = slotted.iter().enumerate().map(|(row, slotted)| if *slotted { &[][..] } else { keys.value(row) });
    Ok(Arc::new(BinaryArray::from_iter_values(values)))
}

#[cfg(test)]
mod tests {
    use rtdb_types::{LogicalType, ScalarType, StructFields};

    use super::*;
    use crate::data::{StoredEvent, StoredOperation, build_event_batch};

    const ERASED: Iid = Iid([7; 16]);

    fn fields() -> StructFields<LogicalType> {
        StructFields::from([("name".into(), LogicalType::Scalar(ScalarType::Utf8))])
    }

    fn event(iid: Iid, at: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            position: None, origin: None, entity_key: None, iid, system_from: Timestamp(at), commit_position: 0,
            valid_time: Interval::from_micros(at, at + 100).unwrap(), operation, recency: None,
        }
    }

    fn put(iid: Iid, at: i64, name: &str) -> StoredEvent {
        event(iid, at, StoredOperation::Put(StructFields::from([("name".into(), Value::Utf8(name.into()))])))
    }

    /// A page holding `secret` as the erased iid's only version, between two versions of other iids.
    fn page(secret: &str) -> RecordBatch {
        build_event_batch(&[put(Iid([1; 16]), 10, "alpha"), put(ERASED, 20, secret), put(Iid([9; 16]), 30, "omega")], Some(fields()), None)
            .unwrap()
    }

    /// The page as if the erased version had been written as the erase that slots it.
    fn slotted_page() -> RecordBatch {
        let slot = StoredEvent { valid_time: Interval::ALL, ..event(ERASED, 20, StoredOperation::Erase) };
        build_event_batch(&[put(Iid([1; 16]), 10, "alpha"), slot, put(Iid([9; 16]), 30, "omega")], Some(fields()), None).unwrap()
    }

    fn redact(batch: &RecordBatch) -> PageRedaction {
        redact_event_page(batch, |iid, at| iid == ERASED && at <= Timestamp(25), true, StatsSeed::for_tests()).unwrap()
            .expect("the page holds an erased version")
    }

    fn encoded(batch: &RecordBatch) -> Vec<u8> {
        crate::ipc::write_file_pages_to(batch.schema().as_ref(), [batch], Vec::new()).unwrap()
    }

    #[test]
    fn an_erased_version_becomes_a_slot_at_its_own_row_and_the_page_keeps_its_row_count() {
        let redacted = redact(&page("secret"));
        assert_eq!(redacted.slots, vec![1]);
        assert_eq!(redacted.batch.num_rows(), 3);
        let events = EventBatch::new(redacted.batch.clone()).unwrap();
        let slot = events.header(1).unwrap();
        assert_eq!((slot.op, slot.iid, slot.system_from, slot.valid_time), (EventOp::Erase, ERASED, Timestamp(20), Interval::ALL));
        assert_eq!(events.read_event(0).unwrap(), put(Iid([1; 16]), 10, "alpha"));
        assert_eq!(events.read_event(2).unwrap(), put(Iid([9; 16]), 30, "omega"));
    }

    #[test]
    fn a_page_the_erase_does_not_reach_is_left_unpatched() {
        let hides_none = redact_event_page(&page("secret"), |iid, _| iid == Iid([3; 16]), true, StatsSeed::for_tests()).unwrap();
        assert!(hides_none.is_none());
        let after = redact_event_page(&page("secret"), |iid, at| iid == ERASED && at <= Timestamp(15), true, StatsSeed::for_tests()).unwrap();
        assert!(after.is_none(), "a version written after t_e is new data");
    }

    #[test]
    fn a_slot_carries_no_length_hash_or_type_of_the_erased_value() {
        let short = redact(&page("s"));
        let long = redact(&page("a much longer erased value that would shift every offset after it"));
        assert_eq!(encoded(&short.batch), encoded(&long.batch),
            "two pages differing only in the erased value encode the same once redacted: no offset, validity bit or byte keeps it");
        assert_eq!(short.batch, slotted_page());
        let bytes = encoded(&redact(&page("SECRET-ERASED-VALUE")).batch);
        assert!(!bytes.windows(19).any(|window| window == b"SECRET-ERASED-VALUE"));
    }

    #[test]
    fn a_patched_pages_bloom_and_bounds_are_rebuilt_from_the_surviving_rows() {
        let seed = StatsSeed::for_tests();
        let original = crate::statistics::columns_for_event_page(&page("zzz-erased-maximum"), true, seed).unwrap();
        let rebuilt = redact(&page("zzz-erased-maximum")).leaf;
        assert_eq!(rebuilt, crate::statistics::columns_for_event_page(&slotted_page(), true, seed).unwrap(),
            "a bloom cannot drop an element, so the rebuilt statistics are those of a page that never held the value");
        assert_ne!(rebuilt, original, "the erased value set the page's maximum and was in its bloom");
    }

    #[test]
    fn a_governed_slot_keeps_no_entity_key() {
        let governed = |entity: &'static [u8], iid: Iid, at: i64, name: &str| StoredEvent {
            entity_key: Some(Arc::from(entity)), origin: Some(rtdb_types::EventOrigin::at([2; 16], 1, rtdb_types::kernel::Pos(u64::try_from(at).unwrap()))),
            ..put(iid, at, name)
        };
        let batch = build_event_batch(&[governed(b"kept", Iid([1; 16]), 10, "alpha"), governed(b"erased identity", ERASED, 20, "secret")],
            Some(fields()), None).unwrap();
        let redacted = redact(&batch);
        let events = EventBatch::new(redacted.batch.clone()).unwrap();
        assert_eq!(events.entity_key(1).unwrap(), Some(&[][..]));
        assert_eq!(events.entity_key(0).unwrap(), Some(&b"kept"[..]));
        let bytes = encoded(&redacted.batch);
        assert!(!bytes.windows(15).any(|window| window == b"erased identity"));
    }
}
