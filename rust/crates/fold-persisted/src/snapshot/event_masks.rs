use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::event::{EventRef, StoredEvent, StoredOperation};
use rtdb_fold_core::erasure::{LineageErasures, Slot};
use rtdb_typed::model::{UNITS, typed_table};
use rtdb_value::{error::Result, id::TableRef, unit_digest::UnitDigest, value::Value};

/// The additional put column a projected typed read needs when its captured family mask closes units.
pub fn unit_mask_column(masks: &LineageErasures, table: &TableRef) -> Option<&'static str> {
    (masks.has_closed_units() && (typed_table(&table.schema, &table.table) || rtdb_typed::seek::is_held_units(table)))
        .then_some(UNITS)
}

fn contains_closed_unit(masks: &LineageErasures, value: &Value) -> bool {
    let Value::List(units) = value else { return false };
    units.iter().any(|unit| matches!(unit.as_ref(), Value::Binary(unit) if masks.closes(&UnitDigest::of(unit).0)))
}

/// Reads only the attachment cell of a put when a scan has a current unit mask.
pub fn borrowed_event_unit_masked(
    masks: &LineageErasures, column: &str, event: &EventRef<'_>, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    let Some((field, array, offset)) = event.put_column(column) else { return Ok(false) };
    if array.is_null(offset) { return Ok(false) }
    let _cell = memory.reserve(rtdb_columnar::estimate_read_cell_bytes(field, array, offset)?)?;
    let units = rtdb_columnar::ColumnReader::new(field)?.read(array, offset)?;
    Ok(contains_closed_unit(masks, &units))
}

/// The masking operation for this version, including a direct match against its attached units.
pub fn stored_event_slot(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> Option<Slot> {
    if matches!(event.operation, StoredOperation::Erase) { return None }
    masks.slot(table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal()).or_else(|| {
        let StoredOperation::Put(cells) = &event.operation else { return None };
        let units = cells.get(unit_mask_column(masks, table)?)?;
        contains_closed_unit(masks, units).then_some(Slot::Tombstone)
    })
}

/// Applies lineage erasure masks to a decoded event while retaining erase markers.
pub fn hides_stored_event(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> bool {
    stored_event_slot(masks, table, event).is_some()
}

/// A decoded event as the lineage's erasure masks leave it: `None` where an erase of its entity hides it, and a
/// payload-free tombstone over its own valid-time slice where an erase by unit reaches it, so that what it overlaid
/// stays overlaid. Erase markers are kept.
pub fn masked_stored_event(masks: &LineageErasures, table: &TableRef, event: StoredEvent) -> Option<StoredEvent> {
    match stored_event_slot(masks, table, &event) {
        None => Some(event),
        Some(Slot::Tombstone) if masks.slot(table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal()).is_none() => {
            Some(StoredEvent { operation: StoredOperation::Redacted, ..event })
        }
        Some(Slot::Tombstone) => Some(StoredEvent { operation: StoredOperation::Delete, ..event }),
        Some(Slot::Erased) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{id::Iid, ordered::StructFields, time::Interval, timestamp::Timestamp};

    #[test]
    fn a_captured_closed_unit_masks_a_typed_put_without_a_members_exact_resolution() {
        let mut masks = LineageErasures::default();
        masks.close_units([UnitDigest::of(b"closed").0], Timestamp(40));
        let table = TableRef::new("app", "rows");
        let make = |attachments: &[&[u8]]| StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: Timestamp(10),
            commit_position: 3, valid_time: Interval::new(Timestamp(20), Timestamp(30)).unwrap(), recency: None,
            operation: StoredOperation::Put(StructFields::from([
                (UNITS.into(), Value::List(attachments.iter().map(|unit| Value::Binary(unit.to_vec())).collect::<Vec<_>>().into())),
                ("body".into(), Value::Binary(b"payload".to_vec())),
            ])),
        };
        let erased = make(&[b"kept", b"closed"]);
        assert!(masks.table(&table).is_none());
        assert!(hides_stored_event(&masks, &table, &erased));
        let tombstone = masked_stored_event(&masks, &table, erased.clone()).unwrap();
        assert_eq!(tombstone, StoredEvent { operation: StoredOperation::Redacted, ..erased.clone() });
        let kept = StoredEvent { system_from: Timestamp(9), ..make(&[b"kept"]) };
        assert_eq!(masked_stored_event(&masks, &table, kept.clone()), Some(kept.clone()));
        assert_eq!(masked_stored_event(&masks, &TableRef::new("public", "rows"), erased.clone()), Some(erased.clone()));

        let fields = StructFields::from([
            (UNITS.into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
            ("body".into(), Value::Binary(Vec::new()).logical_type()),
        ]);
        let rows = rtdb_format::batch::build_event_batch(&[erased, kept], Some(fields), None).unwrap();
        let rows = rtdb_format::batch::EventBatch::new(rows).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        assert!(borrowed_event_unit_masked(&masks, UNITS, &rows.borrow_event(0).unwrap(), &memory).unwrap());
        assert!(!borrowed_event_unit_masked(&masks, UNITS, &rows.borrow_event(1).unwrap(), &memory).unwrap());
    }
}
