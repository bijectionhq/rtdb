use crate::persisted::HeaderRange;
use rtdb_format::event::{EncodedEvent, PageEvent, StoredEvent, StoredOperation};
use rtdb_fold_core::{erasure::{EventMask, LineageErasures, Slot}, temporal::time_map::is_receipts_table};
use rtdb_index::projection::VersionId;
use rtdb_typed::erase::unit_columns;
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, labels::RowAccess, timestamp::Timestamp, time::{EventHeader, EventOp}, unit_digest::UnitDigest};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_op;

/// A redaction has no label that could authorize disclosure of the assertion.
pub fn project_read_op(op: EventOp, access: RowAccess<'_>) -> EventOp {
    read_op::told(op, access == RowAccess::All)
}

pub fn project_read_event(event: &mut StoredEvent, access: RowAccess<'_>) {
    let op = event.header().op;
    if project_read_op(op, access) != op {
        event.operation = StoredOperation::DELETE;
        event.admission = None;
    }
}

/// The additional put columns required to apply the captured family mask. A receipt's are always read: a withheld answer is
/// closed from its own decision on, whatever the mask holds.
pub fn unit_mask_columns(masks: &LineageErasures, table: &TableRef) -> &'static [&'static str] {
    if is_receipts_table(table) || masks.has_closed_units() {
        unit_columns(table)
    } else {
        &[]
    }
}

fn event_mask<E>(
    masks: &LineageErasures, table: &TableRef, header: EventHeader,
    attached_unit_closed: impl FnOnce(&[&str]) -> std::result::Result<bool, E>,
) -> std::result::Result<EventMask, E> {
    let version = header.version();
    let slot = masks.slot(table, header.iid, header.system_from, version.transaction_version().0, version.ordinal());
    let columns = unit_mask_columns(masks, table);
    let closed = match header.op {
        EventOp::Put if slot.is_none() && !columns.is_empty() => attached_unit_closed(columns)?,
        // A delete's units lie outside the table's attachment columns, and closing one never undoes the delete.
        EventOp::Delete if slot.is_none() && masks.has_closed_units() => attached_unit_closed(&[])?,
        _ => false,
    };
    Ok(EventMask::of(header.op, slot, closed))
}

/// Whether `masks` close an attachment of the event at `header`: one of its units, or, for a receipt, anything its
/// decision depended on.
fn closes_any(masks: &LineageErasures, table: &TableRef, header: EventHeader, units: &[UnitDigest]) -> bool {
    if !is_receipts_table(table) { return units.iter().any(|unit| masks.closes_in_memory(&unit.0)); }
    let recorded = header.version().transaction_version().0;
    units.iter().any(|unit| masks.closes_dependency(&unit.0, recorded))
}

/// The operation to resolve or persist, with attachments opened only when the mask needs them.
pub fn masked_event_op(
    masks: &LineageErasures, table: &TableRef, header: EventHeader,
    read_event_units: impl FnOnce() -> Result<Vec<UnitDigest>>,
) -> Result<Option<EventOp>> {
    Ok(match captured_mask(masks, table, header, read_event_units)? {
        EventMask::Retain => Some(header.op),
        EventMask::Erase => None,
        EventMask::Delete => Some(EventOp::Delete),
        EventMask::Redact => Some(EventOp::Redacted),
    })
}

fn captured_mask(
    masks: &LineageErasures, table: &TableRef, header: EventHeader,
    read_event_units: impl FnOnce() -> Result<Vec<UnitDigest>>,
) -> Result<EventMask> {
    event_mask::<Anomaly>(masks, table, header, |_| Ok(closes_any(masks, table, header, &read_event_units()?)))
}

/// Applies the captured family mask before an event is copied into another stored page.
pub fn mask_page_for_compaction(
    masks: &LineageErasures, table: &TableRef, event: &mut PageEvent, data_digest: [u8; 32], page: usize,
    read_event_units: impl FnOnce(&PageEvent) -> Result<Vec<UnitDigest>>,
) -> Result<bool> {
    match captured_mask(masks, table, event.header(), || read_event_units(event))? {
        EventMask::Retain => (),
        EventMask::Erase => return Ok(false),
        EventMask::Delete => event.mask_as(EventOp::Delete),
        EventMask::Redact => event.redact(data_digest, page),
    }
    Ok(true)
}

/// The mask of a row in its page, by its header and its units alone. A row whose units cannot be read is not known to hold a
/// closed one, so it is retained, and whoever writes it to a file tells it by name.
pub(crate) fn page_event_mask(
    masks: &LineageErasures, table: &TableRef, event: &impl EncodedEvent, memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<EventMask> {
    captured_mask(masks, table, event.header(), || {
        Ok(rtdb_catalog::readable(rtdb_catalog::erasure_units_of(table, event, memory))?.unwrap_or_default())
    })
}

#[allow(clippy::unreachable, reason = "`event_mask` opens units only for a put, with its one attachment column, or a delete. A guess here would show or lose a row.")]
pub(crate) fn stored_event_mask(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> EventMask {
    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, event.header(), |columns| {
        let cells = match &event.operation {
            StoredOperation::Put(cells) => cells,
            // No receipt is deleted with units: a record names units in a delete only for a table that posts them
            // (`rtdb_tx` `units_are_posted`). So the units of a delete are never the dependencies that `closes_any` judges.
            StoredOperation::Delete(units) => {
                return Ok(units.iter().any(|unit| masks.closes_in_memory(&UnitDigest::of(unit).0)));
            }
            StoredOperation::Erase | StoredOperation::Redacted => unreachable!("the mask opens units only for a put or a delete"),
        };
        let [column] = columns else { unreachable!("a unit mask selects one attachment column") };
        Ok(rtdb_catalog::attachment_digests(columns, cells.get(*column))
            .map_or(true, |units| closes_any(masks, table, event.header(), &units)))
    });
    mask
}

/// The masking slot for callers that only need to know whether a version has a visible value.
pub fn stored_event_slot(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> Option<Slot> {
    match stored_event_mask(masks, table, event) {
        EventMask::Retain => None,
        EventMask::Erase => Some(Slot::Erased),
        EventMask::Delete | EventMask::Redact => Some(Slot::Tombstone),
    }
}

/// Applies lineage erasure masks to a decoded event while retaining erase markers.
pub fn hides_stored_event(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> bool {
    stored_event_slot(masks, table, event).is_some()
}

/// Applies lineage erasure masks to a put header of a `table` whose rows no unit column masks, as `_unmasked` shows.
pub(crate) fn hides_put_header(masks: &LineageErasures, table: &TableRef, header: EventHeader, _unmasked: &HeaderRange<'_>) -> bool {
    debug_assert_eq!(header.op, EventOp::Put);
    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, header, |_| Ok(false));
    !matches!(mask, EventMask::Retain)
}

/// A decoded event under the lineage mask.
/// A masked assertion covers its original valid-time slice, and a masked delete keeps its removal.
pub fn masked_stored_event(masks: &LineageErasures, table: &TableRef, event: StoredEvent) -> Option<StoredEvent> {
    match stored_event_mask(masks, table, &event) {
        EventMask::Retain => Some(event),
        EventMask::Erase => None,
        EventMask::Delete => Some(StoredEvent { admission: None, operation: StoredOperation::DELETE, ..event }),
        EventMask::Redact => Some(StoredEvent { admission: None, operation: StoredOperation::Redacted, ..event }),
    }
}

/// Router sections masked by the lineage erase ledger, including entries of surviving versions.
pub fn masked_router_sections(erasures: &LineageErasures) -> std::collections::BTreeSet<[u8; 32]> {
    use rtdb_index::generation::{router_models_table, router_section_identity};

    erasures.table(&router_models_table()).into_iter().flat_map(|models| {
        models.exact().map(|(iid, _, _)| iid).chain(models.marks().map(|(iid, _)| iid))
    }).map(router_section_identity).collect()
}

/// Whether the lineage's erase ledgers hide `version` of `table`: erased with its entity, or erased exactly.
pub fn hidden(erased: &LineageErasures, table: &TableRef, version: &VersionId) -> bool {
    erased.slot(table, Iid(version.iid), Timestamp(version.system_from), version.version, version.ordinal).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_typed::model::UNITS;
    use rtdb_value::{id::Iid, ordered::StructFields, time::Interval, timestamp::Timestamp, unit_digest::UnitDigest, value::Value};
    use rtdb_typed::erase::{HELD_IMAGE, HOLD_ID, hold_unit};

    #[test]
    fn a_captured_closed_unit_masks_a_typed_put_without_a_members_exact_resolution() {
        let mut masks = LineageErasures::default();
        masks.close_units([UnitDigest::of(b"closed").0], Timestamp(40));
        let table = TableRef::new("app", "rows");
        let make = |attachments: &[&[u8]]| StoredEvent {
            admission: Some(rtdb_format::event::EventAdmission::from_encoded(b"opaque encoded evidence").unwrap()),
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
        assert_eq!(tombstone, StoredEvent { admission: None, operation: StoredOperation::Redacted, ..erased.clone() });
        let kept = StoredEvent { system_from: Timestamp(9), ..make(&[b"kept"]) };
        assert_eq!(masked_stored_event(&masks, &table, kept.clone()), Some(kept.clone()));
        assert_eq!(masked_stored_event(&masks, &TableRef::new("public", "rows"), erased.clone()).as_ref(), Some(&tombstone));

        let fields = StructFields::from([
            (UNITS.into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
            ("body".into(), Value::Binary(Vec::new()).logical_type()),
        ]);
        let rows = rtdb_format::batch::build_event_batch(&[erased.clone(), kept], Some(fields), None).unwrap();
        let rows = rtdb_format::batch::EventBatch::new(rows).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let masked_op = |index| masked_event_op(&masks, &table, rows.header(index).unwrap(), || {
            rtdb_catalog::erasure_units_of(&table, &rows.borrow_event(index)?, &memory)
        }).unwrap();
        assert_eq!(masked_op(0), Some(EventOp::Redacted));
        assert_eq!(masked_op(1), Some(EventOp::Put));
        let mut page = rows.page_events().unwrap();
        for event in &mut page {
            assert!(mask_page_for_compaction(&masks, &table, event, [1; 32], 0,
                |event| rtdb_catalog::erasure_units_of(&table, event, &memory)).unwrap());
        }
        assert_eq!(page[0].admission_bytes(), None);
        assert_eq!(page[1].admission_bytes(), Some(b"opaque encoded evidence".as_slice()));

        let version = erased.header().version();
        let mark = rtdb_fold_core::erasure::EraseMark {
            time: erased.system_from,
            version: version.transaction_version().0,
            ordinal: version.ordinal(),
        };
        let mut exact = LineageErasures::default();
        exact.erase_version(&table, erased.iid, mark, (Timestamp(40), 5));
        assert_eq!(masked_stored_event(&exact, &table, erased.clone()), Some(tombstone));
        assert_eq!(masked_event_op(&exact, &table, erased.header(), || Ok(Vec::new())).unwrap(), Some(EventOp::Redacted));
        assert_eq!(project_read_op(EventOp::Redacted, RowAccess::Hidden), EventOp::Delete);
    }

    #[test]
    fn a_masked_delete_stays_a_delete_over_its_original_slice() {
        let table = TableRef::new("app", "rows");
        let delete = StoredEvent {
            admission: Some(rtdb_format::event::EventAdmission::from_encoded(b"opaque encoded evidence").unwrap()),
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: Timestamp(10),
            commit_position: 3, valid_time: Interval::new(Timestamp(20), Timestamp(30)).unwrap(), recency: None,
            operation: StoredOperation::DELETE,
        };
        let version = delete.header().version();
        let mut masks = LineageErasures::default();
        masks.erase_version(&table, delete.iid, rtdb_fold_core::erasure::EraseMark {
            time: delete.system_from, version: version.transaction_version().0, ordinal: version.ordinal(),
        }, (Timestamp(40), 5));
        assert_eq!(masked_stored_event(&masks, &table, delete.clone()), Some(StoredEvent { admission: None, ..delete.clone() }));
        assert_eq!(masked_event_op(&masks, &table, delete.header(), || Ok(Vec::new())).unwrap(), Some(EventOp::Delete));
        assert_eq!(stored_event_slot(&masks, &table, &delete), Some(Slot::Tombstone));

        let delete = StoredEvent {
            operation: StoredOperation::Delete(rtdb_format::event::DeleteUnits::of([b"closed".as_slice(), b"open"]).unwrap()), ..delete
        };
        let payload_free = StoredEvent { admission: None, operation: StoredOperation::DELETE, ..delete.clone() };
        assert_eq!(masked_stored_event(&masks, &table, delete.clone()), Some(payload_free.clone()));
        let mut captured = LineageErasures::default();
        captured.close_units([UnitDigest::of(b"closed").0], Timestamp(40));
        let mut other = LineageErasures::default();
        other.close_units([UnitDigest::of(b"other").0], Timestamp(40));
        assert_eq!(masked_stored_event(&captured, &table, delete.clone()), Some(payload_free));
        assert_eq!(masked_stored_event(&other, &table, delete.clone()), Some(delete.clone()));

        let memory = MemoryBudget::new(1 << 20);
        let batch = rtdb_format::batch::build_event_batch(std::slice::from_ref(&delete), None, None).unwrap();
        let batch = rtdb_format::batch::EventBatch::new(batch).unwrap();
        assert_eq!(masked_event_op(&captured, &table, delete.header(), || {
            rtdb_catalog::erasure_units_of(&table, &batch.borrow_event(0)?, &memory)
        }).unwrap(), Some(EventOp::Delete));
        let mut page = batch.page_events().unwrap();
        assert!(mask_page_for_compaction(&captured, &table, &mut page[0], [1; 32], 0,
            |event| rtdb_catalog::erasure_units_of(&table, event, &memory)).unwrap());
        assert_eq!((page[0].op, page[0].delete_units(), page[0].admission_bytes()), (EventOp::Delete, None, None));
    }

    #[test]
    fn a_held_image_is_masked_by_its_stored_attachments_without_an_exact_resolution() {
        let table = TableRef::new("sys", "held");
        let old = rtdb_value::unit_digest::GenerationUnit { protection: [8; 32], generation: 1 };
        let next = rtdb_value::unit_digest::GenerationUnit { protection: [7; 32], generation: 2 };
        let image = Value::Binary(serde_json::to_vec(&serde_json::json!({"units":[b"u".to_vec(), old.to_unit(), next.to_unit()]})).unwrap());
        let hold = Value::Binary(b"standing".to_vec());
        let attachments = Value::list(vec![Value::Binary(hold_unit(b"standing")), Value::Binary(next.to_unit())]);
        let event = StoredEvent {
            admission: None,
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: Timestamp(10),
            commit_position: 3, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                (HELD_IMAGE.into(), image.clone()),
                (HOLD_ID.into(), hold.clone()),
                (UNITS.into(), attachments.clone()),
            ])),
        };
        let fields = StructFields::from([(HELD_IMAGE.into(), image.logical_type()), (HOLD_ID.into(), hold.logical_type()), (UNITS.into(), attachments.logical_type())]);
        let rows = rtdb_format::batch::build_event_batch(std::slice::from_ref(&event), Some(fields), None).unwrap();
        let rows = rtdb_format::batch::EventBatch::new(rows).unwrap();
        let borrowed = rows.borrow_event(0).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut masks = LineageErasures::default();
        masks.close_units([UnitDigest::of(b"u").0, UnitDigest::of(&old.to_unit()).0], Timestamp(40));
        let columns = unit_mask_columns(&masks, &table);
        assert_eq!(columns, [UNITS]);
        assert!(!hides_stored_event(&masks, &table, &event));
        let masked_op = |masks: &LineageErasures| masked_event_op(masks, &table, event.header(), || {
            rtdb_catalog::erasure_units_of(&table, &borrowed, &memory)
        }).unwrap();
        assert_eq!(masked_op(&masks), Some(EventOp::Put));
        for unit in [hold_unit(b"standing"), next.to_unit()] {
            let mut closed = masks.clone();
            closed.close_units([UnitDigest::of(&unit).0], Timestamp(50));
            assert!(hides_stored_event(&closed, &table, &event));
            assert_eq!(masked_op(&closed), Some(EventOp::Redacted));
        }
    }
}
