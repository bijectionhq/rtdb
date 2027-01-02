use std::sync::Arc;

use crate::header_range::HeaderRange;
use rtdb_format::event::{EncodedEvent, EventRef, PageEvent, StoredEvent, StoredOperation};
use rtdb_fold_core::{erasure::{EventMask, LineageErasures, Slot}, temporal::time_map::is_receipts_table};
use rtdb_index::projection::VersionId;
use rtdb_domain::typed_tables::unit_columns;
use {
    rtdb_storage_encoding::{id::Iid, time::{EventHeader, EventOp}, key_id::KeyId, value::Value},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_domain::scope::RowAccess,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_op;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod units_step;

/// A redaction has no label that could authorize disclosure of the assertion.
pub fn project_read_op(op: EventOp, access: RowAccess) -> EventOp {
    read_op::told(op, access == RowAccess::All)
}

pub fn project_read_event(event: &mut StoredEvent, access: RowAccess) {
    read_op::disclose(event.header().op, access == RowAccess::All, &mut event.operation, StoredOperation::DELETE);
}

/// The additional put columns required to apply the captured family mask. A receipt's are always read: a withheld answer is
/// closed from its own decision on, whatever the mask holds.
pub fn unit_mask_columns(masks: &LineageErasures, table: &TableRef) -> &'static [&'static str] {
    if event_step::needs_columns(is_receipts_table(table), masks.has_closed_units()) {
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
    let closed = match read_op::attachments(header.op, slot.is_some(), !columns.is_empty(), masks.has_closed_units()) {
        read_op::Attachments::Columns => attached_unit_closed(columns)?,
        read_op::Attachments::DeleteUnits => attached_unit_closed(&[])?,
        read_op::Attachments::Skip => false,
    };
    Ok(EventMask::of(header.op, slot, closed))
}

/// Whether `masks` close an attachment of the event at `header`: one of its units, or, for a receipt, anything its
/// decision depended on.
fn closes_any(masks: &LineageErasures, table: &TableRef, header: EventHeader, units: &[KeyId]) -> bool {
    match event_step::seen_of(is_receipts_table(table), header.version().transaction_version().0) {
        Some(recorded) => units.iter().any(|unit| masks.closes_dependency(&unit.0, recorded)),
        None => units.iter().any(|unit| masks.closes_in_memory(&unit.0)),
    }
}

/// Arrow and compact puts both lend the bytes of a complete binary list.
fn raw_units_closed<'a>(
    masks: &LineageErasures, is_receipts: bool, has_closed_units: bool, version: u64,
    mut units: impl Iterator<Item = &'a [u8]>,
) -> bool {
    match event_step::seen_of(is_receipts, version) {
        Some(recorded) => units.any(|unit| masks.closes_raw_dependency(unit, recorded)),
        None => has_closed_units && units.any(|unit| masks.closes_in_memory(&KeyId::of(unit).0)),
    }
}

/// The operation to resolve or persist, with attachments opened only when the mask needs them.
pub fn masked_event_op(
    masks: &LineageErasures, table: &TableRef, header: EventHeader,
    read_event_units: impl FnOnce() -> Result<Vec<KeyId>>,
) -> Result<Option<EventOp>> {
    Ok(read_op::operation(captured_mask(masks, table, header, read_event_units)?, header.op))
}

/// A query must report an unreadable attachment when the slot requires it.
/// The maintenance reader may instead set that row aside as damaged.
fn read_arrow_units_closed(
    masks: &LineageErasures, table: &TableRef, header: EventHeader, event: &EventRef<'_>,
    columns: &[&str], memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<bool> {
    if let Some(units) = event.delete_units() {
        return Ok(raw_units_closed(
            masks, is_receipts_table(table), masks.has_closed_units(), header.version().transaction_version().0,
            rtdb_format::event::encoded_units(units),
        ));
    }
    if let Some(closed) = try_arrow_units_closed(masks, table, header, event, columns) {
        return Ok(closed);
    }
    Ok(closes_any(masks, table, header, &rtdb_catalog::erasure_units_of(table, event, memory)?))
}

/// Reuse the event already borrowed for an Arrow projection.
pub(crate) fn masked_arrow_event_op(
    masks: &LineageErasures, table: &TableRef, header: EventHeader, event: &EventRef<'_>,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Option<EventOp>> {
    let mask = event_mask(masks, table, header, |columns| {
        read_arrow_units_closed(masks, table, header, event, columns, memory)
    })?;
    Ok(read_op::operation(mask, header.op))
}

/// Resolve the clipped header before opening any attachment of the corresponding physical row.
/// A compact binary list lends the same units as its Arrow view without constructing that view.
pub fn masked_batch_event_op(
    masks: &LineageErasures, table: &TableRef, batch: &crate::live::IndexBatch, row: usize, header: EventHeader,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Option<EventOp>> {
    use crate::live::CompactCellRef;

    let mask = event_mask(masks, table, header, |columns| {
        if batch.is_compact() && let [column] = columns {
            let Some(index) = batch.compact_col_index(column) else { return Ok(false); };
            match batch.compact_cell_at(row, index) {
                Some(CompactCellRef::Null) => return Ok(false),
                Some(CompactCellRef::BinaryList(list)) => return Ok(raw_units_closed(
                    masks, is_receipts_table(table), masks.has_closed_units(), header.version().transaction_version().0,
                    list.iter(),
                )),
                _ => {}
            }
        }
        let event = batch.view().borrow_event(row)?;
        read_arrow_units_closed(masks, table, header, &event, columns, memory)
    })?;
    Ok(read_op::operation(mask, header.op))
}

fn captured_mask(
    masks: &LineageErasures, table: &TableRef, header: EventHeader,
    read_event_units: impl FnOnce() -> Result<Vec<KeyId>>,
) -> Result<EventMask> {
    event_mask::<Anomaly>(masks, table, header, |_| Ok(closes_any(masks, table, header, &read_event_units()?)))
}

/// Applies the captured family mask before an event is copied into another stored page.
pub fn mask_page_for_compaction(
    masks: &LineageErasures, table: &TableRef, event: &mut PageEvent, data_digest: [u8; 32], page: usize,
    read_event_units: impl FnOnce(&PageEvent) -> Result<Vec<KeyId>>,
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
pub fn page_event_mask(
    masks: &LineageErasures, table: &TableRef, event: &impl EncodedEvent, memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<EventMask> {
    page_event_mask_with_table(masks, masks.table(table), table, event, memory)
}

/// Zero-allocation fast path for Arrow `ListArray<BinaryArray>` attachment cells in `page_event_mask`,
/// reusing a pre-looked-up `table_erased = masks.table(table)` across all rows of a table or batch.
pub(crate) fn page_event_mask_with_table(
    masks: &LineageErasures,
    table_erased: Option<&rtdb_fold_core::erasure::ErasedIids>,
    table: &TableRef,
    event: &impl EncodedEvent,
    memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<EventMask> {
    let header = event.header();
    let version = header.version();
    let slot = table_erased.and_then(|erased| {
        erased.slot(header.iid, header.system_from, version.transaction_version().0, version.ordinal())
    });
    let columns = unit_mask_columns(masks, table);
    let closed = match read_op::attachments(header.op, slot.is_some(), !columns.is_empty(), masks.has_closed_units()) {
        read_op::Attachments::Columns => {
            if let Some(fast) = try_arrow_units_closed(masks, table, header, event, columns) {
                fast
            } else {
                let read = rtdb_catalog::readable(rtdb_catalog::erasure_units_of(table, event, memory))?;
                closes_any(masks, table, header, &units_step::known_units(read))
            }
        }
        read_op::Attachments::DeleteUnits => {
            if let Some(units) = event.delete_units() {
                masks.has_closed_units()
                    && rtdb_format::event::encoded_units(units).any(|unit| masks.closes_in_memory(&KeyId::of(unit).0))
            } else {
                false
            }
        }
        read_op::Attachments::Skip => false,
    };
    Ok(EventMask::of(header.op, slot, closed))
}

/// Evaluates attachment-unit closure directly over Arrow `Null`, `ListArray<BinaryArray>`, empty
/// `ListArray`, or dense `UnionArray` cells without allocating `Value::List`, `Vec<KeyId>`, or
/// `MemoryReservation`. Returns `None` for non-standard Arrow layouts or null list items so callers
/// fall back to `rtdb_catalog::erasure_units_of`.
fn try_arrow_units_closed(
    masks: &LineageErasures,
    table: &TableRef,
    header: EventHeader,
    event: &impl EncodedEvent,
    columns: &[&str],
) -> Option<bool> {
    use rtdb_format::event::PutColumn;

    let &column = columns.first()?;
    let PutColumn::Stored(field, values, offset) = event.put_column(column)? else {
        return Some(false);
    };
    try_arrow_cell_units_closed(masks, table, header, field, values, offset)
}

fn try_arrow_cell_units_closed(
    masks: &LineageErasures,
    table: &TableRef,
    header: EventHeader,
    field: &arrow_schema::Field,
    values: &dyn arrow_array::Array,
    offset: usize,
) -> Option<bool> {
    use arrow_array::{Array, BinaryArray, ListArray, UnionArray};
    use arrow_schema::{DataType, UnionMode};

    if !field.metadata().is_empty() || offset >= values.len() {
        return None;
    }
    match field.data_type() {
        DataType::Null => Some(false),
        DataType::List(item_field) => {
            let list = values.as_any().downcast_ref::<ListArray>()?;
            if list.is_null(offset) {
                return Some(false);
            }
            let offsets = list.value_offsets();
            let start = usize::try_from(*offsets.get(offset)?).ok()?;
            let end = usize::try_from(*offsets.get(offset + 1)?).ok()?;
            if start == end {
                return Some(false);
            }
            if !item_field.metadata().is_empty() || !matches!(item_field.data_type(), DataType::Binary) {
                return None;
            }
            let child = list.values().as_any().downcast_ref::<BinaryArray>()?;
            if end > child.len() {
                return None;
            }
            if child.null_count() != 0 && (start..end).any(|i| child.is_null(i)) {
                return None;
            }
            Some(raw_units_closed(
                masks, is_receipts_table(table), masks.has_closed_units(), header.version().transaction_version().0,
                (start..end).map(|i| child.value(i)),
            ))
        }
        DataType::Union(legs, UnionMode::Dense) => {
            let union = values.as_any().downcast_ref::<UnionArray>()?;
            let type_id = union.type_id(offset);
            let child_offset = union.value_offset(offset);
            let (_, leg_field) = legs.iter().find(|(id, _)| *id == type_id)?;
            let leg_array = union.child(type_id).as_ref();
            try_arrow_cell_units_closed(masks, table, header, leg_field, leg_array, child_offset)
        }
        _ => None,
    }
}

/// Zero-Arrow, zero-allocation mask evaluation for a row in a `CompactPuts` batch.
/// Reads attachment unit slices directly from compact storage instead of going through
/// `EncodedEvent::put_column` / `Value::List`.
pub fn compact_event_mask(
    masks: &LineageErasures,
    table: &TableRef,
    batch: &crate::live::IndexBatch,
    row: usize,
) -> Result<EventMask> {
    compact_event_mask_with_table(masks, masks.table(table), table, batch, row)
}

/// As [`compact_event_mask`], reusing a pre-looked-up `table_erased = masks.table(table)` across
/// all rows of a table or batch to avoid repeated `BTreeMap<TableRef, ErasedIids>` lookups.
pub(crate) fn compact_event_mask_with_table(
    masks: &LineageErasures,
    table_erased: Option<&rtdb_fold_core::erasure::ErasedIids>,
    table: &TableRef,
    batch: &crate::live::IndexBatch,
    row: usize,
) -> Result<EventMask> {
    let header = batch.header(row)?;
    let unit_col = unit_mask_columns(masks, table).first().and_then(|c| batch.compact_col_index(c));
    Ok(compact_event_mask_indexed(
        masks, table_erased, is_receipts_table(table), masks.has_closed_units(), unit_col, batch, row, header,
    ))
}

/// Inner zero-allocation compact mask check with all per-table / per-batch lookups hoisted.
#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) fn compact_event_mask_indexed(
    masks: &LineageErasures,
    table_erased: Option<&rtdb_fold_core::erasure::ErasedIids>,
    is_receipts: bool,
    has_closed_units: bool,
    unit_col: Option<usize>,
    batch: &crate::live::IndexBatch,
    row: usize,
    header: EventHeader,
) -> EventMask {
    let version = header.version();
    let slot = table_erased.and_then(|erased| {
        erased.slot(header.iid, header.system_from, version.transaction_version().0, version.ordinal())
    });
    compact_event_mask_with_slot(masks, slot, is_receipts, has_closed_units, unit_col, batch, row, header)
}

/// Inner zero-allocation compact mask check when `table_erased.slot(...)` has already been probed.
#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) fn compact_event_mask_with_slot(
    masks: &LineageErasures,
    slot: Option<rtdb_fold_core::erasure::Slot>,
    is_receipts: bool,
    has_closed_units: bool,
    unit_col: Option<usize>,
    batch: &crate::live::IndexBatch,
    row: usize,
    header: EventHeader,
) -> EventMask {
    let version = header.version();
    let closed = match read_op::attachments(header.op, slot.is_some(), unit_col.is_some(), has_closed_units) {
        read_op::Attachments::Columns => {
            if let Some(col) = unit_col
                && let Some(crate::live::CompactCellRef::BinaryList(list)) = batch.compact_cell_at(row, col)
                && !list.is_empty()
            {
                raw_units_closed(masks, is_receipts, has_closed_units, version.transaction_version().0, list.iter())
            } else {
                false
            }
        }
        read_op::Attachments::DeleteUnits | read_op::Attachments::Skip => false,
    };
    EventMask::of(header.op, slot, closed)
}

/// Returns `true` when an Arrow `EventBatch` definitely holds zero attachment unit items across
/// all rows for `unit_col`, allowing whole-batch O(1) skips when `table_erased.is_none()`.
pub(crate) fn arrow_unit_column_is_empty(view: &rtdb_format::batch::EventBatch, unit_col: &str) -> bool {
    use arrow_array::{Array, ListArray, StructArray, UnionArray};
    use arrow_schema::DataType;

    let Ok(ops) = view.operations() else {
        return false;
    };
    let DataType::Union(legs, _) = ops.data_type() else {
        return false;
    };
    let Some((put_id, _)) = legs.iter().find(|(_, f)| f.name() == "put") else {
        return true;
    };
    let Some(put_struct) = ops.child(put_id).as_any().downcast_ref::<StructArray>() else {
        return false;
    };
    if put_struct.is_empty() {
        return true;
    }
    let Some(col) = put_struct.column_by_name(unit_col) else {
        return true;
    };
    fn array_is_empty_unit_list(array: &dyn Array) -> bool {
        if array.is_empty() || array.null_count() == array.len() {
            return true;
        }
        match array.data_type() {
            DataType::Null => true,
            DataType::List(_) => array
                .as_any()
                .downcast_ref::<ListArray>()
                .is_some_and(|list| list.values().is_empty()),
            DataType::Union(legs, _) => array
                .as_any()
                .downcast_ref::<UnionArray>()
                .is_some_and(|u| legs.iter().all(|(id, _)| array_is_empty_unit_list(u.child(id).as_ref()))),
            _ => false,
        }
    }
    array_is_empty_unit_list(col.as_ref())
}

#[allow(clippy::unreachable, reason = "`event_mask` opens units only for a put, with its one attachment column, or a delete. A guess here would show or lose a row.")]
pub(crate) fn stored_event_mask(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> EventMask {
    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, event.header(), |columns| {
        let cells = match &event.operation {
            StoredOperation::Put(cells) => cells,
            // No receipt is deleted with units: a record names units in a delete only for a table that posts them
            // (`rtdb_tx` `units_are_posted`). So the units of a delete are never the dependencies that `closes_any` judges.
            StoredOperation::Delete(units) => {
                return Ok(units.iter().any(|unit| masks.closes_in_memory(&KeyId::of(unit).0)));
            }
            StoredOperation::Erase | StoredOperation::Redacted => unreachable!("the mask opens units only for a put or a delete"),
        };
        let [column] = columns else { unreachable!("a unit mask selects one attachment column") };
        let read = rtdb_catalog::attachment_digests(columns, cells.get(*column))
            .map(|units| closes_any(masks, table, event.header(), &units));
        Ok(read_op::attachment_closed(read))
    });
    mask
}

/// The masking slot for callers that only need to know whether a version has a visible value.
pub fn stored_event_slot(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> Option<Slot> {
    read_op::slot(stored_event_mask(masks, table, event))
}

/// Applies lineage erasure masks to a decoded event while retaining erase markers.
pub fn hides_stored_event(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> bool {
    stored_event_slot(masks, table, event).is_some()
}

/// Applies lineage erasure masks to a put header of a `table` whose rows no unit column masks, as `_unmasked` shows.
pub(crate) fn hides_put_header(masks: &LineageErasures, table: &TableRef, header: EventHeader, _unmasked: &HeaderRange<'_>) -> bool {
    debug_assert_eq!(header.op, EventOp::Put);
    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, header, |_| Ok(false));
    read_op::slot(mask).is_some()
}

/// Applies lineage erasure masks to a put header when `table` carries no unit-mask columns.
pub(crate) fn hides_put_header_when_unmasked(masks: &LineageErasures, table: &TableRef, header: EventHeader) -> bool {
    debug_assert_eq!(header.op, EventOp::Put);
    debug_assert!(unit_mask_columns(masks, table).is_empty());
    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, header, |_| Ok(false));
    read_op::slot(mask).is_some()
}

/// A decoded event under the lineage mask.
/// A masked assertion covers its original valid-time slice, and a masked delete keeps its removal.
pub fn masked_stored_event(masks: &LineageErasures, table: &TableRef, event: StoredEvent) -> Option<StoredEvent> {
    masked_as(stored_event_mask(masks, table, &event), event)
}

/// [`masked_stored_event`] for a page of a change feed. A redacted put still names its row there, for as long as its file
/// holds the image, because a delete names none and the erase tells the same reader of the row.
pub(crate) fn masked_feed_event(masks: &LineageErasures, table: &TableRef, event: StoredEvent) -> Option<StoredEvent> {
    let mask = stored_event_mask(masks, table, &event);
    let put = match &event.operation {
        StoredOperation::Put(cells) => Some(cells),
        _ => None,
    };
    let named = read_op::redacted_put(mask, put).and_then(|cells| match cells.get("_id") {
        Some(Value::Binary(key) | Value::FixedSizeBinary(key)) => Some(Arc::from(key.as_slice())),
        _ => None,
    });
    let masked = masked_as(mask, event)?;
    Some(StoredEvent { entity_key: read_op::feed_name(named, masked.entity_key), ..masked })
}

fn masked_as(mask: EventMask, event: StoredEvent) -> Option<StoredEvent> {
    let operation = read_op::stored_operation(mask, event.operation, StoredOperation::DELETE, StoredOperation::Redacted)?;
    Some(StoredEvent { operation, ..event })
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
    use rtdb_schema::model::UNITS;
    use rtdb_storage_encoding::{id::Iid, key_id::KeyId};
    use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::{time::Interval, timestamp::Timestamp}};

    #[test]
    fn a_feed_page_keeps_the_name_of_a_put_that_the_mask_redacts() {
        let mut masks = LineageErasures::default();
        masks.close_units([KeyId::of(b"closed").0], Timestamp(40));
        let table = TableRef::new("app", "rows");
        let make = |unit: &[u8]| StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: Timestamp(10),
            commit_position: 3, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(b"row".to_vec())),
                (UNITS.into(), Value::List(vec![Value::Binary(unit.to_vec())].into())),
            ])),
        };
        let redacted = masked_feed_event(&masks, &table, make(b"closed")).unwrap();
        assert_eq!((redacted.entity_key.as_deref(), &redacted.operation), (Some(&b"row"[..]), &StoredOperation::Redacted));
        assert_eq!(masked_stored_event(&masks, &table, make(b"closed")).unwrap().entity_key, None);
        assert_eq!(masked_feed_event(&masks, &table, make(b"kept")), Some(make(b"kept")));
    }

    #[test]
    fn a_captured_closed_unit_masks_a_typed_put_without_a_members_exact_resolution() {
        let mut masks = LineageErasures::default();
        masks.close_units([KeyId::of(b"closed").0], Timestamp(40));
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
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: Timestamp(10),
            commit_position: 3, valid_time: Interval::new(Timestamp(20), Timestamp(30)).unwrap(), recency: None,
            operation: StoredOperation::DELETE,
        };
        let version = delete.header().version();
        let mut masks = LineageErasures::default();
        masks.erase_version(&table, delete.iid, rtdb_fold_core::erasure::EraseMark {
            time: delete.system_from, version: version.transaction_version().0, ordinal: version.ordinal(),
        }, (Timestamp(40), 5));
        assert_eq!(masked_stored_event(&masks, &table, delete.clone()), Some(StoredEvent { ..delete.clone() }));
        assert_eq!(masked_event_op(&masks, &table, delete.header(), || Ok(Vec::new())).unwrap(), Some(EventOp::Delete));
        assert_eq!(stored_event_slot(&masks, &table, &delete), Some(Slot::Tombstone));

        let delete = StoredEvent {
            operation: StoredOperation::Delete(rtdb_format::event::DeleteUnits::of([b"closed".as_slice(), b"open"]).unwrap()), ..delete
        };
        let payload_free = StoredEvent { operation: StoredOperation::DELETE, ..delete.clone() };
        assert_eq!(masked_stored_event(&masks, &table, delete.clone()), Some(payload_free.clone()));
        let mut captured = LineageErasures::default();
        captured.close_units([KeyId::of(b"closed").0], Timestamp(40));
        let mut other = LineageErasures::default();
        other.close_units([KeyId::of(b"other").0], Timestamp(40));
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
        assert_eq!((page[0].op, page[0].delete_units()), (EventOp::Delete, None));
    }

    #[test]
    fn compact_event_mask_detects_closed_units_without_materializing_arrow() {
        use crate::live::IndexBatch;
        use rtdb_storage_encoding::{position::TxId, time::EventPosition};

        let mut masks = LineageErasures::default();
        masks.close_units([KeyId::of(b"closed").0], Timestamp(40));
        let table = TableRef::new("app", "rows");
        let make = |ord: u64, attachments: &[&[u8]]| StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: ord }),
            origin: None,
            entity_key: None,
            iid: Iid([ord as u8; 16]),
            system_from: Timestamp(10),
            commit_position: 0,
            valid_time: Interval::ALL,
            recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![ord as u8])),
                (UNITS.into(), Value::List(attachments.iter().map(|u| Value::Binary(u.to_vec())).collect::<Vec<_>>().into())),
            ])),
        };
        let events = [make(0, &[b"kept", b"closed"]), make(1, &[b"kept"])];
        let memory = MemoryBudget::new(1 << 20);
        let declared = StructFields::new();
        let template = IndexBatch::copy_events(&events, &declared, &memory).unwrap();
        let compact = IndexBatch::copy_events_with_hint(&events, &declared, Some(&template), &memory).unwrap();
        assert!(compact.is_compact());
        assert_eq!(compact_event_mask(&masks, &table, &compact, 0).unwrap(), EventMask::Redact);
        assert_eq!(compact_event_mask(&masks, &table, &compact, 1).unwrap(), EventMask::Retain);
        assert!(compact.resident_view().is_none(), "compact_event_mask must not materialize Arrow");
    }

    #[test]
    fn arrow_page_event_mask_fast_path_matches_catalog_across_units_and_receipts() {
        use rtdb_fold_core::erasure::dependency;
        use rtdb_fold_core::temporal::time_map::receipts_table;
        use rtdb_storage_encoding::{position::TxId, time::EventPosition};

        let memory = MemoryBudget::new(1 << 20);
        let mut masks = LineageErasures::default();
        masks.close_units([KeyId::of(b"closed").0], Timestamp(40));

        // Plain table Arrow batch with closed, open, empty, and null `_units`.
        let table = TableRef::new("app", "rows");
        let make = |ord: u64, units: Value| StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: ord }),
            origin: None, entity_key: None, iid: Iid([ord as u8; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![ord as u8])),
                (UNITS.into(), units),
            ])),
        };
        let list = |items: &[&[u8]]| Value::List(items.iter().map(|u| Value::Binary(u.to_vec())).collect::<Vec<_>>().into());
        let events = [
            make(0, list(&[b"open", b"closed"])),
            make(1, list(&[b"open"])),
            make(2, list(&[])),
            make(3, Value::Null),
        ];
        let row_fields = rtdb_storage_encoding::ordered::StructFields::from([
            ("_id".into(), rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary)),
            (UNITS.into(), rtdb_storage_encoding::logical::LogicalType::List {
                kind: rtdb_storage_encoding::logical::ListKind::List,
                element: Box::new(rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary)),
            }.maybe()),
        ]);
        let batch = rtdb_format::batch::EventBatch::new(rtdb_format::batch::build_event_batch(&events, Some(row_fields), None).unwrap()).unwrap();
        let tight = MemoryBudget::new(1);
        let expected = [EventMask::Redact, EventMask::Retain, EventMask::Retain, EventMask::Retain];
        for (row, exp) in expected.into_iter().enumerate() {
            let ev = batch.borrow_event(row).unwrap();
            assert_eq!(page_event_mask(&masks, &table, &ev, &memory).unwrap(), exp);
            assert_eq!(masked_arrow_event_op(&masks, &table, ev.header(), &ev, &tight).unwrap(), read_op::operation(exp, EventOp::Put));
        }

        for invalid in [Value::Binary(b"closed".to_vec()), Value::list(vec![Value::Binary(b"closed".to_vec()), Value::Null])] {
            let fields = StructFields::from([
                ("_id".into(), Value::Binary(Vec::new()).logical_type()),
                (UNITS.into(), invalid.logical_type()),
            ]);
            let rows = rtdb_format::batch::build_event_batch(&[make(5, invalid)], Some(fields), None).unwrap();
            let damaged = rtdb_format::batch::EventBatch::new(rows).unwrap();
            let ev = damaged.borrow_event(0).unwrap();
            assert_eq!(masked_arrow_event_op(&masks, &table, ev.header(), &ev, &memory).unwrap_err().code,
                rtdb_catalog::errors::INVALID_ROW);
        }

        // Receipts table Arrow batch with withheld, lineage, and unit dependencies.
        let receipts = receipts_table();
        let make_receipt = |ord: u64, deps: &[Vec<u8>]| StoredEvent {
            position: Some(EventPosition { transaction: TxId(5), ordinal: ord }),
            origin: None, entity_key: None, iid: Iid([ord as u8; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("key".into(), Value::Binary(vec![ord as u8])),
                (UNITS.into(), Value::List(deps.iter().cloned().map(Value::Binary).collect::<Vec<_>>().into())),
            ])),
        };
        let rec_events = [
            make_receipt(0, &[dependency::withheld()]),
            make_receipt(1, &[b"open".to_vec()]),
            make_receipt(2, &[b"closed".to_vec()]),
        ];
        let rec_fields = rtdb_storage_encoding::ordered::StructFields::from([
            ("key".into(), rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary)),
            (UNITS.into(), rtdb_storage_encoding::logical::LogicalType::List {
                kind: rtdb_storage_encoding::logical::ListKind::List,
                element: Box::new(rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary)),
            }),
        ]);
        let rec_batch = rtdb_format::batch::EventBatch::new(rtdb_format::batch::build_event_batch(&rec_events, Some(rec_fields), None).unwrap()).unwrap();
        for (row, exp) in [EventMask::Redact, EventMask::Retain, EventMask::Redact].into_iter().enumerate() {
            let ev = rec_batch.borrow_event(row).unwrap();
            assert_eq!(page_event_mask(&masks, &receipts, &ev, &memory).unwrap(), exp);
            assert_eq!(masked_arrow_event_op(&masks, &receipts, ev.header(), &ev, &tight).unwrap(),
                read_op::operation(exp, EventOp::Put));
        }
        let withheld = rec_batch.borrow_event(0).unwrap();
        assert_eq!(masked_arrow_event_op(
            &LineageErasures::default(), &receipts, withheld.header(), &withheld, &tight,
        ).unwrap(), Some(EventOp::Redacted));

        // Empty list (`List<Nothing>`) and all-null `_units` hit the zero-alloc fast path directly.
        let empty_fields = rtdb_storage_encoding::ordered::StructFields::from([
            ("_id".into(), rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary)),
            (UNITS.into(), rtdb_storage_encoding::logical::LogicalType::List {
                kind: rtdb_storage_encoding::logical::ListKind::List,
                element: Box::new(rtdb_storage_encoding::logical::LogicalType::Nothing),
            }),
        ]);
        let empty_events = [make(0, list(&[]))];
        let empty_batch = rtdb_format::batch::EventBatch::new(rtdb_format::batch::build_event_batch(&empty_events, Some(empty_fields), None).unwrap()).unwrap();
        let empty_ev = empty_batch.borrow_event(0).unwrap();
        assert_eq!(try_arrow_units_closed(&masks, &table, empty_ev.header(), &empty_ev, &[UNITS]), Some(false));
        assert_eq!(page_event_mask(&masks, &table, &empty_ev, &memory).unwrap(), EventMask::Retain);
    }

}
