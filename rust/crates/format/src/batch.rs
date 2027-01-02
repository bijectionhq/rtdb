//! Arrow event batch construction, projection, copy, spill, and compaction layouts.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell_rules;
mod columns;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod damaged_cell;
pub(crate) use crate::event_columns;
mod layout;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod legs;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod page_rules;
mod selected;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slab_step;

use std::sync::{Arc, OnceLock};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array, ListArray, NullArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, UInt32Array, UnionArray,
    builder::{BinaryBuilder, FixedSizeBinaryBuilder},
    cast::AsArray,
};
use arrow_buffer::{BooleanBuffer, Buffer, MutableBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit as ArrowTimeUnit, UnionFields, UnionMode};
use rtdb_budget::{credit::Credit, memory::{MemoryBudget, MemoryReservation}};
use rtdb_columnar::{
    FundedAllocation, FundedBatch, FundedColumn, FundedColumnBuilder,
    FundedFixedSizeBinaryBuilder, IidView, build_array_refs, build_funded_column_refs, build_iids,
    build_struct_array, build_struct_array_owned, copy_array_refs, copy_funded_column_refs, iid_data_type,
    to_field,
};
use rtdb_storage_encoding::{id::Iid, time::{EventHeader, EventOp, EventOrigin, EventPosition}};
use {rtdb_value::{
    error::{Anomaly, Result},
    time::Interval,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    logical::{LogicalType, RunEndWidth, ScalarType},
    ordered::StructFields,
    value::Value,
}};

use batch_step::{FundedPositions, PositionLayoutAction, PositionLayoutTag, PutEncodeMode};
use layout::EventLayout;
use slab_step::{PAYLOAD_LIMIT, Slots};
pub(crate) use crate::event_columns::column_named;
use legs::{Leg, LegCounts, Legs, Unplaced};

use rtdb_ipc::funded::sole_grant;
use crate::event::{
    DELETE_UNITS_FIELD, DeleteUnits, EVENT_ORIGIN_FIELD, EVENT_POSITION_FIELD, RETRY_HORIZON_FIELD, EncodedEvent, EventPage, EventPositionLayout, EventRef, PageEvent,
    PutColumn, PutFieldTypes, PutRef, PutText, StoredEvent, StoredOperation, commit_position_field, delete_units_field, entity_key_field,
    event_origin_field, event_position_field, event_size, invalid, retry_horizon_field,
};

/// Whether selected puts can be copied directly under a compatible persisted layout.
pub fn can_copy_put_cell(field: &Field, array: &dyn Array, row: usize) -> bool {
    columns::valid_cell(field, array, row, true)
}

pub struct PutTextColumn<'a> {
    batch: &'a EventBatch,
    position: Option<usize>,
    strings: Option<&'a StringArray>,
    logical: std::cell::OnceCell<&'a LogicalType>,
}

impl<'a> PutTextColumn<'a> {
    pub fn read(&self, row: usize) -> Result<(EventRef<'a>, PutText<'a>)> {
        let event = self.batch.borrow_event(row)?;
        let text = self.cell(&event)?;
        Ok((event, text))
    }

    fn cell(&self, event: &EventRef<'a>) -> Result<PutText<'a>> {
        let (Some(put), Some(position)) = (event.put, self.position) else { return Ok(PutText::Missing); };
        let logical = match self.logical.get() {
            Some(logical) => *logical,
            None => {
                let first = put.field_type(position)?;
                self.logical.get_or_init(|| first)
            }
        };
        let scalar = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        if let Some(strings) = self.strings && *scalar == LogicalType::Scalar(ScalarType::Utf8) {
            return Ok(if strings.is_null(put.offset) { PutText::Missing } else {
                PutText::Utf8(strings.value(put.offset))
            });
        }
        let (field, array) = put.column_at(position)?;
        rtdb_columnar::text_cell(logical, field, array.as_ref(), put.offset)
    }
}

#[derive(Clone, Debug)]
pub struct EventBatch {
    batch: RecordBatch,
    layout: EventLayout,
    /// The put leg's logical type, derived from its field on the first put read.
    put_type: std::sync::Arc<std::sync::OnceLock<LogicalType>>,
    /// Cached put struct field map, shared across pages with the same schema.
    put_struct_types: std::sync::Arc<std::sync::OnceLock<Arc<StructFields<LogicalType>>>>,
    /// Ordered field logical types for the put leg, derived once from `put_type`.
    put_field_types: std::sync::Arc<std::sync::OnceLock<Arc<[LogicalType]>>>,
    /// Cached shared `EventPage` handle for this batch's `prepare_page_events` callers.
    event_page: std::sync::OnceLock<Arc<EventPage>>,
}

/// Pre-bound Arrow header column views for zero-allocation row-header and IID reads.
pub struct EventHeaderReader<'a> {
    batch: &'a EventBatch,
    operations: &'a UnionArray,
    valid_from: &'a ScalarBuffer<i64>,
    valid_to: &'a ScalarBuffer<i64>,
    system_from: &'a ScalarBuffer<i64>,
    event_positions: Option<&'a FixedSizeBinaryArray>,
    commits: Option<&'a UInt32Array>,
    iids: IidView<'a>,
}

impl EventHeaderReader<'_> {
    #[inline]
    pub fn len(&self) -> usize { self.batch.len() }
    #[inline]
    pub fn is_empty(&self) -> bool { self.batch.is_empty() }

    #[inline]
    pub fn iid(&self, row: usize) -> Result<Iid> {
        if !batch_step::row_in_bounds(row, self.batch.len()) { return Err(invalid("Event row exceeds batch length")); }
        self.iids.get(row)
    }

    #[inline]
    pub fn iid_u128(&self, row: usize) -> Result<u128> {
        self.iid(row).map(|iid| u128::from_be_bytes(iid.0))
    }

    #[inline]
    pub fn plain_iids(&self) -> Option<&[[u8; 16]]> {
        self.iids.plain_keys()
    }

    #[inline]
    pub fn operations(&self) -> &UnionArray { self.operations }

    #[inline]
    pub fn system_from_values(&self) -> &[i64] { self.system_from.as_ref() }

    #[inline]
    pub fn valid_from_values(&self) -> &[i64] { self.valid_from.as_ref() }

    #[inline]
    pub fn valid_to_values(&self) -> &[i64] { self.valid_to.as_ref() }

    #[inline]
    pub fn has_event_positions(&self) -> bool { self.event_positions.is_some() }

    #[inline]
    pub fn has_commits(&self) -> bool { self.commits.is_some() }

    pub fn get(&self, row: usize) -> Result<EventHeader> {
        if !batch_step::row_in_bounds(row, self.batch.len()) { return Err(invalid("Event row exceeds batch length")); }
        let id = self.operations.type_id(row);
        let op = (id >= 0 && id < self.batch.layout.leg_count)
            .then(|| legs::leg(id, self.batch.layout.has_put))
            .flatten()
            .map(leg_op)
            .ok_or_else(|| invalid("Event operation type ID has no leg"))?;
        let valid_time = Interval::new(timestamp_at(self.valid_from, row)?, timestamp_at(self.valid_to, row)?)?;
        let position = EventBatch::decode_position(self.event_positions, row)?;
        if op == EventOp::Redacted {
            EventBatch::require_redacted_position(op, self.batch.origin(row)?, position, valid_time)?;
        }
        Ok(EventHeader {
            position,
            commit_position: self.commits.map_or(0, |positions| positions.value(row)),
            iid: self.iids.get(row)?,
            system_from: timestamp_at(self.system_from, row)?,
            valid_time,
            op,
        })
    }
}

fn leg_op(leg: Leg) -> EventOp {
    match leg {
        Leg::Delete => EventOp::Delete,
        Leg::Erase => EventOp::Erase,
        Leg::Put => EventOp::Put,
        Leg::Redacted => EventOp::Redacted,
    }
}

fn op_leg(op: EventOp) -> Leg {
    match op {
        EventOp::Delete => Leg::Delete,
        EventOp::Erase => Leg::Erase,
        EventOp::Put => Leg::Put,
        EventOp::Redacted => Leg::Redacted,
    }
}

pub(crate) fn event_arrow_error(error: arrow_schema::ArrowError) -> Anomaly {
    invalid(error)
}

fn find_field(schema: &Schema, name: &str) -> Option<usize> {
    schema.fields().iter().position(|field| field.name() == name)
}

/// The optional columns that stand behind an event's own, in the order that every page stores them.
const OPTIONAL_COLUMNS: [&str; 4] =
    [EVENT_ORIGIN_FIELD, EVENT_POSITION_FIELD, DELETE_UNITS_FIELD, RETRY_HORIZON_FIELD];

/// Where the optional column `name` goes: before the first one behind it that the page has.
fn optional_column_place(schema: &Schema, name: &str) -> usize {
    let behind: Vec<_> = OPTIONAL_COLUMNS.iter().skip_while(|column| **column != name).skip(1)
        .map(|later| find_field(schema, later)).collect();
    page_rules::place_before(&behind, schema.fields().len())
}

impl EventBatch {
    pub fn new(batch: RecordBatch) -> Result<Self> {
        let layout = EventLayout::of(batch.schema_ref())?;
        Self::admit(batch, layout, Arc::default(), Arc::default(), Arc::default())
    }

    /// Checks the values of a page whose schema has `layout`.
    fn admit(
        batch: RecordBatch,
        layout: EventLayout,
        put_type: Arc<std::sync::OnceLock<LogicalType>>,
        put_struct_types: Arc<std::sync::OnceLock<Arc<StructFields<LogicalType>>>>,
        put_field_types: Arc<std::sync::OnceLock<Arc<[LogicalType]>>>,
    ) -> Result<Self> {
        let schema = batch.schema();
        IidView::new(batch.column(layout.iid).as_ref())?;
        Self::validate_mixed_positions(&batch, &schema, layout)?;
        Self::validate_filled_columns(&batch, &schema, layout)?;
        let view = Self { batch, layout, put_type, put_struct_types, put_field_types, event_page: OnceLock::new() };
        view.validate_delete_units()?;
        Ok(view)
    }

    fn validate_mixed_positions(batch: &RecordBatch, schema: &Schema, layout: EventLayout) -> Result<()> {
        let origins = layout.origins;
        if let Some(index) = layout.event_positions {
            let positions = batch.column(index);
            if positions.null_count() != 0
                && (!schema.field(index).is_nullable() || origins.is_none_or(|origin| {
                    let origins = batch.column(origin);
                    (0..batch.num_rows()).any(|row| !page_rules::is_identified(positions.is_valid(row), origins.is_valid(row)))
                }))
            {
                return Err(invalid("A missing event position in a mixed page requires an event origin"));
            }
        }
        Ok(())
    }

    fn validate_filled_columns(batch: &RecordBatch, schema: &Schema, layout: EventLayout) -> Result<()> {
        let filled = [Some(layout.system_from), Some(layout.valid_from), Some(layout.valid_to), layout.recency,
            layout.entity_keys, layout.commit_positions];
        for index in filled.into_iter().flatten() {
            if batch.column(index).null_count() != 0 {
                return Err(invalid(format!("{} must not contain nulls", schema.field(index).name())));
            }
        }
        Ok(())
    }


    fn validate_delete_units(&self) -> Result<()> {
        if let Some(units) = self.units() {
            for (row, units) in units.iter().enumerate() {
                if let Some(units) = units {
                    if !page_rules::may_name_units(op_leg(self.header(row)?.op)) {
                        return Err(invalid("Only a delete carries delete units"));
                    }
                    DeleteUnits::from_encoded(units)?;
                }
            }
        }
        Ok(())
    }

    /// A page of `batch`, which takes the layout of this one where both have the same `SchemaRef`.
    pub fn with_same_schema(&self, batch: RecordBatch) -> Result<Self> {
        if !Arc::ptr_eq(self.batch.schema_ref(), batch.schema_ref()) { return Self::new(batch); }
        Self::admit(
            batch, self.layout, Arc::clone(&self.put_type),
            Arc::clone(&self.put_struct_types), Arc::clone(&self.put_field_types),
        )
    }

    /// Returns cached put struct and field logical types when previously derived for this schema.
    pub fn cached_put_types(&self) -> Option<(Arc<StructFields<LogicalType>>, Arc<[LogicalType]>)> {
        Some((Arc::clone(self.put_struct_types.get()?), Arc::clone(self.put_field_types.get()?)))
    }

    /// Seeds cached put logical types when the caller already derived them from this batch's schema.
    pub fn seed_put_types(
        &self,
        put_types: &StructFields<LogicalType>,
        put_field_types: &Arc<[LogicalType]>,
    ) {
        let _ = self.put_field_types.set(Arc::clone(put_field_types));
        if !batch_step::needs_put_seed(self.layout.has_put, self.put_type.get().is_some()) {
            return;
        }
        let op_field = self.batch.schema_ref().field(self.layout.op);
        let DataType::Union(fields, _) = op_field.data_type() else { return };
        let Some((_, put_field)) = fields.iter().find(|(_, field)| field.name() == "put") else { return };
        let DataType::Struct(children) = put_field.data_type() else { return };
        if !batch_step::put_seed_widths_match(children.len(), put_types.len(), put_field_types.len()) {
            return;
        }
        let base = LogicalType::Struct(put_types.clone());
        let logical = if put_field.is_nullable() { base.maybe() } else { base };
        let _ = self.put_type.set(logical);
    }

    /// As [`Self::seed_put_types`], also sharing the caller's `Arc<StructFields<LogicalType>>` map across schema-compatible pages.
    pub fn seed_put_types_shared(
        &self,
        put_types: &Arc<StructFields<LogicalType>>,
        put_field_types: &Arc<[LogicalType]>,
    ) {
        let _ = self.put_struct_types.set(Arc::clone(put_types));
        self.seed_put_types(put_types, put_field_types);
    }

    pub fn arrow(&self) -> &RecordBatch { &self.batch }

    /// Summarizes one page using authenticated history positions supplied by its caller.
    pub fn summary(
        &self,
        mut position_of: impl FnMut(EventHeader) -> Option<rtdb_storage_encoding::coord::Version>,
    ) -> Result<Option<crate::trie::Summary>> {
        let union = self.operations()?;
        let DataType::Union(fields, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let ops = Self::build_op_lookup(fields, self.layout.has_put);
        let iids = IidView::new(self.batch.column(self.layout.iid).as_ref())?;
        let (system_from, valid_from, valid_to) = (
            self.timestamp_values(self.layout.system_from)?,
            self.timestamp_values(self.layout.valid_from)?,
            self.timestamp_values(self.layout.valid_to)?,
        );
        let recency = self.layout.recency.map(|index| self.timestamp_values(index)).transpose()?;
        let positions = self.positions();
        let origins = self.origins()?;
        let event_positions = self.fixed_column(self.layout.event_positions, "Event position array type changed")?;
        crate::trie::try_summarize((0..self.len()).map(|row| {
            let op = lookup_event_op(&ops, union.type_id(row))?;
            let origin = Self::decode_origin(origins, row)?;
            let valid_time = Interval::new(timestamp_at(valid_from, row)?, timestamp_at(valid_to, row)?)?;
            let iid = iids.get(row)?;
            let position = Self::decode_position(event_positions, row)?;
            Self::require_redacted_position(op, origin, position, valid_time)?;
            let system_from = timestamp_at(system_from, row)?;
            let header = EventHeader {
                position,
                commit_position: positions.map_or(0, |positions| positions.value(row)),
                iid,
                system_from,
                valid_time,
                op,
            };
            Ok(crate::trie::PieceHeader {
                iid,
                valid_time,
                system_from,
                recency: recency.map(|times| timestamp_at(times, row)).transpose()?,
                position: position_of(header),
                op,
            })
        }))
    }

    /// The page's events read in place, each reading its document's cells only as an event batch encodes them.
    pub fn page_events(&self) -> Result<Vec<PageEvent>> {
        let mut events = Vec::with_capacity(self.len());
        self.extend_page_events(&mut events)?;
        Ok(events)
    }

    /// Appends event positions in page order and leaves earlier positions intact if decoding fails.
    pub fn extend_page_events(&self, events: &mut Vec<PageEvent>) -> Result<()> {
        let event_at = self.prepare_page_events()?;
        let start = events.len();
        let result = (0..self.len()).try_for_each(|row| {
            events.push(event_at(row)?);
            Ok(())
        });
        if result.is_err() { events.truncate(start); }
        result
    }

    fn prepare_put_page_info(&self, union: &UnionArray, fields: &UnionFields) -> Result<Option<(StructArray, Arc<[LogicalType]>)>> {
        let Some((id, leg)) = fields.iter().find(|(_, leg)| leg.name() == "put") else { return Ok(None); };
        let array = union.child(id).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Put operations must contain document structs"))?.clone();
        if let Some(types) = self.put_field_types.get() {
            return Ok(Some((array, Arc::clone(types))));
        }
        let LogicalType::Struct(types) = self.put_layout(leg)? else {
            return Err(invalid("A put operation must contain a document struct"));
        };
        let ordered: Arc<[LogicalType]> = types.values().cloned().collect::<Vec<_>>().into();
        let cached = self.put_field_types.get_or_init(|| ordered);
        Ok(Some((array, Arc::clone(cached))))
    }

    fn build_op_lookup(fields: &UnionFields, has_put: bool) -> [Option<EventOp>; 128] {
        let mut ops = [None; 128];
        for (id, _) in fields.iter() {
            if let Some(slot) = usize::try_from(id).ok().and_then(|at| ops.get_mut(at)) {
                *slot = legs::leg(id, has_put).map(leg_op);
            }
        }
        ops
    }

    fn timestamp_values(&self, index: usize) -> Result<&ScalarBuffer<i64>> {
        self.batch.column(index).as_any().downcast_ref::<TimestampMicrosecondArray>()
            .map(TimestampMicrosecondArray::values)
            .ok_or_else(|| invalid("Event timestamp array type changed"))
    }

    fn fixed_column(&self, index: Option<usize>, message: &'static str) -> Result<Option<&FixedSizeBinaryArray>> {
        index.map(|index| self.batch.column(index).as_any().downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| invalid(message))).transpose()
    }

    /// Binds a page once so callers can validate or project rows without retaining descriptors.
    pub fn prepare_page_events(&self) -> Result<impl Fn(usize) -> Result<PageEvent> + '_> {
        let union = self.operations()?;
        let DataType::Union(fields, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let page = match self.event_page.get() {
            Some(page) => Arc::clone(page),
            None => {
                let put = self.prepare_put_page_info(union, fields)?;
                let built = Arc::new(EventPage { put, keys: self.keys().cloned(), units: self.units().cloned() });
                Arc::clone(self.event_page.get_or_init(|| built))
            }
        };
        let ops = Self::build_op_lookup(fields, self.layout.has_put);
        let iids = IidView::new(self.batch.column(self.layout.iid).as_ref())?;
        let (system_from, valid_from, valid_to) = (
            self.timestamp_values(self.layout.system_from)?,
            self.timestamp_values(self.layout.valid_from)?,
            self.timestamp_values(self.layout.valid_to)?,
        );
        let recency = self.layout.recency.map(|index| self.timestamp_values(index)).transpose()?;
        let positions = self.positions();
        let origins = self.origins()?;
        let event_positions = self.fixed_column(self.layout.event_positions, "Event position array type changed")?;
        let retry_horizons = self.retry_horizons();
        Ok(move |row| {
            if !batch_step::row_in_bounds(row, self.len()) { return Err(invalid("Event row exceeds batch length")); }
            let op = lookup_event_op(&ops, union.type_id(row))?;
            let origin = Self::decode_origin(origins, row)?;
            let valid_time = Interval::new(timestamp_at(valid_from, row)?, timestamp_at(valid_to, row)?)?;
            let iid = iids.get(row)?;
            let position = Self::decode_position(event_positions, row)?;
            Self::require_redacted_position(op, origin, position, valid_time)?;
            let retry_horizon = retry_horizons.filter(|horizons| horizons.is_valid(row)).map(|horizons| Timestamp(horizons.value(row)));
            Ok(PageEvent { page: Arc::clone(&page), offset: union.value_offset(row), row, iid, system_from: timestamp_at(system_from, row)?,
                position,
                commit_position: positions.map_or(0, |positions| positions.value(row)),
                valid_time, op, recency: recency.map(|times| timestamp_at(times, row)).transpose()?, origin, retry_horizon,
                retains_admission: op != EventOp::Redacted, keyed_only: false, bytes: std::sync::OnceLock::new() })
        })
    }
    /// The dense union of each row's operation, whose put leg holds its document.
    pub fn operations(&self) -> Result<&UnionArray> {
        self.batch.column(self.layout.op).as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Event operation array type changed"))
    }

    pub fn put_document(&self) -> Result<Option<&StructArray>> {
        let union = self.operations()?;
        let DataType::Union(legs, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        legs.iter().find(|(_, leg)| leg.name() == "put").map(|(id, _)| {
            union.child(id).as_any().downcast_ref::<StructArray>().ok_or_else(|| invalid("Put operations must contain document structs"))
        }).transpose()
    }

    pub fn put_cell_is_present(&self, row: usize, name: &str) -> Result<bool> {
        let union = self.operations()?;
        if row >= union.len() { return Err(invalid("Event row is out of bounds")); }
        let DataType::Union(legs, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let leg = union.type_id(row);
        if !legs.iter().any(|(id, field)| batch_step::selected_put_leg(id, leg, field.name() == "put")) { return Ok(false); }
        let put = union.child(leg).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Put operations must contain document structs"))?;
        let Some((field, array)) = put.fields().iter().zip(put.columns()).find(|(field, _)| field.name() == name) else { return Ok(false); };
        let offset = union.value_offset(row);
        let cell = rtdb_columnar::ArrowCell { field, array: array.as_ref(), row: offset };
        cell.is_null().map(|null| !null)
    }

    /// Borrows the raw binary bytes of a winning put row's column, or `None` if absent, null, or not binary.
    pub fn put_binary_cell(&self, row: usize, name: &str) -> Result<Option<&[u8]>> {
        let Some((field, array, offset)) = self.put_field_cell(row, name)? else { return Ok(None); };
        let cell = rtdb_columnar::ArrowCell { field, array: array.as_ref(), row: offset }.physical()?;
        Ok(binary_cell_bytes(cell.array, cell.row))
    }

    /// Borrows the put document [`StructArray`] and row offset for `row`, or `None` if `row` is not a put.
    pub fn put_struct_row(&self, row: usize) -> Result<Option<(&StructArray, usize)>> {
        let union = self.operations()?;
        if !batch_step::row_in_bounds(row, union.len()) { return Err(invalid("Event row is out of bounds")); }
        let DataType::Union(legs, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let leg = union.type_id(row);
        if !legs.iter().any(|(id, field)| batch_step::selected_put_leg(id, leg, field.name() == "put")) { return Ok(None); }
        let put = union.child(leg).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Put operations must contain document structs"))?;
        let offset = union.value_offset(row);
        if !put.is_valid(offset) { return Err(invalid("A put operation must contain a document struct")); }
        Ok(Some((put, offset)))
    }

    /// Reads a single named cell from a put row using precomputed physical put field types.
    pub fn read_put_cell_with_types(&self, row: usize, name: &str, put_types: &[LogicalType]) -> Result<Option<Value>> {
        let union = self.operations()?;
        if !batch_step::row_in_bounds(row, union.len()) { return Err(invalid("Event row is out of bounds")); }
        let DataType::Union(legs, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let leg = union.type_id(row);
        if !legs.iter().any(|(id, field)| batch_step::selected_put_leg(id, leg, field.name() == "put")) { return Ok(None); }
        let put = union.child(leg).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Put operations must contain document structs"))?;
        let Some((position, field)) = put.fields().iter().enumerate().find(|(_, field)| field.name() == name) else {
            return Ok(None);
        };
        let ty = put_types.get(position).ok_or_else(|| invalid("Put field type index out of bounds"))?;
        let array = put.columns().get(position).ok_or_else(|| invalid("Put column index out of bounds"))?;
        let offset = union.value_offset(row);
        if !put.is_valid(offset) { return Err(invalid("A put operation must contain a document struct")); }
        Ok(Some(rtdb_columnar::read_value_as(ty, field.as_ref(), array.as_ref(), offset)?))
    }

    fn put_field_cell(&self, row: usize, name: &str) -> Result<Option<(&Field, &ArrayRef, usize)>> {
        let union = self.operations()?;
        if !batch_step::row_in_bounds(row, union.len()) { return Err(invalid("Event row is out of bounds")); }
        let DataType::Union(legs, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let leg = union.type_id(row);
        if !legs.iter().any(|(id, field)| batch_step::selected_put_leg(id, leg, field.name() == "put")) { return Ok(None); }
        let put = union.child(leg).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Put operations must contain document structs"))?;
        let Some((field, array)) = put.fields().iter().zip(put.columns()).find(|(field, _)| field.name() == name) else { return Ok(None); };
        Ok(Some((field.as_ref(), array, union.value_offset(row))))
    }

    pub fn len(&self) -> usize { self.batch.num_rows() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// Whether the event still stores protected evidence: the units of a delete.
    pub fn holds_evidence(&self, row: usize) -> bool { self.units_at(row).is_some() }

    pub fn has_entity_keys(&self) -> bool { self.layout.entity_keys.is_some() }
    pub fn has_redacted_leg(&self) -> bool {
        matches!(self.batch.schema_ref().field(self.layout.op).data_type(),
            DataType::Union(legs, _) if legs.iter().any(|(_, leg)| leg.name() == "redacted"))
    }
    pub fn has_commit_positions(&self) -> bool { self.layout.commit_positions.is_some() }
    pub fn has_origin_column(&self) -> bool { self.layout.origins.is_some() }
    pub fn has_position_column(&self) -> bool { self.layout.event_positions.is_some() }
    pub fn has_delete_units(&self) -> bool { self.layout.units.is_some() }

    pub fn origin(&self, row: usize) -> Result<Option<EventOrigin>> {
        if row >= self.len() { return Err(invalid("Event row exceeds batch length")); }
        Self::decode_origin(self.origins()?, row)
    }

    pub(crate) fn origins(&self) -> Result<Option<&FixedSizeBinaryArray>> {
        self.layout.origins.map(|index| self.batch.column(index).as_any().downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| invalid("Event origin array type changed"))).transpose()
    }

    fn decode_position(column: Option<&FixedSizeBinaryArray>, row: usize) -> Result<Option<EventPosition>> {
        column.filter(|positions| positions.is_valid(row)).map(|positions| {
            positions.value(row).try_into().map(EventPosition::from_bytes).map_err(invalid)
        }).transpose()
    }

    fn decode_origin(column: Option<&FixedSizeBinaryArray>, row: usize) -> Result<Option<EventOrigin>> {
        column.filter(|origins| origins.is_valid(row))
            .map(|origins| origins.value(row).try_into().map(EventOrigin).map_err(invalid)).transpose()
    }

    fn keys(&self) -> Option<&BinaryArray> {
        self.layout.entity_keys.and_then(|index| self.batch.column(index).as_any().downcast_ref::<BinaryArray>())
    }

    fn positions(&self) -> Option<&UInt32Array> {
        self.layout.commit_positions.and_then(|index| self.batch.column(index).as_any().downcast_ref::<UInt32Array>())
    }



    fn units(&self) -> Option<&BinaryArray> {
        self.layout.units.and_then(|index| self.batch.column(index).as_any().downcast_ref::<BinaryArray>())
    }

    fn units_at(&self, row: usize) -> Option<&[u8]> {
        self.units().filter(|units| units.is_valid(row)).map(|units| units.value(row))
    }

    fn retry_horizons(&self) -> Option<&Int64Array> {
        self.layout.retry_horizons.and_then(|index| self.batch.column(index).as_any().downcast_ref::<Int64Array>())
    }

    pub fn retry_horizon(&self, row: usize) -> Option<Timestamp> {
        self.retry_horizons().filter(|horizons| horizons.is_valid(row)).map(|horizons| Timestamp(horizons.value(row)))
    }

    pub fn entity_key(&self, row: usize) -> Result<Option<&[u8]>> {
        if row >= self.len() { return Err(invalid("Event row exceeds batch length")); }
        Ok(self.keys().map(|keys| keys.value(row)))
    }

    pub fn iids(&self) -> Result<IidView<'_>> {
        IidView::new(self.batch.column(self.layout.iid).as_ref())
    }

    pub fn iid(&self, row: usize) -> Result<Iid> {
        self.iids()?.get(row)
    }

    pub fn header(&self, row: usize) -> Result<EventHeader> {
        self.header_reader()?.get(row)
    }

    /// Bind the typed header columns once per page. Reading headers never touches the put document.
    pub fn header_reader(&self) -> Result<EventHeaderReader<'_>> {
        Ok(EventHeaderReader {
            batch: self,
            operations: self.operations()?,
            valid_from: self.timestamp_values(self.layout.valid_from)?,
            valid_to: self.timestamp_values(self.layout.valid_to)?,
            system_from: self.timestamp_values(self.layout.system_from)?,
            event_positions: self.fixed_column(self.layout.event_positions, "Event position array type changed")?,
            commits: self.positions(),
            iids: self.iids()?,
        })
    }

    /// Bind the typed views once per page. Decoding the headers does not touch the put document.
    pub fn prepare_headers(&self) -> Result<impl Fn(usize) -> Result<EventHeader> + '_> {
        let reader = self.header_reader()?;
        Ok(move |row| reader.get(row))
    }

    fn require_redacted_position(
        op: EventOp, origin: Option<EventOrigin>, position: Option<EventPosition>, valid: Interval,
    ) -> Result<()> {
        if !page_rules::may_stand(op_leg(op), position.is_some(), origin.is_some(), valid.is_empty()) {
            return Err(invalid("A redacted assertion requires its original event identity and nonempty extent"));
        }
        Ok(())
    }

    /// Borrows a row and the logical types of its batch's put fields.
    pub fn event_ref<'a>(&'a self, row: usize, put_types: &'a [LogicalType]) -> Result<EventRef<'a>> {
        let header = self.header(row)?;
        self.event_ref_at(row, header, PutFieldTypes::Ordered(put_types))
    }

    /// Borrows an event using the whole put field's validated layout for its cells.
    pub fn borrow_event(&self, row: usize) -> Result<EventRef<'_>> {
        let header = self.header(row)?;
        let types = if header.op == EventOp::Put {
            let (field, _, _) = self.operation(row)?;
            let logical = self.put_layout(field)?;
            let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
            let LogicalType::Struct(types) = logical else { return Err(invalid("A put operation must contain a document struct")); };
            PutFieldTypes::Named(types)
        } else {
            PutFieldTypes::Ordered(&[])
        };
        self.event_ref_at(row, header, types)
    }

    fn event_ref_at<'a>(&'a self, row: usize, header: EventHeader, put_types: PutFieldTypes<'a>) -> Result<EventRef<'a>> {
        let put = if header.op == EventOp::Put {
            let (_, array, offset) = self.operation(row)?;
            let array = array.as_any().downcast_ref::<StructArray>().filter(|array| array.is_valid(offset))
                .ok_or_else(|| invalid("A put operation must contain a document struct"))?;
            Some(PutRef { array, types: put_types, offset })
        } else { None };
        let recency = self.layout.recency.map(|index| self.timestamp(index, row)).transpose()?;
        Ok(EventRef {
            header, recency, put, entity_key: self.entity_key(row)?, origin: self.origin(row)?,
            units: self.units_at(row), retry_horizon: self.retry_horizon(row),
        })
    }

    fn put_layout(&self, field: &Field) -> Result<&LogicalType> {
        if let Some(logical) = self.put_type.get() { return Ok(logical); }
        let logical = rtdb_columnar::from_field(field)?;
        Ok(self.put_type.get_or_init(|| logical))
    }

    pub fn read_event(&self, row: usize) -> Result<StoredEvent> {
        self.read_event_with_put_columns(row, None)
    }

    /// Reserve the owned event before decoding, including the envelope even on a projected page.
    /// The caller holds the lease until the event is discarded or charged to its retained result.
    pub fn reserve_event_read(
        &self, row: usize, columns: Option<&[String]>, memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<MemoryReservation>> {
        let header = self.header(row)?;
        let mut bytes = batch_step::event_read_envelope_bytes(
            size_of::<StoredEvent>(),
            self.entity_key(row)?.map_or(0, <[u8]>::len),
            0,
            self.units_at(row).map_or(0, <[u8]>::len),
        ).ok_or_else(event_size)?;
        if header.op == EventOp::Put {
            bytes = self.estimate_put_read_bytes(row, bytes, columns)?;
        }
        memory.reserve(bytes)
    }

    fn estimate_put_read_bytes(&self, row: usize, mut bytes: usize, columns: Option<&[String]>) -> Result<usize> {
        let (field, array, offset) = self.operation(row)?;
        if self.put_type.get().is_none() {
            bytes = bytes.checked_add(rtdb_columnar::estimate_read_schema_bytes(field)?).ok_or_else(event_size)?;
        }
        let Some(columns) = columns else {
            return bytes.checked_add(rtdb_columnar::estimate_read_cell_bytes(field, array.as_ref(), offset)?).ok_or_else(event_size);
        };
        let put = array.as_any().downcast_ref::<StructArray>().filter(|put| offset < put.len())
            .ok_or_else(|| invalid("A put operation must contain a document struct"))?;
        for name in columns {
            let Some((child, values)) = put.fields().iter().zip(put.columns()).find(|(field, _)| field.name() == name) else { continue };
            let cell = estimate_projected_put_cell(child, values.as_ref(), offset)?;
            bytes = batch_step::event_read_column_bytes(bytes, cell, name.len()).ok_or_else(event_size)?;
        }
        Ok(bytes)
    }

    /// Reads the event header and only the selected cells of a put. None reads the entire document.
    pub fn read_event_with_put_columns(&self, row: usize, columns: Option<&[String]>) -> Result<StoredEvent> {
        let header = self.header(row)?;
        let operation = match header.op {
            EventOp::Put => StoredOperation::Put(self.read_put_columns_or_all(row, columns)?),
            EventOp::Delete => StoredOperation::Delete(match self.units_at(row) {
                Some(units) => DeleteUnits::from_encoded(units)?,
                None => DeleteUnits::NONE,
            }),
            EventOp::Erase => StoredOperation::Erase,
            EventOp::Redacted => StoredOperation::Redacted,
        };
        Ok(StoredEvent {
            position: header.position, origin: self.origin(row)?, commit_position: header.commit_position, entity_key: self.entity_key(row)?.map(Arc::from), iid: header.iid, system_from: header.system_from, valid_time: header.valid_time, operation,
            recency: self.layout.recency.map(|index| self.timestamp(index, row)).transpose()? })
    }

    fn read_put_columns_or_all(&self, row: usize, columns: Option<&[String]>) -> Result<StructFields<Value>> {
        let Some(columns) = columns else { return self.read_put_document(row); };
        let (field, array, offset) = self.operation(row)?;
        if field.name() != "put" { return Err(invalid("Only a put event has document cells")); }
        let array = array.as_any().downcast_ref::<StructArray>().filter(|array| array.is_valid(offset))
            .ok_or_else(|| invalid("A put operation must contain a document struct"))?;
        let logical = self.put_layout(field)?;
        let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        let LogicalType::Struct(types) = logical else {
            return Err(invalid("A put operation must contain a document struct"));
        };
        let fields = array.fields();
        let mut document = StructFields::with_capacity(columns.len().min(fields.len()));
        for name in columns {
            if let Some((pos, child_field)) = fields.iter().enumerate().find(|(_, f)| f.name() == name) {
                let ty = types
                    .get_index(pos)
                    .filter(|(k, _)| *k == name)
                    .map(|(_, ty)| ty)
                    .or_else(|| types.get(name))
                    .ok_or_else(|| invalid("Put column has no logical type"))?;
                let value = if *ty == LogicalType::Nothing {
                    Value::Undefined
                } else {
                    rtdb_columnar::read_value_as(ty, child_field, array.column(pos).as_ref(), offset)?
                };
                document.insert(name.clone(), value);
            }
        }
        Ok(document)
    }

    /// Reads a row that was acknowledged and has to be read whatever its cells hold. A cell of its put that no reader decodes, such
    /// as a period without an instant, is left out and named, so every holder of the row reads the same. Damage outside the cells
    /// of a put is refused as [`Self::read_event`] refuses it.
    pub fn read_event_set_aside(&self, row: usize) -> Result<(StoredEvent, Vec<String>)> {
        let refusal = match self.read_event(row) {
            Ok(event) => return Ok((event, Vec::new())),
            Err(refusal) => refusal,
        };
        let Some(put) = self.borrow_event(row)?.put else { return Err(refusal) };
        let (mut kept, mut aside) = (Vec::new(), Vec::new());
        for (position, field) in put.array.fields().iter().enumerate() {
            let read = put.value(field.name(), put.field_type(position)?);
            if read.is_ok() { kept.push(field.name().clone()); } else { aside.push(field.name().clone()); }
        }
        if aside.is_empty() { return Err(refusal); }
        Ok((self.read_event_with_put_columns(row, Some(&kept))?, aside))
    }

    pub fn read_put_document(&self, row: usize) -> Result<StructFields<Value>> {
        if row >= self.len() { return Err(invalid("Event row exceeds batch length")); }
        let (field, array, offset) = self.operation(row)?;
        if field.name() != "put" { return Err(invalid("Only a put event has document cells")); }
        let Value::Struct(document) = rtdb_columnar::read_value_as(self.put_layout(field)?, field, array.as_ref(), offset)? else {
            return Err(invalid("A put operation must contain a document struct"));
        };
        Ok(document)
    }

    fn timestamp(&self, index: usize, row: usize) -> Result<Timestamp> {
        self.batch.column(index).as_any().downcast_ref::<TimestampMicrosecondArray>()
            .map(|column| Timestamp(column.value(row))).ok_or_else(|| invalid("Event timestamp array type changed"))
    }

    fn operation(&self, row: usize) -> Result<(&Field, &ArrayRef, usize)> {
        let union = self.batch.column(self.layout.op).as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Event operation array type changed"))?;
        let DataType::Union(fields, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let id = union.type_id(row);
        let field = fields.iter().find_map(|(type_id, field)| (type_id == id).then_some(field)).ok_or_else(|| invalid("Event operation type ID has no leg"))?;
        Ok((field.as_ref(), union.child(id), union.value_offset(row)))
    }
}

/// All rows must either carry recency or omit it; the caller supplies the put schema captured with the rows.
pub fn build_event_batch(events: &[StoredEvent], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>) -> Result<RecordBatch> {
    event_batch(events, put_fields, iid_encoding, false, None, false, None)
}

#[test]
fn retained_and_header_only_fingerprints_match_the_canonical_event() {
    let mask = StoredEvent {
        position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(5), ordinal: 1 }),
        origin: Some(EventOrigin([4; 32])),
        entity_key: None, iid: Iid([9; 16]), system_from: Timestamp(12), commit_position: 0,
        valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: Some(Timestamp(20)),
    };
    let masks = build_event_batch(std::slice::from_ref(&mask), None, None).unwrap();
    let masks = EventBatch::new(masks).unwrap();
    let from_arrow = masks.borrow_event(0).unwrap().history_fingerprint_without_document().unwrap().unwrap();
    assert_eq!(from_arrow, mask.retained_history_fingerprint().unwrap());
    assert_eq!(from_arrow, mask.clone().history_fingerprint().unwrap());

    let event = StoredEvent {
        operation: StoredOperation::Put(StructFields::from([
            ("z".into(), Value::Null),
            ("unused".into(), Value::Undefined),
            ("a".into(), Value::list(vec![Value::Struct(StructFields::from([
                ("this".into(), Value::Utf8("text".into())),
                ("absent".into(), Value::Undefined),
                ("nan".into(), Value::F64(f64::from_bits(0x7ff8_0000_0000_0001))),
            ]))])),
        ])),
        ..mask
    };
    assert_eq!(event.retained_history_fingerprint().unwrap(), event.clone().history_fingerprint().unwrap());
    let StoredOperation::Put(document) = &event.operation else { panic!("expected put"); };
    assert_eq!(document.keys().map(String::as_str).collect::<Vec<_>>(), ["z", "unused", "a"]);
}

#[test]
fn validating_a_borrowed_document_keeps_errors_in_unread_fields() {
    let fields = StructFields::from([
        ("uri".into(), LogicalType::Scalar(ScalarType::Uri)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let event = StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([0; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([
            ("uri".into(), Value::Uri("https://example.com".into())),
            ("body".into(), Value::Utf8("indexed text".into())),
        ])),
    };
    let batch = build_event_batch(&[event], Some(fields), None).unwrap();
    let schema = batch.schema();
    let op = schema.index_of("op").unwrap();
    let union = batch.column(op).as_union();
    let DataType::Union(legs, _) = union.data_type() else { panic!("Expected union"); };
    let children = legs.iter().map(|(id, field)| {
        if field.name() != "put" { return Arc::clone(union.child(id)); }
        let put = union.child(id).as_struct();
        let mut columns = put.columns().to_vec();
        let uri = put.fields().iter().position(|field| field.name() == "uri").unwrap();
        columns[uri] = Arc::new(StringArray::from(vec!["%"]));
        Arc::new(StructArray::try_new(put.fields().clone(), columns, None).unwrap()) as ArrayRef
    }).collect();
    let mut columns = batch.columns().to_vec();
    columns[op] = Arc::new(UnionArray::try_new(legs.clone(), union.type_ids().clone(), union.offsets().cloned(), children).unwrap());
    let batch = EventBatch::new(RecordBatch::try_new(schema, columns).unwrap()).unwrap();
    let event = batch.borrow_event(0).unwrap();
    let memory = MemoryBudget::new(1 << 20);
    assert_eq!(event.validate_document(&memory).unwrap_err().code, batch.read_event(0).unwrap_err().code);
    let (read, aside) = batch.read_event_set_aside(0).unwrap();
    assert_eq!(aside, ["uri"], "the cell that no reader decodes is named");
    let page = batch.page_events().unwrap();
    assert_eq!(page[0].unread_column(&memory).unwrap(), Some("uri"));
    let mut erased = page[0].clone();
    erased.mask_as(EventOp::Erase);
    assert_eq!(erased.unread_column(&memory).unwrap(), None, "an erased row has no cell");
    assert_eq!(read.operation, StoredOperation::Put(StructFields::from([("body".into(), Value::Utf8("indexed text".into()))])));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn borrowed_events_validate_the_put_layout_when_a_put_is_read() {
    let fields = StructFields::from([("body".into(), LogicalType::Scalar(ScalarType::Utf8))]);
    let events = [StoredOperation::DELETE, StoredOperation::Put(StructFields::from([
        ("body".into(), Value::Utf8("indexed text".into())),
    ]))].into_iter().map(|operation| StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([0; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None, operation,
    }).collect::<Vec<_>>();
    let batch = build_event_batch(&events, Some(fields), None).unwrap();
    let schema = batch.schema();
    let op = schema.index_of("op").unwrap();
    let union = batch.column(op).as_union();
    let DataType::Union(legs, _) = union.data_type() else { panic!("Expected union"); };
    let children = legs.iter().map(|(id, _)| Arc::clone(union.child(id))).collect();
    let legs = legs.iter().map(|(id, field)| {
        let field = if field.name() == "put" {
            Arc::new(field.as_ref().clone().with_metadata([
                (rtdb_columnar::EXTENSION_NAME_KEY, "unrecognized"),
            ]))
        } else {
            Arc::clone(field)
        };
        (id, field)
    }).collect();
    let union = UnionArray::try_new(legs, union.type_ids().clone(), union.offsets().cloned(), children).unwrap();
    let mut fields = schema.fields().to_vec();
    fields[op] = Arc::new(fields[op].as_ref().clone().with_data_type(union.data_type().clone()));
    let mut columns = batch.columns().to_vec();
    columns[op] = Arc::new(union);
    let batch = EventBatch::new(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()).unwrap();
    assert_eq!(batch.borrow_event(0).unwrap().header().op, EventOp::Delete);
    assert_eq!(batch.borrow_event(1).err().unwrap().code, batch.read_event(1).unwrap_err().code);
}

/// Reconstructs stored cells under their captured put schema, preserving raw decimal coefficients.
/// Every value must belong to that schema; no decimal parameter or coefficient is converted.
/// The caller admits column construction and event-array overhead before calling.
pub fn copy_event_batch(events: &[StoredEvent], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>) -> Result<RecordBatch> {
    event_batch(events, put_fields, iid_encoding, true, None, false, None)
}

/// Builds a funded index batch with scratch for one document column at a time, laid out as a live page.
/// `copy` selects the stored-cell writer, which preserves existing decimal coefficients.
pub fn owned_event_batch<E: EncodedEvent>(events: &[E], put_fields: Option<StructFields<LogicalType>>, copy: bool, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    owned_event_batch_ref(events, put_fields.as_ref(), copy, memory)
}

/// As [`owned_event_batch`], borrowing `put_fields` so the caller can retain it without cloning.
pub fn owned_event_batch_ref<E: EncodedEvent>(events: &[E], put_fields: Option<&StructFields<LogicalType>>, copy: bool, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    owned_event_batch_with_template(events, put_fields, copy, None, None, memory)
}

/// As [`owned_event_batch_ref`], optionally writing `retry_horizon` in one pass
/// and reusing Arrow `Fields` / `UnionFields` / `SchemaRef` from an existing compatible batch.
pub fn owned_event_batch_with_template<E: EncodedEvent>(
    events: &[E],
    put_fields: Option<&StructFields<LogicalType>>,
    copy: bool,
    retry_horizons: Option<&[Option<Timestamp>]>,
    template_schema: Option<&SchemaRef>,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    owned_event_batch_with_template_and_headers(events, put_fields, copy, retry_horizons, template_schema, memory)
        .map(|(batch, _)| batch)
}

/// As [`owned_event_batch_with_template`], also returning the decoded [`EventHeader`]s computed during packing.
pub fn owned_event_batch_with_template_and_headers<E: EncodedEvent>(
    events: &[E],
    put_fields: Option<&StructFields<LogicalType>>,
    copy: bool,
    retry_horizons: Option<&[Option<Timestamp>]>,
    template_schema: Option<&SchemaRef>,
    memory: &Arc<MemoryBudget>,
) -> Result<(FundedBatch, Vec<EventHeader>)> {
    let (header_charge, metadata) = event_charges(events.len(), put_fields, memory)?;
    funded_event_batch_with_recency_and_shared(
        events, put_fields, false, copy, memory, false, None, retry_horizons, template_schema, None, None, header_charge, metadata, true,
    )
}

/// The Arrow schema of a live page with the charge for it, which the later pages of its table share.
/// Only [`owned_event_batch_sharing`] makes one, so its fields are the ones that builder writes for `put`.
#[derive(Debug)]
pub struct EventSchema {
    put: Arc<StructFields<LogicalType>>,
    columns: Fields,
    operations: UnionFields,
    schema: SchemaRef,
    reservation: Arc<MemoryReservation>,
    plain_put_flags: u8,
}

impl EventSchema {
    pub fn put_fields(&self) -> &Arc<StructFields<LogicalType>> { &self.put }
    pub fn schema(&self) -> &SchemaRef { &self.schema }
    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.reservation }

    fn compute_plain_put_flags(schema: &SchemaRef, operations: &UnionFields) -> u8 {
        let ops = slab_step::plain_put_union(
            operations.len(),
            operations.iter().any(|(_, f)| f.name() == "put"),
            operations.iter().any(|(_, f)| f.name() == "redacted"),
        );
        let without = template_schema_matches(
            schema, ops, false, false, false, false,
            Some(EventPositionLayout::Positioned), false, false,
        );
        let with = template_schema_matches(
            schema, ops, false, false, false, false,
            Some(EventPositionLayout::Positioned), false, true,
        );
        u8::from(without) | (u8::from(with) << 1)
    }

    /// Whether this schema has the exact canonical 6-column positioned Put layout
    /// (`_iid`, `_system_from`, `_valid_from`, `_valid_to`, `op(delete,erase,put)`, `_event_position` non-null)
    /// with empty schema metadata so a pre-validated Put batch is guaranteed to reuse it with zero schema allocations.
    #[inline]
    pub fn is_plain_positioned_put(&self, with_retry_horizon: bool) -> bool {
        (self.plain_put_flags & (1u8 << u8::from(with_retry_horizon))) != 0
    }

    /// Builds a canonical plain positioned-put [`EventSchema`] directly from `put_fields` without
    /// materializing an Arrow [`RecordBatch`] first, so even a table's first batch can stay compact.
    pub fn plain_positioned_put(
        put_fields: &Arc<StructFields<LogicalType>>,
        with_retry_horizon: bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<Self>>> {
        if put_fields.is_empty() {
            return Ok(None);
        }
        let reservation = memory.reserve(event_schema_bytes(Some(put_fields))?)?;
        let columns: Fields = put_fields
            .iter()
            .map(|(name, ty)| put_column_field(name, ty))
            .collect::<Result<Vec<_>>>()?
            .into();
        let operations = operation_fields(Some(DataType::Struct(columns.clone())), false);
        let mut fields = event_field_refs(DataType::Union(operations.clone(), UnionMode::Dense), false);
        if let Some(pos) = static_position_field(EventPositionLayout::Positioned) {
            fields.push(pos);
        }
        if with_retry_horizon {
            fields.push(static_retry_horizon_field());
        }
        let schema = Arc::new(Schema::new(fields));
        let plain_put_flags = Self::compute_plain_put_flags(&schema, &operations);
        Ok(Some(Arc::new(Self {
            put: Arc::clone(put_fields),
            columns,
            operations,
            schema,
            reservation,
            plain_put_flags,
        })))
    }

    fn of(put: &Arc<StructFields<LogicalType>>, schema: &SchemaRef, reservation: Arc<MemoryReservation>) -> Option<Self> {
        let DataType::Union(operations, _) = find_field(schema, "op").and_then(|at| schema.fields().get(at))?.data_type() else { return None };
        let (_, document) = operations.iter().find(|(_, leg)| leg.name() == page_rules::leg_spelling(Leg::Put))?;
        let DataType::Struct(columns) = document.data_type() else { return None };
        let plain_put_flags = Self::compute_plain_put_flags(schema, operations);
        Some(Self { put: Arc::clone(put), columns: columns.clone(), operations: operations.clone(), schema: Arc::clone(schema), reservation, plain_put_flags })
    }
}

/// As [`owned_event_batch_ref`], under the schema of an earlier page of the table where it is the same one. The page holds
/// `earlier` then, and pays for its rows alone. Otherwise it pays for a schema that later pages can share.
pub fn owned_event_batch_sharing<E: EncodedEvent>(
    events: &[E], put_fields: &Arc<StructFields<LogicalType>>, copy: bool, earlier: Option<&Arc<EventSchema>>, memory: &Arc<MemoryBudget>,
) -> Result<(FundedBatch, Option<Arc<EventSchema>>)> {
    let (batch, _, schema) = owned_event_batch_sharing_with_headers(events, put_fields, copy, None, earlier, None, memory)?;
    Ok((batch, schema))
}

/// As [`owned_event_batch_sharing`], also returning the decoded [`EventHeader`]s and optionally writing `retry_horizons` in one pass.
/// Builds a single-row UTC timestamp column that can be shared across all 1-row tables of one transaction.
pub fn shared_timestamp_column(time: Timestamp) -> FundedColumn {
    let array = TimestampMicrosecondArray::from(vec![time.0])
        .with_timezone_opt(Some(static_utc_timezone()));
    FundedColumn::from_funded_copies(Arc::new(array), [])
}

/// Upper bound on memory reserved for a batch of `rows` events before slab settlement.
pub fn event_charges_bound(rows: usize) -> Option<usize> {
    batch_step::event_charges_bound(rows, 0)
}

/// As [`owned_event_batch_sharing_with_headers`], using a caller-supplied pre-reserved `charge`
/// and an already-verified matching [`EventSchema`] so materialization performs no budget reservations.
pub fn owned_event_batch_sharing_with_reserved_charge<E: EncodedEvent>(
    events: &[E],
    put_fields: &Arc<StructFields<LogicalType>>,
    copy: bool,
    retry_horizons: Option<&[Option<Timestamp>]>,
    earlier: &Arc<EventSchema>,
    charge: Arc<MemoryReservation>,
    memory: &Arc<MemoryBudget>,
) -> Result<(FundedBatch, Vec<EventHeader>)> {
    let (batch, headers) = funded_event_batch_with_recency_and_shared(
        events, Some(put_fields), false, copy, memory, false, None, retry_horizons, None, Some(earlier.as_ref()), None, charge, 0, false,
    )?;
    Ok((batch.with_schema_reservation(Arc::clone(&earlier.reservation)), headers))
}

pub fn owned_event_batch_sharing_with_headers<E: EncodedEvent>(
    events: &[E],
    put_fields: &Arc<StructFields<LogicalType>>,
    copy: bool,
    retry_horizons: Option<&[Option<Timestamp>]>,
    earlier: Option<&Arc<EventSchema>>,
    shared_time: Option<(Timestamp, &FundedColumn)>,
    memory: &Arc<MemoryBudget>,
) -> Result<(FundedBatch, Vec<EventHeader>, Option<Arc<EventSchema>>)> {
    let earlier = earlier.filter(|schema| Arc::ptr_eq(&schema.put, put_fields) || schema.put == *put_fields);
    let charge = memory.reserve(batch_step::event_charges_bound(events.len(), 0).ok_or_else(event_size)?)?;
    let fresh = if earlier.is_none() { Some(memory.reserve(event_schema_bytes(Some(put_fields))?)?) } else { None };
    let (batch, headers) = funded_event_batch_with_recency_and_shared(
        events, Some(put_fields), false, copy, memory, false, None, retry_horizons, None, earlier.map(Arc::as_ref), shared_time, charge, 0, true,
    )?;
    if let Some(schema) = earlier && Arc::ptr_eq(&schema.schema, batch.schema()) {
        return Ok((batch.with_schema_reservation(Arc::clone(&schema.reservation)), headers, Some(Arc::clone(schema))));
    }
    let reservation = match fresh {
        Some(reservation) => reservation,
        None => memory.reserve(event_schema_bytes(Some(put_fields))?)?,
    };
    let schema = EventSchema::of(put_fields, batch.schema(), Arc::clone(&reservation)).map(Arc::new);
    Ok((batch.with_schema_reservation(reservation), headers, schema))
}

/// Packs fixed-width event header columns into a single 64-byte aligned Arrow buffer owned by one `FundedAllocation`.
struct EventSlab {
    bytes: MutableBuffer,
}

impl EventSlab {
    fn with_capacity(capacity: usize) -> Self {
        Self { bytes: MutableBuffer::with_capacity(capacity) }
    }

    fn align(&mut self, align: usize) {
        let padding = batch_step::slab_padding(self.bytes.len(), align);
        if padding != 0 {
            self.bytes.extend_zeros(padding);
        }
    }

    fn push_iids(&mut self, headers: &[EventHeader]) -> (usize, usize) {
        let start = self.bytes.len();
        for header in headers {
            self.bytes.extend_from_slice(&header.iid.0);
        }
        batch_step::slab_span(start, self.bytes.len())
    }

    fn push_i64s(&mut self, values: impl Iterator<Item = i64>) -> (usize, usize) {
        self.align(8);
        let start = self.bytes.len();
        for value in values {
            self.bytes.extend_from_slice(&value.to_ne_bytes());
        }
        batch_step::slab_span(start, self.bytes.len())
    }

    fn push_leg_tags(&mut self, headers: &[EventHeader], has_put: bool) -> Result<SlabSpan> {
        let start = self.bytes.len();
        let mut counts = LegCounts::new(has_put);
        for header in headers {
            let (tag, _) = counts.place(op_leg(header.op)).map_err(map_unplaced_error)?;
            self.bytes.push(tag);
        }
        Ok(batch_step::slab_span(start, self.bytes.len()))
    }

    fn push_leg_offsets(&mut self, headers: &[EventHeader], has_put: bool) -> Result<SlabSpan> {
        self.align(4);
        let start = self.bytes.len();
        let mut counts = LegCounts::new(has_put);
        for header in headers {
            let (_, at) = counts.place(op_leg(header.op)).map_err(map_unplaced_error)?;
            self.bytes.extend_from_slice(&at.to_ne_bytes());
        }
        Ok(batch_step::slab_span(start, self.bytes.len()))
    }

    fn push_u32s(&mut self, values: impl Iterator<Item = u32>) -> (usize, usize) {
        self.align(4);
        let start = self.bytes.len();
        for value in values {
            self.bytes.extend_from_slice(&value.to_ne_bytes());
        }
        batch_step::slab_span(start, self.bytes.len())
    }

    fn push_fixed<const N: usize>(&mut self, values: impl Iterator<Item = [u8; N]>) -> (usize, usize) {
        let start = self.bytes.len();
        for value in values {
            self.bytes.extend_from_slice(&value);
        }
        batch_step::slab_span(start, self.bytes.len())
    }

    fn push_bitmap(&mut self, rows: usize, mut bit: impl FnMut(usize) -> bool) -> SlabSpan {
        let start = self.bytes.len();
        let mut row = 0usize;
        while row < rows {
            let mut byte = 0u8;
            for offset in 0..slab_step::byte_rows(row, rows) as u32 {
                byte = slab_step::with_bit(byte, offset, bit(row));
                row += 1;
            }
            self.bytes.push(byte);
        }
        batch_step::slab_span(start, self.bytes.len())
    }

    fn try_pack_entity_keys<E: EncodedEvent>(&mut self, events: &[E], budget: usize) -> Option<(SlabSpan, SlabSpan)> {
        let mut total = 0usize;
        for event in events {
            let key = event.entity_key()?;
            total = slab_step::grown(total, key.len(), PAYLOAD_LIMIT)?;
        }
        if !slab_step::admits(self.len(), Slots::Words(events.len().checked_add(1)?), total, None, budget) {
            return None;
        }
        self.align(4);
        let off_start = self.bytes.len();
        self.bytes.extend_from_slice(&0i32.to_ne_bytes());
        let mut cur = 0i32;
        for event in events {
            let key = event.entity_key()?;
            cur += key.len() as i32;
            self.bytes.extend_from_slice(&cur.to_ne_bytes());
        }
        let offsets = batch_step::slab_span(off_start, self.bytes.len());
        let data_start = self.bytes.len();
        for event in events {
            let key = event.entity_key()?;
            self.bytes.extend_from_slice(key);
        }
        let data = batch_step::slab_span(data_start, self.bytes.len());
        Some((offsets, data))
    }

    fn try_pack_retry_horizons<E: EncodedEvent>(
        &mut self,
        events: &[E],
        retry_horizons: Option<&[Option<Timestamp>]>,
        budget: usize,
    ) -> Option<(SlabSpan, Option<SlabSpan>)> {
        let rows = events.len();
        if !slab_step::admits(self.len(), Slots::Longs(rows), 0, Some(rows), budget) {
            return None;
        }
        let mut any_null = false;
        let values = match retry_horizons {
            Some(horizons) => self.push_i64s(horizons.iter().map(|h| match h {
                Some(ts) => ts.0,
                None => { any_null = true; 0 }
            })),
            None => self.push_i64s(events.iter().map(|e| match e.retry_horizon() {
                Some(ts) => ts.0,
                None => { any_null = true; 0 }
            })),
        };
        let nulls = any_null.then(|| match retry_horizons {
            Some(horizons) => self.push_bitmap(rows, |row| horizons.get(row).is_some_and(Option::is_some)),
            None => self.push_bitmap(rows, |row| events.get(row).is_some_and(|event| event.retry_horizon().is_some())),
        });
        Some((values, nulls))
    }

    fn len(&self) -> usize {
        self.bytes.len()
    }

    fn finish(self, charge: Arc<MemoryReservation>) -> (Buffer, Option<Arc<FundedAllocation>>) {
        FundedAllocation::adopt_mutable(self.bytes, charge)
    }
}

fn slab_owners(owner: &Option<Arc<FundedAllocation>>) -> Arc<[Arc<FundedAllocation>]> {
    rtdb_columnar::funded::dedup_owners(owner.iter().cloned())
}

fn slab_column(array: ArrayRef, owners: &Arc<[Arc<FundedAllocation>]>) -> FundedColumn {
    FundedColumn::from_shared_owners(array, Arc::clone(owners))
}

fn slab_fixed_binary(
    buf: &Buffer, span: (usize, usize), width: i32, owners: &Arc<[Arc<FundedAllocation>]>,
) -> Result<FundedColumn> {
    let array = FixedSizeBinaryArray::try_new(width, buf.slice_with_length(span.0, span.1), None).map_err(invalid)?;
    Ok(slab_column(Arc::new(array), owners))
}

fn slab_timestamps(
    buf: &Buffer, span: (usize, usize), rows: usize, owners: &Arc<[Arc<FundedAllocation>]>,
) -> FundedColumn {
    let values = ScalarBuffer::<i64>::new(buf.slice_with_length(span.0, span.1), 0, rows);
    let array = TimestampMicrosecondArray::new(values, None).with_timezone_opt(Some(static_utc_timezone()));
    slab_column(Arc::new(array), owners)
}

fn slab_u32s(
    buf: &Buffer, span: (usize, usize), rows: usize, owners: &Arc<[Arc<FundedAllocation>]>,
) -> FundedColumn {
    let values = ScalarBuffer::<u32>::new(buf.slice_with_length(span.0, span.1), 0, rows);
    slab_column(Arc::new(UInt32Array::new(values, None)), owners)
}

fn place_events<'a, E: EncodedEvent>(
    events: &'a [E], has_put: bool, positions: Option<EventPositionLayout>, puts: &mut Vec<&'a E>,
) -> Result<(Legs, Vec<EventHeader>)> {
    let mut placed = Legs::new(has_put, events.len());
    let headers: Vec<EventHeader> = events.iter().map(EncodedEvent::header).collect();
    for (event, header) in events.iter().zip(&headers) {
        if positions == Some(EventPositionLayout::Mixed) && !page_rules::is_identified(header.position.is_some(), event.origin().is_some()) {
            return Err(invalid("A missing event position in a mixed page requires an event origin"));
        }
        EventBatch::require_redacted_position(header.op, event.origin(), header.position, header.valid_time)?;
        placed.place(op_leg(header.op)).map_err(map_unplaced_error)?;
        if header.op == EventOp::Put { puts.push(event); }
    }
    Ok((placed, headers))
}

fn funded_position_layout(
    headers: &[EventHeader], positions: Option<EventPositionLayout>,
) -> Result<Option<EventPositionLayout>> {
    let all_none = headers.iter().all(|header| header.position.is_none());
    let action = batch_step::resolve_position_layout(positions.map(position_layout_tag), all_none);
    let any_none = headers.iter().any(|header| header.position.is_none());
    match batch_step::funded_positions(action, all_none, any_none) {
        FundedPositions::Omit => Ok(None),
        FundedPositions::Positioned => Ok(Some(EventPositionLayout::Positioned)),
        FundedPositions::Mixed => Ok(Some(EventPositionLayout::Mixed)),
        FundedPositions::UnexpectedPosition => Err(invalid("An unpositioned event batch carries assigned positions")),
        FundedPositions::MissingPosition => Err(invalid("An event batch mixed assigned positions and pending events")),
    }
}

fn delete_unit_bytes<E: EncodedEvent>(events: &[E]) -> Result<usize> {
    events.iter().try_fold(0usize, |total, event| {
        let Some(units) = event.delete_units() else { return Ok(total) };
        if !page_rules::may_name_units(op_leg(event.header().op)) { return Err(invalid("Only a delete carries delete units")); }
        total.checked_add(units.len()).ok_or_else(event_size)
    })
}

struct SlabLayout {
    commits: bool,
    origins: bool,
    positions: bool,
}

impl SlabLayout {
    fn allocate(&self, rows: usize, general: bool, recency: bool) -> EventSlab {
        self.allocate_with_extra(rows, general, recency, 0)
    }

    fn allocate_with_extra(&self, rows: usize, general: bool, recency: bool, extra: usize) -> EventSlab {
        let origin_width = if self.origins { EventOrigin::WIDTH as usize } else { 0 };
        let position_width = if self.positions { EventPosition::WIDTH as usize } else { 0 };
        let width = batch_step::slab_row_bytes(general, recency, self.commits, origin_width, position_width);
        EventSlab::with_capacity(slab_step::capacity(rows, width, extra))
    }
}

fn estimate_slab_put_bytes<E: EncodedEvent>(documents: &[&E], fields: &StructFields<LogicalType>) -> usize {
    if documents.is_empty() { return 0; }
    let rows = documents.len();
    let mut total = 0usize;
    for (col_idx, (name, ty)) in fields.iter().enumerate() {
        let inner = match ty { LogicalType::Maybe(inner) => inner.as_ref(), other => other };
        let col_bytes = match inner {
            LogicalType::Null => 0,
            LogicalType::Scalar(ScalarType::Binary) => {
                let mut data = 0usize;
                for doc in documents {
                    if doc.put_column(name).is_some() { continue; }
                    if let Ok(cell) = doc.put_cell_at(col_idx, name, ty) && let Value::Binary(b) = cell.as_ref() {
                        data = data.saturating_add(b.len());
                    }
                }
                slab_step::with_offsets(rows, data)
            }
            LogicalType::Scalar(ScalarType::Utf8) => {
                let mut data = 0usize;
                for doc in documents {
                    if doc.put_column(name).is_some() { continue; }
                    if let Ok(cell) = doc.put_cell_at(col_idx, name, ty) && let Value::Utf8(s) = cell.as_ref() {
                        data = data.saturating_add(s.len());
                    }
                }
                slab_step::with_offsets(rows, data)
            }
            LogicalType::Scalar(ScalarType::FixedSizeBinary(w)) => {
                slab_step::capacity(rows, usize::try_from(*w).unwrap_or(0), 4)
            }
            LogicalType::Scalar(ScalarType::Bool) => slab_step::bitmap_bytes(rows).saturating_add(4),
            LogicalType::Scalar(ScalarType::I64 | ScalarType::F64 | ScalarType::Timestamp { .. }) => {
                slab_step::capacity(rows, 8, 12)
            }
            LogicalType::List { .. } => {
                let mut data = 0usize;
                let mut items = 0usize;
                for doc in documents {
                    if doc.put_column(name).is_some() { continue; }
                    if let Ok(cell) = doc.put_cell_at(col_idx, name, ty) && let Value::List(list) = cell.as_ref() {
                        items = items.saturating_add(list.len());
                        let view = list.view();
                        for i in 0..list.len() {
                            if let Some(b) = view.binary(i) { data = data.saturating_add(b.len()); }
                        }
                    }
                }
                slab_step::with_offsets(rows, slab_step::with_offsets(items, data))
            }
            LogicalType::Nothing | LogicalType::Struct(_) | LogicalType::Maybe(_) | LogicalType::Union(_)
            | LogicalType::RunEndEncoded { .. } | LogicalType::Scalar(_) => 0,
        };
        let Some(next) = slab_step::grown(total, col_bytes, PAYLOAD_LIMIT) else { return PAYLOAD_LIMIT };
        if next == PAYLOAD_LIMIT { return next; }
        total = next;
    }
    total
}

type SlabSpan = (usize, usize);

fn static_min_timestamp_column() -> FundedColumn {
    static COL: OnceLock<FundedColumn> = OnceLock::new();
    COL.get_or_init(|| shared_timestamp_column(Timestamp::MIN)).clone()
}

fn static_max_timestamp_column() -> FundedColumn {
    static COL: OnceLock<FundedColumn> = OnceLock::new();
    COL.get_or_init(|| shared_timestamp_column(Timestamp::MAX)).clone()
}

fn static_empty_null_data() -> ArrayData {
    static DATA: OnceLock<ArrayData> = OnceLock::new();
    DATA.get_or_init(|| ArrayData::new_empty(&DataType::Null)).clone()
}

#[derive(Clone, Copy)]
enum SlabTime {
    Slab(SlabSpan),
    Min,
    Max,
    Shared,
}

struct HeaderSpans {
    iid: SlabSpan,
    system: SlabTime,
    lower: SlabTime,
    upper: SlabTime,
    recency: Option<SlabSpan>,
    types: SlabSpan,
    offsets: SlabSpan,
    commits: Option<SlabSpan>,
    origins: Option<SlabSpan>,
    positions: Option<SlabSpan>,
}

impl EventSlab {
    fn pack_headers_from_ops(
        &mut self, headers: &[EventHeader], recencies: Option<&[i64]>,
        has_put: bool,
        layout: &SlabLayout, origins: impl Iterator<Item = EventOrigin>,
        shared_ts: Option<Timestamp>,
    ) -> Result<HeaderSpans> {
        let iid = self.push_iids(headers);
        let single = headers.len() == 1;
        let system = if single && shared_ts == Some(headers[0].system_from) {
            SlabTime::Shared
        } else {
            SlabTime::Slab(self.push_i64s(headers.iter().map(|header| header.system_from.0)))
        };
        let lower = if single && headers[0].valid_time.lower() == Timestamp::MIN {
            SlabTime::Min
        } else if single && shared_ts == Some(headers[0].valid_time.lower()) {
            SlabTime::Shared
        } else {
            SlabTime::Slab(self.push_i64s(headers.iter().map(|header| header.valid_time.lower().0)))
        };
        let upper = if single && headers[0].valid_time.upper() == Timestamp::MAX {
            SlabTime::Max
        } else if single && shared_ts == Some(headers[0].valid_time.upper()) {
            SlabTime::Shared
        } else {
            SlabTime::Slab(self.push_i64s(headers.iter().map(|header| header.valid_time.upper().0)))
        };
        let recency = recencies.map(|values| self.push_i64s(values.iter().copied()));
        let types = self.push_leg_tags(headers, has_put)?;
        let offsets = self.push_leg_offsets(headers, has_put)?;
        let commits = layout.commits.then(|| self.push_u32s(headers.iter().map(|header| header.commit_position)));
        let origins = layout.origins.then(|| self.push_fixed(origins.map(|origin| origin.0)));
        let positions = layout.positions.then(|| self.push_fixed(headers.iter().filter_map(|header| header.position.map(EventPosition::to_bytes))));
        Ok(HeaderSpans { iid, system, lower, upper, recency, types, offsets, commits, origins, positions })
    }
}

/// The schema of a page under construction.
enum PageSchema {
    /// That of an earlier page, which has every column of this one.
    Kept(SchemaRef),
    /// The fields of the columns written so far.
    Written(Vec<FieldRef>),
}

struct FundedHeaders {
    buf: Buffer,
    owners: Arc<[Arc<FundedAllocation>]>,
    schema: PageSchema,
    columns: Vec<FundedColumn>,
}

impl FundedHeaders {
    #[allow(clippy::too_many_arguments)]
    fn from_slab(
        buf: Buffer, shared_owners: Arc<[Arc<FundedAllocation>]>,
        spans: &HeaderSpans, rows: usize, op_fields: UnionFields, op_children: Vec<ArrayRef>,
        empty_recency: bool, kept: Option<SchemaRef>, shared_time: Option<&FundedColumn>, extra_cols: usize,
    ) -> Result<Self> {
        let type_ids = ScalarBuffer::<i8>::new(buf.slice_with_length(spans.types.0, spans.types.1), 0, rows);
        let op_offsets = ScalarBuffer::<i32>::new(buf.slice_with_length(spans.offsets.0, spans.offsets.1), 0, rows);
        let op_col = FundedColumn::from_union_arrays_with_owners(
            op_fields,
            type_ids,
            Some(op_offsets),
            op_children,
            Arc::clone(&shared_owners),
        )?;
        Self::from_slab_op(buf, shared_owners, spans, rows, op_col, empty_recency, kept, shared_time, extra_cols)
    }

    #[allow(clippy::too_many_arguments)]
    fn from_slab_op(
        buf: Buffer, shared_owners: Arc<[Arc<FundedAllocation>]>,
        spans: &HeaderSpans, rows: usize, op_col: FundedColumn,
        empty_recency: bool, kept: Option<SchemaRef>, shared_time: Option<&FundedColumn>, extra_cols: usize,
    ) -> Result<Self> {
        let schema = match kept {
            Some(schema) => PageSchema::Kept(schema),
            None => PageSchema::Written(event_field_refs(op_col.data_type().clone(), spans.recency.is_some() || empty_recency)),
        };

        let mut columns = Vec::with_capacity(5 + usize::from(spans.recency.is_some() || empty_recency) + extra_cols);
        let time_col = |which: SlabTime| match which {
            SlabTime::Slab(span) => slab_timestamps(&buf, span, rows, &shared_owners),
            SlabTime::Min => static_min_timestamp_column(),
            SlabTime::Max => static_max_timestamp_column(),
            SlabTime::Shared => shared_time.expect("shared time column present when SlabTime::Shared is selected").clone(),
        };
        columns.push(slab_fixed_binary(&buf, spans.iid, 16, &shared_owners)?);
        columns.push(time_col(spans.system));
        columns.push(time_col(spans.lower));
        columns.push(time_col(spans.upper));
        columns.push(op_col);
        if let Some(span) = spans.recency {
            columns.push(slab_timestamps(&buf, span, rows, &shared_owners));
        } else if empty_recency {
            let array = TimestampMicrosecondArray::from(Vec::<i64>::new()).with_timezone_opt(Some(static_utc_timezone()));
            columns.push(FundedColumn::from_funded_copies(Arc::new(array), []));
        }

        Ok(Self { buf, owners: shared_owners, schema, columns })
    }

    fn push_field(&mut self, field: impl FnOnce() -> FieldRef) {
        match &mut self.schema {
            PageSchema::Kept(_) => {}
            PageSchema::Written(fields) => fields.push(field()),
        }
    }

    /// The page, under the schema of `template` where the written fields are the same.
    fn into_batch(self, template: Option<&SchemaRef>, rows: usize) -> Result<FundedBatch> {
        let schema = match self.schema {
            PageSchema::Kept(schema) => schema,
            PageSchema::Written(fields) => match template {
                Some(template) if template.metadata().is_empty() && template.fields().iter().eq(fields.iter()) => Arc::clone(template),
                _ => Arc::new(Schema::new(fields)),
            },
        };
        FundedBatch::from_columns(schema, self.columns, rows)
    }

    fn append_keys(&mut self, keys: ArrayRef, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.push_field(static_entity_key_field);
        let charge = memory.reserve(keys.get_array_memory_size())?;
        self.columns.push(FundedColumn::admit_transport(keys, charge, None)?);
        Ok(())
    }

    fn append_slab_keys(&mut self, offsets: SlabSpan, data: SlabSpan, rows: usize) -> Result<()> {
        self.push_field(static_entity_key_field);
        let off = OffsetBuffer::new(ScalarBuffer::<i32>::new(self.buf.slice_with_length(offsets.0, offsets.1), 0, rows + 1));
        let arr = BinaryArray::try_new(off, self.buf.slice_with_length(data.0, data.1), None).map_err(invalid)?;
        self.columns.push(slab_column(Arc::new(arr), &self.owners));
        Ok(())
    }

    fn append_commits(&mut self, spans: &HeaderSpans, rows: usize) {
        if let Some(span) = spans.commits {
            self.push_field(static_commit_position_field);
            self.columns.push(slab_u32s(&self.buf, span, rows, &self.owners));
        }
    }

    fn append_coordinates<E: EncodedEvent>(
        &mut self, events: &[E], headers: &[EventHeader], spans: &HeaderSpans, has_origins: bool,
        pos_layout: Option<EventPositionLayout>, memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        if has_origins {
            self.push_field(static_event_origin_field);
            if let Some(span) = spans.origins {
                self.columns.push(slab_fixed_binary(&self.buf, span, EventOrigin::WIDTH as i32, &self.owners)?);
            } else {
                let array: ArrayRef = Arc::new(origin_array(events.iter().map(EncodedEvent::origin))?);
                let col_charge = memory.reserve(array.get_array_memory_size())?;
                self.columns.push(FundedColumn::admit_transport(array, col_charge, None)?);
            }
        }
        if let Some(layout) = pos_layout && let Some(field) = static_position_field(layout) {
            self.push_field(|| field);
            if let Some(span) = spans.positions {
                self.columns.push(slab_fixed_binary(&self.buf, span, EventPosition::WIDTH as i32, &self.owners)?);
            } else {
                let array: ArrayRef = Arc::new(build_event_positions_column(headers.iter().map(|header| header.position), layout)?);
                let col_charge = memory.reserve(array.get_array_memory_size())?;
                self.columns.push(FundedColumn::admit_transport(array, col_charge, None)?);
            }
        }
        Ok(())
    }

    fn append_slab_retry_horizons(&mut self, values: SlabSpan, nulls: Option<SlabSpan>, rows: usize) {
        let vals = ScalarBuffer::<i64>::new(self.buf.slice_with_length(values.0, values.1), 0, rows);
        let null_buf = nulls.map(|span| {
            NullBuffer::new(BooleanBuffer::new(self.buf.slice_with_length(span.0, span.1), 0, rows))
        });
        let array: ArrayRef = Arc::new(Int64Array::new(vals, null_buf));
        self.push_field(static_retry_horizon_field);
        self.columns.push(slab_column(array, &self.owners));
    }

    fn append_evidence<E: EncodedEvent>(
        &mut self, events: &[E], delete_units_bytes: usize, has_retry_horizons: bool,
        retry_horizons: Option<&[Option<Timestamp>]>, memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        if delete_units_bytes > 0 {
            i32::try_from(delete_units_bytes).map_err(invalid)?;
            let mut builder = BinaryBuilder::with_capacity(events.len(), delete_units_bytes);
            for event in events { builder.append_option(event.delete_units()); }
            let array: ArrayRef = Arc::new(builder.finish());
            let col_charge = memory.reserve(array.get_array_memory_size())?;
            self.push_field(static_delete_units_field);
            self.columns.push(FundedColumn::admit_transport(array, col_charge, None)?);
        }
        if let Some(horizons) = retry_horizons {
            let array: ArrayRef = Arc::new(horizons.iter().map(|horizon| horizon.map(|time| time.0)).collect::<Int64Array>());
            let col_charge = memory.reserve(array.get_array_memory_size())?;
            self.push_field(static_retry_horizon_field);
            self.columns.push(FundedColumn::admit_transport(array, col_charge, None)?);
        } else if has_retry_horizons {
            let array: ArrayRef = Arc::new(events.iter().map(|event| event.retry_horizon().map(|horizon| horizon.0)).collect::<Int64Array>());
            let col_charge = memory.reserve(array.get_array_memory_size())?;
            self.push_field(static_retry_horizon_field);
            self.columns.push(FundedColumn::admit_transport(array, col_charge, None)?);
        }
        Ok(())
    }
}

enum SlabPutColumn {
    Ready(ArrayRef),
    Null,
    Binary { offsets: SlabSpan, data: SlabSpan, nulls: Option<SlabSpan> },
    Utf8 { offsets: SlabSpan, data: SlabSpan, nulls: Option<SlabSpan> },
    FixedSizeBinary { width: i32, span: SlabSpan, nulls: Option<SlabSpan> },
    Boolean { values: SlabSpan, nulls: Option<SlabSpan> },
    I64 { span: SlabSpan, nulls: Option<SlabSpan> },
    F64 { span: SlabSpan, nulls: Option<SlabSpan> },
    Timestamp { span: SlabSpan, timezone: Option<Arc<str>>, nulls: Option<SlabSpan> },
    ListBinary { list_offsets: SlabSpan, child_offsets: SlabSpan, data: SlabSpan, nulls: Option<SlabSpan>, nullable_item: bool },
}

fn slab_null_buffer(buf: &Buffer, nulls: Option<SlabSpan>, rows: usize) -> Option<NullBuffer> {
    nulls.map(|span| NullBuffer::new(BooleanBuffer::new(buf.slice_with_length(span.0, span.1), 0, rows)))
}

fn try_pack_put_column_in_slab<E: EncodedEvent>(
    slab: &mut EventSlab,
    documents: &[&E],
    col_idx: usize,
    name: &str,
    ty: &LogicalType,
    budget: usize,
) -> Result<Option<SlabPutColumn>> {
    use rtdb_storage_encoding::logical::{ListKind, TimeUnit};
    if documents.is_empty() || documents.iter().any(|doc| doc.put_column(name).is_some()) {
        return Ok(None);
    }
    let rows = documents.len();
    let allow_null = matches!(ty, LogicalType::Maybe(_));
    let inner = match ty {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    };
    match inner {
        LogicalType::Null => {
            for doc in documents {
                if !matches!(doc.put_cell_at(col_idx, name, ty)?.as_ref(), Value::Null) { return Ok(None); }
            }
            Ok(Some(SlabPutColumn::Null))
        }
        LogicalType::Scalar(ScalarType::Binary) => {
            let mut total = 0usize;
            let mut any_null = false;
            let mut cells = Vec::with_capacity(rows);
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                match cell.as_ref() {
                    Value::Binary(bytes) => {
                        let Some(next) = slab_step::grown(total, bytes.len(), PAYLOAD_LIMIT) else { return Ok(None); };
                        total = next;
                    }
                    Value::Null if allow_null => any_null = true,
                    _ => return Ok(None),
                }
                cells.push(cell);
            }
            if !slab_step::admits(slab.len(), Slots::Words(rows.saturating_add(1)), total, any_null.then_some(rows), budget) { return Ok(None); }
            let nulls = any_null.then(|| {
                slab.push_bitmap(rows, |i| cells.get(i).is_some_and(|c| !matches!(c.as_ref(), Value::Null)))
            });
            slab.align(4);
            let off_start = slab.bytes.len();
            slab.bytes.extend_from_slice(&0i32.to_ne_bytes());
            let mut cur = 0i32;
            for cell in &cells {
                if let Value::Binary(bytes) = cell.as_ref() {
                    cur += bytes.len() as i32;
                }
                slab.bytes.extend_from_slice(&cur.to_ne_bytes());
            }
            let offsets = batch_step::slab_span(off_start, slab.bytes.len());
            let data_start = slab.bytes.len();
            for cell in &cells {
                if let Value::Binary(bytes) = cell.as_ref() {
                    slab.bytes.extend_from_slice(bytes);
                }
            }
            let data = batch_step::slab_span(data_start, slab.bytes.len());
            Ok(Some(SlabPutColumn::Binary { offsets, data, nulls }))
        }
        LogicalType::Scalar(ScalarType::Utf8) => {
            let mut total = 0usize;
            let mut any_null = false;
            let mut cells = Vec::with_capacity(rows);
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                match cell.as_ref() {
                    Value::Utf8(s) => {
                        let Some(next) = slab_step::grown(total, s.len(), PAYLOAD_LIMIT) else { return Ok(None); };
                        total = next;
                    }
                    Value::Null if allow_null => any_null = true,
                    _ => return Ok(None),
                }
                cells.push(cell);
            }
            if !slab_step::admits(slab.len(), Slots::Words(rows.saturating_add(1)), total, any_null.then_some(rows), budget) { return Ok(None); }
            let nulls = any_null.then(|| {
                slab.push_bitmap(rows, |i| cells.get(i).is_some_and(|c| !matches!(c.as_ref(), Value::Null)))
            });
            slab.align(4);
            let off_start = slab.bytes.len();
            slab.bytes.extend_from_slice(&0i32.to_ne_bytes());
            let mut cur = 0i32;
            for cell in &cells {
                if let Value::Utf8(s) = cell.as_ref() {
                    cur += s.len() as i32;
                }
                slab.bytes.extend_from_slice(&cur.to_ne_bytes());
            }
            let offsets = batch_step::slab_span(off_start, slab.bytes.len());
            let data_start = slab.bytes.len();
            for cell in &cells {
                if let Value::Utf8(s) = cell.as_ref() {
                    slab.bytes.extend_from_slice(s.as_bytes());
                }
            }
            let data = batch_step::slab_span(data_start, slab.bytes.len());
            Ok(Some(SlabPutColumn::Utf8 { offsets, data, nulls }))
        }
        LogicalType::Scalar(ScalarType::FixedSizeBinary(width)) => {
            let Ok(width_usize) = usize::try_from(*width) else { return Ok(None); };
            let Some(total) = rows.checked_mul(width_usize).and_then(|bytes| slab_step::grown(0, bytes, PAYLOAD_LIMIT)) else { return Ok(None); };
            let mut any_null = false;
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                match cell.as_ref() {
                    Value::FixedSizeBinary(bytes) if bytes.len() == width_usize => {}
                    Value::Null if allow_null => any_null = true,
                    _ => return Ok(None),
                }
            }
            if !slab_step::admits(slab.len(), Slots::None, total, any_null.then_some(rows), budget) { return Ok(None); }
            let nulls = any_null.then(|| {
                slab.push_bitmap(rows, |i| documents.get(i).and_then(|d| d.put_cell_at(col_idx, name, ty).ok()).is_some_and(|c| !matches!(c.as_ref(), Value::Null)))
            });
            let start = slab.bytes.len();
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                match cell.as_ref() {
                    Value::FixedSizeBinary(bytes) => slab.bytes.extend_from_slice(bytes),
                    Value::Null => slab.bytes.extend_zeros(width_usize),
                    _ => return Ok(None),
                }
            }
            Ok(Some(SlabPutColumn::FixedSizeBinary { width: *width, span: batch_step::slab_span(start, slab.bytes.len()), nulls }))
        }
        LogicalType::Scalar(ScalarType::Bool) => {
            let mut any_null = false;
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                match cell.as_ref() {
                    Value::Bool(_) => {}
                    Value::Null if allow_null => any_null = true,
                    _ => return Ok(None),
                }
            }
            if !slab_step::admits(slab.len(), Slots::None, slab_step::bitmap_bytes(rows), any_null.then_some(rows), budget) { return Ok(None); }
            let nulls = any_null.then(|| {
                slab.push_bitmap(rows, |i| documents.get(i).and_then(|d| d.put_cell_at(col_idx, name, ty).ok()).is_some_and(|c| !matches!(c.as_ref(), Value::Null)))
            });
            let values = slab.push_bitmap(rows, |i| {
                documents.get(i).and_then(|d| d.put_cell_at(col_idx, name, ty).ok()).is_some_and(|c| matches!(c.as_ref(), Value::Bool(true)))
            });
            Ok(Some(SlabPutColumn::Boolean { values, nulls }))
        }
        LogicalType::Scalar(ScalarType::I64) => {
            let mut any_null = false;
            let mut values = Vec::with_capacity(rows);
            let mut valid = Vec::new();
            for (idx, doc) in documents.iter().enumerate() {
                match doc.put_cell_at(col_idx, name, ty)?.as_ref() {
                    Value::I64(v) => {
                        values.push(*v);
                        if any_null { valid.push(true); }
                    }
                    Value::Null if allow_null => {
                        if !any_null {
                            valid.reserve(rows);
                            valid.resize(idx, true);
                            any_null = true;
                        }
                        values.push(0);
                        valid.push(false);
                    }
                    _ => return Ok(None),
                }
            }
            if !slab_step::admits(slab.len(), Slots::Longs(rows), 0, any_null.then_some(rows), budget) { return Ok(None); }
            let nulls = any_null.then(|| slab.push_bitmap(rows, |i| valid.get(i).copied().unwrap_or(false)));
            slab.align(8);
            let start = slab.bytes.len();
            for v in values {
                slab.bytes.extend_from_slice(&v.to_ne_bytes());
            }
            Ok(Some(SlabPutColumn::I64 { span: batch_step::slab_span(start, slab.bytes.len()), nulls }))
        }
        LogicalType::Scalar(ScalarType::F64) => {
            let mut any_null = false;
            let mut values = Vec::with_capacity(rows);
            let mut valid = Vec::new();
            for (idx, doc) in documents.iter().enumerate() {
                match doc.put_cell_at(col_idx, name, ty)?.as_ref() {
                    Value::F64(v) => {
                        values.push(*v);
                        if any_null { valid.push(true); }
                    }
                    Value::Null if allow_null => {
                        if !any_null {
                            valid.reserve(rows);
                            valid.resize(idx, true);
                            any_null = true;
                        }
                        values.push(0.0);
                        valid.push(false);
                    }
                    _ => return Ok(None),
                }
            }
            if !slab_step::admits(slab.len(), Slots::Longs(rows), 0, any_null.then_some(rows), budget) { return Ok(None); }
            let nulls = any_null.then(|| slab.push_bitmap(rows, |i| valid.get(i).copied().unwrap_or(false)));
            slab.align(8);
            let start = slab.bytes.len();
            for v in values {
                slab.bytes.extend_from_slice(&v.to_ne_bytes());
            }
            Ok(Some(SlabPutColumn::F64 { span: batch_step::slab_span(start, slab.bytes.len()), nulls }))
        }
        LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone }) => {
            let mut any_null = false;
            let mut values = Vec::with_capacity(rows);
            let mut valid = Vec::new();
            for (idx, doc) in documents.iter().enumerate() {
                match doc.put_cell_at(col_idx, name, ty)?.as_ref() {
                    Value::Timestamp { unit: TimeUnit::Microsecond, timezone: tz, value, .. } if tz == timezone => {
                        values.push(*value);
                        if any_null { valid.push(true); }
                    }
                    Value::Null if allow_null => {
                        if !any_null {
                            valid.reserve(rows);
                            valid.resize(idx, true);
                            any_null = true;
                        }
                        values.push(0);
                        valid.push(false);
                    }
                    _ => return Ok(None),
                }
            }
            if !slab_step::admits(slab.len(), Slots::Longs(rows), 0, any_null.then_some(rows), budget) { return Ok(None); }
            let nulls = any_null.then(|| slab.push_bitmap(rows, |i| valid.get(i).copied().unwrap_or(false)));
            slab.align(8);
            let start = slab.bytes.len();
            for v in values {
                slab.bytes.extend_from_slice(&v.to_ne_bytes());
            }
            Ok(Some(SlabPutColumn::Timestamp {
                span: batch_step::slab_span(start, slab.bytes.len()),
                timezone: timezone.as_deref().map(Arc::from),
                nulls,
            }))
        }
        LogicalType::List { kind: ListKind::List | ListKind::Set, element }
            if match element.as_ref() {
                LogicalType::Scalar(ScalarType::Binary) => true,
                LogicalType::Maybe(inner) => matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Binary)),
                _ => false,
            } =>
        {
            let nullable_item = matches!(element.as_ref(), LogicalType::Maybe(_));
            fn binary_list_len(val: &Value) -> Option<usize> {
                match val {
                    Value::List(list) => Some(list.len()),
                    Value::Set(items) => Some(items.len()),
                    _ => None,
                }
            }
            fn binary_list_item(val: &Value, index: usize) -> Option<&[u8]> {
                match val {
                    Value::List(list) => list.view().binary(index),
                    Value::Set(items) => match items.get(index) {
                        Some(Value::Binary(bytes)) => Some(bytes.as_slice()),
                        _ => None,
                    },
                    _ => None,
                }
            }
            let mut total_items = 0usize;
            let mut total_bytes = 0usize;
            let mut any_null = false;
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                if allow_null && matches!(cell.as_ref(), Value::Null) {
                    any_null = true;
                    continue;
                }
                let Some(len) = binary_list_len(cell.as_ref()) else { return Ok(None) };
                let Some(next_items) = slab_step::grown(total_items, len, i32::MAX as usize) else {
                    return Ok(None);
                };
                total_items = next_items;
                for idx in 0..len {
                    let Some(bytes) = binary_list_item(cell.as_ref(), idx) else { return Ok(None) };
                    let Some(next_bytes) = slab_step::grown(total_bytes, bytes.len(), PAYLOAD_LIMIT) else {
                        return Ok(None);
                    };
                    total_bytes = next_bytes;
                }
            }
            if !slab_step::admits(slab.len(), Slots::Words(rows.saturating_add(total_items).saturating_add(2)), total_bytes, any_null.then_some(rows), budget) { return Ok(None); }
            let nulls = any_null.then(|| {
                slab.push_bitmap(rows, |i| documents.get(i).and_then(|d| d.put_cell_at(col_idx, name, ty).ok()).is_some_and(|c| !matches!(c.as_ref(), Value::Null)))
            });
            slab.align(4);
            let list_off_start = slab.bytes.len();
            slab.bytes.extend_from_slice(&0i32.to_ne_bytes());
            let mut item_cur = 0i32;
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                if let Some(len) = binary_list_len(cell.as_ref()) {
                    item_cur += len as i32;
                }
                slab.bytes.extend_from_slice(&item_cur.to_ne_bytes());
            }
            let list_offsets = batch_step::slab_span(list_off_start, slab.bytes.len());
            let child_off_start = slab.bytes.len();
            slab.bytes.extend_from_slice(&0i32.to_ne_bytes());
            let mut byte_cur = 0i32;
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                if let Some(len) = binary_list_len(cell.as_ref()) {
                    for idx in 0..len {
                        let Some(bytes) = binary_list_item(cell.as_ref(), idx) else { return Ok(None) };
                        byte_cur += bytes.len() as i32;
                        slab.bytes.extend_from_slice(&byte_cur.to_ne_bytes());
                    }
                }
            }
            let child_offsets = batch_step::slab_span(child_off_start, slab.bytes.len());
            let data_start = slab.bytes.len();
            for doc in documents {
                let cell = doc.put_cell_at(col_idx, name, ty)?;
                if let Some(len) = binary_list_len(cell.as_ref()) {
                    for idx in 0..len {
                        let Some(bytes) = binary_list_item(cell.as_ref(), idx) else { return Ok(None) };
                        slab.bytes.extend_from_slice(bytes);
                    }
                }
            }
            let data = batch_step::slab_span(data_start, slab.bytes.len());
            Ok(Some(SlabPutColumn::ListBinary { list_offsets, child_offsets, data, nulls, nullable_item }))
        }
        _ => Ok(None),
    }
}

fn materialize_slab_put_column(col: SlabPutColumn, buf: &Buffer, rows: usize) -> Result<ArrayRef> {
    match col {
        SlabPutColumn::Ready(array) => Ok(array),
        SlabPutColumn::Null => Ok(Arc::new(NullArray::new(rows))),
        SlabPutColumn::Binary { offsets, data, nulls } => {
            let off = OffsetBuffer::new(ScalarBuffer::<i32>::new(buf.slice_with_length(offsets.0, offsets.1), 0, rows + 1));
            let arr = BinaryArray::try_new(off, buf.slice_with_length(data.0, data.1), slab_null_buffer(buf, nulls, rows)).map_err(invalid)?;
            Ok(Arc::new(arr))
        }
        SlabPutColumn::Utf8 { offsets, data, nulls } => {
            let off = OffsetBuffer::new(ScalarBuffer::<i32>::new(buf.slice_with_length(offsets.0, offsets.1), 0, rows + 1));
            let arr = StringArray::try_new(off, buf.slice_with_length(data.0, data.1), slab_null_buffer(buf, nulls, rows)).map_err(invalid)?;
            Ok(Arc::new(arr))
        }
        SlabPutColumn::FixedSizeBinary { width, span, nulls } => {
            let arr = FixedSizeBinaryArray::try_new(width, buf.slice_with_length(span.0, span.1), slab_null_buffer(buf, nulls, rows)).map_err(invalid)?;
            Ok(Arc::new(arr))
        }
        SlabPutColumn::Boolean { values, nulls } => {
            let bits = BooleanBuffer::new(buf.slice_with_length(values.0, values.1), 0, rows);
            Ok(Arc::new(BooleanArray::new(bits, slab_null_buffer(buf, nulls, rows))))
        }
        SlabPutColumn::I64 { span, nulls } => {
            let vals = ScalarBuffer::<i64>::new(buf.slice_with_length(span.0, span.1), 0, rows);
            Ok(Arc::new(Int64Array::new(vals, slab_null_buffer(buf, nulls, rows))))
        }
        SlabPutColumn::F64 { span, nulls } => {
            let vals = ScalarBuffer::<f64>::new(buf.slice_with_length(span.0, span.1), 0, rows);
            Ok(Arc::new(Float64Array::new(vals, slab_null_buffer(buf, nulls, rows))))
        }
        SlabPutColumn::Timestamp { span, timezone, nulls } => {
            let vals = ScalarBuffer::<i64>::new(buf.slice_with_length(span.0, span.1), 0, rows);
            Ok(Arc::new(TimestampMicrosecondArray::new(vals, slab_null_buffer(buf, nulls, rows)).with_timezone_opt(timezone)))
        }
        SlabPutColumn::ListBinary { list_offsets, child_offsets, data, nulls, nullable_item } => {
            let list_off = OffsetBuffer::new(ScalarBuffer::<i32>::new(
                buf.slice_with_length(list_offsets.0, list_offsets.1), 0, rows + 1,
            ));
            let child_off_len = child_offsets.1 / std::mem::size_of::<i32>();
            let child_off = OffsetBuffer::new(ScalarBuffer::<i32>::new(
                buf.slice_with_length(child_offsets.0, child_offsets.1), 0, child_off_len,
            ));
            let child = Arc::new(BinaryArray::try_new(child_off, buf.slice_with_length(data.0, data.1), None).map_err(invalid)?);
            let item_field = if nullable_item { static_list_nullable_binary_item_field() } else { static_list_binary_item_field() };
            let list = ListArray::try_new(item_field, list_off, child, slab_null_buffer(buf, nulls, rows)).map_err(invalid)?;
            Ok(Arc::new(list))
        }
    }
}

const INLINE_PUT_COLUMNS: usize = 12;

enum SlabPutColumns {
    Inline {
        items: [Option<SlabPutColumn>; INLINE_PUT_COLUMNS],
        len: usize,
    },
    Heap(Vec<SlabPutColumn>),
}

impl SlabPutColumns {
    fn with_capacity(cap: usize) -> Self {
        if cap <= INLINE_PUT_COLUMNS {
            Self::Inline { items: [const { None }; INLINE_PUT_COLUMNS], len: 0 }
        } else {
            Self::Heap(Vec::with_capacity(cap))
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len,
            Self::Heap(vec) => vec.len(),
        }
    }

    fn push(&mut self, col: SlabPutColumn) {
        match self {
            Self::Inline { items, len } => {
                if let Some(slot) = items.get_mut(*len) {
                    *slot = Some(col);
                    *len += 1;
                } else {
                    let mut vec = Vec::with_capacity(INLINE_PUT_COLUMNS + 4);
                    for slot in items.iter_mut() {
                        if let Some(existing) = slot.take() {
                            vec.push(existing);
                        }
                    }
                    vec.push(col);
                    *self = Self::Heap(vec);
                }
            }
            Self::Heap(vec) => vec.push(col),
        }
    }

    fn materialize_all(self, buf: &Buffer, put_len: usize) -> Result<Vec<ArrayRef>> {
        let mut arrays = Vec::with_capacity(self.len());
        match self {
            Self::Inline { mut items, len } => {
                for slot in items.iter_mut().take(len) {
                    if let Some(col) = slot.take() {
                        arrays.push(materialize_slab_put_column(col, buf, put_len)?);
                    }
                }
            }
            Self::Heap(vec) => {
                for col in vec {
                    arrays.push(materialize_slab_put_column(col, buf, put_len)?);
                }
            }
        }
        Ok(arrays)
    }
}

struct PackedPutSpec {
    fields: Fields,
    columns: SlabPutColumns,
    from_template: bool,
}

fn template_op_parts(template_schema: Option<&SchemaRef>) -> (Option<&UnionFields>, Option<&Fields>) {
    let Some(schema) = template_schema else { return (None, None); };
    let Ok(op_field) = schema.field_with_name("op") else { return (None, None); };
    let DataType::Union(uf, _) = op_field.data_type() else { return (None, None); };
    let put_fields = uf.iter().find_map(|(_, f)| {
        if f.name() == "put"
            && let DataType::Struct(sf) = f.data_type()
        {
            Some(sf)
        } else {
            None
        }
    });
    (Some(uf), put_fields)
}

fn field_matches_logical_type(field: &FieldRef, name: &str, ty: &LogicalType) -> bool {
    if field.name() != name {
        return false;
    }
    let (nullable, inner) = match ty {
        LogicalType::Maybe(inner) => (true, inner.as_ref()),
        other => (false, other),
    };
    if field.metadata().is_empty() && field.is_nullable() == nullable {
        match (inner, field.data_type()) {
            (LogicalType::Scalar(ScalarType::Binary), DataType::Binary)
            | (LogicalType::Scalar(ScalarType::Utf8), DataType::Utf8)
            | (LogicalType::Scalar(ScalarType::Bool), DataType::Boolean)
            | (LogicalType::Scalar(ScalarType::I64), DataType::Int64)
            | (LogicalType::Scalar(ScalarType::F64), DataType::Float64) => return true,
            (LogicalType::Scalar(ScalarType::FixedSizeBinary(w)), DataType::FixedSizeBinary(fw)) => {
                return i32::try_from(*w).ok() == Some(*fw);
            }
            (
                LogicalType::Scalar(ScalarType::Timestamp { unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond, timezone }),
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, ftz),
            ) => {
                return timezone.as_deref() == ftz.as_deref();
            }
            (
                LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element },
                DataType::List(item),
            ) if item.name() == "$data$" && item.metadata().is_empty() => {
                match element.as_ref() {
                    LogicalType::Scalar(ScalarType::Binary) => {
                        return *item.data_type() == DataType::Binary && !item.is_nullable();
                    }
                    LogicalType::Maybe(e) if matches!(e.as_ref(), LogicalType::Scalar(ScalarType::Binary)) => {
                        return *item.data_type() == DataType::Binary && item.is_nullable();
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    put_column_field(name, ty).is_ok_and(|expected| Arc::ptr_eq(&expected, field) || expected.as_ref() == field.as_ref())
}

fn pack_put_columns_in_slab<E: EncodedEvent>(
    slab: &mut EventSlab,
    documents: &[&E],
    fields: &StructFields<LogicalType>,
    copy: bool,
    memory: &Arc<MemoryBudget>,
    slab_budget: usize,
    template_put_fields: Option<&Fields>,
) -> Result<PackedPutSpec> {
    if documents.iter().any(|doc| !doc.put_within(fields)) {
        return Err(Anomaly::from_code(rtdb_columnar::errors::COLUMN_TYPE_MISMATCH, "Document has a field outside its declared layout"));
    }
    let reuse_template = template_put_fields.is_some_and(|tf| {
        tf.len() == fields.len()
            && tf.iter().zip(fields.iter()).all(|(f, (name, ty))| field_matches_logical_type(f, name, ty))
    });
    let mut columns = SlabPutColumns::with_capacity(fields.len());
    if let Some(tf) = template_put_fields.filter(|_| reuse_template) {
        for (col_idx, ((name, ty), field)) in fields.iter().zip(tf.iter()).enumerate() {
            let col = match try_pack_put_column_in_slab(slab, documents, col_idx, name, ty, slab_budget)? {
                Some(packed) => packed,
                None => SlabPutColumn::Ready(build_single_put_column(documents, name, field, ty, copy, Some(memory))?),
            };
            columns.push(col);
        }
        return Ok(PackedPutSpec { fields: tf.clone(), columns, from_template: true });
    }
    let mut schema = Vec::with_capacity(fields.len());
    for (col_idx, (name, ty)) in fields.iter().enumerate() {
        let field = put_column_field(name, ty)?;
        let col = match try_pack_put_column_in_slab(slab, documents, col_idx, name, ty, slab_budget)? {
            Some(packed) => packed,
            None => SlabPutColumn::Ready(build_single_put_column(documents, name, &field, ty, copy, Some(memory))?),
        };
        schema.push(field);
        columns.push(col);
    }
    Ok(PackedPutSpec { fields: schema.into(), columns, from_template: false })
}

#[allow(clippy::too_many_arguments)]
fn finish_funded_op_children(
    packed_put: Option<PackedPutSpec>,
    put_len: usize,
    buf: &Buffer,
    counts: &LegCounts, redacted_leg: bool,
    template_op_fields: Option<&UnionFields>,
) -> Result<(UnionFields, Vec<ArrayRef>, bool)> {
    let nulls = |count: i32| {
        if count == 0 {
            return Ok(static_empty_null_array());
        }
        usize::try_from(count)
            .map(|count| Arc::new(NullArray::new(count)) as ArrayRef)
            .map_err(invalid)
    };
    let has_put = packed_put.is_some();
    let redacted = counts.held(Leg::Redacted);
    let include_redacted = batch_step::include_redacted_leg(redacted, redacted_leg);
    let expected_legs = 2 + usize::from(has_put) + usize::from(include_redacted);
    let mut op_children: Vec<ArrayRef> = Vec::with_capacity(expected_legs);
    op_children.push(nulls(counts.held(Leg::Delete))?);
    op_children.push(nulls(counts.held(Leg::Erase))?);
    let mut reused_put_fields = false;
    let put_type = packed_put.map(|spec| -> Result<DataType> {
        reused_put_fields = spec.from_template;
        let arrays = spec.columns.materialize_all(buf, put_len)?;
        let documents = build_struct_array_owned(spec.fields, arrays, put_len, None)?;
        let data_type = documents.data_type().clone();
        op_children.push(documents);
        Ok(data_type)
    }).transpose()?;
    if include_redacted {
        op_children.push(nulls(redacted)?);
    }
    let matched_template = template_op_fields.filter(|uf| {
        (!has_put || reused_put_fields)
            && uf.len() == expected_legs
            && uf.iter().any(|(_, f)| f.name() == "put") == has_put
            && uf.iter().any(|(_, f)| f.name() == "redacted") == include_redacted
    });
    let (op_fields, reused_op_fields) = if let Some(uf) = matched_template {
        (uf.clone(), true)
    } else {
        (operation_fields(put_type, include_redacted), false)
    };
    Ok((op_fields, op_children, reused_op_fields))
}

#[allow(clippy::too_many_arguments)]
fn template_schema_matches(
    template: &SchemaRef,
    reused_op_fields: bool,
    has_recency: bool,
    has_keys: bool,
    has_commits: bool,
    has_origins: bool,
    pos_layout: Option<EventPositionLayout>,
    has_delete_units: bool,
    has_retry_horizons: bool,
) -> bool {
    let expected: [Option<&str>; 12] = [
        Some("_iid"),
        Some("_system_from"),
        Some("_valid_from"),
        Some("_valid_to"),
        Some("op"),
        has_recency.then_some("_recency"),
        has_keys.then_some(crate::event_columns::ENTITY_KEY_FIELD),
        has_commits.then_some(crate::event_columns::COMMIT_POSITION_FIELD),
        has_origins.then_some(EVENT_ORIGIN_FIELD),
        pos_layout.and_then(static_position_field).map(|_| EVENT_POSITION_FIELD),
        has_delete_units.then_some(DELETE_UNITS_FIELD),
        has_retry_horizons.then_some(RETRY_HORIZON_FIELD),
    ];
    let fields = template.fields();
    let same = expected.iter().flatten().zip(fields.iter()).take_while(|&(name, field)| field.name() == *name).count();
    let mixed = pos_layout == Some(EventPositionLayout::Mixed);
    let positions = fields.iter().filter(|field| field.name() == EVENT_POSITION_FIELD).all(|field| field.is_nullable() == mixed);
    batch_step::keeps_schema(
        reused_op_fields, template.metadata().is_empty(), positions, expected.iter().flatten().count(), fields.len(), same,
    )
}

fn place_events_counts<'a, E: EncodedEvent>(
    events: &'a [E], has_put: bool, positions: Option<EventPositionLayout>,
    single_put: &mut Option<&'a E>, puts: &mut Vec<&'a E>,
) -> Result<(Vec<EventHeader>, LegCounts)> {
    let mut headers = Vec::with_capacity(events.len());
    let mut counts = LegCounts::new(has_put);
    let use_single = events.len() == 1;
    for event in events {
        let header = event.header();
        if positions == Some(EventPositionLayout::Mixed) && !page_rules::is_identified(header.position.is_some(), event.origin().is_some()) {
            return Err(invalid("A missing event position in a mixed page requires an event origin"));
        }
        EventBatch::require_redacted_position(header.op, event.origin(), header.position, header.valid_time)?;
        counts.place(op_leg(header.op)).map_err(map_unplaced_error)?;
        if header.op == EventOp::Put {
            if use_single {
                *single_put = Some(event);
            } else {
                puts.push(event);
            }
        }
        headers.push(header);
    }
    Ok((headers, counts))
}

fn funded_slab_layout<E: EncodedEvent>(
    events: &[E], headers: &[EventHeader], positions: Option<EventPositionLayout>,
) -> Result<(SlabLayout, bool, bool, Option<EventPositionLayout>)> {
    let has_entity_keys = events.iter().any(|event| event.entity_key().is_some());
    let has_commit_positions = batch_step::needs_commit_column(has_entity_keys, headers.iter().any(|header| header.commit_position != 0));
    let has_origins = events.iter().any(|event| event.origin().is_some());
    let all_origins = has_origins && events.iter().all(|event| event.origin().is_some());
    let pos_layout = funded_position_layout(headers, positions)?;
    let layout = SlabLayout {
        commits: has_commit_positions,
        origins: all_origins,
        positions: matches!(pos_layout, Some(EventPositionLayout::Positioned)),
    };
    Ok((layout, has_entity_keys, has_origins, pos_layout))
}

#[allow(clippy::too_many_arguments)]
fn funded_event_batch_with_recency<E: EncodedEvent>(
    events: &[E], put_fields: Option<&StructFields<LogicalType>>, recency: bool, copy: bool,
    memory: &Arc<MemoryBudget>, redacted_leg: bool, positions: Option<EventPositionLayout>,
    charge: Arc<MemoryReservation>, metadata: usize, shared: Option<&EventSchema>,
) -> Result<FundedBatch> {
    funded_event_batch_with_recency_and_shared(
        events, put_fields, recency, copy, memory, redacted_leg, positions, None, None, shared, None, charge, metadata, true,
    ).map(|(batch, _)| batch)
}

#[allow(clippy::too_many_arguments)]
fn funded_event_batch_with_recency_and_shared<E: EncodedEvent>(
    events: &[E], put_fields: Option<&StructFields<LogicalType>>, recency: bool, copy: bool,
    memory: &Arc<MemoryBudget>, redacted_leg: bool, positions: Option<EventPositionLayout>,
    retry_horizons: Option<&[Option<Timestamp>]>, template_schema: Option<&SchemaRef>,
    shared: Option<&EventSchema>,
    shared_time: Option<(Timestamp, &FundedColumn)>,
    mut charge: Arc<MemoryReservation>, metadata: usize, settle_charge: bool,
) -> Result<(FundedBatch, Vec<EventHeader>)> {
    let rows = events.len();
    let put_fields = put_fields.filter(|fields| !fields.is_empty() || events.iter().any(|event| event.header().op == EventOp::Put));
    let has_put = put_fields.is_some();
    let mut single_put: Option<&E> = None;
    let mut puts_vec = Vec::with_capacity(if has_put && rows > 1 { rows } else { 0 });
    let (headers, counts) = place_events_counts(events, has_put, positions, &mut single_put, &mut puts_vec)?;
    let puts: &[&E] = match &single_put {
        Some(event) => std::slice::from_ref(event),
        None => puts_vec.as_slice(),
    };
    let recencies = collect_event_recencies(events)?;
    let empty_recency = batch_step::needs_empty_recency_column(recency, rows == 0);
    let (layout, has_keys, has_origins, pos_layout) = funded_slab_layout(events, &headers, positions)?;
    let delete_units_bytes = if counts.held(Leg::Delete) == 0 { 0 } else { delete_unit_bytes(events)? };
    let has_retry_horizons = retry_horizons.is_some() || events.iter().any(|event| event.retry_horizon().is_some());
    let put_extra = put_fields.map_or(0, |fields| estimate_slab_put_bytes(puts, fields))
        .saturating_add(if has_retry_horizons { rows.saturating_mul(9).saturating_add(16) } else { 0 });
    let mut slab = layout.allocate_with_extra(rows, true, recencies.is_some(), put_extra);
    let spans = slab.pack_headers_from_ops(
        &headers, recencies.as_deref(), has_put,
        &layout, events.iter().filter_map(EncodedEvent::origin),
        shared_time.map(|(ts, _)| ts),
    )?;
    let effective_template_schema = shared.map(|s| &s.schema).or(template_schema);
    let (template_op_fields, template_put_fields) = match shared {
        Some(s) => (Some(&s.operations), Some(&s.columns)),
        None => template_op_parts(template_schema),
    };
    let slab_budget = charge.bytes().saturating_sub(metadata);
    let packed_put = put_fields
        .map(|fields| pack_put_columns_in_slab(&mut slab, puts, fields, copy, memory, slab_budget, template_put_fields))
        .transpose()?;
    let slab_keys = if has_keys { slab.try_pack_entity_keys(events, slab_budget) } else { None };
    let slab_retry_horizons = if has_retry_horizons {
        slab.try_pack_retry_horizons(events, retry_horizons, slab_budget)
    } else {
        None
    };
    let slab_bytes = metadata.checked_add(slab.len()).ok_or_else(event_size)?;
    if settle_charge {
        sole_grant(&mut charge)?.settle_to(slab_bytes)?;
    } else if slab_bytes > charge.bytes() {
        return Err(invalid("Pre-reserved compact slab charge too small"));
    }
    let (buf, owner) = slab.finish(charge);
    let shared_owners = slab_owners(&owner);
    let (op_fields, op_child_datas, reused_op_fields) = finish_funded_op_children(
        packed_put, puts.len(), &buf, &counts, redacted_leg, template_op_fields,
    )?;
    let kept = effective_template_schema.filter(|tpl| {
        template_schema_matches(
            tpl,
            reused_op_fields,
            spans.recency.is_some() || empty_recency,
            has_keys,
            spans.commits.is_some(),
            has_origins,
            pos_layout,
            delete_units_bytes > 0,
            has_retry_horizons,
        )
    });
    let extra_cols = usize::from(has_keys)
        + usize::from(spans.commits.is_some())
        + usize::from(has_origins)
        + usize::from(pos_layout.and_then(static_position_field).is_some())
        + usize::from(delete_units_bytes > 0)
        + usize::from(has_retry_horizons);
    let mut batch = FundedHeaders::from_slab(
        buf, shared_owners, &spans, rows, op_fields, op_child_datas, empty_recency, kept.cloned(),
        shared_time.map(|(_, col)| col), extra_cols,
    )?;
    if let Some((offsets, data)) = slab_keys {
        batch.append_slab_keys(offsets, data, rows)?;
    } else if has_keys {
        batch.append_keys(build_entity_keys_column(events, Some(memory))?, memory)?;
    }
    batch.append_commits(&spans, rows);
    batch.append_coordinates(events, &headers, &spans, has_origins, pos_layout, memory)?;
    if let Some((values, nulls)) = slab_retry_horizons {
        batch.append_evidence(events, delete_units_bytes, false, None, memory)?;
        batch.append_slab_retry_horizons(values, nulls, rows);
    } else {
        batch.append_evidence(events, delete_units_bytes, has_retry_horizons, retry_horizons, memory)?;
    }
    let funded = batch.into_batch(effective_template_schema, rows)?;
    Ok((funded, headers))
}

fn event_charges(rows: usize, put_fields: Option<&StructFields<LogicalType>>, memory: &Arc<MemoryBudget>) -> Result<(Arc<MemoryReservation>, usize)> {
    let metadata = event_schema_bytes(put_fields)?;
    let charge = memory.reserve(batch_step::event_charges_bound(rows, metadata).ok_or_else(event_size)?)?;
    Ok((charge, metadata))
}

fn finish_event_batch(
    batch: RecordBatch,
    mut charge: Arc<MemoryReservation>,
    metadata: usize,
    _memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let schema = batch.schema();
    let op_index = find_field(&schema, "op");
    let mut non_put_bytes = metadata;
    for (index, column) in batch.columns().iter().enumerate() {
        if Some(index) == op_index {
            let union = column.as_union();
            non_put_bytes = non_put_bytes
                .checked_add(union.type_ids().inner().capacity())
                .and_then(|b| b.checked_add(union.offsets().map_or(0, |o| o.inner().capacity())))
                .ok_or_else(event_size)?;
        } else {
            non_put_bytes = non_put_bytes
                .checked_add(column.get_array_memory_size())
                .ok_or_else(event_size)?;
        }
    }
    sole_grant(&mut charge)?.settle_to(non_put_bytes)?;
    FundedBatch::admit_transport(batch, charge, None)
}

fn event_schema_bytes(put_fields: Option<&StructFields<LogicalType>>) -> Result<usize> {
    put_fields.map_or(Ok(4096), |fields| {
        fields.iter().try_fold(4096usize, |bytes, (name, ty)| {
            ty.retained_bytes()?.checked_add(name.len()).and_then(|bytes| bytes.checked_add(256))
                .and_then(|bytes| bytes.checked_mul(8)).and_then(|size| bytes.checked_add(size)).ok_or_else(event_size)
        })
    })
}

pub fn owned_live_event_schema(
    put_fields: &StructFields<LogicalType>, recency: bool, redacted_leg: bool, memory: &Arc<MemoryBudget>,
) -> Result<(Schema, Arc<MemoryReservation>)> {
    let put_fields = Some(put_fields);
    let reservation = memory.reserve(event_schema_bytes(put_fields)?)?;
    let schema = event_schema(put_fields, None, recency, redacted_leg)?;
    Ok((schema, reservation))
}

/// The most memory that the page schema of one table may need, an eighth of the default execution budget. It is the same on
/// every node, so the node that flushes a table can lay out what another node admitted. A plain column needs about 6 KiB.
pub const MAX_LAYOUT_BYTES: usize = 64 << 20;

/// Refuses columns that no page of a table can hold: more union legs, deeper nesting, or a larger schema than the widest
/// layout a flush or a compaction writes them in can carry to a reader.
pub fn require_event_layout(put_fields: &StructFields<LogicalType>, memory: &Arc<MemoryBudget>) -> Result<()> {
    let types = event_schema_bytes(Some(put_fields))?;
    if !batch_step::layout_fits_budget(types, 0, MAX_LAYOUT_BYTES) { return Err(layout_too_large()); }
    let _types = memory.reserve(types)?;
    let schema = event_schema(Some(put_fields), Some(RunEndWidth::I32), true, true)?;
    let layout = rtdb_columnar::ipc::schema_translation_bound(&schema)?;
    if !batch_step::layout_fits_budget(types, layout, MAX_LAYOUT_BYTES) { return Err(layout_too_large()); }
    Ok(())
}

fn layout_too_large() -> Anomaly {
    Anomaly::from_code(crate::errors::LAYOUT_SIZE, format!("The columns of a table need a page schema of more than {MAX_LAYOUT_BYTES} bytes"))
}

pub fn owned_tombstone_batch(
    iids: &FixedSizeBinaryArray, system_time: Timestamp,
    delete_intervals: Option<impl ExactSizeIterator<Item = Result<Interval>>>, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let rows = iids.len();
    if !batch_step::tombstone_inputs_valid(rows, iids.value_length(), iids.null_count(), delete_intervals.as_ref().map(ExactSizeIterator::len)) {
        return Err(invalid("Tombstone IIDs and valid-time bounds disagree"));
    }
    build_tombstone_batch(rows, || {
        FixedSizeBinaryArray::try_new(16, iids.value_data().to_vec().into(), None).map_err(invalid)
    }, system_time, delete_intervals, memory)
}

fn build_tombstone_batch(
    rows: usize, build_iids: impl FnOnce() -> Result<FixedSizeBinaryArray>, system_time: Timestamp,
    delete_intervals: Option<impl ExactSizeIterator<Item = Result<Interval>>>, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let (charge, metadata) = event_charges(rows, None, memory)?;
    let (tag, deletes, erases, from, to) = if let Some(intervals) = delete_intervals {
        let mut from = Vec::with_capacity(rows);
        let mut to = Vec::with_capacity(rows);
        for interval in intervals {
            let interval = interval?;
            from.push(interval.lower().0);
            to.push(interval.upper().0);
        }
        (0, rows, 0, from, to)
    } else {
        (1, 0, rows, vec![Interval::ALL.lower().0; rows], vec![Interval::ALL.upper().0; rows])
    };
    let offsets = (0..rows).map(|offset| i32::try_from(offset).map_err(invalid)).collect::<Result<Vec<_>>>()?;
    let op = UnionArray::try_new(
        operation_fields(None, false), ScalarBuffer::from(vec![tag; rows]),
        Some(ScalarBuffer::from(offsets)), vec![Arc::new(NullArray::new(deletes)), Arc::new(NullArray::new(erases))],
    ).map_err(invalid)?;
    let fields = event_fields(DataType::FixedSizeBinary(16), op.data_type().clone(), false);
    let times = |values| Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC")) as ArrayRef;
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![
        Arc::new(build_iids()?), times(vec![system_time.0; rows]), times(from), times(to), Arc::new(op),
    ]).map_err(invalid)?;
    finish_event_batch(batch, charge, metadata, memory)
}

/// `source_bytes` is the shared source allocation held by the document buffers.
pub fn owned_put_batch(documents: ArrayRef, headers: &[EventHeader], source_bytes: Option<usize>, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    put_batch(documents, None, headers, None, source_bytes, false, memory)
}

/// Stages puts whose document buffers already carry their allocation grants.
/// A compacted document and the event columns receive their own grants.
pub fn funded_put_batch(documents: ArrayRef, headers: &[EventHeader], memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    put_batch(documents, None, headers, None, None, true, memory)
}

/// As [`funded_put_batch`], preserving `documents`'s existing [`FundedColumn`] allocation owners directly.
pub fn funded_put_column_batch(documents: FundedColumn, headers: &[EventHeader], memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let array = Arc::clone(documents.array());
    put_batch(array, Some(documents), headers, None, None, true, memory)
}


fn compact_put_documents(
    documents: ArrayRef, source_bytes: Option<usize>, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Option<Arc<MemoryReservation>>, usize)> {
    let retained = documents.get_array_memory_size().max(source_bytes.unwrap_or_default());
    let field = Field::new("put", documents.data_type().clone(), false);
    let document_layout_bytes = field.size();
    // A value that became null can still lie in its slot, and a slice brings the rows beside it along.
    let hidden = !rtdb_columnar::array_holds_only_rows(documents.as_ref())?;
    let mut selected = batch_step::put_compaction_initial_selected(documents.len()).ok_or_else(event_size)?;
    if batch_step::put_compaction_scan_continues(hidden, selected, retained) {
        selected = measure_put_compaction_bytes(&field, documents.as_ref(), hidden, selected, retained)?;
    }
    // A source record can share one large document buffer across thousands of small puts, so they are compacted;
    // keeping the shared buffer when the copy cannot be funded would hold more memory exactly when there is least.
    let (documents, copy) = if hidden || selected < retained {
        let layout = rtdb_columnar::ipc::schema_translation_bound(&Schema::new(vec![field]))?;
        let scratch = memory.reserve(selected.checked_add(layout).ok_or_else(event_size)?)?;
        let cells = (0..documents.len()).map(|row| Some((0, row))).collect::<Vec<_>>();
        (rtdb_columnar::copy_event_cells(&[documents.as_ref()], &cells)?, Some(scratch))
    } else {
        (documents, None)
    };
    Ok((documents, copy, document_layout_bytes))
}

fn measure_put_compaction_bytes(
    field: &Field, documents: &dyn Array, hidden: bool, mut selected: usize, retained: usize,
) -> Result<usize> {
    for row in 0..documents.len() {
        selected = selected.checked_add(rtdb_columnar::estimate_event_copy_cell_bytes(field, documents, row)?).ok_or_else(event_size)?;
        if !batch_step::put_compaction_scan_continues(hidden, selected, retained) { break; }
    }
    Ok(selected)
}

fn attach_put_keys(batch: RecordBatch, headers: &[EventHeader], keys: Option<BinaryArray>) -> Result<RecordBatch> {
    let Some(keys) = keys else { return Ok(batch); };
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(entity_key_field()));
    fields.push(Arc::new(commit_position_field()));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(keys));
    columns.push(Arc::new(UInt32Array::from_iter_values(headers.iter().map(|header| header.commit_position))));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}

fn build_shared_put_batch(
    put_col: FundedColumn, headers: &[EventHeader], keys: Option<BinaryArray>,
    layout_bytes: usize, mut reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let rows = headers.len();
    let layout = SlabLayout {
        commits: keys.is_some(),
        origins: false,
        positions: funded_position_layout(headers, None)?.is_some(),
    };
    let mut slab = layout.allocate(rows, false, false);
    let _ = i32::try_from(rows).map_err(invalid)?;
    let spans = slab.pack_headers_from_ops(headers, None, true, &layout, std::iter::empty(), None)?;
    let op_fields = operation_fields(Some(put_col.data_type().clone()), false);
    let children = vec![static_empty_null_column(), static_empty_null_column(), put_col];
    let non_put_bytes = layout_bytes.checked_add(slab.len()).ok_or_else(event_size)?;
    sole_grant(&mut reservation)?.settle_to(non_put_bytes)?;
    let (buf, owner) = slab.finish(reservation);
    let shared_owners = slab_owners(&owner);
    let type_ids = ScalarBuffer::<i8>::new(buf.slice_with_length(spans.types.0, spans.types.1), 0, rows);
    let op_offsets = ScalarBuffer::<i32>::new(buf.slice_with_length(spans.offsets.0, spans.offsets.1), 0, rows);
    let op_col = FundedColumn::from_union_with_owners(op_fields, type_ids, Some(op_offsets), children, Arc::clone(&shared_owners))?;
    let extra_cols = usize::from(keys.is_some()) + usize::from(spans.commits.is_some()) + usize::from(spans.positions.is_some());
    let mut batch = FundedHeaders::from_slab_op(buf, shared_owners, &spans, rows, op_col, false, None, None, extra_cols)?;
    if let Some(keys) = keys {
        batch.append_keys(Arc::new(keys), memory)?;
    }
    batch.append_commits(&spans, rows);
    if let Some(span) = spans.positions {
        batch.push_field(|| static_position_field(EventPositionLayout::Positioned).unwrap_or_else(|| Arc::new(event_position_field())));
        batch.columns.push(slab_fixed_binary(&batch.buf, span, EventPosition::WIDTH as i32, &batch.owners)?);
    }
    batch.into_batch(None, rows)
}

fn settle_or_reserve_put(
    copy: Option<Arc<MemoryReservation>>, bound: usize, memory: &Arc<MemoryBudget>,
) -> Result<Arc<MemoryReservation>> {
    match copy {
        Some(mut reservation) => { sole_grant(&mut reservation)?.settle_to(bound)?; Ok(reservation) }
        None => memory.reserve(bound),
    }
}

fn build_put_operations_union(documents: ArrayRef, rows: usize) -> Result<ArrayRef> {
    let fields = operation_fields(Some(documents.data_type().clone()), false);
    let offsets = (0..rows).map(|offset| i32::try_from(offset).map_err(invalid)).collect::<Result<Vec<_>>>()?;
    let operations = UnionArray::try_new(fields, ScalarBuffer::from(vec![2; rows]), Some(ScalarBuffer::from(offsets)),
        vec![Arc::new(NullArray::new(0)), Arc::new(NullArray::new(0)), documents]).map_err(invalid)?;
    Ok(Arc::new(operations))
}

fn validate_put_batch_inputs(documents: &ArrayRef, headers: &[EventHeader], keys: Option<&BinaryArray>) -> Result<()> {
    let all_valid_headers = headers.iter().all(|header| header.op == EventOp::Put && (keys.is_some() || header.commit_position == 0));
    if !batch_step::put_batch_inputs_valid(
        documents.len(), headers.len(), documents.null_count(),
        matches!(documents.data_type(), DataType::Struct(_)), all_valid_headers,
    ) {
        return Err(invalid("Put headers and their Arrow documents disagree"));
    }
    Ok(())
}

fn put_batch(
    documents: ArrayRef, funded_column: Option<FundedColumn>, headers: &[EventHeader], keys: Option<BinaryArray>,
    source_bytes: Option<usize>, funded: bool, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    validate_put_batch_inputs(&documents, headers, keys.as_ref())?;
    let (documents, copy, doc_layout) = compact_put_documents(documents, source_bytes, memory)?;
    let (shared, shared_bytes, layout_bytes, document_bytes) = batch_step::put_batch_shared_plan(
        funded, copy.is_some(), documents.get_array_memory_size(), documents.get_buffer_memory_size(), doc_layout,
    ).ok_or_else(event_size)?;
    // Per-row fixed event columns: 16-byte IID, 3 timestamps, op union tag+offset, optional commit/event positions, alignment slack.
    const EVENT_HEADER_COLUMNS_BYTES: usize = 16
        + 3 * std::mem::size_of::<i64>()
        + std::mem::size_of::<i8>()
        + std::mem::size_of::<i32>()
        + std::mem::size_of::<u32>()
        + std::mem::size_of::<i64>()
        + 16;
    let keys_bytes = keys.as_ref().map_or(0, Array::get_array_memory_size);
    let bound = batch_step::put_batch_header_bound(headers.len(), EVENT_HEADER_COLUMNS_BYTES, document_bytes, keys_bytes, layout_bytes)
        .ok_or_else(event_size)?;
    let mut reservation = settle_or_reserve_put(copy, bound, memory)?;
    if shared {
        let put_col = funded_column.unwrap_or_else(|| FundedColumn::from_funded_copies(documents, []));
        return build_shared_put_batch(put_col, headers, keys, layout_bytes, reservation, memory);
    }
    let operations = build_put_operations_union(documents, headers.len())?;
    let batch = attach_put_keys(event_columns(headers, operations, None, None)?, headers, keys)?;
    let batch = with_event_positions(batch, headers.iter().map(|header| header.position), None)?;
    let retained = batch_step::put_batch_retained_bytes(batch.get_array_memory_size(), shared_bytes, layout_bytes)
        .ok_or_else(event_size)?;
    sole_grant(&mut reservation)?.settle_to(retained)?;
    FundedBatch::admit_transport(batch, reservation, None)
}

fn attach_keyed_columns<E: EncodedEvent>(
    plain: RecordBatch, events: &[E], headers: &[EventHeader], memory: Option<&Arc<MemoryBudget>>,
) -> Result<RecordBatch> {
    let has_entity_keys = events.iter().any(|event| event.entity_key().is_some());
    let has_commit_positions = batch_step::needs_commit_column(has_entity_keys, headers.iter().any(|header| header.commit_position != 0));
    if !has_entity_keys && !has_commit_positions { return Ok(plain); }
    let mut fields = plain.schema().fields().to_vec();
    let mut columns = plain.columns().to_vec();
    if has_entity_keys {
        fields.push(Arc::new(entity_key_field()));
        columns.push(build_entity_keys_column(events, memory)?);
    }
    if has_commit_positions {
        fields.push(Arc::new(commit_position_field()));
        columns.push(Arc::new(UInt32Array::from_iter_values(headers.iter().map(|header| header.commit_position))));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}

fn build_entity_keys_column<E: EncodedEvent>(events: &[E], memory: Option<&Arc<MemoryBudget>>) -> Result<ArrayRef> {
    let bytes = events.iter().try_fold(0usize, |bytes, event| {
        let key = event.entity_key().ok_or_else(|| invalid("A governed page mixed keyed and plain events"))?;
        bytes.checked_add(key.len()).ok_or_else(event_size)
    })?;
    i32::try_from(bytes).map_err(invalid)?;
    let _charge = memory.map(|memory| memory.reserve(bytes)).transpose()?;
    let mut keys = BinaryBuilder::with_capacity(events.len(), bytes);
    for event in events {
        keys.append_value(event.entity_key().ok_or_else(|| invalid("A governed page is missing an entity key"))?);
    }
    Ok(Arc::new(keys.finish()))
}

fn collect_event_recencies<E: EncodedEvent>(events: &[E]) -> Result<Option<Vec<i64>>> {
    events.iter().any(|event| event.recency().is_some()).then(|| {
        events.iter().map(|event| event.recency().map(|time| time.0)
            .ok_or_else(|| invalid("Mixed recency presence in one event batch"))).collect::<Result<Vec<_>>>()
    }).transpose()
}

fn map_unplaced_error(unplaced: Unplaced) -> Anomaly {
    match unplaced {
        Unplaced::NoPutLayout => invalid("Put event has no declared put schema"),
        Unplaced::Full => event_size(),
    }
}

fn resolve_event_put_fields<E: EncodedEvent>(
    put_fields: Option<StructFields<LogicalType>>, events: &[E],
) -> Option<StructFields<LogicalType>> {
    put_fields.filter(|fields| !fields.is_empty() || events.iter().any(|event| event.header().op == EventOp::Put))
}

/// A batch has a `put` leg when it holds a put or declares document columns, as the reference's relation gains one.
fn event_batch<E: EncodedEvent>(events: &[E], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, copy: bool, memory: Option<&Arc<MemoryBudget>>, redacted_leg: bool, positions: Option<EventPositionLayout>) -> Result<RecordBatch> {
    let mut puts = Vec::new();
    let put_fields = resolve_event_put_fields(put_fields, events);
    let (placed, headers) = place_events(events, put_fields.is_some(), positions, &mut puts)?;
    let op = build_event_op_union(placed, &puts, put_fields, copy, memory, redacted_leg)?;
    let plain = event_columns(&headers, op, iid_encoding, collect_event_recencies(events)?)?;
    let batch = attach_keyed_columns(plain, events, &headers, memory)?;
    let batch = with_event_origins(batch, events)?;
    let batch = with_event_positions(batch, headers.iter().map(|header| header.position), positions)?;
    Ok(batch)
        .and_then(|batch| with_delete_units(batch, events, memory))
        .and_then(|batch| with_retry_horizons(batch, events, memory))
}

fn build_event_op_union<E: EncodedEvent>(
    placed: Legs, puts: &[&E], put_fields: Option<StructFields<LogicalType>>, copy: bool,
    memory: Option<&Arc<MemoryBudget>>, redacted_leg: bool,
) -> Result<ArrayRef> {
    let (ids, offsets, deletes, erases, redacted) = placed.columns();
    let nulls = |rows: i32| usize::try_from(rows).map(|rows| Arc::new(NullArray::new(rows)) as ArrayRef).map_err(invalid);
    let mut children: Vec<ArrayRef> = vec![nulls(deletes)?, nulls(erases)?];
    let put_type = put_fields.map(|fields| -> Result<DataType> {
        let documents = put_columns(puts, fields, copy, memory)?;
        let data_type = documents.data_type().clone();
        children.push(documents);
        Ok(data_type)
    }).transpose()?;
    let include_redacted = batch_step::include_redacted_leg(redacted, redacted_leg);
    if include_redacted {
        children.push(nulls(redacted)?);
    }
    let op_fields = operation_fields(put_type, include_redacted);
    Ok(Arc::new(UnionArray::try_new(op_fields, ScalarBuffer::from(ids), Some(ScalarBuffer::from(offsets)), children).map_err(invalid)?))
}


fn with_delete_units<E: EncodedEvent>(batch: RecordBatch, events: &[E], memory: Option<&Arc<MemoryBudget>>) -> Result<RecordBatch> {
    let bytes = events.iter().try_fold(0usize, |total, event| {
        let Some(units) = event.delete_units() else { return Ok(total) };
        if !page_rules::may_name_units(op_leg(event.header().op)) { return Err(invalid("Only a delete carries delete units")); }
        total.checked_add(units.len()).ok_or_else(event_size)
    })?;
    if bytes == 0 { return Ok(batch); }
    i32::try_from(bytes).map_err(invalid)?;
    let _charge = memory.map(|memory| memory.reserve(bytes)).transpose()?;
    let mut builder = BinaryBuilder::with_capacity(events.len(), bytes);
    for event in events { builder.append_option(event.delete_units()); }
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(delete_units_field()));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(builder.finish()));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}

fn with_retry_horizons<E: EncodedEvent>(batch: RecordBatch, events: &[E], memory: Option<&Arc<MemoryBudget>>) -> Result<RecordBatch> {
    if !events.iter().any(|event| event.retry_horizon().is_some()) { return Ok(batch); }
    let bytes = batch_step::linear_column_bytes(events.len(), 9, 128).ok_or_else(event_size)?;
    let _charge = memory.map(|memory| memory.reserve(bytes)).transpose()?;
    let array: Int64Array = events.iter().map(|event| event.retry_horizon().map(|horizon| horizon.0)).collect();
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(retry_horizon_field()));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(array));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}


/// A fixed segment schema preserves the column even when a page has no delete that carries units.
pub fn append_empty_delete_units(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let index = optional_column_place(batch.schema(), DELETE_UNITS_FIELD);
    batch.with_inserted_column(index, delete_units_field(), empty_evidence(batch, memory)?)
}

/// Attaches bounded retry horizons to a receipt batch so redaction preserves each bounded key's expiry.
pub fn append_retry_horizons(
    batch: &FundedBatch, horizons: impl ExactSizeIterator<Item = Option<Timestamp>>, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let rows = batch.as_record_batch().num_rows();
    if horizons.len() != rows {
        return Err(invalid("Retry horizon count disagrees with event batch length"));
    }
    let bytes = batch_step::linear_column_bytes(rows, 9, 1024).ok_or_else(event_size)?;
    let charge = memory.reserve(bytes)?;
    let array: Int64Array = horizons.map(|horizon| horizon.map(|time| time.0)).collect();
    let column = FundedColumn::admit_transport(Arc::new(array), charge, None)?;
    match find_field(batch.schema(), RETRY_HORIZON_FIELD) {
        Some(index) => batch.with_replaced_column(index, column),
        None => batch.with_appended_column(retry_horizon_field(), column),
    }
}

/// A fixed segment schema preserves the column even when a page holds only perpetual receipts.
pub fn append_empty_retry_horizons(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let rows = batch.as_record_batch().num_rows();
    let bytes = batch_step::linear_column_bytes(rows, 8, 1024).ok_or_else(event_size)?;
    let charge = memory.reserve(bytes)?;
    let array = arrow_array::new_null_array(&DataType::Int64, rows);
    batch.with_appended_column(retry_horizon_field(), FundedColumn::admit_transport(array, charge, None)?)
}

/// Gives `batch` the empty evidence columns its file's `schema` declares and no event of the page carries.
pub fn with_evidence_columns(batch: FundedBatch, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let missing = |batch: &FundedBatch, name: &str| find_field(schema, name).is_some() && find_field(batch.schema(), name).is_none();
    let batch = if missing(&batch, DELETE_UNITS_FIELD) { append_empty_delete_units(&batch, memory)? } else { batch };
    if missing(&batch, RETRY_HORIZON_FIELD) { append_empty_retry_horizons(&batch, memory) } else { Ok(batch) }
}

fn empty_evidence(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    let rows = batch.as_record_batch().num_rows();
    let bytes = batch_step::linear_column_bytes(rows, 8, 1024).ok_or_else(event_size)?;
    let charge = memory.reserve(bytes)?;
    let array = arrow_array::new_null_array(&DataType::Binary, rows);
    FundedColumn::admit_transport(array, charge, None)
}


pub fn origin_array(origins: impl IntoIterator<Item = Option<EventOrigin>>) -> Result<FixedSizeBinaryArray> {
    let origins = origins.into_iter();
    let mut writer = FixedSizeBinaryBuilder::with_capacity(origins.size_hint().0, EventOrigin::WIDTH);
    for origin in origins {
        match origin {
            Some(origin) => writer.append_value(origin.0).map_err(invalid)?,
            None => writer.append_null(),
        }
    }
    Ok(writer.finish())
}

fn with_event_origins<E: EncodedEvent>(batch: RecordBatch, events: &[E]) -> Result<RecordBatch> {
    if !events.iter().any(|event| event.origin().is_some()) { return Ok(batch); }
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(event_origin_field()));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(origin_array(events.iter().map(EncodedEvent::origin))?));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}

pub fn append_origins(batch: &FundedBatch, origins: impl IntoIterator<Item = Option<EventOrigin>>, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let credit = Credit::with_chunk(memory, 0);
    let origins = origins.into_iter();
    let mut writer = FundedFixedSizeBinaryBuilder::with_capacity(&credit, origins.size_hint().0, EventOrigin::WIDTH)?;
    for origin in origins {
        match origin {
            Some(origin) => writer.append_value(&origin.0)?,
            None => writer.append_null()?,
        }
    }
    let column = writer.finish()?;
    let index = optional_column_place(batch.schema(), EVENT_ORIGIN_FIELD);
    batch.with_inserted_column(index, event_origin_field(), column)
}

fn position_layout_tag(layout: EventPositionLayout) -> PositionLayoutTag {
    match layout {
        EventPositionLayout::Unpositioned => PositionLayoutTag::Unpositioned,
        EventPositionLayout::Positioned => PositionLayoutTag::Positioned,
        EventPositionLayout::Mixed => PositionLayoutTag::Mixed,
    }
}

fn build_event_positions_column(
    positions: impl Iterator<Item = Option<EventPosition>>, layout: EventPositionLayout,
) -> Result<FixedSizeBinaryArray> {
    let mut column = FixedSizeBinaryBuilder::with_capacity(positions.size_hint().0, EventPosition::WIDTH);
    for position in positions {
        match position {
            Some(position) => column.append_value(position.to_bytes()).map_err(invalid)?,
            None if layout == EventPositionLayout::Mixed => column.append_null(),
            None => return Err(invalid("An event batch mixed assigned positions and pending events")),
        }
    }
    Ok(column.finish())
}

fn with_event_positions(
    batch: RecordBatch, mut positions: impl Iterator<Item = Option<EventPosition>> + Clone,
    layout: Option<EventPositionLayout>,
) -> Result<RecordBatch> {
    let layout = match batch_step::resolve_position_layout(layout.map(position_layout_tag), positions.clone().all(|p| p.is_none())) {
        PositionLayoutAction::Omit => return Ok(batch),
        PositionLayoutAction::CheckUnpositioned => {
            if positions.any(|position| position.is_some()) {
                return Err(invalid("An unpositioned event batch carries assigned positions"));
            }
            return Ok(batch);
        }
        PositionLayoutAction::EncodePositioned => EventPositionLayout::Positioned,
        PositionLayoutAction::EncodeMixed => EventPositionLayout::Mixed,
    };
    let Some(field) = layout.field() else { return Ok(batch); };
    let column = build_event_positions_column(positions, layout)?;
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(field));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(column));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}

pub fn append_event_positions(
    batch: &FundedBatch, positions: impl IntoIterator<Item = EventPosition>, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let credit = Credit::with_chunk(memory, 0);
    let positions = positions.into_iter();
    let mut writer = FundedFixedSizeBinaryBuilder::with_capacity(&credit, positions.size_hint().0, EventPosition::WIDTH)?;
    for position in positions {
        writer.append_value(&position.to_bytes())?;
    }
    let column = writer.finish()?;
    let field = event_position_field();
    match find_field(batch.schema(), EVENT_POSITION_FIELD) {
        Some(index) => batch.with_replaced_column(index, column),
        None => {
            let index = optional_column_place(batch.schema(), EVENT_POSITION_FIELD);
            batch.with_inserted_column(index, field, column)
        }
    }
}

fn static_delete_leg_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new(page_rules::leg_spelling(Leg::Delete), DataType::Null, true))))
}

fn static_erase_leg_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new(page_rules::leg_spelling(Leg::Erase), DataType::Null, true))))
}

fn static_redacted_leg_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new(page_rules::leg_spelling(Leg::Redacted), DataType::Null, true))))
}

fn static_iid_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new("_iid", DataType::FixedSizeBinary(16), false))))
}

fn static_system_from_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new("_system_from", event_time_type(), false))))
}

fn static_valid_from_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new("_valid_from", event_time_type(), false))))
}

fn static_valid_to_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new("_valid_to", event_time_type(), false))))
}

fn static_recency_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(recency_field())))
}

fn static_entity_key_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(entity_key_field())))
}

fn static_commit_position_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(commit_position_field())))
}

fn static_event_origin_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(event_origin_field())))
}

fn static_position_field(layout: EventPositionLayout) -> Option<FieldRef> {
    static POSITIONED: OnceLock<FieldRef> = OnceLock::new();
    static MIXED: OnceLock<FieldRef> = OnceLock::new();
    match layout {
        EventPositionLayout::Positioned => Some(Arc::clone(POSITIONED.get_or_init(|| Arc::new(event_position_field())))),
        EventPositionLayout::Mixed => Some(Arc::clone(MIXED.get_or_init(|| Arc::new(event_position_field().with_nullable(true))))),
        EventPositionLayout::Unpositioned => None,
    }
}

fn static_delete_units_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(delete_units_field())))
}

fn static_retry_horizon_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(retry_horizon_field())))
}

fn static_list_binary_item_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new("$data$", DataType::Binary, false))))
}

fn static_list_nullable_binary_item_field() -> FieldRef {
    static FIELD: OnceLock<FieldRef> = OnceLock::new();
    Arc::clone(FIELD.get_or_init(|| Arc::new(Field::new("$data$", DataType::Binary, true))))
}

fn operation_fields(put: Option<DataType>, redacted: bool) -> UnionFields {
    use page_rules::leg_spelling;

    let mut fields: Vec<FieldRef> = Vec::with_capacity(2 + usize::from(put.is_some()) + usize::from(redacted));
    fields.push(static_delete_leg_field());
    fields.push(static_erase_leg_field());
    if let Some(put) = put {
        fields.push(Arc::new(Field::new(leg_spelling(Leg::Put), put, false)));
    }
    if redacted {
        fields.push(static_redacted_leg_field());
    }
    UnionFields::from_fields(fields)
}

fn static_utc_timezone() -> Arc<str> {
    static TZ: OnceLock<Arc<str>> = OnceLock::new();
    Arc::clone(TZ.get_or_init(|| Arc::from("UTC")))
}

fn static_empty_null_array() -> ArrayRef {
    static ARR: OnceLock<ArrayRef> = OnceLock::new();
    Arc::clone(ARR.get_or_init(|| Arc::new(NullArray::new(0)) as ArrayRef))
}

fn static_empty_null_column() -> FundedColumn {
    static COL: OnceLock<FundedColumn> = OnceLock::new();
    COL.get_or_init(|| FundedColumn::from_funded_copies(static_empty_null_array(), [])).clone()
}

fn event_time_type() -> DataType {
    DataType::Timestamp(ArrowTimeUnit::Microsecond, Some(static_utc_timezone()))
}

fn recency_field() -> Field { Field::new("_recency", event_time_type(), false) }

fn event_field_refs(op: DataType, recency: bool) -> Vec<FieldRef> {
    let mut fields = Vec::with_capacity(6 + usize::from(recency));
    fields.push(static_iid_field());
    fields.push(static_system_from_field());
    fields.push(static_valid_from_field());
    fields.push(static_valid_to_field());
    fields.push(Arc::new(Field::new("op", op, false)));
    if recency {
        fields.push(static_recency_field());
    }
    fields
}

fn event_fields(iid: DataType, op: DataType, recency: bool) -> Vec<Field> {
    let time_type = event_time_type();
    let mut fields = vec![
        Field::new("_iid", iid, false),
        Field::new("_system_from", time_type.clone(), false),
        Field::new("_valid_from", time_type.clone(), false),
        Field::new("_valid_to", time_type, false),
        Field::new("op", op, false),
    ];
    if recency { fields.push(recency_field()); }
    fields
}

fn put_column_field(name: &str, ty: &LogicalType) -> Result<FieldRef> {
    static ID_BIN: OnceLock<FieldRef> = OnceLock::new();
    static ID_MAYBE_BIN: OnceLock<FieldRef> = OnceLock::new();
    static ROW_BIN: OnceLock<FieldRef> = OnceLock::new();
    static ROW_MAYBE_BIN: OnceLock<FieldRef> = OnceLock::new();
    static KEY_PREFIX_BIN: OnceLock<FieldRef> = OnceLock::new();
    static KEY_PREFIX_MAYBE_BIN: OnceLock<FieldRef> = OnceLock::new();
    static WRITTEN_BASIS_BIN: OnceLock<FieldRef> = OnceLock::new();
    static WRITTEN_BASIS_MAYBE_BIN: OnceLock<FieldRef> = OnceLock::new();
    static DEF_BIN: OnceLock<FieldRef> = OnceLock::new();
    static UNITS_LIST_BIN: OnceLock<FieldRef> = OnceLock::new();
    static UNITS_LIST_NOTHING: OnceLock<FieldRef> = OnceLock::new();
    static UNITS_MAYBE_LIST_BIN: OnceLock<FieldRef> = OnceLock::new();
    static UNITS_LIST_MAYBE_BIN: OnceLock<FieldRef> = OnceLock::new();
    static UNITS_MAYBE_LIST_MAYBE_BIN: OnceLock<FieldRef> = OnceLock::new();
    static UNITS_SET_BIN: OnceLock<FieldRef> = OnceLock::new();
    static UNITS_MAYBE_SET_BIN: OnceLock<FieldRef> = OnceLock::new();
    static RECEIPT_KEY_BIN: OnceLock<FieldRef> = OnceLock::new();
    static RECEIPT_BODY_BIN: OnceLock<FieldRef> = OnceLock::new();
    static RECEIPT_RECEIPT_BIN: OnceLock<FieldRef> = OnceLock::new();
    static RECEIPT_DECISION_BIN: OnceLock<FieldRef> = OnceLock::new();
    static RECEIPT_DECISION_MAYBE_F64: OnceLock<FieldRef> = OnceLock::new();
    static RECEIPT_NAMESPACE_MAYBE_F32: OnceLock<FieldRef> = OnceLock::new();
    static RECEIPT_UNITS_LIST_BIN: OnceLock<FieldRef> = OnceLock::new();
    static RECEIPT_UNITS_LIST_MAYBE_BIN: OnceLock<FieldRef> = OnceLock::new();
    static BATCH_POS_U64: OnceLock<FieldRef> = OnceLock::new();
    static BATCH_T_UTC: OnceLock<FieldRef> = OnceLock::new();
    static BATCH_LABELS_SET_BIN: OnceLock<FieldRef> = OnceLock::new();

    match (name, ty) {
        ("_id", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(ID_BIN.get_or_init(|| Arc::new(Field::new("_id", DataType::Binary, false)))));
        }
        ("_id", LogicalType::Maybe(inner)) if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(ID_MAYBE_BIN.get_or_init(|| Arc::new(Field::new("_id", DataType::Binary, true)))));
        }
        ("row", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(ROW_BIN.get_or_init(|| Arc::new(Field::new("row", DataType::Binary, false)))));
        }
        ("row", LogicalType::Maybe(inner)) if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(ROW_MAYBE_BIN.get_or_init(|| Arc::new(Field::new("row", DataType::Binary, true)))));
        }
        ("_key_prefix", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(KEY_PREFIX_BIN.get_or_init(|| Arc::new(Field::new("_key_prefix", DataType::Binary, false)))));
        }
        ("_key_prefix", LogicalType::Maybe(inner)) if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(KEY_PREFIX_MAYBE_BIN.get_or_init(|| Arc::new(Field::new("_key_prefix", DataType::Binary, true)))));
        }
        ("def", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(DEF_BIN.get_or_init(|| Arc::new(Field::new("def", DataType::Binary, false)))));
        }
        ("_written_basis", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(WRITTEN_BASIS_BIN.get_or_init(|| Arc::new(Field::new("_written_basis", DataType::Binary, false)))));
        }
        ("_written_basis", LogicalType::Maybe(inner)) if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(WRITTEN_BASIS_MAYBE_BIN.get_or_init(|| Arc::new(Field::new("_written_basis", DataType::Binary, true)))));
        }
        ("_units", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element })
            if matches!(element.as_ref(), LogicalType::Scalar(ScalarType::Binary)) =>
        {
            return Ok(Arc::clone(UNITS_LIST_BIN.get_or_init(|| {
                Arc::new(Field::new("_units", DataType::List(static_list_binary_item_field()), false))
            })));
        }
        ("_units", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element })
            if matches!(element.as_ref(), LogicalType::Nothing) =>
        {
            return Ok(Arc::clone(UNITS_LIST_NOTHING.get_or_init(|| {
                Arc::new(Field::new("_units", DataType::List(Arc::new(Field::new("$data$", DataType::Null, false))), false))
            })));
        }
        ("_units", LogicalType::Maybe(inner))
            if matches!(inner.as_ref(), LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element }
                if matches!(element.as_ref(), LogicalType::Scalar(ScalarType::Binary))) =>
        {
            return Ok(Arc::clone(UNITS_MAYBE_LIST_BIN.get_or_init(|| {
                Arc::new(Field::new("_units", DataType::List(static_list_binary_item_field()), true))
            })));
        }
        ("_units", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element })
            if matches!(element.as_ref(), LogicalType::Maybe(inner) if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Binary))) =>
        {
            return Ok(Arc::clone(UNITS_LIST_MAYBE_BIN.get_or_init(|| {
                Arc::new(Field::new("_units", DataType::List(static_list_nullable_binary_item_field()), false))
            })));
        }
        ("_units", LogicalType::Maybe(inner))
            if matches!(inner.as_ref(), LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element }
                if matches!(element.as_ref(), LogicalType::Maybe(e) if matches!(e.as_ref(), LogicalType::Scalar(ScalarType::Binary)))) =>
        {
            return Ok(Arc::clone(UNITS_MAYBE_LIST_MAYBE_BIN.get_or_init(|| {
                Arc::new(Field::new("_units", DataType::List(static_list_nullable_binary_item_field()), true))
            })));
        }
        ("key", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(RECEIPT_KEY_BIN.get_or_init(|| Arc::new(Field::new("key", DataType::Binary, false)))));
        }
        ("body", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(RECEIPT_BODY_BIN.get_or_init(|| Arc::new(Field::new("body", DataType::Binary, false)))));
        }
        ("receipt", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(RECEIPT_RECEIPT_BIN.get_or_init(|| Arc::new(Field::new("receipt", DataType::Binary, false)))));
        }
        ("decision", LogicalType::Scalar(ScalarType::Binary)) => {
            return Ok(Arc::clone(RECEIPT_DECISION_BIN.get_or_init(|| Arc::new(Field::new("decision", DataType::Binary, false)))));
        }
        ("decision", LogicalType::Maybe(inner))
            if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::FixedSizeBinary(64))) =>
        {
            return Ok(Arc::clone(RECEIPT_DECISION_MAYBE_F64.get_or_init(|| {
                Arc::new(Field::new("decision", DataType::FixedSizeBinary(64), true))
            })));
        }
        ("namespace", LogicalType::Maybe(inner))
            if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::FixedSizeBinary(32))) =>
        {
            return Ok(Arc::clone(RECEIPT_NAMESPACE_MAYBE_F32.get_or_init(|| {
                Arc::new(Field::new("namespace", DataType::FixedSizeBinary(32), true))
            })));
        }
        ("pos", LogicalType::Scalar(ScalarType::U64)) => {
            return Ok(Arc::clone(BATCH_POS_U64.get_or_init(|| Arc::new(Field::new("pos", DataType::UInt64, false)))));
        }
        ("t", LogicalType::Scalar(ScalarType::Timestamp {
            unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond,
            timezone: Some(tz),
        })) if tz == "UTC" => {
            return Ok(Arc::clone(BATCH_T_UTC.get_or_init(|| Arc::new(Field::new("t", event_time_type(), false)))));
        }
        ("labels", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::Set, element })
            if matches!(element.as_ref(), LogicalType::Scalar(ScalarType::Binary)) =>
        {
            if let Some(cached) = BATCH_LABELS_SET_BIN.get() {
                return Ok(Arc::clone(cached));
            }
            let built = Arc::new(to_field(name, ty)?);
            return Ok(Arc::clone(BATCH_LABELS_SET_BIN.get_or_init(|| built)));
        }
        ("units", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element })
            if matches!(element.as_ref(), LogicalType::Scalar(ScalarType::Binary)) =>
        {
            return Ok(Arc::clone(RECEIPT_UNITS_LIST_BIN.get_or_init(|| {
                Arc::new(Field::new("units", DataType::List(static_list_binary_item_field()), false))
            })));
        }
        ("units", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element })
            if matches!(element.as_ref(), LogicalType::Maybe(inner) if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Binary))) =>
        {
            return Ok(Arc::clone(RECEIPT_UNITS_LIST_MAYBE_BIN.get_or_init(|| {
                Arc::new(Field::new("units", DataType::List(static_list_nullable_binary_item_field()), false))
            })));
        }
        ("_units", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::Set, element })
            if matches!(element.as_ref(), LogicalType::Scalar(ScalarType::Binary)) =>
        {
            if let Some(cached) = UNITS_SET_BIN.get() {
                return Ok(Arc::clone(cached));
            }
            let built = Arc::new(to_field(name, ty)?);
            return Ok(Arc::clone(UNITS_SET_BIN.get_or_init(|| built)));
        }
        ("_units", LogicalType::Maybe(inner))
            if matches!(inner.as_ref(), LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::Set, element }
                if matches!(element.as_ref(), LogicalType::Scalar(ScalarType::Binary))) =>
        {
            if let Some(cached) = UNITS_MAYBE_SET_BIN.get() {
                return Ok(Arc::clone(cached));
            }
            let built = Arc::new(to_field(name, ty)?);
            return Ok(Arc::clone(UNITS_MAYBE_SET_BIN.get_or_init(|| built)));
        }
        _ => {}
    }
    to_field(name, ty).map(Arc::new)
}

fn event_schema(
    put_fields: Option<&StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, recency: bool,
    redacted: bool,
) -> Result<Schema> {
    let put = put_fields.filter(|fields| !fields.is_empty()).map(|fields| {
        fields.iter().map(|(name, ty)| put_column_field(name, ty)).collect::<Result<Vec<_>>>()
            .map(|fields| DataType::Struct(fields.into()))
    }).transpose()?;
    let op = DataType::Union(operation_fields(put, redacted), UnionMode::Dense);
    Ok(Schema::new(event_fields(iid_data_type(iid_encoding)?, op, recency)))
}

fn event_columns(headers: &[EventHeader], op: ArrayRef, iid_encoding: Option<RunEndWidth>, recencies: Option<Vec<i64>>) -> Result<RecordBatch> {
    let iids: Vec<_> = headers.iter().map(|header| header.iid).collect();
    let iids = build_iids(&iids, iid_encoding)?;
    let fields = event_fields(iids.data_type().clone(), op.data_type().clone(), recencies.is_some());
    let times = |values: Vec<i64>| Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC")) as ArrayRef;
    let mut columns = vec![iids, times(headers.iter().map(|header| header.system_from.0).collect()),
        times(headers.iter().map(|header| header.valid_time.lower().0).collect()), times(headers.iter().map(|header| header.valid_time.upper().0).collect()), op];
    if let Some(recencies) = recencies {
        columns.push(times(recencies));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}

fn put_columns<E: EncodedEvent>(
    documents: &[&E],
    fields: StructFields<LogicalType>,
    copy: bool,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<ArrayRef> {
    if documents.iter().any(|doc| !doc.put_within(&fields)) {
        return Err(Anomaly::from_code(rtdb_columnar::errors::COLUMN_TYPE_MISMATCH, "Document has a field outside its declared layout"));
    }
    let mut schema = Vec::with_capacity(fields.len());
    let mut columns = Vec::with_capacity(fields.len());
    for (name, ty) in fields {
        let field = put_column_field(&name, &ty)?;
        let column = build_single_put_column(documents, &name, &field, &ty, copy, memory)?;
        schema.push(field);
        columns.push(column);
    }
    build_struct_array(schema.into(), &columns, documents.len(), None)
}

fn estimate_put_column_read_bytes<E: EncodedEvent>(documents: &[&E], name: &str) -> Result<usize> {
    documents.iter().try_fold(0usize, |bytes, doc| {
        let cell = match doc.put_column(name) {
            Some(PutColumn::Stored(field, array, row)) => rtdb_columnar::estimate_read_cell_bytes(field, array, row)?,
            Some(PutColumn::Absent) => std::mem::size_of::<Value>(),
            None => 0,
        };
        bytes.checked_add(cell).ok_or_else(event_size)
    })
}

fn try_copy_put_column_fast<E: EncodedEvent>(
    documents: &[&E], name: &str, field: &Arc<Field>, ty: &LogicalType,
    memory: Option<&Arc<MemoryBudget>>, read_bytes: &mut Option<usize>,
) -> Result<Option<ArrayRef>> {
    if let Some(column) = columns::gather_column(documents, field, ty, memory)? {
        return Ok(Some(column));
    }
    if let Some(column) = selected::column(documents, field, ty, memory, || {
        *read_bytes = Some(estimate_put_column_read_bytes(documents, name)?);
        Ok(())
    })? {
        return Ok(Some(column));
    }
    match memory {
        Some(memory) => selected::plain_leaf_column(documents, field, ty, memory),
        None => Ok(None),
    }
}

fn build_single_put_column<E: EncodedEvent>(
    documents: &[&E], name: &str, field: &Arc<Field>, ty: &LogicalType,
    copy: bool, memory: Option<&Arc<MemoryBudget>>,
) -> Result<ArrayRef> {
    let mut read_bytes = None;
    if copy && let Some(column) = try_copy_put_column_fast(documents, name, field, ty, memory, &mut read_bytes)? {
        return Ok(column);
    }
    let _scratch = reserve_put_column_scratch(documents, name, memory, read_bytes)?;
    let absent = if *ty == LogicalType::Nothing { Value::Undefined } else { Value::Null };
    if let [doc] = documents {
        let cell = read_put_cell_or_absent(*doc, name, ty, &absent)?;
        return encode_put_value_refs(ty, &[cell.as_ref()], copy, memory);
    }
    let cells = documents.iter().map(|doc| read_put_cell_or_absent(*doc, name, ty, &absent)).collect::<Result<Vec<_>>>()?;
    let values = cells.iter().map(std::borrow::Cow::as_ref).collect::<Vec<_>>();
    encode_put_value_refs(ty, &values, copy, memory)
}

fn reserve_put_column_scratch<E: EncodedEvent>(
    documents: &[&E], name: &str, memory: Option<&Arc<MemoryBudget>>, read_bytes: Option<usize>,
) -> Result<Option<Arc<MemoryReservation>>> {
    let Some(memory) = memory else { return Ok(None); };
    let bytes = match read_bytes {
        Some(bytes) => bytes,
        None => estimate_put_column_read_bytes(documents, name)?,
    };
    if bytes == 0 { Ok(None) } else { memory.reserve(bytes).map(Some) }
}

fn read_put_cell_or_absent<'a, E: EncodedEvent>(
    doc: &'a E, name: &str, ty: &LogicalType, absent: &'a Value,
) -> Result<std::borrow::Cow<'a, Value>> {
    match doc.put_column(name) {
        Some(PutColumn::Absent) => Ok(std::borrow::Cow::Borrowed(absent)),
        _ => doc.put_cell(name, ty),
    }
}

fn encode_put_value_refs(
    ty: &LogicalType, values: &[&Value], copy: bool, memory: Option<&Arc<MemoryBudget>>,
) -> Result<ArrayRef> {
    match batch_step::put_encode_mode(copy, memory.is_some()) {
        PutEncodeMode::FundedCopy => {
            let Some(memory) = memory else { return copy_array_refs(ty, values); };
            Ok(Arc::clone(copy_funded_column_refs(ty, values, memory)?.array()))
        }
        PutEncodeMode::FundedBuild => {
            let Some(memory) = memory else { return build_array_refs(ty, values); };
            Ok(Arc::clone(build_funded_column_refs(ty, values, memory)?.array()))
        }
        PutEncodeMode::PlainCopy => copy_array_refs(ty, values),
        PutEncodeMode::PlainBuild => build_array_refs(ty, values),
    }
}

fn lookup_event_op(ops: &[Option<EventOp>; 128], type_id: i8) -> Result<EventOp> {
    usize::try_from(type_id).ok().and_then(|id| *ops.get(id)?).ok_or_else(|| invalid("Event operation type ID has no leg"))
}

fn timestamp_at(times: &ScalarBuffer<i64>, row: usize) -> Result<Timestamp> {
    times.get(row).copied().map(Timestamp).ok_or_else(|| invalid("Event row exceeds batch length"))
}

fn binary_cell_bytes(array: &dyn Array, row: usize) -> Option<&[u8]> {
    if array.is_null(row) { return None; }
    if let Some(array) = array.as_any().downcast_ref::<arrow_array::BinaryArray>() { return Some(array.value(row)); }
    if let Some(array) = array.as_any().downcast_ref::<arrow_array::LargeBinaryArray>() { return Some(array.value(row)); }
    array.as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().map(|array| array.value(row))
}

fn estimate_projected_put_cell(child: &Field, values: &dyn Array, offset: usize) -> Result<usize> {
    if child.data_type() == &DataType::Null && !child.is_nullable() {
        Ok(size_of::<Value>())
    } else {
        rtdb_columnar::estimate_read_cell_bytes(child, values, offset)
    }
}

/// Keeps the declared recency column even when a page is empty.
pub fn build_event_batch_with_recency(events: &[StoredEvent], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, recency: bool) -> Result<RecordBatch> {
    event_batch_with_recency(events, put_fields, iid_encoding, recency, false, None, false, None)
}

/// Copies stored cells with the same ownership obligations as `copy_event_batch`, retaining empty-page recency metadata.
pub fn copy_event_batch_with_recency(events: &[StoredEvent], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, recency: bool) -> Result<RecordBatch> {
    event_batch_with_recency(events, put_fields, iid_encoding, recency, true, None, false, None)
}

/// As `copy_event_batch_with_recency`, for events of any kind that encode their own cells.
pub fn copy_encoded_batch_with_recency<E: EncodedEvent>(events: &[E], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, recency: bool) -> Result<RecordBatch> {
    event_batch_with_recency(events, put_fields, iid_encoding, recency, true, None, false, None)
}

/// Describes a compaction output's operation and recency layout before its first page.
pub fn compacted_event_schema(
    put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, recency: bool, redacted_leg: bool,
) -> Result<SchemaRef> {
    event_schema(put_fields.as_ref(), iid_encoding, recency, redacted_leg).map(Arc::new)
}

/// Copies a compaction page under the declared operation layout and memory budget.
/// With no declared position layout, the page must be uniformly positioned or uniformly unpositioned.
pub fn copy_compaction_batch<E: EncodedEvent>(
    events: &[E], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, recency: bool,
    redacted_leg: bool, positions: Option<EventPositionLayout>, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let (charge, metadata) = event_charges(events.len(), put_fields.as_ref(), memory)?;
    if iid_encoding.is_none() {
        if events.iter().any(|event| event.recency().is_some() != recency) {
            return Err(invalid("Event recency does not match the declared schema"));
        }
        return funded_event_batch_with_recency(events, put_fields.as_ref(), recency, true, memory, redacted_leg, positions, charge, metadata, None);
    }
    let batch = event_batch_with_recency(events, put_fields, iid_encoding, recency, true, Some(memory), redacted_leg, positions)?;
    finish_event_batch(batch, charge, metadata, memory)
}

fn validate_spill_header(first: &EventBatch) -> Result<bool> {
    let schema = first.arrow().schema_ref();
    let iid_is_ree = matches!(schema.field(first.layout.iid).data_type(), DataType::RunEndEncoded(..));
    let DataType::Union(legs, _) = schema.field(first.layout.op).data_type() else { return Err(invalid("Missing operation union fields")); };
    let put_unencoded = match legs.iter().find(|(_, field)| field.name() == "put") {
        Some((_, put)) => rtdb_columnar::from_field(put)?.is_unencoded(),
        None => true,
    };
    Ok(batch_step::spill_ranges_header_ok(true, iid_is_ree, put_unencoded))
}

fn validate_spill_sources(sources: &[(&EventBatch, std::ops::Range<usize>)], schema: &SchemaRef) -> Result<bool> {
    for (page, rows) in sources {
        if page.arrow().schema_ref() != schema { return Ok(false); }
        if !validate_spill_page_rows(page, rows.clone())? { return Ok(false); }
    }
    Ok(true)
}

fn validate_spill_page_rows(page: &EventBatch, rows: std::ops::Range<usize>) -> Result<bool> {
    for row in rows {
        if page.header(row)?.op == EventOp::Put {
            let (_, document, offset) = page.operation(row)?;
            let document = document.as_any().downcast_ref::<StructArray>().ok_or_else(|| invalid("Put operations must contain document structs"))?;
            if !document.is_valid(offset) || document.fields().iter().zip(document.columns()).any(|(field, array)| {
                !columns::valid_cell(field, array.as_ref(), offset, true)
            }) { return Ok(false); }
        }
    }
    Ok(true)
}

fn copy_spill_column(
    sources: &[(&EventBatch, std::ops::Range<usize>)], column: usize, field: &Field,
    picks: &[Option<(usize, usize)>], metadata: usize, memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let values = sources.iter().map(|(page, _)| page.arrow().column(column).as_ref()).collect::<Vec<_>>();
    let mut cells = values.iter().zip(sources).flat_map(|(array, (_, rows))| rows.clone().map(move |row| (*array, row)));
    let bound = cells.try_fold(metadata, |bound, (array, row)| {
        let cell = rtdb_columnar::estimate_event_copy_cell_bytes(field, array, row)?;
        batch_step::spill_column_cell_bound(bound, cell).ok_or_else(event_size)
    })?;
    let mut charge = memory.reserve(bound)?;
    let built = rtdb_columnar::copy_event_cells(&values, picks)?;
    let retained = built.get_array_memory_size();
    sole_grant(&mut charge)?.settle_to(retained)?;
    FundedColumn::admit_transport(built, charge, None)
}

/// Compacts already aligned spill pages into one event batch in range order.
pub fn copy_spill_event_ranges(
    sources: &[(&EventBatch, std::ops::Range<usize>)], memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    let Some((first, _)) = sources.first() else { return Ok(None); };
    if !validate_spill_header(first)? { return Ok(None); }
    let schema = first.arrow().schema_ref();
    if !validate_spill_sources(sources, schema)? { return Ok(None); }
    let count = sources.iter().try_fold(0usize, |count, (_, rows)| count.checked_add(rows.len()).ok_or_else(event_size))?;
    let metadata = rtdb_columnar::ipc::schema_translation_bound(schema)?;
    let schema_charge = memory.reserve(metadata)?;
    let _picks_charge = memory.reserve(count.checked_mul(32).ok_or_else(event_size)?)?;
    let picks = sources.iter().enumerate().flat_map(|(source, (_, rows))| {
        rows.clone().map(move |row| Some((source, row)))
    }).collect::<Vec<_>>();
    let columns = schema.fields().iter().enumerate().map(|(column, field)| {
        copy_spill_column(sources, column, field, &picks, metadata, memory)
    }).collect::<Result<Vec<_>>>()?;
    Ok(Some(FundedBatch::from_columns(Arc::clone(schema), columns, count)?.with_schema_reservation(schema_charge)))
}

fn event_batch_with_recency<E: EncodedEvent>(events: &[E], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, recency: bool, copy: bool, memory: Option<&Arc<MemoryBudget>>, redacted_leg: bool, positions: Option<EventPositionLayout>) -> Result<RecordBatch> {
    if events.iter().any(|event| event.recency().is_some() != recency) { return Err(invalid("Event recency does not match the declared schema")); }
    let batch = event_batch(events, put_fields, iid_encoding, copy, memory, redacted_leg, positions)?;
    if batch_step::needs_empty_recency_column(recency, events.is_empty()) {
        let index = batch.schema_ref().index_of(EVENT_POSITION_FIELD).unwrap_or(batch.num_columns());
        let mut fields = batch.schema().fields().to_vec();
        fields.insert(index, Arc::new(recency_field()));
        let mut columns = batch.columns().to_vec();
        columns.insert(index, Arc::new(TimestampMicrosecondArray::from(Vec::<i64>::new()).with_timezone("UTC")));
        return RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid);
    }
    Ok(batch)
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn funded_slab_round_trips_odd_row_count_with_positions_and_evidence() {
        let events = [1, 2, 3].map(|row: u8| StoredEvent {
            position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(5), ordinal: row.into() }),
            origin: Some(EventOrigin([row; 32])), entity_key: Some(Arc::from([row].as_slice())), iid: Iid([row; 16]),
            system_from: Timestamp(10), commit_position: 3, valid_time: Interval::ALL,
            operation: StoredOperation::Delete(DeleteUnits::of([b"unit".as_slice()]).unwrap()), recency: None,
        });
        let memory = MemoryBudget::new(1 << 20);
        let batch = owned_event_batch(&events, None, false, &memory).unwrap();
        let page = EventBatch::new(batch.as_record_batch().clone()).unwrap();
        for (row, event) in events.iter().enumerate() {
            assert_eq!(&page.read_event(row).unwrap(), event);
        }
    }

    #[test]
    fn a_page_keeps_the_schema_of_a_template_only_with_the_same_columns() {
        let events = [1, 2].map(|row: u8| StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid([row; 16]),
            system_from: Timestamp(10), commit_position: 0, valid_time: Interval::ALL,
            operation: StoredOperation::DELETE, recency: None,
        });
        let memory = MemoryBudget::new(1 << 20);
        let build = |horizons: Option<&[Option<Timestamp>]>, template: Option<&SchemaRef>| {
            owned_event_batch_with_template(&events, None, false, horizons, template, &memory).unwrap()
        };
        let horizons = [None, Some(Timestamp(7))];
        let plain = build(None, None);
        let evidenced = build(Some(&horizons), None);
        assert!(Arc::ptr_eq(build(None, Some(plain.schema())).schema(), plain.schema()));
        assert!(Arc::ptr_eq(build(Some(&horizons), Some(evidenced.schema())).schema(), evidenced.schema()));
        assert_eq!(build(Some(&horizons), Some(plain.schema())).schema(), evidenced.schema());
        assert_eq!(build(None, Some(evidenced.schema())).schema(), plain.schema());
    }

    #[test]
    fn a_page_of_the_same_schema_takes_the_layout_with_its_optional_columns() {
        let events = [2, 1].map(|row: u8| StoredEvent {
            position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(5), ordinal: 1 }),
            origin: Some(EventOrigin([row; 32])), entity_key: Some(Arc::from([row].as_slice())), iid: Iid([row; 16]),
            system_from: Timestamp(10), commit_position: 3, valid_time: Interval::ALL,
            operation: StoredOperation::Delete(DeleteUnits::of([b"unit".as_slice()]).unwrap()), recency: None,
        });
        let page = EventBatch::new(build_event_batch(&events, None, None).unwrap()).unwrap();
        let second = page.with_same_schema(page.arrow().slice(1, 1)).unwrap();
        assert_eq!(second.read_event(0).unwrap(), events[1]);
        let same_names = RecordBatch::try_new(Arc::new(page.arrow().schema().as_ref().clone()), page.arrow().columns().to_vec()).unwrap();
        assert_eq!(page.with_same_schema(same_names).unwrap().read_event(0).unwrap(), events[0]);
        let mut masked = page.page_events().unwrap().remove(0);
        assert_eq!(masked.entity_key(), events[0].entity_key.as_deref());
        masked.mask_as(EventOp::Delete);
        assert_eq!(masked.entity_key(), Some(&[][..]), "the key names what the mask took");
    }

    #[test]
    fn delete_units_are_committed_copied_and_masked_with_the_delete() {
        let units = DeleteUnits::of([b"second".as_slice(), b"first", b"second"]).unwrap();
        assert_eq!(units.iter().collect::<Vec<_>>(), [b"first".as_slice(), b"second"]);
        assert_eq!(DeleteUnits::from_encoded(units.encoded().unwrap()).unwrap(), units);
        assert_eq!(StoredOperation::Delete(DeleteUnits::of([]).unwrap()), StoredOperation::DELETE);
        assert!(DeleteUnits::of([b"first".as_slice(), b""]).is_err(), "the reader refuses an empty unit");
        for malformed in [&[][..], &[0, 0, 0, 0], &[0, 0, 0, 2, 1], &[0, 0, 0, 1, 2, 0, 0, 0, 1, 1]] {
            assert!(DeleteUnits::from_encoded(malformed).is_err());
        }
        let event = |row: u8, operation| StoredEvent {
            position: None, origin: Some(EventOrigin([row; 32])), entity_key: None, iid: Iid([row; 16]),
            system_from: Timestamp(10), commit_position: 0, valid_time: Interval::ALL, operation, recency: None,
        };
        let events = [event(1, StoredOperation::Delete(units.clone())), event(2, StoredOperation::DELETE), event(3, StoredOperation::Erase)];
        assert_ne!(events[0].retained_history_fingerprint().unwrap(),
            StoredEvent { operation: StoredOperation::DELETE, ..events[0].clone() }.retained_history_fingerprint().unwrap());
        let plain = build_event_batch(&events[1..], None, None).unwrap();
        assert!(plain.column_by_name(DELETE_UNITS_FIELD).is_none());

        let batch = EventBatch::new(build_event_batch(&events, None, None).unwrap()).unwrap();
        for (row, event) in events.iter().enumerate() {
            assert_eq!(&batch.read_event(row).unwrap(), event);
            let borrowed = batch.borrow_event(row).unwrap();
            assert_eq!(borrowed.delete_units(), event.delete_units());
            assert_eq!(borrowed.history_fingerprint_without_document().unwrap().unwrap(), event.retained_history_fingerprint().unwrap());
            assert_eq!(batch.holds_evidence(row), row == 0);
        }
        let mut page = batch.page_events().unwrap();
        assert_eq!(copy_encoded_batch_with_recency(&page, None, None, false).unwrap(), *batch.arrow());
        page[0].mask_as(EventOp::Delete);
        let masked = copy_encoded_batch_with_recency(&page, None, None, false).unwrap();
        assert_eq!(EventBatch::new(masked).unwrap().read_event(0).unwrap(), StoredEvent { operation: StoredOperation::DELETE, ..events[0].clone() });

        let mut fields = batch.arrow().schema().fields().to_vec();
        let mut columns = batch.arrow().columns().to_vec();
        let index = fields.iter().position(|field| field.name() == DELETE_UNITS_FIELD).unwrap();
        fields[index] = Arc::new(delete_units_field());
        columns[index] = Arc::new(BinaryArray::from(vec![None, None, units.encoded()]));
        assert!(EventBatch::new(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()).is_err());
    }

    #[test]
    fn a_row_keeps_its_fingerprint_beside_rows_with_more_fields() {
        let event = |row: u8, fields: Vec<(&str, Value)>| StoredEvent {
            position: None, origin: Some(EventOrigin([row; 32])), entity_key: None, iid: Iid([row; 16]),
            system_from: Timestamp(10), commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(fields.into_iter().map(|(name, value)| (name.into(), value)).collect()),
        };
        let nested = |fields: Vec<(&str, Value)>| Value::Struct(fields.into_iter().map(|(name, value)| (name.into(), value)).collect());
        let old = event(1, vec![("id", Value::I64(1)), ("place", nested(vec![("x", Value::I64(2))]))]);
        let new = event(2, vec![
            ("added", Value::I64(3)), ("id", Value::I64(2)), ("place", nested(vec![("x", Value::I64(2)), ("y", Value::I64(4))])),
        ]);
        let int = || LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64).maybe();
        let place = LogicalType::Struct([("x".into(), int()), ("y".into(), int())].into_iter().collect());
        let fields = [("added".into(), int()), ("id".into(), int()), ("place".into(), place)].into_iter().collect();
        let page = EventBatch::new(build_event_batch(&[old.clone(), new], Some(fields), None).unwrap()).unwrap();
        let read = page.read_event(0).unwrap();
        assert_ne!(read, old, "the page gives the row the fields of its neighbour");
        assert_eq!(read.retained_history_fingerprint().unwrap(), old.retained_history_fingerprint().unwrap());

        let lost = event(1, vec![("id", Value::Null), ("place", nested(vec![("x", Value::I64(2))]))]);
        assert_ne!(lost.retained_history_fingerprint().unwrap(), old.retained_history_fingerprint().unwrap());
    }


    #[test]
    fn optional_columns_keep_one_order_whatever_the_order_they_came_in() {
        let memory = MemoryBudget::new(1 << 20);
        let event = StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid([4; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: None,
        };
        let page = FundedBatch::admit_raw(build_event_batch(&[event], None, None).unwrap(), &memory).unwrap();
        let page = append_empty_retry_horizons(&page, &memory).unwrap();
        let page = append_origins(&page, [Some(EventOrigin([1; 32]))], &memory).unwrap();
        let page = append_empty_delete_units(&page, &memory).unwrap();
        let position = EventPosition { transaction: rtdb_storage_encoding::position::TxId(1), ordinal: 0 };
        let page = append_event_positions(&page, [position], &memory).unwrap();
        let names: Vec<_> = page.schema().fields().iter().map(|field| field.name().as_str()).collect();
        assert_eq!(names[names.len() - OPTIONAL_COLUMNS.len()..], OPTIONAL_COLUMNS);
    }

    #[test]
    fn retry_horizon_survives_redaction_and_compaction_copy() {
        let memory = MemoryBudget::new(1 << 20);
        let bounded = StoredEvent {
            position: None, origin: Some(EventOrigin([1; 32])),
            entity_key: None, iid: Iid([4; 16]), system_from: Timestamp(10), commit_position: 0,
            valid_time: Interval::ALL, operation: StoredOperation::Put(StructFields::from([("v".into(), Value::I64(1))])),
            recency: None,
        };
        let perpetual = StoredEvent {
            origin: Some(EventOrigin([2; 32])), iid: Iid([5; 16]),
            ..bounded.clone()
        };
        let put_fields = StructFields::from([("v".into(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64))]);
        let raw = build_event_batch(&[bounded, perpetual], Some(put_fields), None).unwrap();
        let funded = FundedBatch::admit_raw(raw, &memory).unwrap();
        let with_horizons = append_retry_horizons(&funded, [Some(Timestamp(250)), None].into_iter(), &memory).unwrap();
        let batch = EventBatch::new(with_horizons.as_record_batch().clone()).unwrap();
        assert_eq!(batch.retry_horizon(0), Some(Timestamp(250)));
        assert_eq!(batch.retry_horizon(1), None);
        assert_eq!(batch.borrow_event(0).unwrap().retry_horizon, Some(Timestamp(250)));
        assert_eq!(batch.borrow_event(1).unwrap().retry_horizon, None);

        let mut page = batch.page_events().unwrap();
        page[0].redact([4; 32], 0);
        page[1].redact([5; 32], 1);
        let copied = copy_encoded_batch_with_recency(&page, None, None, false).unwrap();
        let copied = EventBatch::new(copied).unwrap();
        assert_eq!(copied.read_event(0).unwrap().operation, StoredOperation::Redacted);
        assert_eq!(copied.retry_horizon(0), Some(Timestamp(250)));
        assert_eq!(copied.read_event(1).unwrap().operation, StoredOperation::Redacted);
        assert_eq!(copied.retry_horizon(1), None);
    }

    #[test]
    fn event_pages_refuse_the_retired_ordinal_only_column() {
        let page = build_event_batch(&[], None, None).unwrap();
        let mut fields = page.schema().fields().to_vec();
        let mut columns = page.columns().to_vec();
        fields.push(Arc::new(Field::new("_event_ordinal", DataType::UInt64, false)));
        columns.push(Arc::new(arrow_array::UInt64Array::from(Vec::<u64>::new())));
        let old_page = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        assert!(EventBatch::new(old_page).is_err());
    }

    #[test]
    fn event_pages_refuse_the_retired_key_check_column() {
        let page = build_event_batch(&[], None, None).unwrap();
        let mut fields = page.schema().fields().to_vec();
        let mut columns = page.columns().to_vec();
        fields.push(Arc::new(Field::new("key_check", DataType::FixedSizeBinary(24), false)));
        columns.push(Arc::new(FixedSizeBinaryBuilder::new(24).finish()));
        let retired = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        assert!(EventBatch::new(retired.clone()).is_err());
        let bytes = rtdb_ipc::write_file(retired.schema_ref(), &[retired.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let projection = Some(vec![retired.schema().index_of("_iid").unwrap()]);
        assert!(crate::ipc::ArrowFile::open(bytes.into(), projection).is_err());
    }

    use rtdb_storage_encoding::logical::ScalarType;

    #[test]
    fn summary_uses_the_authenticated_history_coordinate() {
        let events = [
            StoredEvent {
                position: Some(EventPosition {
                    transaction: rtdb_storage_encoding::position::TxId(17),
                    ordinal: 1,
                }),
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: Iid([1; 16]),
                system_from: Timestamp(10),
                valid_time: Interval::ALL,
                operation: StoredOperation::DELETE,
                recency: None,
            },
            StoredEvent {
                position: Some(EventPosition {
                    transaction: rtdb_storage_encoding::position::TxId(19),
                    ordinal: 2,
                }),
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: Iid([3; 16]),
                system_from: Timestamp(13),
                valid_time: Interval::ALL,
                operation: StoredOperation::Erase,
                recency: None,
            },
        ];
        let batch = EventBatch::new(build_event_batch(&events, None, None).unwrap()).unwrap();
        let summary = batch
            .summary(|header| match header.position?.transaction.0 {
                17 => Some(rtdb_storage_encoding::coord::Version(40)),
                19 => Some(rtdb_storage_encoding::coord::Version(85)),
                _ => None,
            })
            .unwrap()
            .unwrap();

        assert_eq!(
            summary.position_range(),
            Some((rtdb_storage_encoding::coord::Version(40), rtdb_storage_encoding::coord::Version(85)))
        );
        assert_eq!(summary.iid_range(), (events[0].iid, events[1].iid));
        assert!(summary.may_hold_erase());
        assert_eq!(
            batch.summary(|_| None).unwrap().unwrap().position_range(),
            None
        );
    }

    #[test]
    fn a_redacted_event_retains_its_original_identity_and_valid_slice() {
        let position = EventPosition { transaction: rtdb_storage_encoding::position::TxId(17), ordinal: 2 };
        let origin = EventOrigin::at([7; 16], 2, rtdb_storage_encoding::coord::Version(17));
        let event = StoredEvent {
            position: None, origin: None, entity_key: None, commit_position: 0,
            iid: Iid([1; 16]), system_from: Timestamp(10),
            valid_time: Interval::from_micros(20, 30).unwrap(),
            operation: StoredOperation::Redacted, recency: None,
        };
        assert!(build_event_batch(std::slice::from_ref(&event), None, None).is_err());
        for event in [
            StoredEvent { position: Some(position), ..event.clone() },
            StoredEvent { origin: Some(origin), ..event },
        ] {
            let batch = EventBatch::new(build_event_batch(std::slice::from_ref(&event), None, None).unwrap()).unwrap();
            assert_eq!(batch.read_event(0).unwrap(), event);
            let page_event = &batch.page_events().unwrap()[0];
            assert_eq!(page_event.header(), event.header());
            assert_eq!(page_event.origin(), event.origin);
            let empty = StoredEvent { valid_time: Interval::from_micros(20, 20).unwrap(), ..event };
            assert!(build_event_batch(&[empty], None, None).is_err());
        }
    }

    #[test]
    fn a_mixed_event_page_keeps_positions_and_requires_origins_for_unpositioned_rows() {
        let legacy = StoredEvent {
            position: None, origin: Some(EventOrigin([1; 32])), entity_key: None, commit_position: u32::MAX,
            iid: Iid([1; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
            operation: StoredOperation::DELETE, recency: None,
        };
        let positioned = StoredEvent {
            position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(i64::MIN), ordinal: u64::MAX }),
            origin: None, commit_position: 0, ..legacy.clone()
        };
        let rows = [legacy.clone(), positioned.clone()];
        let memory = MemoryBudget::new(1 << 20);
        assert!(build_event_batch(&rows, None, None).is_err());
        let layout = Some(EventPositionLayout::Mixed);
        let batch = copy_compaction_batch(&rows, None, None, false, false, layout, &memory).unwrap();
        let page = EventBatch::new(batch.as_record_batch().clone()).unwrap();
        assert!(page.header(0).unwrap().precedence() < page.header(1).unwrap().precedence());
        for (index, event) in page.page_events().unwrap().iter().enumerate() {
            assert_eq!(page.read_event(index).unwrap(), rows[index]);
            assert_eq!(event.header(), rows[index].header());
            assert_eq!(event.origin(), rows[index].origin);
        }

        let anonymous = StoredEvent { origin: None, ..legacy };
        assert!(copy_compaction_batch(&[anonymous, positioned], None, None, false, false, layout, &memory).is_err());
        let batch = batch.as_record_batch();
        let mut columns = batch.columns().to_vec();
        columns[batch.schema_ref().index_of(EVENT_ORIGIN_FIELD).unwrap()] = Arc::new(origin_array([None, None]).unwrap());
        let anonymous = RecordBatch::try_new(batch.schema(), columns).unwrap();
        assert!(EventBatch::new(anonymous).is_err());
    }

    #[test]
    fn compacted_declaration_matches_the_empty_event_writer() {
        let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 280, scale: -200, bit_width: 128 });
        let variants = LogicalType::from_legs([LogicalType::Scalar(ScalarType::Utf8), LogicalType::Null, decimal.clone()]);
        let document = StructFields::from([
            ("z".into(), LogicalType::Struct(StructFields::from([
                ("nullable_decimal".into(), decimal.maybe()),
                ("variants".into(), variants),
            ])).maybe()),
            ("a".into(), LogicalType::Nothing),
        ]);
        for put in [None, Some(StructFields::new()), Some(document)] {
            for iid in [None, Some(RunEndWidth::I16), Some(RunEndWidth::I32), Some(RunEndWidth::I64)] {
                for (recency, redaction) in [(false, false), (true, false), (false, true), (true, true)] {
                    let expected = event_batch_with_recency::<StoredEvent>(&[], put.clone(), iid, recency, false, None, redaction, None).unwrap();
                    let declared = compacted_event_schema(put.clone(), iid, recency, redaction).unwrap();
                    assert_eq!(&declared, expected.schema_ref());
                }
            }
        }
    }

    #[test]
    fn the_columns_of_a_table_fit_one_page_schema_or_are_refused_alike_on_every_node() {
        let columns = |count: usize| (0..count).map(|column| (format!("c{column}"), LogicalType::Scalar(ScalarType::I64))).collect::<StructFields<_>>();
        let memory = MemoryBudget::new(1 << 30);
        require_event_layout(&columns(4096), &memory).unwrap();
        let refused = require_event_layout(&columns(65_536), &memory).unwrap_err();
        assert_eq!(refused.code, crate::errors::LAYOUT_SIZE);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn compacted_declaration_and_writer_reject_invalid_put_types() {
        let fields = Some(StructFields::from([
            ("invalid".into(), LogicalType::Scalar(ScalarType::FixedSizeBinary(-1))),
        ]));
        let expected = event_batch_with_recency::<StoredEvent>(&[], fields.clone(), None, false, false, None, false, None).unwrap_err();
        let actual = compacted_event_schema(fields, None, false, false).unwrap_err();
        assert_eq!(actual.code, expected.code);
        assert_eq!(actual.message, expected.message);
    }

    #[test]
    fn a_staged_put_charges_only_the_selected_part_of_its_large_source_buffer() {
        use arrow_array::{StringArray, StructArray};

        let other = "x".repeat(1 << 20);
        let strings = Arc::new(StringArray::from(vec!["selected", other.as_str()]));
        let documents = StructArray::try_new(vec![Field::new("v", DataType::Utf8, false)].into(), vec![strings], None).unwrap();
        let selected = Arc::new(documents.slice(0, 1));
        let memory = MemoryBudget::new(1 << 17);
        let header = EventHeader { position: None, commit_position: 0, iid: doc_iid(1), system_from: Timestamp(1), valid_time: Interval::ALL, op: EventOp::Put };
        assert!(selected.get_array_memory_size() > memory.limit_bytes());

        let batch = owned_put_batch(selected, &[header], None, &memory).unwrap();
        let event = EventBatch::new(batch.as_record_batch().clone()).unwrap().read_event(0).unwrap();

        assert_eq!(event.operation, StoredOperation::Put(StructFields::from([("v".into(), Value::Utf8("selected".into()))])));
        assert!(memory.used_bytes() < 4096);
        drop(batch);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_small_staged_put_releases_its_shared_source_record() {
        use arrow_array::{StringArray, StructArray};

        let content = StructArray::try_new(vec![Field::new("v", DataType::Utf8, false)].into(), vec![Arc::new(StringArray::from(vec!["kept"]))], None).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("doc", content.data_type().clone(), false), Field::new("other-op", DataType::Utf8, false)]));
        let other = "x".repeat(1 << 20);
        let source = RecordBatch::try_new(schema, vec![Arc::new(content), Arc::new(StringArray::from(vec![other.as_str()]))]).unwrap();
        let source_memory = MemoryBudget::new(1 << 22);
        let source = FundedBatch::admit_raw(source, &source_memory).unwrap();
        let memory = MemoryBudget::new(1 << 17);
        let header = EventHeader { position: None, commit_position: 0, iid: doc_iid(1), system_from: Timestamp(1), valid_time: Interval::ALL, op: EventOp::Put };

        let batch = owned_put_batch(Arc::clone(source.as_record_batch().column(0)), &[header], Some(source.retained_bytes()), &memory).unwrap();
        drop(source);

        assert_eq!(source_memory.used_bytes(), 0);
        let event = EventBatch::new(batch.as_record_batch().clone()).unwrap().read_event(0).unwrap();
        assert_eq!(event.operation, StoredOperation::Put(StructFields::from([("v".into(), Value::Utf8("kept".into()))])));
    }

    #[test]
    fn a_staged_put_that_cannot_fund_its_compaction_fails_instead_of_keeping_the_shared_buffer() {
        use arrow_array::{StringArray, StructArray};

        let other = "x".repeat(1 << 20);
        let strings = Arc::new(StringArray::from(vec!["selected", other.as_str()]));
        let documents = StructArray::try_new(vec![Field::new("v", DataType::Utf8, false)].into(), vec![strings], None).unwrap();
        let memory = MemoryBudget::new(16 << 10);
        let header = EventHeader { position: None, commit_position: 0, iid: doc_iid(1), system_from: Timestamp(1), valid_time: Interval::ALL, op: EventOp::Put };

        let error = funded_put_batch(Arc::new(documents.slice(0, 1)), &[header], &memory).unwrap_err();
        assert_eq!(error.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
        assert_eq!(memory.used_bytes(), 0);
    }

    fn page(value: Value) -> Vec<PageEvent> {
        let document = StructFields::from([("v".into(), value.clone())]);
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: doc_iid(1), system_from: Timestamp(1), valid_time: Interval::ALL, operation: StoredOperation::Put(document), recency: None };
        let types = StructFields::from([("v".into(), value.logical_type())]);
        EventBatch::new(build_event_batch(&[event], Some(types), None).unwrap()).unwrap().page_events().unwrap()
    }

    #[test]
    fn a_column_every_page_stores_under_its_output_layout_is_copied_from_the_pages() {
        let events = [page(Value::I64(1)), page(Value::I64(2))].concat();
        let ty = LogicalType::Scalar(ScalarType::I64);
        let field = to_field("v", &ty).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let selected = columns::gather_column(&events.iter().collect::<Vec<_>>(), &field, &ty, Some(&memory)).unwrap().unwrap();
        let values = selected.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
        assert_eq!(values.values().as_ref(), &[1, 2]);
    }

    #[test]
    fn a_column_stored_under_two_layouts_joins_their_arrow_vectors() {
        let events = [page(Value::I64(1)), page(Value::Utf8("a".into()))].concat();
        let events: Vec<_> = events.iter().collect();
        let integer = LogicalType::Scalar(ScalarType::I64);
        assert!(columns::gather_column(&events, &to_field("v", &integer).unwrap(), &integer, None).unwrap().is_none());
        let union = integer.join(&LogicalType::Scalar(ScalarType::Utf8));
        let field = to_field("v", &union).unwrap();
        let selected = columns::gather_column(&events, &field, &union, None).unwrap().unwrap();
        assert_eq!(rtdb_columnar::read_value(&field, selected.as_ref(), 0).unwrap(), Value::I64(1));
        assert_eq!(rtdb_columnar::read_value(&field, selected.as_ref(), 1).unwrap(), Value::Utf8("a".into()));
    }
}

/// A test row's iid: a fixed digest of its integer id, spread as keyed iids are.
#[cfg(test)]
fn doc_iid(id: i64) -> rtdb_storage_encoding::id::Iid {
    use sha2::Digest;
    rtdb_storage_encoding::id::Iid(sha2::Sha256::digest(id.to_be_bytes())[..16].try_into().expect("sixteen bytes"))
}

pub(crate) fn reject_retired_event_fields(schema: &Schema) -> Result<()> {
    if find_field(schema, "key_check").is_some() {
        return Err(invalid("The event page carries the retired key_check column"));
    }
    Ok(())
}
