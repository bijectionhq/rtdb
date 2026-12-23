//! Arrow event batch construction, projection, copy, spill, and compaction layouts.

mod columns;
mod legs;
mod selected;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, NullArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, UInt32Array, UnionArray,
    builder::{BinaryBuilder, FixedSizeBinaryBuilder},
    cast::AsArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit as ArrowTimeUnit, UnionFields, UnionMode};
use rtdb_budget::{credit::Credit, memory::{MemoryBudget, MemoryReservation}};
use rtdb_columnar::{
    FundedBatch, FundedBinaryBuilder, FundedBufferBuilder, FundedColumn, FundedColumnBuilder, FundedFixedSizeBinaryBuilder,
    IidView, build_array_refs, build_funded_column_refs, build_iids,
    build_struct_array, copy_array_refs, copy_funded_column_refs, iid_data_type,
    to_field,
};
use rtdb_value::{
    error::{Anomaly, Result},
    id::Iid,
    logical::{LogicalType, RunEndWidth, ScalarType},
    ordered::StructFields,
    time::{EventHeader, EventOp, EventOrigin, EventPosition, Interval},
    timestamp::Timestamp,
    value::Value,
};

use legs::{Leg, Legs, Unplaced};

use crate::event::{
    COMMIT_POSITION_FIELD, ENTITY_KEY_FIELD,
    DELETE_UNITS_FIELD, DeleteUnits, EVENT_ORIGIN_FIELD, EVENT_POSITION_FIELD, RETRY_HORIZON_FIELD, WRITE_ADMISSION_FIELD, EncodedEvent, EventAdmission, EventPage, EventPositionLayout, EventRef, PageEvent,
    PutColumn, PutFieldTypes, PutRef, PutText, StoredEvent, StoredOperation, commit_position_field, delete_units_field, entity_key_field,
    event_origin_field, event_position_field, event_size, invalid, retry_horizon_field, write_admission_field,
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
                let logical = put.field_type(position)?;
                self.logical.set(logical).expect("first put field read");
                logical
            }
        };
        let scalar = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        if let Some(strings) = self.strings && *scalar == LogicalType::Scalar(ScalarType::Utf8) {
            return Ok(if strings.is_null(put.offset) { PutText::Missing } else {
                PutText::Utf8(strings.value(put.offset))
            });
        }
        let field = &put.array.fields()[position];
        let array = put.array.column(position).as_ref();
        rtdb_columnar::text_cell(logical, field, array, put.offset)
    }
}

#[derive(Clone, Debug)]
pub struct EventBatch {
    batch: RecordBatch,
    iid: usize,
    system_from: usize,
    valid_from: usize,
    valid_to: usize,
    op: usize,
    /// Its operation union has a put leg, which fixes the tag of each leg ([`legs::leg`]).
    has_put: bool,
    recency: Option<usize>,
    entity_keys: Option<usize>,
    commit_positions: Option<usize>,
    origins: Option<usize>,
    event_positions: Option<usize>,
    admissions: Option<usize>,
    units: Option<usize>,
    retry_horizons: Option<usize>,
    /// The put leg's logical type, derived from its field on the first put read.
    put_type: std::sync::Arc<std::sync::OnceLock<LogicalType>>,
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
const OPTIONAL_COLUMNS: [&str; 5] =
    [EVENT_ORIGIN_FIELD, EVENT_POSITION_FIELD, WRITE_ADMISSION_FIELD, DELETE_UNITS_FIELD, RETRY_HORIZON_FIELD];

/// Where the optional column `name` goes: before the first one behind it that the page has.
fn optional_column_place(schema: &Schema, name: &str) -> usize {
    OPTIONAL_COLUMNS.iter().skip_while(|column| **column != name).skip(1)
        .find_map(|later| find_field(schema, later)).unwrap_or(schema.fields().len())
}

impl EventBatch {
    pub fn new(batch: RecordBatch) -> Result<Self> {
        let schema = batch.schema();
        let field_index = |name: &str| find_field(&schema, name).ok_or_else(|| invalid(format!("Missing event field {name}")));
        let iid = field_index("_iid")?;
        IidView::new(batch.column(iid).as_ref())?;
        let system_from = field_index("_system_from")?;
        let valid_from = field_index("_valid_from")?;
        let valid_to = field_index("_valid_to")?;
        let op = field_index("op")?;
        let recency = find_field(&schema, "_recency");
        let entity_keys = find_field(&schema, ENTITY_KEY_FIELD);
        reject_retired_event_fields(&schema)?;
        let commit_positions = find_field(&schema, COMMIT_POSITION_FIELD);
        let origins = find_field(&schema, EVENT_ORIGIN_FIELD);
        let event_positions = find_field(&schema, EVENT_POSITION_FIELD);
        let admissions = find_field(&schema, WRITE_ADMISSION_FIELD);
        if let Some(index) = admissions
            && (!schema.field(index).is_nullable() || !batch.column(index).as_any().is::<BinaryArray>())
        {
            return Err(invalid("Write admission requires a nullable binary column"));
        }
        let units = find_field(&schema, DELETE_UNITS_FIELD);
        if let Some(index) = units
            && (!schema.field(index).is_nullable() || !batch.column(index).as_any().is::<BinaryArray>())
        {
            return Err(invalid("Delete units require a nullable binary column"));
        }
        let retry_horizons = find_field(&schema, RETRY_HORIZON_FIELD);
        if let Some(index) = retry_horizons
            && (!schema.field(index).is_nullable() || !batch.column(index).as_any().is::<Int64Array>())
        {
            return Err(invalid("Retry horizons require a nullable Int64 column"));
        }
        if let Some(index) = origins && schema.field(index).data_type() != &DataType::FixedSizeBinary(EventOrigin::WIDTH) {
            return Err(invalid("Event origins have an invalid binary width"));
        }
        if let Some(index) = event_positions {
            let positions = batch.column(index);
            if schema.field(index).data_type() != &DataType::FixedSizeBinary(EventPosition::WIDTH) {
                return Err(invalid("Event positions require a fixed-width binary column"));
            }
            if positions.null_count() != 0
                && (!schema.field(index).is_nullable() || origins.is_none_or(|origin| {
                    let origins = batch.column(origin);
                    (0..batch.num_rows()).any(|row| positions.is_null(row) && origins.is_null(row))
                }))
            {
                return Err(invalid("A missing event position in a mixed page requires an event origin"));
            }
        }
        if find_field(&schema, "_event_ordinal").is_some() {
            return Err(invalid("Event pages require the current position encoding"));
        }
        if entity_keys.is_some() && commit_positions.is_none() {
            return Err(invalid("Governed event pages require commit positions"));
        }
        if let Some(index) = entity_keys
            && (schema.field(index).is_nullable()
                || batch.column(index).as_any().downcast_ref::<BinaryArray>().is_none()
                || batch.column(index).null_count() != 0)
        {
            return Err(invalid("Governed events require non-null binary entity keys"));
        }
        if let Some(index) = commit_positions
            && (schema.field(index).is_nullable()
                || !batch.column(index).as_any().is::<UInt32Array>()
                || batch.column(index).null_count() != 0)
        {
            return Err(invalid("Governed events require non-null UInt32 commit positions"));
        }
        for index in [Some(system_from), Some(valid_from), Some(valid_to), recency].into_iter().flatten() {
            if batch.column(index).as_any().downcast_ref::<TimestampMicrosecondArray>().is_none() || batch.column(index).null_count() != 0 {
                return Err(invalid(format!("{} must contain non-null microsecond timestamps", schema.field(index).name())));
            }
        }
        if !matches!(schema.field(op).data_type(), DataType::Union(_, UnionMode::Dense)) || !batch.column(op).as_any().is::<UnionArray>() {
            return Err(invalid("Event operations must use a dense Arrow union"));
        }
        let DataType::Union(op_fields, _) = schema.field(op).data_type() else { return Err(invalid("Missing operation fields")); };
        let mut operations = op_fields.iter().peekable();
        for (tag, name) in [(0, "delete"), (1, "erase")] {
            if !operations.next().is_some_and(|(id, field)| id == tag && field.name() == name && field.data_type() == &DataType::Null) {
                return Err(invalid("Event operation unions start with delete and erase"));
            }
        }
        let mut next_tag = 2;
        let mut has_put = false;
        if operations.peek().is_some_and(|(_, field)| field.name() == "put") {
            let (id, field) = operations.next().expect("a put field was found");
            if id != next_tag || !matches!(field.data_type(), DataType::Struct(_)) {
                return Err(invalid("A put operation requires the canonical tag and a document struct"));
            }
            next_tag += 1;
            has_put = true;
        }
        if let Some((id, field)) = operations.next()
            && (id != next_tag || field.name() != "redacted" || field.data_type() != &DataType::Null
                || operations.next().is_some())
        {
            return Err(invalid("The final event operation must be redacted with a null payload"));
        }
        let view = Self { batch, iid, system_from, valid_from, valid_to, op, has_put, recency, entity_keys, commit_positions, origins, event_positions, admissions, units, retry_horizons, put_type: Default::default() };
        if let Some(admissions) = view.admissions() {
            for (row, admission) in admissions.iter().enumerate() {
                if let Some(admission) = admission
                    && (admission.is_empty() || view.header(row)?.op == EventOp::Redacted)
                {
                    return Err(invalid("Empty admission or evidence retained on a redacted event"));
                }
            }
        }
        if let Some(units) = view.units() {
            for (row, units) in units.iter().enumerate() {
                if let Some(units) = units {
                    if view.header(row)?.op != EventOp::Delete {
                        return Err(invalid("Only a delete carries delete units"));
                    }
                    DeleteUnits::from_encoded(units)?;
                }
            }
        }
        Ok(view)
    }

    /// Reuses this batch's validated schema layout for `batch` when both share the exact same `SchemaRef`
    /// and carry no optional origin, admission, or retired governance columns.
    pub fn with_same_schema(&self, batch: RecordBatch) -> Result<Self> {
        if !std::sync::Arc::ptr_eq(self.batch.schema_ref(), batch.schema_ref())
            || self.admissions.is_some()
            || self.units.is_some()
            || self.origins.is_some()
            || self.entity_keys.is_some()
            || self.commit_positions.is_some()
        {
            return Self::new(batch);
        }
        IidView::new(batch.column(self.iid).as_ref())?;
        if let Some(index) = self.event_positions && batch.column(index).null_count() != 0 {
            return Self::new(batch);
        }
        for index in [Some(self.system_from), Some(self.valid_from), Some(self.valid_to), self.recency].into_iter().flatten() {
            if batch.column(index).null_count() != 0 {
                return Err(invalid("Event timestamp column must be non-null"));
            }
        }
        Ok(Self {
            batch,
            iid: self.iid,
            system_from: self.system_from,
            valid_from: self.valid_from,
            valid_to: self.valid_to,
            op: self.op,
            has_put: self.has_put,
            recency: self.recency,
            entity_keys: self.entity_keys,
            commit_positions: self.commit_positions,
            origins: self.origins,
            event_positions: self.event_positions,
            admissions: self.admissions,
            units: self.units,
            retry_horizons: self.retry_horizons,
            put_type: std::sync::Arc::clone(&self.put_type),
        })
    }

    pub fn put_text_column(&self, name: &str) -> PutTextColumn<'_> {

        let field = self.operations().ok().and_then(|operations| {
            let DataType::Union(fields, _) = operations.data_type() else { return None; };
            let (id, _) = fields.iter().find(|(_, field)| field.name() == "put")?;
            operations.child(id).as_any().downcast_ref::<StructArray>()
        });
        let position = field.and_then(|array| array.fields().iter().position(|field| field.name() == name));
        let strings = field.zip(position).and_then(|(array, position)| array.column(position).as_any().downcast_ref::<StringArray>());
        PutTextColumn { batch: self, position, strings, logical: Default::default() }
    }

    pub fn arrow(&self) -> &RecordBatch { &self.batch }

    /// Returns the retained allocation for the decoded put layout, if it has been read.
    pub fn cached_put_type_bytes(&self) -> Result<usize> {
        self.put_type.get().map_or(Ok(0), LogicalType::retained_bytes)
    }

    /// Summarizes one page using authenticated history positions supplied by its caller.
    pub fn summary(
        &self,
        mut position_of: impl FnMut(EventHeader) -> Option<rtdb_value::coord::Version>,
    ) -> Result<Option<crate::trie::Summary>> {
        let read = self.prepare_page_events()?;
        crate::trie::try_summarize((0..self.len()).map(|index| {
            let event = read(index)?;
            let header = event.header();
            Ok(crate::trie::PieceHeader {
                iid: header.iid,
                valid_time: header.valid_time,
                system_from: header.system_from,
                recency: event.recency,
                position: position_of(header),
                op: header.op,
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

    /// Binds a page once so callers can validate or project rows without retaining descriptors.
    pub fn prepare_page_events(&self) -> Result<impl Fn(usize) -> Result<PageEvent> + '_> {
        let union = self.operations()?;
        let DataType::Union(fields, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let put = match fields.iter().find(|(_, leg)| leg.name() == "put") {
            Some((id, leg)) => {
                let array = union.child(id).as_any().downcast_ref::<StructArray>().ok_or_else(|| invalid("Put operations must contain document structs"))?.clone();
                let LogicalType::Struct(types) = rtdb_columnar::from_field(leg)? else { return Err(invalid("A put operation must contain a document struct")) };
                Some((array, types.into_iter().map(|(_, ty)| ty).collect()))
            }
            None => None,
        };
        let page = Arc::new(EventPage { put, keys: self.keys().cloned(), admissions: self.admissions().cloned(), units: self.units().cloned() });
        let mut ops = [None; 128];
        for (id, _) in fields.iter() {
            if let Ok(at) = usize::try_from(id) { ops[at] = legs::leg(id, self.has_put).map(leg_op); }
        }
        let iids = IidView::new(self.batch.column(self.iid).as_ref())?;
        let times = |index: usize| self.batch.column(index).as_any().downcast_ref::<TimestampMicrosecondArray>().map(|array| array.values()).ok_or_else(|| invalid("Event timestamp array type changed"));
        let (system_from, valid_from, valid_to) = (times(self.system_from)?, times(self.valid_from)?, times(self.valid_to)?);
        let recency = self.recency.map(times).transpose()?;
        let positions = self.positions();
        let fixed = |index: Option<usize>, message| {
            index.map(|index| self.batch.column(index).as_any().downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| invalid(message))).transpose()
        };
        let origins = self.origins()?;
        let event_positions = fixed(self.event_positions, "Event position array type changed")?;
        let retry_horizons = self.retry_horizons();
        Ok(move |row| {
            if row >= self.len() { return Err(invalid("Event row exceeds batch length")); }
            let op = usize::try_from(union.type_id(row)).ok().and_then(|id| ops[id]).ok_or_else(|| invalid("Event operation type ID has no leg"))?;
            let origin = origins.filter(|origins| origins.is_valid(row)).map(|origins| {
                EventOrigin(origins.value(row).try_into().expect("validated event origin width"))
            });
            let valid_time = Interval::new(Timestamp(valid_from[row]), Timestamp(valid_to[row]))?;
            let iid = iids.get(row)?;
            let position = Self::decode_position(event_positions, row)?;
            Self::require_redacted_position(op, origin, position, valid_time)?;
            let retry_horizon = retry_horizons.filter(|horizons| horizons.is_valid(row)).map(|horizons| Timestamp(horizons.value(row)));
            Ok(PageEvent { page: Arc::clone(&page), offset: union.value_offset(row), row, iid, system_from: Timestamp(system_from[row]),
                position,
                commit_position: positions.map_or(0, |positions| positions.value(row)),
                valid_time, op, recency: recency.map(|recency| Timestamp(recency[row])), origin, retry_horizon,
                retains_admission: op != EventOp::Redacted, bytes: std::sync::OnceLock::new() })
        })
    }
    /// The dense union of each row's operation, whose put leg holds its document.
    pub fn operations(&self) -> Result<&UnionArray> {
        self.batch.column(self.op).as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Event operation array type changed"))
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
        if !legs.iter().any(|(id, field)| id == leg && field.name() == "put") { return Ok(false); }
        let put = union.child(leg).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Put operations must contain document structs"))?;
        let Some(index) = put.fields().iter().position(|field| field.name() == name) else { return Ok(false); };
        let offset = union.value_offset(row);
        let cell = rtdb_columnar::ArrowCell { field: &put.fields()[index], array: put.column(index).as_ref(), row: offset };
        cell.is_null().map(|null| !null)
    }

    /// Borrows the raw binary bytes of a winning put row's column, or `None` if absent, null, or not binary.
    pub fn put_binary_cell(&self, row: usize, name: &str) -> Result<Option<&[u8]>> {
        let union = self.operations()?;
        if row >= union.len() { return Err(invalid("Event row is out of bounds")); }
        let DataType::Union(legs, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let leg = union.type_id(row);
        if !legs.iter().any(|(id, field)| id == leg && field.name() == "put") { return Ok(None); }
        let put = union.child(leg).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Put operations must contain document structs"))?;
        let Some(index) = put.fields().iter().position(|field| field.name() == name) else { return Ok(None); };
        let offset = union.value_offset(row);
        let cell = rtdb_columnar::ArrowCell { field: &put.fields()[index], array: put.column(index).as_ref(), row: offset }.physical()?;
        if cell.array.is_null(cell.row) { return Ok(None); }
        if let Some(array) = cell.array.as_any().downcast_ref::<arrow_array::BinaryArray>() {
            return Ok(Some(array.value(cell.row)));
        }
        if let Some(array) = cell.array.as_any().downcast_ref::<arrow_array::LargeBinaryArray>() {
            return Ok(Some(array.value(cell.row)));
        }
        if let Some(array) = cell.array.as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>() {
            return Ok(Some(array.value(cell.row)));
        }
        Ok(None)
    }

    /// Validates the page headers and visits erasure rows with one operation and IID view.
    pub fn visit_erasures(&self, mut check: impl FnMut() -> Result<()>, mut visit: impl FnMut(usize, Option<(Iid, Timestamp)>) -> Result<()>) -> Result<()> {
        let union = self.operations()?;
        let DataType::Union(legs, _) = union.data_type() else { return Err(invalid("Missing operation union fields")); };
        let mut erase = None;
        let mut valid_operations = [false; 128];
        for (id, leg) in legs.iter() {
            if let Ok(id) = usize::try_from(id) { valid_operations[id] = true; }
            if leg.name() == "erase" { erase = Some(id); }
        }
        let iids = IidView::new(self.batch.column(self.iid).as_ref())?;
        for (row, &id) in union.type_ids().iter().enumerate() {
            check()?;
            if id < 0 || !valid_operations[id as usize] {
                return Err(invalid("Event operation type ID has no leg"));
            }
            let iid = iids.get(row)?;
            Interval::new(self.timestamp(self.valid_from, row)?, self.timestamp(self.valid_to, row)?)?;
            let erased = if Some(id) == erase { Some((iid, self.timestamp(self.system_from, row)?)) } else { None };
            visit(row, erased)?;
        }
        Ok(())
    }
    pub fn len(&self) -> usize { self.batch.num_rows() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// Whether the event still stores protected evidence: a write admission, or the units of a delete.
    pub fn holds_evidence(&self, row: usize) -> bool { self.admission_at(row).is_some() || self.units_at(row).is_some() }

    pub fn has_entity_keys(&self) -> bool { self.entity_keys.is_some() }
    pub fn has_redacted_leg(&self) -> bool {
        matches!(self.batch.schema_ref().field(self.op).data_type(),
            DataType::Union(legs, _) if legs.iter().any(|(_, leg)| leg.name() == "redacted"))
    }
    pub fn has_commit_positions(&self) -> bool { self.commit_positions.is_some() }
    pub fn has_origin_column(&self) -> bool { self.origins.is_some() }
    pub fn has_position_column(&self) -> bool { self.event_positions.is_some() }

    pub fn origin(&self, row: usize) -> Result<Option<EventOrigin>> {
        if row >= self.len() { return Err(invalid("Event row exceeds batch length")); }
        Ok(self.origins()?.and_then(|origins| origins.is_valid(row)
            .then(|| EventOrigin(origins.value(row).try_into().expect("validated event origin width")))))
    }

    pub(crate) fn origins(&self) -> Result<Option<&FixedSizeBinaryArray>> {
        self.origins.map(|index| self.batch.column(index).as_any().downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| invalid("Event origin array type changed"))).transpose()
    }

    fn event_position(&self, row: usize) -> Result<Option<EventPosition>> {
        let Some(index) = self.event_positions else { return Ok(None); };
        let positions = self.batch.column(index).as_any().downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| invalid("Event position array type changed"))?;
        Self::decode_position(Some(positions), row)
    }

    fn decode_position(column: Option<&FixedSizeBinaryArray>, row: usize) -> Result<Option<EventPosition>> {
        column.filter(|positions| positions.is_valid(row)).map(|positions| {
            positions.value(row).try_into().map(EventPosition::from_bytes).map_err(invalid)
        }).transpose()
    }

    fn keys(&self) -> Option<&BinaryArray> {
        self.entity_keys.and_then(|index| self.batch.column(index).as_any().downcast_ref::<BinaryArray>())
    }

    fn positions(&self) -> Option<&UInt32Array> {
        self.commit_positions.and_then(|index| self.batch.column(index).as_any().downcast_ref::<UInt32Array>())
    }

    fn admissions(&self) -> Option<&BinaryArray> {
        self.admissions.and_then(|index| self.batch.column(index).as_any().downcast_ref::<BinaryArray>())
    }

    fn admission_at(&self, row: usize) -> Option<&[u8]> {
        self.admissions().filter(|admissions| admissions.is_valid(row)).map(|admissions| admissions.value(row))
    }

    fn units(&self) -> Option<&BinaryArray> {
        self.units.and_then(|index| self.batch.column(index).as_any().downcast_ref::<BinaryArray>())
    }

    fn units_at(&self, row: usize) -> Option<&[u8]> {
        self.units().filter(|units| units.is_valid(row)).map(|units| units.value(row))
    }

    fn retry_horizons(&self) -> Option<&Int64Array> {
        self.retry_horizons.and_then(|index| self.batch.column(index).as_any().downcast_ref::<Int64Array>())
    }

    pub fn retry_horizon(&self, row: usize) -> Option<Timestamp> {
        self.retry_horizons().filter(|horizons| horizons.is_valid(row)).map(|horizons| Timestamp(horizons.value(row)))
    }

    pub fn entity_key(&self, row: usize) -> Result<Option<&[u8]>> {
        if row >= self.len() { return Err(invalid("Event row exceeds batch length")); }
        Ok(self.keys().map(|keys| keys.value(row)))
    }

    pub fn iids(&self) -> Result<IidView<'_>> {
        IidView::new(self.batch.column(self.iid).as_ref())
    }

    pub fn iid(&self, row: usize) -> Result<Iid> {
        self.iids()?.get(row)
    }

    pub fn header(&self, row: usize) -> Result<EventHeader> {
        if row >= self.len() { return Err(invalid("Event row exceeds batch length")); }
        self.operation(row)?;
        let op = legs::leg(self.operations()?.type_id(row), self.has_put).map(leg_op)
            .ok_or_else(|| invalid("Event operation type ID has no leg"))?;
        let valid_time = Interval::new(self.timestamp(self.valid_from, row)?, self.timestamp(self.valid_to, row)?)?;
        let position = self.event_position(row)?;
        if op == EventOp::Redacted {
            Self::require_redacted_position(op, self.origin(row)?, position, valid_time)?;
        }
        Ok(EventHeader {
            position,
            commit_position: self.positions().map_or(0, |positions| positions.value(row)),
            iid: self.iid(row)?,
            system_from: self.timestamp(self.system_from, row)?,
            valid_time,
            op,
        })
    }

    fn require_redacted_position(
        op: EventOp, origin: Option<EventOrigin>, position: Option<EventPosition>, valid: Interval,
    ) -> Result<()> {
        if op == EventOp::Redacted && ((origin.is_none() && position.is_none()) || valid.is_empty()) {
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
        let recency = self.recency.map(|index| self.timestamp(index, row)).transpose()?;
        Ok(EventRef {
            header, recency, put, entity_key: self.entity_key(row)?, origin: self.origin(row)?, admission: self.admission_at(row),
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
        let mut bytes = size_of::<StoredEvent>() + 512;
        for data in [self.entity_key(row)?, self.admission_at(row), self.units_at(row)].into_iter().flatten() {
            bytes = bytes.checked_add(data.len()).ok_or_else(event_size)?;
        }
        if header.op == EventOp::Put {
            let (field, array, offset) = self.operation(row)?;
            if self.put_type.get().is_none() {
                bytes = bytes.checked_add(rtdb_columnar::estimate_read_schema_bytes(field)?).ok_or_else(event_size)?;
            }
            if let Some(columns) = columns {
                let put = array.as_any().downcast_ref::<StructArray>().filter(|put| offset < put.len())
                    .ok_or_else(|| invalid("A put operation must contain a document struct"))?;
                for name in columns {
                    let Some(index) = put.fields().iter().position(|field| field.name() == name) else { continue };
                    let child = &put.fields()[index];
                    let cell = if child.data_type() == &DataType::Null && !child.is_nullable() {
                        size_of::<Value>()
                    } else {
                        rtdb_columnar::estimate_read_cell_bytes(child, put.column(index).as_ref(), offset)?
                    };
                    bytes = bytes.checked_add(cell).and_then(|n| n.checked_add(name.len()))
                        .and_then(|n| n.checked_add(256)).ok_or_else(event_size)?;
                }
            } else {
                bytes = bytes.checked_add(rtdb_columnar::estimate_read_cell_bytes(field, array.as_ref(), offset)?)
                    .ok_or_else(event_size)?;
            }
        }
        memory.reserve(bytes)
    }

    /// Reads the event header and only the selected cells of a put. None reads the entire document.
    pub fn read_event_with_put_columns(&self, row: usize, columns: Option<&[String]>) -> Result<StoredEvent> {
        let header = self.header(row)?;
        let operation = match header.op {
            EventOp::Put => {
                let document = if let Some(columns) = columns {
                    let event = self.borrow_event(row)?;
                    let put = event.put.ok_or_else(|| invalid("Only a put event has document cells"))?;
                    let mut document = StructFields::new();
                    for name in columns {
                        if let Some(position) = put.position(name) {
                            document.insert(name.clone(), put.value(name, put.field_type(position)?)?);
                        }
                    }
                    document
                } else {
                    self.read_put_document(row)?
                };
                StoredOperation::Put(document)
            },
            EventOp::Delete => StoredOperation::Delete(match self.units_at(row) {
                Some(units) => DeleteUnits::from_encoded(units)?,
                None => DeleteUnits::NONE,
            }),
            EventOp::Erase => StoredOperation::Erase,
            EventOp::Redacted => StoredOperation::Redacted,
        };
        Ok(StoredEvent { admission: self.admission_at(row).map(EventAdmission::from_encoded).transpose()?,
            position: header.position, origin: self.origin(row)?, commit_position: header.commit_position, entity_key: self.entity_key(row)?.map(Arc::from), iid: header.iid, system_from: header.system_from, valid_time: header.valid_time, operation,
            recency: self.recency.map(|index| self.timestamp(index, row)).transpose()? })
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
        let union = self.batch.column(self.op).as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Event operation array type changed"))?;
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
        admission: None,
        position: Some(EventPosition { transaction: rtdb_value::position::TxId(5), ordinal: 1 }),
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
    let event = StoredEvent { admission: None, position: None,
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
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn borrowed_events_validate_the_put_layout_when_a_put_is_read() {
    let fields = StructFields::from([("body".into(), LogicalType::Scalar(ScalarType::Utf8))]);
    let events = [StoredOperation::DELETE, StoredOperation::Put(StructFields::from([
        ("body".into(), Value::Utf8("indexed text".into())),
    ]))].into_iter().map(|operation| StoredEvent { admission: None, position: None,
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
                (rtdb_columnar::EXTENSION_NAME_KEY.to_owned(), "unrecognized".into()),
            ].into_iter().collect()))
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
    let (header_charge, metadata) = event_charges(events.len(), put_fields.as_ref(), memory)?;
    let batch = event_batch(events, put_fields, None, copy, Some(memory), false, None)?;
    finish_event_batch(batch, header_charge, metadata, memory)
}

fn event_charges(rows: usize, put_fields: Option<&StructFields<LogicalType>>, memory: &Arc<MemoryBudget>) -> Result<(Arc<MemoryReservation>, usize)> {
    let metadata = event_schema_bytes(put_fields)?;
    let headers = rows.checked_mul(256).and_then(|bytes| bytes.checked_add(65_536)).ok_or_else(event_size)?;
    let charge = memory.reserve(metadata.checked_add(headers).ok_or_else(event_size)?)?;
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
    let lease = Arc::get_mut(&mut charge).expect("event batch construction owns its reservation");
    if non_put_bytes <= lease.bytes() {
        lease.shrink_to(non_put_bytes)?;
    } else {
        lease.grow_to(non_put_bytes)?;
    }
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
    if types > MAX_LAYOUT_BYTES { return Err(layout_too_large()); }
    let _types = memory.reserve(types)?;
    let schema = event_schema(Some(put_fields), Some(RunEndWidth::I32), true, true)?;
    let layout = rtdb_columnar::ipc::schema_translation_bound(&schema)?;
    if layout > MAX_LAYOUT_BYTES - types { return Err(layout_too_large()); }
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
    if iids.value_length() != 16 || iids.null_count() != 0
        || delete_intervals.as_ref().is_some_and(|intervals| intervals.len() != rows)
    {
        return Err(invalid("Tombstone IIDs and valid-time bounds disagree"));
    }
    build_tombstone_batch(rows, || {
        FixedSizeBinaryArray::try_new(16, iids.value_data().to_vec().into(), None).map_err(invalid)
    }, system_time, delete_intervals, memory)
}

pub fn owned_delete_batch(
    iids: impl ExactSizeIterator<Item = Result<Iid>>, system_time: Timestamp, valid_time: Interval,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let rows = iids.len();
    build_tombstone_batch(rows, || {
        let mut column = FixedSizeBinaryBuilder::with_capacity(rows, 16);
        for iid in iids {
            column.append_value(iid?.0).map_err(invalid)?;
        }
        Ok(column.finish())
    }, system_time, Some(std::iter::repeat_n(valid_time, rows).map(Ok)), memory)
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
    put_batch(documents, headers, None, source_bytes, false, memory)
}

/// Stages puts whose document buffers already carry their allocation grants.
/// A compacted document and the event columns receive their own grants.
pub fn funded_put_batch(documents: ArrayRef, headers: &[EventHeader], memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    put_batch(documents, headers, None, None, true, memory)
}


fn put_batch(
    documents: ArrayRef, headers: &[EventHeader], keys: Option<BinaryArray>, source_bytes: Option<usize>,
    funded: bool, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    if documents.len() != headers.len() || documents.null_count() != 0
        || !matches!(documents.data_type(), DataType::Struct(_))
        || headers.iter().any(|header| header.op != EventOp::Put || (keys.is_none() && header.commit_position != 0)) {
        return Err(invalid("Put headers and their Arrow documents disagree"));
    }
    let retained = documents.get_array_memory_size().max(source_bytes.unwrap_or_default());
    let field = Field::new("put", documents.data_type().clone(), false);
    let document_layout_bytes = if funded { field.size() } else { 0 };
    let mut selected = documents.len().checked_mul(64).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(event_size)?;
    if selected < retained {
        for row in 0..documents.len() {
            selected = selected.checked_add(rtdb_columnar::estimate_event_copy_cell_bytes(&field, documents.as_ref(), row)?).ok_or_else(event_size)?;
            if selected >= retained { break; }
        }
    }
    // A source record can share one large document buffer across thousands of small puts, so they are compacted;
    // keeping the shared buffer when the copy cannot be funded would hold more memory exactly when there is least.
    let (documents, copy) = if selected < retained {
        let layout = rtdb_columnar::ipc::schema_translation_bound(&Schema::new(vec![field]))?;
        let scratch = memory.reserve(selected.checked_add(layout).ok_or_else(event_size)?)?;
        let cells = (0..documents.len()).map(|row| Some((0, row))).collect::<Vec<_>>();
        (rtdb_columnar::copy_event_cells(&[documents.as_ref()], &cells)?, Some(scratch))
    } else {
        (documents, None)
    };
    let shared = funded && copy.is_none();
    let shared_bytes = if shared { documents.get_buffer_memory_size() } else { 0 };
    let layout_bytes = if shared { document_layout_bytes } else { 0 };
    let document_bytes = documents.get_array_memory_size().checked_sub(shared_bytes).ok_or_else(event_size)?;
    // Per-row fixed event columns: 16-byte IID, 3 timestamps, op union tag+offset, optional commit/event positions, alignment slack.
    const EVENT_HEADER_COLUMNS_BYTES: usize = 16
        + 3 * std::mem::size_of::<i64>()
        + std::mem::size_of::<i8>()
        + std::mem::size_of::<i32>()
        + std::mem::size_of::<u32>()
        + std::mem::size_of::<i64>()
        + 16;
    let bound = headers.len().checked_mul(EVENT_HEADER_COLUMNS_BYTES).and_then(|bytes| bytes.checked_add(document_bytes))
        .and_then(|bytes| bytes.checked_add(keys.as_ref().map_or(0, Array::get_array_memory_size)))
        .and_then(|bytes| bytes.checked_add(layout_bytes))
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(event_size)?;
    let mut reservation = if let Some(mut reservation) = copy {
        let lease = Arc::get_mut(&mut reservation).expect("put copy owns its reservation");
        if bound > lease.bytes() { lease.grow_to(bound)?; } else { lease.shrink_to(bound)?; }
        reservation
    } else { memory.reserve(bound)? };
    let fields = operation_fields(Some(documents.data_type().clone()), false);
    let offsets = (0..headers.len()).map(|offset| i32::try_from(offset).map_err(invalid)).collect::<Result<Vec<_>>>()?;
    let operations = UnionArray::try_new(fields, ScalarBuffer::from(vec![2; headers.len()]), Some(ScalarBuffer::from(offsets)),
        vec![Arc::new(NullArray::new(0)), Arc::new(NullArray::new(0)), documents]).map_err(invalid)?;
    let mut batch = event_columns(headers, Arc::new(operations), None, None)?;
    if let Some(keys) = keys {
        let mut fields = batch.schema().fields().to_vec();
        fields.push(Arc::new(entity_key_field()));
        fields.push(Arc::new(commit_position_field()));
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(keys));
        columns.push(Arc::new(UInt32Array::from_iter_values(headers.iter().map(|header| header.commit_position))));
        batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)?;
    }
    let batch = with_event_positions(batch, headers.iter().map(|header| header.position), None)?;
    let retained = batch.get_array_memory_size().checked_sub(shared_bytes)
        .and_then(|bytes| bytes.checked_add(layout_bytes)).ok_or_else(event_size)?;
    Arc::get_mut(&mut reservation).expect("put construction owns its reservation").shrink_to(retained)?;
    if !shared { return FundedBatch::admit_transport(batch, reservation, None); }

    let credit = Credit::with_chunk(memory, 0);
    let op_index = batch.schema_ref().index_of("op").map_err(invalid)?;
    let schema = batch.schema();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (index, column) in batch.columns().iter().enumerate() {
        if index != op_index {
            let col_res = memory.reserve(column.get_array_memory_size())?;
            columns.push(FundedColumn::admit_transport(Arc::clone(column), col_res, None)?);
        } else {
            let (fields, types, offsets, children) = column.as_union().clone().into_parts();
            let mut type_builder = FundedBufferBuilder::<i8>::with_capacity(&credit, types.len())?;
            type_builder.append_slice(types.as_ref())?;
            let funded_types = type_builder.finish_scalar();
            let funded_offsets = match offsets {
                Some(values) => {
                    let mut off_builder = FundedBufferBuilder::<i32>::with_capacity(&credit, values.len())?;
                    off_builder.append_slice(values.as_ref())?;
                    Some(off_builder.finish_scalar())
                }
                None => None,
            };
            let funded_children = children
                .into_iter()
                .map(|child| FundedColumn::admit_transport(child, memory.reserve(0)?, None))
                .collect::<Result<Vec<_>>>()?;
            columns.push(FundedColumn::from_union(fields, funded_types, funded_offsets, funded_children)?);
        }
    }
    drop(reservation);
    FundedBatch::from_columns(schema, columns, headers.len())
}

/// A batch has a `put` leg when it holds a put or declares document columns, as the reference's relation gains one.
fn event_batch<E: EncodedEvent>(events: &[E], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, copy: bool, memory: Option<&Arc<MemoryBudget>>, redacted_leg: bool, positions: Option<EventPositionLayout>) -> Result<RecordBatch> {
    let mut puts = Vec::new();
    let put_fields = put_fields.filter(|fields| !fields.is_empty() || events.iter().any(|event| event.header().op == EventOp::Put));
    let has_put = put_fields.is_some();
    let mut placed = Legs::new(has_put, events.len());
    let headers: Vec<EventHeader> = events.iter().map(EncodedEvent::header).collect();
    for (event, header) in events.iter().zip(&headers) {
        if positions == Some(EventPositionLayout::Mixed) && header.position.is_none() && event.origin().is_none() {
            return Err(invalid("A missing event position in a mixed page requires an event origin"));
        }
        EventBatch::require_redacted_position(header.op, event.origin(), header.position, header.valid_time)?;
        placed.place(op_leg(header.op)).map_err(|unplaced| match unplaced {
            Unplaced::NoPutLayout => invalid("Put event has no declared put schema"),
            Unplaced::Full => event_size(),
        })?;
        // The put leg holds the puts in page order, as their offsets say.
        if header.op == EventOp::Put { puts.push(event); }
    }
    let (ids, offsets, deletes, erases, redacted) = placed.columns();
    let nulls = |rows: i32| usize::try_from(rows).map(|rows| Arc::new(NullArray::new(rows)) as ArrayRef).map_err(invalid);
    let mut children: Vec<ArrayRef> = vec![nulls(deletes)?, nulls(erases)?];
    let put_type = if let Some(fields) = put_fields {
        let documents = put_columns(&puts, fields, copy, memory)?;
        let data_type = documents.data_type().clone();
        children.push(documents);
        Some(data_type)
    } else {
        None
    };
    let include_redacted = redacted > 0 || redacted_leg;
    if include_redacted {
        children.push(nulls(redacted)?);
    }
    let op_fields = operation_fields(put_type, include_redacted);
    let op: ArrayRef = Arc::new(UnionArray::try_new(op_fields, ScalarBuffer::from(ids), Some(ScalarBuffer::from(offsets)), children).map_err(invalid)?);
    let recencies = events.iter().any(|event| event.recency().is_some()).then(|| {
        events.iter().map(|event| event.recency().map(|time| time.0).ok_or_else(|| invalid("Mixed recency presence in one event batch"))).collect::<Result<Vec<_>>>()
    }).transpose()?;
    let plain = event_columns(&headers, op, iid_encoding, recencies)?;
    let has_entity_keys = events.iter().any(|event| event.entity_key().is_some());
    let has_commit_positions = has_entity_keys || headers.iter().any(|header| header.commit_position != 0);

    let batch = if has_entity_keys || has_commit_positions {
        let mut fields = plain.schema().fields().to_vec();
        let mut columns = plain.columns().to_vec();
        if has_entity_keys {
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
            fields.push(Arc::new(entity_key_field()));
            columns.push(Arc::new(keys.finish()));
        }
        if has_commit_positions {
            fields.push(Arc::new(commit_position_field()));
            columns.push(Arc::new(UInt32Array::from_iter_values(headers.iter().map(|header| header.commit_position))));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)?
    } else {
        plain
    };
    let batch = with_event_origins(batch, events)?;
    let batch = with_event_positions(batch, headers.iter().map(|header| header.position), positions)?;
    with_write_admissions(batch, events, memory)
        .and_then(|batch| with_delete_units(batch, events, memory))
        .and_then(|batch| with_retry_horizons(batch, events, memory))
}

fn with_write_admissions<E: EncodedEvent>(batch: RecordBatch, events: &[E], memory: Option<&Arc<MemoryBudget>>) -> Result<RecordBatch> {
    let bytes = events.iter().try_fold(0usize, |total, event| {
        let Some(admission) = event.admission_bytes() else { return Ok(total) };
        if admission.is_empty() || event.header().op == EventOp::Redacted {
            return Err(invalid("Empty admission or evidence retained on a redacted event"));
        }
        total.checked_add(admission.len()).ok_or_else(event_size)
    })?;
    if bytes == 0 { return Ok(batch); }
    i32::try_from(bytes).map_err(invalid)?;
    let _charge = memory.map(|memory| memory.reserve(bytes)).transpose()?;
    let mut builder = BinaryBuilder::with_capacity(events.len(), bytes);
    for event in events { builder.append_option(event.admission_bytes()); }
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(write_admission_field()));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(builder.finish()));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}

fn with_delete_units<E: EncodedEvent>(batch: RecordBatch, events: &[E], memory: Option<&Arc<MemoryBudget>>) -> Result<RecordBatch> {
    let bytes = events.iter().try_fold(0usize, |total, event| {
        let Some(units) = event.delete_units() else { return Ok(total) };
        if event.header().op != EventOp::Delete { return Err(invalid("Only a delete carries delete units")); }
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
    let bytes = events.len().checked_mul(9).and_then(|bytes| bytes.checked_add(128)).ok_or_else(event_size)?;
    let _charge = memory.map(|memory| memory.reserve(bytes)).transpose()?;
    let array: Int64Array = events.iter().map(|event| event.retry_horizon().map(|horizon| horizon.0)).collect();
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(retry_horizon_field()));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(array));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)
}

/// A fixed segment schema preserves the column even when a page has no surviving write admission.
pub fn append_empty_write_admissions(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let index = optional_column_place(batch.schema(), WRITE_ADMISSION_FIELD);
    let (field, column) = (write_admission_field(), empty_evidence(batch, memory)?);
    batch.with_inserted_column(index, field, column)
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
    let bytes = rows.checked_mul(9).and_then(|bytes| bytes.checked_add(1024)).ok_or_else(event_size)?;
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
    let bytes = rows.checked_mul(8).and_then(|bytes| bytes.checked_add(1024)).ok_or_else(event_size)?;
    let charge = memory.reserve(bytes)?;
    let array = arrow_array::new_null_array(&DataType::Int64, rows);
    batch.with_appended_column(retry_horizon_field(), FundedColumn::admit_transport(array, charge, None)?)
}

/// Gives `batch` the empty evidence columns its file's `schema` declares and no event of the page carries.
pub fn with_evidence_columns(batch: FundedBatch, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let missing = |batch: &FundedBatch, name: &str| find_field(schema, name).is_some() && find_field(batch.schema(), name).is_none();
    let batch = if missing(&batch, WRITE_ADMISSION_FIELD) { append_empty_write_admissions(&batch, memory)? } else { batch };
    let batch = if missing(&batch, DELETE_UNITS_FIELD) { append_empty_delete_units(&batch, memory)? } else { batch };
    if missing(&batch, RETRY_HORIZON_FIELD) { append_empty_retry_horizons(&batch, memory) } else { Ok(batch) }
}

fn empty_evidence(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    let rows = batch.as_record_batch().num_rows();
    let bytes = rows.checked_mul(8).and_then(|bytes| bytes.checked_add(1024)).ok_or_else(event_size)?;
    let charge = memory.reserve(bytes)?;
    let array = arrow_array::new_null_array(&DataType::Binary, rows);
    FundedColumn::admit_transport(array, charge, None)
}

/// Attaches the admission of a single newly authored Arrow put.
pub fn append_put_admission(batch: &FundedBatch, admission: &EventAdmission, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let rows = batch.as_record_batch().num_rows();
    if rows != 1 || find_field(batch.schema(), WRITE_ADMISSION_FIELD).is_some() {
        return Err(invalid("Write admission requires one unadmitted put"));
    }
    let credit = Credit::with_chunk(memory, 0);
    let mut builder = FundedBinaryBuilder::with_capacity(&credit, rows, admission.encoded().len())?;
    builder.append_option(Some(admission.encoded()))?;
    let index = optional_column_place(batch.schema(), WRITE_ADMISSION_FIELD);
    batch.with_inserted_column(index, write_admission_field(), builder.finish()?)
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

fn with_event_positions(
    batch: RecordBatch, mut positions: impl Iterator<Item = Option<EventPosition>> + Clone,
    layout: Option<EventPositionLayout>,
) -> Result<RecordBatch> {
    let layout = match layout {
        Some(layout) => layout,
        None if positions.clone().all(|position| position.is_none()) => return Ok(batch),
        None => EventPositionLayout::Positioned,
    };
    let Some(field) = layout.field() else {
        if positions.any(|position| position.is_some()) {
            return Err(invalid("An unpositioned event batch carries assigned positions"));
        }
        return Ok(batch);
    };
    let mut column = FixedSizeBinaryBuilder::with_capacity(positions.size_hint().0, EventPosition::WIDTH);
    for position in positions {
        match position {
            Some(position) => column.append_value(position.to_bytes()).map_err(invalid)?,
            None if layout == EventPositionLayout::Mixed => column.append_null(),
            None => return Err(invalid("An event batch mixed assigned positions and pending events")),
        }
    }
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(field));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(column.finish()));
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

fn operation_fields(put: Option<DataType>, redacted: bool) -> UnionFields {
    let mut fields = vec![Field::new("delete", DataType::Null, true), Field::new("erase", DataType::Null, true)];
    if let Some(put) = put {
        fields.push(Field::new("put", put, false));
    }
    if redacted { fields.push(Field::new("redacted", DataType::Null, true)); }
    UnionFields::from_fields(fields)
}

fn event_time_type() -> DataType {
    DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()))
}

fn recency_field() -> Field { Field::new("_recency", event_time_type(), false) }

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

fn put_column_field(name: &str, ty: &LogicalType) -> Result<Arc<Field>> {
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
        if copy && let Some(column) = columns::gather_column(documents, &field, &ty, memory)? {
            schema.push(field);
            columns.push(column);
            continue;
        }
        let read_size = || {
            documents.iter().try_fold(0usize, |bytes, doc| {
                let cell = match doc.put_column(&name) {
                    Some(PutColumn::Stored(field, array, row)) => rtdb_columnar::estimate_read_cell_bytes(field, array, row)?,
                    Some(PutColumn::Absent) => std::mem::size_of::<Value>(),
                    None => 0,
                };
                bytes.checked_add(cell).ok_or_else(event_size)
            })
        };
        let mut read_bytes = None;
        if copy && let Some(column) = selected::column(documents, &field, &ty, memory, || {
            read_bytes = Some(read_size()?);
            Ok(())
        })? {
            schema.push(field);
            columns.push(column);
            continue;
        }
        if copy && let Some(memory) = memory
            && let Some(column) = selected::plain_leaf_column(documents, &field, &ty, memory)?
        {
            schema.push(field);
            columns.push(column);
            continue;
        }
        let _scratch = match memory {
            Some(memory) => {
                let bytes = read_bytes.map_or_else(read_size, Ok)?;
                if bytes == 0 { None } else { Some(memory.reserve(bytes)?) }
            }
            None => None,
        };
        let absent = if ty == LogicalType::Nothing { Value::Undefined } else { Value::Null };
        let column = if let [doc] = documents {
            let cell = match doc.put_column(&name) {
                Some(PutColumn::Absent) => std::borrow::Cow::Borrowed(&absent),
                _ => doc.put_cell(&name, &ty)?,
            };
            let values = [cell.as_ref()];
            match memory {
                Some(memory) => {
                    let funded = if copy {
                        copy_funded_column_refs(&ty, &values, memory)?
                    } else {
                        build_funded_column_refs(&ty, &values, memory)?
                    };
                    Arc::clone(funded.array())
                }
                None => if copy { copy_array_refs(&ty, &values)? } else { build_array_refs(&ty, &values)? },
            }
        } else {
            let cells = documents.iter().map(|doc| match doc.put_column(&name) {
                Some(PutColumn::Absent) => Ok(std::borrow::Cow::Borrowed(&absent)),
                _ => doc.put_cell(&name, &ty),
            }).collect::<Result<Vec<_>>>()?;
            let values = cells.iter().map(|cell| cell.as_ref()).collect::<Vec<_>>();
            match memory {
                Some(memory) => {
                    let funded = if copy {
                        copy_funded_column_refs(&ty, &values, memory)?
                    } else {
                        build_funded_column_refs(&ty, &values, memory)?
                    };
                    Arc::clone(funded.array())
                }
                None => if copy { copy_array_refs(&ty, &values)? } else { build_array_refs(&ty, &values)? },
            }
        };
        schema.push(field);
        columns.push(column);
    }
    build_struct_array(schema.into(), &columns, documents.len(), None)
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
    let batch = event_batch_with_recency(events, put_fields, iid_encoding, recency, true, Some(memory), redacted_leg, positions)?;
    finish_event_batch(batch, charge, metadata, memory)
}

/// Compacts already aligned spill pages into one event batch in range order.
pub fn copy_spill_event_ranges(
    sources: &[(&EventBatch, std::ops::Range<usize>)], memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    let Some((first, _)) = sources.first() else { return Ok(None); };
    let schema = first.arrow().schema_ref();
    if matches!(schema.field(first.iid).data_type(), DataType::RunEndEncoded(..)) {
        return Ok(None);
    }
    let DataType::Union(legs, _) = schema.field(first.op).data_type() else { return Err(invalid("Missing operation union fields")); };
    if let Some((_, put)) = legs.iter().find(|(_, field)| field.name() == "put") {
        let document = rtdb_columnar::from_field(put)?;
        // The event writer merges adjacent equal values in run fields at any depth.
        if !document.is_unencoded() { return Ok(None); }
    }
    for (page, rows) in sources {
        if page.arrow().schema_ref() != schema { return Ok(None); }
        for row in rows.clone() {
            if page.header(row)?.op == EventOp::Put {
                let (_, document, offset) = page.operation(row)?;
                let document = document.as_any().downcast_ref::<StructArray>().ok_or_else(|| invalid("Put operations must contain document structs"))?;
                if !document.is_valid(offset) || document.fields().iter().zip(document.columns()).any(|(field, array)| {
                    !columns::valid_cell(field, array.as_ref(), offset, true)
                }) { return Ok(None); }
            }
        }
    }
    let count = sources.iter().try_fold(0usize, |count, (_, rows)| {
        count.checked_add(rows.len()).ok_or_else(event_size)
    })?;
    let metadata = rtdb_columnar::ipc::schema_translation_bound(schema)?;
    let schema_charge = memory.reserve(metadata)?;
    let picks_bytes = count.checked_mul(32).ok_or_else(event_size)?;
    let _picks_charge = memory.reserve(picks_bytes)?;
    let picks = sources.iter().enumerate().flat_map(|(source, (_, rows))| {
        rows.clone().map(move |row| Some((source, row)))
    }).collect::<Vec<_>>();
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (column, field) in schema.fields().iter().enumerate() {
        let values = sources.iter().map(|(page, _)| page.arrow().column(column).as_ref()).collect::<Vec<_>>();
        let bound = picks.iter().flatten().try_fold(metadata, |bound, &(source, row)| {
            rtdb_columnar::estimate_event_copy_cell_bytes(field, values[source], row)?
                .checked_mul(4).and_then(|bytes| bound.checked_add(bytes)).ok_or_else(event_size)
        })?;
        let mut charge = memory.reserve(bound)?;
        let built = rtdb_columnar::copy_event_cells(&values, &picks)?;
        let retained = built.get_array_memory_size();
        let grant = Arc::get_mut(&mut charge).expect("spill column owns its reservation");
        if retained <= grant.bytes() { grant.shrink_to(retained)?; } else { grant.grow_to(retained)?; }
        columns.push(FundedColumn::admit_transport(built, charge, None)?);
    }
    Ok(Some(FundedBatch::from_columns(Arc::clone(schema), columns, count)?.with_schema_reservation(schema_charge)))
}

fn event_batch_with_recency<E: EncodedEvent>(events: &[E], put_fields: Option<StructFields<LogicalType>>, iid_encoding: Option<RunEndWidth>, recency: bool, copy: bool, memory: Option<&Arc<MemoryBudget>>, redacted_leg: bool, positions: Option<EventPositionLayout>) -> Result<RecordBatch> {
    if events.iter().any(|event| event.recency().is_some() != recency) { return Err(invalid("Event recency does not match the declared schema")); }
    let batch = event_batch(events, put_fields, iid_encoding, copy, memory, redacted_leg, positions)?;
    if recency && events.is_empty() {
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
    use crate::event::PieceKey;
    use rtdb_value::coord::Coord;

    #[test]
    fn delete_units_are_committed_copied_and_masked_with_the_delete() {
        let units = DeleteUnits::of([b"second".as_slice(), b"first", b"second"]);
        assert_eq!(units.iter().collect::<Vec<_>>(), [b"first".as_slice(), b"second"]);
        assert_eq!(DeleteUnits::from_encoded(units.encoded().unwrap()).unwrap(), units);
        assert_eq!(StoredOperation::Delete(DeleteUnits::of([])), StoredOperation::DELETE);
        for malformed in [&[][..], &[0, 0, 0, 0], &[0, 0, 0, 2, 1], &[0, 0, 0, 1, 2, 0, 0, 0, 1, 1]] {
            assert!(DeleteUnits::from_encoded(malformed).is_err());
        }
        let event = |row: u8, operation| StoredEvent {
            admission: None, position: None, origin: Some(EventOrigin([row; 32])), entity_key: None, iid: Iid([row; 16]),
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
    fn write_admission_is_committed_copied_and_redacted_with_the_event() {
        let admission = EventAdmission::from_encoded(&[0x0a, 0x03, 0x00, 0xfe, 0x01]).unwrap();
        let mut event = StoredEvent {
            admission: Some(admission.clone()), position: None, origin: Some(EventOrigin([1; 32])),
            entity_key: None, iid: Iid([4; 16]), system_from: Timestamp(10), commit_position: 0,
            valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: None,
        };
        let original_digest = event.retained_history_fingerprint().unwrap();
        let batch = EventBatch::new(build_event_batch(&[event.clone()], None, None).unwrap()).unwrap();
        assert_eq!(batch.read_event(0).unwrap().admission, Some(admission.clone()));
        let borrowed = batch.borrow_event(0).unwrap();
        assert_eq!(borrowed.history_fingerprint_without_document().unwrap().unwrap(), original_digest);
        assert_eq!(borrowed.admission_bytes(), Some(admission.encoded()));
        event.admission = Some(EventAdmission::from_encoded(&[0x0a, 0x03, 0x00, 0xfe, 0x02]).unwrap());
        assert_ne!(event.retained_history_fingerprint().unwrap(), original_digest);
        event.admission = None;
        assert_ne!(event.retained_history_fingerprint().unwrap(), original_digest);

        let mut page = batch.page_events().unwrap();
        let copied = copy_encoded_batch_with_recency(&page, None, None, false).unwrap();
        let copied = EventBatch::new(copied).unwrap();
        assert_eq!(copied.read_event(0).unwrap().admission, Some(admission));

        page[0].redact([4; 32], 0);
        let masked = copy_encoded_batch_with_recency(&page, None, None, false).unwrap();
        assert!(masked.column_by_name(WRITE_ADMISSION_FIELD).is_none());
        let masked = EventBatch::new(masked).unwrap().read_event(0).unwrap();
        assert_eq!(masked.operation, StoredOperation::Redacted);
        assert!(masked.admission.is_none());
        assert_eq!(masked.origin, event.origin);
        assert!(!format!("{page:?}").contains("0, 254"));
    }

    #[test]
    fn optional_columns_keep_one_order_whatever_the_order_they_came_in() {
        let memory = MemoryBudget::new(1 << 20);
        let event = StoredEvent {
            admission: None, position: None, origin: None, entity_key: None, iid: Iid([4; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: None,
        };
        let page = FundedBatch::admit_raw(build_event_batch(&[event], None, None).unwrap(), &memory).unwrap();
        let page = append_empty_retry_horizons(&page, &memory).unwrap();
        let page = append_origins(&page, [Some(EventOrigin([1; 32]))], &memory).unwrap();
        let page = append_empty_delete_units(&page, &memory).unwrap();
        let position = EventPosition { transaction: rtdb_value::position::TxId(1), ordinal: 0 };
        let page = append_event_positions(&page, [position], &memory).unwrap();
        let page = append_empty_write_admissions(&page, &memory).unwrap();
        let names: Vec<_> = page.schema().fields().iter().map(|field| field.name().as_str()).collect();
        assert_eq!(names[names.len() - OPTIONAL_COLUMNS.len()..], OPTIONAL_COLUMNS);
    }

    #[test]
    fn retry_horizon_survives_redaction_and_compaction_copy() {
        let memory = MemoryBudget::new(1 << 20);
        let bounded = StoredEvent {
            admission: None, position: None, origin: Some(EventOrigin([1; 32])),
            entity_key: None, iid: Iid([4; 16]), system_from: Timestamp(10), commit_position: 0,
            valid_time: Interval::ALL, operation: StoredOperation::Put(StructFields::from([("v".into(), Value::I64(1))])),
            recency: None,
        };
        let perpetual = StoredEvent {
            origin: Some(EventOrigin([2; 32])), iid: Iid([5; 16]),
            ..bounded.clone()
        };
        let put_fields = StructFields::from([("v".into(), LogicalType::Scalar(rtdb_value::logical::ScalarType::I64))]);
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
    fn piece_key_orders_by_iid_then_descending_coordinate_then_span_start() {
        let iid = Iid([1; 16]);
        let older = Coord { t: Timestamp(10), ord: 0 };
        let newer = Coord { ord: 1, ..older };
        let early = PieceKey::new(iid, newer, Timestamp(20));
        let later = PieceKey::new(iid, newer, Timestamp(21));
        assert!(early < later);
        assert!(later < PieceKey::new(iid, older, Timestamp(19)));
        assert!(PieceKey::new(Iid::MIN, older, Timestamp(25)) < early);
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
        let bytes = crate::ipc::write_file(retired.schema_ref(), &[retired.clone()]).unwrap();
        let projection = Some(vec![retired.schema().index_of("_iid").unwrap()]);
        assert!(crate::ipc::ArrowFile::open(bytes.into(), projection).is_err());
    }

    use rtdb_value::logical::ScalarType;

    #[test]
    fn summary_uses_the_authenticated_history_coordinate() {
        let events = [
            StoredEvent {
                admission: None,
                position: Some(EventPosition {
                    transaction: rtdb_value::position::TxId(17),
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
                admission: None,
                position: Some(EventPosition {
                    transaction: rtdb_value::position::TxId(19),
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
                17 => Some(rtdb_value::coord::Version(40)),
                19 => Some(rtdb_value::coord::Version(85)),
                _ => None,
            })
            .unwrap()
            .unwrap();

        assert_eq!(
            summary.position_range(),
            Some((rtdb_value::coord::Version(40), rtdb_value::coord::Version(85)))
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
        let position = EventPosition { transaction: rtdb_value::position::TxId(17), ordinal: 2 };
        let origin = EventOrigin::at([7; 16], 2, rtdb_value::coord::Version(17));
        let event = StoredEvent {
            admission: None,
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
            admission: None,
            position: None, origin: Some(EventOrigin([1; 32])), entity_key: None, commit_position: u32::MAX,
            iid: Iid([1; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
            operation: StoredOperation::DELETE, recency: None,
        };
        let positioned = StoredEvent {
            position: Some(EventPosition { transaction: rtdb_value::position::TxId(i64::MIN), ordinal: u64::MAX }),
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
        let event = StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: doc_iid(1), system_from: Timestamp(1), valid_time: Interval::ALL, operation: StoredOperation::Put(document), recency: None };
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
fn doc_iid(id: i64) -> rtdb_value::id::Iid {
    use sha2::Digest;
    rtdb_value::id::Iid(sha2::Sha256::digest(id.to_be_bytes())[..16].try_into().expect("sixteen bytes"))
}

pub(crate) fn reject_retired_event_fields(schema: &Schema) -> Result<()> {
    if find_field(schema, "key_check").is_some() {
        return Err(invalid("The event page carries the retired key_check column"));
    }
    Ok(())
}
