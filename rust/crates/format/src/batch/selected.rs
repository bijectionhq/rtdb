use std::{borrow::Cow, collections::BTreeMap, ops::Range, sync::Arc};

use arrow_array::{Array, ArrayRef, MapArray, NullArray, TimestampMicrosecondArray, UnionArray,
    cast::AsArray, make_array, types::{ArrowPrimitiveType, BinaryType, ByteArrayType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Utf8Type}};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, Fields, UnionFields, UnionMode};
use rtdb_budget::{credit::Credit, memory::{MemoryBudget, MemoryReservation}};
use rtdb_columnar::{ColumnPresence, EXTENSION_NAME_KEY, FundedBooleanBuilder, FundedColumn, FundedColumnBuilder, FundedFixedSizeBinaryBuilder, FundedGenericByteBuilder, FundedPrimitiveBuilder, copy_event_cells, copy_selected_cells, estimate_event_copy_cell_bytes, estimate_event_null_cell_bytes, from_field, pack_runs};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::{ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit}, value::Value}};

use crate::event::{EncodedEvent, PutColumn, event_size};
use rtdb_ipc::funded::sole_grant;
use super::cell_rules::{cells_meet, names_apart};
use super::columns::columns_step;
use rtdb_storage_encoding::column_type::ColumnKind;

#[path = "selected_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selected_step;
#[path = "selected_w34_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selected_w34_step;

use selected_step::{
    FieldUse, Missing, bitmap_bytes, defers_size, extends_span, fits_buffer, fixed_ceiling, is_clean_tail, layout_bytes, masked_places, next_offset,
    ranges_fit, sequence_ceiling, tells_fault, with_cell,
};
use selected_w34_step::{has_width, null_cell, payload_after};

/// It dominates the fixed charges in `estimate_read_cell_bytes`, including each struct entry and sequence element.
const READ_SLOT: usize = 1024 + 32 * (std::mem::size_of::<Value>() + std::mem::size_of::<String>());
const OFFSET_LIMIT: usize = i32::MAX as usize;

#[derive(Clone, Copy)]
enum Cell<'a> {
    Stored(&'a Field, &'a dyn Array, usize),
    Null,
    Undefined,
}

fn read_size_ceiling(field: &Field) -> Option<usize> {
    if !selected_step::readable_field(matches!(field.data_type(), DataType::Null), field.is_nullable()) { return None; }
    READ_SLOT.checked_add(payload_ceiling(field.data_type())?)
}

fn payload_ceiling(ty: &DataType) -> Option<usize> {
    let sequence = |child: &Field, count: usize| sequence_ceiling(read_size_ceiling(child)?, count, READ_SLOT);
    match ty {
        DataType::List(child) | DataType::Map(child, _) => sequence(child, OFFSET_LIMIT),
        DataType::FixedSizeList(child, width) => sequence(child, usize::try_from(*width).ok()?),
        DataType::RunEndEncoded(_, child) => read_size_ceiling(child),
        DataType::Union(fields, UnionMode::Dense) => fields.iter().try_fold(0usize, |max, (_, child)| {
            selected_step::union_ceiling(max, read_size_ceiling(child))
        }),
        DataType::Struct(fields) => fields.iter().try_fold(0usize, |total, child| {
            selected_step::struct_prefix(total, READ_SLOT, child.name().len())?
                .checked_add(read_size_ceiling(child)?)
        }),
        leaf => leaf_ceiling(leaf),
    }
}

fn leaf_ceiling(ty: &DataType) -> Option<usize> {
    match ty {
        DataType::Null | DataType::Boolean => Some(0),
        DataType::Utf8 | DataType::Binary => OFFSET_LIMIT.checked_mul(2),
        DataType::FixedSizeBinary(width) => fixed_ceiling(*width),
        DataType::Timestamp(_, zone) => Some(zone.as_ref().map_or(0, |zone| zone.len())),
        other => other.primitive_width().map(|_| 64),
    }
}

pub(super) fn column<E: EncodedEvent>(
    events: &[&E], target: &Field, logical: &LogicalType, memory: Option<&Arc<MemoryBudget>>,
    preflight_scalar_read: impl FnOnce() -> Result<()>,
) -> Result<Option<ArrayRef>> {
    let Some(deferred) = deferred_sizing(events, target, memory.is_some()) else { return Ok(None); };
    if memory.is_some() && !deferred { preflight_scalar_read()?; }
    if let Some(memory) = memory
        && let Some(array) = plain_primitive_column(events, target, memory)?
    {
        return Ok(Some(array));
    }
    gather_events(events, target, logical, memory)
}

fn deferred_sizing<E: EncodedEvent>(events: &[&E], target: &Field, reserved: bool) -> Option<bool> {
    let mut defer_read_size = reserved;
    let mut previous = None;
    let limit = selected_step::row_allowance(events.len())?;
    for event in events {
        let column = event.put_column(target.name())?;
        if defer_read_size && let PutColumn::Stored(field, array, row) = column {
            let key = std::ptr::from_ref(field);
            let seen = previous == Some(key);
            let plain = selected_step::plain_row(row, array.len(), field.data_type() == array.data_type());
            let ceiling = if plain && !seen { read_size_ceiling(field) } else { None };
            defer_read_size = defers_size(plain, seen, ceiling, limit);
            previous = Some(key);
        }
    }
    Some(defer_read_size)
}

// Without room for the gather plan the caller takes its per-cell path.
enum Plan { Funded(Option<Arc<MemoryReservation>>), Unfunded }

fn reserve_plan(memory: Option<&Arc<MemoryBudget>>, bytes: usize) -> Plan {
    match memory {
        None => Plan::Funded(None),
        Some(memory) => memory.try_reserve(bytes).map_or(Plan::Unfunded, |charge| Plan::Funded(Some(charge))),
    }
}

#[derive(Default)]
struct GatherFields<'a> {
    readers: BTreeMap<*const Field, ColumnPresence<'a>>,
    aliases: Vec<(usize, Field)>,
    charges: Vec<Arc<MemoryReservation>>,
    needs_scalar: bool,
}

impl<'a> GatherFields<'a> {
    fn read_stored(
        &mut self, field: &'a Field, array: &'a dyn Array, index: usize, row: usize, memory: Option<&Arc<MemoryBudget>>,
    ) -> Result<Option<Cell<'a>>> {
        let reader = match self.readers.entry(std::ptr::from_ref(field)) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let bytes = selected_step::field_bytes(field.size(), FieldUse::Reader).ok_or_else(event_size)?;
                let Plan::Funded(charge) = reserve_plan(memory, bytes) else { return Ok(None); };
                self.charges.extend(charge);
                entry.insert(ColumnPresence::new(field)?)
            }
        };
        if !reader.validate_stored(array, index)? {
            match reader.stored_alias(array, index)? {
                Some(alias) => {
                    let bytes = selected_step::field_bytes(alias.size(), FieldUse::Alias).ok_or_else(event_size)?;
                    let Plan::Funded(charge) = reserve_plan(memory, bytes) else { return Ok(None); };
                    self.charges.extend(charge);
                    self.aliases.push((row, alias));
                }
                None => self.needs_scalar = true,
            }
        }
        Ok(Some(if reader.is_bottom() { Cell::Undefined } else { read_cell(field, array, index) }))
    }
}

fn gather_events<E: EncodedEvent>(
    events: &[&E], target: &Field, logical: &LogicalType, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Option<ArrayRef>> {
    let plan_size = selected_step::plan_bytes(events.len(), std::mem::size_of::<Cell<'_>>()).ok_or_else(event_size)?;
    let Plan::Funded(_plan) = reserve_plan(memory, plan_size) else { return Ok(None); };
    let mut fields = GatherFields::default();
    let mut cells = Vec::with_capacity(events.len());
    for &event in events {
        let Some(column) = event.put_column(target.name()) else { return Ok(None); };
        let cell = match column {
            PutColumn::Absent => absent_cell(logical == &LogicalType::Nothing),
            PutColumn::Stored(field, array, index) => {
                let Some(cell) = fields.read_stored(field, array, index, cells.len(), memory)? else { return Ok(None); };
                cell
            }
        };
        cells.push(cell);
    }
    apply_aliases(&mut cells, &fields.aliases);
    if !can_copy(target, logical, &cells, !fields.needs_scalar, memory.is_some())? { return Ok(None); }
    build_selected(target, &cells, memory)
}

fn absent_cell(undefined: bool) -> Cell<'static> {
    match selected_step::missing_kind(undefined) {
        Missing::Undefined => Cell::Undefined,
        Missing::Null => Cell::Null,
    }
}

fn apply_aliases<'a>(cells: &mut [Cell<'a>], aliases: &'a [(usize, Field)]) {
    for (index, field) in aliases {
        if let Some(cell) = cells.get_mut(*index) && let Cell::Stored(_, array, row) = *cell {
            *cell = Cell::Stored(field, array, row);
        }
    }
}

fn can_copy(target: &Field, logical: &LogicalType, cells: &[Cell<'_>], can_gather: bool, reserved: bool) -> Result<bool> {
    if let Some(row) = first_missing_fault(cells, logical)
        && tells_fault(can_gather, reserved, row) {
        return Err(mismatch(row, logical, reserved));
    }
    if !can_gather || !supported(target, true) || !sources_supported(cells) { return Ok(false); }
    if let Some(row) = cells.iter().position(|&cell| !fits_target(target, logical, cell)) {
        return Err(mismatch(row, logical, reserved));
    }
    Ok(true)
}

fn mismatch(row: usize, logical: &LogicalType, reserved: bool) -> Anomaly {
    let message = if reserved {
        "Allocation estimate requires values belonging to the declared logical type".into()
    } else {
        format!("Value at row {row} does not belong to {logical:?}")
    };
    Anomaly::from_code(rtdb_columnar::errors::COLUMN_TYPE_MISMATCH, message)
}

fn first_missing_fault(cells: &[Cell<'_>], logical: &LogicalType) -> Option<usize> {
    cells.iter().position(|cell| match cell {
        Cell::Null => !selected_step::accepts_missing(Missing::Null, logical.nullable(), logical == &LogicalType::Nothing),
        Cell::Undefined => !selected_step::accepts_missing(Missing::Undefined, logical.nullable(), logical == &LogicalType::Nothing),
        Cell::Stored(..) => false,
    })
}

fn sources_supported(cells: &[Cell<'_>]) -> bool {
    cells.iter().all(|cell| match cell {
        Cell::Stored(field, ..) => supported(field, false),
        Cell::Null | Cell::Undefined => true,
    })
}

fn fits_target(target: &Field, logical: &LogicalType, cell: Cell<'_>) -> bool {
    match cell {
        Cell::Undefined => logical == &LogicalType::Nothing,
        _ => admitted(target, cell),
    }
}

fn copy_bound(target: &Field, selected: &[Cell<'_>]) -> Result<usize> {
    let padding = estimate_event_null_cell_bytes(target)?;
    selected.iter().try_fold(layout_bytes(target.size()).ok_or_else(event_size)?, |bytes, &cell| {
        let selected = match cell {
            Cell::Stored(field, array, row) => estimate_event_copy_cell_bytes(field, array, row)?,
            _ => 0,
        };
        with_cell(bytes, selected, padding).ok_or_else(event_size)
    })
}

fn build_selected(target: &Field, cells: &[Cell<'_>], memory: Option<&Arc<MemoryBudget>>) -> Result<Option<ArrayRef>> {
    let runs = matches!(target.data_type(), DataType::RunEndEncoded(..)).then(|| run_positions(cells));
    let bound = memory.map(|_| copy_bound(target, runs.as_ref().map_or(cells, |(_, selected)| selected))).transpose()?;
    let build = || match runs {
        Some((ends, values)) => gather_runs(target, ends, &values),
        None => gather(target, cells),
    };
    if let Some((memory, bound)) = memory.zip(bound) {
        let Some(mut charge) = memory.try_reserve(bound) else { return Ok(None); };
        let Some(built) = build()? else { return Ok(None); };
        let retained = built.get_array_memory_size();
        sole_grant(&mut charge)?.settle_to(retained)?;
        Ok(Some(Arc::clone(FundedColumn::admit_transport(built, charge, None)?.array())))
    } else {
        build()
    }
}

fn plain_primitive_column<E: EncodedEvent>(
    events: &[&E], target: &Field, memory: &Arc<MemoryBudget>,
) -> Result<Option<ArrayRef>> {
    let ty = target.data_type();
    if !target.metadata().is_empty() || !(ty.is_integer() || ty.is_floating() || ty.is_temporal()) {
        return Ok(None);
    }
    if !events.iter().all(|event| is_plain_cell(event.put_column(target.name()), target)) {
        return Ok(None);
    }
    let credit = Credit::with_chunk(memory, 0);
    macro_rules! primitive {
        ($array_type:ty) => { build_primitive::<$array_type, E>(events, target, &credit) };
    }
    funded(arrow_array::downcast_primitive!(ty => (primitive), _ => return Ok(None)))
}

/// A column that ran out of memory is none, and the caller takes its path cell by cell.
fn funded(built: Result<FundedColumn>) -> Result<Option<ArrayRef>> {
    match built {
        Ok(column) => Ok(Some(Arc::clone(column.array()))),
        Err(error) if error.is_memory_exhausted() => Ok(None),
        Err(error) => Err(error),
    }
}

/// Whether the cell is of the target's own type, or a null that the target takes.
fn is_plain_cell(column: Option<PutColumn<'_>>, target: &Field) -> bool {
    let ty = target.data_type();
    match column {
        Some(PutColumn::Stored(field, array, row)) => field.metadata().is_empty()
            && field.data_type() == ty && array.data_type() == ty
            && row < array.len() && (target.is_nullable() || array.is_valid(row)),
        Some(PutColumn::Absent) => target.is_nullable(),
        None => false,
    }
}

fn build_primitive<T: ArrowPrimitiveType, E: EncodedEvent>(
    events: &[&E], target: &Field, credit: &Credit,
) -> Result<FundedColumn>
where
    T::Native: Send + Sync + std::panic::RefUnwindSafe + 'static,
{
    let mut output = FundedPrimitiveBuilder::<T>::with_capacity(credit, events.len())?
        .with_data_type(target.data_type().clone());
    for event in events {
        match event.put_column(target.name()) {
            Some(PutColumn::Stored(_, array, row)) if array.is_valid(row) => {
                output.append_value(array.as_primitive::<T>().value(row))?;
            }
            _ => output.append_null()?,
        }
    }
    output.finish()
}

fn plain_cells<'a, E: EncodedEvent, T: 'a>(
    events: &'a [&'a E], target: &'a Field, logical: &'a LogicalType,
    stored: impl Fn(&'a dyn Array, usize) -> T + 'a,
    scalar: impl Fn(&'a Value) -> Option<T> + 'a,
) -> impl Iterator<Item = Option<Option<T>>> + 'a {
    events.iter().map(move |&event| {
        match event.put_column(target.name()) {
            Some(PutColumn::Absent) => null_cell(target.is_nullable()),
            Some(column) => stored_cell(column, target, &stored),
            None => scalar_cell(event.put_cell(target.name(), logical), target.is_nullable(), &scalar),
        }
    })
}

/// The cell of a stored column of the target's own type, and none for any other.
fn stored_cell<'a, T>(column: PutColumn<'a>, target: &Field, stored: &impl Fn(&'a dyn Array, usize) -> T) -> Option<Option<T>> {
    match column {
        PutColumn::Stored(field, array, row) if field.metadata().is_empty()
            && field.data_type() == target.data_type() && array.data_type() == target.data_type()
            && row < array.len() => {
                if array.is_valid(row) { Some(Some(stored(array, row))) }
                else { target.is_nullable().then_some(None) }
            }
        _ => None,
    }
}

/// The cell of a value that lies in its document, and none for one that would have to be decoded first.
fn scalar_cell<'a, T>(held: Result<Cow<'a, Value>>, nullable: bool, scalar: &impl Fn(&'a Value) -> Option<T>) -> Option<Option<T>> {
    match held.ok()? {
        Cow::Borrowed(Value::Null) => null_cell(nullable),
        Cow::Borrowed(value) => scalar(value).map(Some),
        Cow::Owned(_) => None,
    }
}

pub(super) fn plain_leaf_column<E: EncodedEvent>(
    events: &[&E], target: &Field, logical: &LogicalType, memory: &Arc<MemoryBudget>,
) -> Result<Option<ArrayRef>> {
    if !is_plain_leaf(target) || !events.iter().any(|event| matches!(event.put_column(target.name()), Some(PutColumn::Stored(..)))) {
        return Ok(None);
    }
    leaf_column(events, target, logical, &Credit::with_chunk(memory, 0)).transpose().map_or(Ok(None), funded)
}

fn is_plain_leaf(target: &Field) -> bool {
    target.metadata().is_empty()
        && matches!(target.data_type(), DataType::Boolean | DataType::Utf8 | DataType::Binary | DataType::FixedSizeBinary(1..))
}

/// The column of a plain leaf type, or none where a cell is not of that type.
fn leaf_column<E: EncodedEvent>(
    events: &[&E], target: &Field, logical: &LogicalType, credit: &Credit,
) -> Result<Option<FundedColumn>> {
    match target.data_type() {
        DataType::Utf8 => byte_column::<Utf8Type, _, _>(
            || plain_cells(events, target, logical, |array, row| array.as_string::<i32>().value(row), text_of), events.len(), credit),
        DataType::Binary => byte_column::<BinaryType, _, _>(
            || plain_cells(events, target, logical, |array, row| array.as_binary::<i32>().value(row), bytes_of), events.len(), credit),
        DataType::Boolean => flag_column(events, target, logical, credit),
        DataType::FixedSizeBinary(width) => fixed_column(events, target, logical, *width, credit),
        _ => Ok(None),
    }
}

fn text_of(value: &Value) -> Option<&str> {
    if let Value::Utf8(text) = value { Some(text.as_str()) } else { None }
}

fn bytes_of(value: &Value) -> Option<&[u8]> {
    if let Value::Binary(bytes) = value { Some(bytes.as_slice()) } else { None }
}

fn byte_column<T, V, I>(cells: impl Fn() -> I, rows: usize, credit: &Credit) -> Result<Option<FundedColumn>>
where
    T: ByteArrayType,
    T::Offset: Send + Sync + std::panic::RefUnwindSafe + 'static,
    V: AsRef<T::Native>,
    I: Iterator<Item = Option<Option<V>>>,
{
    let length = |value: V| {
        let native: &T::Native = value.as_ref();
        let bytes: &[u8] = native.as_ref();
        bytes.len()
    };
    let Some(payload) = cells().try_fold(0usize, |total, cell| payload_after(total, cell?.map(length))) else { return Ok(None); };
    let mut output = FundedGenericByteBuilder::<T>::with_capacity(credit, rows, payload)?;
    for cell in cells() {
        let Some(cell) = cell else { return Ok(None); };
        output.append_option(cell)?;
    }
    output.finish().map(Some)
}

fn flag_column<E: EncodedEvent>(
    events: &[&E], target: &Field, logical: &LogicalType, credit: &Credit,
) -> Result<Option<FundedColumn>> {
    let cells = || plain_cells(events, target, logical, |array, row| array.as_boolean().value(row), |value| {
        if let Value::Bool(value) = value { Some(*value) } else { None }
    });
    if !cells().all(|cell| cell.is_some()) { return Ok(None); }
    let mut output = FundedBooleanBuilder::with_capacity(credit, events.len())?;
    for cell in cells() {
        let Some(cell) = cell else { return Ok(None); };
        output.append_option(cell)?;
    }
    output.finish().map(Some)
}

fn fixed_column<E: EncodedEvent>(
    events: &[&E], target: &Field, logical: &LogicalType, width: i32, credit: &Credit,
) -> Result<Option<FundedColumn>> {
    let cells = || plain_cells(events, target, logical, |array, row| array.as_fixed_size_binary().value(row), move |value| {
        if let Value::FixedSizeBinary(bytes) = value && has_width(bytes.len(), width) { Some(bytes.as_slice()) } else { None }
    });
    if !cells().all(|cell| cell.is_some()) { return Ok(None); }
    let mut output = FundedFixedSizeBinaryBuilder::with_capacity(credit, events.len(), width)?;
    for cell in cells() {
        let Some(cell) = cell else { return Ok(None); };
        output.append_option(cell)?;
    }
    output.finish().map(Some)
}

fn has_packed_null_payload(item: &Field, values: &dyn Array, start: usize, end: usize) -> bool {
    if !rtdb_storage_encoding::list_value::ListValue::supports_numeric_arrow(item) { return false; }
    match item.data_type() {
        DataType::Union(..) => {
            let union = values.as_union();
            (start..end).any(|position| {
                let child = union.child(union.type_id(position));
                child.data_type() != &DataType::Null && child.is_null(union.value_offset(position))
            })
        }
        DataType::Float32 | DataType::Float64 | DataType::Null => false,
        _ => values.null_count() != 0 && (start..end).any(|position| values.is_null(position)),
    }
}

/// The values of the lists that a column gathers, as spans of the arrays that hold them.
#[derive(Default)]
struct PackedSpans<'a> {
    sources: Vec<&'a dyn Array>,
    slots: BTreeMap<*const (dyn Array + 'a), usize>,
    /// The array of each span, or none for the places below a null.
    spans: Vec<(Option<usize>, Range<usize>)>,
    masked: Option<usize>,
}

impl<'a> PackedSpans<'a> {
    fn stored(&mut self, values: &'a dyn Array, start: usize, end: usize) {
        let sources = &mut self.sources;
        let slot = Some(*self.slots.entry(std::ptr::from_ref(values)).or_insert_with(|| {
            let slot = sources.len();
            sources.push(values);
            slot
        }));
        if let Some((previous, range)) = self.spans.last_mut() && extends_span(*previous == slot, range.end, start) {
            range.end = end;
        } else {
            self.spans.push((slot, start..end));
        }
    }

    fn null(&mut self, width: usize) {
        self.masked = Some(width);
        self.spans.push((None, 0..width));
    }

    /// The spans of `cells`, or none where one of them holds values of another type.
    fn of(item: &Field, cells: &[Cell<'a>], width: Option<usize>) -> Option<Self> {
        let mut spans = Self::default();
        for &cell in cells {
            if let Cell::Stored(source, array, row) = cell {
                let (source, values, start, end) = list_span(source, array, row);
                if !rtdb_storage_encoding::list_value::ListValue::supports_numeric_arrow(source) { return None; }
                if start == end { continue; }
                if source.data_type() != item.data_type() || source.metadata() != item.metadata() { return None; }
                spans.stored(values, start, end);
            } else if let Some(width) = masked_places(width) {
                spans.null(width);
            }
        }
        Some(spans)
    }

    /// The array of the only span, where it may stay as it lies.
    fn as_it_lies(&self) -> Option<ArrayRef> {
        let [(Some(slot), range)] = self.spans.as_slice() else { return None };
        let slice = self.sources.get(*slot)?.slice(range.start, range.len());
        reusable_packed_child(slice.as_ref()).then_some(slice)
    }
}

fn exact_packed_children(item: &Field, cells: &[Cell<'_>], width: Option<usize>, length: usize) -> Result<Option<ArrayRef>> {
    let Some(packed) = PackedSpans::of(item, cells, width) else { return Ok(None); };
    if let Some(child) = packed.as_it_lies() { return Ok(Some(child)); }
    let PackedSpans { mut sources, spans, masked, .. } = packed;
    if sources.is_empty() { return Ok(Some(arrow_array::new_null_array(item.data_type(), length))); }
    // Both scalar and Arrow-backed fixed lists pad a masked parent with the
    // child's null array, including its declared null leg in a dense union.
    let padding = masked.map(|width| arrow_array::new_null_array(item.data_type(), width));
    let padding_slot = sources.len();
    sources.extend(padding.as_deref());
    let mut picks = Vec::with_capacity(length);
    for (source, range) in spans {
        let slot = source.unwrap_or(padding_slot);
        picks.extend(range.map(|row| (slot, row)));
    }
    copy_selected_cells(&sources, &picks).map(Some)
}

fn reusable_packed_child(array: &dyn Array) -> bool {
    let data = array.to_data();
    if let DataType::Union(fields, UnionMode::Dense) = data.data_type() { return is_reusable_union(array, &data, fields); }
    if let Some(width) = data.data_type().primitive_width()
        && data.buffers().first().is_none_or(|values| !is_tight(values, array.len() * width)) { return false; }
    array.nulls().is_none_or(|nulls| is_fresh_bitmap(nulls, array.len()))
}

fn is_tight(buffer: &arrow_buffer::Buffer, bytes: usize) -> bool { fits_buffer(buffer.len(), buffer.capacity(), bytes) }

/// A retained validity bitmap must serialize the same zero padding as a fresh gather.
fn is_fresh_bitmap(nulls: &arrow_buffer::NullBuffer, rows: usize) -> bool {
    let bytes = bitmap_bytes(rows);
    nulls.offset() == 0 && is_tight(nulls.buffer(), bytes)
        && is_clean_tail(nulls.buffer().as_slice().get(..bytes).and_then(<[u8]>::last).copied(), rows)
}

fn is_reusable_union(array: &dyn Array, data: &ArrayData, fields: &UnionFields) -> bool {
    let union = array.as_union();
    let ([tags, places, ..], Some(offsets)) = (data.buffers(), union.offsets()) else { return false };
    if !is_tight(tags, array.len()) || !is_tight(places, array.len() * 4) { return false; }
    let Some(lengths) = dense_lengths(union.type_ids(), offsets) else { return false };
    fields.iter().all(|(tag, _)| {
        let child = union.child(tag);
        lengths.get(tag as usize).is_some_and(|length| child.len() == *length as usize) && reusable_packed_child(child.as_ref())
    })
}

/// How many rows each leg of a dense union has, or none where the rows do not stand in the order of their places.
fn dense_lengths(tags: &[i8], offsets: &[i32]) -> Option<[i32; 128]> {
    let mut lengths = [0; 128];
    for (&tag, &offset) in tags.iter().zip(offsets) {
        let length = lengths.get_mut(tag as usize)?;
        if offset != *length { return None; }
        *length += 1;
    }
    Some(lengths)
}

fn relayout_packed_children(item: &Field, cells: &[Cell<'_>], width: Option<usize>) -> Result<Option<ArrayRef>> {
    let mut chunks = Vec::with_capacity(cells.len());
    for &cell in cells {
        match cell {
            Cell::Stored(source, array, row) => {
                let Some(chunk) = relayout_list(item, source, array, row)? else { return Ok(None); };
                chunks.push(chunk);
            }
            _ => chunks.extend(width.map(|width| arrow_array::new_null_array(item.data_type(), width))),
        }
    }
    joined_chunks(item, &chunks).map(Some)
}

/// The values of one stored list in the layout of `item`, or none where they have no such layout.
fn relayout_list(item: &Field, source: &Field, array: &dyn Array, row: usize) -> Result<Option<ArrayRef>> {
    let (source, values, start, end) = list_span(source, array, row);
    if !rtdb_storage_encoding::list_value::ListValue::supports_numeric_arrow(source) { return Ok(None); }
    let values = values.slice(start, end - start);
    let _length = i32::try_from(values.len()).map_err(|_| event_size())?;
    let picks = (0..values.len()).map(|row| Some((0, row))).collect::<Vec<_>>();
    let selected = copy_event_cells(&[values.as_ref()], &picks)?;
    if selected.is_empty() { return Ok(Some(arrow_array::new_empty_array(item.data_type()))); }
    let Ok((_, aligned)) = rtdb_columnar::relayout_arrow_column(selected, source, item) else { return Ok(None); };
    Ok((aligned.data_type() == item.data_type()).then_some(aligned))
}

fn joined_chunks(item: &Field, chunks: &[ArrayRef]) -> Result<ArrayRef> {
    if let [child] = chunks { return Ok(Arc::clone(child)); }
    let arrays = chunks.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
    let picks = arrays.iter().enumerate()
        .flat_map(|(source, array)| (0..array.len()).map(move |row| (source, row)))
        .collect::<Vec<_>>();
    if picks.is_empty() { return Ok(arrow_array::new_empty_array(item.data_type())); }
    copy_selected_cells(&arrays, &picks)
}

#[allow(clippy::expect_used, reason = "Arrow builds no union with an undeclared tag.")]
fn read_cell<'a>(field: &'a Field, array: &'a dyn Array, row: usize) -> Cell<'a> {
    match field.data_type() {
        DataType::Null => absent_cell(!field.is_nullable()),
        DataType::Union(fields, UnionMode::Dense) => {
            let union = array.as_union();
            let id = union.type_id(row);
            let child = fields.iter().find(|(tag, _)| *tag == id).expect("Arrow union tag is declared").1;
            read_cell(child, union.child(id).as_ref(), union.value_offset(row))
        }
        DataType::RunEndEncoded(ends, child) => read_run(ends, child, array, row),
        _ if array.is_null(row) => Cell::Null,
        _ => Cell::Stored(field, array, row),
    }
}

#[allow(clippy::unreachable, reason = "Arrow validates the run end width.")]
fn read_run<'a>(ends: &Field, child: &'a Field, array: &'a dyn Array, row: usize) -> Cell<'a> {
    macro_rules! physical {
        ($ty:ty) => {{
            let run = array.as_run::<$ty>();
            read_cell(child, run.values().as_ref(), run.get_physical_index(row))
        }};
    }
    match ends.data_type() {
        DataType::Int16 => physical!(Int16Type),
        DataType::Int32 => physical!(Int32Type),
        DataType::Int64 => physical!(Int64Type),
        _ => unreachable!("Validated run end width"),
    }
}

fn supported(field: &Field, declared: bool) -> bool {
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().all(|field| supported(field, declared)),
        DataType::Union(legs, UnionMode::Dense) => supports_legs(legs, declared),
        DataType::List(child) | DataType::FixedSizeList(child, _) => {
            copies_extension(field) && supported(child, declared)
        }
        DataType::Map(entries, _) | DataType::RunEndEncoded(_, entries) => supported(entries, declared),
        _ => true,
    }
}

fn supports_legs(legs: &UnionFields, declared: bool) -> bool {
    legs.iter().all(|(_, leg)| supported(leg, declared))
        && (!declared || names_apart(&legs.iter().map(|(_, leg)| leg.name().as_bytes()).collect::<Vec<_>>()))
}

/// Whether a list of this extension type is copied as a plain list of its values.
fn copies_extension(field: &Field) -> bool {
    field.metadata().get(EXTENSION_NAME_KEY).is_none_or(|extension| {
        matches!(
            rtdb_columnar::ExtensionType::from_name(extension),
            Some(rtdb_columnar::ExtensionType::Set | rtdb_columnar::ExtensionType::TimestampTzRange)
        )
    })
}

fn compatible_kind(source: &Field, target: &Field) -> bool {
    if source.metadata().get(EXTENSION_NAME_KEY) != target.metadata().get(EXTENSION_NAME_KEY) { return false; }
    let (a, b) = (source.data_type(), target.data_type());
    ColumnKind::of(a).zip(ColumnKind::of(b)).is_some_and(|(kind, other)| cells_meet(kind, other, a == b))
}

fn same_scalar(source: &Field, target: &Field) -> bool {
    source.metadata() == target.metadata() || from_field(source).is_ok_and(|source| {
        from_field(target).is_ok_and(|target| {
            let target = target.legs();
            source.legs().into_iter().all(|leg| leg == LogicalType::Null || target.contains(&leg))
        })
    })
}

fn is_range(field: &Field) -> bool {
    field.metadata().get(EXTENSION_NAME_KEY).is_some_and(|extension| extension == rtdb_columnar::ExtensionType::TimestampTzRange.name())
}

fn range_endpoint_type() -> LogicalType {
    LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".to_owned()) })
}

/// The microseconds at the two ends of a stored range, or `None` where an end is missing or is of another type. A copy keeps a
/// range that does not start before it ends as it is, so that one damaged cell stops no flush and no merge. Its reader refuses
/// it.
fn range_endpoints(field: &Field, array: &dyn Array, row: usize) -> Option<[i64; 2]> {
    let (field, values, start, _) = list_span(field, array, row);
    let endpoint = |position| {
        let Cell::Stored(field, values, index) = read_cell(field, values, position) else { return None };
        matches!(field.data_type(), DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(_)))
            .then(|| values.as_primitive::<arrow_array::types::TimestampMicrosecondType>().value(index))
    };
    Some([endpoint(start)?, endpoint(start + 1)?])
}

fn admitted(target: &Field, cell: Cell<'_>) -> bool {
    match target.data_type() {
        DataType::RunEndEncoded(_, values) => return admitted(values, cell),
        DataType::Union(legs, UnionMode::Dense) => return legs.iter().any(|(_, leg)| admitted(leg, cell)),
        _ => {}
    }
    let (source, array, row) = match cell {
        Cell::Stored(field, array, row) => (field, array, row),
        Cell::Null => return target.is_nullable(),
        Cell::Undefined => return true,
    };
    admits_value(target, source, array, row)
}

fn admits_value(target: &Field, source: &Field, array: &dyn Array, row: usize) -> bool {
    if !compatible_kind(source, target) { return false; }
    if is_range(source) { return admits_range(target, source, array, row); }
    match target.data_type() {
        DataType::List(item) | DataType::FixedSizeList(item, _) | DataType::Map(item, _) => {
            let (source, array, start, end) = list_span(source, array, row);
            (start..end).all(|row| admitted(item, read_cell(source, array, row)))
        }
        DataType::Struct(targets) => admits_struct(targets, array.as_struct(), row),
        _ => same_scalar(source, target),
    }
}

fn admits_range(target: &Field, source: &Field, array: &dyn Array, row: usize) -> bool {
    if range_endpoints(source, array, row).is_none() { return false; }
    let range = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(range_endpoint_type()) };
    from_field(target).is_ok_and(|target| target.join(&range) == target)
}

fn admits_struct(targets: &Fields, array: &arrow_array::StructArray, row: usize) -> bool {
    array.fields().iter().enumerate().all(|(position, field)| {
        targets.iter().find(|target| target.name() == field.name()).is_some_and(|target| {
            admitted(target, read_cell(field, array.column(position).as_ref(), row))
        })
    }) && targets.iter().all(|target| {
        admitted(target, Cell::Null) || array.fields().iter().any(|field| field.name() == target.name())
    })
}

fn run_positions<'a>(cells: &[Cell<'a>]) -> (Vec<usize>, Vec<Cell<'a>>) {
    // Compare before widening the layout, which could make distinct structs identical.
    let mut runs = rtdb_columnar::RunEnds::new();
    let mut values = Vec::new();
    let mut previous = None;
    for &cell in cells {
        if runs.row(previous.is_some_and(|previous| same_cell(previous, cell))) { values.push(cell); }
        previous = Some(cell);
    }
    (runs.ends(), values)
}

fn gather_runs(target: &Field, run_ends: Vec<usize>, cells: &[Cell<'_>]) -> Result<Option<ArrayRef>> {
    let DataType::RunEndEncoded(ends, value) = target.data_type() else { return Ok(None); };
    let Some(values) = gather(value, cells)? else { return Ok(None); };
    let width = match ends.data_type() {
        DataType::Int16 => RunEndWidth::I16,
        DataType::Int32 => RunEndWidth::I32,
        DataType::Int64 => RunEndWidth::I64,
        _ => return Ok(None),
    };
    pack_runs(target.data_type(), width, run_ends, values.as_ref()).map(Some)
}

fn gather(target: &Field, cells: &[Cell<'_>]) -> Result<Option<ArrayRef>> {
    match target.data_type() {
        DataType::RunEndEncoded(..) => {
            let (ends, values) = run_positions(cells);
            gather_runs(target, ends, &values)
        }
        DataType::Union(legs, UnionMode::Dense) => gather_union(legs, cells),
        DataType::Struct(fields) => gather_struct(fields, cells),
        DataType::List(item) | DataType::Map(item, _) => gather_list(target, item, cells, None),
        DataType::FixedSizeList(item, width) => gather_fixed(target, item, *width, cells),
        DataType::Null => Ok(Some(Arc::new(NullArray::new(cells.len())))),
        _ => gather_scalar(target, cells),
    }
}

fn union_leg(legs: &UnionFields, cell: Cell<'_>) -> Option<(usize, i8)> {
    if matches!(cell, Cell::Undefined) {
        return legs.iter().next().map(|(id, _)| (0, id));
    }
    let mut matching = legs.iter().enumerate().filter(|(_, (_, leg))| admitted(leg, cell));
    let (position, (id, _)) = matching.next()?;
    selected_step::unique_leg(position, id, matching.next().is_some())
}

fn gather_union(legs: &UnionFields, cells: &[Cell<'_>]) -> Result<Option<ArrayRef>> {
    let mut picks = vec![Vec::new(); legs.len()];
    let mut places = rtdb_columnar::UnionPlaces::new(legs.len());
    let mut ids = Vec::with_capacity(cells.len());
    let mut offsets = Vec::with_capacity(cells.len());
    for &cell in cells {
        let Some((position, id)) = union_leg(legs, cell) else { return Ok(None); };
        ids.push(id);
        offsets.push(places.place(position)
            .ok_or_else(|| Anomaly::from_code(rtdb_columnar::errors::UNION_OFFSET_OVERFLOW, "Union child exceeds i32 offsets"))?);
        let Some(picks) = picks.get_mut(position) else { return Ok(None); };
        picks.push(cell);
    }
    let mut values = Vec::with_capacity(legs.len());
    for ((_, leg), picks) in legs.iter().zip(&picks) {
        let Some(array) = gather(leg, picks)? else { return Ok(None); };
        values.push(array);
    }
    let array = UnionArray::try_new(legs.clone(), ScalarBuffer::from(ids), Some(ScalarBuffer::from(offsets)), values)
        .map_err(rtdb_columnar::arrow_error)?;
    Ok(Some(Arc::new(array)))
}

fn struct_child<'a>(field: &Field, cell: Cell<'a>) -> Cell<'a> {
    match cell {
        Cell::Stored(_, array, index) => {
            let array = array.as_struct();
            match array.fields().iter().zip(array.columns()).find(|(source, _)| source.name() == field.name()) {
                Some((source, values)) => read_cell(source, values.as_ref(), index),
                None => Cell::Null,
            }
        }
        Cell::Null | Cell::Undefined => Cell::Undefined,
    }
}

fn gather_struct(fields: &Fields, cells: &[Cell<'_>]) -> Result<Option<ArrayRef>> {
    let mut valid = NullBufferBuilder::new(cells.len());
    for &cell in cells {
        valid.append(matches!(cell, Cell::Stored(..)));
    }
    let mut arrays = Vec::with_capacity(fields.len());
    let mut picks = Vec::with_capacity(cells.len());
    for field in fields {
        picks.clear();
        picks.extend(cells.iter().map(|&cell| struct_child(field, cell)));
        let Some(array) = gather(field, &picks)? else { return Ok(None); };
        arrays.push(array);
    }
    rtdb_columnar::build_struct_array(fields.clone(), &arrays, cells.len(), valid.finish()).map(Some)
}

fn gather_fixed(target: &Field, item: &Field, width: i32, cells: &[Cell<'_>]) -> Result<Option<ArrayRef>> {
    if has_width(2, width) && is_range(target) {
        gather_ranges(target, item, cells)
    } else {
        gather_list(target, item, cells, Some(width as usize))
    }
}

fn gather_ranges(target: &Field, item: &Field, cells: &[Cell<'_>]) -> Result<Option<ArrayRef>> {
    if !ranges_fit(cells.len()) {
        return Err(Anomaly::from_code(rtdb_columnar::errors::LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets"));
    }
    // Range values store the endpoint integers verbatim and write them in the canonical UTC layout.
    let field = rtdb_columnar::to_field(item.name(), &range_endpoint_type())?;
    let mut valid = NullBufferBuilder::new(cells.len());
    let mut endpoints = Vec::new();
    let mut picks = Vec::new();
    for &cell in cells {
        if let Cell::Stored(source, array, row) = cell {
            valid.append_non_null();
            picks.push(Some(endpoints.len()));
            let Some(range) = range_endpoints(source, array, row) else { return Ok(None); };
            endpoints.extend(range);
        } else {
            valid.append_null();
            picks.push(None);
        }
    }
    let endpoints = TimestampMicrosecondArray::from(endpoints).with_timezone("UTC");
    let picks = picks.into_iter().flat_map(|index| match index {
        Some(index) => [Cell::Stored(&field, &endpoints, index), Cell::Stored(&field, &endpoints, index + 1)],
        None => [Cell::Undefined; 2],
    }).collect::<Vec<_>>();
    let Some(child) = gather(item, &picks)? else { return Ok(None); };
    let data = ArrayData::builder(target.data_type().clone()).len(cells.len()).nulls(valid.finish())
        .add_child_data(child.to_data()).build().map_err(rtdb_columnar::arrow_error)?;
    Ok(Some(make_array(data)))
}

fn needs_packed_children(target: &Field, item: &Field, cells: &[Cell<'_>]) -> bool {
    if !selected_step::may_pack(target.metadata().contains_key(EXTENSION_NAME_KEY),
        rtdb_storage_encoding::list_value::ListValue::supports_numeric_arrow(item)) {
        return false;
    }
    cells.iter().any(|&cell| match cell {
        Cell::Stored(field, array, row) => {
            let (item, values, start, end) = list_span(field, array, row);
            has_packed_null_payload(item, values, start, end)
        }
        Cell::Null | Cell::Undefined => false,
    })
}

fn gather_list(target: &Field, item: &Field, cells: &[Cell<'_>], width: Option<usize>) -> Result<Option<ArrayRef>> {
    let packed = needs_packed_children(target, item, cells);
    let mut children = Vec::new();
    let mut offsets = vec![0i32];
    let mut length = 0i32;
    let mut valid = NullBufferBuilder::new(cells.len());
    for &cell in cells {
        let added = match cell {
            Cell::Stored(field, array, index) => {
                let (field, array, start, end) = list_span(field, array, index);
                if !packed { children.extend((start..end).map(|index| read_cell(field, array, index))); }
                valid.append_non_null();
                end - start
            }
            Cell::Null | Cell::Undefined => {
                let count = selected_step::padding_count(width);
                if !packed { children.extend(std::iter::repeat_n(Cell::Undefined, count)); }
                valid.append_null();
                count
            }
        };
        let overflow = || Anomaly::from_code(rtdb_columnar::errors::LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets");
        length = next_offset(length, added).ok_or_else(overflow)?;
        if width.is_none() { offsets.push(length); }
    }
    let child = list_child(item, cells, width, length, packed, &children)?;
    let Some(child) = child else { return Ok(None); };
    finish_list(target, child, offsets, valid, cells.len(), width)
}

fn list_child(
    item: &Field, cells: &[Cell<'_>], width: Option<usize>, length: i32, packed: bool, children: &[Cell<'_>],
) -> Result<Option<ArrayRef>> {
    if !packed { return gather(item, children); }
    match exact_packed_children(item, cells, width, length as usize)? {
        Some(child) => Ok(Some(child)),
        None => relayout_packed_children(item, cells, width),
    }
}

fn finish_list(
    target: &Field, child: ArrayRef, offsets: Vec<i32>, mut valid: NullBufferBuilder, rows: usize, width: Option<usize>,
) -> Result<Option<ArrayRef>> {
    if let DataType::Map(entries, sorted) = target.data_type() {
        let child = child.as_struct();
        if !columns_step::complete_keys(child.column(0).logical_null_count()) {
            return Err(Anomaly::from_code(rtdb_columnar::errors::NULL_MAP_KEY, "Arrow map keys cannot be null"));
        }
        let array = MapArray::try_new(Arc::clone(entries), OffsetBuffer::new(ScalarBuffer::from(offsets)),
            child.clone(), valid.finish(), *sorted).map_err(rtdb_columnar::arrow_error)?;
        return Ok(Some(Arc::new(array)));
    }
    let mut data = ArrayData::builder(target.data_type().clone()).len(rows).nulls(valid.finish())
        .add_child_data(child.to_data());
    if width.is_none() { data = data.add_buffer(ScalarBuffer::from(offsets).into_inner()); }
    Ok(Some(make_array(data.build().map_err(rtdb_columnar::arrow_error)?)))
}

fn gather_scalar(target: &Field, cells: &[Cell<'_>]) -> Result<Option<ArrayRef>> {
    let mut slots = BTreeMap::new();
    let mut sources = Vec::new();
    let mut picks = Vec::with_capacity(cells.len());
    for &cell in cells {
        let pick = match cell {
            Cell::Stored(_, array, index) => {
                let source = *slots.entry(std::ptr::from_ref(array)).or_insert_with(|| {
                    let source = sources.len();
                    sources.push(array);
                    source
                });
                Some((source, index))
            }
            _ => None,
        };
        picks.push(pick);
    }
    let empty;
    if sources.is_empty() {
        empty = arrow_array::new_empty_array(target.data_type());
        sources.push(empty.as_ref());
    }
    copy_event_cells(&sources, &picks).map(Some)
}

#[allow(clippy::indexing_slicing, clippy::unreachable, reason = "Every caller has matched a list, a fixed list or a map. Arrow holds one offset more than rows, and a stored cell names a row of its array.")]
fn list_span<'a>(field: &'a Field, array: &'a dyn Array, row: usize) -> (&'a Field, &'a dyn Array, usize, usize) {
    match field.data_type() {
        DataType::List(child) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            (child, list.values().as_ref(), offsets[row] as usize, offsets[row + 1] as usize)
        }
        DataType::FixedSizeList(child, width) => {
            let list = array.as_fixed_size_list();
            let width = *width as usize;
            (child, list.values().as_ref(), row * width, (row + 1) * width)
        }
        DataType::Map(child, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            (child, map.entries(), offsets[row] as usize, offsets[row + 1] as usize)
        }
        _ => unreachable!("Expected a list source"),
    }
}

fn same_cell(left: Cell<'_>, right: Cell<'_>) -> bool {
    match (left, right) {
        (Cell::Null, Cell::Null) | (Cell::Undefined, Cell::Undefined) => true,
        (Cell::Stored(a, left, i), Cell::Stored(b, right, j)) => {
            if selected_step::same_slot(std::ptr::eq(a, b), std::ptr::eq(left, right), i, j) { return true; }
            if !compatible_kind(a, b) { return false; }
            if is_range(a) { return range_endpoints(a, left, i) == range_endpoints(b, right, j); }
            same_value(a, left, i, b, right, j)
        }
        _ => false,
    }
}

fn same_value(a: &Field, left: &dyn Array, i: usize, b: &Field, right: &dyn Array, j: usize) -> bool {
    match a.data_type() {
        DataType::Float32 => left.as_primitive::<Float32Type>().value(i).to_bits() == right.as_primitive::<Float32Type>().value(j).to_bits(),
        DataType::Float64 => left.as_primitive::<Float64Type>().value(i).to_bits() == right.as_primitive::<Float64Type>().value(j).to_bits(),
        DataType::List(_) | DataType::FixedSizeList(..) | DataType::Map(..) => {
            let (a, left, start, end) = list_span(a, left, i);
            let (b, right, other, limit) = list_span(b, right, j);
            end - start == limit - other
                && (start..end).zip(other..limit).all(|(i, j)| same_cell(read_cell(a, left, i), read_cell(b, right, j)))
        }
        DataType::Struct(_) => same_struct(left.as_struct(), i, right.as_struct(), j),
        _ => same_scalar(a, b) && left.slice(i, 1).to_data() == right.slice(j, 1).to_data(),
    }
}

fn same_struct(left: &arrow_array::StructArray, i: usize, right: &arrow_array::StructArray, j: usize) -> bool {
    left.fields().len() == right.fields().len()
        && left.fields().iter().zip(right.fields()).enumerate().all(|(position, (a, b))| {
            a.name() == b.name() && same_cell(
                read_cell(a, left.column(position).as_ref(), i),
                read_cell(b, right.column(position).as_ref(), j),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_columnar::{copy_array, to_field};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_storage_encoding::{time::{EventHeader, EventOp}, id::Iid};
    use {rtdb_value::{time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{logical::{ListKind, ScalarType}, ordered::StructFields, value::Value}};
    use crate::{event::{StoredEvent, StoredOperation}, batch::{copy_encoded_batch_with_recency, copy_compaction_batch, copy_event_batch_with_recency}};
    use rtdb_ipc::write_stream;

    struct ArrowOnly<'a>(PutColumn<'a>);

    impl EncodedEvent for ArrowOnly<'_> {
        fn header(&self) -> EventHeader {
            EventHeader { position: None, iid: Iid([1; 16]), system_from: Timestamp(1), commit_position: 0, valid_time: Interval::ALL, op: EventOp::Put }
        }
        fn recency(&self) -> Option<Timestamp> { None }
        fn put_within(&self, _: &StructFields<LogicalType>) -> bool { true }
        fn put_cell(&self, _: &str, _: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
            panic!("Arrow event payload must stay in its arrays")
        }
        fn put_column(&self, _: &str) -> Option<PutColumn<'_>> {
            Some(match self.0 {
                PutColumn::Absent => PutColumn::Absent,
                PutColumn::Stored(field, array, offset) => PutColumn::Stored(field, array, offset),
            })
        }
    }

    fn stored(values: Vec<Value>) -> Vec<StoredEvent> {
        values.into_iter().map(|value| {
            let header = ArrowOnly(PutColumn::Absent).header();
            StoredEvent { position: header.position, iid: header.iid, system_from: header.system_from, commit_position: 0, valid_time: header.valid_time,
                origin: None, entity_key: None, recency: None, operation: StoredOperation::Put(StructFields::from([("v".into(), value)])) }
        }).collect()
    }

    fn assert_same_ipc(events: &[ArrowOnly<'_>], values: Vec<Value>, logical: LogicalType) {
        let fields = StructFields::from([("v".into(), logical)]);
        let expected = copy_event_batch_with_recency(&stored(values), Some(fields.clone()), None, false).unwrap();
        let memory = MemoryBudget::new(8 << 20);
        let actual = copy_compaction_batch(events, Some(fields), None, false, false, None, &memory).unwrap();
        assert_eq!(write_stream(&expected.schema(), &[expected.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
            write_stream(&actual.as_record_batch().schema(), &[actual.as_record_batch().clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
        drop(actual);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn selection_preserves_tag_and_position_only_for_a_unique_leg() {
        let fields = UnionFields::try_new([4, 9], [
            Field::new("first", DataType::Int32, true),
            Field::new("second", DataType::Int64, true),
        ]).unwrap();
        let values = arrow_array::Int64Array::from(vec![1]);
        let field = Field::new("v", DataType::Int64, false);
        assert_eq!(union_leg(&fields, Cell::Stored(&field, &values, 0)), Some((1, 9)));
        assert_eq!(union_leg(&fields, Cell::Null), None);
        assert_eq!(union_leg(&fields, Cell::Undefined), Some((0, 4)));
    }

    #[test]
    fn read_ceilings_require_inhabited_fields_and_charge_both_copies_of_each_name() {
        let bottom = Field::new("x", DataType::Null, false);
        let nullable = Field::new("é", DataType::Null, true);
        assert_eq!(read_size_ceiling(&bottom), None);
        assert_eq!(read_size_ceiling(&nullable), Some(READ_SLOT));
        let fields = DataType::Struct(vec![nullable.clone(), Field::new("a", DataType::Boolean, false)].into());
        assert_eq!(payload_ceiling(&fields), Some(4 * READ_SLOT + 6));
        let legs = UnionFields::try_new([2, 7], [nullable, bottom]).unwrap();
        assert_eq!(payload_ceiling(&DataType::Union(legs, UnionMode::Dense)), None);
    }

    #[test]
    fn struct_prefix_and_union_ceiling_keep_the_exact_bound_or_decline() {
        use selected_step::{struct_prefix, union_ceiling};
        assert_eq!(struct_prefix(usize::MAX - 3, 1, 1), Some(usize::MAX));
        assert_eq!(struct_prefix(usize::MAX - 2, 1, 1), None);
        assert_eq!(struct_prefix(usize::MAX, 1, 0), None);
        assert_eq!(struct_prefix(0, 0, usize::MAX / 2 + 1), None);
        assert_eq!(union_ceiling(7, Some(11)), Some(11));
        assert_eq!(union_ceiling(11, Some(7)), Some(11));
        assert_eq!(union_ceiling(usize::MAX, None), None);
    }

    #[test]
    fn gather_reservations_reject_the_first_unrepresentable_size() {
        use selected_step::{field_bytes, plan_bytes, row_allowance};
        assert_eq!(row_allowance(0), None);
        assert_eq!(row_allowance(1), Some(usize::MAX));
        assert_eq!(row_allowance(2), Some(usize::MAX / 2));
        assert_eq!(row_allowance(usize::MAX), Some(1));
        assert_eq!(plan_bytes(usize::MAX, 1), Some(usize::MAX));
        assert_eq!(plan_bytes(usize::MAX / 2 + 1, 2), None);
        assert_eq!(field_bytes(usize::MAX / 8 + 1, FieldUse::Reader), None);
        assert_eq!(field_bytes(usize::MAX / 8 + 1, FieldUse::Alias), Some(usize::MAX / 4 + 1));
        assert_eq!(field_bytes(usize::MAX / 2 + 1, FieldUse::Alias), None);
    }

    #[test]
    fn run_end_vectors_keep_the_scalar_writers_run_boundaries_and_bytes() {
        for kind in [ListKind::List, ListKind::FixedSizeList(3)] {
            let item = LogicalType::from_legs([LogicalType::Scalar(ScalarType::F32), LogicalType::Scalar(ScalarType::F64), LogicalType::Null]);
            let plain = LogicalType::List { kind: kind.clone(), element: Box::new(item) }.maybe();
            let target = LogicalType::RunEndEncoded { width: RunEndWidth::I16, value: Box::new(plain.clone()) };
            let source = LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(plain.clone()) };
            let vector = |zero, payload| {
                let values = vec![Value::F32(zero), Value::F64(f64::from_bits(payload)), Value::Null];
                if matches!(kind, ListKind::List) { Value::list(values) } else { Value::FixedSizeList(values.into()) }
            };
            let nan1 = 0x7ff8_0000_0000_0042;
            let nan2 = 0x7ff8_0000_0000_0099;
            let negative = vector(-0.0, nan1);
            let positive = vector(0.0, nan1);
            let changed = vector(0.0, nan2);
            let left = copy_array(&source, &[Value::Null, negative.clone(), negative.clone()]).unwrap();
            let left = left.slice(1, 2);
            let right = copy_array(&plain, &[negative.clone(), positive.clone(), changed.clone(), Value::Null, Value::Null]).unwrap();
            let a = to_field("v", &source).unwrap();
            let b = to_field("v", &plain).unwrap();
            let events = [( &a, &left), (&b, &right)].into_iter().flat_map(|(field, array)| {
                (0..array.len()).map(move |row| ArrowOnly(PutColumn::Stored(field, array.as_ref(), row)))
            }).collect::<Vec<_>>();
            assert_same_ipc(&events, vec![negative.clone(), negative.clone(), negative, positive, changed, Value::Null, Value::Null], target);
        }
    }

    #[test]
    fn dense_union_uses_selected_rows_and_components_to_admit_a_plain_vector() {
        let component = LogicalType::Scalar(ScalarType::F32).maybe();
        let vector_type = LogicalType::List { kind: ListKind::List, element: Box::new(component) }.maybe();
        let expanded_vector = LogicalType::List { kind: ListKind::List, element: Box::new(LogicalType::from_legs([
            LogicalType::Scalar(ScalarType::F32), LogicalType::Scalar(ScalarType::F64), LogicalType::Null])) };
        let source = LogicalType::from_legs([expanded_vector, LogicalType::Scalar(ScalarType::Utf8), LogicalType::Null]);
        let vector = Value::list(vec![Value::F32(-0.0), Value::Null, Value::F32(f32::from_bits(0x7fc0_0042))]);
        let extra = Value::list(vec![Value::F64(4321.0)]);
        let field = to_field("v", &source).unwrap();
        let array = copy_array(&source, &[extra, vector.clone(), Value::Null, Value::Utf8("unused".into())]).unwrap();
        let events = [
            ArrowOnly(PutColumn::Stored(&field, array.as_ref(), 2)),
            ArrowOnly(PutColumn::Stored(&field, array.as_ref(), 1)),
            ArrowOnly(PutColumn::Absent),
            ArrowOnly(PutColumn::Stored(&field, array.as_ref(), 1)),
        ];
        assert_same_ipc(&events, vec![Value::Null, vector.clone(), Value::Null, vector], vector_type);
    }

    #[test]
    fn a_named_union_leg_can_widen_vector_nullability_without_reinterpreting_values() {
        use arrow_schema::UnionFields;

        let float = LogicalType::Scalar(ScalarType::F32);
        let optional_components = LogicalType::List { kind: ListKind::List, element: Box::new(float.clone().maybe()) };
        let required_components = LogicalType::List { kind: ListKind::List, element: Box::new(float) };
        let with_nulls = to_field("other", &optional_components).unwrap();
        let without_nulls = to_field("list", &required_components).unwrap();
        let children = UnionFields::try_new([3, 7], [with_nulls, without_nulls]).unwrap();
        let first = Value::list(vec![Value::F32(-0.0), Value::Null]);
        let second = Value::list(vec![Value::F32(f32::from_bits(0x7fc0_0042))]);
        let a = copy_array(&optional_components, std::slice::from_ref(&first)).unwrap();
        let b = copy_array(&required_components, std::slice::from_ref(&second)).unwrap();
        let array = UnionArray::try_new(children, ScalarBuffer::from(vec![7, 3]),
            Some(ScalarBuffer::from(vec![0, 0])), vec![a, b]).unwrap();
        let field = Field::new("v", array.data_type().clone(), false);
        let events = [0, 1].map(|row| ArrowOnly(PutColumn::Stored(&field, &array, row)));
        assert_same_ipc(&events, vec![second, first], optional_components);
    }

    #[test]
    fn copying_a_packed_numeric_union_keeps_legacy_tags_on_null_components() {
        use arrow_array::{Float32Array, Float64Array};
        use arrow_buffer::NullBuffer;

        let item = LogicalType::from_legs([LogicalType::Scalar(ScalarType::F32), LogicalType::Scalar(ScalarType::F64), LogicalType::Null]);
        let ty = LogicalType::List { kind: ListKind::List, element: Box::new(item) };
        let field = to_field("v", &ty).unwrap();
        let DataType::List(item) = field.data_type() else { unreachable!() };
        let DataType::Union(legs, _) = item.data_type() else { unreachable!() };
        let numbers = UnionArray::try_new(legs.clone(), ScalarBuffer::from(vec![0, 1]), Some(ScalarBuffer::from(vec![0, 0])), vec![
            Arc::new(Float32Array::from(vec![-0.0])),
            Arc::new(Float64Array::new(ScalarBuffer::from(vec![f64::from_bits(0x7ff8_0000_0000_0042)]), Some(NullBuffer::new_null(1)))),
            Arc::new(NullArray::new(0)),
        ]).unwrap();
        let values = make_array(ArrayData::builder(field.data_type().clone()).len(1)
            .add_buffer(ScalarBuffer::from(vec![0_i32, 2]).into_inner()).add_child_data(numbers.to_data()).build().unwrap());
        let docs = rtdb_columnar::build_struct_array(vec![field].into(), &[values], 1, None).unwrap();
        let memory = MemoryBudget::new(8 << 20);
        let input = crate::batch::owned_put_batch(docs, &[ArrowOnly(PutColumn::Absent).header()], None, &memory).unwrap();
        let input = crate::batch::EventBatch::new(input.as_record_batch().clone()).unwrap();
        let fields = Some(StructFields::from([("v".into(), ty)]));
        let row = input.borrow_event(0).unwrap();
        let events = [
            ArrowOnly(EncodedEvent::put_column(&row, "v").unwrap()),
            ArrowOnly(EncodedEvent::put_column(&row, "v").unwrap()),
        ];
        let expected = copy_event_batch_with_recency(&[input.read_event(0).unwrap(), input.read_event(0).unwrap()], fields.clone(), None, false).unwrap();
        let actual = copy_compaction_batch(&events, fields, None, false, false, None, &memory).unwrap();
        let operation = actual.as_record_batch().column_by_name("op").unwrap().as_union();
        let list = operation.child(operation.type_id(0)).as_struct().column(0).as_list::<i32>();
        assert_eq!(list.values().as_union().type_ids().as_ref(), &[0, 1, 0, 1]);
        assert_eq!(write_stream(expected.schema_ref(), std::slice::from_ref(&expected), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
            write_stream(actual.as_record_batch().schema_ref(), std::slice::from_ref(actual.as_record_batch()), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
    }

    #[test]
    fn packed_fixed_lists_compact_sliced_unions_and_pad_masked_children() {
        use arrow_array::{Float32Array, Float64Array};
        use arrow_buffer::NullBuffer;

        let item = LogicalType::from_legs([LogicalType::Scalar(ScalarType::F32), LogicalType::Scalar(ScalarType::F64), LogicalType::Null]);
        let ty = LogicalType::List { kind: ListKind::FixedSizeList(2), element: Box::new(item) }.maybe();
        let field = to_field("v", &ty).unwrap();
        let DataType::FixedSizeList(item, 2) = field.data_type() else { unreachable!() };
        let DataType::Union(legs, _) = item.data_type() else { unreachable!() };
        let payload = 0x7ff8_0000_0000_0042;
        let numbers = UnionArray::try_new(legs.clone(), vec![0, 0, 1, 0, 2, 1, 0, 1].into(),
            Some(vec![2, 0, 1, 1, 0, 0, 0, 1].into()), vec![
                Arc::new(Float32Array::from(vec![-0.0, 7.0, 9.0])),
                Arc::new(Float64Array::new(vec![3.0, f64::from_bits(payload)].into(), Some(NullBuffer::from(vec![true, false])))),
                Arc::new(NullArray::new(1)),
            ]).unwrap();
        let values = make_array(ArrayData::builder(field.data_type().clone()).len(4)
            .add_child_data(numbers.to_data()).nulls(Some(NullBuffer::from(vec![true, true, false, true])))
            .build().unwrap()).slice(1, 3);
        let events = [
            ArrowOnly(PutColumn::Stored(&field, values.as_ref(), 2)),
            ArrowOnly(PutColumn::Stored(&field, values.as_ref(), 1)),
            ArrowOnly(PutColumn::Stored(&field, values.as_ref(), 0)),
            ArrowOnly(PutColumn::Absent),
        ];
        let expected = [2, 1, 0].into_iter().map(|row| rtdb_columnar::read_value(&field, values.as_ref(), row).unwrap())
            .chain([Value::Null]).collect();
        assert_same_ipc(&events, expected, ty);
    }

    #[test]
    fn adjacent_packed_lists_reuse_compact_numeric_buffers() {
        use arrow_array::{Int64Array, ListArray};
        use arrow_buffer::NullBuffer;

        let ty = LogicalType::list(LogicalType::Scalar(ScalarType::I64).maybe());
        let field = to_field("v", &ty).unwrap();
        let DataType::List(item) = field.data_type() else { unreachable!() };
        let numbers = Int64Array::new(vec![4, i64::MIN, 7].into(), Some(NullBuffer::from(vec![true, false, true])));
        let lists = ListArray::try_new(Arc::clone(item), OffsetBuffer::new(vec![0i32, 2, 3].into()), Arc::new(numbers.clone()), None).unwrap();
        let cells = [Cell::Stored(&field, &lists, 0), Cell::Stored(&field, &lists, 1)];
        let gathered = gather(&field, &cells).unwrap().unwrap();
        let child = gathered.as_list::<i32>().values().as_primitive::<Int64Type>();
        assert_eq!(child.values().inner().data_ptr(), numbers.values().inner().data_ptr());
        assert_eq!(child.values().as_ref(), &[4, i64::MIN, 7]);
        assert!(child.is_null(1));
    }

    #[test]
    fn packed_children_relayout_legacy_union_tags_to_the_declared_order() {
        use arrow_array::{Float32Array, Float64Array};
        use arrow_buffer::NullBuffer;
        use arrow_schema::UnionFields;

        let item_type = LogicalType::from_legs([LogicalType::Scalar(ScalarType::F32), LogicalType::Scalar(ScalarType::F64), LogicalType::Null]);
        let ty = LogicalType::list(item_type);
        let target = to_field("v", &ty).unwrap();
        let DataType::List(item) = target.data_type() else { unreachable!() };
        let DataType::Union(legs, _) = item.data_type() else { unreachable!() };
        let legacy = UnionFields::try_new([8, 2, 7], [2, 1, 0].map(|index| Arc::clone(&legs.get(index).unwrap().1))).unwrap();
        let payload = 0x7ff8_0000_0000_0042;
        let values = UnionArray::try_new(legacy, vec![2, 7].into(), Some(vec![0, 0].into()), vec![
            Arc::new(NullArray::new(0)),
            Arc::new(Float64Array::new(vec![f64::from_bits(payload)].into(), Some(NullBuffer::new_null(1)))),
            Arc::new(Float32Array::from(vec![-0.0])),
        ]).unwrap();
        let legacy_type = DataType::List(Arc::new(item.as_ref().clone().with_data_type(values.data_type().clone())));
        let source = Field::new("v", legacy_type.clone(), false);
        let values = make_array(ArrayData::builder(legacy_type).len(1)
            .add_buffer(ScalarBuffer::from(vec![0i32, 2]).into_inner()).add_child_data(values.to_data()).build().unwrap());
        let result = gather(&target, &[Cell::Stored(&source, values.as_ref(), 0)]).unwrap().unwrap();
        let child = result.as_list::<i32>().values().as_union();
        assert_eq!(child.type_ids().as_ref(), &[1, 0]);
        assert_eq!(child.offsets().unwrap().as_ref(), &[0, 0]);
        assert_eq!(child.child(1).as_primitive::<Float64Type>().value(0).to_bits(), 0);
        assert!(child.child(1).is_null(0));
        assert_eq!(child.child(0).as_primitive::<Float32Type>().value(0).to_bits(), (-0.0f32).to_bits());
    }

    #[test]
    fn a_stored_range_without_an_endpoint_is_refused() {
        let item = Arc::new(Field::new("$data$", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), true));
        let endpoints = Arc::new(TimestampMicrosecondArray::from(vec![Some(1), None]).with_timezone("UTC"));
        let ranges = arrow_array::FixedSizeListArray::try_new(item, 2, endpoints, None).unwrap();
        let mut field = Field::new("v", ranges.data_type().clone(), false);
        field.set_metadata([(EXTENSION_NAME_KEY, rtdb_columnar::ExtensionType::TimestampTzRange.name())]);
        let logical = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(range_endpoint_type()) };
        let target = to_field("v", &logical).unwrap();
        let event = ArrowOnly(PutColumn::Stored(&field, &ranges, 0));
        let error = column(&[&event], &target, &logical, None, || Ok(())).unwrap_err();
        assert_eq!(error.code, rtdb_columnar::errors::TIMESTAMP_RANGE);
    }

    /// The reader refuses such a range, and a copy that did so would stop every merge of its file. (Unrun.)
    #[test]
    fn a_range_that_does_not_start_before_it_ends_is_copied_as_it_is() {
        let logical = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(range_endpoint_type()) };
        let field = to_field("v", &logical).unwrap();
        let DataType::FixedSizeList(item, width) = field.data_type() else { unreachable!() };
        let endpoints = Arc::new(TimestampMicrosecondArray::from(vec![6, 5, 5, 5]).with_timezone("UTC"));
        let ranges = arrow_array::FixedSizeListArray::try_new(Arc::clone(item), *width, endpoints, None).unwrap();
        let events = [0, 1].map(|row| ArrowOnly(PutColumn::Stored(&field, &ranges, row)));
        let copied = column(&[&events[0], &events[1]], &field, &logical, None, || Ok(())).unwrap().unwrap();
        assert_eq!(copied.as_fixed_size_list().values().as_primitive::<arrow_array::types::TimestampMicrosecondType>().values(), &[6, 5, 5, 5]);
        assert_eq!(rtdb_columnar::read_value(&field, copied.as_ref(), 0).unwrap_err().code, rtdb_columnar::errors::TIMESTAMP_RANGE);
    }

    #[test]
    fn a_range_with_bounds_of_other_units_is_refused() {
        use arrow_array::{FixedSizeListArray, TimestampNanosecondArray};
        use arrow_schema::{TimeUnit as ArrowUnit, UnionFields};

        let nano = Field::new("nanos", DataType::Timestamp(ArrowUnit::Nanosecond, None), false);
        let micro = Field::new("micros", DataType::Timestamp(ArrowUnit::Microsecond, Some("UTC".into())), false);
        let legs = UnionFields::try_new([3, 6], [nano, micro]).unwrap();
        let endpoints = Arc::new(UnionArray::try_new(legs, vec![3, 6, 6, 3].into(), Some(vec![0, 0, 1, 1].into()),
            vec![Arc::new(TimestampNanosecondArray::from(vec![-1001, 7999])),
                Arc::new(TimestampMicrosecondArray::from(vec![2000, -2333]).with_timezone("UTC"))]).unwrap());
        let item = Arc::new(Field::new("item", endpoints.data_type().clone(), false));
        let ranges = FixedSizeListArray::try_new(item, 2, endpoints, None).unwrap();
        let mut field = Field::new("v", ranges.data_type().clone(), false);
        field.set_metadata([(EXTENSION_NAME_KEY, rtdb_columnar::ExtensionType::TimestampTzRange.name())]);
        let logical = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(range_endpoint_type()) };
        let event = ArrowOnly(PutColumn::Stored(&field, &ranges, 1));
        let refused = rtdb_columnar::read_value(&field, &ranges, 1).unwrap_err();
        assert_eq!(column(&[&event], &to_field("v", &logical).unwrap(), &logical, None, || Ok(())).unwrap_err().code, refused.code);
    }

    #[test]
    fn a_named_union_alias_writes_its_logical_type_from_shared_utf8_storage() {
        use arrow_array::StringArray;
        use arrow_schema::UnionFields;

        let uri = LogicalType::Scalar(ScalarType::Uri);
        let legs = UnionFields::try_new([1, 4], [
            Field::new("uri", DataType::Utf8, false), to_field("other", &uri).unwrap(),
        ]).unwrap();
        let values = Arc::new(StringArray::from(vec!["https://example.com/a", "https://example.com/b"]));
        let array = UnionArray::try_new(legs, vec![1, 4, 1].into(), Some(vec![0, 1, 0].into()),
            vec![values.clone(), values]).unwrap();
        let field = Field::new("v", array.data_type().clone(), false);
        let target = LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(uri) };
        let events = [0, 1, 2, 0].map(|row| ArrowOnly(PutColumn::Stored(&field, &array, row)));
        let values = [0, 1, 2, 0].map(|row| rtdb_columnar::read_value(&field, &array, row).unwrap()).to_vec();
        assert_same_ipc(&events, values, target);
    }

    #[test]
    fn a_typed_run_copy_does_not_hold_the_scalar_read_reservation() {
        let list = LogicalType::list(LogicalType::Scalar(ScalarType::F32));
        let value = Value::list(vec![Value::F32(-0.0); 256]);
        let field = to_field("v", &list).unwrap();
        let array = copy_array(&list, std::slice::from_ref(&value)).unwrap();
        let events = (0..32).map(|_| ArrowOnly(PutColumn::Stored(&field, array.as_ref(), 0))).collect::<Vec<_>>();
        let target = LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(list) };
        let target_field = to_field("v", &target).unwrap();
        let scratch = rtdb_columnar::estimate_read_cell_bytes(&field, array.as_ref(), 0).unwrap() * events.len();
        let copy = estimate_event_copy_cell_bytes(&field, array.as_ref(), 0).unwrap();
        let padding = estimate_event_null_cell_bytes(&target_field).unwrap();
        let budget = (copy + padding) * 4 + scratch / 4;
        let memory = MemoryBudget::new(budget);
        let fields = Some(StructFields::from([("v".into(), target)]));
        let expected = copy_event_batch_with_recency(&stored(vec![value; events.len()]), fields.clone(), None, false).unwrap();
        let actual = copy_compaction_batch(&events, fields, None, false, false, None, &memory).unwrap();
        assert_eq!(write_stream(expected.schema_ref(), std::slice::from_ref(&expected), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
            write_stream(actual.as_record_batch().schema_ref(), std::slice::from_ref(actual.as_record_batch()), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
        drop(actual);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn compaction_aligns_selected_nested_union_cells_when_whole_layout_scratch_is_unfunded() {
        let int = LogicalType::Scalar(ScalarType::I64);
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let target = LogicalType::list(int.join(&text));
        let fields = Some(StructFields::from([("v".into(), target.clone())]));
        let field = to_field("v", &target).unwrap();
        let values = (0..64).map(|i| Value::list(vec![
            if i % 2 == 0 { Value::I64(i) } else { Value::Utf8(i.to_string()) }
        ])).collect::<Vec<_>>();
        let sources = values.iter().map(|value| {
            let logical = value.logical_type();
            (to_field("v", &logical).unwrap(), copy_array(&logical, std::slice::from_ref(value)).unwrap())
        }).collect::<Vec<_>>();
        let events = sources.iter().map(|(field, array)| ArrowOnly(PutColumn::Stored(field, array.as_ref(), 0))).collect::<Vec<_>>();
        let memory = MemoryBudget::new(512 << 10);
        let (charge, _) = super::super::event_charges(events.len(), fields.as_ref(), &memory).unwrap();
        let refs = events.iter().collect::<Vec<_>>();
        assert!(super::super::columns::gather_column(&refs, &field, &target, Some(&memory)).unwrap().is_none());
        drop(charge);
        let actual = copy_compaction_batch(&events, fields.clone(), None, false, false, None, &memory).unwrap();
        let expected = copy_event_batch_with_recency(&stored(values), fields, None, false).unwrap();
        assert_eq!(write_stream(expected.schema_ref(), std::slice::from_ref(&expected), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
            write_stream(actual.as_record_batch().schema_ref(), std::slice::from_ref(actual.as_record_batch()), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
        drop(actual);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn plain_timestamp_output_keeps_scalar_ipc_when_neither_selection_plan_fits() {
        use arrow_array::TimestampNanosecondArray;
        use arrow_buffer::NullBuffer;

        let zone = "Europe/Paris";
        let ty = LogicalType::Scalar(ScalarType::Timestamp {
            unit: TimeUnit::Nanosecond, timezone: Some(zone.to_owned()),
        }).maybe();
        let fields = StructFields::from([("v".into(), ty.clone())]);
        let target = to_field("v", &ty).unwrap();
        let values = TimestampNanosecondArray::new(
            vec![-1001, i64::MAX, 17].into(),
            Some(NullBuffer::from(vec![true, false, true])),
        ).with_timezone(zone);
        let positions = (0..512).map(|row| [Some(2), None, Some(0), Some(1)][row % 4]).collect::<Vec<_>>();
        let events = positions.iter().map(|&row| ArrowOnly(match row {
            Some(row) => PutColumn::Stored(&target, &values, row),
            None => PutColumn::Absent,
        })).collect::<Vec<_>>();
        let expected = stored(positions.into_iter().map(|row| match row {
            Some(row) => rtdb_columnar::read_value(&target, &values, row).unwrap(),
            None => Value::Null,
        }).collect());
        let reference_memory = MemoryBudget::new(8 << 20);
        let (base, _) = super::super::event_charges(events.len(), Some(&fields), &reference_memory).unwrap();
        let memory = MemoryBudget::new(reference_memory.used_bytes() + (32 << 10));
        drop(base);
        let (charge, _) = super::super::event_charges(events.len(), Some(&fields), &memory).unwrap();
        let refs = events.iter().collect::<Vec<_>>();
        assert!(super::super::columns::gather_column(&refs, &target, &ty, Some(&memory)).unwrap().is_none());
        assert!(memory.try_reserve(64 << 10).is_none());
        drop(charge);

        for compact in [false, true] {
            let (expected, actual) = if compact {
                (
                    copy_event_batch_with_recency(&expected, Some(fields.clone()), None, false).unwrap(),
                    copy_compaction_batch(&events, Some(fields.clone()), None, false, false, None, &memory).unwrap(),
                )
            } else {
                (
                    super::super::owned_event_batch(&expected, Some(fields.clone()), true, &reference_memory).unwrap().as_record_batch().clone(),
                    super::super::owned_event_batch(&events, Some(fields.clone()), true, &memory).unwrap(),
                )
            };
            assert_eq!(write_stream(expected.schema_ref(), std::slice::from_ref(&expected), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
                write_stream(actual.as_record_batch().schema_ref(), std::slice::from_ref(actual.as_record_batch()), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
            let held = actual.as_record_batch().clone();
            drop(actual);
            assert!(memory.used_bytes() > 0);
            drop(held);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn plain_leaf_output_keeps_scalar_ipc_when_selection_scratch_is_unfunded() {
        let cases = [
            (ScalarType::Bool, [Value::Bool(true), Value::Null, Value::Bool(false)]),
            (ScalarType::Utf8, [Value::Utf8("élan".into()), Value::Null, Value::Utf8(String::new())]),
            (ScalarType::Binary, [Value::Binary(vec![0xff, 0, 1]), Value::Null, Value::Binary(Vec::new())]),
            (ScalarType::FixedSizeBinary(3), [Value::FixedSizeBinary(vec![0xff, 0, 1]), Value::Null, Value::FixedSizeBinary(vec![1, 0, 0])]),
        ];
        for (scalar, input) in cases {
            let ty = LogicalType::Scalar(scalar).maybe();
            let fields = StructFields::from([("v".into(), ty.clone())]);
            let field = to_field("v", &ty).unwrap();
            let array = copy_array(&ty, &input).unwrap();
            let picks = (0..512).map(|row| [Some(2), None, Some(0), Some(1)][row % 4]).collect::<Vec<_>>();
            let events = picks.iter().map(|&row| ArrowOnly(match row {
                Some(row) => PutColumn::Stored(&field, array.as_ref(), row),
                None => PutColumn::Absent,
            })).collect::<Vec<_>>();
            let values = picks.into_iter().map(|row| row.map_or(Value::Null, |row| input[row].clone())).collect();
            let expected = copy_event_batch_with_recency(&stored(values), Some(fields.clone()), None, false).unwrap();
            let baseline = MemoryBudget::new(8 << 20);
            let (base, _) = super::super::event_charges(events.len(), Some(&fields), &baseline).unwrap();
            let memory = MemoryBudget::new(baseline.used_bytes() + (32 << 10));
            drop(base);
            let (charge, _) = super::super::event_charges(events.len(), Some(&fields), &memory).unwrap();
            let refs = events.iter().collect::<Vec<_>>();
            assert!(super::super::columns::gather_column(&refs, &field, &ty, Some(&memory)).unwrap().is_none());
            assert!(memory.try_reserve(64 << 10).is_none());
            drop(charge);

            let actual = copy_compaction_batch(&events, Some(fields), None, false, false, None, &memory).unwrap();
            assert_eq!(write_stream(expected.schema_ref(), std::slice::from_ref(&expected), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
                write_stream(actual.as_record_batch().schema_ref(), std::slice::from_ref(actual.as_record_batch()), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
            let retained = actual.as_record_batch().clone();
            drop(actual);
            assert!(memory.used_bytes() > 0);
            drop(retained);
            assert_eq!(memory.used_bytes(), 0);

            let small = MemoryBudget::new(0);
            assert!(plain_leaf_column(&refs, &field, &ty, &small).unwrap().is_none());
            assert_eq!(small.used_bytes(), 0);
        }
    }

    #[test]
    fn mixed_plain_text_output_keeps_positioned_and_normalized_cells() {
        struct Mixed<'a>(&'a Value, Option<PutColumn<'a>>);

        impl EncodedEvent for Mixed<'_> {
            fn header(&self) -> EventHeader { ArrowOnly(PutColumn::Absent).header() }
            fn recency(&self) -> Option<Timestamp> { None }
            fn put_within(&self, _: &StructFields<LogicalType>) -> bool { true }
            fn put_cell(&self, _: &str, _: &LogicalType) -> Result<Cow<'_, Value>> {
                assert!(self.1.is_none(), "Positioned cells must stay in Arrow");
                Ok(Cow::Borrowed(self.0))
            }
            fn put_column(&self, _: &str) -> Option<PutColumn<'_>> {
                self.1.as_ref().map(|column| match *column {
                    PutColumn::Absent => PutColumn::Absent,
                    PutColumn::Stored(field, array, row) => PutColumn::Stored(field, array, row),
                })
            }
        }

        let ty = LogicalType::Scalar(ScalarType::Utf8);
        let fields = StructFields::from([("v".into(), ty.clone())]);
        let field = to_field("v", &ty).unwrap();
        let text = arrow_array::StringArray::from(vec!["first"]);
        let normalized = Value::Utf8("second".into());
        let pick = || Mixed(&Value::Null, Some(PutColumn::Stored(&field, &text, 0)));
        let events = [pick(), Mixed(&normalized, None), pick()];
        let expected = copy_event_batch_with_recency(&stored(vec![Value::Utf8("first".into()), normalized.clone(),
            Value::Utf8("first".into())]), Some(fields.clone()), None, false).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let actual = copy_compaction_batch(&events, Some(fields), None, false, false, None, &memory).unwrap();
        assert_eq!(write_stream(expected.schema_ref(), std::slice::from_ref(&expected), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
            write_stream(actual.as_record_batch().schema_ref(), std::slice::from_ref(actual.as_record_batch()), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
        assert!(plain_leaf_column(&[&pick(), &Mixed(&Value::I64(2), None)], &field, &ty, &memory).unwrap().is_none());
    }

    #[test]
    fn native_selection_defers_scalar_sizing_for_a_bounded_layout() {
        let ty = LogicalType::list(LogicalType::Scalar(ScalarType::I64));
        let field = to_field("v", &ty).unwrap();
        let values = copy_array(&ty, &[Value::list(vec![Value::I64(1)])]).unwrap();
        let event = ArrowOnly(PutColumn::Stored(&field, values.as_ref(), 0));
        let memory = MemoryBudget::new(1 << 20);
        let output = column(&[&event], &field, &ty, Some(&memory), || panic!("Scalar sizing is for fallback"));
        assert!(output.unwrap().is_some());
    }

    #[test]
    fn widening_structs_inside_runs_preserves_distinct_document_shapes() {
        let payload = Value::Map {
            entries: vec![(Value::I64(1), Value::list(vec![Value::F64(-0.0)]))],
            sorted: false,
        };
        let left = Value::Struct(StructFields::from([("vector".into(), payload.clone())]));
        let right = Value::Struct(StructFields::from([("vector".into(), payload), ("marker".into(), Value::Null)]));
        let wide = right.logical_type();
        let narrow = left.logical_type();
        let a = to_field("v", &narrow).unwrap();
        let b = to_field("v", &wide).unwrap();
        let first = copy_array(&narrow, std::slice::from_ref(&left)).unwrap();
        let second = copy_array(&wide, std::slice::from_ref(&right)).unwrap();
        let events = [
            ArrowOnly(PutColumn::Stored(&a, first.as_ref(), 0)),
            ArrowOnly(PutColumn::Stored(&b, second.as_ref(), 0)),
        ];
        let target = LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(wide) };
        assert_same_ipc(&events, vec![left, right], target);
    }

    #[test]
    fn absent_cells_and_invalid_reads_report_the_scalar_writers_errors() {
        let target = LogicalType::Scalar(ScalarType::I64);
        let fields = StructFields::from([("v".into(), target)]);
        let memory = MemoryBudget::new(1 << 20);
        let missing = [ArrowOnly(PutColumn::Absent)];
        let error = copy_encoded_batch_with_recency(&missing, Some(fields.clone()), None, false).unwrap_err();
        assert_eq!(error.code.name, "rtdb/column-type-mismatch");
        assert_eq!(error.message.as_deref(), Some("Value at row 0 does not belong to Scalar(I64)"));
        let error = copy_compaction_batch(&missing, Some(fields.clone()), None, false, false, None, &memory).unwrap_err();
        assert_eq!(error.code.name, "rtdb/column-type-mismatch");
        assert_eq!(error.message.as_deref(), Some("Allocation estimate requires values belonging to the declared logical type"));

        let field = to_field("v", &LogicalType::Scalar(ScalarType::Uri)).unwrap();
        let array = arrow_array::StringArray::from(vec!["bad uri"]);
        let events = [ArrowOnly(PutColumn::Absent), ArrowOnly(PutColumn::Stored(&field, &array, 0))];
        let scalar = rtdb_columnar::read_value(&field, &array, 0).unwrap_err();
        let typed = copy_compaction_batch(&events, Some(fields), None, false, false, None, &memory).unwrap_err();
        assert_eq!((typed.code, typed.message), (scalar.code, scalar.message));
    }

    #[test]
    fn scalar_sizing_errors_precede_native_read_errors() {
        let integer = LogicalType::Scalar(ScalarType::I64);
        let uri = to_field("v", &LogicalType::Scalar(ScalarType::Uri)).unwrap();
        let invalid_uri = arrow_array::StringArray::from(vec!["bad uri"]);
        let bottom = to_field("v", &LogicalType::Nothing).unwrap();
        let nulls = NullArray::new(1);
        let events = [
            ArrowOnly(PutColumn::Stored(&uri, &invalid_uri, 0)),
            ArrowOnly(PutColumn::Stored(&bottom, &nulls, 0)),
        ];
        let memory = MemoryBudget::new(1 << 20);
        for target in [integer.clone(), LogicalType::Scalar(ScalarType::Utf8),
            LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(integer) }] {
            let fields = StructFields::from([("v".into(), target)]);
            let error = copy_compaction_batch(&events, Some(fields), None, false, false, None, &memory).unwrap_err();
            assert_eq!(error.code.name, "rtdb.columnar/zero-leg-read");
            assert_eq!(error.message.as_deref(), Some("The bottom type has no values to read"));
        }
    }
}
