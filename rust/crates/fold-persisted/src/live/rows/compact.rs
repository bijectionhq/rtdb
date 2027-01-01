use std::borrow::Cow;
use std::sync::{Arc, OnceLock};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::FundedBatch;
use rtdb_format::batch::{EventBatch, EventSchema, event_charges_bound, owned_event_batch_sharing_with_reserved_charge};
use rtdb_format::event::{EncodedEvent, StoredEvent, StoredOperation};
use rtdb_storage_encoding::{
    list_value::ListValue,
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    ordered::StructFields,
    time::{EventHeader, EventOp, EventOrigin},
    value::Value,
};
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::{Headers, PutEvent, invalid};

/// Maximum number of rows held in compact row-oriented form before eager Arrow construction.
const MAX_COMPACT_ROWS: usize = 4;
/// Maximum slab upper bound admitted for compact deferred Arrow materialization.
const MAX_COMPACT_SLAB_BYTES: usize = 65_536;

/// Borrowed view of one cell stored in a [`CompactPuts`] batch.
#[derive(Clone, Copy, Debug)]
pub enum CompactCellRef<'a> {
    Null,
    Bool(bool),
    I64(i64),
    F64(f64),
    Timestamp { value: i64, timezone: Option<&'a str> },
    Binary(&'a [u8]),
    Utf8(&'a str),
    FixedSizeBinary(&'a [u8]),
    BinaryList(CompactBinaryList<'a>),
    BinarySet(CompactBinaryList<'a>),
}

/// Borrowed view of a compact `List<Binary>` cell (e.g. `_units`).
#[derive(Clone, Copy, Debug)]
pub struct CompactBinaryList<'a> {
    bytes: &'a [u8],
    spans: &'a [(u32, u32)],
}

impl<'a> CompactBinaryList<'a> {
    pub fn len(&self) -> usize { self.spans.len() }
    pub fn is_empty(&self) -> bool { self.spans.is_empty() }
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &'a [u8]> + Clone + 'a {
        let bytes = self.bytes;
        self.spans.iter().map(move |&(start, len)| &bytes[start as usize..(start + len) as usize])
    }
}

#[derive(Clone, Copy, Debug)]
enum CompactCell {
    Null,
    Bool(bool),
    I64(i64),
    F64(f64),
    Timestamp(i64),
    Bytes(u32, u32),
    BinaryList(u32, u32),
    BinarySet(u32, u32),
}

/// Compact row-oriented storage for small (1..=4 row) plain positioned Put batches whose schema
/// matches a table's existing [`EventSchema`]. Stored inline inside [`super::IndexBatch`] with a
/// single combined [`MemoryReservation`] covering both headers and deferred Arrow slab bytes.
#[derive(Debug)]
pub(super) struct CompactPuts {
    cells: Box<[CompactCell]>,
    bytes: Box<[u8]>,
    list_spans: Box<[(u32, u32)]>,
    num_cols: usize,
    id_col: Option<usize>,
    retry_horizons: Option<[Option<Timestamp>; MAX_COMPACT_ROWS]>,
    schema: Arc<EventSchema>,
    materialized: OnceLock<Box<(FundedBatch, EventBatch)>>,
}

impl CompactPuts {
    /// Attempts to encode `events` into a [`CompactPuts`] backing sharing `schema`.
    /// Reserves a single combined `MemoryReservation` covering `header_bytes + slab_upper`.
    /// Returns `Ok(None)` when the batch falls outside the compact fast path.
    pub(super) fn try_new<E: PutEvent>(
        events: &[E],
        put_types: &Arc<StructFields<LogicalType>>,
        put_field_types: &[LogicalType],
        retry_horizons: Option<&[Option<Timestamp>]>,
        schema: &Arc<EventSchema>,
        header_bytes: usize,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Option<(Self, Headers, Arc<MemoryReservation>, usize)>> {
        let rows = events.len();
        if rows == 0 || rows > MAX_COMPACT_ROWS {
            return Ok(None);
        }
        if let Some(horizons) = retry_horizons
            && horizons.len() != rows
        {
            return Ok(None);
        }
        let any_horizon = retry_horizons.is_some_and(|h| h.iter().any(Option::is_some))
            || events.iter().any(|e| e.retry_horizon().is_some());
        let has_retry_horizons = if any_horizon {
            true
        } else if retry_horizons.is_some() {
            schema.is_plain_positioned_put(true)
        } else {
            false
        };
        if !schema.is_plain_positioned_put(has_retry_horizons) {
            return Ok(None);
        }
        if !Arc::ptr_eq(schema.put_fields(), put_types) && schema.put_fields().as_ref() != put_types.as_ref() {
            return Ok(None);
        }
        let num_cols = put_types.len();
        if num_cols != put_field_types.len() {
            return Ok(None);
        }
        for event in events {
            let header = event.header();
            if header.op != EventOp::Put
                || header.position.is_none()
                || header.commit_position != 0
                || event.origin().is_some()
                || event.entity_key().is_some()
                || event.recency().is_some()
                || event.put_document().is_none()
            {
                return Ok(None);
            }
        }

        // First pass: verify all values are compact-encodable and compute exact flat buffer sizes.
        let mut total_bytes = 0usize;
        let mut total_list_items = 0usize;
        for event in events {
            let doc = event.put_document().expect("checked above");
            for ((name, ty), field_ty) in put_types.iter().zip(put_field_types.iter()) {
                if ty != field_ty {
                    return Ok(None);
                }
                let val = doc.get(name).unwrap_or(&Value::Null);
                let (allow_null, inner) = match ty {
                    LogicalType::Maybe(inner) => (true, inner.as_ref()),
                    other => (false, other),
                };
                if matches!(val, Value::Null) {
                    if allow_null || matches!(inner, LogicalType::Null) {
                        continue;
                    }
                    return Ok(None);
                }
                match (val, inner) {
                    (Value::Bool(_), LogicalType::Scalar(ScalarType::Bool))
                    | (Value::I64(_), LogicalType::Scalar(ScalarType::I64))
                    | (Value::F64(_), LogicalType::Scalar(ScalarType::F64)) => {}
                    (
                        Value::Timestamp { unit: TimeUnit::Microsecond, timezone: tz, .. },
                        LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone }),
                    ) if tz == timezone => {}
                    (Value::Binary(b), LogicalType::Scalar(ScalarType::Binary)) => {
                        total_bytes = total_bytes.saturating_add(b.len());
                    }
                    (Value::Utf8(s), LogicalType::Scalar(ScalarType::Utf8)) => {
                        total_bytes = total_bytes.saturating_add(s.len());
                    }
                    (Value::FixedSizeBinary(b), LogicalType::Scalar(ScalarType::FixedSizeBinary(w)))
                        if usize::try_from(*w).ok() == Some(b.len()) =>
                    {
                        total_bytes = total_bytes.saturating_add(b.len());
                    }
                    (Value::List(list), LogicalType::List { kind: ListKind::List | ListKind::Set, element })
                        if match element.as_ref() {
                            LogicalType::Scalar(ScalarType::Binary) => true,
                            LogicalType::Maybe(e) => matches!(e.as_ref(), LogicalType::Scalar(ScalarType::Binary)),
                            _ => false,
                        } =>
                    {
                        let view = list.view();
                        for i in 0..list.len() {
                            let Some(item) = view.binary(i) else { return Ok(None); };
                            total_bytes = total_bytes.saturating_add(item.len());
                        }
                        total_list_items = total_list_items.saturating_add(list.len());
                    }
                    (Value::Set(items), LogicalType::List { kind: ListKind::Set, element })
                        if match element.as_ref() {
                            LogicalType::Scalar(ScalarType::Binary) => true,
                            LogicalType::Maybe(e) => matches!(e.as_ref(), LogicalType::Scalar(ScalarType::Binary)),
                            _ => false,
                        } =>
                    {
                        for item in items {
                            let Value::Binary(b) = item else { return Ok(None); };
                            total_bytes = total_bytes.saturating_add(b.len());
                        }
                        total_list_items = total_list_items.saturating_add(items.len());
                    }
                    _ => return Ok(None),
                }
            }
        }

        // Conservative upper bound on the Arrow EventSlab size (headers + aligned offsets + payloads + bitmaps + optional retry horizons).
        let slab_upper = rows.saturating_mul(128)
            .saturating_add(if has_retry_horizons { rows.saturating_mul(16).saturating_add(16) } else { 0 })
            .saturating_add(total_bytes)
            .saturating_add(total_list_items.saturating_mul(8))
            .saturating_add(num_cols.saturating_mul(rows.saturating_mul(16).saturating_add(32)))
            .saturating_add(64);
        let Some(bound) = event_charges_bound(rows) else { return Ok(None); };
        if slab_upper > MAX_COMPACT_SLAB_BYTES || slab_upper > bound || total_bytes > u32::MAX as usize {
            return Ok(None);
        }
        let Some(peak) = bound.checked_add(header_bytes) else { return Ok(None); };
        let Some(settled) = slab_upper.checked_add(header_bytes) else { return Ok(None); };

        // Enforce the exact admission peak bound in ONE single MemoryReservation covering both headers and slab.
        let mut reservation = budget.reserve(peak)?;
        Arc::get_mut(&mut reservation)
            .ok_or_else(|| invalid("Fresh compact batch reservation must be sole-owned"))?
            .settle_to(settled)?;

        let headers = if rows == 1 {
            Headers::One([events[0].header()])
        } else {
            let mut h = Vec::with_capacity(rows);
            for event in events {
                h.push(event.header());
            }
            Headers::Many(h.into_boxed_slice())
        };

        let stored_horizons = if has_retry_horizons {
            let mut arr = [None; MAX_COMPACT_ROWS];
            match retry_horizons {
                Some(horizons) => {
                    for (slot, &h) in arr.iter_mut().zip(horizons.iter()) {
                        *slot = h;
                    }
                }
                None => {
                    for (slot, event) in arr.iter_mut().zip(events.iter()) {
                        *slot = event.retry_horizon();
                    }
                }
            }
            Some(arr)
        } else {
            None
        };

        // Second pass: pack all cells into flat buffers with exact capacities.
        let mut cells = Vec::with_capacity(rows * num_cols);
        let mut bytes = Vec::with_capacity(total_bytes);
        let mut list_spans = Vec::with_capacity(total_list_items);
        let id_col = put_types.keys().position(|name| name == "_id");
        for event in events {
            let doc = event.put_document().expect("checked above");
            for (name, ty) in put_types.iter() {
                let val = doc.get(name).unwrap_or(&Value::Null);
                let inner = match ty { LogicalType::Maybe(inner) => inner.as_ref(), other => other };
                let cell = match (val, inner) {
                    (Value::Null, _) => CompactCell::Null,
                    (Value::Bool(b), _) => CompactCell::Bool(*b),
                    (Value::I64(v), _) => CompactCell::I64(*v),
                    (Value::F64(v), _) => CompactCell::F64(*v),
                    (Value::Timestamp { value, .. }, _) => CompactCell::Timestamp(*value),
                    (Value::Binary(b), _) | (Value::FixedSizeBinary(b), _) => {
                        let start = bytes.len() as u32;
                        bytes.extend_from_slice(b);
                        CompactCell::Bytes(start, b.len() as u32)
                    }
                    (Value::Utf8(s), _) => {
                        let start = bytes.len() as u32;
                        bytes.extend_from_slice(s.as_bytes());
                        CompactCell::Bytes(start, s.len() as u32)
                    }
                    (Value::List(list), LogicalType::List { kind, .. }) => {
                        let item_start = list_spans.len() as u32;
                        let view = list.view();
                        for i in 0..list.len() {
                            let item = view.binary(i).expect("validated binary list item");
                            let start = bytes.len() as u32;
                            bytes.extend_from_slice(item);
                            list_spans.push((start, item.len() as u32));
                        }
                        if matches!(kind, ListKind::Set) {
                            CompactCell::BinarySet(item_start, list.len() as u32)
                        } else {
                            CompactCell::BinaryList(item_start, list.len() as u32)
                        }
                    }
                    (Value::Set(items), _) => {
                        let item_start = list_spans.len() as u32;
                        for item in items {
                            let Value::Binary(b) = item else { unreachable!("validated binary set item"); };
                            let start = bytes.len() as u32;
                            bytes.extend_from_slice(b);
                            list_spans.push((start, b.len() as u32));
                        }
                        CompactCell::BinarySet(item_start, items.len() as u32)
                    }
                    _ => unreachable!("validated in first pass"),
                };
                cells.push(cell);
            }
        }

        let compact = Self {
            cells: cells.into_boxed_slice(),
            bytes: bytes.into_boxed_slice(),
            list_spans: list_spans.into_boxed_slice(),
            num_cols,
            id_col,
            retry_horizons: stored_horizons,
            schema: Arc::clone(schema),
            materialized: OnceLock::new(),
        };
        Ok(Some((compact, headers, reservation, slab_upper)))
    }

    pub(super) fn schema(&self) -> &Arc<EventSchema> { &self.schema }

    pub(super) fn approx_array_memory_size(&self, rows: usize) -> usize {
        self.bytes.len().saturating_add(rows.saturating_mul(128))
    }

    pub(super) fn put_binary_id(&self, row: usize) -> Option<&[u8]> {
        let col = self.id_col?;
        let cell = *self.cells.get(row.checked_mul(self.num_cols)?.checked_add(col)?)?;
        match cell {
            CompactCell::Bytes(start, len) => self.bytes.get(start as usize..(start + len) as usize),
            _ => None,
        }
    }

    pub(super) fn cell_at<'a>(
        &'a self,
        row: usize,
        col: usize,
        ty: &'a LogicalType,
    ) -> Option<CompactCellRef<'a>> {
        let cell = *self.cells.get(row.checked_mul(self.num_cols)?.checked_add(col)?)?;
        let inner = match ty { LogicalType::Maybe(inner) => inner.as_ref(), other => other };
        Some(match cell {
            CompactCell::Null => CompactCellRef::Null,
            CompactCell::Bool(b) => CompactCellRef::Bool(b),
            CompactCell::I64(v) => CompactCellRef::I64(v),
            CompactCell::F64(v) => CompactCellRef::F64(v),
            CompactCell::Timestamp(value) => {
                let timezone = match inner {
                    LogicalType::Scalar(ScalarType::Timestamp { timezone, .. }) => timezone.as_deref(),
                    _ => None,
                };
                CompactCellRef::Timestamp { value, timezone }
            }
            CompactCell::Bytes(start, len) => {
                let slice = self.bytes.get(start as usize..(start + len) as usize)?;
                match inner {
                    LogicalType::Scalar(ScalarType::Utf8) => CompactCellRef::Utf8(std::str::from_utf8(slice).ok()?),
                    LogicalType::Scalar(ScalarType::FixedSizeBinary(_)) => CompactCellRef::FixedSizeBinary(slice),
                    _ => CompactCellRef::Binary(slice),
                }
            }
            CompactCell::BinaryList(start, len) => {
                let spans = self.list_spans.get(start as usize..(start + len) as usize)?;
                CompactCellRef::BinaryList(CompactBinaryList { bytes: &self.bytes, spans })
            }
            CompactCell::BinarySet(start, len) => {
                let spans = self.list_spans.get(start as usize..(start + len) as usize)?;
                CompactCellRef::BinarySet(CompactBinaryList { bytes: &self.bytes, spans })
            }
        })
    }

    pub(super) fn cell_by_name<'a>(
        &'a self,
        put_types: &'a StructFields<LogicalType>,
        put_field_types: &'a [LogicalType],
        row: usize,
        name: &str,
    ) -> Option<CompactCellRef<'a>> {
        let (col, _, _) = put_types.get_full(name)?;
        let ty = put_field_types.get(col)?;
        self.cell_at(row, col, ty)
    }

    fn cell_to_value(&self, row: usize, col: usize, ty: &LogicalType) -> Result<Value> {
        let Some(cell) = self.cell_at(row, col, ty) else {
            return Err(invalid("Compact cell index out of bounds"));
        };
        Ok(match cell {
            CompactCellRef::Null => Value::Null,
            CompactCellRef::Bool(b) => Value::Bool(b),
            CompactCellRef::I64(v) => Value::I64(v),
            CompactCellRef::F64(v) => Value::F64(v),
            CompactCellRef::Timestamp { value, timezone } => {
                Value::timestamp(value, TimeUnit::Microsecond, timezone.map(str::to_owned))?
            }
            CompactCellRef::Binary(b) => Value::Binary(b.to_vec()),
            CompactCellRef::Utf8(s) => Value::Utf8(s.to_owned()),
            CompactCellRef::FixedSizeBinary(b) => Value::FixedSizeBinary(b.to_vec()),
            CompactCellRef::BinaryList(list) => Value::List(ListValue::from_binary_slices(list.iter())),
            CompactCellRef::BinarySet(list) => Value::Set(list.iter().map(|b| Value::Binary(b.to_vec())).collect()),
        })
    }

    pub(super) fn read_put_cell(
        &self,
        put_types: &StructFields<LogicalType>,
        put_field_types: &[LogicalType],
        row: usize,
        name: &str,
    ) -> Result<Option<Value>> {
        let Some((col, _, _)) = put_types.get_full(name) else { return Ok(None); };
        let Some(ty) = put_field_types.get(col) else { return Ok(None); };
        self.cell_to_value(row, col, ty).map(Some)
    }

    pub(super) fn read_put_document(
        &self,
        put_types: &StructFields<LogicalType>,
        put_field_types: &[LogicalType],
        row: usize,
    ) -> Result<StructFields<Value>> {
        let mut doc = StructFields::with_capacity(self.num_cols);
        for (col, ((name, _), ty)) in put_types.iter().zip(put_field_types.iter()).enumerate() {
            doc.insert(name.clone(), self.cell_to_value(row, col, ty)?);
        }
        Ok(doc)
    }

    pub(super) fn read_put_columns(
        &self,
        put_types: &StructFields<LogicalType>,
        put_field_types: &[LogicalType],
        row: usize,
        columns: &[String],
    ) -> Result<StructFields<Value>> {
        let mut doc = StructFields::with_capacity(columns.len().min(self.num_cols));
        for name in columns {
            if let Some((col, _, _)) = put_types.get_full(name)
                && let Some(ty) = put_field_types.get(col)
            {
                doc.insert(name.clone(), self.cell_to_value(row, col, ty)?);
            }
        }
        Ok(doc)
    }

    pub(super) fn read_event(
        &self,
        headers: &[EventHeader],
        put_types: &StructFields<LogicalType>,
        put_field_types: &[LogicalType],
        row: usize,
        columns: Option<&[String]>,
    ) -> Result<StoredEvent> {
        let header = *headers.get(row).ok_or_else(|| invalid("Compact row out of bounds"))?;
        let doc = match columns {
            Some(cols) => self.read_put_columns(put_types, put_field_types, row, cols)?,
            None => self.read_put_document(put_types, put_field_types, row)?,
        };
        Ok(StoredEvent {
            position: header.position,
            origin: None,
            entity_key: None,
            iid: header.iid,
            system_from: header.system_from,
            commit_position: 0,
            valid_time: header.valid_time,
            operation: StoredOperation::Put(doc),
            recency: None,
        })
    }

    pub(super) fn reserve_event_read(
        &self,
        columns: Option<&[String]>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<MemoryReservation>> {
        let cols = columns.map_or(self.num_cols, <[String]>::len);
        let bytes = size_of::<StoredEvent>()
            .saturating_add(cols.saturating_mul(size_of::<String>() + size_of::<Value>() + 32))
            .saturating_add(self.bytes.len());
        memory.reserve(bytes)
    }

    /// Lazily materializes the bit-for-bit identical Arrow `(FundedBatch, EventBatch)` using the
    /// pre-reserved combined `reservation` and shared `EventSchema`.
    pub(super) fn materialized(
        &self,
        headers: &[EventHeader],
        put_types: &Arc<StructFields<LogicalType>>,
        put_field_types: &[LogicalType],
        reservation: &Arc<MemoryReservation>,
    ) -> &(FundedBatch, EventBatch) {
        self.materialized.get_or_init(|| {
            let row_refs: Vec<CompactRowRef<'_>> = (0..headers.len())
                .map(|row| CompactRowRef {
                    compact: self,
                    header: headers[row],
                    put_types,
                    put_field_types,
                    row,
                    retry_horizon: self.retry_horizons.and_then(|arr| arr[row]),
                })
                .collect();
            let horizons_slice = self.retry_horizons.as_ref().map(|arr| &arr[..headers.len()]);
            let (funded, _) = owned_event_batch_sharing_with_reserved_charge(
                &row_refs,
                put_types,
                true,
                horizons_slice,
                &self.schema,
                Arc::clone(reservation),
                reservation.budget(),
            )
            .expect("pre-validated and pre-reserved compact batch materialization must succeed");
            let events = EventBatch::new(funded.as_record_batch().clone())
                .expect("materialized compact batch must form a valid EventBatch");
            Box::new((funded, events))
        })
    }
}

struct CompactRowRef<'a> {
    compact: &'a CompactPuts,
    header: EventHeader,
    put_types: &'a StructFields<LogicalType>,
    put_field_types: &'a [LogicalType],
    row: usize,
    retry_horizon: Option<Timestamp>,
}

impl EncodedEvent for CompactRowRef<'_> {
    fn header(&self) -> EventHeader { self.header }
    fn recency(&self) -> Option<Timestamp> { None }
    fn entity_key(&self) -> Option<&[u8]> { None }
    fn origin(&self) -> Option<EventOrigin> { None }
    fn delete_units(&self) -> Option<&[u8]> { None }
    fn retry_horizon(&self) -> Option<Timestamp> { self.retry_horizon }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        self.put_types.keys().all(|name| fields.contains_key(name))
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<Cow<'_, Value>> {
        let Some((col, _, _)) = self.put_types.get_full(name) else {
            return Ok(Cow::Owned(Value::Null));
        };
        let field_ty = self.put_field_types.get(col).unwrap_or(ty);
        self.compact.cell_to_value(self.row, col, field_ty).map(Cow::Owned)
    }
}
