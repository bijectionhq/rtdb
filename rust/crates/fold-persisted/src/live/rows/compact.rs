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
    time::{EventHeader, EventOp},
    value::Value,
};
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::{Headers, PutEvent, invalid};

use super::rows_step::{self, MAX_COMPACT_ROWS};

/// Borrowed view of one cell stored in a [`CompactPuts`] batch.
#[derive(Clone, Copy, Debug)]
pub enum CompactCellRef<'a> {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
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
    U64(u64),
    F64(f64),
    Timestamp(i64),
    Bytes(u32, u32),
    BinaryList(u32, u32),
    BinarySet(u32, u32),
}

const INLINE_CELLS: usize = 8;
const INLINE_BYTES: usize = 96;
const INLINE_SPANS: usize = 2;

#[derive(Debug)]
enum CompactCells {
    Inline { len: u8, buf: [CompactCell; INLINE_CELLS] },
    Heap(Box<[CompactCell]>),
}

impl CompactCells {
    fn as_slice(&self) -> &[CompactCell] {
        match self {
            Self::Inline { len, buf } => buf.split_at(usize::from(*len)).0,
            Self::Heap(slice) => slice,
        }
    }
}

#[derive(Debug)]
enum CompactBytes {
    Inline { len: u8, buf: [u8; INLINE_BYTES] },
    Heap(Box<[u8]>),
}

impl CompactBytes {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, buf } => buf.split_at(usize::from(*len)).0,
            Self::Heap(slice) => slice,
        }
    }
}

#[derive(Debug)]
enum CompactSpans {
    Inline { len: u8, buf: [(u32, u32); INLINE_SPANS] },
    Heap(Box<[(u32, u32)]>),
}

impl CompactSpans {
    fn as_slice(&self) -> &[(u32, u32)] {
        match self {
            Self::Inline { len, buf } => buf.split_at(usize::from(*len)).0,
            Self::Heap(slice) => slice,
        }
    }
}

/// Compact row-oriented storage for small (1..=4 row) plain positioned Put batches whose schema
/// matches a table's existing [`EventSchema`]. Stored inline inside [`super::IndexBatch`] with a
/// single combined [`MemoryReservation`] covering both headers and deferred Arrow slab bytes.
#[derive(Debug)]
pub(super) struct CompactPuts {
    cells: CompactCells,
    bytes: CompactBytes,
    list_spans: CompactSpans,
    num_cols: usize,
    id_col: Option<usize>,
    retry_horizons: Option<Box<[Option<Timestamp>]>>,
    schema: Arc<EventSchema>,
    materialized: OnceLock<Box<(FundedBatch, EventBatch)>>,
}

fn same_put_fields(left: &StructFields<LogicalType>, right: &StructFields<LogicalType>) -> bool {
    if left.len() != right.len() {
        return false;
    }
    if left.iter().zip(right.iter()).all(|((lk, lv), (rk, rv))| lk == rk && lv == rv) {
        return true;
    }
    left == right
}

impl CompactPuts {
    /// Initial writes and later joins reserve the same storage for the
    /// same cells. Include the event columns and optional retry horizons
    /// so materialization can use the existing reservation.
    fn reserve(
        rows: usize, columns: usize, bytes: usize, list_items: usize, has_retry_horizons: bool,
        header_bytes: usize, budget: &Arc<MemoryBudget>,
    ) -> Result<Option<(Arc<MemoryReservation>, usize)>> {
        let events = rows_step::compact_charge(64, rows, 128);
        let horizons = if has_retry_horizons { rows_step::compact_charge(16, rows, 16) } else { 0 };
        let arenas = rows_step::compact_charge(bytes, list_items, 8);
        let per_column = rows_step::compact_charge(32, rows, 16);
        let slab_upper = rows_step::compact_charge(arenas, columns, per_column)
            .saturating_add(events).saturating_add(horizons);
        let Some(bound) = event_charges_bound(rows) else { return Ok(None); };
        let Some((peak, settled)) = rows_step::concat_reservation(slab_upper, bound, bytes, header_bytes) else {
            return Ok(None);
        };
        let mut reservation = budget.reserve(peak)?;
        Arc::get_mut(&mut reservation)
            .ok_or_else(|| invalid("Fresh compact batch reservation must be sole-owned"))?
            .settle_to(settled)?;
        Ok(Some((reservation, slab_upper)))
    }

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
        if !rows_step::compact_shape(rows, retry_horizons.map(<[_]>::len)) {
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
        if !Arc::ptr_eq(schema.put_fields(), put_types) && !same_put_fields(schema.put_fields(), put_types) {
            return Ok(None);
        }
        let num_cols = put_types.len();
        if num_cols != put_field_types.len() {
            return Ok(None);
        }
        for event in events {
            let header = event.header();
            if !rows_step::compact_event(
                header.op == EventOp::Put, header.position.is_some(), header.commit_position != 0,
                event.origin().is_some(), event.entity_key().is_some(), event.recency().is_some(),
                event.put_document().is_some(),
            ) {
                return Ok(None);
            }
        }

        // First pass: verify all values are compact-encodable and compute exact flat buffer sizes.
        let mut total_bytes = 0usize;
        let mut total_list_items = 0usize;
        let mut all_aligned = true;
        for event in events {
            let Some(doc) = event.put_document() else { return Ok(None); };
            if doc.len() != num_cols {
                all_aligned = false;
            }
            for (col, ((name, ty), field_ty)) in put_types.iter().zip(put_field_types.iter()).enumerate() {
                if ty != field_ty {
                    return Ok(None);
                }
                let val = match doc.get_index(col) {
                    Some((k, v)) if k == name => v,
                    _ => {
                        all_aligned = false;
                        doc.get(name).unwrap_or(&Value::Null)
                    }
                };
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
                    | (Value::U64(_), LogicalType::Scalar(ScalarType::U64))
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
                            LogicalType::Nothing => list.is_empty(),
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
                            LogicalType::Nothing => items.is_empty(),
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

        let Some((reservation, slab_upper)) = Self::reserve(
            rows, num_cols, total_bytes, total_list_items, has_retry_horizons, header_bytes, budget,
        )? else { return Ok(None); };

        let headers = if let [event] = events {
            Headers::One([event.header()])
        } else {
            let mut h = Vec::with_capacity(rows);
            for event in events {
                h.push(event.header());
            }
            Headers::Many(h.into_boxed_slice())
        };

        let stored_horizons = if has_retry_horizons {
            let mut vec = vec![None; rows];
            match retry_horizons {
                Some(horizons) => {
                    for (slot, &h) in vec.iter_mut().zip(horizons.iter()) {
                        *slot = h;
                    }
                }
                None => {
                    for (slot, event) in vec.iter_mut().zip(events.iter()) {
                        *slot = event.retry_horizon();
                    }
                }
            }
            Some(vec.into_boxed_slice())
        } else {
            None
        };

        // Second pass: pack all cells into inline buffers when small, or exact-capacity heap buffers.
        let total_cells = rows * num_cols;
        let mut inline_cells = [CompactCell::Null; INLINE_CELLS];
        let mut heap_cells = if total_cells > INLINE_CELLS { Vec::with_capacity(total_cells) } else { Vec::new() };
        let mut cells_len = 0usize;
        let mut inline_bytes = [0u8; INLINE_BYTES];
        let mut heap_bytes = if total_bytes > INLINE_BYTES { Vec::with_capacity(total_bytes) } else { Vec::new() };
        let mut bytes_len = 0usize;
        let mut inline_spans = [(0u32, 0u32); INLINE_SPANS];
        let mut heap_spans = if total_list_items > INLINE_SPANS { Vec::with_capacity(total_list_items) } else { Vec::new() };
        let mut spans_len = 0usize;

        let id_col = put_types.keys().position(|name| name == "_id");
        for event in events {
            let Some(doc) = event.put_document() else { return Ok(None); };
            for (col, (name, ty)) in put_types.iter().enumerate() {
                let val = if all_aligned {
                    match doc.get_index(col) {
                        Some((_, v)) => v,
                        None => &Value::Null,
                    }
                } else {
                    match doc.get_index(col) {
                        Some((k, v)) if k == name => v,
                        _ => doc.get(name).unwrap_or(&Value::Null),
                    }
                };
                let inner = match ty { LogicalType::Maybe(inner) => inner.as_ref(), other => other };
                let cell = match (val, inner) {
                    (Value::Null, _) => CompactCell::Null,
                    (Value::Bool(b), _) => CompactCell::Bool(*b),
                    (Value::I64(v), _) => CompactCell::I64(*v),
                    (Value::U64(v), _) => CompactCell::U64(*v),
                    (Value::F64(v), _) => CompactCell::F64(*v),
                    (Value::Timestamp { value, .. }, _) => CompactCell::Timestamp(*value),
                    (Value::Binary(b), _) | (Value::FixedSizeBinary(b), _) => {
                        let start = bytes_len as u32;
                        if total_bytes <= INLINE_BYTES {
                            inline_bytes[bytes_len..bytes_len + b.len()].copy_from_slice(b);
                        } else {
                            heap_bytes.extend_from_slice(b);
                        }
                        bytes_len += b.len();
                        CompactCell::Bytes(start, b.len() as u32)
                    }
                    (Value::Utf8(s), _) => {
                        let b = s.as_bytes();
                        let start = bytes_len as u32;
                        if total_bytes <= INLINE_BYTES {
                            inline_bytes[bytes_len..bytes_len + b.len()].copy_from_slice(b);
                        } else {
                            heap_bytes.extend_from_slice(b);
                        }
                        bytes_len += b.len();
                        CompactCell::Bytes(start, b.len() as u32)
                    }
                    (Value::List(list), LogicalType::List { kind, .. }) => {
                        let item_start = spans_len as u32;
                        let view = list.view();
                        for i in 0..list.len() {
                            let Some(item) = view.binary(i) else { return Ok(None); };
                            let start = bytes_len as u32;
                            if total_bytes <= INLINE_BYTES {
                                inline_bytes[bytes_len..bytes_len + item.len()].copy_from_slice(item);
                            } else {
                                heap_bytes.extend_from_slice(item);
                            }
                            bytes_len += item.len();
                            let span = (start, item.len() as u32);
                            if total_list_items <= INLINE_SPANS {
                                inline_spans[spans_len] = span;
                            } else {
                                heap_spans.push(span);
                            }
                            spans_len += 1;
                        }
                        if matches!(kind, ListKind::Set) {
                            CompactCell::BinarySet(item_start, list.len() as u32)
                        } else {
                            CompactCell::BinaryList(item_start, list.len() as u32)
                        }
                    }
                    (Value::Set(items), _) => {
                        let item_start = spans_len as u32;
                        for item in items {
                            let Value::Binary(b) = item else { return Ok(None); };
                            let start = bytes_len as u32;
                            if total_bytes <= INLINE_BYTES {
                                inline_bytes[bytes_len..bytes_len + b.len()].copy_from_slice(b);
                            } else {
                                heap_bytes.extend_from_slice(b);
                            }
                            bytes_len += b.len();
                            let span = (start, b.len() as u32);
                            if total_list_items <= INLINE_SPANS {
                                inline_spans[spans_len] = span;
                            } else {
                                heap_spans.push(span);
                            }
                            spans_len += 1;
                        }
                        CompactCell::BinarySet(item_start, items.len() as u32)
                    }
                    _ => return Ok(None),
                };
                if total_cells <= INLINE_CELLS {
                    inline_cells[cells_len] = cell;
                } else {
                    heap_cells.push(cell);
                }
                cells_len += 1;
            }
        }

        let compact = Self {
            cells: if total_cells <= INLINE_CELLS {
                CompactCells::Inline { len: cells_len as u8, buf: inline_cells }
            } else {
                CompactCells::Heap(heap_cells.into_boxed_slice())
            },
            bytes: if total_bytes <= INLINE_BYTES {
                CompactBytes::Inline { len: bytes_len as u8, buf: inline_bytes }
            } else {
                CompactBytes::Heap(heap_bytes.into_boxed_slice())
            },
            list_spans: if total_list_items <= INLINE_SPANS {
                CompactSpans::Inline { len: spans_len as u8, buf: inline_spans }
            } else {
                CompactSpans::Heap(heap_spans.into_boxed_slice())
            },
            num_cols,
            id_col,
            retry_horizons: stored_horizons,
            schema: Arc::clone(schema),
            materialized: OnceLock::new(),
        };
        Ok(Some((compact, headers, reservation, slab_upper)))
    }

    /// Concatenates a non-empty run of compact batches sharing one `EventSchema` and `num_cols`
    /// directly into a single [`CompactPuts`] without materializing intermediate Arrow batches.
    pub(super) fn try_concat(
        parts: &[(&Self, &[EventHeader])],
        header_bytes: usize,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Option<(Self, Headers, Arc<MemoryReservation>, usize)>> {
        let Some(&(first, _)) = parts.first() else { return Ok(None); };
        let num_cols = first.num_cols;
        let id_col = first.id_col;
        let has_retry_horizons = parts.iter().any(|(c, _)| c.retry_horizons.is_some())
            || first.schema.is_plain_positioned_put(true);
        if !first.schema.is_plain_positioned_put(has_retry_horizons) {
            return Ok(None);
        }

        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        let mut total_list_items = 0usize;
        for &(compact, headers) in parts {
            let compatible = compact.num_cols == num_cols && compact.id_col == id_col
                && (Arc::ptr_eq(&compact.schema, &first.schema) || compact.schema.schema() == first.schema.schema());
            let Some(next_rows) = rows_step::concat_rows(compatible, total_rows, headers.len()) else {
                return Ok(None);
            };
            let Some(next_bytes) = total_bytes.checked_add(compact.bytes.as_slice().len()) else { return Ok(None); };
            let Some(next_spans) = total_list_items.checked_add(compact.list_spans.as_slice().len()) else { return Ok(None); };
            total_rows = next_rows;
            total_bytes = next_bytes;
            total_list_items = next_spans;
        }
        let Some(total_cells) = rows_step::concat_cells(total_rows, num_cols, total_bytes, total_list_items) else {
            return Ok(None);
        };

        let Some((reservation, slab_upper)) = Self::reserve(
            total_rows, num_cols, total_bytes, total_list_items, has_retry_horizons, header_bytes, budget,
        )? else { return Ok(None); };

        let mut all_headers = Vec::with_capacity(total_rows);
        let mut all_cells = Vec::with_capacity(total_cells);
        let mut all_bytes = Vec::with_capacity(total_bytes);
        let mut all_spans = Vec::with_capacity(total_list_items);
        let mut all_horizons = if has_retry_horizons { Some(Vec::with_capacity(total_rows)) } else { None };

        for &(compact, headers) in parts {
            let byte_off = all_bytes.len() as u32;
            let span_off = all_spans.len() as u32;
            all_headers.extend_from_slice(headers);
            all_bytes.extend_from_slice(compact.bytes.as_slice());
            for &(start, len) in compact.list_spans.as_slice() {
                all_spans.push((start + byte_off, len));
            }
            for &cell in compact.cells.as_slice() {
                let shifted = match cell {
                    CompactCell::Bytes(start, len) => CompactCell::Bytes(start + byte_off, len),
                    CompactCell::BinaryList(start, len) => CompactCell::BinaryList(start + span_off, len),
                    CompactCell::BinarySet(start, len) => CompactCell::BinarySet(start + span_off, len),
                    CompactCell::Null | CompactCell::Bool(_) | CompactCell::I64(_) | CompactCell::U64(_)
                    | CompactCell::F64(_) | CompactCell::Timestamp(_) => cell,
                };
                all_cells.push(shifted);
            }
            if let Some(dst) = all_horizons.as_mut() {
                match compact.retry_horizons.as_deref() {
                    Some(src) => {
                        let Some(prefix) = src.get(..headers.len()) else { return Ok(None); };
                        dst.extend_from_slice(prefix);
                    }
                    None => dst.resize(dst.len() + headers.len(), None),
                }
            }
        }

        let headers = if let [header] = all_headers.as_slice() {
            Headers::One([*header])
        } else {
            Headers::Many(all_headers.into_boxed_slice())
        };
        let compact = Self {
            cells: if all_cells.len() <= INLINE_CELLS {
                let mut buf = [CompactCell::Null; INLINE_CELLS];
                buf.split_at_mut(all_cells.len()).0.copy_from_slice(&all_cells);
                CompactCells::Inline { len: all_cells.len() as u8, buf }
            } else {
                CompactCells::Heap(all_cells.into_boxed_slice())
            },
            bytes: if all_bytes.len() <= INLINE_BYTES {
                let mut buf = [0u8; INLINE_BYTES];
                buf.split_at_mut(all_bytes.len()).0.copy_from_slice(&all_bytes);
                CompactBytes::Inline { len: all_bytes.len() as u8, buf }
            } else {
                CompactBytes::Heap(all_bytes.into_boxed_slice())
            },
            list_spans: if all_spans.len() <= INLINE_SPANS {
                let mut buf = [(0u32, 0u32); INLINE_SPANS];
                buf.split_at_mut(all_spans.len()).0.copy_from_slice(&all_spans);
                CompactSpans::Inline { len: all_spans.len() as u8, buf }
            } else {
                CompactSpans::Heap(all_spans.into_boxed_slice())
            },
            num_cols,
            id_col,
            retry_horizons: all_horizons.map(Vec::into_boxed_slice),
            schema: Arc::clone(&first.schema),
            materialized: OnceLock::new(),
        };
        Ok(Some((compact, headers, reservation, slab_upper)))
    }

    /// Copies only `kept_rows` (indices into `headers`) into a fresh [`CompactPuts`] without
    /// materializing Arrow.
    pub(super) fn filter_rows(
        &self,
        headers: &[EventHeader],
        kept_rows: &[usize],
        header_bytes: usize,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Option<(Self, Headers, Arc<MemoryReservation>, usize)>> {
        let total_rows = kept_rows.len();
        if total_rows == 0 {
            return Ok(None);
        }
        let src_cells = self.cells.as_slice();
        let src_bytes = self.bytes.as_slice();
        let src_spans = self.list_spans.as_slice();
        let num_cols = self.num_cols;
        let has_retry_horizons = self.retry_horizons.is_some();

        let cells_for = |row| -> Result<Option<&[CompactCell]>> {
            let start = rows_step::cell_offset(row, num_cols, 0)
                .ok_or_else(|| invalid("Compact row offset overflow"))?;
            let end = rows_step::cell_offset(row, num_cols, num_cols)
                .ok_or_else(|| invalid("Compact row offset overflow"))?;
            Ok(src_cells.get(start..end))
        };
        let spans_for = |start, len| {
            let end = rows_step::selected_extent_end(start, len, src_spans.len())?;
            src_spans.get(start as usize..end)
        };
        let bytes_for = |start, len| {
            let end = rows_step::selected_extent_end(start, len, src_bytes.len())?;
            src_bytes.get(start as usize..end)
        };

        let mut total_bytes = 0usize;
        let mut total_spans = 0usize;
        for &row in kept_rows {
            if row >= headers.len() {
                return Ok(None);
            }
            let Some(row_cells) = cells_for(row)? else { return Ok(None); };
            for &cell in row_cells {
                match cell {
                    CompactCell::Bytes(_, len) => {
                        total_bytes = total_bytes.saturating_add(len as usize);
                    }
                    CompactCell::BinaryList(start, len) | CompactCell::BinarySet(start, len) => {
                        let Some(spans) = spans_for(start, len) else {
                            return Ok(None);
                        };
                        total_spans = total_spans.saturating_add(spans.len());
                        for &(_, blen) in spans {
                            total_bytes = total_bytes.saturating_add(blen as usize);
                        }
                    }
                    CompactCell::Null | CompactCell::Bool(_) | CompactCell::I64(_) | CompactCell::U64(_)
                    | CompactCell::F64(_) | CompactCell::Timestamp(_) => {}
                }
            }
        }
        let Some(total_cells) = rows_step::concat_cells(total_rows, num_cols, total_bytes, total_spans) else {
            return Ok(None);
        };
        let arenas = rows_step::compact_charge(total_bytes, total_spans, 8);
        let per_column = rows_step::compact_charge(32, total_rows, 16);
        let slab_upper = rows_step::compact_charge(arenas, num_cols, per_column).saturating_add(64);
        let Some(bound) = event_charges_bound(total_rows) else { return Ok(None); };
        let Some((peak, settled)) = rows_step::concat_reservation(slab_upper, bound, total_bytes, header_bytes) else {
            return Ok(None);
        };
        let mut reservation = budget.reserve(peak)?;
        Arc::get_mut(&mut reservation)
            .ok_or_else(|| invalid("Fresh compact batch reservation must be sole-owned"))?
            .settle_to(settled)?;

        let mut out_headers = Vec::with_capacity(total_rows);
        let mut out_cells = Vec::with_capacity(total_cells);
        let mut out_bytes = Vec::with_capacity(total_bytes);
        let mut out_spans = Vec::with_capacity(total_spans);
        let mut out_horizons = has_retry_horizons.then(|| Vec::with_capacity(total_rows));

        for &row in kept_rows {
            let Some(&header) = headers.get(row) else { return Ok(None); };
            out_headers.push(header);
            if let (Some(dst), Some(src)) = (out_horizons.as_mut(), self.retry_horizons.as_deref()) {
                dst.push(src.get(row).copied().flatten());
            }
            let Some(row_cells) = cells_for(row)? else { return Ok(None); };
            for &cell in row_cells {
                let remapped = match cell {
                    CompactCell::Bytes(start, len) => {
                        let dst_start = out_bytes.len() as u32;
                        let Some(bytes) = bytes_for(start, len) else { return Ok(None); };
                        out_bytes.extend_from_slice(bytes);
                        CompactCell::Bytes(dst_start, len)
                    }
                    CompactCell::BinaryList(start, len) | CompactCell::BinarySet(start, len) => {
                        let dst_span = out_spans.len() as u32;
                        let Some(spans) = spans_for(start, len) else { return Ok(None); };
                        for &(bstart, blen) in spans {
                            let dst_start = out_bytes.len() as u32;
                            let Some(bytes) = bytes_for(bstart, blen) else { return Ok(None); };
                            out_bytes.extend_from_slice(bytes);
                            out_spans.push((dst_start, blen));
                        }
                        if matches!(cell, CompactCell::BinarySet(..)) {
                            CompactCell::BinarySet(dst_span, len)
                        } else {
                            CompactCell::BinaryList(dst_span, len)
                        }
                    }
                    CompactCell::Null | CompactCell::Bool(_) | CompactCell::I64(_) | CompactCell::U64(_)
                    | CompactCell::F64(_) | CompactCell::Timestamp(_) => cell,
                };
                out_cells.push(remapped);
            }
        }

        let headers = if let [header] = out_headers.as_slice() {
            Headers::One([*header])
        } else {
            Headers::Many(out_headers.into_boxed_slice())
        };
        let compact = Self {
            cells: if out_cells.len() <= INLINE_CELLS {
                let mut buf = [CompactCell::Null; INLINE_CELLS];
                buf.split_at_mut(out_cells.len()).0.copy_from_slice(&out_cells);
                CompactCells::Inline { len: out_cells.len() as u8, buf }
            } else {
                CompactCells::Heap(out_cells.into_boxed_slice())
            },
            bytes: if out_bytes.len() <= INLINE_BYTES {
                let mut buf = [0u8; INLINE_BYTES];
                buf.split_at_mut(out_bytes.len()).0.copy_from_slice(&out_bytes);
                CompactBytes::Inline { len: out_bytes.len() as u8, buf }
            } else {
                CompactBytes::Heap(out_bytes.into_boxed_slice())
            },
            list_spans: if out_spans.len() <= INLINE_SPANS {
                let mut buf = [(0u32, 0u32); INLINE_SPANS];
                buf.split_at_mut(out_spans.len()).0.copy_from_slice(&out_spans);
                CompactSpans::Inline { len: out_spans.len() as u8, buf }
            } else {
                CompactSpans::Heap(out_spans.into_boxed_slice())
            },
            num_cols,
            id_col: self.id_col,
            retry_horizons: out_horizons.map(Vec::into_boxed_slice),
            schema: Arc::clone(&self.schema),
            materialized: OnceLock::new(),
        };
        Ok(Some((compact, headers, reservation, slab_upper)))
    }

    pub(super) fn schema(&self) -> &Arc<EventSchema> { &self.schema }

    pub(super) fn list_spans_empty(&self) -> bool { self.list_spans.as_slice().is_empty() }

    pub(super) fn resident_view(&self) -> Option<&EventBatch> {
        self.materialized.get().map(|batch| &batch.1)
    }

    pub(super) fn retry_horizon(&self, row: usize) -> Option<Timestamp> {
        self.retry_horizons.as_ref().and_then(|arr| arr.get(row)).copied().flatten()
    }

    pub(super) fn approx_array_memory_size(&self, rows: usize) -> usize {
        rows_step::compact_charge(self.bytes.as_slice().len(), rows, 128)
    }

    /// Exact page-limit byte charge matching [`rtdb_format::event::PageEvent::stored_bytes`]
    /// without materializing Arrow or constructing a `PageEvent`.
    pub(super) fn stored_bytes(&self, put_field_types: &[LogicalType], row: usize) -> Option<usize> {
        if put_field_types.len() != self.num_cols {
            return None;
        }
        let base = rows_step::cell_offset(row, self.num_cols, 0)?;
        let cells = self.cells.as_slice().get(base..base.checked_add(self.num_cols)?)?;
        let list_spans = self.list_spans.as_slice();
        let mut column_bytes = 0usize;
        for (cell, ty) in cells.iter().zip(put_field_types.iter()) {
            let inner = match ty { LogicalType::Maybe(inner) => inner.as_ref(), other => other };
            let col_bytes = match inner {
                LogicalType::Null => 0usize,
                LogicalType::Scalar(ScalarType::Bool) => 2,
                LogicalType::Scalar(ScalarType::I64 | ScalarType::U64 | ScalarType::F64 | ScalarType::Timestamp { .. }) => 9,
                LogicalType::Scalar(ScalarType::FixedSizeBinary(width)) => {
                    1usize.checked_add(usize::try_from(*width).ok()?)?
                }
                LogicalType::Scalar(ScalarType::Binary | ScalarType::Utf8) => {
                    let len = match *cell {
                        CompactCell::Null => 0usize,
                        CompactCell::Bytes(_, len) => len as usize,
                        _ => return None,
                    };
                    5usize.checked_add(len)?
                }
                LogicalType::List { kind: ListKind::List | ListKind::Set, element }
                    if matches!(
                        element.as_ref(),
                        LogicalType::Scalar(ScalarType::Binary)
                            | LogicalType::Maybe(_)
                            | LogicalType::Nothing
                    ) =>
                {
                    let (start, count) = match *cell {
                        CompactCell::Null => (0u32, 0u32),
                        CompactCell::BinaryList(s, c) | CompactCell::BinarySet(s, c) => (s, c),
                        _ => return None,
                    };
                    let count = count as usize;
                    let item_bytes = if count == 0 {
                        0usize
                    } else {
                        let start = start as usize;
                        let spans = list_spans.get(start..start.checked_add(count)?)?;
                        let mut item_bytes = 0usize;
                        for &(_, len) in spans {
                            item_bytes = item_bytes.checked_add(len as usize)?;
                        }
                        item_bytes
                    };
                    rows_step::binary_list_bytes(count, item_bytes)?
                }
                _ => return None,
            };
            column_bytes = column_bytes.checked_add(col_bytes)?;
        }
        rows_step::stored_row_bytes(column_bytes)
    }

    pub(super) fn put_binary_id(&self, row: usize) -> Option<&[u8]> {
        let col = self.id_col?;
        let cell = *self.cells.as_slice().get(rows_step::cell_offset(row, self.num_cols, col)?)?;
        match cell {
            CompactCell::Bytes(start, len) => self.bytes.as_slice().get(start as usize..(start + len) as usize),
            _ => None,
        }
    }

    pub(super) fn cell_at<'a>(
        &'a self,
        row: usize,
        col: usize,
        ty: &'a LogicalType,
    ) -> Option<CompactCellRef<'a>> {
        let cell = *self.cells.as_slice().get(rows_step::cell_offset(row, self.num_cols, col)?)?;
        let inner = match ty { LogicalType::Maybe(inner) => inner.as_ref(), other => other };
        let bytes = self.bytes.as_slice();
        let list_spans = self.list_spans.as_slice();
        Some(match cell {
            CompactCell::Null => CompactCellRef::Null,
            CompactCell::Bool(b) => CompactCellRef::Bool(b),
            CompactCell::I64(v) => CompactCellRef::I64(v),
            CompactCell::U64(v) => CompactCellRef::U64(v),
            CompactCell::F64(v) => CompactCellRef::F64(v),
            CompactCell::Timestamp(value) => {
                let timezone = match inner {
                    LogicalType::Scalar(ScalarType::Timestamp { timezone, .. }) => timezone.as_deref(),
                    _ => None,
                };
                CompactCellRef::Timestamp { value, timezone }
            }
            CompactCell::Bytes(start, len) => {
                let slice = bytes.get(start as usize..(start + len) as usize)?;
                match inner {
                    LogicalType::Scalar(ScalarType::Utf8) => CompactCellRef::Utf8(std::str::from_utf8(slice).ok()?),
                    LogicalType::Scalar(ScalarType::FixedSizeBinary(_)) => CompactCellRef::FixedSizeBinary(slice),
                    _ => CompactCellRef::Binary(slice),
                }
            }
            CompactCell::BinaryList(start, len) => {
                let spans = list_spans.get(start as usize..(start + len) as usize)?;
                CompactCellRef::BinaryList(CompactBinaryList { bytes, spans })
            }
            CompactCell::BinarySet(start, len) => {
                let spans = list_spans.get(start as usize..(start + len) as usize)?;
                CompactCellRef::BinarySet(CompactBinaryList { bytes, spans })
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
            CompactCellRef::U64(v) => Value::U64(v),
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

    pub(super) fn row_ref<'a>(
        &'a self,
        headers: &[EventHeader],
        put_types: &'a StructFields<LogicalType>,
        put_field_types: &'a [LogicalType],
        row: usize,
    ) -> Option<CompactRowRef<'a>> {
        let header = *headers.get(row)?;
        Some(CompactRowRef {
            compact: self,
            header,
            put_types,
            put_field_types,
            row,
            retry_horizon: self.retry_horizons.as_ref().and_then(|arr| arr.get(row)).copied().flatten(),
        })
    }

    pub(super) fn reserve_event_read(
        &self,
        columns: Option<&[String]>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<MemoryReservation>> {
        let cols = columns.map_or(self.num_cols, <[String]>::len);
        let base = size_of::<StoredEvent>().saturating_add(self.bytes.as_slice().len());
        let bytes = rows_step::compact_charge(base, cols, size_of::<String>() + size_of::<Value>() + 32);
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
            let row_refs: Vec<CompactRowRef<'_>> = headers.iter().copied().enumerate()
                .map(|(row, header)| CompactRowRef {
                    compact: self,
                    header,
                    put_types,
                    put_field_types,
                    row,
                    retry_horizon: self.retry_horizons.as_ref().and_then(|arr| arr.get(row)).copied().flatten(),
                })
                .collect();
            let horizons_slice = self.retry_horizons.as_ref().and_then(|arr| arr.get(..headers.len()));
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
            events.seed_put_types(put_types, &Arc::from(put_field_types));
            Box::new((funded, events))
        })
    }
}

pub struct CompactRowRef<'a> {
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
