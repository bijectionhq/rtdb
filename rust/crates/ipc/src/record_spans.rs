use std::{io::Write, sync::Arc};

use arrow_array::{OffsetSizeTrait, RecordBatch};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, Buffer};
use arrow_data::ArrayData;
use rtdb_arrow_ipc::writer::{EncodedData, IpcWriteOptions, write_message};
use arrow_schema::{DataType, Schema};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_storage_encoding::column_type::ColumnKind, rtdb_value::error::{Anomaly, Result}};

use rtdb_columnar::ipc::{message_frame::placed_buffer, schema_translation_bound};

use super::{STREAM_ALIGNMENT, addressable, allocation_add, allocation_mul, buffer_of, buffers::row_offsets, canonical, child_of,
    column_shape::{ColumnShape, SpanWalk, concatenable, span_walk}, retained::sole_grant, invalid,
    record_spans_step as step,
    slice_rules::{moved_offset, span_bitmap_matches}, type_children::child_fields, type_rules_step::{BodyWalk, body_walk}, zeros};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_spans_w35_step;
use record_spans_w35_step::{column_offsets, value_width};

/// One uncompressed IPC record whose value buffers still belong to the input pages.
pub struct RecordSpans {
    alignment: step::Alignment,
    rows: usize,
    nodes: Vec<rtdb_arrow_ipc::FieldNode>,
    buffers: Vec<Vec<Buffer>>,
    charge: Arc<MemoryReservation>,
    /// Pays for the columns that were copied because something lay beside their rows.
    _copies: Vec<Arc<MemoryReservation>>,
}

impl RecordSpans {
    /// Plans a single record when its spans match Arrow's uncompressed V5 encoding of its rows byte for byte.
    /// A column with anything beside its rows is copied first.
    /// Uses the same 8- or 64-byte alignment as [`Self::concat`].
    /// The caller retains the input and its allocation charges through emission.
    pub fn exact(batch: &RecordBatch, alignment: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let layout = memory.reserve(schema_translation_bound(batch.schema_ref())?)?;
        let clear = rtdb_columnar::rows_only_within(batch, memory)?;
        let (batch, copies) = clear.as_ref().map_or((batch, Vec::new()), |(clear, charges)| (clear, charges.clone()));
        if !batch.columns().iter().all(|array| exact_span_layout(&array.to_data(), 0, array.len())) {
            return Ok(None);
        }
        drop(layout);
        Self::plan(&[batch], copies, alignment, memory, true)
    }

    /// Plans one record with the same logical buffers as concatenating the input pages.
    /// The caller retains the input and its allocation charges through emission.
    pub fn concat(
        pages: &[&RecordBatch], alignment: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        let mut copies = Vec::new();
        let mut clear = Vec::with_capacity(pages.len());
        for page in pages {
            clear.push(rtdb_columnar::rows_only_within(page, memory)?.map(|(clear, charges)| {
                copies.extend(charges);
                clear
            }));
        }
        let pages = pages.iter().zip(&clear).map(|(page, clear)| clear.as_ref().unwrap_or(page)).collect::<Vec<_>>();
        Self::plan(&pages, copies, alignment, memory, false)
    }

    fn plan(pages: &[&RecordBatch], copies: Vec<Arc<MemoryReservation>>, alignment: usize, memory: &Arc<MemoryBudget>, exact: bool) -> Result<Option<Self>> {
        let Some(first) = pages.first() else { return Ok(None) };
        let alignment = step::valid_alignment(alignment).ok_or_else(|| invalid("Unsupported Arrow record span alignment"))?;
        if !shared_layout(first, pages, exact) {
            return Ok(None);
        }
        let schema_bound = schema_translation_bound(first.schema_ref())?;
        let page_bound = addressable(step::page_descriptors(pages.len(), first.num_columns()))?;
        let mut plan = Self {
            alignment,
            rows: pages.iter().try_fold(0usize, |rows, page| allocation_add(rows, page.num_rows()))?,
            nodes: Vec::new(),
            buffers: Vec::new(),
            charge: memory.reserve(allocation_add(schema_bound, page_bound)?)?,
            _copies: copies,
        };
        let whole = plan.columns(pages, first.num_columns())?;
        Ok(whole.then_some(plan))
    }

    /// Plans every column of the pages. False says that one of them cannot be lent.
    fn columns(&mut self, pages: &[&RecordBatch], count: usize) -> Result<bool> {
        for index in 0..count {
            let sources = pages.iter().map(|page| page.column(index).to_data()).collect::<Vec<_>>();
            if !self.column(&sources)? { return Ok(false); }
        }
        Ok(true)
    }

    fn column(&mut self, sources: &[ArrayData]) -> Result<bool> {
        let data_type = sources.first().ok_or_else(|| invalid("Arrow span planning has no page"))?.data_type();
        let rows = sources.iter().try_fold(0usize, |rows, source| allocation_add(rows, source.len()))?;
        let nulls = self.node(sources, data_type, rows)?;
        if matches!(data_type, DataType::Null) {
            return Ok(true);
        }
        self.validity(sources, rows, nulls);
        self.values(sources, data_type, rows)
    }

    fn values(&mut self, sources: &[ArrayData], data_type: &DataType, rows: usize) -> Result<bool> {
        let kind = ColumnKind::of(data_type).ok_or_else(|| invalid("Arrow column has a type that no column has"))?;
        match body_walk(kind) {
            BodyWalk::Bits => self.bits(sources, rows),
            BodyWalk::Offsets { wide: false, lists } => self.offset_column::<i32>(sources, rows, lists),
            BodyWalk::Offsets { wide: true, lists } => self.offset_column::<i64>(sources, rows, lists),
            BodyWalk::Nested => self.nested(sources, data_type),
            BodyWalk::Fixed => self.fixed_values(sources, data_type),
        }
    }

    fn nested(&mut self, sources: &[ArrayData], data_type: &DataType) -> Result<bool> {
        match data_type {
            DataType::Struct(fields) => self.fields(sources, fields.len()),
            DataType::FixedSizeList(_, width) => self.fixed_list(sources, *width),
            _ => Err(invalid("Arrow span planning has no walk for this type")),
        }
    }

    /// Pays for a column and appends its node. Answers how many of its rows are null.
    fn node(&mut self, sources: &[ArrayData], data_type: &DataType, rows: usize) -> Result<usize> {
        let nulls = match ColumnShape::of(data_type)?.nulls_without_bitmap(rows) {
            Some(nulls) => nulls,
            None => sources.iter().try_fold(0usize, |count, source| allocation_add(count, source.null_count()))?,
        };
        let charge = sole_grant(&mut self.charge)?;
        let bound = addressable(step::column_allocation(sources.len(), rows, data_type == &DataType::Boolean))?;
        charge.extend(bound)?;
        self.nodes.push(rtdb_arrow_ipc::FieldNode::new(
            i64::try_from(rows).map_err(invalid)?, i64::try_from(nulls).map_err(invalid)?,
        ));
        Ok(nulls)
    }

    /// Appends the validity marks of every source, or an empty buffer for a column without a null.
    fn validity(&mut self, sources: &[ArrayData], rows: usize, nulls: usize) {
        if !step::needs_validity(nulls) {
            self.buffers.push(Vec::new());
        } else {
            let mut validity = BooleanBufferBuilder::new(rows);
            for source in sources {
                match source.nulls() {
                    Some(nulls) => validity.append_buffer(nulls.inner()),
                    None => validity.append_n(source.len(), true),
                }
            }
            self.buffers.push(vec![validity.finish().into_inner()]);
        }
    }

    fn bits(&mut self, sources: &[ArrayData], rows: usize) -> Result<bool> {
        let mut bits = BooleanBufferBuilder::new(rows);
        for source in sources {
            bits.append_buffer(&BooleanBuffer::new(
                buffer_of(source, 0)?.clone(), source.offset(), source.len(),
            ));
        }
        self.buffers.push(vec![bits.finish().into_inner()]);
        Ok(true)
    }

    fn fields(&mut self, sources: &[ArrayData], count: usize) -> Result<bool> {
        for index in 0..count {
            let children = sources.iter().map(|source| child_of(source, index).cloned()).collect::<Result<Vec<_>>>()?;
            if !self.column(&children)? { return Ok(false); }
        }
        Ok(true)
    }

    fn fixed_list(&mut self, sources: &[ArrayData], width: i32) -> Result<bool> {
        let width = usize::try_from(width).map_err(invalid)?;
        let children = sources.iter().map(|source| {
            let child = child_of(source, 0)?;
            let (start, length) = addressable(step::fixed_span(source.offset(), source.len(), width))?;
            Ok(child.slice(start, length))
        }).collect::<Result<Vec<_>>>()?;
        self.column(&children)
    }

    fn fixed_values(&mut self, sources: &[ArrayData], data_type: &DataType) -> Result<bool> {
        let stated = match data_type {
            DataType::FixedSizeBinary(width) => Some(usize::try_from(*width).map_err(invalid)?),
            _ => None,
        };
        let width = value_width(stated, data_type.primitive_width())
            .ok_or_else(|| invalid("Arrow span planning has no width for this type"))?;
        let values = sources.iter().map(|source| {
            let buffer = buffer_of(source, 0)?;
            let (start, length) = addressable(step::fixed_span(source.offset(), source.len(), width))?;
            Ok(buffer.slice_with_length(start, length))
        }).collect::<Result<Vec<_>>>()?;
        self.buffers.push(values);
        Ok(true)
    }

    /// The offsets of a column, and then the child rows or the bytes that they select.
    fn offset_column<O: OffsetSizeTrait>(&mut self, sources: &[ArrayData], rows: usize, lists: bool) -> Result<bool> {
        let (shared, mut offsets) = self.lent_offsets::<O>(sources, rows)?;
        let Some(spans) = selected_spans(sources, &shared, &mut offsets)? else { return Ok(false) };
        self.buffers.push(vec![column_offsets(shared, Buffer::from_vec(offsets))]);
        let selected = sources.iter().zip(spans);
        if lists {
            let children = selected.map(|(source, (start, size))| Ok(child_of(source, 0)?.slice(start, size))).collect::<Result<Vec<_>>>()?;
            return self.column(&children);
        }
        self.buffers.push(selected.map(|(source, (start, size))| Ok(buffer_of(source, 1)?.slice_with_length(start, size))).collect::<Result<Vec<_>>>()?);
        Ok(true)
    }

    /// The offsets that a single source lends, or else a paid vector that holds the first offset alone.
    fn lent_offsets<O: OffsetSizeTrait>(&mut self, sources: &[ArrayData], rows: usize) -> Result<(Option<Buffer>, Vec<O>)> {
        let (count, bytes) = addressable(step::offset_storage(rows, size_of::<O>()))?;
        let shared = match sources {
            [source] if step::share_offsets(source.len(), source.buffer::<O>(0).first().map(|first| first.as_usize())) => Some(
                buffer_of(source, 0)?.slice_with_length(allocation_mul(source.offset(), size_of::<O>())?, bytes),
            ),
            _ => None,
        };
        let mut offsets = Vec::<O>::new();
        if shared.is_none() {
            sole_grant(&mut self.charge)?.extend(bytes)?;
            offsets.reserve_exact(count);
            offsets.push(O::usize_as(0));
        }
        Ok((shared, offsets))
    }

    pub fn metadata(&self) -> Result<(Vec<u8>, usize)> {
        let mut length = 0i64;
        let buffers = self.buffers.iter().map(|spans| {
            let bytes = spans.iter().try_fold(0usize, |bytes, span| allocation_add(bytes, span.len()))?;
            let (stated, next) = placed_buffer(length, bytes, step::width(self.alignment))
                .ok_or_else(|| invalid("Arrow body length exceeds the format"))?;
            let descriptor = rtdb_arrow_ipc::Buffer::new(length, stated);
            length = next;
            Ok(descriptor)
        }).collect::<Result<Vec<_>>>()?;
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let buffers = rtdb_arrow_ipc::create_struct_vector(&mut builder, &buffers);
        // Use Arrow's FlatBuffer construction order for byte-exact spill and receipt framing.
        let nodes = rtdb_arrow_ipc::create_struct_vector(&mut builder, &self.nodes);
        let mut batch = rtdb_arrow_ipc::RecordBatchBuilder::new(&mut builder);
        batch.add_length(i64::try_from(self.rows).map_err(invalid)?);
        batch.add_nodes(nodes);
        batch.add_buffers(buffers);
        let batch = batch.finish();
        let mut message = rtdb_arrow_ipc::MessageBuilder::new(&mut builder);
        message.add_version(rtdb_arrow_ipc::MetadataVersion::V5);
        message.add_header_type(rtdb_arrow_ipc::MessageHeader::RecordBatch);
        message.add_bodyLength(length);
        message.add_header(batch.as_union_value());
        let message = message.finish();
        builder.finish(message, None);
        Ok((builder.finished_data().to_vec(), usize::try_from(length).map_err(invalid)?))
    }

    /// Returns the aligned V5 continuation prefix and record metadata, plus the body length.
    pub fn framed_metadata(&self) -> Result<(Vec<u8>, usize)> {
        const PREFIX_BYTES: usize = 8;
        let (ipc_message, body_len) = self.metadata()?;
        let framed_len = pad(allocation_add(ipc_message.len(), PREFIX_BYTES)?, self.alignment)?;
        i32::try_from(framed_len - PREFIX_BYTES).map_err(invalid)?;
        let options = IpcWriteOptions::try_new(step::width(self.alignment), false, rtdb_arrow_ipc::MetadataVersion::V5).map_err(invalid)?;
        let mut frame = Vec::with_capacity(framed_len);
        write_message(
            &mut frame,
            EncodedData { ipc_message, arrow_data: Vec::new() },
            &options,
        ).map_err(invalid)?;
        Ok((frame, body_len))
    }

    pub fn write_body(&self, output: &mut impl Write) -> std::io::Result<()> {
        for spans in &self.buffers {
            let mut len = 0;
            for span in spans {
                output.write_all(span)?;
                len += span.len();
            }
            output.write_all(zeros(step::padding(len, self.alignment)))?;
        }
        Ok(())
    }

    /// Writes this record with canonical Arrow V5 stream framing and schema translation.
    pub fn write_stream(&self, schema: &Schema, mut sink: impl Write) -> Result<()> {
        if !step::stream_alignment(self.alignment, STREAM_ALIGNMENT) {
            return Err(invalid("Arrow stream alignment differs from its record"));
        }
        let schema_bytes = canonical::schema_message(schema)?;
        canonical::frame(&mut sink, &schema_bytes, true).map_err(invalid)?;
        let (ipc_message, _) = self.metadata()?;
        canonical::frame(&mut sink, &ipc_message, true).map_err(invalid)?;
        self.write_body(&mut sink).map_err(invalid)?;
        sink.write_all(&canonical::EOS_MARKER).map_err(invalid)?;
        sink.flush().map_err(invalid)?;
        Ok(())
    }
}

/// The first value or child row that the offsets of each source select, and how many. Moves the offsets behind those of the
/// sources before it unless they are lent. `None` says that an offset does not fit in the width of the column.
fn selected_spans<O: OffsetSizeTrait>(
    sources: &[ArrayData], shared: &Option<Buffer>, offsets: &mut Vec<O>,
) -> Result<Option<Vec<(usize, usize)>>> {
    let mut length = 0;
    let mut spans = Vec::with_capacity(sources.len());
    for source in sources {
        let (source_offsets, start, end) = row_offsets::<O>(source)?;
        if shared.is_none() && !push_moved(source_offsets, start, length, offsets)? { return Ok(None); }
        let size = moved_offset(end, start, 0).ok_or_else(falls)?;
        length = allocation_add(length, size)?;
        spans.push((start, size));
    }
    Ok(Some(spans))
}

/// Appends the ends of a source's rows, moved from `start` to `length`. False says that one does not fit in the width.
fn push_moved<O: OffsetSizeTrait>(source_offsets: &[O], start: usize, length: usize, offsets: &mut Vec<O>) -> Result<bool> {
    for offset in source_offsets.iter().skip(1) {
        let rebased = moved_offset(offset.as_usize(), start, length).ok_or_else(falls)?;
        let Some(rebased) = O::from_usize(rebased) else { return Ok(false) };
        offsets.push(rebased);
    }
    Ok(true)
}

fn falls() -> Anomaly { invalid("Arrow offsets fall or exceed their width") }

/// A single exact record has already checked its fields, including maps which cannot be concatenated.
fn shared_layout(first: &RecordBatch, pages: &[&RecordBatch], exact: bool) -> bool {
    pages.iter().all(|page| page.schema_ref() == first.schema_ref())
        && (exact || first.schema_ref().fields().iter().all(|field| supported(field.data_type())))
}

/// Whether the validity marks of the rows lie in their bitmap as they would be written.
fn exact_validity(data: &ArrayData, start: usize, len: usize) -> bool {
    let Some(nulls) = data.nulls().filter(|nulls| step::inspect_tail(nulls.null_count(), len)) else { return true; };
    let bits = nulls.inner();
    let Some(offset) = step::tail_index(bits.offset(), start) else { return false; };
    let mismatch = (!span_bitmap_matches(bits.inner(), offset, len))
        .then(|| bits.inner().count_set_bits_offset(offset, len));
    step::exact_tail(mismatch, len)
}

fn exact_span_layout(data: &ArrayData, start: usize, len: usize) -> bool {
    if !exact_validity(data, start, len) { return false; }
    let Some(offset) = step::tail_index(data.offset(), start) else { return false; };
    let Some(kind) = ColumnKind::of(data.data_type()) else { return false; };
    let walk = span_walk(kind, data.data_type().primitive_width().is_some());
    exact_span_values(data, start, len, offset, walk)
}

fn exact_span_values(data: &ArrayData, start: usize, len: usize, offset: usize, walk: SpanWalk) -> bool {
    match walk {
        SpanWalk::Direct => true,
        SpanWalk::Bitmap => exact_bits(data, offset, len),
        SpanWalk::Fields => data.child_data().iter().all(|child| exact_span_layout(child, start, len)),
        SpanWalk::List32 | SpanWalk::Map32 | SpanWalk::List64 | SpanWalk::Fixed(_) | SpanWalk::Unsupported =>
            exact_child_span(data, child_span(data, start, len, offset, walk)),
    }
}

/// The rows of its only child that a list or a fixed list selects, or `None` where its offsets do not state them and for
/// a layout without such rows.
fn child_span(data: &ArrayData, start: usize, len: usize, offset: usize, walk: SpanWalk) -> Option<(usize, usize)> {
    match walk {
        SpanWalk::List32 | SpanWalk::Map32 => list_span::<i32>(data, start, len),
        SpanWalk::List64 => list_span::<i64>(data, start, len),
        SpanWalk::Fixed(width) => step::fixed_span(offset, len, width as usize),
        SpanWalk::Direct | SpanWalk::Bitmap | SpanWalk::Fields | SpanWalk::Unsupported => None,
    }
}

fn exact_bits(data: &ArrayData, offset: usize, len: usize) -> bool {
    data.buffers().first().is_some_and(|bits| span_bitmap_matches(bits, offset, len))
}

fn list_span<O: OffsetSizeTrait>(data: &ArrayData, start: usize, len: usize) -> Option<(usize, usize)> {
    let offsets = data.buffer::<O>(0);
    let tail = step::tail_index(start, len).and_then(|index| offsets.get(index))?;
    let first = offsets.get(start)?.as_usize();
    moved_offset(tail.as_usize(), first, 0).map(|rows| (first, rows))
}

fn exact_child_span(data: &ArrayData, span: Option<(usize, usize)>) -> bool {
    let (Some(child), Some((first, rows))) = (data.child_data().first(), span) else { return false; };
    exact_span_layout(child, first, rows)
}

fn supported(data_type: &DataType) -> bool {
    let Some(kind) = ColumnKind::of(data_type) else { return false; };
    concatenable(span_walk(kind, data_type.primitive_width().is_some()))
        && child_fields(data_type).all(|field| supported(field.data_type()))
}

fn pad(bytes: usize, alignment: step::Alignment) -> Result<usize> {
    step::padded(bytes, alignment).ok_or_else(|| invalid("Arrow IPC span length overflow"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, BooleanArray, Int32Array, ListArray, StringArray, types::Int32Type};
    use rtdb_arrow_ipc::{MetadataVersion, writer::{CompressionContext, DictionaryTracker, IpcDataGenerator}};

    #[test]
    fn a_span_and_its_padding_end_on_the_requested_boundary() {
        for width in [8, 64] {
            let alignment = step::valid_alignment(width).unwrap();
            let last = usize::MAX - (width - 1);
            for bytes in [0, 1, 7, 8, 63, 64, 65, last - 1, last, last + 1, usize::MAX] {
                assert_eq!(pad(bytes, alignment).ok(), bytes.checked_next_multiple_of(width));
                assert!(step::padding(bytes, alignment) < width);
            }
            assert_eq!(step::padded(last, alignment), Some(last));
            assert_eq!(step::padded(last + 1, alignment), None);
            let bitmap = step::value_scratch(true, usize::MAX);
            assert_eq!(step::padded(bitmap, alignment), Some(bitmap));
        }
        assert!(step::valid_alignment(16).is_none());
        assert_eq!(step::tail_index(usize::MAX, 1), None);
        assert!(!step::share_offsets(1, None));
        assert!(!step::share_offsets(0, Some(0)));
        assert!(!step::share_offsets(2, Some(1)));
        assert!(step::share_offsets(2, Some(0)));
    }

    #[test]
    fn span_planning_requires_matching_schemas_and_a_real_child_interval() {
        let left = RecordBatch::try_from_iter([("v", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]).unwrap();
        let right = RecordBatch::try_from_iter([("w", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        assert!(RecordSpans::concat(&[&left, &right], 8, &memory).unwrap().is_none());
        assert!(!exact_child_span(&left.column(0).to_data(), Some((0, 1))));
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1)])]);
        let data = arrow_array::Array::to_data(&lists);
        assert!(!exact_child_span(&data, None));
        assert!(exact_child_span(&data, Some((0, 1))));
    }

    #[test]
    fn one_missing_row_forces_validity_even_between_two_full_slices() {
        let left = RecordBatch::try_from_iter([("v", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]).unwrap();
        let missing = RecordBatch::try_from_iter([("v", Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef)]).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let full = RecordSpans::concat(&[&left, &left], 8, &memory).unwrap().unwrap();
        assert!(full.buffers[0].is_empty());
        let schema = missing.schema();
        let present = RecordBatch::try_new(schema, left.columns().to_vec()).unwrap();
        let spans = RecordSpans::concat(&[&present, &missing, &present], 8, &memory).unwrap().unwrap();
        assert_eq!(spans.buffers[0][0].as_slice()[0] & 0b111, 0b101);
        assert!(step::inspect_tail(1, 1));
        assert!(!step::inspect_tail(1, 0));
        assert!(!step::all_valid(2, 3));
        assert!(step::all_valid(2, 2));
        assert!(step::exact_tail(None, 3));
        assert!(step::exact_tail(Some(3), 3));
        assert!(!step::exact_tail(Some(2), 3));
        assert!(!step::exact_tail(Some(4), 3));
    }

    #[test]
    fn span_charges_cover_partial_bitmaps_terminal_offsets_and_empty_schemas() {
        assert_eq!(step::page_descriptors(3, 0), Some(1536));
        assert_eq!(step::page_descriptors(3, 2), Some(3072));
        assert_eq!(step::page_descriptors(usize::MAX / 512 + 1, 0), None);
        assert_eq!(step::column_allocation(2, 9, false), Some(5122));
        assert_eq!(step::column_allocation(2, 9, true), Some(5124));
        assert_eq!(step::column_allocation(usize::MAX, 0, true), None);
        for width in [4, 8] {
            let count = usize::MAX / width;
            assert_eq!(step::offset_storage(0, width), Some((1, width)));
            assert_eq!(step::offset_storage(count - 1, width), Some((count, count * width)));
            assert_eq!(step::offset_storage(count, width), None);
            assert_eq!(step::offset_storage(usize::MAX, width), None);
            assert_eq!(step::fixed_span(2, 3, width), Some((2 * width, 3 * width)));
            assert_eq!(step::fixed_span(count + 1, 1, width), None);
            assert_eq!(step::fixed_span(0, count + 1, width), None);
        }
    }

    #[test]
    fn exact_spans_borrow_zero_based_nested_offsets_and_rebase_other_slices() {
        use arrow_array::Array;
        use arrow_buffer::OffsetBuffer;
        use arrow_schema::Field;

        let item = Arc::new(Field::new("item", DataType::Utf8, true)
            .with_metadata([("unit", "name")]));
        let list = Arc::new(ListArray::new(item, OffsetBuffer::new(vec![0, 1, 2, 3].into()),
            Arc::new(StringArray::from(vec![Some("first"), Some("last"), None])), None));
        let data = list.to_data();
        let offsets = [data.buffers()[0].as_ptr(), data.child_data()[0].buffers()[0].as_ptr()];
        let page = RecordBatch::try_from_iter([("items", list as ArrayRef)]).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap();

        for (start, len) in [(0, 3), (0, 2), (1, 2), (2, 0)] {
            let page = page.slice(start, len);
            let spans = RecordSpans::exact(&page, 64, &memory).unwrap().unwrap();
            for (buffer, offset) in [1, 3].into_iter().zip(offsets) {
                assert_eq!(spans.buffers[buffer][0].as_ptr() == offset, start == 0 && len != 0);
            }
            let (_, ordinary) = IpcDataGenerator::default().encode(
                &page, &mut DictionaryTracker::new(false), &options, &mut CompressionContext::default(),
            ).unwrap();
            let (metadata, _) = spans.metadata().unwrap();
            let mut body = Vec::new();
            spans.write_body(&mut body).unwrap();
            assert_eq!(metadata, ordinary.ipc_message);
            assert_eq!(body, ordinary.arrow_data);
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn exact_spans_keep_only_the_selected_map_entries_in_ordinary_ipc() {
        use arrow_array::{Array, builder::{BinaryBuilder, MapBuilder, StringBuilder}};

        let mut map = MapBuilder::new(None, StringBuilder::new(), BinaryBuilder::new());
        for (key, value) in [("before", b"skip".as_slice()), ("selected", b"keep"), ("after", b"skip")] {
            map.keys().append_value(key);
            map.values().append_value(value);
            map.append(true).unwrap();
        }
        let map = map.finish();
        let data = map.to_data();
        assert!(!supported(data.data_type()));
        let nested = DataType::Struct(vec![Arc::new(arrow_schema::Field::new("map", data.data_type().clone(), true))].into());
        assert!(!supported(&nested));
        let selected_values = data.child_data()[0].child_data()[1].buffers()[1].slice(4);
        let page = RecordBatch::try_from_iter([("entries", Arc::new(map) as ArrayRef)]).unwrap().slice(1, 1);
        let memory = MemoryBudget::new(1 << 20);
        let spans = RecordSpans::exact(&page, 64, &memory).unwrap().unwrap();
        assert!(spans.buffers.iter().flatten().any(|buffer| buffer.as_ptr() == selected_values.as_ptr() && buffer.len() == 4));

        let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap();
        let (_, ordinary) = IpcDataGenerator::default().encode(
            &page, &mut DictionaryTracker::new(false), &options, &mut CompressionContext::default(),
        ).unwrap();
        let (metadata, _) = spans.metadata().unwrap();
        let mut body = Vec::new();
        spans.write_body(&mut body).unwrap();
        assert_eq!(metadata, ordinary.ipc_message);
        assert_eq!(body, ordinary.arrow_data);
    }

    #[test]
    fn spans_match_one_concatenated_record_and_its_canonical_stream() {
        let batch = RecordBatch::try_from_iter([
            ("number", Arc::new(Int32Array::from(vec![Some(1), None, Some(3), Some(4)])) as ArrayRef),
            ("flag", Arc::new(BooleanArray::from(vec![None, Some(true), Some(false), Some(true)])) as ArrayRef),
            ("name", Arc::new(StringArray::from(vec![Some("skip"), None, Some("longer"), Some("z")])) as ArrayRef),
            ("codes", Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
                Some(vec![Some(4)]), None, Some(vec![Some(8), None]), Some(vec![]),
            ])) as ArrayRef),
        ]).unwrap();
        let empty = batch.slice(0, 0);
        let left = batch.slice(1, 1);
        let right = batch.slice(2, 2);
        let pages = [&empty, &left, &right];
        let memory = MemoryBudget::new(1 << 20);
        let combined = rtdb_columnar::kernel::concat_from_batches(batch.schema_ref(), &pages, &memory)
            .unwrap()
            .as_record_batch()
            .clone();
        for alignment in [8, 64] {
            let spans = RecordSpans::concat(&pages, alignment, &memory).unwrap().unwrap();
            let options = IpcWriteOptions::try_new(alignment, false, rtdb_arrow_ipc::MetadataVersion::V5).unwrap();
            let (_, expected) = IpcDataGenerator::default().encode(
                &combined, &mut DictionaryTracker::new(false), &options,
                &mut CompressionContext::default(),
            ).unwrap();
            let (metadata, size) = spans.metadata().unwrap();
            assert_eq!(metadata, expected.ipc_message);
            assert_eq!(size, expected.arrow_data.len());

            let mut framed = Vec::new();
            let (header_len, body_len) = write_message(&mut framed, expected, &options).unwrap();
            let (mut header, size) = spans.framed_metadata().unwrap();
            assert_eq!(header, framed[..header_len]);
            assert_eq!(size, body_len);
            spans.write_body(&mut header).unwrap();
            assert_eq!(header, framed);
        }

        let spans = RecordSpans::concat(&pages, STREAM_ALIGNMENT, &memory).unwrap().unwrap();
        let mut stream = Vec::new();
        spans.write_stream(batch.schema_ref(), &mut stream).unwrap();
        let expected = super::super::write_stream_to(batch.schema_ref(), [&combined], Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        assert_eq!(stream, expected);
    }
}
