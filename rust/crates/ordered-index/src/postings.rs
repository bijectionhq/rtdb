use std::{cmp::Ordering, collections::HashMap, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray, UInt8Array, UInt64Array, UnionArray,
};
use arrow_buffer::Buffer;
use arrow_ipc::{
    MetadataVersion, root_as_message,
    writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions},
};
use arrow_schema::{DataType, Field, Schema, UnionFields, UnionMode};
#[cfg(test)]
use bytes::Bytes;
use rtdb_budget::credit::Credit;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    FundedAllocation, FundedBatch, FundedBinaryBuilder, FundedBooleanBuilder, FundedBufferBuilder,
    FundedColumn, FundedColumnBuilder, FundedDecimal128Builder, FundedFixedSizeBinaryBuilder,
    FundedInt64Builder, FundedNullBuilder, FundedStringBuilder, FundedUInt8Builder,
    FundedUInt64Builder,
};
use rtdb_format::ipc::RecordSpans;
use rtdb_value::{error::Result, id::Iid};

use super::{
    format_error,
    key::{Atom, AtomRef, Bucket, arrow},
    tree::AddressRef,
};

const INTEGER_PRECISION: u8 = 20;
const ALIGNMENT: usize = 16;

// Bit positions in the leaf layout and type IDs in mixed Arrow columns.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Bool = 0,
    Integer = 1,
    Text = 2,
    Binary = 3,
    Uuid = 4,
    Day = 5,
    Unordered = 6,
    Null = 7,
    InstantMicros = 8,
    FloatOrder = 9,
    Decimal128 = 10,
}

const KINDS: [Kind; 11] = [
    Kind::Bool,
    Kind::Integer,
    Kind::Text,
    Kind::Binary,
    Kind::Uuid,
    Kind::Day,
    Kind::Unordered,
    Kind::Null,
    Kind::InstantMicros,
    Kind::FloatOrder,
    Kind::Decimal128,
];
const VALID_LAYOUT_BITS: u16 = (1 << KINDS.len()) - 1;

impl Kind {
    fn of(value: AtomRef<'_>) -> Self {
        match value {
            AtomRef::Bool(_) => Self::Bool,
            AtomRef::Integer(_) => Self::Integer,
            AtomRef::Text(_) => Self::Text,
            AtomRef::Binary(_) => Self::Binary,
            AtomRef::Uuid(_) => Self::Uuid,
            AtomRef::Day(_) => Self::Day,
            AtomRef::InstantMicros(_) => Self::InstantMicros,
            AtomRef::FloatOrder(_) => Self::FloatOrder,
            AtomRef::Decimal128(..) => Self::Decimal128,
            AtomRef::Unordered => Self::Unordered,
            AtomRef::Null => Self::Null,
        }
    }

    fn bit(self) -> u16 {
        1 << self as u8
    }

    fn data_type(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Integer => DataType::Decimal128(INTEGER_PRECISION, 0),
            Self::Text => DataType::Utf8,
            Self::Binary => DataType::Binary,
            Self::Uuid => DataType::FixedSizeBinary(16),
            Self::Decimal128 => DataType::FixedSizeBinary(18),
            Self::Day | Self::InstantMicros => DataType::Int64,
            Self::FloatOrder => DataType::UInt64,
            Self::Unordered | Self::Null => DataType::Null,
        }
    }

    fn buffer_count(self) -> usize {
        match self {
            Self::Text | Self::Binary => 3,
            Self::Unordered | Self::Null => 0,
            _ => 2,
        }
    }

    fn build<'a>(
        self,
        cells: impl ExactSizeIterator<Item = AtomRef<'a>>,
        bytes: usize,
        credit: &Credit,
    ) -> Result<FundedColumn> {
        let len = cells.len();
        match self {
            Self::Bool => {
                let mut builder = FundedBooleanBuilder::with_capacity(credit, len)?;
                for cell in cells {
                    match cell {
                        AtomRef::Bool(value) => builder.append_value(value)?,
                        _ => builder.append_null()?,
                    }
                }
                builder.finish()
            }
            Self::Day => {
                let mut builder = FundedInt64Builder::with_capacity(credit, len)?;
                for cell in cells {
                    match cell {
                        AtomRef::Day(value) => builder.append_value(value)?,
                        _ => builder.append_null()?,
                    }
                }
                builder.finish()
            }
            Self::InstantMicros => {
                let mut builder = FundedInt64Builder::with_capacity(credit, len)?;
                for cell in cells {
                    match cell {
                        AtomRef::InstantMicros(value) => builder.append_value(value)?,
                        _ => builder.append_null()?,
                    }
                }
                builder.finish()
            }
            Self::FloatOrder => {
                let mut builder = FundedUInt64Builder::with_capacity(credit, len)?;
                for cell in cells {
                    match cell {
                        AtomRef::FloatOrder(value) => builder.append_value(value)?,
                        _ => builder.append_null()?,
                    }
                }
                builder.finish()
            }
            Self::Integer => {
                let mut builder = FundedDecimal128Builder::with_capacity(credit, len)?
                    .with_data_type(DataType::Decimal128(INTEGER_PRECISION, 0));
                for cell in cells {
                    match cell {
                        AtomRef::Integer(value) => builder.append_value(value)?,
                        _ => builder.append_null()?,
                    }
                }
                builder.finish()
            }
            Self::Decimal128 => {
                let mut builder = FundedFixedSizeBinaryBuilder::with_capacity(credit, len, 18)?;
                for cell in cells {
                    if let AtomRef::Decimal128(precision, scale, coefficient) = cell {
                        let mut encoded = [0u8; 18];
                        encoded[0] = precision;
                        encoded[1] = scale as u8;
                        encoded[2..].copy_from_slice(&coefficient.to_be_bytes());
                        builder.append_value(&encoded)?;
                    } else {
                        builder.append_null()?;
                    }
                }
                builder.finish()
            }
            Self::Text => {
                let mut builder = FundedStringBuilder::with_capacity(credit, len, bytes)?;
                for cell in cells {
                    match cell {
                        AtomRef::Text(value) => builder.append_value(value)?,
                        _ => builder.append_null()?,
                    }
                }
                builder.finish()
            }
            Self::Binary => {
                let mut builder = FundedBinaryBuilder::with_capacity(credit, len, bytes)?;
                for cell in cells {
                    match cell {
                        AtomRef::Binary(value) => builder.append_value(value)?,
                        _ => builder.append_null()?,
                    }
                }
                builder.finish()
            }
            Self::Uuid => {
                let mut builder = FundedFixedSizeBinaryBuilder::with_capacity(credit, len, 16)?;
                for cell in cells {
                    match cell {
                        AtomRef::Uuid(value) => builder.append_value(&value)?,
                        _ => builder.append_null()?,
                    }
                }
                builder.finish()
            }
            Self::Unordered | Self::Null => {
                let mut builder = FundedNullBuilder::new();
                builder.append_nulls(len)?;
                builder.finish()
            }
        }
    }

    fn cell(self, array: &dyn Array, row: usize) -> AtomRef<'_> {
        macro_rules! cell {
            ($array:ty, $variant:ident) => {
                AtomRef::$variant(
                    arrow::<$array>(array)
                        .expect("validated posting column")
                        .value(row),
                )
            };
        }
        if array.is_null(row) {
            return AtomRef::Null;
        }
        match self {
            Self::Bool => cell!(BooleanArray, Bool),
            Self::Integer => cell!(Decimal128Array, Integer),
            Self::Decimal128 => {
                let bytes = arrow::<FixedSizeBinaryArray>(array).expect("validated decimal posting").value(row);
                AtomRef::Decimal128(bytes[0], bytes[1] as i8,
                    i128::from_be_bytes(bytes[2..].try_into().expect("validated decimal coefficient")))
            },
            Self::Text => cell!(StringArray, Text),
            Self::Binary => cell!(BinaryArray, Binary),
            Self::Uuid => AtomRef::Uuid(fixed(array, row)),
            Self::Day => cell!(Int64Array, Day),
            Self::InstantMicros => cell!(Int64Array, InstantMicros),
            Self::FloatOrder => cell!(UInt64Array, FloatOrder),
            Self::Unordered => AtomRef::Unordered,
            Self::Null => AtomRef::Null,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Layout(u16);

impl Layout {
    fn kinds(self) -> impl Iterator<Item = Kind> {
        KINDS
            .into_iter()
            .filter(move |kind| self.0 & kind.bit() != 0)
    }

    fn plain(self) -> Option<Kind> {
        let non_null = self.0 & !Kind::Null.bit();
        if non_null == 0 {
            return Some(Kind::Null);
        }
        if non_null == Kind::Unordered.bit() && self.0 != non_null {
            return None;
        }
        (non_null.count_ones() == 1).then(|| KINDS[non_null.trailing_zeros() as usize])
    }

    fn field(self, slot: usize) -> Result<Field> {
        let name = slot.to_string();
        if let Some(kind) = self.plain() {
            return Ok(Field::new(
                name,
                kind.data_type(),
                self.0 & Kind::Null.bit() != 0,
            ));
        }
        let union = UnionFields::try_new(
            self.kinds().map(|kind| kind as i8),
            self.kinds().map(|kind| {
                Field::new(
                    (kind as u8).to_string(),
                    kind.data_type(),
                    kind == Kind::Null,
                )
            }),
        )
        .map_err(format_error)?;
        Ok(Field::new(
            name,
            DataType::Union(union, UnionMode::Dense),
            false,
        ))
    }

    fn build<'a>(
        slot: usize,
        cells: impl ExactSizeIterator<Item = AtomRef<'a>> + Clone,
        credit: &Credit,
    ) -> Result<(Self, FundedColumn)> {
        let mut counts = [0usize; KINDS.len()];
        let mut payloads = [0usize; KINDS.len()];
        let mut mask = 0;
        let mut bytes = 0usize;
        for cell in cells.clone() {
            let kind = Kind::of(cell);
            mask |= kind.bit();
            counts[kind as usize] += 1;
            let payload = cell.retained_bytes();
            payloads[kind as usize] = payloads[kind as usize].saturating_add(payload);
            bytes = bytes.saturating_add(payload);
        }
        if bytes > i32::MAX as usize {
            return Err(invalid());
        }
        let layout = Self(mask);
        if let Some(kind) = layout.plain() {
            return Ok((layout, kind.build(cells, bytes, credit)?));
        }

        let field = layout.field(slot)?;
        let DataType::Union(fields, UnionMode::Dense) = field.data_type() else {
            return Err(invalid());
        };
        let children = layout
            .kinds()
            .map(|kind| {
                let leg = kind as usize;
                kind.build(
                    LegCells {
                        cells: cells.clone(),
                        kind,
                        remaining: counts[leg],
                    },
                    payloads[leg],
                    credit,
                )
            })
            .collect::<Result<Vec<_>>>()?;

        let mut positions = [0usize; KINDS.len()];
        let mut ids = FundedBufferBuilder::<i8>::with_capacity(credit, cells.len())?;
        let mut offsets = FundedBufferBuilder::<i32>::with_capacity(credit, cells.len())?;
        for cell in cells {
            let kind = Kind::of(cell) as usize;
            ids.append(kind as i8)?;
            offsets.append(i32::try_from(positions[kind]).map_err(format_error)?)?;
            positions[kind] += 1;
        }
        let union = FundedColumn::from_union(
            fields.clone(),
            ids.finish_scalar(),
            Some(offsets.finish_scalar()),
            children,
        )?;
        Ok((layout, union))
    }

    fn interleave(
        sources: &[(Self, &FundedColumn)],
        indices: &[(usize, usize)],
        slot: usize,
        share_slices: bool,
        budget: &Arc<MemoryBudget>,
    ) -> Result<(Self, FundedColumn)> {
        let first = sources[0].0;
        if let Some(kind) = first.plain()
            && first.0 == kind.bit()
            && sources.iter().all(|(layout, _)| *layout == first)
        {
            let values = sources.iter().map(|&(_, col)| col).collect::<Vec<_>>();
            return Ok((first, select_column(&values, indices, share_slices, budget)?));
        }

        let unions = sources
            .iter()
            .map(|(layout, col)| {
                if layout.plain().is_some() {
                    Ok(None)
                } else {
                    arrow::<UnionArray>(col.array().as_ref()).map(Some)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let chosen = indices
            .iter()
            .map(|&(source, row)| {
                let (kind, array, row) = if let Some(union) = unions[source] {
                    let tag = union.type_id(row);
                    (
                        KINDS[tag as usize],
                        union.child(tag).as_ref(),
                        union.value_offset(row),
                    )
                } else {
                    let (layout, col) = sources[source];
                    (layout.plain().expect("plain source"), col.array().as_ref(), row)
                };
                let kind = if array.is_null(row) { Kind::Null } else { kind };
                (kind, source, row)
            })
            .collect::<Vec<_>>();
        let layout = Self(
            chosen
                .iter()
                .fold(0, |mask, (kind, _, _)| mask | kind.bit()),
        );

        let leg = |kind: Kind| -> Result<(Vec<FundedColumn>, Vec<usize>)> {
            let mut cols = Vec::new();
            let mut remap = vec![0; sources.len()];
            for (source, &(layout, col)) in sources.iter().enumerate() {
                if layout.0 & kind.bit() == 0 {
                    continue;
                }
                remap[source] = cols.len();
                let child = if unions[source].is_some() {
                    col.union_child(kind as i8)?
                } else {
                    col.clone()
                };
                cols.push(child);
            }
            Ok((cols, remap))
        };

        let credit = Credit::with_chunk(budget, 0);
        if let Some(kind) = layout.plain() {
            if matches!(kind, Kind::Null | Kind::Unordered) {
                let mut builder = FundedNullBuilder::new();
                builder.append_nulls(chosen.len())?;
                return Ok((layout, builder.finish()?));
            }
            let (mut cols, remap) = leg(kind)?;
            let nullable = layout.0 & Kind::Null.bit() != 0;
            let null_source = cols.len();
            if nullable {
                cols.push(kind.build(std::iter::once(AtomRef::Null), 0, &credit)?);
            }
            let rows = chosen
                .iter()
                .map(|&(kind, source, row)| {
                    if kind == Kind::Null {
                        (null_source, 0)
                    } else {
                        (remap[source], row)
                    }
                })
                .collect::<Vec<_>>();
            let col_refs = cols.iter().collect::<Vec<_>>();
            return Ok((
                layout,
                select_column(&col_refs, &rows, share_slices && !nullable, budget)?,
            ));
        }

        let field = layout.field(slot)?;
        let DataType::Union(fields, UnionMode::Dense) = field.data_type() else {
            return Err(invalid());
        };
        let mut selected: [Vec<_>; KINDS.len()] = std::array::from_fn(|_| Vec::new());
        let mut tags = FundedBufferBuilder::<i8>::with_capacity(&credit, chosen.len())?;
        let mut offsets = FundedBufferBuilder::<i32>::with_capacity(&credit, chosen.len())?;
        for (kind, source, row) in chosen {
            let rows = &mut selected[kind as usize];
            tags.append(kind as i8)?;
            offsets.append(i32::try_from(rows.len()).map_err(format_error)?)?;
            rows.push((source, row));
        }
        let mut payload = 0usize;
        let children = layout
            .kinds()
            .map(|kind| {
                let rows = &mut selected[kind as usize];
                if matches!(kind, Kind::Null | Kind::Unordered) {
                    let mut builder = FundedNullBuilder::new();
                    builder.append_nulls(rows.len())?;
                    return builder.finish();
                }
                let (cols, remap) = leg(kind)?;
                for (source, _) in rows.iter_mut() {
                    *source = remap[*source];
                }
                let col_refs = cols.iter().collect::<Vec<_>>();
                let child = select_column(&col_refs, rows, share_slices, budget)?;
                payload = payload.saturating_add(match kind {
                    Kind::Text => byte_span(arrow::<StringArray>(child.array().as_ref())?.value_offsets()),
                    Kind::Binary => {
                        byte_span(arrow::<BinaryArray>(child.array().as_ref())?.value_offsets())
                    }
                    _ => 0,
                });
                if payload > i32::MAX as usize {
                    return Err(invalid());
                }
                Ok(child)
            })
            .collect::<Result<Vec<_>>>()?;
        let union = FundedColumn::from_union(
            fields.clone(),
            tags.finish_scalar(),
            Some(offsets.finish_scalar()),
            children,
        )?;
        Ok((layout, union))
    }

    fn cell(self, array: &dyn Array, row: usize) -> AtomRef<'_> {
        if let Some(kind) = self.plain() {
            return kind.cell(array, row);
        }
        let union = arrow::<UnionArray>(array).expect("validated posting union");
        let tag = union.type_id(row);
        KINDS[tag as usize].cell(union.child(tag).as_ref(), union.value_offset(row))
    }
}

struct LegCells<I> {
    cells: I,
    kind: Kind,
    remaining: usize,
}

impl<'a, I: Iterator<Item = AtomRef<'a>>> Iterator for LegCells<I> {
    type Item = AtomRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let kind = self.kind;
        let cell = self.cells.find(|&cell| Kind::of(cell) == kind);
        self.remaining -= 1;
        cell
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<'a, I: Iterator<Item = AtomRef<'a>>> ExactSizeIterator for LegCells<I> {}

fn interleave_column(
    columns: &[&FundedColumn],
    indices: &[(usize, usize)],
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    rtdb_columnar::kernel::interleave(columns, indices, budget).map_err(|error| {
        if error.code == "rtdb/memory-budget-exceeded" {
            error
        } else if error.message.as_deref().is_some_and(|msg| msg.contains("overflow")) {
            invalid()
        } else {
            format_error(error)
        }
    })
}

fn byte_span(offsets: &[i32]) -> usize {
    (offsets[offsets.len() - 1] - offsets[0]) as usize
}

fn select_column(
    columns: &[&FundedColumn],
    indices: &[(usize, usize)],
    share_slices: bool,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    if share_slices
        && let Some(&(source, start)) = indices.first()
        && indices
            .iter()
            .enumerate()
            .all(|(offset, &index)| index == (source, start + offset))
        && is_compact_slice(columns[source].array().as_ref(), start, indices.len())?
    {
        return columns[source].slice(start, indices.len());
    }
    interleave_column(columns, indices, budget)
}

fn is_compact_slice(array: &dyn Array, start: usize, len: usize) -> Result<bool> {
    let data = array.to_data();
    // Callers have already established index-owned backing. Arrow may report only a custom view's extent.
    if data.buffers().iter().any(|buffer| buffer.capacity() == 0)
        || data.nulls().is_some_and(|nulls| nulls.buffer().capacity() == 0)
    {
        return Ok(false);
    }
    let slice = array.slice(start, len);
    // IPC can carry the rest of a byte through a byte-aligned bitmap slice.
    let compact_bytes = match slice.data_type() {
        DataType::Boolean => {
            let values = arrow::<BooleanArray>(slice.as_ref())?.values();
            (values.offset().is_multiple_of(8) && values.len().is_multiple_of(8))
                .then_some(values.len() / 8)
        }
        DataType::Utf8 => {
            let offsets = arrow::<StringArray>(slice.as_ref())?.value_offsets();
            Some(size_of_val(offsets).saturating_add(byte_span(offsets)))
        }
        DataType::Binary => {
            let offsets = arrow::<BinaryArray>(slice.as_ref())?.value_offsets();
            Some(size_of_val(offsets).saturating_add(byte_span(offsets)))
        }
        DataType::FixedSizeBinary(width) => Some(len.saturating_mul(*width as usize)),
        data_type => data_type
            .primitive_width()
            .map(|width| len.saturating_mul(width)),
    };
    // Allow for Arrow buffer rounding when comparing reported capacity with selected bytes.
    Ok(slice.null_count() == 0
        && compact_bytes.is_some_and(|bytes| {
            slice.get_buffer_memory_size() <= bytes.saturating_mul(2).saturating_add(64)
        }))
}

pub(super) struct Postings(KeyBatch);

impl std::fmt::Debug for Postings {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, formatter)
    }
}

impl Postings {
    pub fn build(
        keys: &[(Bucket, Tuple<'_>, AddressRef<'_>)],
        budget: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let credit = Credit::with_chunk(budget, 0);
        let mut levels = FundedUInt8Builder::with_capacity(&credit, keys.len())?;
        let mut starts = FundedUInt64Builder::with_capacity(&credit, keys.len())?;
        let mut iids = FundedFixedSizeBinaryBuilder::with_capacity(&credit, keys.len(), 16)?;
        let bytes = keys.iter().try_fold(0usize, |sum, (_, _, address)| {
            sum.checked_add(address.key.len()).ok_or_else(invalid)
        })?;
        i32::try_from(bytes).map_err(format_error)?;
        let mut identities = FundedBinaryBuilder::with_capacity(&credit, keys.len(), bytes)?;
        for (bucket, _, address) in keys {
            levels.append_value(bucket.level as u8)?;
            starts.append_value(bucket.start)?;
            iids.append_value(address.iid.as_bytes())?;
            identities.append_value(address.key)?;
        }
        let tuples = keys.iter().map(|(_, tuple, _)| *tuple).collect::<Vec<_>>();
        KeyBatch::gather(
            &tuples,
            BatchKind::Posting,
            vec![
                levels.finish()?,
                starts.finish()?,
                iids.finish()?,
                identities.finish()?,
            ],
            budget,
        )
        .map(Self)
    }

    pub fn interleave(rows: &[(&Self, usize)], budget: &Arc<MemoryBudget>) -> Result<Self> {
        let selection: Vec<_> = rows.iter().map(|&(postings, row)| (&postings.0, row)).collect();
        let (layouts, columns) = KeyBatch::interleave(&selection, true, budget)?;
        let batch = FundedBatch::from_columns(schema(BatchKind::Posting, &layouts)?, columns, rows.len())?;
        Ok(Self(KeyBatch::new(
            layouts,
            batch,
            BatchKind::Posting.prefix(),
            true,
        )))
    }

    pub fn len(&self) -> usize {
        self.0.batch.num_rows()
    }

    pub fn bytes(&self) -> usize {
        self.0.retained_bytes()
    }

    pub fn metadata_bytes(&self) -> usize {
        self.0.metadata_bytes()
    }

    pub fn heap_bytes_excluding(&self, backing: Option<&Arc<FundedAllocation>>) -> usize {
        self.0.bytes_excluding(backing)
    }

    pub fn at(&self, row: usize) -> (Bucket, Tuple<'_>, AddressRef<'_>) {
        let record = self.0.batch();
        let level =
            arrow::<UInt8Array>(record.column(0).as_ref()).expect("validated bucket level");
        let start =
            arrow::<UInt64Array>(record.column(1).as_ref()).expect("validated bucket start");
        (
            Bucket {
                level: level.value(row).into(),
                start: start.value(row),
            },
            Tuple::Arrow(&self.0, row),
            AddressRef {
                iid: Iid(fixed(record.column(2).as_ref(), row)),
                key: arrow::<BinaryArray>(record.column(3).as_ref())
                    .expect("validated entity key")
                    .value(row),
            },
        )
    }

    pub fn plain_column(&self, slot: usize) -> Option<&ArrayRef> {
        self.0.layouts.get(slot)?.plain()?;
        self.0.batch().columns().get(self.0.prefix + slot)
    }

    pub fn stage<'a>(&'a self, header: &'a [u8], suffix_len: usize, grant: &Arc<MemoryReservation>) -> Result<KeyBatchEncoding<'a>> {
        self.0.stage(header, suffix_len, grant)
    }

    #[cfg(test)]
    fn encode(&self, header: &[u8], suffix: &[u8]) -> Result<Vec<u8>> {
        let grant = MemoryBudget::new(32 << 20).reserve(32 << 20)?;
        let encoding = self.stage(header, suffix.len(), &grant)?;
        let mut bytes = Vec::with_capacity(encoding.encoded_len());
        encoding.append_batch(&mut bytes)?;
        bytes.extend_from_slice(suffix);
        Ok(bytes)
    }

    pub fn decode(
        bytes: Buffer,
        backing_owner: Option<&Arc<FundedAllocation>>,
        max_rows: usize,
        budget: &Arc<MemoryBudget>,
    ) -> Result<(Self, Buffer)> {
        let (batch, suffix) =
            KeyBatch::decode(bytes, backing_owner, max_rows, BatchKind::Posting, budget)?;
        let postings = Self(batch);
        for row in 0..postings.len() {
            let (bucket, _, address) = postings.at(row);
            if (!address.key.is_empty()
                && rtdb_columnar::EntityIdRef::from_handle_bytes(address.key).is_err())
                || bucket.level > 64
                || super::domain::bucket_start(bucket.start.into(), bucket.level) != bucket.start
            {
                return Err(invalid());
            }
        }
        Ok((postings, suffix))
    }
}

#[derive(Clone, Copy)]
pub(super) enum BatchKind {
    Keys,
    Posting,
    Correction,
}

impl BatchKind {
    fn fields(self) -> Vec<Field> {
        match self {
            Self::Keys => Vec::new(),
            Self::Posting => vec![
                Field::new("bucket_level", DataType::UInt8, false),
                Field::new("bucket_start", DataType::UInt64, false),
                Field::new("iid", DataType::FixedSizeBinary(16), false),
                Field::new("entity_key", DataType::Binary, false),
            ],
            Self::Correction => vec![
                Field::new("valid_from", DataType::Int64, false),
                Field::new("valid_to", DataType::Int64, false),
            ],
        }
    }

    fn prefix(self) -> usize {
        match self {
            Self::Keys => 0,
            Self::Posting => 4,
            Self::Correction => 2,
        }
    }
}

pub(super) enum KeyColumn<'a> {
    Missing,
    Typed(Kind, &'a dyn Array),
    Cells(&'a Field, &'a dyn Array),
}

impl<'a> KeyColumn<'a> {
    pub fn new(column: Option<(&'a Field, &'a dyn Array)>) -> Self {
        let Some((field, array)) = column else { return Self::Missing; };
        let kind = if let Some(extension) = field.extension_type_name() {
            match (rtdb_columnar::ExtensionType::from_name(extension), field.data_type()) {
                (Some(rtdb_columnar::ExtensionType::Uuid), DataType::FixedSizeBinary(16)) => Kind::Uuid,
                _ => return Self::Cells(field, array),
            }
        } else {
            match field.data_type() {
                DataType::Union(..) | DataType::RunEndEncoded(..) =>
                    return Self::Cells(field, array),
                DataType::Boolean => Kind::Bool,
                DataType::Decimal128(..) => Kind::Decimal128,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => Kind::Integer,
                DataType::Utf8 => Kind::Text,
                DataType::Binary => Kind::Binary,
                DataType::Date32 | DataType::Date64 => Kind::Day,
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(_)) => Kind::InstantMicros,
                DataType::Float32 | DataType::Float64 => Kind::FloatOrder,
                DataType::Null => Kind::Null,
                _ => Kind::Unordered,
            }
        };
        Self::Typed(kind, array)
    }

    pub fn select(&self, rows: &[u32]) -> Result<SelectedColumn<'a>> {
        let byte_count = |offsets: &[i32], array: &dyn Array| {
            rows.iter().copied().map(|row| row as usize)
                .filter(|&row| array.is_valid(row))
                .fold(0usize, |bytes, row| bytes.saturating_add((offsets[row + 1] - offsets[row]) as usize))
        };
        Ok(match *self {
            Self::Missing => SelectedColumn::Typed(Kind::Null, None, 0),
            Self::Typed(kind, array) => {
                let bytes = match kind {
                    Kind::Text => byte_count(arrow::<StringArray>(array)?.value_offsets(), array),
                    Kind::Binary => byte_count(arrow::<BinaryArray>(array)?.value_offsets(), array),
                    _ => 0,
                };
                SelectedColumn::Typed(kind, Some(array), bytes)
            }
            Self::Cells(field, array) => SelectedColumn::Cells(rows.iter().map(|&row| {
                AtomRef::from_arrow(field, array, row as usize)
            }).collect::<Result<_>>()?),
        })
    }
}

pub(super) enum SelectedColumn<'a> {
    Typed(Kind, Option<&'a dyn Array>, usize),
    Cells(Vec<AtomRef<'a>>),
}

impl SelectedColumn<'_> {
    pub fn payload(&self) -> usize {
        match self {
            Self::Typed(_, _, bytes) => *bytes,
            Self::Cells(cells) => cells.iter().map(AtomRef::retained_bytes).fold(0, usize::saturating_add),
        }
    }

    fn build(self, slot: usize, rows: &[u32], credit: &Credit) -> Result<(Layout, FundedColumn)> {
        let bytes = self.payload();
        if bytes > i32::MAX as usize { return Err(invalid()); }
        match self {
            Self::Typed(Kind::Null, _, _) => {
                let mut builder = FundedNullBuilder::new();
                builder.append_nulls(rows.len())?;
                Ok((Layout(Kind::Null.bit()), builder.finish()?))
            }
            Self::Typed(kind, Some(array), _) => {
                let nulls = rows.iter().filter(|&&row| array.is_null(row as usize)).count();
                let layout = Layout(if nulls == rows.len() {
                    Kind::Null.bit()
                } else {
                    kind.bit() | if nulls == 0 { 0 } else { Kind::Null.bit() }
                });
                if layout.plain() == Some(Kind::Null) || kind == Kind::Unordered {
                    let values = if layout.plain().is_some() {
                        let mut builder = FundedNullBuilder::new();
                        builder.append_nulls(rows.len())?;
                        builder.finish()?
                    } else {
                        let field = layout.field(slot)?;
                        let DataType::Union(fields, UnionMode::Dense) = field.data_type() else { return Err(invalid()); };
                        let mut counts = [0i32; 2];
                        let mut tags = FundedBufferBuilder::<i8>::with_capacity(credit, rows.len())?;
                        let mut offsets = FundedBufferBuilder::<i32>::with_capacity(credit, rows.len())?;
                        for &row in rows {
                            let tag = usize::from(array.is_null(row as usize));
                            let offset = counts[tag];
                            counts[tag] += 1;
                            tags.append((Kind::Unordered as i8) + tag as i8)?;
                            offsets.append(offset)?;
                        }
                        let mut c0 = FundedNullBuilder::new();
                        c0.append_nulls(counts[0] as usize)?;
                        let mut c1 = FundedNullBuilder::new();
                        c1.append_nulls(counts[1] as usize)?;
                        FundedColumn::from_union(
                            fields.clone(),
                            tags.finish_scalar(),
                            Some(offsets.finish_scalar()),
                            vec![c0.finish()?, c1.finish()?],
                        )?
                    };
                    return Ok((layout, values));
                }
                let selected = match kind {
                    Kind::Integer
                    | Kind::Decimal128
                    | Kind::Day
                    | Kind::FloatOrder
                    | Kind::InstantMicros => kind.gather_execution(array, rows, credit)?,
                    Kind::Bool => {
                        let values = arrow::<BooleanArray>(array)?;
                        let mut builder = FundedBooleanBuilder::with_capacity(credit, rows.len())?;
                        for &row in rows {
                            let row = row as usize;
                            if values.is_null(row) {
                                builder.append_null()?;
                            } else {
                                builder.append_value(values.value(row))?;
                            }
                        }
                        builder.finish()?
                    }
                    Kind::Text => {
                        let values = arrow::<StringArray>(array)?;
                        let mut builder = FundedStringBuilder::with_capacity(credit, rows.len(), bytes)?;
                        for &row in rows {
                            let row = row as usize;
                            if values.is_null(row) {
                                builder.append_null()?;
                            } else {
                                builder.append_value(values.value(row))?;
                            }
                        }
                        builder.finish()?
                    }
                    Kind::Binary => {
                        let values = arrow::<BinaryArray>(array)?;
                        let mut builder = FundedBinaryBuilder::with_capacity(credit, rows.len(), bytes)?;
                        for &row in rows {
                            let row = row as usize;
                            if values.is_null(row) {
                                builder.append_null()?;
                            } else {
                                builder.append_value(values.value(row))?;
                            }
                        }
                        builder.finish()?
                    }
                    Kind::Uuid => {
                        let values = arrow::<FixedSizeBinaryArray>(array)?;
                        let mut builder = FundedFixedSizeBinaryBuilder::with_capacity(credit, rows.len(), 16)?;
                        for &row in rows {
                            let row = row as usize;
                            if values.is_null(row) {
                                builder.append_null()?;
                            } else {
                                builder.append_value(values.value(row))?;
                            }
                        }
                        builder.finish()?
                    }
                    Kind::Null | Kind::Unordered => unreachable!("handled above"),
                };
                Ok((layout, selected))
            }
            Self::Typed(_, None, _) => unreachable!("a missing column has null type"),
            Self::Cells(cells) => Layout::build(slot, cells.iter().copied(), credit),
        }
    }
}

impl Kind {
    fn gather_execution(self, array: &dyn Array, rows: &[u32], credit: &Credit) -> Result<FundedColumn> {
        use arrow_array::{
            Date32Array, Date64Array, Float32Array, Float64Array, Int8Array, Int16Array,
            Int32Array, UInt16Array, UInt32Array,
        };
        macro_rules! gather {
            ($array:ty, $variant:ident, $convert:expr) => {{
                let values = arrow::<$array>(array)?;
                let convert = $convert;
                self.build(
                    rows.iter().map(|&row| {
                        let row = row as usize;
                        if values.is_null(row) {
                            AtomRef::Null
                        } else {
                            AtomRef::$variant(convert(values.value(row)))
                        }
                    }),
                    0,
                    credit,
                )
            }};
        }
        match self {
            Self::Integer => match array.data_type() {
                DataType::Int8 => gather!(Int8Array, Integer, i128::from),
                DataType::Int16 => gather!(Int16Array, Integer, i128::from),
                DataType::Int32 => gather!(Int32Array, Integer, i128::from),
                DataType::Int64 => gather!(Int64Array, Integer, i128::from),
                DataType::UInt8 => gather!(UInt8Array, Integer, |value| i128::from(value as i8)),
                DataType::UInt16 => gather!(UInt16Array, Integer, |value| i128::from(value as i16)),
                DataType::UInt32 => gather!(UInt32Array, Integer, |value| i128::from(value as i32)),
                DataType::UInt64 => gather!(UInt64Array, Integer, |value| i128::from(value as i64)),
                _ => Err(invalid()),
            },
            Self::Decimal128 => {
                let values = arrow::<Decimal128Array>(array)?;
                let (precision, scale) = (values.precision(), values.scale());
                let mut builder = FundedFixedSizeBinaryBuilder::with_capacity(credit, rows.len(), 18)?;
                for &row in rows {
                    let row = row as usize;
                    if values.is_null(row) {
                        builder.append_null()?;
                        continue;
                    }
                    let coefficient = values.value(row);
                    if !super::key::decimal_coefficient_fits(precision, coefficient) {
                        return Err(format_error("Decimal128 coefficient exceeds its path declaration"));
                    }
                    let mut encoded = [precision; 18];
                    encoded[1] = scale as u8;
                    encoded[2..].copy_from_slice(&coefficient.to_be_bytes());
                    builder.append_value(&encoded)?;
                }
                builder.finish()
            }
            Self::Day if array.data_type() == &DataType::Date32 => {
                gather!(Date32Array, Day, i64::from)
            }
            Self::Day => gather!(Date64Array, Day, |millis: i64| millis
                .div_euclid(rtdb_value::calendar::MILLIS_PER_DAY)),
            Self::InstantMicros => gather!(
                TimestampMicrosecondArray,
                InstantMicros,
                std::convert::identity
            ),
            Self::FloatOrder if array.data_type() == &DataType::Float32 => {
                gather!(Float32Array, FloatOrder, |value| super::key::float_order(
                    f64::from(value)
                ))
            }
            Self::FloatOrder => gather!(Float64Array, FloatOrder, super::key::float_order),
            _ => Err(invalid()),
        }
    }
}

#[derive(Debug)]
pub(super) struct KeyBatch {
    layouts: Vec<Layout>,
    batch: FundedBatch,
    prefix: usize,
    share_slices: bool,
}

pub(super) struct KeyBatchEncoding<'a> {
    header: &'a [u8],
    lengths: [u32; 3],
    layouts: &'a [Layout],
    metadata: Vec<u8>,
    body: KeyBatchBody,
    body_start: usize,
    len: usize,
}

enum KeyBatchBody {
    Spans(RecordSpans),
    Staged(Vec<u8>),
}

impl KeyBatchEncoding<'_> {
    pub fn encoded_len(&self) -> usize {
        self.len
    }

    pub fn append_batch(self, bytes: &mut Vec<u8>) -> Result<()> {
        let start = bytes.len();
        bytes.extend_from_slice(self.header);
        for length in self.lengths {
            bytes.extend_from_slice(&length.to_le_bytes());
        }
        for layout in self.layouts {
            bytes.extend_from_slice(&layout.0.to_le_bytes());
        }
        bytes.extend_from_slice(&self.metadata);
        bytes.resize(start + self.body_start, 0);
        match self.body {
            KeyBatchBody::Spans(spans) => spans.write_body(bytes).map_err(format_error)?,
            KeyBatchBody::Staged(body) => bytes.extend_from_slice(&body),
        }
        Ok(())
    }
}

impl KeyBatch {
    pub fn gather(
        tuples: &[Tuple<'_>],
        kind: BatchKind,
        mut prefix: Vec<FundedColumn>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let selection = tuples.iter().map(|tuple| match tuple {
            Tuple::Arrow(keys, row) => Some((*keys, *row)),
            _ => None,
        }).collect::<Option<Vec<_>>>();
        if let Some(selection) = selection {
            let (layouts, keys) = Self::interleave(&selection, false, budget)?;
            prefix.extend(keys);
            let batch = FundedBatch::from_columns(schema(kind, &layouts)?, prefix, tuples.len())?;
            return Ok(Self::new(layouts, batch, kind.prefix(), true));
        }
        Self::build(tuples, kind, prefix, budget)
    }

    fn interleave(
        selection: &[(&Self, usize)],
        prefix: bool,
        budget: &Arc<MemoryBudget>,
    ) -> Result<(Vec<Layout>, Vec<FundedColumn>)> {
        let &(first, _) = selection.first().ok_or_else(invalid)?;
        if first.layouts.is_empty() {
            return Err(invalid());
        }
        let mut sources = Vec::new();
        let mut positions = HashMap::new();
        let mut indices = Vec::with_capacity(selection.len());
        for &(batch, row) in selection {
            if batch.layouts.len() != first.layouts.len() || row >= batch.batch.num_rows() {
                return Err(invalid());
            }
            let source = *positions.entry(std::ptr::from_ref(batch)).or_insert_with(|| {
                sources.push(batch);
                sources.len() - 1
            });
            indices.push((source, row));
        }
        let share_slices = sources.iter().all(|source| source.share_slices);
        let mut output = Vec::new();
        if prefix {
            for column in 0..first.prefix {
                let values = sources
                    .iter()
                    .map(|source| source.batch.column(column))
                    .collect::<Result<Vec<_>>>()?;
                output.push(select_column(&values, &indices, share_slices, budget)?);
            }
        }
        let mut layouts = Vec::with_capacity(first.layouts.len());
        for slot in 0..first.layouts.len() {
            let values = sources
                .iter()
                .map(|source| Ok((source.layouts[slot], source.batch.column(slot + source.prefix)?)))
                .collect::<Result<Vec<_>>>()?;
            let (layout, array) = Layout::interleave(&values, &indices, slot, share_slices, budget)?;
            layouts.push(layout);
            output.push(array);
        }
        Ok((layouts, output))
    }

    pub fn project(
        columns: Vec<SelectedColumn<'_>>,
        rows: Vec<u32>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        if columns.is_empty() || rows.is_empty() {
            return Err(invalid());
        }
        let credit = Credit::with_chunk(budget, 0);
        let mut layouts = Vec::with_capacity(columns.len());
        let mut arrays = Vec::with_capacity(columns.len());
        for (slot, column) in columns.into_iter().enumerate() {
            let (layout, array) = column.build(slot, &rows, &credit)?;
            layouts.push(layout);
            arrays.push(array);
        }
        let batch = FundedBatch::from_columns(schema(BatchKind::Keys, &layouts)?, arrays, rows.len())?;
        Ok(Self::new(layouts, batch, 0, true))
    }

    pub fn build(
        tuples: &[Tuple<'_>],
        kind: BatchKind,
        mut arrays: Vec<FundedColumn>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let width = tuples.first().ok_or_else(invalid)?.len();
        if width == 0
            || tuples.iter().any(|tuple| tuple.len() != width)
            || arrays.len() != kind.prefix()
        {
            return Err(invalid());
        }
        let credit = Credit::with_chunk(budget, 0);
        let mut layouts = Vec::with_capacity(width);
        for slot in 0..width {
            let (layout, values) =
                Layout::build(slot, tuples.iter().map(|tuple| tuple.cell(slot)), &credit)?;
            arrays.push(values);
            layouts.push(layout);
        }
        let schema = schema(kind, &layouts)?;
        let batch = FundedBatch::from_columns(schema, arrays, tuples.len())?;
        Ok(Self::new(layouts, batch, kind.prefix(), true))
    }

    pub fn build_with_prefix(
        tuples: &[Tuple<'_>],
        mut fields: Vec<Field>,
        mut arrays: Vec<FundedColumn>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let width = tuples.first().ok_or_else(invalid)?.len();
        if tuples.iter().any(|tuple| tuple.len() != width) || arrays.len() != fields.len() {
            return Err(invalid());
        }
        let prefix = fields.len();
        let credit = Credit::with_chunk(budget, 0);
        let mut layouts = Vec::with_capacity(width);
        for slot in 0..width {
            let (layout, values) =
                Layout::build(slot, tuples.iter().map(|tuple| tuple.cell(slot)), &credit)?;
            let field = layout.field(slot)?.with_name(format!("{slot}_{:x}", layout.0));
            arrays.push(values);
            fields.push(field);
            layouts.push(layout);
        }
        let batch = FundedBatch::from_columns(Arc::new(Schema::new(fields)), arrays, tuples.len())?;
        Ok(Self::new(layouts, batch, prefix, false))
    }

    pub fn from_funded_batch(batch: FundedBatch, prefix: &[Field]) -> Result<Self> {
        let fields = batch.schema().fields();
        if batch.num_rows() == 0
            || fields.len() < prefix.len()
            || fields
                .iter()
                .zip(prefix)
                .any(|(actual, expected)| actual.as_ref() != expected)
            || batch
                .as_record_batch()
                .columns()
                .iter()
                .zip(prefix)
                .any(|(column, field)| !field.is_nullable() && column.null_count() != 0)
        {
            return Err(invalid());
        }
        let layouts = fields[prefix.len()..]
            .iter()
            .enumerate()
            .map(|(slot, field)| {
                let (_, bits) = field.name().rsplit_once('_').ok_or_else(invalid)?;
                let mask = u16::from_str_radix(bits, 16).map_err(format_error)?;
                let layout = Layout(mask);
                if mask == 0
                    || mask & !VALID_LAYOUT_BITS != 0
                    || &layout.field(slot)?.with_name(format!("{slot}_{mask:x}")) != field.as_ref()
                {
                    return Err(invalid());
                }
                Ok(layout)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self::new(layouts, batch, prefix.len(), false))
    }

    fn new(
        layouts: Vec<Layout>,
        batch: FundedBatch,
        prefix: usize,
        share_slices: bool,
    ) -> Self {
        Self {
            layouts,
            batch,
            prefix,
            share_slices,
        }
    }

    pub fn retained_bytes(&self) -> usize {
        self.batch
            .retained_bytes()
            .saturating_add(self.metadata_bytes())
    }

    pub fn metadata_bytes(&self) -> usize {
        self.layouts.len().saturating_mul(256)
    }

    pub fn bytes_excluding(&self, backing: Option<&Arc<FundedAllocation>>) -> usize {
        match backing {
            Some(owner) => self.batch.retained_bytes_excluding(owner),
            None => self.batch.retained_bytes(),
        }
        .saturating_add(self.metadata_bytes())
    }

    pub fn batch(&self) -> &RecordBatch {
        self.batch.as_record_batch()
    }

    pub fn into_funded_batch(self) -> FundedBatch {
        self.batch
    }

    // One schema-bound IPC record batch. The short layout prefix identifies its typed columns.
    pub fn stage<'a>(&'a self, header: &'a [u8], suffix_len: usize, grant: &Arc<MemoryReservation>) -> Result<KeyBatchEncoding<'a>> {
        let record = self.batch.as_record_batch();
        let (metadata, body_len, body) = if let Some(spans) = RecordSpans::ordered_leaf(record, Arc::clone(grant))? {
            let (metadata, body_len) = spans.metadata()?;
            (metadata, body_len, KeyBatchBody::Spans(spans))
        } else {
            let options = IpcWriteOptions::try_new(ALIGNMENT, false, MetadataVersion::V5)
                .map_err(format_error)?;
            let (dictionaries, data) = IpcDataGenerator::default().encode(
                record,
                &mut DictionaryTracker::new(false),
                &options,
                &mut CompressionContext::default(),
            ).map_err(format_error)?;
            if !dictionaries.is_empty() { return Err(invalid()); }
            (data.ipc_message, data.arrow_data.len(), KeyBatchBody::Staged(data.arrow_data))
        };
        let lengths = [
            u32::try_from(self.layouts.len()).map_err(format_error)?,
            u32::try_from(metadata.len()).map_err(format_error)?,
            u32::try_from(suffix_len).map_err(format_error)?,
        ];
        let layouts_bytes = self.layouts.len()
            .checked_mul(size_of::<u16>())
            .ok_or_else(invalid)?;
        let body_start = header.len()
            .checked_add(size_of_val(&lengths))
            .and_then(|len| len.checked_add(layouts_bytes))
            .and_then(|len| len.checked_add(metadata.len()))
            .and_then(|len| len.checked_next_multiple_of(ALIGNMENT))
            .ok_or_else(invalid)?;
        let len = body_start
            .checked_add(body_len)
            .and_then(|len| len.checked_add(suffix_len))
            .filter(|&len| len <= isize::MAX as usize)
            .ok_or_else(invalid)?;
        Ok(KeyBatchEncoding {
            header,
            lengths,
            layouts: &self.layouts,
            metadata,
            body,
            body_start,
            len,
        })
    }

    pub fn decode(
        bytes: Buffer,
        backing_owner: Option<&Arc<FundedAllocation>>,
        max_rows: usize,
        kind: BatchKind,
        budget: &Arc<MemoryBudget>,
    ) -> Result<(Self, Buffer)> {
        let length = |offset| -> Result<usize> {
            let raw = bytes.get(offset..offset + 4).ok_or_else(invalid)?;
            Ok(u32::from_le_bytes(raw.try_into().map_err(format_error)?) as usize)
        };
        let width = length(0)?;
        let layouts_bytes = width.checked_mul(size_of::<u16>()).ok_or_else(invalid)?;
        let layouts_end = 12usize.checked_add(layouts_bytes).ok_or_else(invalid)?;
        let message_end = layouts_end.checked_add(length(4)?).ok_or_else(invalid)?;
        let body_start = message_end
            .checked_next_multiple_of(ALIGNMENT)
            .ok_or_else(invalid)?;
        let body_end = bytes.len().checked_sub(length(8)?).ok_or_else(invalid)?;
        if body_start > body_end || width == 0 {
            return Err(invalid());
        }
        let layouts = bytes[12..layouts_end]
            .chunks_exact(size_of::<u16>())
            .map(|raw| {
                let mask = u16::from_le_bytes([raw[0], raw[1]]);
                if mask == 0 || mask & !VALID_LAYOUT_BITS != 0 {
                    Err(invalid())
                } else {
                    Ok(Layout(mask))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let message = root_as_message(&bytes[layouts_end..message_end]).map_err(format_error)?;
        let record = message.header_as_record_batch().ok_or_else(invalid)?;
        let rows = usize::try_from(record.length()).map_err(format_error)?;
        let body_len = body_end - body_start;
        if rows == 0
            || rows > max_rows
            || message.version() != MetadataVersion::V5
            || record.compression().is_some()
            || record
                .variadicBufferCounts()
                .is_some_and(|counts| !counts.is_empty())
            || usize::try_from(message.bodyLength()).ok() != Some(body_len)
        {
            return Err(invalid());
        }
        let nodes = record.nodes().ok_or_else(invalid)?;
        let buffers = record.buffers().ok_or_else(invalid)?;
        if nodes.iter().any(|node| {
            !(0..=record.length()).contains(&node.length())
                || !(0..=node.length()).contains(&node.null_count())
        }) || buffers.iter().any(|buffer| {
            let end = buffer
                .offset()
                .checked_add(buffer.length())
                .and_then(|end| usize::try_from(end).ok());
            buffer.offset() < 0 || buffer.length() < 0 || end.is_none_or(|end| end > body_len)
        }) {
            return Err(invalid());
        }
        let mut nodes = nodes.iter();
        let mut buffers = buffers.iter();
        for (index, layout) in std::iter::repeat_n(None, kind.prefix())
            .chain(layouts.iter().copied().map(Some))
            .enumerate()
        {
            let node = nodes.next().ok_or_else(invalid)?;
            if node.length() != record.length() {
                return Err(invalid());
            }
            let Some(layout) = layout else {
                let count = if matches!(kind, BatchKind::Posting) && index == 3 {
                    3
                } else {
                    2
                };
                for _ in 0..count {
                    buffers.next().ok_or_else(invalid)?;
                }
                continue;
            };
            if let Some(kind) = layout.plain() {
                for _ in 0..kind.buffer_count() {
                    buffers.next().ok_or_else(invalid)?;
                }
            } else {
                for min_len in [rows, rows * size_of::<i32>()] {
                    let buffer = buffers.next().ok_or_else(invalid)?;
                    if buffer.length() < min_len as i64 || buffer.offset() % ALIGNMENT as i64 != 0 {
                        return Err(invalid());
                    }
                }
                for kind in layout.kinds() {
                    nodes.next().ok_or_else(invalid)?;
                    for _ in 0..kind.buffer_count() {
                        buffers.next().ok_or_else(invalid)?;
                    }
                }
            }
        }
        if nodes.next().is_some() || buffers.next().is_some() {
            return Err(invalid());
        }
        let body = bytes.slice_with_length(body_start, body_len);
        let batch = rtdb_columnar::ipc::decode_funded_record_batch(
            &body,
            backing_owner,
            record,
            schema(kind, &layouts)?,
            &HashMap::new(),
            None,
            &MetadataVersion::V5,
            budget,
            None,
        )
        .map_err(|error| {
            if error.code == "rtdb/memory-budget-exceeded" {
                error
            } else {
                format_error(error)
            }
        })?;
        if batch.num_rows() != rows
            || batch.as_record_batch().columns()[..kind.prefix()]
                .iter()
                .any(|array| array.null_count() != 0)
        {
            return Err(invalid());
        }
        let keys = Self::new(layouts, batch, kind.prefix(), false);
        Ok((keys, bytes.slice(body_end)))
    }
}

fn schema(kind: BatchKind, layouts: &[Layout]) -> Result<Arc<Schema>> {
    let mut fields = kind.fields();
    for (slot, layout) in layouts.iter().enumerate() {
        fields.push(layout.field(slot)?);
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn fixed(array: &dyn Array, row: usize) -> [u8; 16] {
    arrow::<FixedSizeBinaryArray>(array)
        .expect("validated fixed-width column")
        .value(row)
        .try_into()
        .expect("validated sixteen-byte column")
}

fn invalid() -> rtdb_value::error::Anomaly {
    format_error("Invalid ordered index Arrow keys")
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Tuple<'a> {
    Owned(&'a [Atom]),
    #[cfg(test)]
    Cells(&'a [AtomRef<'a>]),
    Nulls(usize),
    Arrow(&'a KeyBatch, usize),
}

impl<'a> Tuple<'a> {
    pub fn len(self) -> usize {
        match self {
            Self::Owned(atoms) => atoms.len(),
            #[cfg(test)]
            Self::Cells(cells) => cells.len(),
            Self::Nulls(width) => width,
            Self::Arrow(postings, _) => postings.layouts.len(),
        }
    }

    pub fn get(self, slot: usize) -> Option<AtomRef<'a>> {
        match self {
            Self::Owned(atoms) => atoms.get(slot).map(Atom::borrowed),
            #[cfg(test)]
            Self::Cells(cells) => cells.get(slot).copied(),
            Self::Nulls(width) => (slot < width).then_some(AtomRef::Null),
            Self::Arrow(postings, row) => postings.layouts.get(slot).map(|layout| {
                layout.cell(postings.batch().column(slot + postings.prefix).as_ref(), row)
            }),
        }
    }

    pub fn iter(self) -> impl ExactSizeIterator<Item = AtomRef<'a>> {
        (0..self.len()).map(move |slot| self.cell(slot))
    }

    pub fn cell(self, slot: usize) -> AtomRef<'a> {
        self.get(slot).expect("slot is in the posting tuple")
    }

    pub fn plain_column(self, slot: usize, kind: Kind) -> Option<&'a dyn Array> {
        let Self::Arrow(postings, _) = self else { return None; };
        if postings.layouts.get(slot)?.plain()? != kind {
            return None;
        }
        Some(postings.batch().column(postings.prefix + slot).as_ref())
    }

    pub fn compare(self, other: Tuple<'_>) -> Ordering {
        self.iter()
            .zip(other.iter())
            .find_map(|(left, right)| {
                let order = left.cmp(&right);
                (order != Ordering::Equal).then_some(order)
            })
            .unwrap_or_else(|| self.len().cmp(&other.len()))
    }
}

#[derive(Debug)]
pub(super) struct ProjectedKeys {
    batch: KeyBatch,
    _memory: Arc<MemoryReservation>,
}

impl ProjectedKeys {
    pub fn allocation_bytes() -> usize {
        size_of::<Self>()
            .saturating_sub(size_of::<RecordBatch>())
            .saturating_add(2 * size_of::<usize>())
    }

    pub fn new(batch: KeyBatch, memory: Arc<MemoryReservation>) -> Arc<Self> {
        Arc::new(Self {
            batch,
            _memory: memory,
        })
    }

    pub fn row(self: &Arc<Self>, row: usize) -> KeyRow {
        debug_assert!(row < self.batch.batch.num_rows());
        KeyRow::Arrow(self.clone(), row)
    }
}

#[derive(Clone, Debug)]
pub(super) enum KeyRow {
    Fence(Arc<[Atom]>),
    Arrow(Arc<ProjectedKeys>, usize),
}

impl KeyRow {
    pub fn view(&self) -> Tuple<'_> {
        match self {
            Self::Fence(atoms) => Tuple::Owned(atoms),
            Self::Arrow(keys, row) => Tuple::Arrow(&keys.batch, *row),
        }
    }

    pub fn bytes(&self) -> usize {
        self.view()
            .iter()
            .map(|cell| size_of::<Atom>() + cell.retained_bytes())
            .sum()
    }
}

impl PartialEq for KeyRow {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for KeyRow {}
impl PartialOrd for KeyRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for KeyRow {
    fn cmp(&self, other: &Self) -> Ordering {
        self.view().compare(other.view())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_budget() -> Arc<MemoryBudget> {
        MemoryBudget::new(32 << 20)
    }

    fn funded_i64_col(values: impl IntoIterator<Item = i64>, budget: &Arc<MemoryBudget>) -> FundedColumn {
        let credit = Credit::with_chunk(budget, 0);
        let mut builder = FundedInt64Builder::new(&credit);
        for v in values {
            builder.append_value(v).unwrap();
        }
        builder.finish().unwrap()
    }

    fn encode_keys(keys: &KeyBatch) -> Vec<u8> {
        let grant = rtdb_budget::memory::MemoryBudget::new(32 << 20).reserve(32 << 20).unwrap();
        let encoding = keys.stage(&[], 0, &grant).unwrap();
        let options = IpcWriteOptions::try_new(ALIGNMENT, false, MetadataVersion::V5).unwrap();
        let (dictionaries, original) = IpcDataGenerator::default().encode(
            keys.batch(), &mut DictionaryTracker::new(false), &options, &mut CompressionContext::default(),
        ).unwrap();
        assert!(dictionaries.is_empty());
        assert!(matches!(&encoding.body, KeyBatchBody::Spans(_)));
        assert_eq!(encoding.metadata, original.ipc_message);
        let body = encoding.body_start;
        let mut bytes = Vec::with_capacity(encoding.encoded_len());
        encoding.append_batch(&mut bytes).unwrap();
        assert_eq!(&bytes[body..], original.arrow_data.as_slice());
        bytes
    }

    #[test]
    fn typed_key_projection_matches_the_scalar_codec_for_selected_rows() {
        use arrow_array::{Date64Array, Float64Array};
        let integers = UInt64Array::from(vec![Some(1), Some(u64::MAX), None, Some(1 << 63)]);
        let days = Date64Array::from(vec![Some(0), Some(-1), None, Some(-86_400_001)]);
        let floats = Float64Array::from(vec![Some(0.0), Some(-0.0), None, Some(f64::from_bits(0xfff8_0000_0000_0123))]);
        let text = StringArray::from(vec![Some("unused"), Some("abc"), None, Some("def")]);
        let arrays: [&dyn Array; 4] = [&integers, &days, &floats, &text];
        let fields = arrays.iter().map(|array| Field::new("test", array.data_type().clone(), true)).collect::<Vec<_>>();
        let selection = vec![3, 2, 1, 0, 3];
        let columns = fields.iter().zip(arrays).map(|(field, array)| {
            let column = KeyColumn::new(Some((field, array)));
            assert!(matches!(column, KeyColumn::Typed(..)));
            column.select(&selection).unwrap()
        }).collect();
        let scalar = selection.iter().map(|&row| {
            fields.iter().zip(arrays).map(|(field, array)| AtomRef::from_arrow(field, array, row as usize).unwrap())
                .collect::<Vec<_>>()
        }).collect::<Vec<_>>();
        let budget = test_budget();
        let typed = KeyBatch::project(columns, selection, &budget).unwrap();
        let legacy = KeyBatch::build(&scalar.iter().map(|row| Tuple::Cells(row)).collect::<Vec<_>>(), BatchKind::Keys, Vec::new(), &budget).unwrap();
        for row in 0..typed.batch().num_rows() {
            assert_eq!(Tuple::Arrow(&typed, row).compare(Tuple::Arrow(&legacy, row)), Ordering::Equal);
        }
        assert_eq!(
            encode_keys(&typed),
            encode_keys(&legacy)
        );
        let independently_gathered = KeyBatch::gather(
            &[Tuple::Arrow(&typed, 0), Tuple::Arrow(&typed, 2)],
            BatchKind::Correction,
            vec![funded_i64_col([1, 2], &budget), funded_i64_col([3, 4], &budget)],
            &budget,
        ).unwrap();
        assert_eq!(Tuple::Arrow(&independently_gathered, 1).compare(Tuple::Arrow(&legacy, 2)), Ordering::Equal);
    }

    #[test]
    fn source_projection_copies_contiguous_scalars_and_preserves_wire_bytes() {
        let text = StringArray::from([["skip"; 8], ["word"; 8]].concat());
        let binary = BinaryArray::from([[&b"skip"[..]; 8], [&b"data"[..]; 8]].concat());
        let uuid = FixedSizeBinaryArray::try_from_iter(
            [[[0_u8; 16]; 8], [[1; 16]; 8]].into_iter().flatten(),
        )
        .unwrap();
        let bits = BooleanArray::from([[false; 8], [true; 8]].concat());
        let times =
            TimestampMicrosecondArray::from([[0; 8], [-7; 8]].concat()).with_timezone("+01:00");
        let arrays: [&dyn Array; 5] = [&text, &binary, &uuid, &bits, &times];
        let mut fields = arrays.map(|array| Field::new("key", array.data_type().clone(), false));
        fields[2] = fields[2].clone().with_metadata(HashMap::from([(
            rtdb_columnar::EXTENSION_NAME_KEY.into(),
            rtdb_columnar::ExtensionType::Uuid.name().into(),
        )]));
        let rows: Vec<u32> = (8..16).collect();
        let columns = fields
            .iter()
            .zip(arrays)
            .map(|(field, array)| KeyColumn::new(Some((field, array))).select(&rows).unwrap())
            .collect();
        let budget = test_budget();
        let projected = KeyBatch::project(columns, rows, &budget).unwrap();
        for (slot, source) in arrays.into_iter().enumerate() {
            let source_data = source.to_data();
            let output_data = projected.batch().column(slot).to_data();
            assert!(
                source_data
                    .buffers()
                    .iter()
                    .zip(output_data.buffers())
                    .all(|(source, output)| { source.data_ptr() != output.data_ptr() })
            );
        }
        let canonical = [
            AtomRef::Text("word"),
            AtomRef::Binary(b"data"),
            AtomRef::Uuid([1; 16]),
            AtomRef::Bool(true),
            AtomRef::InstantMicros(-7),
        ];
        let copied =
            KeyBatch::build(&[Tuple::Cells(&canonical); 8], BatchKind::Keys, vec![], &budget).unwrap();
        assert_eq!(
            encode_keys(&projected),
            encode_keys(&copied)
        );
        let tuples = (0..8)
            .map(|row| Tuple::Arrow(&projected, row))
            .collect::<Vec<_>>();
        let rebuilt = KeyBatch::gather(&tuples, BatchKind::Keys, vec![], &budget).unwrap();
        let text_data = rebuilt.batch().column(0).to_data();
        assert_ne!(text_data.buffers()[1].data_ptr(), text.values().data_ptr());
        assert_eq!(
            encode_keys(&rebuilt),
            encode_keys(&copied)
        );
    }

    #[test]
    fn source_projection_releases_a_nonempty_custom_view_owner() -> Result<()> {
        use arrow_buffer::OffsetBuffer;
        use rtdb_budget::memory::MemoryBudget;

        struct Source {
            bytes: Vec<u8>,
            _allocation: Arc<MemoryReservation>,
        }

        impl AsRef<[u8]> for Source {
            fn as_ref(&self) -> &[u8] { &self.bytes[..3] }
        }

        let memory = MemoryBudget::new(4 << 20);
        let size = 1 << 20;
        let allocation = memory.reserve(size)?;
        let mut bytes = vec![0; size];
        bytes[..3].copy_from_slice(b"key");
        let source = Buffer::from(Bytes::from_owner(Source { bytes, _allocation: allocation }));
        assert_eq!(source.capacity(), 3);
        let strings = StringArray::new(OffsetBuffer::new(vec![0, 3].into()), source, None);
        let field = Field::new("key", DataType::Utf8, false);
        let rows = vec![0];
        let column = KeyColumn::new(Some((&field, &strings))).select(&rows)?;
        let proj_budget = test_budget();
        let projected = KeyBatch::project(vec![column], rows, &proj_budget)?;
        assert_eq!(memory.used_bytes(), size);
        drop(strings);
        assert_eq!(memory.used_bytes(), 0);
        assert!(matches!(Tuple::Arrow(&projected, 0).cell(0), AtomRef::Text("key")));
        drop(projected);
        assert_eq!(proj_budget.used_bytes(), 0);
        Ok(())
    }

    #[test]
    fn source_projection_copies_oversized_buffers_and_partial_boolean_bytes() {
        let text = StringArray::from(vec!["kept".to_owned(), "x".repeat(4096)]);
        let bits = BooleanArray::from(vec![true; 8]);
        let arrays: [&dyn Array; 2] = [&text, &bits];
        let rows = vec![0];
        let fields = arrays.map(|array| Field::new("key", array.data_type().clone(), false));
        let columns = fields
            .iter()
            .zip(arrays)
            .map(|(field, array)| KeyColumn::new(Some((field, array))).select(&rows).unwrap())
            .collect();
        let budget = test_budget();
        let projected = KeyBatch::project(columns, rows, &budget).unwrap();
        let canonical = [AtomRef::Text("kept"), AtomRef::Bool(true)];
        let copied = KeyBatch::build(&[Tuple::Cells(&canonical)], BatchKind::Keys, vec![], &budget).unwrap();
        assert_eq!(
            encode_keys(&projected),
            encode_keys(&copied)
        );
        assert!(projected.share_slices);
        assert!(projected.batch().column(0).get_buffer_memory_size() < 4096);
    }

    #[test]
    fn projection_discards_bytes_under_nulls_before_retaining_selected_tuples() {
        use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};

        let nulls = NullBuffer::from(vec![true, false, true]);
        let text = StringArray::new(
            OffsetBuffer::new(vec![0, 3, 9, 12].into()),
            Buffer::from(b"onehiddentwo".to_vec()),
            Some(nulls.clone()),
        );
        let bools = BooleanArray::new(BooleanBuffer::new_set(3), Some(nulls.clone()));
        let floats = arrow_array::Float64Array::new(vec![-0.0, 8.0, 2.0].into(), Some(nulls));
        let arrays: [&dyn Array; 3] = [&text, &bools, &floats];
        let fields = arrays.map(|array| Field::new("key", array.data_type().clone(), true));
        let rows = vec![0, 1];
        let columns = fields
            .iter()
            .zip(arrays)
            .map(|(field, array)| KeyColumn::new(Some((field, array))).select(&rows).unwrap())
            .collect();
        let budget = test_budget();
        let projected = KeyBatch::project(columns, rows, &budget).unwrap();
        let valid = [
            AtomRef::Text("one"),
            AtomRef::Bool(true),
            AtomRef::FloatOrder(super::super::key::float_order(-0.0)),
        ];
        let null = [AtomRef::Null; 3];
        let scalar = KeyBatch::build(
            &[Tuple::Cells(&valid), Tuple::Cells(&null)],
            BatchKind::Keys,
            vec![],
            &budget,
        )
        .unwrap();
        assert_eq!(
            encode_keys(&projected),
            encode_keys(&scalar)
        );
    }

    #[test]
    fn interleaving_correction_keys_preserves_dense_tags_and_canonical_null_bytes() {
        let mixed = [
            [AtomRef::Text("one"), AtomRef::Integer(1)],
            [AtomRef::Integer(2), AtomRef::Null],
            [AtomRef::Null, AtomRef::Integer(3)],
        ];
        let budget = test_budget();
        let batch = KeyBatch::build(&mixed.iter().map(|row| Tuple::Cells(row)).collect::<Vec<_>>(),
            BatchKind::Keys, Vec::new(), &budget).unwrap();
        for selection in [&[2, 1, 0][..], &[2, 0][..], &[1][..]] {
            let keys = selection.iter().map(|&row| Tuple::Arrow(&batch, row)).collect::<Vec<_>>();
            let scalar = selection.iter().map(|&row| Tuple::Cells(&mixed[row])).collect::<Vec<_>>();
            let prefix = vec![
                funded_i64_col(0..selection.len() as i64, &budget),
                funded_i64_col(1..=selection.len() as i64, &budget),
            ];
            let typed = KeyBatch::gather(&keys, BatchKind::Correction, prefix.clone(), &budget).unwrap();
            let canonical = KeyBatch::build(&scalar, BatchKind::Correction, prefix, &budget).unwrap();
            assert_eq!(encode_keys(&typed), encode_keys(&canonical));
        }
    }

    #[test]
    fn correction_gather_reconciles_plain_and_union_legs_by_kind() {
        let mixed = [
            [
                AtomRef::Binary(b"other"),
                AtomRef::InstantMicros(5),
                AtomRef::Unordered,
            ],
            [AtomRef::Text("one"), AtomRef::Day(5), AtomRef::Null],
        ];
        let plain = [
            AtomRef::Text("two"),
            AtomRef::InstantMicros(6),
            AtomRef::Unordered,
        ];
        let budget = test_budget();
        let mixed_keys = KeyBatch::build(
            &[Tuple::Cells(&mixed[0]), Tuple::Cells(&mixed[1])],
            BatchKind::Keys,
            vec![],
            &budget,
        )
        .unwrap();
        let plain_keys = KeyBatch::build(&[Tuple::Cells(&plain)], BatchKind::Keys, vec![], &budget).unwrap();
        let prefix = vec![
            funded_i64_col([0, 1, 2], &budget),
            funded_i64_col([1, 2, 3], &budget),
        ];
        let typed = KeyBatch::gather(
            &[
                Tuple::Arrow(&mixed_keys, 1),
                Tuple::Arrow(&plain_keys, 0),
                Tuple::Arrow(&mixed_keys, 1),
            ],
            BatchKind::Correction,
            prefix.clone(),
            &budget,
        )
        .unwrap();
        let canonical = KeyBatch::build(
            &[
                Tuple::Cells(&mixed[1]),
                Tuple::Cells(&plain),
                Tuple::Cells(&mixed[1]),
            ],
            BatchKind::Correction,
            prefix.clone(),
            &budget,
        )
        .unwrap();
        let combined = KeyBatch::gather(
            &[Tuple::Arrow(&mixed_keys, 1), Tuple::Cells(&plain), Tuple::Arrow(&mixed_keys, 1)],
            BatchKind::Correction,
            prefix,
            &budget,
        ).unwrap();
        assert_eq!(
            encode_keys(&typed),
            encode_keys(&canonical)
        );
        assert_eq!(encode_keys(&combined), encode_keys(&canonical));
    }

    #[test]
    fn contiguous_posting_selection_retains_values_and_writes_canonical_bytes() {
        let cells = [
            [AtomRef::Text("before"), AtomRef::Bool(true)],
            [AtomRef::Text("one"), AtomRef::Bool(true)],
            [AtomRef::Text("two"), AtomRef::Bool(false)],
            [AtomRef::Text("after"), AtomRef::Bool(true)],
        ];
        let keys = cells
            .iter()
            .enumerate()
            .map(|(row, tuple)| {
                (
                    Bucket {
                        level: 0,
                        start: row as u64,
                    },
                    Tuple::Cells(tuple),
                    AddressRef {
                        iid: Iid::MIN,
                        key: b"",
                    },
                )
            })
            .collect::<Vec<_>>();
        let budget = test_budget();
        let source = Postings::build(&keys, &budget).unwrap();
        let selected = Postings::interleave(&[(&source, 1), (&source, 2)], &budget).unwrap();
        assert_eq!(selected.at(0).1.cell(0), AtomRef::Text("one"));
        let AtomRef::Text(selected_text) = selected.at(0).1.cell(0) else {
            unreachable!()
        };
        let AtomRef::Text(source_text) = source.at(1).1.cell(0) else {
            unreachable!()
        };
        assert_eq!(selected_text.as_ptr(), source_text.as_ptr());
        assert!(selected.bytes() >= source.plain_column(0).unwrap().get_buffer_memory_size());
        drop(source);
        let canonical = Postings::build(&keys[1..3], &budget).unwrap();
        assert_eq!(
            selected.encode(b"", b"").unwrap(),
            canonical.encode(b"", b"").unwrap()
        );
    }

    #[test]
    fn interleaving_posting_edits_preserves_the_exact_leaf_bytes() {
        let first = [
            (Bucket { level: 0, start: 1 }, [AtomRef::Text("one"), AtomRef::Integer(1)], Iid([1; 16])),
            (Bucket { level: 0, start: 3 }, [AtomRef::Text("three"), AtomRef::Integer(3)], Iid([3; 16])),
        ];
        let edit = [(
            Bucket { level: 0, start: 2 },
            [AtomRef::Binary(b"two"), AtomRef::Null],
            Iid([2; 16]),
        )];
        fn key<'a>(
            (bucket, tuple, iid): &'a (Bucket, [AtomRef<'static>; 2], Iid),
        ) -> (Bucket, Tuple<'a>, AddressRef<'a>) {
            (
                *bucket,
                Tuple::Cells(tuple),
                AddressRef {
                    iid: *iid,
                    key: b"\0hello",
                },
            )
        }
        let first_keys = first.iter().map(key).collect::<Vec<_>>();
        let edit_keys = edit.iter().map(key).collect::<Vec<_>>();
        let budget = test_budget();
        let existing = Postings::build(&first_keys, &budget).unwrap();
        let edits = Postings::build(&edit_keys, &budget).unwrap();
        let result = Postings::interleave(&[(&existing, 0), (&edits, 0), (&existing, 1)], &budget).unwrap();
        let scalar = Postings::build(&[first_keys[0], edit_keys[0], first_keys[1]], &budget).unwrap();
        assert_eq!(result.encode(b"header", b"suffix").unwrap(), scalar.encode(b"header", b"suffix").unwrap());
    }

    #[test]
    fn a_schema_bound_batch_round_trips_ordered_mixed_cells_with_its_suffix() {
        let bucket = Bucket {
            level: 64,
            start: 0,
        };
        let rows = [
            [
                Atom::Bool(false),
                Atom::Text("prefix".into()),
                Atom::Unordered,
            ],
            [
                Atom::Integer(i64::MIN.into()),
                Atom::Text("prefix".into()),
                Atom::Null,
            ],
            [
                Atom::Integer(u64::MAX.into()),
                Atom::Text("prefix".into()),
                Atom::Unordered,
            ],
            [Atom::Text("a".into()), Atom::Null, Atom::Null],
            [
                Atom::Binary(vec![0, 255]),
                Atom::Text("x".into()),
                Atom::Unordered,
            ],
            [Atom::Uuid([255; 16]), Atom::Text("x".into()), Atom::Null],
            [Atom::Day(-1), Atom::Text("x".into()), Atom::Unordered],
            [Atom::InstantMicros(-1), Atom::Text("x".into()), Atom::Null],
            [
                Atom::FloatOrder(u64::MAX),
                Atom::Text("x".into()),
                Atom::Null,
            ],
            [Atom::Unordered, Atom::Text("x".into()), Atom::Null],
            [Atom::Null, Atom::Text("x".into()), Atom::Unordered],
        ];
        let keys: Vec<_> = rows
            .iter()
            .enumerate()
            .map(|(row, cells)| {
                (
                    bucket,
                    Tuple::Owned(cells),
                    AddressRef {
                        iid: Iid([row as u8; 16]),
                        key: &[],
                    },
                )
            })
            .collect();
        let budget = test_budget();
        let encoded = Postings::build(&keys, &budget)
            .unwrap()
            .encode(&[], b"suffix")
            .unwrap();
        let mut unaligned = vec![0];
        unaligned.extend_from_slice(&encoded);
        let raw = Buffer::from_vec(unaligned).slice(1);
        let charge = budget.reserve(raw.len()).unwrap();
        let (backing, owner) = rtdb_columnar::ipc::fund_ipc_body(&raw, charge, None);
        let (postings, suffix) = Postings::decode(backing, owner.as_ref(), 64, &budget).unwrap();
        assert_eq!(suffix.as_ref(), b"suffix");
        assert_eq!(postings.len(), rows.len());
        for (row, &(bucket, tuple, iid)) in keys.iter().enumerate() {
            let (actual_bucket, actual, actual_iid) = postings.at(row);
            assert_eq!(actual_bucket, bucket);
            assert_eq!(actual_iid.iid, iid.iid);
            assert_eq!(actual.compare(tuple), Ordering::Equal);
            if row > 0 {
                assert_eq!(postings.at(row - 1).1.compare(actual), Ordering::Less);
            }
        }
        assert_eq!(postings.encode(&[], b"suffix").unwrap(), encoded);
    }

    #[test]
    fn an_aligned_leaf_borrows_its_text_from_the_encoded_buffer() {
        let cells = [Atom::Text("value".into())];
        let keys = [(
            Bucket {
                level: 64,
                start: 0,
            },
            Tuple::Owned(&cells),
            AddressRef {
                iid: Iid::MIN,
                key: &[],
            },
        )];
        let budget = test_budget();
        let encoded = Postings::build(&keys, &budget).unwrap().encode(&[], &[]).unwrap();
        let aligned = Buffer::from_slice_ref(&encoded);
        struct Aligned(Buffer);
        impl AsRef<[u8]> for Aligned {
            fn as_ref(&self) -> &[u8] {
                self.0.as_slice()
            }
        }
        let bytes = Bytes::from_owner(Aligned(aligned));
        let raw = Buffer::from(bytes.clone());
        let charge = budget.reserve(raw.len()).unwrap();
        let (backing, owner) = rtdb_columnar::ipc::fund_ipc_body(&raw, charge, None);
        let (postings, _) = Postings::decode(backing, owner.as_ref(), 64, &budget).unwrap();
        let AtomRef::Text(value) = postings.at(0).1.cell(0) else {
            panic!("expected text");
        };
        let start = (value.as_ptr() as usize)
            .checked_sub(bytes.as_ptr() as usize)
            .unwrap();
        assert_eq!(
            bytes.get(start..start + value.len()),
            Some(b"value".as_slice())
        );
        assert_eq!(postings.heap_bytes_excluding(owner.as_ref()), postings.metadata_bytes());
        drop((postings, backing, owner));
        assert_eq!(budget.used_bytes(), 0);
    }
}
