#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statistics_step;
#[path = "statistics_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statistics_w46_step;

use statistics_w46_step::{ScalarSummary, names_children};
use statistics_step::Count;

use rtdb_storage_encoding::ordered::StructFields;
use std::{collections::BTreeMap, ops::Range, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float64Array, Int32Array, Int64Array,
    ListArray, RecordBatch, RunArray, StringArray, StructArray, TimestampMicrosecondArray, UnionArray,
    types::{Int16Type, Int32Type, Int64Type, RunEndIndexType},
};
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, BooleanBufferBuilder, Buffer, NullBuffer, NullBufferBuilder,
    OffsetBuffer, ScalarBuffer,
};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_columnar::{Cells, Raw};
use rtdb_storage_encoding::id::StatsSeed;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use crate::{
    batch::event_columns::{EventColumn, checks_time, column_named, marks_redaction, optional_summary},
    bloom::BloomFilter, list_ends::ListEnds, metadata::element_place::{file_place, moved_child, summary_index},
};

enum Mask {
    All,
    Span(Range<usize>),
    Selected { offset: usize, rows: BooleanBuffer },
}

impl Mask {
    fn span(&self, len: usize) -> Range<usize> {
        match self {
            Self::All => 0..len,
            Self::Span(span) => span.clone(),
            Self::Selected { offset, rows } => *offset..statistics_step::absolute_row(*offset, rows.len()),
        }
    }

    fn rows(&self, len: usize) -> impl Iterator<Item = usize> + '_ {
        let (span, selected) = match self {
            Self::Selected { offset, rows } => {
                (0..0, Some(rows.set_indices().map(move |row| statistics_step::absolute_row(*offset, row))))
            }
            _ => (self.span(len), None),
        };
        span.chain(selected.into_iter().flatten())
    }

    /// Whether the mask keeps `row`, a row of its span.
    fn keeps(&self, row: usize) -> bool {
        match self {
            Self::Selected { offset, rows } => rows.value(statistics_step::relative_row(row, *offset)),
            _ => true,
        }
    }

    fn count_in(&self, span: Range<usize>) -> usize {
        match self {
            Self::Selected { offset, rows } => {
                let start = statistics_step::relative_row(span.start, *offset);
                rows.inner().count_set_bits_offset(rows.offset() + start, span.len())
            }
            _ => span.len(),
        }
    }

    fn with_parent_validity(&self, array: &dyn Array) -> Option<Self> {
        let Some(validity) = array.nulls().filter(|validity| statistics_step::parent_has_nulls(validity.null_count())) else {
            // An explicit selection keeps unreferenced dense union child slots out of the fold.
            return matches!(self, Self::All).then(|| Self::Span(0..array.len()));
        };
        let span = self.span(array.len());
        let valid = validity.inner().slice(span.start, span.len());
        let rows = match self {
            Self::Selected { rows, .. } => rows & &valid,
            _ => valid,
        };
        Some(Self::Selected { offset: span.start, rows })
    }
}

#[derive(Default)]
struct Statistics {
    flavours: StructFields<Flavour>,
    /// The ends of the numbers of a kind, as [`crate::page_bounds::number_bounds`] gives them.
    numeric: BTreeMap<&'static str, Option<(u64, u64)>>,
    bytes_seen: bool,
    bloom: Option<BloomFilter>,
    byte_bounds: Option<ByteBounds>,
}

pub use crate::key_bound::{BYTE_BOUND_PREFIX, ByteBounds, byte_bound_prefix, byte_bounds_admit, byte_bounds_contain, byte_bounds_meet};

fn byte_cell<'a>(cells: &Cells<'a>, row: usize) -> Result<Option<&'a [u8]>> { Ok(cells.get(row)?.and_then(Raw::as_bytes)) }

enum Flavour {
    Presence,
    Child(i32),
    Children(Vec<i32>),
    Bounds(Option<f64>, Option<f64>),
    Bytes(Option<BloomFilter>, Option<ByteBounds>),
}

struct ColumnSummary {
    name: String,
    root: bool,
    count: i64,
    flavours: StructFields<Flavour>,
}

impl ColumnSummary {
    /// Whether a reader of this summary finds bounds that enclose `times`, in microseconds.
    fn encloses(&self, times: &[i64]) -> bool {
        let (least, most) = match self.flavours.get("date-times") {
            Some(Flavour::Bounds(least, most)) => (*least, *most),
            _ => (None, None),
        };
        crate::page_instants::enclosed(
            least.and_then(|seconds| instant_bound(seconds, true)),
            most.and_then(|seconds| instant_bound(seconds, false)),
            times,
        )
    }
}

/// The instant that a stored bound of `date-times` stands for, widened outward by more than the rounding of its seconds.
/// None where the bound is not finite.
pub(crate) fn instant_bound(seconds: f64, lower: bool) -> Option<Timestamp> {
    if !seconds.is_finite() { return None; }
    let epsilon = seconds.abs() * f64::EPSILON * 4.0 + 0.000001;
    let micros = (seconds + if lower { -epsilon } else { epsilon }) * 1_000_000.0;
    Some(Timestamp(if lower { micros.floor() as i64 } else { micros.ceil() as i64 }))
}

impl crate::metadata::LeafStatistics<'_> {
    /// The bounds of the leaf's times. Reads skip pages by them, and a rewrite holds the rows to them.
    pub fn times(&self) -> crate::LeafTimes {
        let least = |name| self.root_column(name).and_then(|column| column.min_timestamp());
        let most = |name| self.root_column(name).and_then(|column| column.max_timestamp());
        crate::LeafTimes {
            least_valid_from: least("_valid_from"), most_valid_to: most("_valid_to"),
            least_system_from: least("_system_from"), most_system_from: most("_system_from"),
        }
    }
}

/// Which byte-backed columns get a value bloom — every one, or only a root `_iid` — and the seed they hash under.
#[derive(Clone, Copy)]
pub(crate) struct Blooms { pub all: bool, pub seed: StatsSeed }

pub(crate) fn page_statistics(batch: &RecordBatch, blooms: Blooms, base: i32) -> Result<StructArray> {
    let columns = event_statistics(batch, blooms, base)?;
    build_statistics(&columns)
}

pub(crate) fn has_child_offsets(columns: &StructArray) -> bool {
    columns.fields().iter().any(|field| names_children(field.name()))
}

/// `columns` with every child place moved by `distance`.
pub(crate) fn offset_page_children(columns: &StructArray, distance: i32) -> Result<StructArray> {
    let shift = |index: i32| moved_child(index, distance).ok_or_else(|| invalid("Statistics child offset overflow"));
    let arrays = columns.fields().iter().zip(columns.columns()).map(|(field, array)| -> Result<ArrayRef> {
        if !names_children(field.name()) { return Ok(Arc::clone(array)); }
        if let Some(children) = array.as_any().downcast_ref::<Int32Array>() {
            let values = children.iter().map(|index| index.map(shift).transpose()).collect::<Result<Int32Array>>()?;
            return Ok(Arc::new(values));
        }
        if let Some(children) = array.as_any().downcast_ref::<ListArray>() {
            let DataType::List(field) = array.data_type() else { return Err(invalid("Statistics children are not a list")) };
            let indices = downcast::<Int32Array>(children.values().as_ref())?;
            let values = indices.values().iter().copied().map(shift).collect::<Result<Vec<_>>>()?;
            let children = ListArray::try_new(field.clone(), children.offsets().clone(),
                Arc::new(Int32Array::from(values)), children.nulls().cloned()).map_err(invalid)?;
            return Ok(Arc::new(children));
        }
        Ok(Arc::clone(array))
    }).collect::<Result<Vec<_>>>()?;
    StructArray::try_new(columns.fields().clone(), arrays, columns.nulls().cloned()).map_err(invalid)
}

pub fn columns_for_event_page(batch: &RecordBatch, calculate_blooms: bool, seed: StatsSeed) -> Result<Vec<Value>> {
    event_statistics(batch, Blooms { all: calculate_blooms, seed }, 0)?.into_iter().map(column_value).collect()
}

fn event_statistics(batch: &RecordBatch, blooms: Blooms, base: i32) -> Result<Vec<ColumnSummary>> {
    let schema = batch.schema();
    let op_index = schema.index_of("op").map_err(invalid)?;
    let op = downcast::<UnionArray>(batch.column(op_index).as_ref())?;
    let DataType::Union(fields, _) = op.data_type() else { return Err(invalid("Missing event operation fields")); };
    let has_redacted = fields.iter().find(|(_, field)| field.name() == "redacted")
        .is_some_and(|(id, _)| op.type_ids().contains(&id));
    let mut output = Vec::new();
    write_event_headers(batch, blooms, base, has_redacted, &mut output)?;
    if let Some((id, field)) = fields.iter().find(|(_, field)| field.name() == "put") {
        let put = downcast::<StructArray>(op.child(id).as_ref())?;
        let DataType::Struct(fields) = field.data_type() else { return Err(invalid("Put operation must be a struct")); };
        for (index, field) in fields.iter().enumerate() { write_column(field, put.column(index).as_ref(), true, blooms, &Mask::All, &mut output, base, 0)?; }
    }
    Ok(output)
}

fn write_event_headers(
    batch: &RecordBatch, blooms: Blooms, base: i32, has_redacted: bool, output: &mut Vec<ColumnSummary>,
) -> Result<()> {
    let schema = batch.schema();
    for name in ["_iid", "_valid_from", "_valid_to", "_system_from", "_recency"] {
        let role = column_named(name);
        match schema.index_of(name) {
            Ok(index) => {
                let column = write_column(schema.field(index), batch.column(index).as_ref(), true, blooms, &Mask::All, output, base, 0)?;
                let summary = summary_index(column, base).and_then(|at| output.get_mut(at))
                    .ok_or_else(|| invalid("Statistics lost an event column"))?;
                check_event_summary(name, role, batch.column(index).as_ref(), summary, has_redacted)?;
            }
            Err(_) if optional_summary(role) => {}
            Err(error) => return Err(invalid(error)),
        }
    }
    Ok(())
}

fn check_event_summary(
    name: &str, role: EventColumn, array: &dyn Array, summary: &mut ColumnSummary, has_redacted: bool,
) -> Result<()> {
    if checks_time(role) {
        let times = downcast::<TimestampMicrosecondArray>(array)?;
        if !summary.encloses(times.values()) {
            return Err(invalid(format!("The bounds of {name} do not enclose the times of the page")));
        }
    }
    if marks_redaction(role, has_redacted) {
        summary.flavours.insert("redacted?".into(), Flavour::Presence);
    }
    Ok(())
}

pub fn column_metadata(field: &Field, array: &dyn Array, root: bool, calculate_blooms: bool, seed: StatsSeed, output: &mut Vec<Value>) -> Result<usize> {
    let blooms = Blooms { all: calculate_blooms, seed };
    let base = i32::try_from(output.len()).map_err(invalid)?;
    let mut columns = Vec::new();
    let index = write_column(field, array, root, blooms, &Mask::All, &mut columns, base, 0)?;
    output.extend(columns.into_iter().map(column_value).collect::<Result<Vec<_>>>()?);
    Ok(index as usize)
}

fn stored_count(field: &Field, array: &dyn Array, mask: &Mask) -> Result<i64> {
    let reader = rtdb_columnar::ColumnPresence::new(field)?;
    let ends = match field.data_type() { DataType::RunEndEncoded(ends, _) => Some(ends.data_type()), _ => None };
    Ok(match statistics_step::count_by(field.data_type() == array.data_type(), reader.uses_parent_validity(), ends) {
        Count::Validity => i64::try_from(validity_count(array, mask)).map_err(invalid)?,
        Count::Runs(width) => match width {
            DataType::Int16 => run_presence_count(downcast::<RunArray<Int16Type>>(array)?, mask, &reader)?,
            DataType::Int32 => run_presence_count(downcast::<RunArray<Int32Type>>(array)?, mask, &reader)?,
            DataType::Int64 => run_presence_count(downcast::<RunArray<Int64Type>>(array)?, mask, &reader)?,
            _ => return Err(invalid("Invalid run-end index width")),
        },
        Count::Cells => {
            let span = mask.span(array.len());
            let present = |row: usize| -> Result<bool> { Ok(mask.keeps(row) && reader.stored(array, row)? != rtdb_columnar::StoredCell::Absent) };
            i64::try_from(crate::page_bounds::count_present(span.start, span.end, present)?).map_err(invalid)?
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn write_column(field: &Field, array: &dyn Array, root: bool, blooms: Blooms, mask: &Mask,
    output: &mut Vec<ColumnSummary>, base: i32, depth: usize) -> Result<i32> {
    if !statistics_step::within_nesting(depth) { return Err(invalid("Column metadata nesting exceeds 128 levels")); }
    let mut statistics = Statistics::default();
    let with_bloom = statistics_step::needs_bloom(blooms.all, root, field.name() == "_iid");
    fold(field, array, mask, with_bloom, blooms, output, &mut statistics, base, depth)?;
    let count = match present_cells(field, array, mask) {
        Some(count) => i64::try_from(count).map_err(invalid)?,
        None => stored_count(field, array, mask)?,
    };
    for (name, ends) in statistics.numeric {
        let (least, most) = ends.map(|(least, most)| (f64::from_bits(least), f64::from_bits(most))).unzip();
        statistics.flavours.insert(name.into(), Flavour::Bounds(least, most));
    }
    if statistics.bytes_seen {
        statistics.flavours.insert("bytes".into(), Flavour::Bytes(statistics.bloom, statistics.byte_bounds));
    }
    let index = summary_place(output, base)?;
    output.push(ColumnSummary { name: field.name().clone(), root, count, flavours: statistics.flavours });
    Ok(index)
}

/// The place in the file that the next summary of `output` takes.
fn summary_place(output: &[ColumnSummary], base: i32) -> Result<i32> {
    file_place(output.len(), base)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_TRIE_METADATA, "Metadata child index overflow"))
}

fn column_value(column: ColumnSummary) -> Result<Value> {
    let mut fields = StructFields::from([
        ("col-name".into(), Value::Utf8(column.name)),
        ("root-col?".into(), Value::Bool(column.root)),
        ("count".into(), Value::I64(column.count)),
    ]);
    for (name, flavour) in column.flavours {
        let value = match flavour {
            Flavour::Presence => Value::Bool(true),
            Flavour::Child(index) => Value::I32(index),
            Flavour::Children(indices) => Value::list(indices.into_iter().map(Value::I32).collect()),
            Flavour::Bounds(min, max) => Value::Struct(StructFields::from([
                ("min".into(), min.map_or(Value::Null, Value::F64)),
                ("max".into(), max.map_or(Value::Null, Value::F64)),
            ])),
            Flavour::Bytes(bloom, bounds) => byte_value(bloom, bounds)?,
        };
        fields.insert(name, value);
    }
    Ok(Value::Struct(fields))
}

fn byte_value(bloom: Option<BloomFilter>, bounds: Option<ByteBounds>) -> Result<Value> {
    let bloom = bloom.map(|bloom| bloom.to_bytes()).transpose()?;
    let (min, max) = bounds.map_or((Value::Null, Value::Null), |bounds| {
        let (min, max) = bounds.into_parts();
        (Value::Binary(min), Value::Binary(max))
    });
    Ok(Value::Struct(StructFields::from([
        ("bloom".into(), bloom.map_or(Value::Null, Value::Binary)),
        ("min".into(), min),
        ("max".into(), max),
    ])))
}

fn child_lists<'a>(
    cells: impl ExactSizeIterator<Item = Option<&'a Flavour>> + Clone, nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let item = Arc::new(Field::new("$data$", DataType::Int32, false));
    let mut ends = ListEnds::none();
    let mut children = Vec::new();
    for cell in cells {
        let indices = match cell { Some(Flavour::Children(indices)) => indices.as_slice(), _ => &[] };
        children.extend_from_slice(indices);
        if !ends.push(indices.len()) { return Err(invalid("Statistics list offset overflow")); }
    }
    Ok(Arc::new(ListArray::try_new(item, OffsetBuffer::new(ScalarBuffer::from(ends.into_offsets())),
        Arc::new(Int32Array::from(children)), nulls).map_err(invalid)?))
}

fn numeric_bounds<'a>(
    cells: impl ExactSizeIterator<Item = Option<&'a Flavour>> + Clone, nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let mut fields = Vec::with_capacity(2);
    let mut children: Vec<ArrayRef> = Vec::with_capacity(2);
    for (lower, name) in [(true, "min"), (false, "max")] {
        let bound = |cell: &Flavour| match cell { Flavour::Bounds(min, max) => if lower { *min } else { *max }, _ => None };
        let nullable = cells.clone().flatten().any(|cell| bound(cell).is_none());
        fields.push(Field::new(name, DataType::Float64, nullable));
        children.push(Arc::new(Float64Array::from_iter(cells.clone().map(|cell| cell.and_then(bound)))));
    }
    Ok(Arc::new(StructArray::try_new(fields.into(), children, nulls).map_err(invalid)?))
}

fn byte_metadata<'a>(
    cells: impl ExactSizeIterator<Item = Option<&'a Flavour>> + Clone, nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let blooms = cells.clone().map(|cell| match cell {
        Some(Flavour::Bytes(bloom, _)) => bloom.as_ref(),
        _ => None,
    });
    let bound = |lower: bool| BinaryArray::from_iter(cells.clone().map(|cell| match cell {
        Some(Flavour::Bytes(_, Some(bounds))) => Some(if lower { bounds.parts().0 } else { bounds.parts().1 }),
        _ => None,
    }));
    let fields = vec![
        Field::new("bloom", DataType::Binary, true),
        Field::new("min", DataType::Binary, true),
        Field::new("max", DataType::Binary, true),
    ].into();
    let children: Vec<ArrayRef> = vec![Arc::new(build_blooms(blooms)?), Arc::new(bound(true)), Arc::new(bound(false))];
    let bytes = StructArray::try_new(fields, children, nulls).map_err(invalid)?;
    Ok(Arc::new(bytes))
}

fn flavour_array<'a>(
    cells: impl ExactSizeIterator<Item = Option<&'a Flavour>> + Clone, example: &Flavour,
) -> Result<(bool, ArrayRef)> {
    let nulls = || flavour_nulls(cells.clone());
    Ok(match example {
        Flavour::Presence => (cells.clone().any(|cell| cell.is_none()), Arc::new(BooleanArray::from_iter(
            cells.clone().map(|cell| cell.map(|_| true)),
        ))),
        Flavour::Child(_) => (true, Arc::new(Int32Array::from_iter(
            cells.clone().map(|cell| match cell { Some(Flavour::Child(index)) => Some(*index), _ => None }),
        ))),
        Flavour::Children(_) => (true, child_lists(cells.clone(), nulls())?),
        Flavour::Bounds(..) => (true, numeric_bounds(cells.clone(), nulls())?),
        Flavour::Bytes(..) => (true, byte_metadata(cells.clone(), nulls())?),
    })
}

fn flavour_nulls<'a>(cells: impl Iterator<Item = Option<&'a Flavour>> + Clone) -> Option<NullBuffer> {
    cells.clone().any(|cell| cell.is_none()).then(|| NullBuffer::from(cells.map(|cell| cell.is_some()).collect::<Vec<_>>()))
}

fn build_statistics(columns: &[ColumnSummary]) -> Result<StructArray> {
    let mut fields = vec![
        Field::new("col-name", DataType::Utf8, false),
        Field::new("root-col?", DataType::Boolean, false),
        Field::new("count", DataType::Int64, false),
    ];
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(columns.iter().map(|column| column.name.as_str()))),
        Arc::new(BooleanArray::from_iter(columns.iter().map(|column| Some(column.root)))),
        Arc::new(Int64Array::from_iter_values(columns.iter().map(|column| column.count))),
    ];
    let flavours: rtdb_storage_encoding::ordered::OrderedSet<&String> = columns.iter().flat_map(|column| column.flavours.keys()).collect();
    for name in flavours {
        let cells = || columns.iter().map(|column| column.flavours.get(name));
        let Some(example) = cells().flatten().next() else { continue };
        let (nullable, array) = flavour_array(cells(), example)?;
        fields.push(Field::new(name, array.data_type().clone(), nullable));
        arrays.push(array);
    }
    StructArray::try_new(fields.into(), arrays, None).map_err(invalid)
}

fn build_blooms<'a>(
    blooms: impl ExactSizeIterator<Item = Option<&'a BloomFilter>> + Clone,
) -> Result<BinaryArray> {
    let mut ends = ListEnds::none();
    let mut validity = NullBufferBuilder::new(blooms.len());
    for bloom in blooms.clone() {
        validity.append(bloom.is_some());
        if !ends.push(bloom.map_or(0, BloomFilter::serialized_size)) { return Err(invalid("Bloom metadata allocation overflow")); }
    }

    let mut values = vec![0u8; ends.total()];
    for (at, bloom) in blooms.enumerate() {
        if let Some(bloom) = bloom {
            let mut target = ends.place(at).and_then(|place| values.get_mut(place))
                .ok_or_else(|| invalid("Bloom metadata offsets pass its bytes"))?;
            bloom.write_bytes(&mut target)?;
            if !statistics_step::bloom_filled(target.len()) {
                return Err(invalid("Bloom metadata serialized size disagrees with its offset"));
            }
        }
    }
    BinaryArray::try_new(OffsetBuffer::new(ends.into_offsets().into()), Buffer::from_vec(values), validity.finish())
        .map_err(invalid)
}

fn visible_run_spans<R: RunEndIndexType>(
    runs: &RunArray<R>,
    rows: Range<usize>,
) -> (Range<usize>, impl Iterator<Item = Range<usize>> + '_) {
    let physical = if rows.is_empty() {
        0..0
    } else {
        runs.get_physical_index(rows.start)..runs.get_physical_index(statistics_step::last_row(rows.end)) + 1
    };
    let offset = runs.offset();
    let mut start = rows.start;
    let spans = runs.run_ends().values().iter().skip(physical.start).take(physical.len()).map(move |end| {
        let end = statistics_step::visible_end(end.as_usize(), offset, rows.end);
        let span = start..end;
        start = end;
        span
    });
    (physical, spans)
}

fn run_presence_count<R: RunEndIndexType>(
    runs: &RunArray<R>,
    mask: &Mask,
    reader: &rtdb_columnar::ColumnPresence<'_>,
) -> Result<i64> {
    let (_, spans) = visible_run_spans(runs, mask.span(runs.len()));
    let mut count = 0;
    for span in spans {
        let row = span.start;
        let selected = mask.count_in(span);
        if statistics_step::selected_run(selected) && reader.stored(runs, row)? != rtdb_columnar::StoredCell::Absent {
            count = statistics_step::add_present(count, selected);
        }
    }
    i64::try_from(count).map_err(invalid)
}

#[allow(clippy::too_many_arguments)]
fn fold(field: &Field, array: &dyn Array, mask: &Mask, with_bloom: bool, blooms: Blooms, output: &mut Vec<ColumnSummary>, statistics: &mut Statistics, base: i32, depth: usize) -> Result<()> {
    if !statistics_step::within_nesting(depth) { return Err(invalid("Column metadata nesting exceeds 128 levels")); }
    let mut children = ColumnFold { with_bloom, blooms, output, statistics, base, depth: depth + 1 };
    match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => children.fold_union(fields, downcast(array)?, mask),
        DataType::RunEndEncoded(ends, value) => children.fold_runs(ends, value, array, mask),
        DataType::Struct(fields) => children.fold_struct(field, fields, array, mask),
        DataType::List(element) => children.fold_list(field, element, downcast::<ListArray>(array)?.values()),
        DataType::FixedSizeList(element, _) => children.fold_list(field, element, downcast::<FixedSizeListArray>(array)?.values()),
        DataType::Null => Ok(()),
        _ => fold_scalar(field, array, mask, with_bloom, blooms, children.statistics),
    }
}

/// Children of a single column share its output positions and summary.
struct ColumnFold<'a> {
    with_bloom: bool,
    blooms: Blooms,
    output: &'a mut Vec<ColumnSummary>,
    statistics: &'a mut Statistics,
    base: i32,
    depth: usize,
}

impl ColumnFold<'_> {
    fn fold_union(&mut self, fields: &arrow_schema::UnionFields, union: &UnionArray, mask: &Mask) -> Result<()> {
        for (id, field) in fields.iter() {
            let child = union.child(id);
            let child_mask = match mask {
                Mask::All => Mask::All,
                Mask::Span(_) | Mask::Selected { .. } => {
                    let mut selected = BooleanBufferBuilder::new(child.len());
                    selected.append_n(child.len(), false);
                    for row in mask.rows(union.len()) {
                        if statistics_w46_step::selects_leg(union.type_id(row), id) {
                            selected.set_bit(union.value_offset(row), true);
                        }
                    }
                    Mask::Selected { offset: 0, rows: selected.finish() }
                }
            };
            fold(field, child.as_ref(), &child_mask, self.with_bloom, self.blooms, self.output, self.statistics, self.base, self.depth)?;
        }
        Ok(())
    }

    fn fold_runs(&mut self, ends: &Field, value: &Field, array: &dyn Array, mask: &Mask) -> Result<()> {
        match ends.data_type() {
            DataType::Int16 => self.fold_run_values::<Int16Type>(value, array, mask),
            DataType::Int32 => self.fold_run_values::<Int32Type>(value, array, mask),
            DataType::Int64 => self.fold_run_values::<Int64Type>(value, array, mask),
            _ => Err(invalid("Invalid run-end index width")),
        }
    }

    fn fold_run_values<R: RunEndIndexType>(&mut self, value: &Field, array: &dyn Array, mask: &Mask) -> Result<()> {
        let runs = downcast::<RunArray<R>>(array)?;
        let (physical, spans) = visible_run_spans(runs, mask.span(runs.len()));
        let child_mask = match mask {
            Mask::Selected { .. } => Mask::Selected {
                offset: physical.start,
                rows: spans.map(|span| statistics_step::selected_run(mask.count_in(span))).collect(),
            },
            Mask::All | Mask::Span(_) => Mask::Span(physical),
        };
        fold(value, runs.values().as_ref(), &child_mask, self.with_bloom, self.blooms, self.output, self.statistics, self.base, self.depth)
    }

    fn fold_struct(&mut self, field: &Field, fields: &arrow_schema::Fields, array: &dyn Array, mask: &Mask) -> Result<()> {
        let values = downcast::<StructArray>(array)?;
        let selection = field.is_nullable().then(|| mask.with_parent_validity(array)).flatten();
        let child_mask = selection.as_ref().unwrap_or(mask);
        let children = fields.iter().enumerate().map(|(index, field)| {
            write_column(field, values.column(index).as_ref(), false, self.blooms, child_mask, self.output, self.base, self.depth)
        }).collect::<Result<Vec<_>>>()?;
        self.statistics.flavours.insert("struct".into(), Flavour::Children(children));
        Ok(())
    }

    fn fold_list(&mut self, field: &Field, element: &Field, values: &ArrayRef) -> Result<()> {
        let child = write_column(element, values.as_ref(), false, self.blooms, &Mask::All, self.output, self.base, self.depth)?;
        let set = field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY).is_some_and(|name| name == rtdb_columnar::ExtensionType::Set.name());
        let name = if set { "set" } else { "list" };
        // Two list legs share a name. Only their combined count covers both element summaries.
        let child = match self.statistics.flavours.get(name) {
            Some(Flavour::Child(first)) => {
                let elements = |index: i32| summary_index(index, self.base).and_then(|at| self.output.get(at)).map(|column| column.count)
                    .ok_or_else(|| invalid("Statistics lost a list element column"));
                let count = statistics_w46_step::combined_count(elements(*first)?, elements(child)?);
                let merged = summary_place(self.output, self.base)?;
                self.output.push(ColumnSummary { name: element.name().clone(), root: false, count, flavours: StructFields::default() });
                merged
            }
            _ => child,
        };
        self.statistics.flavours.insert(name.into(), Flavour::Child(child));
        Ok(())
    }
}

fn fold_scalar(field: &Field, array: &dyn Array, mask: &Mask, with_bloom: bool, blooms: Blooms, statistics: &mut Statistics) -> Result<()> {
    let ty = rtdb_columnar::from_field(field)?;
    if ty == LogicalType::Nothing { return Ok(()); }
    let extension = field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY).and_then(|name| rtdb_columnar::ExtensionType::from_name(name));
    let summary = statistics_w46_step::scalar_summary(
        matches!(field.data_type(), DataType::Boolean | DataType::Interval(_)),
        matches!(extension, Some(rtdb_columnar::ExtensionType::Oid | rtdb_columnar::ExtensionType::RegClass | rtdb_columnar::ExtensionType::RegProc | rtdb_columnar::ExtensionType::Interval)),
        matches!(field.data_type(), DataType::Utf8 | DataType::Binary | DataType::FixedSizeBinary(_)),
    );
    match summary {
        ScalarSummary::Presence => {
            let mono = match &ty { LogicalType::Maybe(value) => value.as_ref(), value => value };
            statistics.flavours.insert(rtdb_columnar::leg_name(mono)?, Flavour::Presence);
            Ok(())
        }
        ScalarSummary::Bytes => fold_bytes(array, mask, with_bloom, blooms, statistics),
        ScalarSummary::Number => fold_number(field, array, mask, statistics),
    }
}

fn fold_bytes(array: &dyn Array, mask: &Mask, with_bloom: bool, blooms: Blooms, statistics: &mut Statistics) -> Result<()> {
    statistics.bytes_seen = true;
    let cells = single_cells(array)?;
    let span = mask.span(array.len());
    let cell = |row: usize| -> Result<Option<&[u8]>> {
        if !mask.keeps(row) || array.is_null(row) { return Ok(None); }
        // A cell left out would let a read skip a page that holds it.
        byte_cell(&cells, row)?.map(Some).ok_or_else(|| invalid("Metadata array and field disagree"))
    };
    statistics.byte_bounds = crate::page_bounds::byte_bounds(statistics.byte_bounds.take(), span.start, span.end, cell)?;
    if with_bloom {
        let bloom = statistics.bloom.get_or_insert_with(BloomFilter::default);
        bloom.insert_byte_cells(&cells, mask.rows(array.len()), blooms.seed)?;
    }
    Ok(())
}

fn fold_number(field: &Field, array: &dyn Array, mask: &Mask, statistics: &mut Statistics) -> Result<()> {
    let group = match field.data_type() {
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => "date-times",
        DataType::Time32(_) | DataType::Time64(_) => "times-of-day",
        DataType::Duration(_) => "durations",
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 | DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => "numbers",
        _ => return Err(Anomaly::from_code(crate::errors::METADATA_FLAVOUR, format!("Unsupported column metadata type: {:?}", field.data_type()))),
    };
    let bounds = statistics.numeric.entry(group).or_default();
    let cells = single_cells(array)?;
    let scale = rtdb_storage_encoding::decimal_arrow::decimal_field_parameters(field)?.map_or(0, |parameters| parameters.scale);
    let span = mask.span(array.len());
    let cell = |row: usize| -> Result<Option<u64>> {
        if !mask.keeps(row) || array.is_null(row) { return Ok(None); }
        let number = cells.get(row)?.and_then(|raw| raw.as_double(cells.kind(), scale));
        // A cell left out would let a read skip a page that holds it.
        number.map(|number| Some(number.to_bits())).ok_or_else(|| invalid("Metadata array and field disagree"))
    };
    *bounds = crate::page_bounds::number_bounds(*bounds, span.start, span.end, cell)?;
    Ok(())
}

/// Counts selected cells whose logical presence depends only on the array's validity bitmap.
fn present_cells(field: &Field, array: &dyn Array, mask: &Mask) -> Option<usize> {
    let data_type = array.data_type();
    let flat = data_type.is_primitive() || matches!(data_type, DataType::Boolean | DataType::Utf8 | DataType::Binary | DataType::FixedSizeBinary(_));
    let list = matches!(data_type, DataType::List(_) | DataType::FixedSizeList(_, _));
    if !statistics_step::validity_suffices(flat, list, field.data_type() == data_type, !field.metadata().is_empty()) { return None; }
    Some(validity_count(array, mask))
}

fn validity_count(array: &dyn Array, mask: &Mask) -> usize {
    match mask {
        Mask::All => statistics_step::valid_cells(array.len(), array.null_count()),
        _ if !statistics_step::parent_has_nulls(array.null_count()) => mask.count_in(mask.span(array.len())),
        _ => mask.rows(array.len()).filter(|row| array.is_valid(*row)).count(),
    }
}

fn single_cells(array: &dyn Array) -> Result<Cells<'_>> { Cells::open(array)?.ok_or_else(|| invalid("Metadata array and field disagree")) }
fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(|| invalid("Metadata array and field disagree")) }
fn invalid(error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_COLUMN_METADATA, error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int16Array, cast::AsArray};
    use arrow_schema::UnionFields;

    #[test]
    fn only_child_places_move_with_the_leaf() {
        for name in ["list", "set", "struct", "count", "List", "sets", "structure", ""] {
            let field = Arc::new(Field::new(name, DataType::Int32, true));
            let places: ArrayRef = Arc::new(Int32Array::from(vec![Some(3), None]));
            let columns = StructArray::from(vec![(field, places)]);
            let moves = matches!(name, "list" | "set" | "struct");
            assert_eq!(has_child_offsets(&columns), moves, "{name}");
            let shifted = offset_page_children(&columns, 4).unwrap();
            let values = downcast::<Int32Array>(shifted.column(0).as_ref()).unwrap();
            assert_eq!(values.value(0), if moves { 7 } else { 3 }, "{name}");
            assert!(values.is_null(1));
        }
    }

    #[test]
    fn a_reader_finds_bounds_that_enclose_the_times_at_both_ends_of_time() {
        for time in [i64::MIN, i64::MIN + 1, -(1 << 53) - 1, -1, 0, 1, 1_700_000_000_123_457, (1 << 62) + 1, i64::MAX - 1, i64::MAX] {
            let seconds = time as f64 / 1e6;
            assert!(crate::page_instants::enclosed(instant_bound(seconds, true), instant_bound(seconds, false), &[time]), "{time}");
        }
        let summary = |least, most| ColumnSummary {
            name: "_valid_to".into(), root: true, count: 2,
            flavours: StructFields::from([("date-times".into(), Flavour::Bounds(Some(least), Some(most)))]),
        };
        assert!(summary(1.0, 9.0).encloses(&[1_000_000, 9_000_000]));
        assert!(!summary(1.0, 8.0).encloses(&[1_000_000, 9_000_000]));
        assert!(!summary(2.0, 9.0).encloses(&[1_000_000, 9_000_000]));
    }

    #[test]
    fn sliced_runs_keep_logical_counts_and_exact_float_bounds_at_every_width() {
        let values = Float64Array::from(vec![
            Some(-100.0), Some(-0.0), None, Some(f64::NAN), Some(0.0), Some(100.0),
        ]);
        macro_rules! check_width {
            ($width:ty, $ends:ty) => {{
                let ends = <$ends>::from(vec![4, 9, 14, 18, 22, 26]);
                let runs = RunArray::<$width>::try_new(&ends, &values).unwrap();
                let field = Field::new("encoded", runs.data_type().clone(), false);
                for (start, len, count, bound) in [
                    (7, 5, 2, Some(-0.0f64)),
                    (13, 8, 7, Some(f64::NAN)),
                    (26, 0, 0, None),
                ] {
                    let mut columns = Vec::new();
                    column_metadata(&field, &runs.slice(start, len), true, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut columns).unwrap();
                    assert_eq!(columns[0].field("count"), Some(&Value::I64(count)));
                    let numbers = columns[0].field("numbers").unwrap();
                    for name in ["min", "max"] {
                        let actual = match numbers.field(name).unwrap() {
                            Value::F64(number) => Some(number.to_bits()),
                            Value::Null => None,
                            value => panic!("Unexpected numeric bound {value:?}"),
                        };
                        assert_eq!(actual, bound.map(f64::to_bits));
                    }
                }
            }};
        }
        check_width!(Int16Type, Int16Array);
        check_width!(Int32Type, Int32Array);
        check_width!(Int64Type, Int64Array);
    }

    #[test]
    fn a_page_of_keys_carries_their_least_and_greatest_prefix() {
        let long = vec![b'k'; BYTE_BOUND_PREFIX + 8];
        let keys = BinaryArray::from(vec![Some(&b"m"[..]), None, Some(&b"c"[..]), Some(long.as_slice())]);
        let field = Field::new("_id", DataType::Binary, true);
        let mut columns = Vec::new();
        column_metadata(&field, &keys, true, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut columns).unwrap();
        let leaf = crate::metadata::LeafColumns::new(columns);
        let statistics = leaf.statistics().unwrap();
        let bounds = statistics.root_column("_id").unwrap().byte_bounds().unwrap();
        assert_eq!(bounds, (&b"c"[..], &b"m"[..]));

        let mut columns = Vec::new();
        column_metadata(&field, &BinaryArray::from(vec![Some(long.as_slice())]), true, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut columns).unwrap();
        let leaf = crate::metadata::LeafColumns::new(columns);
        let statistics = leaf.statistics().unwrap();
        let (min, max) = statistics.root_column("_id").unwrap().byte_bounds().unwrap();
        assert_eq!((min.len(), max.len()), (BYTE_BOUND_PREFIX, BYTE_BOUND_PREFIX));
        assert!(byte_bounds_meet((min, max), &long, &[]), "a key longer than the prefix still meets its own page");
    }

    #[test]
    fn a_key_range_meets_only_the_pages_whose_bounds_it_overlaps() {
        let page = (&b"c"[..], &b"m"[..]);
        assert!(byte_bounds_meet(page, b"a", b"d"));
        assert!(byte_bounds_meet(page, b"m", b""));
        assert!(byte_bounds_meet(page, b"a", b"c\0"));
        assert!(!byte_bounds_meet(page, b"a", b"c"), "the high key is exclusive");
        assert!(!byte_bounds_meet(page, b"m\0", b"z"));
        assert!(!byte_bounds_meet(page, b"n", b""));
    }

    #[test]
    fn nested_masks_select_run_values_and_active_union_slots() {
        let fields = UnionFields::try_new([3, 7], [
            Field::new("utf8", DataType::Utf8, false),
            Field::new("i64", DataType::Int64, false),
        ]).unwrap();
        let union = UnionArray::try_new(
            fields, vec![3, 3, 7, 3, 3].into(), Some(vec![0, 1, 0, 2, 3].into()),
            vec![
                Arc::new(StringArray::from(vec!["left", "first", "second", "right", "unreferenced"])),
                Arc::new(Int64Array::from(vec![999])),
            ],
        ).unwrap();
        let runs = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![3, 6, 9, 12, 15]), &union)
            .unwrap().slice(2, 11);
        let wrap = |name: &str, child: ArrayRef, nullable, nulls| {
            let fields = vec![Field::new(name, child.data_type().clone(), nullable)].into();
            StructArray::try_new(fields, vec![child], nulls).unwrap()
        };
        let inner = wrap("encoded", Arc::new(runs), false, Some(
            vec![true, true, false, true, true, true, true, true, false, true, true].into(),
        ));
        let required = wrap("inner", Arc::new(inner), true, None);
        let outer = wrap("required", Arc::new(required), false, Some(
            vec![false, true, true, true, false, false, false, true, true, false, false].into(),
        ));
        let field = Field::new("outer", outer.data_type().clone(), true);
        let mut columns = Vec::new();
        column_metadata(&field, &outer, true, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut columns).unwrap();

        let encoded = &columns[0];
        assert_eq!(encoded.field("col-name"), Some(&Value::Utf8("encoded".into())));
        assert_eq!(encoded.field("count"), Some(&Value::I64(3)));
        assert_eq!(encoded.field("numbers").unwrap().field("max"), Some(&Value::Null));
        let mut bloom = BloomFilter::default();
        for value in ["first", "second"] {
            bloom.insert_value(&Value::Utf8(value.into()), rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32])).unwrap();
        }
        assert_eq!(encoded.field("bytes").unwrap().field("bloom"), Some(&Value::Binary(bloom.to_bytes().unwrap())));
    }

    #[test]
    fn null_free_nullable_structs_still_exclude_unreferenced_union_values() {
        let fields = UnionFields::try_new([3], [Field::new("i64", DataType::Int64, false)]).unwrap();
        let union = UnionArray::try_new(
            fields, vec![3].into(), Some(vec![1].into()), vec![Arc::new(Int64Array::from(vec![999, 7]))],
        ).unwrap();
        let child = Field::new("selected", union.data_type().clone(), false);
        let array = StructArray::try_new(vec![child].into(), vec![Arc::new(union)], None).unwrap();
        let mut columns = Vec::new();
        for (nullable, max) in [(true, 7.0), (false, 999.0)] {
            let field = Field::new("root", array.data_type().clone(), nullable);
            columns.clear();
            column_metadata(&field, &array, true, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut columns).unwrap();
            assert_eq!(columns[0].field("numbers").unwrap().field("max"), Some(&Value::F64(max)));
        }
    }

    #[test]
    fn typed_bloom_values_preserve_portable_bytes_and_distinct_absences() {
        let mut bloom = BloomFilter::default();
        bloom.insert_hashes(1, 1);
        let columns: Vec<_> = [
            None, Some(None), Some(Some(BloomFilter::default())), Some(Some(bloom)), None,
        ].into_iter().enumerate().map(|(index, bloom)| ColumnSummary {
            name: index.to_string(),
            root: true,
            count: 0,
            flavours: bloom.into_iter().map(|bloom| ("bytes".into(), Flavour::Bytes(bloom, None))).collect(),
        }).collect();
        let page = build_statistics(&columns).unwrap();
        let bytes = page.column_by_name("bytes").unwrap().as_struct();
        let binary = bytes.column(0).as_binary::<i32>();
        let empty = [58, 48, 0, 0, 0, 0, 0, 0];
        let populated = [58, 48, 0, 0, 1, 0, 0, 0, 0, 0, 4, 0, 16, 0, 0, 0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0];

        assert!(bytes.is_null(0));
        assert!(bytes.is_valid(1));
        assert!(binary.is_null(0));
        assert!(binary.is_null(1));
        assert!(binary.is_valid(2));
        assert!(binary.is_valid(3));
        assert!(bytes.is_null(4));
        assert!(binary.is_null(4));
        assert_eq!(binary.value_offsets(), &[0, 0, 0, 8, 34, 34]);
        assert_eq!(binary.value(2), &empty);
        assert_eq!(binary.value(3), &populated);

        let values = columns.into_iter().map(column_value).collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(values[0].field("bytes"), None);
        assert_eq!(values[1].field("bytes").unwrap().field("bloom"), Some(&Value::Null));
        assert_eq!(values[2].field("bytes").unwrap().field("bloom"), Some(&Value::Binary(empty.to_vec())));
        assert_eq!(values[3].field("bytes").unwrap().field("bloom"), Some(&Value::Binary(populated.to_vec())));
    }

    #[test]
    fn decimal_statistics_handle_full_scale_without_exponent_sized_allocation() {
        for (scale, expected) in [(i32::MIN, f64::NEG_INFINITY), (i32::MAX, -0.0)] {
            let value = Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new((-123i128).to_be_bytes().to_vec(), 3, scale, 128).unwrap());
            let field = rtdb_columnar::to_field("d", &value.logical_type()).unwrap();
            let array = rtdb_columnar::copy_array(&value.logical_type(), &[value]).unwrap();
            let mut columns = Vec::new();
            column_metadata(&field, array.as_ref(), true, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut columns).unwrap();
            let Value::Struct(column) = &columns[0] else { panic!("Expected column metadata"); };
            let Value::Struct(numbers) = &column["numbers"] else { panic!("Expected numeric statistics"); };
            let Value::F64(min) = numbers["min"] else { panic!("Expected the minimum"); };
            assert_eq!(min.to_bits(), expected.to_bits());
        }
    }
    #[test]
    fn date_millisecond_statistics_floor_to_the_containing_day() {
        let millis = arrow_array::Date64Array::from(vec![-86_400_001, -86_400_000, -1, 0, 86_400_001]);
        let days = arrow_array::Date32Array::from(vec![-2, -1, -1, 0, 1]);
        let seconds = |array: &dyn Array, row| {
            let cells = single_cells(array).unwrap();
            cells.get(row).unwrap().unwrap().as_double(cells.kind(), 0).unwrap()
        };
        for (row, day) in [-2.0, -1.0, -1.0, 0.0, 1.0].into_iter().enumerate() {
            assert_eq!((seconds(&millis, row), seconds(&days, row)), (day * 86_400.0, day * 86_400.0));
        }
    }
}

#[cfg(test)]
mod float_list_tests {
    use super::*;
    use arrow_array::{Float32Array, builder::{FixedSizeListBuilder, Float32Builder}};
    use rtdb_scalar::truth::Relation;
    use std::sync::Arc;

    #[test]
    fn ambiguous_set_union_preserves_presence_and_bloom_metadata_bytes() {
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::UnionFields;
        use rtdb_storage_encoding::logical::{ListKind, ScalarType};
        use crate::metadata::{LeafColumns, MetadataFile, MetadataNode};

        let float = LogicalType::Scalar(ScalarType::F32);
        let set = |element| LogicalType::List { kind: ListKind::Set, element: Box::new(element) };
        let with_nulls = set(float.clone().maybe()).maybe();
        let plain = set(float);
        let first = rtdb_columnar::to_field("other", &with_nulls).unwrap();
        let second = rtdb_columnar::to_field("set", &plain).unwrap();
        let text = Field::new("text", DataType::Utf8, true);
        assert!(rtdb_columnar::ColumnPresence::new(&first).unwrap().uses_parent_validity());
        let union_fields = UnionFields::try_new([3, 5, 7], [first, second, text]).unwrap();
        let sets = rtdb_columnar::copy_array(&with_nulls, &[Value::Set(vec![Value::Null, Value::F32(-0.0)]), Value::Null]).unwrap();
        let more_sets = rtdb_columnar::copy_array(&plain, &[Value::Set(vec![Value::F32(3.0)])]).unwrap();
        let texts = Arc::new(arrow_array::StringArray::from(vec![Some("word"), None]));
        let union = UnionArray::try_new(union_fields, ScalarBuffer::from(vec![3, 7, 5, 3, 7]),
            Some(ScalarBuffer::from(vec![0, 0, 0, 1, 1])), vec![sets, more_sets, texts]).unwrap();
        let field = Field::new("payload", union.data_type().clone(), false);
        let mut actual = Vec::new();
        column_metadata(&field, &union, true, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut actual).unwrap();
        let scalar_count = (0..union.len()).filter(|&row| {
            !matches!(rtdb_columnar::read_value(&field, &union, row).unwrap(), Value::Null | Value::Undefined)
        }).count();
        assert_eq!(scalar_count, 3);
        let mut bloom = BloomFilter::default();
        bloom.insert_value(&Value::Utf8("word".into()), rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32])).unwrap();
        bloom.insert_value(&Value::Null, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32])).unwrap();
        let mut expected = actual.clone();
        let Value::Struct(root) = expected.last_mut().unwrap() else { unreachable!() };
        root.insert("count".into(), Value::I64(scalar_count as i64));
        let word = Value::Binary(b"word".to_vec());
        root.insert("bytes".into(), Value::Struct(StructFields::from([
            ("bloom".into(), Value::Binary(bloom.to_bytes().unwrap())), ("min".into(), word.clone()), ("max".into(), word),
        ])));
        let ipc = |columns| MetadataFile::from_nodes(vec![
            MetadataNode::Leaf { data_page_index: 0, columns: LeafColumns::new(columns) },
        ], false).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        assert_eq!(ipc(actual), ipc(expected));
    }

    #[test]
    fn a_presence_shortcut_requires_the_same_layout_and_run_width() {
        let width = Some(DataType::Int64);
        assert!(matches!(statistics_step::count_by(false, true, width.clone()), Count::Cells));
        assert!(matches!(statistics_step::count_by(false, false, width.clone()), Count::Cells));
        assert!(matches!(statistics_step::count_by(true, true, width.clone()), Count::Validity));
        assert!(matches!(statistics_step::count_by(true, false, width), Count::Runs(DataType::Int64)));
        assert!(matches!(statistics_step::count_by::<DataType>(true, false, None), Count::Cells));
        assert!(statistics_step::within_nesting(128));
        assert!(!statistics_step::within_nesting(129));
    }

    #[test]
    fn an_iid_gets_a_bloom_even_when_optional_blooms_are_omitted() {
        let seed = StatsSeed::from_subkey(&[0x5a; 32]);
        let array = BinaryArray::from(vec![Some(&b"abc"[..])]);
        for (root, all, name, expected) in [
            (true, false, "_iid", true), (false, false, "_iid", false),
            (true, false, "value", false), (false, true, "value", true),
        ] {
            let mut summaries = Vec::new();
            let field = Field::new(name, DataType::Binary, false);
            let index = column_metadata(&field, &array, root, all, seed, &mut summaries).unwrap();
            let bloom = summaries[index].field("bytes").unwrap().field("bloom").unwrap();
            assert_eq!(matches!(bloom, Value::Binary(_)), expected);
        }
    }

    #[test]
    fn float_list_presence_uses_parent_validity_and_selection() {
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let values = Arc::new(Float32Array::from(vec![Some(1.0), None, Some(2.0), Some(3.0)]));
        let list = FixedSizeListArray::try_new(item, 2, values, Some(vec![true, false].into())).unwrap();
        let field = Field::new("embedding", list.data_type().clone(), true);
        assert_eq!(present_cells(&field, &list, &Mask::All), Some(1));
        let selected = Mask::Selected { offset: 0, rows: vec![false, true].into() };
        assert_eq!(present_cells(&field, &list, &selected), Some(0));

        let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), 2);
        builder.values().append_null();
        builder.values().append_null();
        builder.append(false);
        let nulls = builder.finish();
        let field = Field::new("embedding", nulls.data_type().clone(), true);
        assert_eq!(present_cells(&field, &nulls, &Mask::All), Some(0));
    }

    #[test]
    fn byte_bounds_contain_is_sound_for_short_and_truncated_prefixes() {
        let long = vec![b'k'; BYTE_BOUND_PREFIX + 8];
        let longer_after = [vec![b'k'; BYTE_BOUND_PREFIX], b"zzz".to_vec()].concat();
        let bounds = (&b"c"[..], &b"m"[..]);
        assert!(byte_bounds_contain(bounds, b"c"));
        assert!(byte_bounds_contain(bounds, b"h"));
        assert!(byte_bounds_contain(bounds, b"m"));
        assert!(!byte_bounds_contain(bounds, b""));
        assert!(!byte_bounds_contain(bounds, b"b"));
        assert!(!byte_bounds_contain(bounds, b"ma"));
        assert!(byte_bounds_contain((&long[..BYTE_BOUND_PREFIX], &long[..BYTE_BOUND_PREFIX]), &long));
        assert!(byte_bounds_contain((&long[..BYTE_BOUND_PREFIX], &long[..BYTE_BOUND_PREFIX]), &longer_after));
        assert!(!byte_bounds_contain((&long[..BYTE_BOUND_PREFIX], &long[..BYTE_BOUND_PREFIX]), b"j"));
    }

    #[test]
    fn byte_bounds_admit_every_accepted_value_and_little_else() {
        let long = |tail: &[u8]| [&[b'k'; BYTE_BOUND_PREFIX][..], tail].concat();
        let values = [
            vec![], vec![0], vec![0, 0], b"k".to_vec(), vec![b'k'; BYTE_BOUND_PREFIX - 1], long(b""), long(b"\0"), long(b"a"), long(b"z"),
            b"l".to_vec(), vec![0xff; BYTE_BOUND_PREFIX + 1],
        ];
        for first in &values {
            for second in &values {
                let bounds = ByteBounds::with(Some(ByteBounds::with(None, first)), second);
                for named in &values {
                    for (relation, accepts) in [
                        (Relation::Lt, <[u8]>::lt as fn(&[u8], &[u8]) -> bool), (Relation::LtEq, <[u8]>::le),
                        (Relation::Gt, <[u8]>::gt), (Relation::GtEq, <[u8]>::ge), (Relation::Eq, <[u8]>::eq), (Relation::NotEq, <[u8]>::ne),
                    ] {
                        let accepted = [first, second].iter().any(|value| accepts(value, named));
                        let admitted = byte_bounds_admit(bounds.parts(), relation, named);
                        assert!(admitted || !accepted, "{relation:?} {named:?} over {first:?} and {second:?}");
                        // Two bounds cannot say that the value between them, or any other one, is missing.
                        if !matches!(relation, Relation::Eq | Relation::NotEq)
                            && [first, second, named].iter().all(|value| value.len() < BYTE_BOUND_PREFIX) { assert_eq!(admitted, accepted); }
                    }
                }
            }
        }
    }
}
