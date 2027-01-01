use crate::element_place;
mod run_encoding;
pub mod iid_path;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod metadata_step;

use metadata_step::AssemblyMode;

use rtdb_storage_encoding::ordered::StructFields;
use std::{collections::{BTreeMap, BTreeSet}, io::{Cursor, Read, Seek, SeekFrom, Write}, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Int32Array, ListArray, NullArray, RecordBatch, StructArray,
    TimestampMicrosecondArray, UnionArray, builder::BooleanBuilder,
};
use arrow_buffer::{NullBuffer, NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit as ArrowTimeUnit, UnionFields, UnionMode};
use rtdb_columnar::{ArrowCell, copy_nullable_cells, copy_selected_cells};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_storage_encoding::id::StatsSeed;
use {rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{logical::{LogicalType, TimeUnit}, value::Value}};

use crate::row_times::{merged, Extremes, RowTimes};
use crate::{
    batch::EventBatch,
    held::Held,
    list_ends::ListEnds,
    ipc::{ArrowFile, PageDecoder},
    page_directory::PageDirectory,
    run_index::{self, PointDirectory, PointNode, RunIndexRef, StatisticsReader, one_parent::OneParent, page_leaves::PageLeaves},
    statistics::Blooms,
};
use rtdb_ipc::inspect_file_reserved;

const PAGE_DIRECTORY: &str = "rtdb.page_directory";
/// The file's column sketches: by column name, the union over its pages of [`crate::hll::from_event_batch`].
const COLUMN_SKETCHES: &str = "rtdb.column_sketches";

pub use crate::statistics::{BYTE_BOUND_PREFIX, byte_bound_prefix, byte_bounds_admit, byte_bounds_contain, byte_bounds_meet, column_metadata, columns_for_event_page};

#[derive(Clone, Debug, PartialEq)]
pub enum MetadataNode {
    Nil,
    IidBranch(Vec<Option<usize>>),
    RecencyBranch(Vec<(Timestamp, usize)>),
    Leaf { data_page_index: usize, columns: LeafColumns },
}

#[derive(Clone)]
pub struct LeafColumns(Arc<LeafSource>);
enum LeafSource {
    Decoded(Vec<Value>),
    Page(StructArray, Arc<Vec<[u8; 16]>>, usize),
    Stored { field: Arc<Field>, columns: ArrayRef, offset: usize, statistics: Option<StoredStatistics> },
}

struct StoredStatistics {
    field: Arc<Field>,
    records: ArrayRef,
    rows: std::ops::Range<usize>,
}
impl LeafColumns {
    pub(crate) fn physical_iids(&self) -> Result<&[[u8; 16]]> {
        match self.0.as_ref() {
            LeafSource::Page(_, physical, _) => Ok(physical),
            LeafSource::Decoded(_) | LeafSource::Stored { .. } => Err(invalid("A new run requires the physical page IIDs")),
        }
    }

    /// The summaries of one page, whose children count from the first of them.
    pub fn new(columns: Vec<Value>) -> Self { Self(Arc::new(LeafSource::Decoded(columns))) }

    /// The place that this leaf's children count from: that of its first summary in the file it was made for.
    fn base(&self) -> usize {
        match self.0.as_ref() {
            LeafSource::Decoded(_) => 0,
            LeafSource::Page(_, _, base) => *base,
            LeafSource::Stored { statistics: Some(stats), .. } => stats.rows.start,
            LeafSource::Stored { field, columns, offset, .. } => ArrowCell { field, array: columns.as_ref(), row: *offset }
                .sequence_range().map_or(0, |(_, _, rows)| rows.start),
        }
    }

    pub fn values(&self) -> Result<std::borrow::Cow<'_, [Value]>> {
        match self.0.as_ref() {
            LeafSource::Decoded(columns) => Ok(std::borrow::Cow::Borrowed(columns)),
            LeafSource::Page(page, _, _) => {
                let field = Field::new("$data$", page.data_type().clone(), false);
                let reader = rtdb_columnar::ColumnReader::new(&field)?;
                let values = (0..page.len()).map(|row| {
                    let Value::Struct(mut fields) = reader.read(page, row)? else { return Err(invalid("Column metadata must be a struct")); };
                    fields.retain(|_, value| !matches!(value, Value::Null));
                    Ok(Value::Struct(fields))
                }).collect::<Result<_>>()?;
                Ok(std::borrow::Cow::Owned(values))
            }
            LeafSource::Stored { field, columns, offset, .. } => match rtdb_columnar::read_value(field, columns.as_ref(), *offset)? {
                Value::List(values) => Ok(std::borrow::Cow::Owned(values.into_values())),
                _ => Err(damaged("Metadata leaf has no columns")),
            },
        }
    }
}
/// A leaf's column statistics borrowed by the scan.
pub struct LeafStatistics<'a>(StatisticsSource<'a>);
enum StatisticsSource<'a> {
    Values { values: std::borrow::Cow<'a, [Value]>, base: usize },
    /// Direct rows of a measured page or a stored struct, whose children count from `base`.
    Records { records: &'a StructArray, rows: std::ops::Range<usize>, base: usize },
    Arrow { field: &'a Field, records: &'a dyn Array, rows: std::ops::Range<usize> },
}

impl<'a> StatisticsSource<'a> {
    fn stored(field: &'a Field, records: &'a dyn Array, rows: std::ops::Range<usize>) -> Self {
        // Check the whole parent once. A masked or encoded parent still needs per-cell resolution.
        if let Some(records) = records.as_any().downcast_ref::<StructArray>()
            && field.data_type() == records.data_type() && !field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY)
            && rows.end <= records.len() && records.null_count() == 0
        {
            return Self::Records { records, base: rows.start, rows };
        }
        Self::Arrow { field, records, rows }
    }
}

#[derive(Clone, Copy)]
enum StatisticCell<'a> { Value(&'a Value), Arrow(ArrowCell<'a>), Record(&'a StructArray, usize) }

#[derive(Clone, Copy)]
pub struct ColumnStatistics<'a>(StatisticCell<'a>);

impl LeafColumns {
    pub fn statistics(&self) -> Result<LeafStatistics<'_>> {
        match self.0.as_ref() {
            LeafSource::Page(records, _, base) => return Ok(LeafStatistics(StatisticsSource::Records {
                records, rows: 0..records.len(), base: *base,
            })),
            LeafSource::Stored { statistics: Some(stats), .. } => {
                return Ok(LeafStatistics(StatisticsSource::stored(&stats.field, stats.records.as_ref(), stats.rows.clone())));
            }
            LeafSource::Stored { field, columns, offset, .. } => {
                let cell = ArrowCell { field, array: columns.as_ref(), row: *offset };
                if let Some((field, records, rows)) = cell.sequence_range()
                    && metadata_step::can_use_arrow_statistics(
                        cell.sequence_kind() == Some(rtdb_storage_encoding::logical::ListKind::List),
                        records.data_type() == field.data_type(),
                        typed_statistics_layout(field),
                    ) {
                    return Ok(LeafStatistics(StatisticsSource::stored(field, records, rows)));
                }
            }
            LeafSource::Decoded(_) => {}
        }
        self.values().map(|values| LeafStatistics(StatisticsSource::Values { values, base: self.base() }))
    }
}

impl LeafStatistics<'_> {
    /// The bounds of the leaf's times. Reads skip pages by them, and a rewrite holds the rows to them.
    pub fn times(&self) -> crate::LeafTimes {
        let (mut from, mut to, mut system) = (None, None, None);
        for (_, name, column) in self.column_entries() {
            let slot = match name {
                Some("_valid_from") => &mut from,
                Some("_valid_to") => &mut to,
                Some("_system_from") => &mut system,
                _ => continue,
            };
            if slot.is_none() && column.flag("root-col?") == Some(true) {
                *slot = Some(column);
                if from.is_some() && to.is_some() && system.is_some() { break; }
            }
        }
        crate::LeafTimes {
            least_valid_from: from.and_then(ColumnStatistics::min_timestamp),
            most_valid_to: to.and_then(ColumnStatistics::max_timestamp),
            least_system_from: system.and_then(ColumnStatistics::min_timestamp),
            most_system_from: system.and_then(ColumnStatistics::max_timestamp),
        }
    }

    fn len(&self) -> usize {
        match &self.0 {
            StatisticsSource::Records { rows, .. } | StatisticsSource::Arrow { rows, .. } => rows.len(),
            StatisticsSource::Values { values, .. } => values.len(),
        }
    }

    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// The rows of the page, by the count of their identifiers, which each row has.
    pub fn rows(&self) -> Option<i64> { self.root_column("_iid").and_then(|iid| iid.count()) }

    fn base_offset(&self) -> usize {
        match &self.0 {
            StatisticsSource::Records { base, .. } | StatisticsSource::Values { base, .. } => *base,
            StatisticsSource::Arrow { rows, .. } => rows.start,
        }
    }

    fn column_at(&self, position: usize) -> Option<ColumnStatistics<'_>> {
        if position >= self.len() { return None; }
        Some(ColumnStatistics(match &self.0 {
            StatisticsSource::Arrow { field, records, rows, .. } => StatisticCell::Arrow(ArrowCell {
                field, array: *records, row: rows.start + position,
            }),
            StatisticsSource::Records { records, rows, .. } => StatisticCell::Record(records, rows.start + position),
            StatisticsSource::Values { values, .. } => StatisticCell::Value(values.get(position)?),
        }))
    }

    fn direct_names(&self) -> Option<(&arrow_array::StringArray, usize)> {
        let StatisticsSource::Records { records, rows, .. } = &self.0 else { return None };
        let (index, field) = records.fields().find("col-name")?;
        if !metadata_step::direct_name_field(
            field.data_type() == &DataType::Utf8, field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY),
        ) {
            return None;
        }
        let names = records.column(index).as_any().downcast_ref::<arrow_array::StringArray>()?;
        Some((names, metadata_step::name_span(rows.start, rows.end, names.len())?))
    }

    fn column_entries(&self) -> impl Iterator<Item = (usize, Option<&str>, ColumnStatistics<'_>)> {
        let names = self.direct_names();
        (0..self.len()).filter_map(move |position| {
            let column = self.column_at(position)?;
            let name = match names {
                Some((names, start)) => {
                    let row = start + position;
                    names.is_valid(row).then(|| names.value(row))
                }
                None => column.name(),
            };
            Some((position, name, column))
        })
    }

    pub fn named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = ColumnStatistics<'a>> {
        self.column_entries().filter_map(move |(_, found, column)| (found == Some(name)).then_some(column))
    }

    pub fn root_column(&self, name: &str) -> Option<ColumnStatistics<'_>> { self.placed_root(name).map(|(_, column)| column) }

    fn placed_root(&self, name: &str) -> Option<(usize, ColumnStatistics<'_>)> {
        self.column_entries().find_map(|(position, found, column)| {
            (found == Some(name) && column.flag("root-col?") == Some(true)).then_some((position, column))
        })
    }

    /// Resolves the element column summary of a root list or set column (such as `_units`), if one summary covers every
    /// element. A column that holds both lists and sets has two, and neither says what the other holds.
    ///
    /// A writer puts the summary of a column directly behind that of its last child. Some rebuilt files hold every place of
    /// a leaf moved by one distance, and then a place can name another column's summary. The last child tells that
    /// distance, so a column whose last child stands elsewhere answers nothing.
    pub fn list_element_column(&self, name: &str) -> Option<ColumnStatistics<'_>> {
        let (position, column) = self.placed_root(name)?;
        let (list, set) = (column.child_index("list"), column.child_index("set"));
        let last = column.last_child(list.max(set))?;
        self.column_at(element_place::element_place(position, self.base_offset(), last, list, set)?)
    }

    /// Whether a column other than `_iid`, whose bloom every leaf carries, carries one: whether the leaf's writer
    /// calculated blooms, as a leaf rebuilt in its place does.
    pub fn has_blooms(&self) -> bool {
        self.column_entries().any(|(_, name, column)| name != Some("_iid") && column.bloom().is_some())
    }

    pub fn has_redacted_assertions(&self) -> bool {
        self.root_column("_system_from").and_then(|column| column.flag("redacted?")) == Some(true)
    }
}

impl<'a> StatisticCell<'a> {
    fn field(self, name: &str) -> Option<Self> {
        match self {
            Self::Value(value) => value.field(name).map(Self::Value),
            Self::Arrow(cell) => cell.structure()?.find(|child| child.field.name() == name).map(Self::Arrow),
            Self::Record(records, row) => {
                let (index, field) = records.fields().iter().enumerate().find(|(_, field)| field.name() == name)?;
                Some(Self::Arrow(ArrowCell { field, array: records.column(index).as_ref(), row }))
            }
        }
    }

    fn any_field(self, mut test: impl FnMut(&str, Self) -> bool) -> bool {
        match self {
            Self::Value(Value::Struct(fields)) => fields.iter().any(|(name, value)| test(name, Self::Value(value))),
            Self::Value(_) => false,
            Self::Arrow(cell) => cell.structure().is_some_and(|mut children| children.any(|child| test(child.field.name(), Self::Arrow(child)))),
            Self::Record(records, row) => records.fields().iter().zip(records.columns())
                .any(|(field, array)| test(field.name(), Self::Arrow(ArrowCell { field, array: array.as_ref(), row }))),
        }
    }

    /// An unreadable cell counts as present, so it can never prove that a kind is missing.
    fn is_present(self) -> bool {
        match self {
            Self::Value(value) => !matches!(value, Value::Null | Value::Undefined),
            Self::Arrow(cell) => !cell.is_null().unwrap_or(false),
            Self::Record(..) => true,
        }
    }

    fn primitive<A: Array + 'static>(self) -> Option<(&'a A, usize)> {
        let Self::Arrow(cell) = self else { return None; };
        let ArrowCell { field, array, row } = cell.physical().ok()?;
        if field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) || array.is_null(row) { return None; }
        Some((array.as_any().downcast_ref()?, row))
    }
}

impl<'a> ColumnStatistics<'a> {
    fn name(self) -> Option<&'a str> {
        match self.0.field("col-name")? {
            StatisticCell::Value(Value::Utf8(name)) => Some(name),
            cell => cell.primitive::<arrow_array::StringArray>().map(|(values, row)| values.value(row)),
        }
    }

    pub fn flag(self, field: &str) -> Option<bool> {
        match self.0.field(field)? {
            StatisticCell::Value(Value::Bool(value)) => Some(*value),
            cell => cell.primitive::<arrow_array::BooleanArray>().map(|(values, row)| values.value(row)),
        }
    }

    pub fn count(self) -> Option<i64> {
        match self.0.field("count")? {
            StatisticCell::Value(Value::I64(value)) => Some(*value),
            cell => cell.primitive::<arrow_array::Int64Array>().map(|(values, row)| values.value(row)),
        }
    }

    /// The column's `numbers`, `date-times`, `times-of-day` or `durations` on the page, on the summary's scale.
    pub fn numeric(self, flavour: &str) -> Held<f64> {
        self.kind(flavour, self.bound(flavour, "min").zip(self.bound(flavour, "max")))
    }

    /// The column's byte-backed values on the page, as their prefixes of `BYTE_BOUND_PREFIX` bytes.
    pub fn bytes(self) -> Held<&'a [u8]> { self.kind("bytes", self.byte_bounds()) }

    /// What the summary says of a kind with the kind's recorded `bounds`, by the verified rule
    /// [`kind_summary::kind_held`](crate::kind_summary::kind_held): a summary that records some kind records them all.
    fn kind<B>(self, flavour: &str, bounds: Option<(B, B)>) -> Held<B> {
        crate::kind_summary::kind_held(
            self.count() == Some(0),
            self.0.field(flavour).is_some_and(StatisticCell::is_present),
            self.any_kind(|_| true),
            bounds,
        )
    }

    /// Whether the column may hold a value of the kind on the page.
    pub fn may_hold(self, flavour: &str) -> bool { !matches!(self.kind::<()>(flavour, None), Held::Absent) }

    /// Whether every value of the column on the page is of one kind, so that the kind's summary covers all of them.
    pub fn holds_only(self, flavour: &str) -> bool { !self.any_kind(|kind| kind != flavour) }

    fn any_kind(self, mut test: impl FnMut(&str) -> bool) -> bool {
        self.0.any_field(|name, cell| {
            !metadata_step::is_stat_metadata_field(
                name == "col-name", name == "root-col?", name == "count", name == "redacted?",
            ) && test(name) && cell.is_present()
        })
    }

    pub fn bound(self, flavour: &str, key: &str) -> Option<f64> {
        match self.0.field(flavour)?.field(key)? {
            StatisticCell::Value(Value::F64(value)) => Some(*value),
            cell => cell.primitive::<arrow_array::Float64Array>().map(|(values, row)| values.value(row)),
        }
    }

    /// Timestamp bound rounded down from the stored floating-point seconds.
    pub fn min_timestamp(self) -> Option<Timestamp> {
        self.timestamp_bound("min", true)
    }

    /// Timestamp bound rounded up from the stored floating-point seconds.
    pub fn max_timestamp(self) -> Option<Timestamp> {
        self.timestamp_bound("max", false)
    }

    fn timestamp_bound(self, key: &str, lower: bool) -> Option<Timestamp> {
        crate::statistics::instant_bound(self.bound("date-times", key)?, lower)
    }

    /// The least and greatest prefix of the column's values on the page; see `statistics::byte_bounds_meet`.
    pub fn byte_bounds(self) -> Option<(&'a [u8], &'a [u8])> {
        let bytes = self.0.field("bytes")?;
        let bound = |key: &str| match bytes.field(key)? {
            StatisticCell::Value(Value::Binary(value)) => Some(value.as_slice()),
            cell => cell.primitive::<arrow_array::BinaryArray>().map(|(values, row)| values.value(row)),
        };
        Some((bound("min")?, bound("max")?))
    }

    pub fn bloom(self) -> Option<&'a [u8]> {
        match self.0.field("bytes")?.field("bloom")? {
            StatisticCell::Value(Value::Binary(value)) => Some(value),
            cell => cell.primitive::<arrow_array::BinaryArray>().map(|(values, row)| values.value(row)),
        }
    }

    pub fn child_index(self, flavour: &str) -> Option<i32> {
        match self.0.field(flavour)? {
            StatisticCell::Value(Value::I32(index)) => Some(*index),
            cell => cell.primitive::<arrow_array::Int32Array>().map(|(values, row)| values.value(row)),
        }
    }

    /// The greatest place among the children's summaries. `None` where a child may be missing from them: a struct
    /// without fields hides the fields of another one before it.
    fn last_child(self, element: Option<i32>) -> Option<i32> {
        fn greatest(mut places: impl Iterator<Item = Option<i32>>) -> Option<i32> {
            let first = places.next()??;
            places.try_fold(first, |last, place| Some(metadata_step::later_child(last, place?)))
        }
        if !self.any_kind(|kind| kind == "struct") { return element; }
        let last = match self.0.field("struct")? {
            StatisticCell::Value(Value::List(places)) => greatest(places.iter().map(|place| match place.as_ref() {
                Value::I32(place) => Some(*place),
                _ => None,
            }))?,
            StatisticCell::Arrow(cell) => greatest(cell.sequence()?.map(|place| {
                StatisticCell::Arrow(place).primitive::<arrow_array::Int32Array>().map(|(values, row)| values.value(row))
            }))?,
            _ => return None,
        };
        Some(element.map_or(last, |element| metadata_step::later_child(element, last)))
    }
}

impl PartialEq for LeafColumns {
    fn eq(&self, other: &Self) -> bool { matches!((self.values(), other.values()), (Ok(left), Ok(right)) if *left == *right) }
}
impl std::fmt::Debug for LeafColumns {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.values() { Ok(columns) => columns.fmt(formatter), Err(error) => write!(formatter, "<undecodable: {error:?}>") }
    }
}

/// The page index of a data file. It has a root: [`Self::rooted`] makes every one, and a stored index without a root is an
/// [`UnrootedIndex`].
#[derive(Clone, Debug)]
pub struct MetadataFile {
    nodes: Vec<MetadataNode>,
    schema: SchemaRef,
    stored_bytes: usize,
}

/// A stored page index without a root. It leads to no page, although its data file can hold rows, so nobody can look for a
/// row in it. An erase must not stop at it, and reads each page of the data file by the place that the directory records.
#[derive(Clone, Debug)]
pub struct UnrootedIndex {
    schema: SchemaRef,
}

/// What a stored page index is read as.
pub enum StoredIndex {
    Rooted(MetadataFile),
    Unrooted(UnrootedIndex),
}

impl StoredIndex {
    /// The index, or the refusal of one without a root. Every reader but an erase asks here.
    pub fn rooted(self) -> Result<MetadataFile> {
        match self {
            Self::Rooted(file) => Ok(file),
            Self::Unrooted(_) => Err(unrooted()),
        }
    }
}

impl UnrootedIndex {
    pub fn page_directory(
        &self, reserve: impl FnOnce(usize) -> Result<Arc<MemoryReservation>>,
    ) -> Result<Option<(PageDirectory, PageDecoder)>> { directory_in(&self.schema, reserve) }
}

/// The refusal of a page index without a root. Every writer writes a root, over a file without a row too.
pub fn unrooted() -> Anomaly { damaged("The page index of a trie has no root") }

fn directory_in(
    schema: &SchemaRef, reserve: impl FnOnce(usize) -> Result<Arc<MemoryReservation>>,
) -> Result<Option<(PageDirectory, PageDecoder)>> {
    schema.metadata().get(PAGE_DIRECTORY).map(|encoded| PageDirectory::decode(encoded, reserve)).transpose()
}

pub struct OpenedMetadata {
    pub file: MetadataFile,
    pub point: Option<OpenedPointDirectory>,
    pub reservation: Arc<MemoryReservation>,
}

pub struct OpenedPointDirectory {
    pub directory: Arc<PointDirectory>,
    pub reservation: Arc<MemoryReservation>,
}

pub struct MetadataBuilder {
    nodes: Vec<MetadataNode>,
    column_count: usize,
    page_count: usize,
    row_count: i64,
    temporal: RowTimes,
    iids: Option<crate::IidPrefixRange>,
    /// The latest end of the rows below each of `nodes`, None where it has none or the file does not part its rows by it.
    ends: Vec<Option<i64>>,
    recency_branches: bool,
    blooms: Blooms,
    sketches: SketchFold,
}

/// Whether a builder folds its pages' column sketches into the file.
enum SketchFold {
    Off,
    Folding(BTreeMap<String, rtdb_storage_encoding::hll::Hll>),
}

struct LeafMetadata {
    columns: LeafColumns,
    rows: usize,
    temporal: RowTimes,
    iids: Option<crate::IidPrefixRange>,
    latest_end: Option<i64>,
}

fn page_metadata_reservation(page: &RecordBatch, sketched: bool) -> Result<usize> {
    let mut bytes = metadata_step::page_metadata_base_bytes(page.get_array_memory_size(), page.num_rows())
        .ok_or_else(|| invalid("Page metadata reservation overflow"))?;
    if sketched {
        bytes = bytes.checked_add(sketch_scratch(page)?).ok_or_else(|| invalid("Page metadata reservation overflow"))?;
    }
    let bloom_k_bytes = crate::bloom::BLOOM_K as usize * std::mem::size_of::<u32>();
    // Byte-backed arrays also use a buffer for sorting the positions that build a Bloom bitmap.
    for column in page.columns().iter().rev() {
        let root = column.to_data();
        let mut pending = Vec::new();
        let mut array = &root;
        loop {
            let is_byte_backed = matches!(array.data_type(), DataType::Utf8 | DataType::Binary | DataType::FixedSizeBinary(_));
            bytes = metadata_step::page_metadata_array_bytes(bytes, array.len(), is_byte_backed, bloom_k_bytes)
                .ok_or_else(|| invalid("Page metadata reservation overflow"))?;
            pending.extend(array.child_data());
            let Some(next) = pending.pop() else { break };
            array = next;
        }
    }
    Ok(bytes)
}

/// Allow two sets of registers for each put column while staging the page's updates.
fn sketch_scratch(page: &RecordBatch) -> Result<usize> {
    let Ok(op) = page.schema_ref().field_with_name("op") else { return Ok(0) };
    let DataType::Union(legs, _) = op.data_type() else { return Ok(0) };
    let Some((_, put)) = legs.iter().find(|(_, leg)| leg.name() == "put") else { return Ok(0) };
    let DataType::Struct(columns) = put.data_type() else { return Ok(0) };
    let register_bytes = rtdb_storage_encoding::hll::DEFAULT_REGISTER_COUNT * 4;
    columns.iter().try_fold(0usize, |bytes, column| {
        let entry = metadata_step::sketch_entry_bytes(column.name().len(), register_bytes)
            .ok_or_else(|| invalid("Page metadata reservation overflow"))?;
        bytes.checked_add(entry).ok_or_else(|| invalid("Page metadata reservation overflow"))
    })
}

fn retained_node_bytes(node: &MetadataNode) -> Result<usize> {
    let base = 512;
    match node {
        MetadataNode::Nil => Ok(base),
        MetadataNode::IidBranch(children) => children.capacity().checked_mul(std::mem::size_of::<Option<usize>>()).and_then(|bytes| bytes.checked_add(base)).ok_or_else(metadata_size),
        MetadataNode::RecencyBranch(children) => children.capacity().checked_mul(std::mem::size_of::<(Timestamp, usize)>()).and_then(|bytes| bytes.checked_add(base)).ok_or_else(metadata_size),
        MetadataNode::Leaf { columns, .. } => {
            let columns = match columns.0.as_ref() {
                LeafSource::Decoded(columns) => columns,
                LeafSource::Page(page, physical, _) => return physical.capacity().checked_mul(16)
                    .and_then(|bytes| bytes.checked_add(page.get_array_memory_size()))
                    .and_then(|bytes| bytes.checked_add(base)).ok_or_else(metadata_size),
                LeafSource::Stored { .. } => return Ok(base),
            };
            let unused = columns.capacity() - columns.len();
            let bytes = unused.checked_mul(std::mem::size_of::<Value>()).and_then(|bytes| bytes.checked_add(base)).ok_or_else(metadata_size)?;
            columns.iter().try_fold(bytes, |bytes, column| bytes.checked_add(column.retained_bytes()?).ok_or_else(metadata_size))
        }
    }
}

/// Count unique backing allocations. Decoded Arrow buffers can all be views of
/// the same IPC block, whose capacity would otherwise be counted for each view.
fn stored_column_bytes(columns: &ArrayRef) -> Result<usize> {
    let mut allocations = BTreeMap::new();
    let data = columns.to_data();
    let mut pending = vec![&data];
    let mut descriptors = 0usize;
    while let Some(array) = pending.pop() {
        let buffers = array.buffers();
        let size = std::mem::size_of::<ArrayData>() + std::mem::size_of_val(buffers);
        descriptors = descriptors.checked_add(size).ok_or_else(metadata_size)?;
        for buffer in buffers.iter().chain(array.nulls().map(NullBuffer::buffer)) {
            let extent = buffer.ptr_offset().checked_add(buffer.len()).ok_or_else(metadata_size)?;
            let capacity = buffer.capacity().max(extent);
            let retained = allocations.entry(buffer.data_ptr()).or_insert(0usize);
            *retained = (*retained).max(capacity);
        }
        pending.extend(array.child_data());
    }
    allocations.into_values().try_fold(descriptors, |bytes, capacity| {
        bytes.checked_add(capacity).ok_or_else(metadata_size)
    })
}

fn metadata_size() -> Anomaly { invalid("Metadata allocation exceeds addressable memory") }

impl MetadataBuilder {
    /// A file whose blooms, every byte-backed column's when `calculate_blooms` and a root `_iid`'s always, hash under `seed`.
    pub fn new(recency_branches: bool, calculate_blooms: bool, seed: StatsSeed) -> Self {
        Self { nodes: Vec::new(), column_count: 0, page_count: 0, row_count: 0,
            temporal: RowTimes::default(), iids: None, ends: Vec::new(), recency_branches,
            blooms: Blooms { all: calculate_blooms, seed }, sketches: SketchFold::Off }
    }

    /// This builder folding each page's column sketches into the file, as a compaction or rewrite output carries them.
    pub fn sketching(mut self) -> Self {
        self.sketches = SketchFold::Folding(BTreeMap::new());
        self
    }

    pub fn write_nil(&mut self) -> Result<usize> { self.push(MetadataNode::Nil, None) }

    pub fn write_iid_branch(&mut self, children: [Option<usize>; 4]) -> Result<usize> {
        let mut latest = None;
        for child in children.iter().flatten() { latest = crate::page_bounds::later_end(latest, self.latest_end(*child)?); }
        self.push(MetadataNode::IidBranch(children.to_vec()), latest)
    }

    fn latest_end(&self, child: usize) -> Result<Option<i64>> {
        validate_child(child, self.nodes.len())?;
        self.ends.get(child).copied().ok_or_else(|| invalid("Metadata has no end for a node"))
    }

    /// Parts rows by their ends. A read passes over a child from its `upper` on, so a child with a row that ends later is
    /// refused.
    pub fn write_recency_branch(&mut self, children: Vec<(Timestamp, usize)>) -> Result<usize> {
        if !metadata_step::recency_branch_allowed(self.recency_branches) { return Err(invalid("Recency branches require recency data")); }
        let (mut earlier, mut latest) = (None, None);
        for (upper, child) in &children {
            let end = self.latest_end(*child)?;
            if !crate::page_bounds::may_close(upper.0, end) { return Err(invalid("A recency ceiling lies before the end of a row below it")); }
            latest = crate::page_bounds::later_end(latest, end);
            if !metadata_step::recency_ceiling_nondecreasing(earlier.replace(upper.0), upper.0) { return Err(invalid("Recency ceilings must be nondecreasing")); }
        }
        self.push(MetadataNode::RecencyBranch(children), latest)
    }

    pub fn write_leaf(&mut self, batch: &RecordBatch) -> Result<usize> {
        let base = self.leaf_base(batch)?;
        self.write_event_leaf(&EventBatch::new(batch.clone())?, base)
    }

    fn leaf_base(&self, batch: &RecordBatch) -> Result<i32> {
        let base = i32::try_from(self.column_count).map_err(invalid)?;
        if !metadata_step::leaf_recency_matches(batch.schema_ref().index_of("_recency").is_ok(), self.recency_branches) {
            return Err(invalid("Data recency column does not match metadata schema"));
        }
        Ok(base)
    }

    fn write_event_leaf(&mut self, events: &EventBatch, base: i32) -> Result<usize> {
        let batch = events.arrow();
        let page = LeafMetadata::measure(events, self.recency_branches, self.blooms, base)?;
        let updates = match &self.sketches {
            SketchFold::Folding(sketches) => crate::hll::page_updates(batch, self.blooms.seed, sketches)?,
            SketchFold::Off => return self.append_leaf(page),
        };
        let index = self.append_leaf(page)?;
        if let SketchFold::Folding(sketches) = &mut self.sketches { sketches.extend(updates); }
        Ok(index)
    }

    fn append_leaf(&mut self, page: LeafMetadata) -> Result<usize> {
        let LeafSource::Page(records, _, _) = page.columns.0.as_ref() else { return Err(invalid("A new leaf requires page statistics")); };
        let (column_count, row_count) = metadata_step::append_leaf_counts(
            self.column_count, records.len(), self.row_count, page.rows, self.page_count,
        ).ok_or_else(|| invalid("Metadata column or row count overflow"))?;
        let index = self.push(MetadataNode::Leaf { data_page_index: self.page_count, columns: page.columns }, page.latest_end)?;
        self.column_count = column_count;
        self.page_count += 1;
        self.row_count = row_count;
        self.temporal = merged(self.temporal, page.temporal);
        self.iids = crate::IidPrefixRange::joined(self.iids, page.iids);
        Ok(index)
    }

    /// The returned reservation covers the retained leaf through serialization.
    pub fn write_leaf_reserved(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<(usize, Arc<MemoryReservation>)> {
        let reservation = memory.reserve(page_metadata_reservation(batch, self.is_sketching())?)?;
        let index = self.write_leaf(batch)?;
        self.settle_leaf(index, reservation)
    }

    /// Writes a leaf and summarizes its stored event headers under the same reservation.
    pub fn write_leaf_with_summary_reserved(
        &mut self,
        batch: &RecordBatch,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(usize, Arc<MemoryReservation>, Option<crate::trie::Summary>)> {
        let reservation = memory.reserve(page_metadata_reservation(batch, self.is_sketching())?)?;
        let events = EventBatch::new(batch.clone())?;
        let summary = events.summary(|header| {
            u64::try_from(header.position?.transaction.0).ok().map(rtdb_storage_encoding::coord::Version)
        })?;
        let base = self.leaf_base(events.arrow())?;
        let index = self.write_event_leaf(&events, base)?;
        let (index, reservation) = self.settle_leaf(index, reservation)?;
        Ok((index, reservation, summary))
    }

    fn settle_leaf(
        &self,
        index: usize,
        mut reservation: Arc<MemoryReservation>,
    ) -> Result<(usize, Arc<MemoryReservation>)> {
        let retained = retained_node_bytes(self.nodes.get(index).ok_or_else(|| invalid("Metadata has no node for its new leaf"))?)?;
        rtdb_ipc::funded::sole_grant(&mut reservation)?.settle_to(retained)?;
        Ok((index, reservation))
    }

    /// Admits schema construction and serialization for the accumulated metadata.
    pub fn serialization_bound(&self) -> Result<usize> {
        let held = match &self.sketches { SketchFold::Folding(sketches) => Some(sketches), SketchFold::Off => None };
        let sketches = held.into_iter().flatten().try_fold(0usize, |bytes, (name, sketch)| {
            let entry = metadata_step::serialization_sketch_bytes(name.len(), sketch.as_bytes().len()).ok_or_else(metadata_size)?;
            bytes.checked_add(entry).ok_or_else(metadata_size)
        })?;
        self.nodes.iter().try_fold(sketches.checked_add(65_536).ok_or_else(metadata_size)?, |bytes, node| {
            retained_node_bytes(node)?.checked_mul(8).and_then(|size| bytes.checked_add(size)).ok_or_else(metadata_size)
        })
    }

    fn is_sketching(&self) -> bool { matches!(self.sketches, SketchFold::Folding(_)) }

    /// The `iid` prefixes of every leaf written so far, `None` before any row: what the file's summary records.
    pub fn iid_prefixes(&self) -> Option<crate::IidPrefixRange> { self.iids }

    /// Refuses a file that would hide a row from its readers. They look for a row under `part`, the partition that names the
    /// file, and between the ends of its page's path, and they reach a page through the tree alone.
    pub fn require_placed(&self, part: &[u8]) -> Result<()> {
        let mut reached = 0usize;
        let mut pending: Vec<_> = self.nodes.len().checked_sub(1).map(|root| (root, Vec::new())).into_iter().collect();
        while let Some((node, path)) = pending.pop() {
            match self.nodes.get(node).ok_or_else(|| invalid("Metadata names a node it does not have"))? {
                MetadataNode::Nil => {}
                MetadataNode::Leaf { columns, .. } => {
                    if !crate::iid_bounds::page_placed(part, &path, columns.physical_iids()?) {
                        return Err(invalid("A page holds a row outside its place in the file"));
                    }
                    reached += 1;
                }
                branch => push_branch_children(branch, &path, &mut pending),
            }
        }
        if reached != self.page_count { return Err(invalid("A page of the file is not reached once from its root")); }
        Ok(())
    }

    pub fn finish(self, valid_time_grain_micros: i64) -> Result<(MetadataFile, crate::trie::proto::TrieMetadata)> {
        if !metadata_step::valid_time_grain_positive(valid_time_grain_micros) {
            return Err(invalid("Valid-time grain must be positive"));
        }
        let metadata = crate::trie::proto::TrieMetadata {
            data_format: None,
            temporal_metadata: (self.row_count > 0).then(|| crate::catalog_time::coarsened(self.temporal, valid_time_grain_micros)), row_count: Some(self.row_count),
        };
        let file = MetadataFile::from_nodes(self.nodes, self.recency_branches)?;
        let file = match &self.sketches {
            SketchFold::Folding(sketches) => file.with_sketch_bytes(sketches, rtdb_storage_encoding::hll::Hll::as_bytes)?,
            SketchFold::Off => file,
        };
        Ok((file, metadata))
    }

    fn push(&mut self, node: MetadataNode, latest_end: Option<i64>) -> Result<usize> {
        let index = self.nodes.len();
        i32::try_from(index).map_err(invalid)?;
        self.nodes.push(node);
        self.ends.push(latest_end);
        Ok(index)
    }
}

impl LeafMetadata {
    fn measure(events: &EventBatch, recency: bool, blooms: Blooms, base: i32) -> Result<Self> {
        let batch = events.arrow();
        let iids = events.iids()?;
        // A physical row contributes once, including every delete, erase and repeated version.
        let physical = crate::iid_block::of_page(events.len(), |row| iids.get(row).map(|iid| iid.0))?;
        let iids = crate::IidPrefixRange::of(&physical);
        let times = |name: &str| -> Result<&[i64]> {
            let index = batch.schema_ref().index_of(name).map_err(invalid)?;
            batch.column(index).as_any().downcast_ref::<TimestampMicrosecondArray>()
                .map(|array| array.values().as_ref()).ok_or_else(|| invalid("Event timestamp array type changed"))
        };
        let (valid_from, valid_to, system_from) = (times("_valid_from")?, times("_valid_to")?, times("_system_from")?);
        for (&lower, &upper) in valid_from.iter().zip(valid_to) {
            Interval::new(Timestamp(lower), Timestamp(upper))?;
        }
        let extremes = |times: &[i64]| {
            let (least, most) = crate::page_instants::extremes(times).unzip();
            Extremes { least, most }
        };
        let temporal = RowTimes {
            valid_from: extremes(valid_from), valid_to: extremes(valid_to), system_from: extremes(system_from),
        };
        let latest_end = if recency { crate::page_bounds::latest_end(times("_recency")?) } else { None };
        let columns = crate::statistics::page_statistics(batch, blooms, base)?;
        let base_offset = usize::try_from(base).map_err(invalid)?;
        Ok(Self { columns: LeafColumns(Arc::new(LeafSource::Page(columns, Arc::new(physical), base_offset))), rows: batch.num_rows(), temporal, iids, latest_end })
    }
}

/// The statistics suffix carries only the column sketches.
/// A schema that already has just that entry can share its entire metadata allocation.
fn sketch_metadata(source: &Schema) -> arrow_schema::Metadata {
    let metadata = source.metadata();
    let Some(sketches) = metadata.get(COLUMN_SKETCHES) else { return arrow_schema::Metadata::new() };
    if metadata_step::only_sketches(metadata.len()) { return metadata.clone(); }
    arrow_schema::Metadata::new().with(COLUMN_SKETCHES, sketches.clone())
}

struct SketchMap<'a, T>(&'a BTreeMap<String, T>, fn(&T) -> &[u8]);

impl<T> serde::Serialize for SketchMap<'_, T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(name, sketch)| (name, SketchText((self.1)(sketch)))))
    }
}

struct SketchText<'a>(&'a [u8]);

impl serde::Serialize for SketchText<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use base64::{display::Base64Display, engine::general_purpose::STANDARD};
        serializer.collect_str(&Base64Display::new(self.0, &STANDARD))
    }
}

#[derive(serde::Deserialize)]
#[serde(transparent)]
struct EncodedSketch<'a>(#[serde(borrow)] std::borrow::Cow<'a, str>);

impl MetadataFile {
    pub fn read(bytes: Arc<[u8]>) -> Result<Self> { Self::read_reader(Cursor::new(bytes)) }

    pub fn read_reader(reader: impl Read + Seek + Send + 'static) -> Result<Self> {
        Ok(Self::read_reserved(reader, None, &MemoryBudget::new(usize::MAX))?.file)
    }

    pub fn has_point_prefix(reader: &mut (impl Read + Seek)) -> Result<bool> {
        let mut magic = [0; 8];
        reader.seek(SeekFrom::Start(0)).map_err(unread)?;
        reader.read_exact(&mut magic).map_err(unread)?;
        reader.seek(SeekFrom::Start(0)).map_err(unread)?;
        Ok(run_index::has_magic(&magic))
    }

    pub fn read_reserved(
        reader: impl Read + Seek + Send + 'static, publication: Option<(&RunIndexRef, u64)>, memory: &Arc<MemoryBudget>,
    ) -> Result<OpenedMetadata> {
        Self::read_with_directory_cache(reader, publication, memory, |_| None)
    }

    pub fn read_with_directory_cache(
        mut reader: impl Read + Seek + Send + 'static,
        publication: Option<(&RunIndexRef, u64)>, memory: &Arc<MemoryBudget>,
        cache_directory: impl FnOnce(usize) -> Option<Arc<MemoryReservation>>,
    ) -> Result<OpenedMetadata> {
        let Some((length, opened)) = Self::read_point_directory(&mut reader, publication, memory, cache_directory)? else {
            return Self::read_plain_metadata(reader, memory);
        };
        let point = &opened.directory;
        let mut suffix = StatisticsReader::new(reader, point.statistics_offset(length)?).map_err(unread)?;
        let layout = inspect_file_reserved(&mut suffix, |bytes| memory.reserve(bytes)).map_err(stored)?;
        let mut reservation = memory.reserve(layout.full_allocation_bound()?.checked_add(point.metadata_inventory_bound()?).ok_or_else(metadata_size)?)?;
        let mut stats = ArrowFile::from_inspected_reader(suffix, None, layout).map_err(stored)?;
        if !metadata_step::single_batch_page_count(stats.page_count()) { return Err(damaged("Run statistics must contain exactly one Arrow record batch")); }
        let file = Self::from_run_statistics(stats.read_page(0).map_err(stored)?, point)?;
        drop(stats);
        rtdb_ipc::funded::sole_grant(&mut reservation)?.settle_to(file.stored_bytes())?;
        Ok(OpenedMetadata { file, point: Some(opened), reservation })
    }

    fn read_plain_metadata(mut reader: impl Read + Seek + Send + 'static, memory: &Arc<MemoryBudget>) -> Result<OpenedMetadata> {
        let layout = inspect_file_reserved(&mut reader, |bytes| memory.reserve(bytes)).map_err(stored)?;
        let mut reservation = memory.reserve(layout.full_allocation_bound()?)?;
        let file = Self::read_file(ArrowFile::from_inspected_reader(reader, None, layout).map_err(stored)?)?;
        rtdb_ipc::funded::sole_grant(&mut reservation)?.settle_to(file.stored_bytes())?;
        Ok(OpenedMetadata { file, point: None, reservation })
    }

    fn read_point_directory(
        reader: &mut (impl Read + Seek),
        publication: Option<(&RunIndexRef, u64)>, memory: &Arc<MemoryBudget>,
        cache_directory: impl FnOnce(usize) -> Option<Arc<MemoryReservation>>,
    ) -> Result<Option<(u64, OpenedPointDirectory)>> {
        let mut header = [0; 12];
        let length = if let Some((index, length)) = publication {
            // Verification checks the file size and leaves the reader at the first header byte.
            index.verify(reader, length)?;
            reader.read_exact(&mut header).map_err(unread)?;
            if !run_index::has_magic(&header) { return Err(damaged("Published run index lacks its point prefix")); }
            length
        } else {
            reader.seek(SeekFrom::Start(0)).map_err(unread)?;
            let (magic, size) = header.split_at_mut(8);
            reader.read_exact(magic).map_err(unread)?;
            if !run_index::has_magic(magic) {
                reader.seek(SeekFrom::Start(0)).map_err(unread)?;
                return Ok(None);
            }
            let length = reader.seek(SeekFrom::End(0)).map_err(unread)?;
            reader.seek(SeekFrom::Start(8)).map_err(unread)?;
            reader.read_exact(size).map_err(unread)?;
            length
        };
        let prefix_length = run_index::prefix_length(&header)?;
        if !metadata_step::point_prefix_matches_publication(publication.map(|(index, _)| index.prefix_length), prefix_length) {
            return Err(crate::errors::RUN_INDEX_PREFIX.because("Run index prefix differs from its publication"));
        }
        if !metadata_step::point_prefix_fits_file(prefix_length, length) { return Err(damaged("Run index has no statistics suffix")); }
        let _read = memory.reserve(prefix_length)?;
        let mut prefix = vec![0; prefix_length];
        let (head, rest) = prefix.split_first_chunk_mut::<12>().ok_or_else(|| damaged("Run index is shorter than its header"))?;
        *head = header;
        reader.read_exact(rest).map_err(unread)?;
        if let Some((index, length)) = publication { index.verify_prefix(&prefix, length)?; }
        let measured = run_index::PointPrefix::read(&prefix)?;
        let bound = measured.allocation_bound();
        let opening = memory.reserve(bound)?;
        let charge = match cache_directory(bound) { Some(cached) => cached, None => Arc::clone(&opening) };
        let directory = Arc::new(measured.decode(charge)?);
        Ok(Some((length, OpenedPointDirectory { directory, reservation: opening })))
    }

    fn from_run_statistics(batch: RecordBatch, point: &PointDirectory) -> Result<Self> {
        let schema = batch.schema_ref();
        let [field] = schema.fields().as_ref() else { return Err(damaged("Run statistics require one columns list")); };
        let columns = batch.column(0);
        let list = columns.as_any().downcast_ref::<ListArray>().ok_or_else(|| damaged("Run statistics column must be a list"))?;
        if !metadata_step::run_statistics_header_valid(
            field.name() == "columns", list.null_count(), batch.num_rows(), point.decoder.page_count(),
        ) {
            return Err(damaged("Run statistics must cover the leaves in topology order"));
        }
        let (nodes, recency) = build_run_stat_nodes(point, field, columns)?;
        verify_run_stat_leaf_counts(&nodes, point.nodes())?;
        let sketches = schema.metadata().get(COLUMN_SKETCHES);
        let stored_bytes = stored_column_bytes(columns)?
            .checked_add(point.metadata_inventory_bound()?)
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<MetadataFile>()))
            .and_then(|bytes| bytes.checked_add(sketches.map_or(0, String::capacity))).ok_or_else(metadata_size)?;
        let mut rooted = metadata_schema(field.as_ref().clone(), recency);
        Arc::make_mut(&mut rooted).metadata = sketch_metadata(schema);
        Self::rooted(nodes, rooted, stored_bytes).ok_or_else(unrooted)
    }

    /// The one maker of a file. None where `nodes` has no root.
    fn rooted(nodes: Vec<MetadataNode>, schema: SchemaRef, stored_bytes: usize) -> Option<Self> {
        (!nodes.is_empty()).then_some(Self { nodes, schema, stored_bytes })
    }

    /// The index that `file` holds. One without a root is refused.
    pub fn read_file(file: ArrowFile) -> Result<Self> { Self::read_index(file)?.rooted() }

    /// The index that `file` holds, with or without a root.
    pub fn read_index(mut file: ArrowFile) -> Result<StoredIndex> {
        if !metadata_step::single_batch_page_count(file.page_count()) { return Err(damaged("Trie metadata must contain exactly one Arrow record batch")); }
        let batch = file.read_page(0).map_err(stored)?;
        let index = batch.schema().index_of("nodes").map_err(|error| damaged(error.to_string()))?;
        let nodes = batch.column(index).as_any().downcast_ref::<UnionArray>().ok_or_else(|| damaged("Trie metadata nodes must be a union"))?;
        let DataType::Union(fields, _) = nodes.data_type() else { return Err(damaged("Missing metadata union schema")); };
        let typed_columns = has_typed_leaf_columns(fields);
        let decoded = (0..nodes.len()).map(|row| decode_union_node(nodes, fields, row, typed_columns)).collect::<Result<Vec<_>>>()?;
        require_one_tree(&decoded)?;
        let schema = batch.schema();
        let stored_bytes = compute_stored_index_bytes(&decoded, &schema)?;
        let without_root = UnrootedIndex { schema: Arc::clone(&schema) };
        Ok(Self::rooted(decoded, schema, stored_bytes).map_or(StoredIndex::Unrooted(without_root), StoredIndex::Rooted))
    }

    pub fn from_nodes(nodes: Vec<MetadataNode>, recency_branches: bool) -> Result<Self> {
        let mut page_layouts = BTreeSet::new();
        let mut column_types = Vec::new();
        for (parent, node) in nodes.iter().enumerate() {
            validate_node_and_collect_types(parent, node, recency_branches, &mut page_layouts, &mut column_types)?;
        }
        drop(page_layouts);
        let columns = build_joined_columns_field(&column_types)?;
        Self::rooted(nodes, metadata_schema(columns, recency_branches), 0).ok_or_else(|| invalid("A page index requires a root"))
    }

    pub fn with_page_directory(mut self, directory: &PageDirectory) -> Result<Self> {
        Arc::make_mut(&mut self.schema).metadata.insert(PAGE_DIRECTORY, directory.encode()?);
        Ok(self)
    }

    /// This file recording `sketches` as its column sketches, which a sealed run index carries in its statistics suffix.
    pub fn with_column_sketches(self, sketches: &BTreeMap<String, Vec<u8>>) -> Result<Self> {
        self.with_sketch_bytes(sketches, Vec::as_slice)
    }

    fn with_sketch_bytes<T>(mut self, sketches: &BTreeMap<String, T>, bytes: fn(&T) -> &[u8]) -> Result<Self> {
        let encoded = serde_json::to_string(&SketchMap(sketches, bytes)).map_err(invalid)?;
        Arc::make_mut(&mut self.schema).metadata.insert(COLUMN_SKETCHES, encoded);
        Ok(self)
    }

    /// The union of every page's column sketches, by column name; `None` for a file written without them.
    pub fn column_sketches(&self) -> Result<Option<BTreeMap<String, Vec<u8>>>> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        let Some(encoded) = self.schema.metadata().get(COLUMN_SKETCHES) else { return Ok(None); };
        let encoded: BTreeMap<String, EncodedSketch<'_>> = serde_json::from_str(encoded).map_err(|error| damaged(error.to_string()))?;
        encoded.into_iter().map(|(name, EncodedSketch(sketch))| {
            let bytes = STANDARD.decode(sketch.as_bytes()).map_err(|error| damaged(error.to_string()))?;
            Ok((name, rtdb_storage_encoding::hll::Hll::from_bytes(bytes)?.into_bytes()))
        }).collect::<Result<_>>().map(Some)
    }

    pub fn page_directory(
        &self, reserve: impl FnOnce(usize) -> Result<Arc<MemoryReservation>>,
    ) -> Result<Option<(PageDirectory, PageDecoder)>> {
        directory_in(&self.schema, reserve)
    }

    /// What a subsequent decode of the embedded page directory will reserve, without opening it.
    pub fn page_directory_bound(&self) -> Result<Option<usize>> {
        self.schema.metadata().get(PAGE_DIRECTORY).map(|encoded| crate::page_directory::allocation_bound(encoded.len())).transpose()
    }

    pub fn write(&self, memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
        self.write_to(Vec::new(), memory)
    }

    /// Writes JVM-compatible metadata IPC into the supplied sink.
    /// The caller reserves metadata assembly and encoding scratch and owns any sink quota.
    pub fn write_to<W: std::io::Write>(&self, sink: W, memory: &Arc<MemoryBudget>) -> Result<W> {
        let batch = if self.stored_bytes != 0 { self.imported_batch()? } else { self.native_batch()? };
        rtdb_ipc::write_file_pages_to(&self.schema, [&batch], sink, memory)
    }

    /// Writes a native run index into a caller-funded sink. The sealed unit it is stored as authenticates it.
    pub fn write_run_index<W: Write>(
        &self, directory: &PageDirectory, sink: W, memory: &Arc<MemoryBudget>,
    ) -> Result<(W, RunIndexRef)> {
        self.write_index(directory, run_index::Source::Pages, sink, memory)
    }

    /// Slot substitution preserves every physical IID and row address, including tombstones.
    /// Carry forward only verified membership from the original sealed metadata, retaining v1 for old runs.
    pub fn write_slot_overlay<W: Write>(
        &self, directory: &PageDirectory, original: &PointDirectory, bytes: &[u8], sink: W, memory: &Arc<MemoryBudget>,
    ) -> Result<(W, RunIndexRef)> {
        self.write_index(directory, run_index::Source::Slots(original, bytes), sink, memory)
    }

    fn write_index<W: Write>(
        &self, directory: &PageDirectory, source: run_index::Source<'_>, mut sink: W, memory: &Arc<MemoryBudget>,
    ) -> Result<(W, RunIndexRef)> {
        let (prefix, blocks) = PointDirectory::encode(&self.nodes, directory, source)?;
        let prefix_length = u32::try_from(prefix.len()).map_err(invalid)?;
        sink.write_all(&prefix).map_err(invalid)?;
        drop(prefix);
        for block in blocks { sink.write_all(block).map_err(invalid)?; }

        let field = leaf_columns_field(&self.schema)?;
        let columns = self.nodes.iter().filter_map(leaf_columns_ref).collect::<Vec<_>>();
        let values = build_leaf_columns(&field, &columns)?;
        let schema = Arc::new(Schema::new(vec![field]).with_metadata(sketch_metadata(&self.schema)));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values]).map_err(invalid)?;
        let sink = rtdb_ipc::write_file_pages_to(&schema, [&batch], sink, memory)?;
        Ok((sink, RunIndexRef { prefix_length }))
    }

    fn native_batch(&self) -> Result<RecordBatch> {
        let field = self.schema.field_with_name("nodes").map_err(invalid)?;
        let DataType::Union(fields, UnionMode::Dense) = field.data_type() else { return Err(invalid("Metadata schema must use a dense node union")); };
        let (ids, offsets, leg_lengths, mut parts) = collect_native_node_legs(&self.nodes, fields)?;
        let children = fields.iter().zip(leg_lengths)
            .map(|((_, field), len)| build_native_leg_array(field, len, &mut parts))
            .collect::<Result<Vec<_>>>()?;
        let nodes: ArrayRef = Arc::new(UnionArray::try_new(fields.clone(), ScalarBuffer::from(ids), Some(ScalarBuffer::from(offsets)), children).map_err(invalid)?);
        RecordBatch::try_new(self.schema.clone(), vec![nodes]).map_err(invalid)
    }

    fn imported_batch(&self) -> Result<RecordBatch> {
        let field = self.schema.field_with_name("nodes").map_err(invalid)?;
        let DataType::Union(fields, UnionMode::Dense) = field.data_type() else { return Err(invalid("Metadata schema must use a dense node union")); };
        let mut leg_values: Vec<Vec<Value>> = vec![Vec::new(); fields.len()];
        let mut ids = Vec::with_capacity(self.nodes.len());
        let mut offsets = Vec::with_capacity(self.nodes.len());
        for node in &self.nodes {
            let (name, value) = node_value(node)?;
            let ((id, _), values) = fields.iter().zip(&mut leg_values).find(|((_, field), _)| field.name() == name).ok_or_else(|| invalid(format!("Metadata schema has no {name} leg")))?;
            ids.push(id);
            offsets.push(i32::try_from(values.len()).map_err(invalid)?);
            values.push(value);
        }
        let children = fields.iter().zip(leg_values)
            .map(|((_, field), values)| build_field_values(field, &values.iter().collect::<Vec<_>>()))
            .collect::<Result<Vec<_>>>()?;
        let nodes: ArrayRef = Arc::new(UnionArray::try_new(fields.clone(), ScalarBuffer::from(ids), Some(ScalarBuffer::from(offsets)), children).map_err(invalid)?);
        RecordBatch::try_new(self.schema.clone(), vec![nodes]).map_err(invalid)
    }

    pub fn nodes(&self) -> &[MetadataNode] { &self.nodes }
    /// The pages of the data file as this file counts them: each of its leaves names one, from the first page on.
    pub fn leaf_count(&self) -> usize { self.nodes.iter().filter(|node| matches!(node, MetadataNode::Leaf { .. })).count() }
    /// Whether the file's node union has a recency-branch leg, which a file rebuilt from its nodes keeps.
    pub fn recency_branches(&self) -> bool {
        self.schema.field_with_name("nodes").is_ok_and(|field| matches!(field.data_type(),
            DataType::Union(legs, _) if legs.iter().any(|(_, leg)| leg.name() == "branch-recency")))
    }
    /// What a file read from storage retains: its node arrays, which its leaves decode from, and its node index.
    pub fn stored_bytes(&self) -> usize { self.stored_bytes }
    pub fn schema(&self) -> &SchemaRef { &self.schema }
    /// The root is the last node.
    pub fn root_index(&self) -> usize { self.nodes.len().saturating_sub(1) }

    #[allow(clippy::indexing_slicing, reason = "Every file is built with each child before its parent, so a walk from the root stays inside the nodes.")]
    pub fn leaves(&self) -> Vec<(Vec<u8>, usize)> {
        let mut leaves = Vec::new();
        let mut pending = vec![(self.root_index(), Vec::new())];
        while let Some((node, path)) = pending.pop() {
            match &self.nodes[node] {
                MetadataNode::Nil => {}
                MetadataNode::Leaf { data_page_index, .. } => leaves.push((path, *data_page_index)),
                MetadataNode::IidBranch(children) => {
                    for (bucket, child) in children.iter().enumerate().rev() {
                        if let Some(child) = child { let mut path = path.clone(); path.push(bucket as u8); pending.push((*child, path)); }
                    }
                }
                MetadataNode::RecencyBranch(children) => for (_, child) in children.iter().rev() { pending.push((*child, path.clone())); },
            }
        }
        leaves
    }
}

fn metadata_schema(columns: Field, recency_branches: bool) -> SchemaRef {
    let list = |name: &str, element: Field| Field::new(name, DataType::List(Arc::new(element)), false);
    let mut legs = vec![Field::new("nil", DataType::Null, true), list("branch-iid", Field::new("$data$", DataType::Int32, true))];
    if recency_branches {
        legs.push(list("branch-recency", Field::new("$data$", DataType::Struct(vec![
            Field::new("max-recency", DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new("idx", DataType::Int32, false),
        ].into()), false)));
    }
    legs.push(Field::new("leaf", DataType::Struct(vec![
        Field::new("data-page-idx", DataType::Int32, false), columns,
    ].into()), false));
    let fields = UnionFields::from_fields(legs);
    Arc::new(Schema::new(vec![Field::new("nodes", DataType::Union(fields, UnionMode::Dense), false)]))
}

fn read_branch(cell: ArrowCell<'_>) -> Option<Result<MetadataNode>> {
    let kind = cell.field.name().as_str();
    let (item, array, rows) = cell.sequence_range()?;
    if cell.sequence_kind() != Some(rtdb_storage_encoding::logical::ListKind::List) { return None; }
    match kind {
        "branch-iid" => read_iid_branch(item, array, rows),
        "branch-recency" => read_recency_branch(item, array, rows),
        _ => None,
    }
}

fn read_iid_branch(item: &Field, array: &dyn Array, rows: std::ops::Range<usize>) -> Option<Result<MetadataNode>> {
    let children = array.as_any().downcast_ref::<Int32Array>()?;
    if !item.metadata().is_empty() { return None; }
    if !metadata_step::iid_bucket_count_valid(rows.len()) { return Some(Err(damaged("IID branch must have four buckets"))); }
    Some(rows.map(|row| if children.is_null(row) { Ok(None) } else { child_index(children.value(row)).map(Some) })
        .collect::<Result<_>>().map(MetadataNode::IidBranch))
}

fn read_recency_branch(item: &Field, array: &dyn Array, rows: std::ops::Range<usize>) -> Option<Result<MetadataNode>> {
    let buckets = array.as_any().downcast_ref::<StructArray>()?;
    if !item.metadata().is_empty() || buckets.fields().len() != 2 || buckets.null_count() != 0 { return None; }
    let (index, child_field) = buckets.fields().find("idx")?;
    let children = buckets.column(index).as_any().downcast_ref::<Int32Array>()?;
    let (index, time_field) = buckets.fields().find("max-recency")?;
    let ceilings = buckets.column(index).as_any().downcast_ref::<TimestampMicrosecondArray>()?;
    if !child_field.metadata().is_empty() || !time_field.metadata().is_empty() { return None; }
    Some(decode_recency_bucket_rows(children, ceilings, rows))
}

fn decode_recency_bucket_rows(
    children: &Int32Array, ceilings: &TimestampMicrosecondArray, rows: std::ops::Range<usize>,
) -> Result<MetadataNode> {
    let mut branch: Vec<(Timestamp, usize)> = Vec::with_capacity(rows.len());
    for row in rows {
        if children.is_null(row) { return Err(damaged("Recency bucket has no child index")); }
        if ceilings.is_null(row) { return Err(damaged("Recency bucket has no microsecond ceiling")); }
        let upper = Timestamp(ceilings.value(row));
        if !metadata_step::recency_ceiling_nondecreasing(branch.last().map(|(previous, _)| previous.0), upper.0) {
            return Err(damaged("Recency ceilings must be nondecreasing"));
        }
        branch.push((upper, child_index(children.value(row))?));
    }
    Ok(MetadataNode::RecencyBranch(branch))
}

fn validate_child(child: usize, parent: usize) -> Result<()> {
    if !metadata_step::child_precedes_parent(child, parent) {
        if child >= parent { return Err(invalid("Metadata children must precede their parent")); }
        i32::try_from(child).map_err(invalid)?;
    }
    Ok(())
}

fn column_stat_field(name: &str, ty: &LogicalType) -> Result<Field> {
    let data_type = match name {
        "numbers" | "date-times" | "times-of-day" | "durations" => {
            // As the reference's vectors do, a bound is nullable only once some page lacked it.
            let bounds = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
            let nullable = |bound: &str| match bounds { LogicalType::Struct(children) => children.get(bound).is_none_or(|ty| *ty != LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::F64)), _ => true };
            DataType::Struct(vec![Field::new("min", DataType::Float64, nullable("min")), Field::new("max", DataType::Float64, nullable("max"))].into())
        }
        "bytes" => DataType::Struct(vec![
            Field::new("bloom", DataType::Binary, true), Field::new("min", DataType::Binary, true), Field::new("max", DataType::Binary, true),
        ].into()),
        "list" | "set" => DataType::Int32,
        "struct" => DataType::List(Arc::new(Field::new("$data$", DataType::Int32, false))),
        _ => return rtdb_columnar::to_field(name, ty),
    };
    Ok(Field::new(name, data_type, true))
}

fn list_item(field: &Field) -> Result<&Arc<Field>> {
    match field.data_type() {
        DataType::List(item) => Ok(item),
        _ => Err(invalid("Metadata list field contains a non-list value")),
    }
}

fn build_list(field: &Field, offsets: Vec<i32>, array: ArrayRef) -> Result<ArrayRef> {
    Ok(Arc::new(ListArray::try_new(list_item(field)?.clone(), OffsetBuffer::new(ScalarBuffer::from(offsets)), array, None).map_err(invalid)?))
}

fn build_struct(field: &Field, arrays: Vec<ArrayRef>, nulls: Option<NullBuffer>, len: usize) -> Result<ArrayRef> {
    let DataType::Struct(fields) = field.data_type() else { return Err(invalid("Column metadata must be a struct")); };
    Ok(Arc::new(StructArray::try_new_with_length(fields.clone(), arrays, nulls, len).map_err(invalid)?))
}

/// `array`, a leaf's summaries whose children count from `base`, with children that count from `place`.
fn placed_children(array: ArrayRef, base: usize, place: i32) -> Result<ArrayRef> {
    let records = array.as_any().downcast_ref::<StructArray>().ok_or_else(|| invalid("Column metadata must be a struct"))?;
    if !crate::statistics::has_child_offsets(records) { return Ok(array); }
    let distance = element_place::leaf_distance(base, place).ok_or_else(|| invalid("A metadata leaf starts past the index width"))?;
    if distance == 0 { return Ok(array); }
    Ok(Arc::new(crate::statistics::offset_page_children(records, distance)?))
}

fn try_direct_leaf_columns(field: &Field, item: &Field, leaves: &[&LeafColumns]) -> Result<Option<ArrayRef>> {
    if !supports_direct_statistics(item.data_type()) { return Ok(None); }
    let mut place = 0;
    let spans: Option<Vec<_>> = leaves.iter().map(|columns| match columns.0.as_ref() {
        LeafSource::Page(page, _, base)
            if metadata_step::leaf_direct_span_eligible(*base, place, crate::statistics::has_child_offsets(page)) =>
        {
            place += page.len();
            Some(StatisticsSpan::Present(page))
        }
        _ => None,
    }).collect();
    let Some(spans) = spans else { return Ok(None); };
    let mut ends = ListEnds::none();
    for span in &spans { push_length(&mut ends, span.len())?; }
    let values = assemble_statistics(item, &spans, ends.total())?;
    build_list(field, ends.into_offsets(), values).map(Some)
}

/// The summaries of `leaves`, one leaf after another. A leaf from another file, or behind a leaf that changed its number of
/// summaries, has its children counted from its place in this one.
fn build_leaf_columns(field: &Field, leaves: &[&LeafColumns]) -> Result<ArrayRef> {
    let item = list_item(field)?;
    if leaves.is_empty() {
        return build_list(field, vec![0], arrow_array::new_empty_array(item.data_type()));
    }
    if let Some(direct) = try_direct_leaf_columns(field, item, leaves)? {
        return Ok(direct);
    }
    let mut ends = ListEnds::none();
    let arrays = leaves.iter().map(|columns| {
        let array = match columns.0.as_ref() {
            LeafSource::Page(page, _, _) => align_statistics(item, page),
            _ => build_field_values(item, &columns.values()?.iter().collect::<Vec<_>>()),
        }?;
        let array = placed_children(array, columns.base(), ends.last())?;
        push_length(&mut ends, array.len())?;
        Ok(array)
    }).collect::<Result<Vec<_>>>()?;
    let values = concat_aligned_leaf_arrays(item, &arrays)?;
    build_list(field, ends.into_offsets(), values)
}

fn concat_aligned_leaf_arrays(item: &Field, arrays: &[ArrayRef]) -> Result<ArrayRef> {
    let refs = arrays.iter().map(AsRef::as_ref).collect::<Vec<_>>();
    let picks = refs.iter().enumerate()
        .flat_map(|(source, array)| (0..array.len()).map(move |row| (source, row)))
        .collect::<Vec<_>>();
    if picks.is_empty() {
        Ok(arrow_array::new_empty_array(item.data_type()))
    } else {
        copy_selected_cells(&refs, &picks).map_err(invalid)
    }
}

fn push_length(ends: &mut ListEnds, length: usize) -> Result<()> {
    if ends.push(length) { Ok(()) } else { Err(invalid("Metadata list offset overflow")) }
}

fn supports_direct_statistics(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(fields) => fields.iter().all(|field| supports_direct_statistics(field.data_type())),
        DataType::List(item) => item.data_type() == &DataType::Int32,
        DataType::Boolean | DataType::Int32 | DataType::Int64 | DataType::Float64 | DataType::Utf8 | DataType::Binary => true,
        _ => false,
    }
}

#[derive(Clone, Copy)]
enum StatisticsSpan<'a> {
    Present(&'a dyn Array),
    Absent(usize),
}

impl StatisticsSpan<'_> {
    fn len(self) -> usize {
        match self {
            Self::Present(array) => array.len(),
            Self::Absent(len) => len,
        }
    }
}

fn assemble_statistics(field: &Field, spans: &[StatisticsSpan<'_>], len: usize) -> Result<ArrayRef> {
    if let [StatisticsSpan::Present(array)] = spans && array.data_type() == field.data_type() {
        return Ok(array.slice(0, len));
    }
    if let DataType::Struct(fields) = field.data_type() {
        return assemble_struct_statistics(field, fields, spans, len);
    }
    if field.data_type() == &DataType::Boolean {
        return assemble_boolean_statistics(spans, len);
    }
    assemble_leaf_statistics(field, spans, len)
}

fn assemble_struct_statistics(field: &Field, fields: &Fields, spans: &[StatisticsSpan<'_>], len: usize) -> Result<ArrayRef> {
    let mut nulls = NullBufferBuilder::new(len);
    let structs = spans.iter().map(|span| extract_struct_span(*span, &mut nulls)).collect::<Result<Vec<_>>>()?;
    let mut children = Vec::with_capacity(fields.len());
    let mut child_spans = Vec::with_capacity(spans.len());
    for child in fields {
        child_spans.extend(structs.iter().zip(spans).map(|(source, span)| {
            source.and_then(|source| source.column_by_name(child.name()))
                .map_or(StatisticsSpan::Absent(span.len()), |array| StatisticsSpan::Present(array.as_ref()))
        }));
        children.push(assemble_statistics(child, &child_spans, len)?);
        child_spans.clear();
    }
    build_struct(field, children, nulls.finish(), len)
}

fn extract_struct_span<'a>(span: StatisticsSpan<'a>, nulls: &mut NullBufferBuilder) -> Result<Option<&'a StructArray>> {
    match span {
        StatisticsSpan::Present(array) => {
            let source = array.as_any().downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("Column metadata must be a struct"))?;
            match source.nulls() {
                Some(validity) => nulls.append_buffer(validity),
                None => nulls.append_n_non_nulls(source.len()),
            }
            Ok(Some(source))
        }
        StatisticsSpan::Absent(0) => Ok(None),
        StatisticsSpan::Absent(len) => { nulls.append_n_nulls(len); Ok(None) }
    }
}

fn assemble_boolean_statistics(spans: &[StatisticsSpan<'_>], len: usize) -> Result<ArrayRef> {
    let mut values = BooleanBuilder::with_capacity(len);
    for span in spans {
        match *span {
            StatisticsSpan::Present(array) => {
                let array = array.as_any().downcast_ref::<BooleanArray>()
                    .ok_or_else(|| invalid("Column statistics layouts differ"))?;
                values.append_array(array);
            }
            StatisticsSpan::Absent(0) => {}
            StatisticsSpan::Absent(len) => values.append_nulls(len),
        }
    }
    Ok(Arc::new(values.finish()))
}

fn assemble_leaf_statistics(field: &Field, spans: &[StatisticsSpan<'_>], len: usize) -> Result<ArrayRef> {
    let sources = collect_typed_span_sources(field, spans)?;
    let has_absences = spans.iter().any(|span| matches!(span, StatisticsSpan::Absent(len) if *len != 0));
    match metadata_step::statistics_assembly_mode(sources.len(), len, has_absences) {
        AssemblyMode::AllNull => Ok(arrow_array::new_null_array(field.data_type(), len)),
        AssemblyMode::Empty => Ok(arrow_array::new_empty_array(field.data_type())),
        AssemblyMode::Nullable => copy_nullable_cells(&sources, &nullable_span_picks(spans, len)).map_err(invalid),
        AssemblyMode::Selected => copy_selected_cells(&sources, &selected_source_picks(&sources, len)).map_err(invalid),
    }
}

fn collect_typed_span_sources<'a>(field: &Field, spans: &[StatisticsSpan<'a>]) -> Result<Vec<&'a dyn Array>> {
    spans.iter().filter_map(|span| match *span {
        StatisticsSpan::Present(array) => Some(array),
        StatisticsSpan::Absent(_) => None,
    }).map(|array| {
        if array.data_type() != field.data_type() { return Err(invalid("Column statistics layouts differ")); }
        Ok(array)
    }).collect()
}

fn nullable_span_picks(spans: &[StatisticsSpan<'_>], len: usize) -> Vec<Option<(usize, usize)>> {
    let mut picks = Vec::with_capacity(len);
    let mut index = 0;
    for span in spans {
        match *span {
            StatisticsSpan::Present(array) => { picks.extend((0..array.len()).map(|row| Some((index, row)))); index += 1; }
            StatisticsSpan::Absent(0) => {}
            StatisticsSpan::Absent(absent) => picks.extend(std::iter::repeat_n(None, absent)),
        }
    }
    picks
}

fn selected_source_picks(sources: &[&dyn Array], len: usize) -> Vec<(usize, usize)> {
    let mut picks = Vec::with_capacity(len);
    for (index, array) in sources.iter().enumerate() {
        picks.extend((0..array.len()).map(|row| (index, row)));
    }
    picks
}

fn align_statistics(target: &Field, array: &dyn Array) -> Result<ArrayRef> {
    if target.data_type() == array.data_type() { return Ok(arrow_array::make_array(array.to_data())); }
    let DataType::Struct(fields) = target.data_type() else { return Err(invalid("Column statistics layouts differ")); };
    let source = array.as_any().downcast_ref::<StructArray>().ok_or_else(|| invalid("Column metadata must be a struct"))?;
    let children = fields.iter().map(|field| match source.column_by_name(field.name()) {
        Some(array) => align_statistics(field, array.as_ref()),
        None => Ok(arrow_array::new_null_array(field.data_type(), source.len())),
    }).collect::<Result<Vec<_>>>()?;
    build_struct(target, children, source.nulls().cloned(), source.len())
}

fn node_value(node: &MetadataNode) -> Result<(&'static str, Value)> {
    Ok(match node {
        MetadataNode::Nil => ("nil", Value::Null),
        MetadataNode::IidBranch(children) => ("branch-iid", Value::list(children.iter().map(|child| child.map(|child| i32::try_from(child).map(Value::I32).map_err(invalid)).unwrap_or(Ok(Value::Null))).collect::<Result<_>>()?)),
        MetadataNode::RecencyBranch(children) => ("branch-recency", Value::list(children.iter().map(|(upper, child)| Ok(Value::Struct(StructFields::from([
            ("max-recency".into(), Value::instant(upper.0, TimeUnit::Microsecond, "UTC")),
            ("idx".into(), Value::I32(i32::try_from(*child).map_err(invalid)?)),
        ])))).collect::<Result<_>>()?)),
        MetadataNode::Leaf { data_page_index, columns } => ("leaf", Value::Struct(StructFields::from([
            ("data-page-idx".into(), Value::I32(i32::try_from(*data_page_index).map_err(invalid)?)),
            ("columns".into(), Value::list(columns.values()?.into_owned())),
        ]))),
    })
}

fn build_field_values(field: &Field, values: &[&Value]) -> Result<ArrayRef> {
    let present = |value: &&Value| !matches!(value, Value::Null | Value::Undefined);
    let nulls = || {
        let mut validity = NullBufferBuilder::new(values.len());
        for value in values { validity.append(present(value)); }
        validity.build()
    };
    match field.data_type() {
        DataType::Struct(fields) => build_struct_field_values(fields, values, nulls()),
        DataType::List(element) => build_list_field_values(element, values, nulls()),
        _ => {
            let ty = rtdb_columnar::from_field(field)?;
            let ty = if ty != LogicalType::Nothing && !values.iter().all(present) { ty.maybe() } else { ty };
            rtdb_columnar::copy_array_refs(&ty, values)
        }
    }
}

fn build_struct_field_values(fields: &Fields, values: &[&Value], nulls: Option<NullBuffer>) -> Result<ArrayRef> {
    let missing = Value::Null;
    let mut column = Vec::with_capacity(values.len());
    let mut children = Vec::with_capacity(fields.len());
    for field in fields {
        column.extend(values.iter().map(|value| value.field(field.name()).unwrap_or(&missing)));
        children.push(build_field_values(field, &column)?);
        column.clear();
    }
    Ok(Arc::new(StructArray::try_new_with_length(fields.clone(), children, nulls, values.len()).map_err(invalid)?))
}

fn build_list_field_values(element: &Arc<Field>, values: &[&Value], nulls: Option<NullBuffer>) -> Result<ArrayRef> {
    use rtdb_storage_encoding::list_value::ListView;
    use std::borrow::Cow;

    let mut lists: Vec<Cow<'_, [Value]>> = Vec::new();
    let mut ends = ListEnds::none();
    for value in values {
        match value {
            Value::List(list) => {
                push_length(&mut ends, list.len())?;
                if list.is_empty() { continue; }
                lists.push(match list.view() {
                    ListView::Values(cells) => Cow::Borrowed(cells),
                    packed => Cow::Owned(packed.iter().map(Cow::into_owned).collect::<Vec<_>>()),
                });
            }
            Value::Null | Value::Undefined => push_length(&mut ends, 0)?,
            _ => return Err(invalid("Metadata list field contains a non-list value")),
        }
    }
    let mut elements = Vec::with_capacity(ends.total());
    for list in &lists { elements.extend(list.iter()); }
    let elements = build_field_values(element, &elements)?;
    let offsets = OffsetBuffer::new(ScalarBuffer::from(ends.into_offsets()));
    Ok(Arc::new(ListArray::try_new(element.clone(), offsets, elements, nulls).map_err(invalid)?))
}

fn child_index(value: i32) -> Result<usize> { usize::try_from(value).map_err(|error| damaged(error.to_string())) }

fn adopt_node_children(parent: usize, node: &MetadataNode, parents: &mut OneParent, pages: &mut PageLeaves) -> Result<()> {
    let mut adopt = |child: usize| {
        if parents.adopt(child, parent) { Ok(()) } else { Err(corrupt("A metadata node does not precede its one parent", "node", child)) }
    };
    match node {
        MetadataNode::Nil => Ok(()),
        MetadataNode::IidBranch(children) => children.iter().flatten().try_for_each(|child| adopt(*child)),
        MetadataNode::RecencyBranch(children) => children.iter().try_for_each(|(_, child)| adopt(*child)),
        MetadataNode::Leaf { data_page_index, .. } => if pages.take(*data_page_index) {
            Ok(())
        } else {
            Err(corrupt("A metadata leaf names a page past the others or one that has a leaf", "page", *data_page_index))
        },
    }
}

/// Refuses stored nodes that do not lead from the last one to each of the others, or whose leaves are not one for each page
/// from the first on. Whether the data file has a page beyond them is for the holder of its page count to compare.
fn require_one_tree(nodes: &[MetadataNode]) -> Result<()> {
    let mut parents = OneParent::of(nodes.len());
    let mut pages = PageLeaves::of(nodes.iter().filter(|node| matches!(node, MetadataNode::Leaf { .. })).count());
    for (parent, node) in nodes.iter().enumerate() {
        adopt_node_children(parent, node, &mut parents, &mut pages)?;
    }
    if let Some(node) = parents.orphan() { return Err(corrupt("No branch names a metadata node", "node", node)); }
    if let Some(page) = pages.missing() { return Err(corrupt("A data page has no metadata leaf", "page", page)); }
    Ok(())
}

/// Refuses metadata of `leaves` leaves beside a data file of `pages` pages. A walk of its tree would pass over the pages past
/// the last leaf without an error.
pub fn require_leaf_per_page(leaves: usize, pages: usize) -> Result<()> {
    if metadata_step::leaf_counts_match(leaves, pages) { return Ok(()); }
    Err(corrupt("Trie metadata has not one leaf for each page of its data file", "page", leaves.min(pages)))
}

fn corrupt(error: &'static str, place: &str, at: usize) -> Anomaly {
    damaged(error).with_context(place, at.into())
}

fn stored_leaf(field: &Field, leaves: &ArrayRef, offset: usize, typed_columns: bool) -> Result<MetadataNode> {
    let leaves = leaves.as_any().downcast_ref::<StructArray>().ok_or_else(|| damaged("Metadata leaf is not a struct"))?;
    let DataType::Struct(fields) = field.data_type() else { return Err(damaged("Metadata leaf is not a struct")); };
    let child = |name: &str| fields.iter().position(|field| field.name() == name).ok_or_else(|| damaged(format!("Missing metadata field: {name}")));
    let pages = leaves.column(child("data-page-idx")?).as_any().downcast_ref::<arrow_array::Int32Array>().ok_or_else(|| damaged("Metadata leaf has no page index"))?;
    if pages.is_null(offset) { return Err(damaged("Metadata leaf has no page index")); }
    let columns = child("columns")?;
    Ok(MetadataNode::Leaf { data_page_index: usize::try_from(pages.value(offset)).map_err(|error| damaged(error.to_string()))?,
        columns: stored_columns(fields.get(columns).ok_or_else(|| damaged("Missing metadata field: columns"))?, leaves.column(columns), offset, typed_columns),
    })
}

fn stored_columns(field: &Arc<Field>, columns: &ArrayRef, offset: usize, typed: bool) -> LeafColumns {
    LeafColumns(Arc::new(LeafSource::Stored {
        field: Arc::clone(field), columns: Arc::clone(columns), offset,
        statistics: typed.then(|| stored_statistics(field, columns.as_ref(), offset)).flatten(),
    }))
}

fn typed_statistics_layout(field: &Field) -> bool {
    if field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) {
        return false;
    }
    match field.data_type() {
        DataType::Struct(fields) => typed_struct_layout(fields),
        DataType::List(item) | DataType::FixedSizeList(item, _) => typed_statistics_layout(item),
        DataType::Map(..) => false,
        DataType::RunEndEncoded(ends, item) => typed_ree_layout(ends, item),
        DataType::Union(legs, UnionMode::Dense) => typed_union_layout(field, legs),
        _ => rtdb_columnar::from_field(field).is_ok(),
    }
}

fn typed_ree_layout(ends: &Field, item: &Field) -> bool {
    matches!(ends.data_type(), DataType::Int16 | DataType::Int32 | DataType::Int64) && typed_statistics_layout(item)
}

fn typed_struct_layout(fields: &Fields) -> bool {
    fields.iter().enumerate().all(|(index, field)| {
        fields.iter().take(index).all(|earlier| earlier.name() != field.name()) && typed_statistics_layout(field)
    })
}

fn typed_union_layout(field: &Field, legs: &UnionFields) -> bool {
    legs.iter().all(|(_, leg)| typed_statistics_layout(leg))
        && rtdb_columnar::from_field(field).and_then(|logical| rtdb_columnar::to_field(field.name(), &logical))
            .is_ok_and(|canonical| canonical.data_type() == field.data_type())
}

fn push_branch_children(node: &MetadataNode, path: &[u8], pending: &mut Vec<(usize, Vec<u8>)>) {
    match node {
        MetadataNode::IidBranch(children) => for (bucket, child) in children.iter().enumerate() {
            if let Some(child) = child { pending.push((*child, [path, &[bucket as u8]].concat())); }
        },
        MetadataNode::RecencyBranch(children) => for (_, child) in children { pending.push((*child, path.to_vec())); },
        MetadataNode::Nil | MetadataNode::Leaf { .. } => {}
    }
}

fn build_run_stat_nodes(point: &PointDirectory, field: &Arc<Field>, columns: &ArrayRef) -> Result<(Vec<MetadataNode>, bool)> {
    let typed = typed_statistics_layout(field);
    let mut leaf = 0;
    let mut recency = false;
    let nodes = point.nodes().iter().map(|node| match node {
        PointNode::Nil => MetadataNode::Nil,
        PointNode::IidBranch(children) => MetadataNode::IidBranch(children.to_vec()),
        PointNode::RecencyBranch(children) => { recency = true; MetadataNode::RecencyBranch(children.clone()) }
        PointNode::Leaf { page, .. } => {
            let columns = stored_columns(field, columns, leaf, typed);
            leaf += 1;
            MetadataNode::Leaf { data_page_index: *page, columns }
        }
    }).collect();
    Ok((nodes, recency))
}

fn verify_run_stat_leaf_counts(nodes: &[MetadataNode], routes: &[PointNode]) -> Result<()> {
    for (node, route) in nodes.iter().zip(routes) {
        if let (MetadataNode::Leaf { columns, .. }, PointNode::Leaf { rows, .. }) = (node, route)
            && !metadata_step::leaf_row_count_matches(columns.statistics()?.root_column("_iid").and_then(|iid| iid.count()), *rows)
        {
            return Err(damaged("Run statistics differ from the physical IID row count"));
        }
    }
    Ok(())
}

fn has_typed_leaf_columns(fields: &UnionFields) -> bool {
    fields.iter().find(|(_, field)| field.name() == "leaf").is_some_and(|(_, leaf)| {
        let DataType::Struct(fields) = leaf.data_type() else { return false; };
        fields.find("columns").is_some_and(|(_, field)| typed_statistics_layout(field))
    })
}

fn decode_union_node(nodes: &UnionArray, fields: &UnionFields, row: usize, typed_columns: bool) -> Result<MetadataNode> {
    let id = nodes.type_id(row);
    let field = fields.iter().find_map(|(type_id, field)| (id == type_id).then_some(field))
        .ok_or_else(|| damaged("Metadata node type has no declared leg"))?;
    if field.name() == "leaf" {
        return stored_leaf(field, nodes.child(id), nodes.value_offset(row), typed_columns);
    }
    let cell = ArrowCell { field, array: nodes.child(id).as_ref(), row: nodes.value_offset(row) };
    if let Some(branch) = read_branch(cell) {
        return branch;
    }
    decode_fallback_node(field.name().as_str(), rtdb_columnar::read_value(cell.field, cell.array, cell.row)?)
}

fn decode_fallback_node(kind: &str, value: Value) -> Result<MetadataNode> {
    match kind {
        "nil" => Ok(MetadataNode::Nil),
        "branch-iid" => decode_iid_branch_value(value),
        "branch-recency" => decode_recency_branch_value(value),
        other => Err(damaged(format!("Unknown metadata node: {other}"))),
    }
}

fn decode_iid_branch_value(value: Value) -> Result<MetadataNode> {
    let Value::List(children) = value else { return Err(damaged("IID branch is not a list")); };
    if !metadata_step::iid_bucket_count_valid(children.len()) { return Err(damaged("IID branch must have four buckets")); }
    let buckets = children.iter().map(|child| match child.as_ref() {
        Value::Null => Ok(None),
        Value::I32(child) => Ok(Some(child_index(*child)?)),
        _ => Err(damaged("IID child reference is not an integer")),
    }).collect::<Result<_>>()?;
    Ok(MetadataNode::IidBranch(buckets))
}

fn decode_recency_branch_value(value: Value) -> Result<MetadataNode> {
    let Value::List(children) = value else { return Err(damaged("Recency branch is not a list")); };
    let mut buckets: Vec<(Timestamp, usize)> = Vec::with_capacity(children.len());
    for child in children.into_values() {
        let (upper, index) = decode_recency_bucket_value(child)?;
        if !metadata_step::recency_ceiling_nondecreasing(buckets.last().map(|(previous, _)| previous.0), upper.0) {
            return Err(damaged("Recency ceilings must be nondecreasing"));
        }
        buckets.push((upper, index));
    }
    Ok(MetadataNode::RecencyBranch(buckets))
}

fn decode_recency_bucket_value(child: Value) -> Result<(Timestamp, usize)> {
    let Value::Struct(fields) = child else { return Err(damaged("Recency bucket is not a struct")); };
    let Value::I32(index) = required(&fields, "idx")? else { return Err(damaged("Recency bucket has no child index")); };
    let Value::Timestamp { value, unit: TimeUnit::Microsecond, .. } = required(&fields, "max-recency")? else {
        return Err(damaged("Recency bucket has no microsecond ceiling"));
    };
    Ok((Timestamp(*value), child_index(*index)?))
}

fn compute_stored_index_bytes(decoded: &[MetadataNode], schema: &SchemaRef) -> Result<usize> {
    // Each stored leaf references the same statistics array. The list's
    // sibling arrays and the Arrow node union are dropped after decoding.
    let columns = decoded.iter().find_map(stored_leaf_columns_ref);
    let column_bytes = columns.map_or(Ok(0), stored_column_bytes)?;
    let inventory = column_bytes.checked_add(std::mem::size_of::<MetadataFile>()).ok_or_else(metadata_size)?;
    let stored_bytes = decoded.iter().try_fold(inventory, |bytes, node| {
        bytes.checked_add(retained_node_bytes(node)?).ok_or_else(metadata_size)
    })?;
    let directory_bytes = [PAGE_DIRECTORY, COLUMN_SKETCHES].iter()
        .map(|key| schema.metadata().get(*key).map_or(0, String::capacity)).sum::<usize>();
    stored_bytes.checked_add(directory_bytes).ok_or_else(metadata_size)
}

fn stored_leaf_columns_ref(node: &MetadataNode) -> Option<&ArrayRef> {
    let MetadataNode::Leaf { columns, .. } = node else { return None; };
    match columns.0.as_ref() {
        LeafSource::Stored { columns, .. } => Some(columns),
        LeafSource::Decoded(_) | LeafSource::Page(_, _, _) => None,
    }
}

fn validate_node_and_collect_types<'a>(
    parent: usize, node: &'a MetadataNode, recency_branches: bool,
    page_layouts: &mut BTreeSet<&'a DataType>, column_types: &mut Vec<LogicalType>,
) -> Result<()> {
    match node {
        MetadataNode::Nil => Ok(()),
        MetadataNode::IidBranch(children) => {
            if !metadata_step::iid_bucket_count_valid(children.len()) { return Err(invalid("IID branch must have four buckets")); }
            children.iter().flatten().try_for_each(|child| validate_child(*child, parent))
        }
        MetadataNode::RecencyBranch(children) => validate_recency_children(parent, children, recency_branches),
        MetadataNode::Leaf { data_page_index, columns } => collect_leaf_column_types(*data_page_index, columns, page_layouts, column_types),
    }
}

fn validate_recency_children(parent: usize, children: &[(Timestamp, usize)], recency_branches: bool) -> Result<()> {
    if !metadata_step::recency_branch_allowed(recency_branches) { return Err(invalid("Recency branches require the recency metadata schema")); }
    let mut earlier = None;
    for (upper, child) in children {
        validate_child(*child, parent)?;
        if !metadata_step::recency_ceiling_nondecreasing(earlier.replace(upper.0), upper.0) { return Err(invalid("Recency ceilings must be nondecreasing")); }
    }
    Ok(())
}

fn collect_leaf_column_types<'a>(
    data_page_index: usize, columns: &'a LeafColumns,
    page_layouts: &mut BTreeSet<&'a DataType>, column_types: &mut Vec<LogicalType>,
) -> Result<()> {
    i32::try_from(data_page_index).map_err(invalid)?;
    match columns.0.as_ref() {
        LeafSource::Page(page, _, _) if page_layouts.insert(page.data_type()) => {
            let field = Field::new("$data$", page.data_type().clone(), false);
            column_types.push(rtdb_columnar::from_field(&field)?);
        }
        LeafSource::Page(_, _, _) => {}
        _ => column_types.extend(columns.values()?.iter().map(Value::logical_type)),
    }
    Ok(())
}

fn build_joined_columns_field(column_types: &[LogicalType]) -> Result<Field> {
    let mut columns = vec![
        Field::new("col-name", DataType::Utf8, false),
        Field::new("root-col?", DataType::Boolean, false),
        Field::new("count", DataType::Int64, false),
    ];
    if let LogicalType::Struct(types) = LogicalType::join_all(column_types) {
        for (name, ty) in types {
            if !columns.iter().any(|field| field.name() == &name) { columns.push(column_stat_field(&name, &ty)?); }
        }
    }
    Ok(Field::new("columns", DataType::List(Arc::new(Field::new("$data$", DataType::Struct(columns.into()), false))), false))
}

fn leaf_columns_field(schema: &Schema) -> Result<Arc<Field>> {
    let node_field = schema.field_with_name("nodes").map_err(invalid)?;
    let DataType::Union(legs, UnionMode::Dense) = node_field.data_type() else { return Err(invalid("Metadata requires a dense node union")); };
    let leaf = legs.iter().find_map(|(_, field)| (field.name() == "leaf").then_some(field)).ok_or_else(|| invalid("Metadata lacks a leaf leg"))?;
    let DataType::Struct(fields) = leaf.data_type() else { return Err(invalid("Metadata leaf is not a struct")); };
    Ok(Arc::clone(fields.find("columns").ok_or_else(|| invalid("Missing metadata field: columns"))?.1))
}

fn leaf_columns_ref(node: &MetadataNode) -> Option<&LeafColumns> {
    match node { MetadataNode::Leaf { columns, .. } => Some(columns), _ => None }
}

struct NativeLegParts<'a> {
    iid: Option<Vec<Option<i32>>>,
    recency: Option<(ListEnds, Vec<i64>, Vec<i32>)>,
    leaves: Option<(Vec<i32>, Vec<&'a LeafColumns>)>,
}

fn collect_native_node_legs<'a>(
    nodes: &'a [MetadataNode], fields: &UnionFields,
) -> Result<(Vec<i8>, Vec<i32>, Vec<usize>, NativeLegParts<'a>)> {
    let mut leg_lengths = vec![0usize; fields.len()];
    let mut ids = Vec::with_capacity(nodes.len());
    let mut offsets = Vec::with_capacity(nodes.len());
    let (mut iid, mut recency_ends, mut recency_times, mut recency_indices) = (Vec::new(), ListEnds::none(), Vec::new(), Vec::new());
    let (mut leaf_pages, mut leaf_columns) = (Vec::new(), Vec::new());
    for node in nodes {
        let name = push_native_node_part(node, &mut iid, &mut recency_ends, &mut recency_times, &mut recency_indices, &mut leaf_pages, &mut leaf_columns)?;
        let ((id, _), length) = fields.iter().zip(&mut leg_lengths).find(|((_, field), _)| field.name() == name)
            .ok_or_else(|| invalid(format!("Metadata schema has no {name} leg")))?;
        ids.push(id);
        offsets.push(i32::try_from(*length).map_err(invalid)?);
        *length += 1;
    }
    let parts = NativeLegParts { iid: Some(iid), recency: Some((recency_ends, recency_times, recency_indices)), leaves: Some((leaf_pages, leaf_columns)) };
    Ok((ids, offsets, leg_lengths, parts))
}

fn push_native_node_part<'a>(
    node: &'a MetadataNode,
    iid: &mut Vec<Option<i32>>,
    recency_ends: &mut ListEnds, recency_times: &mut Vec<i64>, recency_indices: &mut Vec<i32>,
    leaf_pages: &mut Vec<i32>, leaf_columns: &mut Vec<&'a LeafColumns>,
) -> Result<&'static str> {
    match node {
        MetadataNode::Nil => Ok("nil"),
        MetadataNode::IidBranch(children) => {
            for child in children { iid.push(child.map(i32::try_from).transpose().map_err(invalid)?); }
            Ok("branch-iid")
        }
        MetadataNode::RecencyBranch(children) => {
            for (ceiling, child) in children {
                recency_times.push(ceiling.0);
                recency_indices.push(i32::try_from(*child).map_err(invalid)?);
            }
            push_length(recency_ends, children.len())?;
            Ok("branch-recency")
        }
        MetadataNode::Leaf { data_page_index, columns } => {
            leaf_pages.push(i32::try_from(*data_page_index).map_err(invalid)?);
            leaf_columns.push(columns);
            Ok("leaf")
        }
    }
}

fn build_native_leg_array(field: &Field, len: usize, parts: &mut NativeLegParts<'_>) -> Result<ArrayRef> {
    let repeated = || invalid("Metadata schema repeats a node leg");
    match field.name().as_str() {
        "nil" => Ok(Arc::new(NullArray::new(len)) as ArrayRef),
        "branch-iid" => {
            let ends = (0..=len).map(|index| i32::try_from(index * 4).map_err(invalid)).collect::<Result<_>>()?;
            build_list(field, ends, Arc::new(Int32Array::from(parts.iid.take().ok_or_else(repeated)?)))
        }
        "branch-recency" => {
            let (ends, times, indices) = parts.recency.take().ok_or_else(repeated)?;
            let records = build_struct(list_item(field)?, vec![
                Arc::new(TimestampMicrosecondArray::from(times).with_timezone("UTC")),
                Arc::new(Int32Array::from(indices)),
            ], None, ends.total())?;
            build_list(field, ends.into_offsets(), records)
        }
        "leaf" => {
            let (pages, columns) = parts.leaves.take().ok_or_else(repeated)?;
            let DataType::Struct(children) = field.data_type() else { return Err(invalid("Metadata leaf is not a struct")); };
            let columns_field = children.find("columns").ok_or_else(|| invalid("Missing metadata field: columns"))?.1;
            build_struct(field, vec![Arc::new(Int32Array::from(pages)), build_leaf_columns(columns_field, &columns)?], None, len)
        }
        _ => build_field_values(field, &[]),
    }
}

fn stored_statistics(field: &Field, array: &dyn Array, row: usize) -> Option<StoredStatistics> {
    let DataType::List(item) = field.data_type() else { return None; };
    let list = array.as_any().downcast_ref::<ListArray>()?;
    if list.is_null(row) || field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) {
        return None;
    }
    let offsets = list.value_offsets();
    Some(StoredStatistics { field: Arc::clone(item), records: Arc::clone(list.values()),
        rows: *offsets.get(row)? as usize..*offsets.get(row + 1)? as usize })
}

fn required<'a>(fields: &'a StructFields<Value>, key: &str) -> Result<&'a Value> {
    fields.get(key).ok_or_else(|| damaged(format!("Missing metadata field: {key}")))
}

fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_TRIE_METADATA.says(message) }

fn unread(error: std::io::Error) -> Anomaly { crate::errors::CORRUPT_TRIE_METADATA.unread(error) }

fn stored(error: Anomaly) -> Anomaly { crate::errors::CORRUPT_TRIE_METADATA.stored(error) }

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_TRIE_METADATA, error.to_string())
}

#[cfg(test)]
mod metadata_wave_tests {
    use super::*;
    use crate::event::{StoredEvent, StoredOperation};
    use rtdb_storage_encoding::id::Iid;

    #[test]
    fn a_measured_point_prefix_checks_the_cache_grant_and_retains_only_the_owned_directory() {
        struct Traced<'a> {
            reader: Cursor<&'a [u8]>,
            seeks: Vec<SeekFrom>,
            reads: Vec<(u64, usize)>,
        }
        impl Seek for Traced<'_> {
            fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
                self.seeks.push(to);
                self.reader.seek(to)
            }
        }
        impl Read for Traced<'_> {
            fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
                self.reads.push((self.reader.position(), bytes.len()));
                self.reader.read(bytes)
            }
        }
        let memory = MemoryBudget::new(1 << 24);
        let cache = MemoryBudget::new(1 << 24);
        let row = StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid::MIN,
            system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: None,
        };
        let batch = crate::batch::build_event_batch(&[row], None, None).unwrap();
        let mut builder = MetadataBuilder::new(false, true, StatsSeed::from_subkey(&[4; 32]));
        builder.write_leaf(&batch).unwrap();
        let file = builder.finish(1).unwrap().0;
        let data = rtdb_ipc::write_file(&batch.schema(), &[batch], &memory).unwrap();
        let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let (index, publication) = file.write_run_index(&directory, Vec::new(), &memory).unwrap();
        let bound = PointDirectory::allocation_bound(&index[..publication.prefix_length as usize]).unwrap();
        let held = memory.used_bytes();
        let open = |short: usize| {
            let mut reader = Traced { reader: Cursor::new(index.as_slice()), seeks: Vec::new(), reads: Vec::new() };
            let result = MetadataFile::read_point_directory(
                &mut reader, Some((&publication, index.len() as u64)), &memory,
                |bytes| { assert_eq!(bytes, bound); Some(cache.reserve(bytes - short).unwrap()) },
            );
            assert_eq!(reader.seeks, [SeekFrom::End(0), SeekFrom::Start(0)]);
            assert_eq!(reader.reads, [(0, 12), (12, publication.prefix_length as usize - 12)]);
            result
        };
        assert_eq!(open(1).err().unwrap().code, crate::errors::RUN_INDEX);
        assert_eq!((memory.used_bytes(), cache.used_bytes()), (held, 0));
        let (length, opened) = open(0).unwrap().unwrap();
        assert_eq!(length, index.len() as u64);
        let mut reader = Cursor::new(index.as_slice());
        reader.set_position(length);
        let (size, discovered) = MetadataFile::read_point_directory(&mut reader, None, &memory, |_| None).unwrap().unwrap();
        assert_eq!(size, length);
        assert_eq!(discovered.directory.pages.digest(0).unwrap(), directory.digest(0).unwrap());
        drop(discovered);
        drop(index);
        assert_eq!(opened.directory.pages.digest(0).unwrap(), directory.digest(0).unwrap());
        assert_eq!((memory.used_bytes(), cache.used_bytes()), (held + bound, bound));
        drop(opened);
        assert_eq!((memory.used_bytes(), cache.used_bytes()), (held, 0));
    }

    #[test]
    fn a_published_header_must_match_before_any_prefix_is_reserved() {
        let memory = MemoryBudget::new(1);
        let publication = RunIndexRef { prefix_length: 24 };
        let mut bytes = [0; 48];
        let read = |bytes: &[u8], length| MetadataFile::read_point_directory(
            &mut Cursor::new(bytes), Some((&publication, length)), &memory, |_| panic!("unexpected admission"),
        ).err().unwrap();
        assert_eq!(read(&bytes, 47).code, crate::errors::CORRUPT_RUN_INDEX.code());
        assert_eq!(read(&bytes, 48).code, crate::errors::CORRUPT_TRIE_METADATA.code());
        let mut plain = Cursor::new(&bytes[..8]);
        assert!(MetadataFile::read_point_directory(&mut plain, None, &memory, |_| None).unwrap().is_none());
        assert_eq!(plain.position(), 0);
        bytes[..8].copy_from_slice(b"RTDBIDX2");
        bytes[8..12].copy_from_slice(&32u32.to_le_bytes());
        assert_eq!(read(&bytes, 48).code, crate::errors::RUN_INDEX_PREFIX.code());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_file_records_the_iid_prefixes_of_its_lowest_and_highest_rows_across_pages() {
        let page = |iids: &[[u8; 16]]| {
            let events: Vec<_> = iids.iter().map(|iid| StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid(*iid),
                system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: None,
            }).collect();
            crate::batch::build_event_batch(&events, None, None).unwrap()
        };
        let mut builder = MetadataBuilder::new(false, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
        assert_eq!(builder.iid_prefixes(), None);
        builder.write_leaf(&page(&[[5; 16], [7; 16]])).unwrap();
        builder.write_leaf(&page(&[[1; 16], [3; 16]])).unwrap();
        builder.write_leaf(&page(&[[6; 16]])).unwrap();
        assert_eq!(builder.iid_prefixes(), Some(crate::IidPrefixRange::covering(Iid([1; 16]), Iid([7; 16]))));
    }

    #[test]
    fn a_file_with_a_row_that_no_reader_would_find_is_refused() {
        let page = |iids: &[[u8; 16]]| {
            let events: Vec<_> = iids.iter().map(|iid| StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid(*iid),
                system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: None,
            }).collect();
            crate::batch::build_event_batch(&events, None, None).unwrap()
        };
        let file = |children: fn(usize, usize) -> [Option<usize>; 4]| {
            let mut builder = MetadataBuilder::new(false, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
            let low = builder.write_leaf(&page(&[[0x01; 16], [0x3f; 16]])).unwrap();
            let high = builder.write_leaf(&page(&[[0x40; 16]])).unwrap();
            builder.write_iid_branch(children(low, high)).unwrap();
            builder
        };
        file(|low, high| [Some(low), Some(high), None, None]).require_placed(&[]).unwrap();
        assert!(file(|low, high| [Some(high), Some(low), None, None]).require_placed(&[]).is_err(), "two pages changed places");
        assert!(file(|low, _| [Some(low), None, None, None]).require_placed(&[]).is_err(), "a page is not in the tree");
        assert!(file(|low, high| [Some(low), Some(high), None, None]).require_placed(&[0]).is_err(), "a row is not in the partition");
        MetadataBuilder::new(false, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32])).require_placed(&[]).unwrap();
    }

    #[test]
    fn sketch_json_streams_sorted_base64_and_borrows_unescaped_values() {
        use base64::{Engine, engine::general_purpose::STANDARD};
        use rtdb_storage_encoding::hll::Hll;
        use std::borrow::Cow;

        let sketches = BTreeMap::from([
            ("λ\n\"".to_owned(), Hll::new(2048).unwrap().into_bytes()),
            ("a".to_owned(), Hll::default().into_bytes()),
            ("z".to_owned(), Hll::new(2).unwrap().into_bytes()),
        ]);
        let expected = sketches.iter().map(|(name, sketch)| (name, STANDARD.encode(sketch))).collect::<BTreeMap<_, _>>();
        let mut file = MetadataFile::from_nodes(vec![MetadataNode::Nil], false).unwrap().with_column_sketches(&sketches).unwrap();
        let json = file.schema().metadata().get(COLUMN_SKETCHES).unwrap();
        assert_eq!(*json, serde_json::to_string(&expected).unwrap());
        let borrowed: BTreeMap<String, EncodedSketch<'_>> = serde_json::from_str(json).unwrap();
        assert!(borrowed.values().all(|value| matches!(&value.0, Cow::Borrowed(_))));
        drop(borrowed);
        assert_eq!(file.column_sketches().unwrap(), Some(sketches));

        let escaped = STANDARD.encode([0; 8]).replacen('A', r"\u0041", 1);
        let json = format!(r#"{{"z":"!","z":"{escaped}"}}"#);
        Arc::make_mut(&mut file.schema).metadata.insert(COLUMN_SKETCHES, json);
        assert_eq!(file.column_sketches().unwrap(), Some(BTreeMap::from([("z".to_owned(), vec![0; 8])])));
        for invalid in [r#"{"z":"!"}"#, r#"{"z":"AA=="}"#, r#"{"z":17}"#] {
            Arc::make_mut(&mut file.schema).metadata.insert(COLUMN_SKETCHES, invalid);
            assert!(file.column_sketches().is_err());
        }
    }

    #[test]
    fn statistics_share_the_sketch_map_but_never_carry_the_directory() {
        let memory = MemoryBudget::new(1 << 24);
        let batch = RecordBatch::try_from_iter([("v", Arc::new(Int32Array::from(vec![17])) as ArrayRef)]).unwrap();
        let data = rtdb_ipc::write_file(&batch.schema(), &[batch], &memory).unwrap();
        let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let file = MetadataFile::from_nodes(vec![MetadataNode::Nil], false).unwrap();
        let unique = Arc::as_ptr(file.schema());
        let sketches = BTreeMap::from([("v".to_owned(), rtdb_storage_encoding::hll::Hll::default().into_bytes())]);
        let file = file.with_column_sketches(&sketches).unwrap();
        assert_eq!(Arc::as_ptr(file.schema()), unique);
        let suffix = sketch_metadata(file.schema());
        assert!(Arc::ptr_eq(suffix.as_arc().unwrap(), file.schema().metadata().as_arc().unwrap()));
        let combined = file.clone().with_page_directory(&directory).unwrap();
        assert_ne!(Arc::as_ptr(combined.schema()), unique);
        assert_eq!(file.schema().metadata().len(), 1);
        assert_eq!(combined.schema().metadata().len(), 2);
        assert_eq!(sketch_metadata(combined.schema()), suffix);
        let just_directory = MetadataFile::from_nodes(vec![MetadataNode::Nil], false).unwrap()
            .with_page_directory(&directory).unwrap();
        assert!(sketch_metadata(just_directory.schema()).is_empty());
        assert_eq!(combined.column_sketches().unwrap(), Some(sketches));
    }

    #[test]
    fn sketch_updates_cover_only_admitted_columns_and_match_the_page_union() {
        fn sketches(builder: &MetadataBuilder) -> &BTreeMap<String, rtdb_storage_encoding::hll::Hll> {
            let SketchFold::Folding(sketches) = &builder.sketches else { panic!("expected sketches") };
            sketches
        }
        let page = |iid, name: &str, value| {
            let row = StructFields::from([
                ("both".to_owned(), Value::I64(value)),
                (name.to_owned(), Value::Utf8(name.to_owned())),
            ]);
            let fields = row.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect::<StructFields<_>>();
            let event = StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None, iid,
                system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::Put(row), recency: None,
            };
            crate::batch::build_event_batch(&[event], Some(fields), None).unwrap()
        };
        let seed = StatsSeed::from_subkey(&[4; 32]);
        let (first, last) = (page(Iid::MIN, "a", 17), page(Iid::MAX, "z", 23));
        let mut builder = MetadataBuilder::new(false, true, seed).sketching();
        let left = builder.write_leaf(&first).unwrap();
        let held = sketches(&builder)["a"].as_bytes().as_ptr();
        let before = sketches(&builder).clone();
        builder.row_count = i64::MAX;
        assert!(builder.write_leaf(&last).is_err());
        assert_eq!(sketches(&builder), &before);
        assert_eq!(builder.nodes.len(), 1);
        builder.row_count = 1;
        let right = builder.write_leaf(&last).unwrap();
        assert_eq!(sketches(&builder)["a"].as_bytes().as_ptr(), held);
        builder.write_iid_branch([Some(left), None, None, Some(right)]).unwrap();
        let mut expected = crate::hll::from_event_batch(&first, 0..1, seed).unwrap();
        for (name, sketch) in crate::hll::from_event_batch(&last, 0..1, seed).unwrap() {
            let combined = match expected.get(&name) {
                Some(earlier) => rtdb_storage_encoding::hll::combine_hll_registers(earlier, &sketch).unwrap(),
                None => sketch,
            };
            expected.insert(name, combined);
        }
        let file = builder.finish(1).unwrap().0;
        assert_eq!(file.column_sketches().unwrap(), Some(expected));
    }

    #[test]
    fn page_reservation_visits_every_nested_array_and_put_column_once() {
        fn charge(array: &ArrayData) -> usize {
            let bloom = match array.data_type() {
                DataType::Utf8 | DataType::Binary | DataType::FixedSizeBinary(_) => crate::bloom::BLOOM_K as usize * 4,
                _ => 0,
            };
            4096 + (32 + bloom) * array.len() + array.child_data().iter().map(charge).sum::<usize>()
        }
        let row = StructFields::from([
            ("tags".to_owned(), Value::list(vec![Value::Binary(vec![1]), Value::Binary(vec![2])])),
            ("label".to_owned(), Value::Utf8("event".to_owned())),
        ]);
        let fields = row.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect::<StructFields<_>>();
        let event = StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid::MIN,
            system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::Put(row), recency: None,
        };
        let page = crate::batch::build_event_batch(&[event], Some(fields), None).unwrap();
        let expected = 4 * page.get_array_memory_size() + 65_536 + 16 * page.num_rows()
            + page.columns().iter().map(|column| charge(&column.to_data())).sum::<usize>();
        let sketch = |name: &str| (name.len() + rtdb_storage_encoding::hll::DEFAULT_REGISTER_COUNT * 4 + 256) * 2;
        assert_eq!(page_metadata_reservation(&page, false).unwrap(), expected);
        assert_eq!(page_metadata_reservation(&page, true).unwrap(), expected + sketch("tags") + sketch("label"));
    }

    #[test]
    fn summary_and_plain_leaf_writes_agree_on_recency_bytes_and_reservations() {
        let seed = StatsSeed::from_subkey(&[1; 32]);
        let memory = MemoryBudget::new(1 << 24);
        for recency in [true, false] {
            let event = StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid::MAX,
                system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::DELETE,
                recency: recency.then_some(Timestamp(42)),
            };
            let page = crate::batch::build_event_batch_with_recency(&[event], None, None, recency).unwrap();
            let mut mismatch = MetadataBuilder::new(!recency, true, seed);
            let error = mismatch.write_leaf_reserved(&page, &memory).err().unwrap();
            assert_eq!(mismatch.write_leaf_with_summary_reserved(&page, &memory).err().unwrap(), error);
            assert!(mismatch.nodes.is_empty());
            assert_eq!(memory.used_bytes(), 0);

            let mut plain = MetadataBuilder::new(recency, true, seed).sketching();
            let mut together = MetadataBuilder::new(recency, true, seed).sketching();
            let (left, held) = plain.write_leaf_reserved(&page, &memory).unwrap();
            let (right, charged, summary) = together.write_leaf_with_summary_reserved(&page, &memory).unwrap();
            assert_eq!((left, held.bytes()), (right, charged.bytes()));
            assert_eq!(summary.unwrap().recency_range(), recency.then_some((Timestamp(42), Timestamp(42))));
            let (left, left_descriptor) = plain.finish(1).unwrap();
            let (right, right_descriptor) = together.finish(1).unwrap();
            assert_eq!(left_descriptor, right_descriptor);
            assert_eq!(left.write(&memory).unwrap(), right.write(&memory).unwrap());
            drop((held, charged));
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn metadata_page_summary_preserves_the_exact_position_range_or_leaves_it_unknown() {
        use rtdb_storage_encoding::{time::EventPosition, coord::Version, position::TxId};

        let event = |iid, transaction: Option<i64>, operation| StoredEvent {
            position: transaction.map(|transaction| EventPosition { transaction: TxId(transaction), ordinal: 0 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([iid; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation,
            recency: None,
        };
        let memory = MemoryBudget::new(1 << 20);
        let mut builder = MetadataBuilder::new(false, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
        let positioned = crate::batch::build_event_batch(&[
            event(1, Some(4), StoredOperation::DELETE),
            event(2, Some(7), StoredOperation::Erase),
        ], None, None).unwrap();
        let (first, first_charge, summary) = builder.write_leaf_with_summary_reserved(&positioned, &memory).unwrap();
        let known = summary.unwrap();
        assert_eq!(first, 0);
        assert_eq!(known.iid_range(), (Iid([1; 16]), Iid([2; 16])));
        assert_eq!(known.position_range(), Some((Version(4), Version(7))));
        assert!(known.may_hold_erase());

        let incomplete = crate::batch::build_event_batch(&[
            event(3, None, StoredOperation::DELETE),
            event(4, None, StoredOperation::DELETE),
        ], None, None).unwrap();
        let (second, second_charge, summary) = builder.write_leaf_with_summary_reserved(&incomplete, &memory).unwrap();
        assert_eq!(second, 1);
        let unknown = summary.unwrap();
        assert_eq!(unknown.position_range(), None);
        assert_eq!(crate::trie::summarize_derived([known, unknown]).unwrap().position_range(), None);
        drop((first_charge, second_charge));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn metadata_schema_keeps_first_field_and_union_leg_order_with_repeated_page_layouts() {
        let page = |names: [&str; 2]| {
            let fields: Fields = names.into_iter()
                .map(|name| Field::new(name, DataType::Int32, false)).collect();
            let value: ArrayRef = Arc::new(Int32Array::from(vec![1]));
            let arrays = vec![value; names.len()];
            let records = StructArray::try_new(fields, arrays, None).unwrap();
            LeafColumns(Arc::new(LeafSource::Page(records, Arc::default(), 0)))
        };
        let decoded = LeafColumns::new(vec![Value::Struct(StructFields::from([
            ("quantity".into(), Value::F64(1.0)),
            ("decoded-only".into(), Value::Bool(true)),
        ]))]);
        let sources = [
            page(["left-only", "quantity"]),
            page(["right-only", "left-only"]),
            decoded,
            page(["left-only", "quantity"]),
        ];
        let nodes = sources.into_iter().enumerate()
            .map(|(data_page_index, columns)| MetadataNode::Leaf { data_page_index, columns }).collect();
        let file = MetadataFile::from_nodes(nodes, false).unwrap();
        let DataType::Union(legs, _) = file.schema.field(0).data_type() else { panic!("expected node union") };
        let (_, leaf) = legs.iter().find(|(_, field)| field.name() == "leaf").unwrap();
        let DataType::Struct(fields) = leaf.data_type() else { panic!("expected leaf fields") };
        let item = list_item(fields.find("columns").unwrap().1).unwrap();
        let DataType::Struct(fields) = item.data_type() else { panic!("expected statistics fields") };
        let names = fields.iter().map(|field| field.name().as_str()).collect::<Vec<_>>();
        assert_eq!(names, ["col-name", "root-col?", "count", "left-only", "quantity", "right-only", "decoded-only"]);
        assert!(fields.find("left-only").unwrap().1.is_nullable());
        let DataType::Union(legs, _) = fields.find("quantity").unwrap().1.data_type() else { panic!("expected quantity union") };
        let types = legs.iter().map(|(_, leg)| leg.data_type()).collect::<Vec<_>>();
        assert_eq!(types, [&DataType::Int32, &DataType::Null, &DataType::Float64]);
    }

    #[test]
    fn a_part_that_is_closed_before_the_end_of_a_row_is_refused() {
        let event = |iid: u8, end: i64| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([iid; 16]),
            system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: Some(Timestamp(end)),
        };
        let page = |events: &[StoredEvent]| crate::batch::build_event_batch_with_recency(events, None, None, true).unwrap();
        let mut file = MetadataBuilder::new(true, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
        let early = file.write_leaf(&page(&[event(1, 40), event(2, 90)])).unwrap();
        let late = file.write_leaf(&page(&[event(0x81, 70)])).unwrap();
        let branch = file.write_iid_branch([Some(late), None, Some(early), None]).unwrap();
        for node in [early, branch] {
            assert!(file.write_recency_branch(vec![(Timestamp(89), node)]).is_err());
            assert!(file.write_recency_branch(vec![(Timestamp(70), late), (Timestamp(90), node)]).is_ok());
        }
    }

    #[test]
    fn rebuilt_columns_share_struct_fields_and_keep_nested_absences_and_offsets() {
        let fields = Fields::from(vec![
            Field::new("bloom", DataType::Binary, true),
            Field::new("bounds", DataType::List(Arc::new(Field::new("item", DataType::Float64, true))), true),
        ]);
        let field = Field::new("columns", DataType::List(Arc::new(Field::new("column", DataType::Struct(fields.clone()), true))), true);
        let blob = vec![37; 65539];
        let first = Value::list(vec![
            Value::Struct(StructFields::from([
                ("bloom".into(), Value::Binary(blob.clone())),
                ("bounds".into(), Value::list(vec![Value::F64(-2.0), Value::Null, Value::F64(4.0)])),
            ])),
            Value::Null,
        ]);
        let last = Value::list(vec![Value::Struct(StructFields::from([("bounds".into(), Value::list(vec![]))]))]);
        let array = build_field_values(&field, &[&first, &Value::Undefined, &Value::list(vec![]), &last]).unwrap();
        let lists = array.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(lists.value_offsets(), &[0, 2, 2, 2, 3]);
        assert!(lists.is_null(1) && lists.is_valid(2));
        let records = lists.values().as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(records.fields().as_ptr(), fields.as_ptr());
        assert!(records.is_null(1) && records.is_valid(2));
        let blooms = records.column(0).as_any().downcast_ref::<arrow_array::BinaryArray>().unwrap();
        assert_eq!(blooms.value(0), blob.as_slice());
        assert!(blooms.is_null(1) && blooms.is_null(2));
        let bounds = records.column(1).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(bounds.value_offsets(), &[0, 3, 3, 3]);
        assert!(bounds.is_null(1) && bounds.is_valid(2));
        let floats = bounds.values().as_any().downcast_ref::<arrow_array::Float64Array>().unwrap();
        assert_eq!(floats.iter().collect::<Vec<_>>(), [Some(-2.0), None, Some(4.0)]);
        assert!(build_field_values(&field, &[&first, &Value::I32(1)]).is_err());
    }

    #[test]
    fn metadata_typed_legs_match_the_legacy_ipc_bytes() {
        for recency in [false, true] {
            for blooms in [false, true] {
                let mut file = MetadataBuilder::new(recency, blooms, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
                file.write_nil().unwrap();
                let values = [
                    Value::F64(-0.0),
                    Value::Utf8("s".repeat(2000)),
                    Value::F64(f64::INFINITY),
                    Value::Bool(true),
                    Value::F64(-0.0),
                ];
                for (index, value) in values.into_iter().enumerate() {
                    let value = if index == 3 {
                        value
                    } else {
                        Value::Struct(StructFields::from([("n".into(), value)]))
                    };
                    let row = StructFields::from([
                        ("a".to_owned(), Value::list(vec![Value::I32(9)])),
                        ("b".to_owned(), value),
                        ("c".to_owned(), Value::F64(f64::from_bits(0x7ff8_0000_0000_0013))),
                        ("d".to_owned(), Value::Null),
                    ]);
                    let fields = row.iter().map(|(name, val)| (name.clone(), val.logical_type())).collect::<StructFields<_>>();
                    let events = [StoredEvent {
                        position: None,
                        origin: None, commit_position: 0, entity_key: None, iid: Iid([index as u8; 16]),
                        system_from: Timestamp(10), valid_time: Interval::ALL,
                        operation: StoredOperation::Put(row), recency: recency.then_some(Timestamp(100)),
                    }];
                    let page = crate::batch::build_event_batch_with_recency(&events, Some(fields), None, recency).unwrap();
                    let leaf = file.write_leaf(&page).unwrap();
                    let MetadataNode::Leaf { columns, .. } = &file.nodes[leaf] else { panic!("expected leaf") };
                    assert!(matches!(columns.0.as_ref(), LeafSource::Page(_, _, _)));
                    assert_eq!(columns.statistics().unwrap().root_column("a").unwrap().count(), Some(1));
                }
                let first = file.write_iid_branch([Some(1), Some(2), Some(3), Some(4)]).unwrap();
                let branch = file.write_iid_branch([Some(first), None, Some(5), None]).unwrap();
                if recency {
                    file.write_recency_branch(vec![(Timestamp(100), branch), (Timestamp::MAX, 0)]).unwrap();
                } else {
                    file.write_iid_branch([Some(branch), Some(0), None, None]).unwrap();
                }
                let (file, _) = file.finish(35 * 86_400_000_000).unwrap();
                let old_nodes = file.nodes.iter().map(|node| match node {
                    MetadataNode::Leaf { data_page_index, columns } => MetadataNode::Leaf {
                        data_page_index: *data_page_index, columns: LeafColumns::new(columns.values().unwrap().into_owned()),
                    },
                    node => node.clone(),
                }).collect::<Vec<_>>();
                let legacy = MetadataFile::from_nodes(old_nodes, recency).unwrap();
                assert_eq!(file.schema(), legacy.schema());
                let bytes = file.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
                assert_eq!(bytes, rtdb_ipc::write_file(legacy.schema(), &[legacy.imported_batch().unwrap()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
                let mut mixed = file.nodes.iter().map(|node| match node {
                    MetadataNode::Leaf { data_page_index, columns } => {
                        let LeafSource::Page(records, physical, base) = columns.0.as_ref() else { panic!("expected page statistics") };
                        let records = crate::statistics::offset_page_children(records, -i32::try_from(*base).unwrap()).unwrap();
                        let own = LeafColumns(Arc::new(LeafSource::Page(records, Arc::clone(physical), 0)));
                        MetadataNode::Leaf { data_page_index: *data_page_index, columns: LeafColumns::new(own.values().unwrap().into_owned()) }
                    }
                    node => node.clone(),
                }).collect::<Vec<_>>();
                mixed[1] = file.nodes[1].clone();
                mixed[5] = file.nodes[5].clone();
                let mixed = MetadataFile::from_nodes(mixed, recency).unwrap();
                assert_eq!(mixed.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(), bytes);
                let loaded = MetadataFile::read(bytes.into()).unwrap();
                assert_eq!(loaded.leaves(), file.leaves());
                let MetadataNode::Leaf { columns, .. } = &loaded.nodes[2] else { panic!("expected leaf") };
                let LeafSource::Stored { statistics: Some(cached), .. } = columns.0.as_ref() else { panic!("expected cached metadata positions") };
                let stats = columns.statistics().unwrap();
                let StatisticsSource::Records { records, .. } = &stats.0 else { panic!("expected typed statistics") };
                assert!(std::ptr::eq(*records, cached.records.as_any().downcast_ref::<StructArray>().unwrap()));
                assert_eq!(stats.root_column("b").unwrap().count(), Some(1));
            }
        }

    }

    #[test]
    fn a_name_scan_keeps_unnamed_rows_and_the_first_root_after_nested_matches() {
        use rtdb_storage_encoding::logical::{RunEndWidth, ScalarType};

        let text = LogicalType::Scalar(ScalarType::Utf8);
        let runs = text.clone().run_end_encoded(RunEndWidth::I32).unwrap();
        for (ty, direct) in [(text, true), (runs, false)] {
            let names = ["left", "v", "v", "v", "v", "tail"].map(|name| Value::Utf8(name.to_owned()));
            let records = StructArray::try_new(Fields::from(vec![
                Field::new("root-col?", DataType::Boolean, false),
                rtdb_columnar::to_field("col-name", &ty).unwrap(),
            ]), vec![
                Arc::new(BooleanArray::from(vec![true, false, false, true, true, true])),
                rtdb_columnar::build_array(&ty, &names).unwrap(),
            ], None).unwrap();
            let field = Field::new("item", records.data_type().clone(), false);
            let statistics = LeafStatistics(StatisticsSource::stored(&field, &records, 1..5));
            assert_eq!(statistics.direct_names().is_some(), direct);
            assert_eq!(statistics.named("v").count(), 4);
            assert_eq!(statistics.placed_root("v").unwrap().0, 2);
            assert!(statistics.root_column("left").is_none());
            assert!(statistics.root_column("tail").is_none());
        }

        let records = StructArray::try_new(Fields::from(vec![Field::new("col-name", DataType::Utf8, true)]),
            vec![Arc::new(arrow_array::StringArray::from(vec![None, Some(""), Some("a")]))], None).unwrap();
        let field = Field::new("item", records.data_type().clone(), false);
        let statistics = LeafStatistics(StatisticsSource::stored(&field, &records, 0..3));
        let names = statistics.column_entries().map(|(_, name, _)| name).collect::<Vec<_>>();
        assert_eq!(names, [None, Some(""), Some("a")]);
        assert_eq!(statistics.named("").count(), 1);
    }

    #[test]
    fn direct_statistics_preserve_leaf_offsets_and_respect_masked_structs() {
        let fields = Fields::from(vec![
            Field::new("col-name", DataType::Utf8, false),
            Field::new("root-col?", DataType::Boolean, false),
            Field::new("count", DataType::Int64, false),
        ]);
        let item = Field::new("column", DataType::Struct(fields.clone()), true);
        for masked in [true, false] {
            let rows = StructArray::try_new(fields.clone(), vec![
                Arc::new(arrow_array::StringArray::from(vec!["_iid", "_iid", "_iid", "tail"])),
                Arc::new(BooleanArray::from(vec![true, true, true, true])),
                Arc::new(arrow_array::Int64Array::from(vec![7, 9, 11, 12])),
            ], masked.then(|| NullBuffer::from(vec![true, false, true, true]))).unwrap();
            let statistics = LeafStatistics(StatisticsSource::stored(&item, &rows, 1..3));
            let general = LeafStatistics(StatisticsSource::Arrow { field: &item, records: &rows, rows: 1..3 });
            assert_eq!(matches!(&statistics.0, StatisticsSource::Records { .. }), !masked);
            assert_eq!(statistics.base_offset(), 1);
            assert_eq!(statistics.rows(), Some(if masked { 11 } else { 9 }));
            assert_eq!(statistics.rows(), general.rows());
            assert!(statistics.root_column("tail").is_none());
            assert_eq!(statistics.named("_iid").count(), general.named("_iid").count());
        }
    }

    #[test]
    fn time_lookup_uses_the_first_root_even_when_one_bound_is_missing() {
        let time = |name: &str, root, value| Value::Struct(StructFields::from([
            ("col-name".to_owned(), Value::Utf8(name.to_owned())),
            ("root-col?".to_owned(), Value::Bool(root)),
            ("date-times".to_owned(), Value::Struct(StructFields::from([
                ("min".to_owned(), value), ("max".to_owned(), Value::F64(13.0)),
            ]))),
        ]));
        let rows = [
            time("_system_from", false, Value::F64(3.0)),
            time("_valid_to", true, Value::F64(7.0)),
            time("_system_from", true, Value::Null),
            time("_system_from", true, Value::F64(11.0)),
            time("_valid_from", false, Value::F64(8.0)),
            time("_valid_from", true, Value::F64(9.0)),
            time("_valid_from", true, Value::F64(12.0)),
        ];
        for end in 0..=rows.len() {
            let columns = LeafColumns::new(rows[..end].to_vec());
            let statistics = columns.statistics().unwrap();
            let system = statistics.root_column("_system_from");
            let expected = crate::LeafTimes {
                least_valid_from: statistics.root_column("_valid_from").and_then(ColumnStatistics::min_timestamp),
                most_valid_to: statistics.root_column("_valid_to").and_then(ColumnStatistics::max_timestamp),
                least_system_from: system.and_then(ColumnStatistics::min_timestamp),
                most_system_from: system.and_then(ColumnStatistics::max_timestamp),
            };
            assert_eq!(statistics.times(), expected);
            assert_eq!(expected.least_system_from, None);
        }
    }

    #[test]
    fn a_struct_must_account_for_every_child_before_its_list_can_prune() {
        let column = |name: &str| Value::Struct(StructFields::from([
            ("col-name".to_owned(), Value::Utf8(name.to_owned())),
            ("root-col?".to_owned(), Value::Bool(false)),
        ]));
        for (places, present) in [
            (vec![Value::I32(2), Value::I32(1)], true),
            (vec![Value::I32(1), Value::I32(2)], true),
            (vec![Value::I32(2), Value::Null], false),
            (vec![Value::Null, Value::I32(2)], false),
            (vec![Value::I32(1)], false),
            (vec![], false),
        ] {
            let root = Value::Struct(StructFields::from([
                ("col-name".to_owned(), Value::Utf8("c".to_owned())),
                ("root-col?".to_owned(), Value::Bool(true)),
                ("list".to_owned(), Value::I32(0)),
                ("struct".to_owned(), Value::list(places)),
            ]));
            let columns = LeafColumns::new(vec![column("element"), column("a"), column("b"), root]);
            let statistics = columns.statistics().unwrap();
            assert_eq!(statistics.list_element_column("c").and_then(ColumnStatistics::name), present.then_some("element"));
        }
    }

    #[test]
    fn timestamp_statistics_round_outward_with_either_endpoint_missing() {
        let columns = LeafColumns::new(vec![Value::Struct(StructFields::from([
            ("col-name".into(), Value::Utf8("from".into())),
            ("root-col?".into(), Value::Bool(true)),
            ("date-times".into(), Value::Struct(StructFields::from([
                ("max".into(), Value::F64(-2.0)),
            ]))),
        ]))]);
        let statistics = columns.statistics().unwrap();
        let from = statistics.root_column("from").unwrap();
        assert_eq!(from.min_timestamp(), None);
        assert!(from.max_timestamp().unwrap() > Timestamp(-2_000_000));
    }

    #[test]
    fn metadata_statistics_assembly_preserves_sliced_masks_and_nested_bound_bytes() {
        use arrow_array::Float64Array;

        let min = Field::new("min", DataType::Float64, false);
        let max = Field::new("max", DataType::Float64, false);
        let wide = StructArray::try_new(
            vec![min.clone(), max.clone()].into(),
            vec![
                Arc::new(Float64Array::from(vec![5.0, f64::from_bits(0x7ff8_0000_0000_0013), -0.0])),
                Arc::new(Float64Array::from(vec![9.0, 7.0, f64::INFINITY])),
            ],
            Some(NullBuffer::from(vec![true, false, true])),
        ).unwrap();
        let narrow = StructArray::try_new(
            vec![max.clone()].into(),
            vec![Arc::new(Float64Array::from(vec![f64::NEG_INFINITY]))],
            None,
        ).unwrap();
        let page = |bounds: StructArray| {
            let fields = vec![Field::new("numbers", bounds.data_type().clone(), true)].into();
            StructArray::try_new(fields, vec![Arc::new(bounds)], None).unwrap()
        };
        let first = page(wide).slice(1, 2);
        let empty = first.slice(0, 0);
        let absent = StructArray::new_empty_fields(2, None);
        let last = page(narrow);
        let bounds = DataType::Struct(vec![min.with_nullable(true), max].into());
        let field = Field::new("statistics", DataType::Struct(vec![Field::new("numbers", bounds, true)].into()), false);
        let sources = [&first, &empty, &absent, &last];
        let aligned = sources.iter().map(|&array| align_statistics(&field, array).unwrap()).collect::<Vec<_>>();
        let aligned = aligned.iter().map(AsRef::as_ref).collect::<Vec<_>>();
        let spans = sources.into_iter().map(|array| StatisticsSpan::Present(array)).collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(vec![field.clone()]));
        let encode = |array: ArrayRef| {
            let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
            rtdb_ipc::write_file(&schema, &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
        };

        let actual = assemble_statistics(&field, &spans, 5).unwrap();
        let budget = MemoryBudget::new(1 << 20);
        let expected = Arc::clone(rtdb_columnar::kernel::concat_from_arrays(&aligned, &budget).unwrap().array());
        assert_eq!(encode(actual), encode(expected));
    }

    #[test]
    fn metadata_cached_extended_statistics_borrow_active_bloom_bytes() {
        use rtdb_storage_encoding::logical::{RunEndWidth, ScalarType};

        let count_type = LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(LogicalType::Scalar(ScalarType::I64)) };
        let bitmap = crate::bloom::BloomFilter::default().to_bytes().unwrap();
        let bytes = Arc::new(arrow_array::BinaryArray::from_iter_values([bitmap.as_slice()]));
        let bitmap_pointer = bytes.value(0).as_ptr();
        let statistics = StructArray::try_new(vec![
            Field::new("col-name", DataType::Utf8, false),
            Field::new("root-col?", DataType::Boolean, false),
            rtdb_columnar::to_field("count", &count_type).unwrap(),
            Field::new("bytes", DataType::Struct(vec![Field::new("bloom", DataType::Binary, true)].into()), true),
        ].into(), vec![
            Arc::new(arrow_array::StringArray::from(vec!["name"])),
            Arc::new(arrow_array::BooleanArray::from(vec![true])),
            rtdb_columnar::build_array(&count_type, &[Value::I64(2)]).unwrap(),
            Arc::new(StructArray::try_new(vec![Field::new("bloom", DataType::Binary, true)].into(), vec![bytes], None).unwrap()),
        ], None).unwrap();
        let item = Arc::new(Field::new("$data$", statistics.data_type().clone(), false));
        let array: ArrayRef = Arc::new(ListArray::try_new(item, OffsetBuffer::new(vec![0, 1].into()), Arc::new(statistics), None).unwrap());
        let field = Arc::new(Field::new("columns", array.data_type().clone(), false));
        assert!(typed_statistics_layout(&field));
        let stored = stored_statistics(&field, array.as_ref(), 0).unwrap();
        let columns = LeafColumns(Arc::new(LeafSource::Stored { field, columns: array, offset: 0, statistics: Some(stored) }));
        let stats = columns.statistics().unwrap();
        let column = stats.root_column("name").unwrap();
        assert_eq!(column.count(), Some(2));
        let bloom = column.bloom().unwrap();
        assert_eq!(bloom.as_ptr(), bitmap_pointer);
        assert_eq!(bloom, bitmap.as_slice());
    }

    #[test]
    fn metadata_ipc_in_memory_buffer_outlives_its_reader() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(arrow_array::Int64Array::from(vec![-1, 4, 6]))]).unwrap();
        let bytes: Arc<[u8]> = rtdb_ipc::write_file(&schema, &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into();
        let range = bytes.as_ptr_range();
        let mut file = ArrowFile::open(Arc::clone(&bytes), None).unwrap();
        let read = file.read_page(0).unwrap();
        let n = read.column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
        assert!(range.contains(&n.values().as_ptr().cast::<u8>()));
        drop(file);
        drop(bytes);
        assert_eq!(n.values().as_ref(), &[-1, 4, 6]);
    }

    #[test]
    fn a_column_of_lists_and_sets_has_no_one_element_summary() {
        let put = |iid: u8, units: Value| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([iid; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_units".to_owned(), units)])), recency: None,
        };
        let listed = Value::list(vec![Value::Binary(b"a".to_vec())]);
        let set = Value::Set(vec![Value::Binary(b"z".to_vec())]);
        for (events, one) in [
            (vec![put(1, listed.clone())], true), (vec![put(2, set.clone())], true), (vec![put(1, listed), put(2, set)], false),
        ] {
            let types = events.iter().map(|event| match &event.operation {
                StoredOperation::Put(row) => row.get("_units").unwrap().logical_type(),
                _ => unreachable!(),
            }).collect::<Vec<_>>();
            let fields = StructFields::from([("_units".to_owned(), LogicalType::join_all(&types))]);
            let page = crate::batch::build_event_batch(&events, Some(fields), None).unwrap();
            let mut builder = MetadataBuilder::new(false, true, StatsSeed::from_subkey(&[0x3c; 32]));
            builder.write_leaf(&page).unwrap();
            let (file, _) = builder.finish(35 * 86_400_000_000).unwrap();
            let columns = file.nodes().iter().find_map(|node| match node {
                MetadataNode::Leaf { columns, .. } => Some(columns),
                _ => None,
            }).unwrap();
            assert_eq!(columns.statistics().unwrap().list_element_column("_units").is_some(), one);
        }
    }

    #[test]
    fn a_rebuilt_leaf_and_the_leaves_behind_it_keep_their_own_element_summaries() {
        let seed = StatsSeed::from_subkey(&[0x3c; 32]);
        let page = |iid: u8, unit: &[u8], wide: bool| {
            let mut row = StructFields::from([("_units".to_owned(), Value::list(vec![Value::Binary(unit.to_vec())]))]);
            if wide { row.insert("a".to_owned(), Value::list(vec![Value::Binary(b"other".to_vec())])); }
            let fields = row.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect::<StructFields<_>>();
            let events = [StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None,
                iid: Iid([iid; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
                operation: StoredOperation::Put(row), recency: None,
            }];
            crate::batch::build_event_batch(&events, Some(fields), None).unwrap()
        };
        let units = |file: &MetadataFile| file.nodes().iter().filter_map(|node| match node {
            MetadataNode::Leaf { columns, .. } => {
                let statistics = columns.statistics().unwrap();
                let (least, greatest) = statistics.list_element_column("_units").unwrap().byte_bounds().unwrap();
                assert_eq!(least, greatest);
                Some(least.to_vec())
            }
            _ => None,
        }).collect::<Vec<_>>();
        for (before, after) in [(false, true), (true, false), (false, false)] {
            let mut builder = MetadataBuilder::new(false, true, seed);
            let leaves = [(0x10, &b"first"[..], false), (0x50, &b"second"[..], before), (0x90, &b"third"[..], false)]
                .map(|(iid, unit, wide)| builder.write_leaf(&page(iid, unit, wide)).unwrap());
            builder.write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), None]).unwrap();
            let (built, _) = builder.finish(35 * 86_400_000_000).unwrap();
            let read = MetadataFile::read(built.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).unwrap();
            for original in [&built, &read] {
                assert_eq!(units(original), [b"first".to_vec(), b"second".to_vec(), b"third".to_vec()]);
                let mut nodes = original.nodes().to_vec();
                let summaries = crate::statistics::columns_for_event_page(&page(0x50, b"patched", after), true, seed).unwrap();
                nodes[leaves[1]] = MetadataNode::Leaf { data_page_index: 1, columns: LeafColumns::new(summaries) };
                let rebuilt = MetadataFile::from_nodes(nodes, false).unwrap();
                let expected = [b"first".to_vec(), b"patched".to_vec(), b"third".to_vec()];
                assert_eq!(units(&rebuilt), expected);
                assert_eq!(units(&MetadataFile::read(rebuilt.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).unwrap()), expected);
            }
        }
    }

    #[test]
    fn an_element_summary_at_a_wrong_place_answers_nothing() {
        let row = StructFields::from([
            ("_units".to_owned(), Value::list(vec![Value::Binary(b"unit".to_vec())])),
            ("a".to_owned(), Value::list(vec![Value::Binary(b"other".to_vec())])),
        ]);
        let fields = row.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect::<StructFields<_>>();
        let events = [StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([0x10; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
            operation: StoredOperation::Put(row), recency: None,
        }];
        let page = crate::batch::build_event_batch(&events, Some(fields), None).unwrap();
        let summaries = crate::statistics::columns_for_event_page(&page, true, StatsSeed::from_subkey(&[0x3c; 32])).unwrap();
        let units = summaries.iter().position(|summary| summary.field("col-name") == Some(&Value::Utf8("_units".into()))).unwrap();
        for place in 0..summaries.len() {
            let mut stored = summaries.clone();
            let Value::Struct(fields) = &mut stored[units] else { panic!("A summary is a struct") };
            fields.insert("list".into(), Value::I32(place as i32));
            let columns = LeafColumns::new(stored);
            let statistics = columns.statistics().unwrap();
            let bounds = statistics.list_element_column("_units").map(|element| element.byte_bounds().unwrap());
            assert_eq!(bounds, (place + 1 == units).then_some((&b"unit"[..], &b"unit"[..])), "{place}");
        }
    }

    #[test]
    fn the_elements_of_a_column_that_also_holds_structs_answer_only_from_their_place() {
        let fields = |names: &[&str]| Value::Struct(names.iter().map(|name| ((*name).to_owned(), Value::Binary(name.as_bytes().to_vec()))).collect());
        let list = Value::list(vec![Value::Binary(b"element".to_vec())]);
        for (cells, answers) in [
            (vec![list.clone(), fields(&["a", "b"])], true),
            (vec![list.clone(), fields(&[])], false),
        ] {
            let ty = LogicalType::join_all(&cells.iter().map(Value::logical_type).collect::<Vec<_>>());
            let events = cells.into_iter().enumerate().map(|(row, cell)| StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None,
                iid: Iid([row as u8 + 1; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("c".to_owned(), cell)])), recency: None,
            }).collect::<Vec<_>>();
            let page = crate::batch::build_event_batch(&events, Some(StructFields::from([("c".to_owned(), ty)])), None).unwrap();
            let summaries = crate::statistics::columns_for_event_page(&page, true, StatsSeed::from_subkey(&[0x3c; 32])).unwrap();
            let at = summaries.iter().position(|summary| summary.field("col-name") == Some(&Value::Utf8("c".into()))).unwrap();
            let moved = |place: &Value, distance: i32| {
                let Value::I32(place) = place else { panic!("A place is an integer") };
                Value::I32(place + distance)
            };
            for distance in -2..=4 {
                let mut stored = summaries.clone();
                let Value::Struct(summary) = &mut stored[at] else { panic!("A summary is a struct") };
                let element = moved(summary.get("list").unwrap(), distance);
                let Some(Value::List(places)) = summary.get("struct") else { panic!("The places of a struct are a list") };
                let places = Value::list(places.iter().map(|place| moved(place.as_ref(), distance)).collect());
                summary.insert("list".into(), element);
                summary.insert("struct".into(), places);
                let columns = LeafColumns::new(stored);
                let statistics = columns.statistics().unwrap();
                let bounds = statistics.list_element_column("c").map(|element| element.byte_bounds().unwrap());
                assert_eq!(bounds, (answers && distance == 0).then_some((&b"element"[..], &b"element"[..])), "{distance}");
            }
        }
    }

    #[test]
    fn list_element_column_resolves_units_bounds_and_bloom_across_multi_leaf_runs() {
        use crate::bloom::BloomFilter;
        let seed = StatsSeed::from_subkey(&[0x3c; 32]);
        let make_page = |iid_byte: u8, place: &[u8], units: &[&[u8]]| {
            let row = StructFields::from([
                ("_key_prefix".to_owned(), Value::Binary(place.to_vec())),
                ("_units".to_owned(), Value::list(units.iter().map(|u| Value::Binary(u.to_vec())).collect())),
            ]);
            let fields = row.iter().map(|(name, val)| (name.clone(), val.logical_type())).collect::<StructFields<_>>();
            let events = [StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None,
                iid: Iid([iid_byte; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
                operation: StoredOperation::Put(row), recency: None,
            }];
            crate::batch::build_event_batch(&events, Some(fields), None).unwrap()
        };
        let page0 = make_page(0x10, b"place-a", &[b"unit-a1", b"unit-a2"]);
        let page1 = make_page(0x90, b"place-b", &[b"unit-b1"]);
        for calculate_blooms in [false, true] {
            let mut builder = MetadataBuilder::new(false, calculate_blooms, seed);
            let l0 = builder.write_leaf(&page0).unwrap();
            let l1 = builder.write_leaf(&page1).unwrap();
            builder.write_iid_branch([Some(l0), None, Some(l1), None]).unwrap();
            let (in_memory, _) = builder.finish(35 * 86_400_000_000).unwrap();
            let encoded = in_memory.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let reopened = MetadataFile::read(encoded.into()).unwrap();
            for file in [&in_memory, &reopened] {
                let leaves: Vec<&LeafColumns> = file.nodes().iter().filter_map(|node| match node {
                    MetadataNode::Leaf { columns, .. } => Some(columns),
                    _ => None,
                }).collect();
                assert_eq!(leaves.len(), 2);

                let stats0 = leaves[0].statistics().unwrap();
                let elem0 = stats0.list_element_column("_units").unwrap();
                assert_eq!(elem0.count(), Some(2));
                assert_eq!(elem0.byte_bounds(), Some((&b"unit-a1"[..], &b"unit-a2"[..])));

                let stats1 = leaves[1].statistics().unwrap();
                let elem1 = stats1.list_element_column("_units").unwrap();
                assert_eq!(elem1.count(), Some(1));
                assert_eq!(elem1.byte_bounds(), Some((&b"unit-b1"[..], &b"unit-b1"[..])));

                if calculate_blooms {
                    let pos_a1 = BloomFilter::byte_positions(b"unit-a1", seed);
                    let pos_b1 = BloomFilter::byte_positions(b"unit-b1", seed);
                    assert!(BloomFilter::contains_serialized_positions(elem0.bloom().unwrap(), &pos_a1).unwrap());
                    assert!(!BloomFilter::contains_serialized_positions(elem0.bloom().unwrap(), &pos_b1).unwrap());
                    assert!(BloomFilter::contains_serialized_positions(elem1.bloom().unwrap(), &pos_b1).unwrap());
                    assert!(!BloomFilter::contains_serialized_positions(elem1.bloom().unwrap(), &pos_a1).unwrap());
                } else {
                    assert!(elem0.bloom().is_none());
                    assert!(elem1.bloom().is_none());
                }
            }
        }
    }
}
