use super::super::batch_keys_step;
use super::super::invalid;
use super::super::BatchShape;
use std::{borrow::Cow, convert::Infallible, mem::size_of, ops::Range, sync::Arc};

use arrow_array::{Array, FixedSizeListArray, ListArray};
use arrow_buffer::BooleanBufferBuilder;
use arrow_schema::DataType;
use rtdb_columnar::{ArrowCell, Cells, Raw};
use {
    rtdb_budget::{allocation::AllocationScope, memory::{MemoryBudget, MemoryReservation}, paid::PaidVec},
    rtdb_storage_encoding::id::StatsSeed,
    rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType, TimeUnit}, order::OrderKey, gather::{Gather, gather}, tree::agree, value::Value, zone::ZoneId},
    rtdb_value::error::Result,
};

use rtdb_columnar::{Column, ColumnBatch, FloatVector, nonnull};
use super::super::flat_keys::Place;
use super::super::{ScalarColumn, ScalarKey, join_sides::KeyReader, plain_key_metadata};
use super::super::row_chains::{Row, Runs};
use super::super::take_once::{Held, Search, Step, take};
use super::{KeyWork, NullEquality, combine_cell_hash};
use super::selection::{compact_group_key_columns, select_keys};
use rtdb_columnar::gather::{GatherCustody, gather_rows, SelectionCustody, project_columns};
use super::{equality::{KeyHash, has_uri}, member_hash::{add_member, fold_member}};
use super::word_places::{ENTRY_BYTES, WordPlaces};

#[derive(Clone, Copy)]
struct ArrowKey<'a> {
    columns: &'a [Column],
    row: usize,
    shape: BatchShape,
}

#[derive(Clone, Copy)]
pub struct KeyColumns<'a> {
    batch: &'a ColumnBatch,
    positions: Option<&'a [usize]>,
}

impl<'a> KeyColumns<'a> {
    pub fn projection(batch: &'a ColumnBatch, positions: &'a [usize]) -> Self {
        Self { batch, positions: Some(positions) }
    }

    fn validate_positions(&self) -> Result<usize> {
        if self.positions.is_some_and(|positions| positions.iter().any(|&p| !batch_keys_step::projection_position_valid(p, self.batch.columns.len()))) {
            return Err(invalid(rtdb_columnar::errors::COLUMN_GATHER, "Row position is outside its source batch"));
        }
        Ok(batch_keys_step::projection_width(self.positions.map(<[usize]>::len), self.batch.columns.len()))
    }

    fn bind_reader(&self, index: usize) -> Option<TypedKeyColumn<'a>> {
        let position = self.positions.map_or(Some(index), |positions| positions.get(index).copied())?;
        TypedKeyColumn::bind(self.batch.columns.get(position)?)
    }

    pub fn bind_typed(self, context: &dyn KeyWork) -> Result<Option<TypedKeys<'a>>> {
        let width = self.validate_positions()?;
        let readers = match width {
            0 => KeyReaders::Empty,
            1 => {
                let Some(reader) = self.bind_reader(0) else { return Ok(None); };
                KeyReaders::One(reader)
            }
            _ => {
                let Some(first) = self.bind_reader(0) else { return Ok(None); };
                let mut readers = match PaidVec::with_capacity(context.memory(), width) {
                    Ok(readers) => readers,
                    // A non-scalar key never requires a typed reader inventory.
                    Err(_) if (1..width).any(|index| self.bind_reader(index).is_none()) => return Ok(None),
                    Err(error) => return Err(error),
                };
                readers.push(first)?;
                for index in 1..width {
                    let Some(reader) = self.bind_reader(index) else { return Ok(None); };
                    readers.push(reader)?;
                }
                KeyReaders::Many(readers)
            }
        };
        Ok(Some(TypedKeys { source: self, readers }))
    }
}

impl<'a> From<&'a ColumnBatch> for KeyColumns<'a> {
    fn from(batch: &'a ColumnBatch) -> Self {
        Self { batch, positions: None }
    }
}

fn flat_key_span(column: &Column, len: usize) -> Option<(ScalarColumn<'_>, Range<usize>)> {
    let (array, field, logical, rows) = match column {
        Column::Arrow { array, field, logical } => (array, field, logical, 0..len),
        Column::Selected(selected) => {
            let ((array, field, logical, _), rows) = selected.contiguous_source(0..len)?;
            (array, field, logical, rows)
        }
    };
    if rows.len() != len || rows.end > array.len() { return None; }
    Some((ScalarColumn::bind(array.as_ref(), field, logical.as_ref())?, rows))
}

fn single_key_hash(hashing: KeyHash, key: ScalarKey<'_>) -> Result<u32> {
    #[cfg(test)]
    hash_failure::check()?;
    Ok(combine_cell_hash(0, hashing.scalar(key) as i32))
}

/// One equality key in a validated, contiguous Arrow window.
pub(crate) struct FlatProbe<'a> {
    reader: ScalarColumn<'a>,
    rows: Range<usize>,
    hashing: KeyHash,
}

impl<'a> FlatProbe<'a> {
    pub(crate) fn bind(batch: &'a ColumnBatch, positions: &[usize], hashing: KeyHash) -> Option<Self> {
        let [position] = positions else { return None };
        let (reader, rows) = flat_key_span(batch.columns.get(*position)?, batch.len)?;
        Some(Self { reader, rows, hashing })
    }

    pub(crate) fn hash(&self, row: usize) -> Result<Option<u32>> {
        let physical = self.rows.clone().nth(row).ok_or_else(|| super::super::broken("A probe row is outside its key window"))?;
        match self.reader.read(physical) {
            ScalarKey::Null => Ok(None),
            key => single_key_hash(self.hashing, key).map(Some),
        }
    }
}

enum TypedKeyColumn<'a> {
    Flat(ScalarColumn<'a>),
    Selected { column: &'a Column, reader: ScalarColumn<'a> },
}

impl<'a> TypedKeyColumn<'a> {
    fn bind(column: &'a Column) -> Option<Self> {
        Some(match column {
            Column::Arrow { array, field, logical } =>
                Self::Flat(ScalarColumn::bind(array.as_ref(), field, logical.as_ref())?),
            Column::Selected(selected) => {
                let mut layouts = selected.source_layouts();
                let Some((array, field, logical)) = layouts.next() else {
                    return Some(Self::Flat(ScalarColumn::nulls()));
                };
                if layouts.next().is_some() { return None; }
                Self::Selected { column, reader: ScalarColumn::bind(array, field, logical)? }
            }
        })
    }

    fn read(&self, row: usize) -> ScalarKey<'a> {
        match self {
            Self::Flat(reader) => reader.read(row),
            Self::Selected { column, reader } => Self::position(column, row)
                .map_or(ScalarKey::Null, |position| reader.read(position)),
        }
    }

    fn visit(&self, len: usize, visit: impl FnMut(ScalarKey<'a>) -> Result<()>) -> Result<()> {
        match self {
            Self::Flat(reader) => reader.visit((0..len).map(Some), visit),
            Self::Selected { column, reader } =>
                reader.visit((0..len).map(|row| Self::position(column, row)), visit),
        }
    }

    #[allow(clippy::expect_used, reason = "A key reads only rows of its page, and a selected column covers the page.")]
    fn position(column: &Column, row: usize) -> Option<usize> {
        column.arrow_cell(row).expect("The selected key covers the batch")
            .map(|(_, _, _, offset)| offset)
    }
}

enum KeyReaders<'a> {
    Empty,
    One(TypedKeyColumn<'a>),
    Many(PaidVec<TypedKeyColumn<'a>>),
}

impl<'a> KeyReaders<'a> {
    fn as_slice(&self) -> &[TypedKeyColumn<'a>] {
        match self {
            Self::Empty => &[],
            Self::One(reader) => std::slice::from_ref(reader),
            Self::Many(readers) => readers,
        }
    }
}

pub struct TypedKeys<'a> {
    source: KeyColumns<'a>,
    readers: KeyReaders<'a>,
}

impl TypedKeys<'_> {
    /// [`Key::hash`] of every row.
    pub fn hash_into(&self, hashes: &mut [u32], context: &dyn KeyWork, hashing: KeyHash) -> Result<()> {
        let len = self.source.batch.len;
        assert_eq!(len, hashes.len());
        let readers = self.readers.as_slice();
        if readers.is_empty() { hashes.fill(0); }
        for (index, column) in readers.iter().enumerate() {
            let mut output = hashes.iter_mut().enumerate();
            column.visit(len, |key| {
                let (row, hash) = output.next().ok_or_else(|| super::super::broken("A key column emits more keys than rows"))?;
                context.check_cancelled_at(row)?;
                let previous = if index == 0 { 0 } else { *hash };
                *hash = combine_cell_hash(previous, hashing.scalar(key) as i32);
                Ok(())
            })?;
        }
        Ok(())
    }

    pub fn key(&self, row: usize, shape: BatchShape) -> Key<'_> {
        Key {
            source: ArrowKey { columns: &self.source.batch.columns, row, shape },
            positions: self.source.positions,
            typed: Some(self.readers.as_slice()),
            values: Vec::new(),
            has_uri: false,
            index_temporals: false,
            _reservation: None,
        }
    }

    fn equal_rows(&self, left: usize, right: usize) -> bool {
        self.readers.as_slice().iter().all(|column| column.read(left).equal(column.read(right)) == Some(true))
    }
}

pub struct Key<'a> {
    source: ArrowKey<'a>,
    positions: Option<&'a [usize]>,
    typed: Option<&'a [TypedKeyColumn<'a>]>,
    values: Vec<(usize, Cow<'a, Value>)>,
    has_uri: bool,
    index_temporals: bool,
    _reservation: Option<Arc<MemoryReservation>>,
}

#[derive(Clone)]
struct PlainListKey<'a> {
    children: ScalarColumn<'a>,
    rows: Range<usize>,
}

impl<'a> PlainListKey<'a> {
    fn bind_list_children(array: &'a dyn Array, field: &'a arrow_schema::Field, kind: &ListKind, element: &LogicalType, row: usize) -> Option<(ScalarColumn<'a>, Range<usize>)> {
        match (kind, field.data_type()) {
            (ListKind::List, DataType::List(child)) => {
                let list = array.as_any().downcast_ref::<ListArray>()?;
                let Some(&[start, end, ..]) = list.value_offsets().get(row..) else { return None; };
                let children = ScalarColumn::bind_plain(list.values().as_ref(), child, element)?;
                Some((children, start as usize..end as usize))
            }
            (ListKind::FixedSizeList(width), DataType::FixedSizeList(child, physical)) if width == physical => {
                let list = array.as_any().downcast_ref::<FixedSizeListArray>()?;
                let (lo, hi) = batch_keys_step::fixed_list_range(list.value_offset(row) as usize, *physical as usize)?;
                let children = ScalarColumn::bind_plain(list.values().as_ref(), child, element)?;
                Some((children, lo..hi))
            }
            _ => None,
        }
    }

    fn arrow(cell: ArrowCell<'a>, logical: &LogicalType) -> Option<Self> {
        let ArrowCell { array, field, row } = cell;
        let eligible = batch_keys_step::plain_list_cell_eligible(
            row, array.len(), field.data_type() == array.data_type(), plain_key_metadata(field), array.is_null(row),
        );
        if !eligible { return None; }
        let LogicalType::List { kind, element } = nonnull(logical) else { return None; };
        let (children, rows) = Self::bind_list_children(array, field, kind, element, row)?;
        let excluded = matches!(children.reader(), KeyReader::Null | KeyReader::F32 | KeyReader::F64);
        batch_keys_step::plain_list_reader_allowed(excluded).then_some(Self { children, rows })
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod list_node;
use list_node::ListNode;

enum ListReader<'a> {
    Keys(PlainListKey<'a>),
    Floats(FloatVector<'a>),
}

impl<'a> ListReader<'a> {
    fn root(&self) -> ListNode<'_, Self> {
        let rows = match self {
            Self::Keys(list) => &list.rows,
            Self::Floats(vector) => &vector.range,
        };
        list_node::list(self, rows.start, rows.end)
    }

    fn read_cell(&self, row: usize) -> ScalarKey<'a> {
        match self {
            Self::Keys(list) => list.children.read(row),
            Self::Floats(vector) => vector.float_component(row).map_or(ScalarKey::Null, ScalarKey::Float),
        }
    }
}

/// Equality of two lists by the walk that compares every other value ([`agree`]).
/// The two list layouts can hold the same values.
fn lists_equal(left: &ListReader<'_>, right: &ListReader<'_>, nulls: NullEquality) -> Option<bool> {
    agree(&left.root(), &right.root(), |left, right| match (left, right) {
        (ListNode::Cell(a, i), ListNode::Cell(b, j)) => {
            let (left, right) = (a.read_cell(*i), b.read_cell(*j));
            let absent = |key: &ScalarKey<'_>| matches!(key, ScalarKey::Null);
            Some(match rtdb_scalar::truth::absent_equality(nulls, absent(&left), absent(&right)) {
                Some(decided) => decided,
                None => left.equal(right),
            })
        }
        (ListNode::Cell(..), _) | (_, ListNode::Cell(..)) => Some(Some(false)),
        (ListNode::List(..), ListNode::List(..)) => None,
    })
}

/// The hash of a list by the walk that hashes every other value ([`gather`]), with `element` for one cell.
fn list_hash(list: &ListReader<'_>, element: impl Fn(ScalarKey<'_>) -> u32 + Copy) -> u32 {
    let Ok(hash) = gather(&list.root(), |node| Ok::<_, Infallible>(match node {
        ListNode::Cell(reader, row) => Gather::Leaf(element(reader.read_cell(*row))),
        ListNode::List(..) => Gather::Fold,
    }), fold_member, add_member);
    hash
}

#[derive(Clone)]
enum DirectKey<'a> {
    Scalar(ScalarKey<'a>),
    ScalarList(PlainListKey<'a>),
    FloatList(FloatVector<'a>),
    Timestamp(TimestampKey),
    Date(i64),
}

#[derive(Clone, Copy)]
struct TimestampKey {
    value: i64,
    unit: TimeUnit,
    zoned: bool,
}

impl TimestampKey {
    fn read_raw_cell(array: &dyn Array, row: usize) -> Option<Option<Raw<'_>>> {
        let Ok(cells) = Cells::open(array) else { return None; };
        let Ok(raw) = cells?.get(row) else { return None; };
        Some(raw)
    }

    fn arrow(cell: ArrowCell<'_>, logical: &LogicalType) -> Option<DirectKey<'static>> {
        let LogicalType::Scalar(scalar @ ScalarType::Timestamp { unit, timezone }) = nonnull(logical) else {
            return None;
        };
        if cell.field.data_type() != cell.array.data_type() || !cell.has_scalar_storage(scalar) { return None; }
        Some(match Self::read_raw_cell(cell.array, cell.row)? {
            Some(Raw::Count64(value)) => DirectKey::Timestamp(Self { value, unit: *unit, zoned: timezone.is_some() }),
            Some(_) => return None,
            None => DirectKey::Scalar(ScalarKey::Null),
        })
    }

    fn placed(self, zone: ZoneId) -> Result<OrderKey<'static>> {
        OrderKey::from_timestamp(self.value, self.unit, self.zoned, zone)
    }

    fn from_value(value: &Value) -> Option<Self> {
        let Value::Timestamp { value, unit, timezone, .. } = value else { return None; };
        Some(Self { value: *value, unit: *unit, zoned: timezone.is_some() })
    }
}

impl<'a> DirectKey<'a> {
    fn read_direct_hint(cell: ArrowCell<'a>, logical: Option<&LogicalType>, index_temporals: bool) -> Option<Self> {
        let logical = logical?;
        if index_temporals && let Some(key) = TimestampKey::arrow(cell, logical) { return Some(key); }
        PlainListKey::arrow(cell, logical).map(Self::ScalarList)
    }

    fn read_resolved_temporal(cell: ArrowCell<'a>, logical: &LogicalType) -> Option<Self> {
        if let Some(key) = TimestampKey::arrow(cell, logical) { return Some(key); }
        let LogicalType::Scalar(scalar @ (ScalarType::DateDay | ScalarType::DateMilli)) = nonnull(logical) else { return None; };
        if !cell.has_scalar_storage(scalar) { return None; }
        match TimestampKey::read_raw_cell(cell.array, cell.row)? {
            Some(Raw::Count32(days)) => Some(Self::Date(i64::from(days))),
            Some(Raw::Count64(millis)) => Some(Self::Date(millis.div_euclid(rtdb_storage_encoding::calendar::MILLIS_PER_DAY))),
            _ => None,
        }
    }

    fn read_resolved(cell: ArrowCell<'a>, logical: Option<&LogicalType>, index_temporals: bool) -> Option<Self> {
        let Ok((cell, logical)) = cell.logical_position(logical) else { return None; };
        if logical == LogicalType::Null || cell.array.is_null(cell.row) { return Some(Self::Scalar(ScalarKey::Null)); }
        if let Some(key) = ScalarKey::read_resolved(cell, &logical) { return Some(Self::Scalar(key)); }
        if index_temporals && let Some(key) = Self::read_resolved_temporal(cell, &logical) { return Some(key); }
        PlainListKey::arrow(cell, &logical).map(Self::ScalarList).or_else(|| FloatVector::arrow(cell, &logical).map(Self::FloatList))
    }

    fn read_with_temporals(column: &'a Column, row: usize, index_temporals: bool) -> Option<Self> {
        let Some((array, field, logical, row)) = column.arrow_cell(row)? else { return Some(Self::Scalar(ScalarKey::Null)); };
        if row >= array.len() { return None; }
        if let Some(scalar) = ScalarColumn::bind(array, field, logical) { return Some(Self::Scalar(scalar.read(row))); }
        let cell = ArrowCell { array, field, row };
        if let Some(key) = Self::read_direct_hint(cell, logical, index_temporals) { return Some(key); }
        Self::read_resolved(cell, logical, index_temporals)
    }

    fn from_value(value: &'a Value) -> Option<Self> {
        if let Some(key) = ScalarKey::from_value(value) { return Some(Self::Scalar(key)); }
        FloatVector::value(value).map(Self::FloatList)
    }

    fn is_null(&self) -> bool {
        matches!(self, Self::Scalar(ScalarKey::Null))
    }

    fn equal_non_temporal(left: Self, right: Self, nulls: NullEquality) -> Option<Option<bool>> {
        match (left, right) {
            (Self::Scalar(left), Self::Scalar(right)) => left.equal(right).map(Some),
            (Self::ScalarList(left), Self::ScalarList(right)) => Some(lists_equal(&ListReader::Keys(left), &ListReader::Keys(right), nulls)),
            (Self::ScalarList(list), Self::FloatList(vector)) | (Self::FloatList(vector), Self::ScalarList(list)) =>
                Some(lists_equal(&ListReader::Keys(list), &ListReader::Floats(vector), nulls)),
            (Self::ScalarList(_), _) | (_, Self::ScalarList(_)) => None,
            (Self::Timestamp(_), Self::FloatList(_)) | (Self::FloatList(_), Self::Timestamp(_)) => Some(Some(false)),
            (Self::Date(_), _) | (_, Self::Date(_)) | (Self::Timestamp(_), _) | (_, Self::Timestamp(_)) => None,
            _ => Some(Some(false)),
        }
    }

    fn equal(self, right: Self, nulls: NullEquality) -> Option<Option<bool>> {
        if let Some(equal) = rtdb_scalar::truth::absent_equality(nulls, self.is_null(), right.is_null()) {
            return Some(equal);
        }
        match (self, right) {
            (Self::FloatList(left), Self::FloatList(right)) => Some(lists_equal(&ListReader::Floats(left), &ListReader::Floats(right), nulls)),
            (Self::Date(left), Self::Date(right)) => Some(Some(left == right)),
            (Self::Timestamp(left), Self::Timestamp(right)) => Self::equal_timestamps(left, right, nulls),
            (left, right) => Self::equal_non_temporal(left, right, nulls),
        }
    }

    fn equal_timestamps(left: TimestampKey, right: TimestampKey, nulls: NullEquality) -> Option<Option<bool>> {
        match (left, right) {
            (left, right) if left.unit == right.unit && left.zoned == right.zoned =>
                Some(Some(left.value == right.value)),
            (left, right) if nulls == NullEquality::Grouped && left.zoned != right.zoned => Some(Some(false)),
            _ => None,
        }
    }

    /// [`KeyHash::value`] of the cell, read without decoding it.
    fn key_hash(self, hashing: KeyHash) -> u32 {
        match self {
            Self::Scalar(key) => hashing.scalar(key),
            Self::Timestamp(key) => hashing.placed(|zone| key.placed(zone)),
            Self::Date(days) => hashing.placed(|zone| OrderKey::from_day(days, zone)),
            Self::ScalarList(list) => list_hash(&ListReader::Keys(list), |key| hashing.scalar(key)),
            Self::FloatList(vector) => list_hash(&ListReader::Floats(vector), |key| hashing.scalar(key)),
        }
    }

    fn stored_hash(self, hash_bytes: fn(&[u8], u32) -> u32, seed: u32) -> i32 {
        match self {
            Self::Scalar(key) => key.stored_hash(hash_bytes, seed) as i32,
            Self::Timestamp(key) => ScalarKey::Float(key.value as f64 / key.unit.units_per_second() as f64).stored_hash(hash_bytes, seed) as i32,
            Self::Date(days) => ScalarKey::Float(days.wrapping_mul(86_400) as f64).stored_hash(hash_bytes, seed) as i32,
            Self::ScalarList(list) => list_hash(&ListReader::Keys(list), |key| key.stored_hash(hash_bytes, seed)) as i32,
            Self::FloatList(vector) => list_hash(&ListReader::Floats(vector), |key| key.stored_hash(hash_bytes, seed)) as i32,
        }
    }
}

pub fn direct_key_equal(left: &Column, l: usize, right: &Column, r: usize, nulls: NullEquality) -> Option<Option<bool>> {
    DirectKey::read_with_temporals(left, l, true)?.equal(DirectKey::read_with_temporals(right, r, true)?, nulls)
}

pub struct BloomKey<'a> {
    pub hashes: (i32, i32),
    pub scalar: Option<ScalarKey<'a>>,
    pub retain_iid_limit: bool,
}

/// The hashes a persisted value bloom written under `seed` holds for the key at `row`, apart from the hash a join
/// keys its table by.
pub fn direct_bloom_hashes(column: &Column, row: usize, seed: StatsSeed) -> Option<BloomKey<'_>> {
    let key = DirectKey::read_with_temporals(column, row, true)?;
    let scalar = match key { DirectKey::Scalar(scalar) => Some(scalar), _ => None };
    let retain_iid_limit = matches!(key, DirectKey::ScalarList(_) | DirectKey::Timestamp(_) | DirectKey::Date(_));
    let hashes = (key.clone().stored_hash(rtdb_columnar::xxhash32, seed.bloom.0), key.stored_hash(rtdb_scalar::murmur3::murmur3_32, seed.bloom.1));
    Some(BloomKey { hashes, scalar, retain_iid_limit })
}

impl<'a> Key<'a> {
    fn read(source: ArrowKey<'a>, positions: Option<&'a [usize]>, index_temporals: bool, context: &dyn KeyWork) -> Result<Self> {
        let mut key = Self { source, positions, typed: None, values: Vec::new(), has_uri: false, index_temporals, _reservation: None };
        let mut bound = batch_keys_step::KEY_READ_BASE_BOUND;
        for index in 0..key.len() {
            let column = key.held_column(index)?;
            if let Some(direct) = DirectKey::read_with_temporals(column, source.row, index_temporals) {
                key.has_uri |= matches!(direct, DirectKey::Scalar(ScalarKey::Uri(_)));
            } else {
                bound = batch_keys_step::key_read_bound_add(bound, column.bound(source.row)?, size_of::<(usize, Cow<'_, Value>)>()).ok_or_else(size_error)?;
                match &mut key._reservation {
                    Some(reservation) => super::super::sole(reservation)?.cover(bound)?,
                    None => key._reservation = Some(context.memory().reserve(bound)?),
                }
                let value = Cow::Owned(key.read_value(index)?);
                key.has_uri |= has_uri(&value);
                key.values.push((index, value));
            }
        }
        Ok(key)
    }

    pub fn for_columns(batch: &'a ColumnBatch, row: usize, shape: BatchShape, positions: &'a [usize],
        context: &dyn KeyWork) -> Result<Self> {
        Self::read(ArrowKey { columns: &batch.columns, row, shape }, Some(positions), true, context)
    }

    fn len(&self) -> usize {
        batch_keys_step::projection_width(self.positions.map(<[usize]>::len), self.source.columns.len())
    }

    fn column(&self, index: usize) -> Option<&'a Column> {
        self.source.columns.get(self.positions.map_or(Some(index), |positions| positions.get(index).copied())?)
    }

    fn held_column(&self, index: usize) -> Result<&'a Column> {
        self.column(index).ok_or_else(|| invalid(super::super::errors::ROW_WIDTH, "A key column is outside its page"))
    }

    fn read_value(&self, index: usize) -> Result<Value> {
        let mut value = self.held_column(index)?.value(self.source.row)?;
        if self.source.shape.admits_dates() { value.admit_expression_dates()?; }
        Ok(value)
    }

    pub fn cached(&self, index: usize) -> Option<&Value> {
        let position = self.values.binary_search_by_key(&index, |(column, _)| *column).ok()?;
        self.values.get(position).map(|(_, value)| value.as_ref())
    }

    fn direct(&self, index: usize) -> Option<DirectKey<'_>> {
        if let Some(typed) = self.typed {
            return Some(DirectKey::Scalar(typed.get(index)?.read(self.source.row)));
        }
        match self.cached(index) {
            Some(value) => DirectKey::from_value(value),
            None => DirectKey::read_with_temporals(self.column(index)?, self.source.row, self.index_temporals),
        }
    }

    fn bind(
        columns: impl Into<KeyColumns<'a>>, row: usize, shape: BatchShape, context: &dyn KeyWork,
        hashing: KeyHash, index_temporals: bool,
    ) -> Result<(u32, Self)> {
        let KeyColumns { batch, positions } = columns.into();
        let key = Self::read(ArrowKey { columns: &batch.columns, row, shape }, positions, index_temporals, context)?;
        let hash = key.hash(hashing)?;
        Ok((hash, key))
    }

    /// Whether the cell is NULL, at any type.
    fn is_null(&self, index: usize) -> bool {
        match self.cached(index) {
            Some(value) => matches!(value, Value::Null | Value::Undefined),
            None => matches!(self.direct(index), Some(DirectKey::Scalar(ScalarKey::Null))),
        }
    }

    /// Whether every part of the key reads directly from its column, as the decoded comparison needs.
    fn decodable(&self) -> bool { !self.has_uri && self.values.is_empty() }

    fn direct_parts(&self) -> impl ExactSizeIterator<Item = Option<DirectKey<'_>>> {
        (0..self.len()).map(|index| self.direct(index))
    }

    /// The hash of the row in a table that `hashing` keys.
    pub fn hash(&self, hashing: KeyHash) -> Result<u32> {
        (0..self.len()).try_fold(0, |hash, index| {
            #[cfg(test)]
            hash_failure::check()?;
            Ok(combine_cell_hash(hash, match self.cached(index) {
                Some(value) => hashing.value(value)?,
                None => self.direct(index).ok_or_else(|| super::super::broken("A key part has neither a value nor a direct reader"))?.key_hash(hashing),
            } as i32))
        })
    }

    fn equals(&self, other: ArrowKey<'_>, positions: Option<&[usize]>, hashing: KeyHash, context: &dyn KeyWork) -> Result<bool> {
        if self.len() != positions.map_or(other.columns.len(), <[usize]>::len) { return Ok(false); }
        let right = Key::read(other, positions, self.index_temporals, context)?;
        for index in 0..self.len() {
            if self.equal_at(&right, index, hashing.equality(), context, None)? != Some(true) { return Ok(false); }
        }
        Ok(true)
    }

    fn equal_at_values(&self, right: &Key<'_>, index: usize, nulls: NullEquality, context: &dyn KeyWork,
        scope: Option<&AllocationScope>) -> Result<Option<bool>> {
        let (l, r) = (self.cached(index), right.cached(index));
        let left_bytes = match l { Some(_) => 0, None => self.held_column(index)?.bound(self.source.row)? };
        let right_bytes = match r { Some(_) => 0, None => right.held_column(index)?.bound(right.source.row)? };
        let _scratch = context.memory().reserve(batch_keys_step::checked_key_bytes_add(left_bytes, right_bytes).ok_or_else(size_error)?)?;
        let l = match l { Some(value) => Cow::Borrowed(value), None => Cow::Owned(self.read_value(index)?) };
        let r = match r { Some(value) => Cow::Borrowed(value), None => Cow::Owned(right.read_value(index)?) };
        let absent = |value: &Value| matches!(value, Value::Null | Value::Undefined);
        if let Some(equal) = rtdb_scalar::truth::absent_equality(nulls, absent(l.as_ref()), absent(r.as_ref())) { return Ok(equal); }
        compare_with_scope(&l, &r, nulls, context, scope)
    }

    pub fn equal_at(&self, right: &Key<'_>, index: usize, nulls: NullEquality, context: &dyn KeyWork,
        scope: Option<&AllocationScope>) -> Result<Option<bool>> {
        if let (Some(a), Some(b)) = (self.direct(index), right.direct(index)) && let Some(equal) = a.equal(b, nulls) {
            return Ok(equal);
        }
        self.equal_at_values(right, index, nulls, context, scope)
    }
}

fn compare_with_scope(
    l: &Value, r: &Value, nulls: NullEquality, context: &dyn KeyWork, scope: Option<&AllocationScope>,
) -> Result<Option<bool>> {
    let local;
    let scope = match scope {
        Some(scope) => scope,
        None => { local = AllocationScope::new(context.memory())?; &local }
    };
    let equal = context.compare_key_values(l, r, nulls, scope)?;
    scope.reset()?;
    Ok(equal)
}

#[derive(Clone, Copy)]
struct Position {
    batch: usize,
    row: usize,
}

struct Positions {
    rows: Runs<Held<Position>>,
    /// The first position of each bucket.
    firsts: WordPlaces,
}

impl Default for Positions {
    fn default() -> Self { Self { rows: Runs::new(), firsts: WordPlaces::default() } }
}

impl Positions {
    fn allocation_bound(rows: usize) -> Result<usize> {
        batch_keys_step::positions_allocation_bound(rows, size_of::<Row<Held<Position>>>(), ENTRY_BYTES)
            .ok_or_else(size_error)
    }

    fn push(&mut self, bucket: u64, batch: usize, row: usize) -> Result<()> {
        let position = Held { item: Position { batch, row }, taken: false };
        let next = Place::new(self.rows.len()).ok_or_else(size_error)?;
        match self.firsts.claim(bucket, next)? {
            Some(first) => self.rows.extend(first.number(), position),
            None => self.rows.start(position),
        }.ok_or_else(size_error)?;
        Ok(())
    }

    fn find(
        &mut self,
        bucket: u64,
        all: bool,
        context: &dyn KeyWork,
        mut equal: impl FnMut(usize, Position) -> Result<bool>,
    ) -> Result<Option<usize>> {
        let mut search = Search { next: self.firsts.get(bucket).map(Place::number), all };
        let mut checked = 0usize;
        loop {
            let step = search.step(self.rows.rows());
            if matches!(step, Step::Done) { return Ok(None); }
            context.check_cancelled_at(checked)?;
            checked += 1;
            if let Step::Ask(index) = step
                && equal(index, self.rows.rows().item(index).item)?
            {
                take(&mut self.rows, index, all);
                return Ok(Some(index));
            }
        }
    }
}

pub struct BatchKeyIndex {
    batches: Vec<(ColumnBatch, BatchShape)>,
    positions: Positions,
    reservation: Arc<MemoryReservation>,
    hashing: KeyHash,
    /// Whether the new keys of a page are gathered compactly, and share the page only under memory pressure.
    compact: bool,
    /// Stored keys already decoded for comparison, by position.
    decoded: DecodedKeys,
}

/// Owned copies of stored direct keys, decoded on their first comparison, so that a key met again is not read again.
#[derive(Default)]
struct DecodedKeys {
    /// Where in `keys` the key of a stored position is.
    places: WordPlaces,
    keys: Vec<Decoded>,
    charge: Option<Arc<MemoryReservation>>,
}

enum Decoded {
    Scalars(Box<[OwnedScalar]>),
    /// A key with a part outside the owned scalars, compared through its columns.
    General,
}

enum OwnedScalar {
    Null, Bool(bool), Signed(i64), Float(f64), Text(Box<str>), Keyword(Box<str>),
    Bytes(Box<[u8]>), FixedBytes(Box<[u8]>), Uuid([u8; 16]), Reference(super::super::scalar_key::ReferenceKind, i32), Timestamp(TimestampKey), Date(i64),
}

impl OwnedScalar {
    fn of_primitive(key: ScalarKey<'_>) -> Option<Self> {
        Some(match key {
            ScalarKey::Null => Self::Null,
            ScalarKey::Bool(value) => Self::Bool(value),
            ScalarKey::Signed(value) => Self::Signed(value),
            ScalarKey::Float(value) => Self::Float(value),
            ScalarKey::Uuid(value) => Self::Uuid(*value),
            ScalarKey::Reference(kind, value) => Self::Reference(kind, value),
            _ => return None,
        })
    }

    fn of_bytes(key: ScalarKey<'_>) -> Option<Self> {
        Some(match key {
            ScalarKey::Text(value) => Self::Text(value.into()),
            ScalarKey::Keyword(value) => Self::Keyword(value.into()),
            ScalarKey::Bytes(value) => Self::Bytes(value.into()),
            ScalarKey::FixedBytes(value) => Self::FixedBytes(value.into()),
            _ => return None,
        })
    }

    /// `None` for the keys that keep their place in the columns.
    fn of(key: DirectKey<'_>) -> Option<Self> {
        match key {
            DirectKey::Timestamp(key) => Some(Self::Timestamp(key)),
            DirectKey::Date(days) => Some(Self::Date(days)),
            DirectKey::Scalar(key) => Self::of_primitive(key).or_else(|| Self::of_bytes(key)),
            DirectKey::ScalarList(_) | DirectKey::FloatList(_) => None,
        }
    }

    fn primitive_key(&self) -> Option<ScalarKey<'_>> {
        Some(match self {
            Self::Null => ScalarKey::Null,
            Self::Bool(value) => ScalarKey::Bool(*value),
            Self::Signed(value) => ScalarKey::Signed(*value),
            Self::Float(value) => ScalarKey::Float(*value),
            Self::Uuid(value) => ScalarKey::Uuid(value),
            Self::Reference(kind, value) => ScalarKey::Reference(*kind, *value),
            _ => return None,
        })
    }

    fn bytes_key(&self) -> Option<ScalarKey<'_>> {
        Some(match self {
            Self::Text(value) => ScalarKey::Text(value),
            Self::Keyword(value) => ScalarKey::Keyword(value),
            Self::Bytes(value) => ScalarKey::Bytes(value),
            Self::FixedBytes(value) => ScalarKey::FixedBytes(value),
            _ => return None,
        })
    }

    fn key(&self) -> DirectKey<'_> {
        match self {
            Self::Timestamp(value) => DirectKey::Timestamp(*value),
            Self::Date(days) => DirectKey::Date(*days),
            other => DirectKey::Scalar(other.primitive_key().or_else(|| other.bytes_key()).unwrap_or(ScalarKey::Null)),
        }
    }

    fn payload_bytes(key: DirectKey<'_>) -> Option<usize> {
        Some(match key {
            DirectKey::Scalar(ScalarKey::Text(value) | ScalarKey::Keyword(value)) => value.len(),
            DirectKey::Scalar(ScalarKey::Bytes(value) | ScalarKey::FixedBytes(value)) => value.len(),
            DirectKey::Scalar(ScalarKey::Uri(_)) | DirectKey::ScalarList(_) | DirectKey::FloatList(_) => return None,
            _ => 0,
        })
    }
}

impl DecodedKeys {
    fn get<'c>(
        &mut self, index: usize, columns: impl ExactSizeIterator<Item = Option<&'c Column>> + Clone, row: usize,
        index_temporals: bool, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<&Decoded>> {
        let place = self.places.get(index as u64);
        if place.is_none() {
            let read = |column| DirectKey::read_with_temporals(column, row, index_temporals);
            let mut payload = columns.len().checked_mul(size_of::<OwnedScalar>()).ok_or_else(size_error)?;
            let mut owned = true;
            for column in columns.clone() {
                let Some(bytes) = column.and_then(read).and_then(OwnedScalar::payload_bytes) else {
                    payload = 0;
                    owned = false;
                    break;
                };
                payload = payload.checked_add(bytes).ok_or_else(size_error)?;
            }
            let bytes = batch_keys_step::decoded_entry_bytes(payload, ENTRY_BYTES + size_of::<Decoded>()).ok_or_else(size_error)?;
            if !self.charge(bytes, memory)? { return Ok(None); }
            let scalars = if owned {
                columns.map(|column| column.and_then(read).and_then(OwnedScalar::of)).collect::<Option<Box<[_]>>>()
            } else {
                None
            };
            self.places.claim(index as u64, Place::new(self.keys.len()).ok_or_else(size_error)?)?;
            self.keys.push(scalars.map_or(Decoded::General, Decoded::Scalars));
            return Ok(self.keys.last());
        }
        Ok(place.and_then(|place| self.keys.get(place.number())))
    }

    fn charge(&mut self, additional: usize, memory: &Arc<MemoryBudget>) -> Result<bool> {
        let held = self.charge.as_ref().map_or(0, |charge| charge.bytes());
        let bytes = held.checked_add(additional).ok_or_else(size_error)?;
        let result = match &mut self.charge {
            Some(charge) => super::super::sole(charge)?.cover(bytes),
            None => memory.reserve(bytes).map(|charge| self.charge = Some(charge)),
        };
        match result {
            Ok(()) => Ok(true),
            Err(error) if error.is_memory_exhausted() => Ok(false),
            Err(error) => Err(error),
        }
    }
}

/// Whether a key equals a decoded one, as `Key::equals` decides it; `None` where only the general comparison can decide.
fn decoded_equal<'a>(probe: impl ExactSizeIterator<Item = Option<DirectKey<'a>>>, stored: &[OwnedScalar], equality: NullEquality) -> Option<bool> {
    if probe.len() != stored.len() { return None; }
    for (left, right) in probe.zip(stored) {
        let left = left?;
        if matches!(left, DirectKey::Scalar(ScalarKey::Uri(_)) | DirectKey::ScalarList(_) | DirectKey::FloatList(_)) { return None; }
        if left.equal(right.key(), equality)? != Some(true) { return Some(false); }
    }
    Some(true)
}

impl BatchKeyIndex {
    /// The rows of a DISTINCT or a set operation.
    pub fn new(context: &dyn KeyWork) -> Result<Self> {
        Self::with_hash(context, KeyHash::group(context.timezone()), true)
    }

    /// The keys of GROUP BY, of window partitions and of distinct aggregates.
    pub fn groups(context: &dyn KeyWork) -> Result<Self> {
        Self::with_hash(context, KeyHash::group(context.timezone()), false)
    }

    /// An index that answers whether SQL equality matches a key.
    pub fn membership(context: &dyn KeyWork) -> Result<Self> {
        Self::with_hash(context, KeyHash::join(context.timezone()), false)
    }

    fn with_hash(context: &dyn KeyWork, hashing: KeyHash, compact: bool) -> Result<Self> {
        Ok(Self {
            batches: Vec::new(),
            positions: Positions::default(),
            reservation: context.memory().reserve(0)?,
            hashing,
            compact,
            decoded: DecodedKeys::default(),
        })
    }

    pub(crate) fn into_pages(self) -> (Vec<(ColumnBatch, BatchShape)>, Arc<MemoryReservation>) {
        (self.batches, self.reservation)
    }

    pub fn len(&self) -> usize {
        self.positions.rows.len()
    }

    fn push_page(&mut self, batch: ColumnBatch, shape: BatchShape) -> usize {
        self.batches.push((batch, shape));
        self.batches.len() - 1
    }

    pub fn into_group_keys(self, width: usize, context: &dyn KeyWork) -> Result<Option<ColumnBatch>> {
        if self.len() == 0 {
            return Ok(None);
        }
        let Self { batches, positions: Positions { rows: positions, firsts }, mut reservation, decoded, .. } = self;
        drop((firsts, decoded));
        let positions = positions.finish().into_rows();
        let batch_bytes = batches.capacity().checked_mul(size_of::<(ColumnBatch, BatchShape)>()).ok_or_else(size_error)?;
        let retained = positions.capacity().checked_mul(size_of::<Row<Held<Position>>>())
            .and_then(|bytes| bytes.checked_add(batch_bytes))
            .ok_or_else(size_error)?;
        let lease = super::super::sole(&mut reservation)?;
        lease.settle_to(retained)?;

        let bytes = positions.len()
            .checked_mul(size_of::<(usize, usize)>())
            .and_then(|bytes| {
                batches.len()
                    .checked_mul(size_of::<&ColumnBatch>())
                    .and_then(|batches| bytes.checked_add(batches))
            })
            .and_then(|bytes| {
                width
                    .checked_mul(size_of::<usize>())
                    .and_then(|width| bytes.checked_add(width))
            })
            .ok_or_else(size_error)?;
        let _scratch = context.memory().reserve(bytes)?;
        let rows: Vec<_> = positions.iter().map(|position| (position.item.item.batch, position.item.item.row)).collect();
        drop(positions);
        lease.settle_to(batch_bytes)?;
        let sources: Vec<_> = batches.iter().map(|(batch, _)| batch).collect();
        let columns: Vec<_> = (0..width).collect();
        gather_rows(&sources, &rows, &columns, GatherCustody::RetainSources, context.memory())
            .map(Some)
    }

    fn reserve_page(&mut self, len: usize) -> Result<()> {
        let rows = self
            .positions
            .rows
            .len()
            .checked_add(len)
            .ok_or_else(size_error)?;
        let batches = self
            .batches
            .len()
            .checked_add(1)
            .and_then(|len| len.checked_mul(4 * size_of::<(ColumnBatch, BatchShape)>()))
            .ok_or_else(size_error)?;
        let bytes = Positions::allocation_bound(rows)?
            .checked_add(batches)
            .ok_or_else(size_error)?;
        super::super::sole(&mut self.reservation)?.cover(bytes)
    }

    fn append(&mut self, batch: ColumnBatch, shape: BatchShape, hashes: &[u32]) -> Result<()> {
        self.reserve_page(hashes.len())?;
        self.positions.rows.reserve(hashes.len());
        let page = self.push_page(batch, shape);
        for (row, &hash) in hashes.iter().enumerate() {
            self.positions.push(u64::from(hash), page, row)?;
        }
        Ok(())
    }

    pub fn build(
        &mut self,
        batch: ColumnBatch,
        shape: BatchShape,
        context: &dyn KeyWork,
    ) -> Result<()> {
        if batch.len == 0 {
            return Ok(());
        }
        context.check_cancelled()?;
        // Every row is hashed before the index changes, so a row that fails leaves the index as it was.
        let _scratch = context.memory().reserve(batch.len.checked_mul(size_of::<u32>()).ok_or_else(size_error)?)?;
        let mut hashes = Vec::with_capacity(batch.len);
        if let [column] = batch.columns.as_slice()
            && let Some((reader, rows)) = flat_key_span(column, batch.len)
        {
            reader.visit(rows.map(Some), |key| -> Result<()> {
                if !hashes.is_empty() { context.check_cancelled_at(hashes.len())?; }
                hashes.push(single_key_hash(self.hashing, key)?);
                Ok(())
            })?;
        } else {
            for row in 0..batch.len {
                if row != 0 { context.check_cancelled_at(row)?; }
                hashes.push(Key::bind(&batch, row, shape, context, self.hashing, true)?.0);
            }
        }
        self.append(batch, shape, &hashes)
    }

    pub fn matches(
        &mut self,
        batch: &ColumnBatch,
        row: usize,
        shape: BatchShape,
        all: bool,
        context: &dyn KeyWork,
    ) -> Result<bool> {
        let (hash, key) = Key::bind(batch, row, shape, context, self.hashing, true)?;
        self.matches_key(hash, &key, all, context)
    }

    pub fn matches_key(&mut self, hash: u32, key: &Key<'_>, all: bool, context: &dyn KeyWork) -> Result<bool> {
        self.find(hash, key, all, context).map(|found| found.is_some())
    }

    pub fn mark_column(
        &mut self, batch: &ColumnBatch, position: usize, shape: BatchShape, context: &dyn KeyWork,
        mut emit: impl FnMut(Option<bool>),
    ) -> Result<()> {
        if batch.len == 0 { return Ok(()); }
        context.check_cancelled_at(0)?;
        let Some((reader, rows)) = flat_key_span(super::super::column_at(batch, position)?, batch.len) else {
            for row in 0..batch.len {
                if row != 0 { context.check_cancelled_at(row)?; }
                emit(self.mark_cell(batch, position, row, shape, context)?);
            }
            return Ok(());
        };
        let hashing = self.hashing;
        let batches = &self.batches;
        let mut last: Option<(usize, Option<ScalarColumn<'_>>)> = None;
        let mut row = 0;
        reader.visit(rows.map(Some), |cell| {
            if row != 0 { context.check_cancelled_at(row)?; }
            if matches!(cell, ScalarKey::Null) {
                emit(None);
            } else {
                let hash = single_key_hash(hashing, cell)?;
                let found = self.positions.find(u64::from(hash), false, context, |_, at| {
                    let (stored, stored_shape) = batches.get(at.batch).ok_or_else(absent_page)?;
                    // A borrowed reader cannot outlive this probe or pin a decoded copy of a build key.
                    let right = match last {
                        Some((page, reader)) if page == at.batch => reader,
                        _ => {
                            let reader = match stored.columns.as_slice() {
                                [column @ Column::Arrow { .. }] => flat_key_span(column, stored.len).map(|(reader, _)| reader),
                                _ => None,
                            };
                            last = Some((at.batch, reader));
                            reader
                        }
                    };
                    if let Some(right) = right && at.row < stored.len
                        && let Some(equal) = DirectKey::Scalar(cell).equal(DirectKey::Scalar(right.read(at.row)), hashing.equality())
                    {
                        return Ok(equal == Some(true));
                    }
                    Key::for_columns(batch, row, shape, &[position], context)?.equals(
                        ArrowKey { columns: &stored.columns, row: at.row, shape: *stored_shape }, None, hashing, context,
                    )
                })?;
                emit(Some(found.is_some()));
            }
            row += 1;
            Ok(())
        })
    }

    fn mark_cell(
        &mut self,
        batch: &ColumnBatch,
        position: usize,
        row: usize,
        shape: BatchShape,
        context: &dyn KeyWork,
    ) -> Result<Option<bool>> {
        let null = super::super::column_at(batch, position)?.null_at(row);
        if null == Some(true) { return Ok(None); }
        let positions = [position];
        let key = Key::for_columns(batch, row, shape, &positions, context)?;
        if null.is_none() && key.is_null(0) { return Ok(None); }
        self.matches_key(key.hash(self.hashing)?, &key, false, context).map(Some)
    }

    fn find(
        &mut self,
        hash: u32,
        key: &Key<'_>,
        all: bool,
        context: &dyn KeyWork,
    ) -> Result<Option<usize>> {
        let batches = &self.batches;
        let hashing = self.hashing;
        let decoded = &mut self.decoded;
        let direct = batch_keys_step::direct_decoded_eligible(key.typed.is_some(), key.has_uri, key.values.is_empty());
        self.positions.find(u64::from(hash), all, context, |index, position| {
            let (batch, shape) = batches.get(position.batch).ok_or_else(absent_page)?;
            if direct
                && let Some(Decoded::Scalars(stored)) = decoded.get(index, batch.columns.iter().map(Some), position.row, key.index_temporals, context.memory())?
                && let Some(equal) = decoded_equal(key.direct_parts(), stored, hashing.equality())
            {
                return Ok(equal);
            }
            key.equals(ArrowKey { columns: &batch.columns, row: position.row, shape: *shape }, None, hashing, context)
        })
    }

    fn distinct_arg_present(
        &mut self, bucket: u64, key: &Key<'_>, equality: NullEquality, context: &dyn KeyWork,
    ) -> Result<bool> {
        let source = &self.batches;
        self.positions.find(bucket, false, context, |_, position| {
            let (batch, shape) = source.get(position.batch).ok_or_else(absent_page)?;
            let other = Key::read(ArrowKey { columns: &batch.columns, row: position.row, shape: *shape }, None, false, context)?;
            Ok(key.equal_at(&other, 0, equality, context, None)? == Some(true))
        }).map(|found| found.is_some())
    }

    fn distinct_arg_reserve_and_page(
        &mut self, batch: &ColumnBatch, column: usize, shape: BatchShape,
        retained_source: &mut Option<(usize, usize)>, context: &dyn KeyWork,
    ) -> Result<usize> {
        let rows = batch_keys_step::checked_key_bytes_add(self.positions.rows.len(), 1).ok_or_else(size_error)?;
        let batches = batch_keys_step::checked_key_bytes_add(self.batches.len(), usize::from(retained_source.is_none())).ok_or_else(size_error)?;
        let batch_bytes = batches.checked_mul(4 * size_of::<(ColumnBatch, BatchShape)>()).ok_or_else(size_error)?;
        let bytes = batch_keys_step::checked_key_bytes_add(Positions::allocation_bound(rows)?, batch_bytes).ok_or_else(size_error)?;
        super::super::sole(&mut self.reservation)?.cover(bytes)?;
        match *retained_source {
            Some((page, _)) => Ok(page),
            None => {
                let source = project_columns(batch, &[column], SelectionCustody::Copy, context.memory())?;
                let page = self.push_page(source, shape);
                *retained_source = Some((page, self.positions.rows.len()));
                Ok(page)
            }
        }
    }

    /// Whether the argument is the first of its group's equal values. A NULL equals no other.
    pub fn insert_distinct_argument(
        &mut self, batch: &ColumnBatch, column: usize, row: usize, group: usize, shape: BatchShape,
        typed: Option<&TypedKeys<'_>>, retained_source: &mut Option<(usize, usize)>, context: &dyn KeyWork,
    ) -> Result<bool> {
        let columns = std::slice::from_ref(super::super::column_at(batch, column)?);
        let key = match typed {
            Some(typed) => typed.key(row, shape),
            None => Key::read(ArrowKey { columns, row, shape }, None, false, context)?,
        };
        let hash = key.hash(self.hashing)?;
        let bucket = super::super::aggregate_rules::bucket(group, hash).ok_or_else(size_error)?;
        if !key.is_null(0) && self.distinct_arg_present(bucket, &key, self.hashing.equality(), context)? {
            return Ok(false);
        }
        let page = self.distinct_arg_reserve_and_page(batch, column, shape, retained_source, context)?;
        self.positions.push(bucket, page, row)?;
        Ok(true)
    }

    fn apply_compacted_distinct(
        source: &mut ColumnBatch, positions: &mut Runs<Held<Position>>, start: usize, count: usize,
        picks: &[(usize, usize)], context: &dyn KeyWork,
    ) -> Result<()> {
        match select_keys(source, picks, context.memory()) {
            Ok(keys) => {
                *source = keys;
                for row in 0..count {
                    let held = positions.rows().item(start + row);
                    positions.keep(start + row, Held { item: Position { row, ..held.item }, ..held });
                }
                Ok(())
            }
            Err(error) if error.is_memory_exhausted() => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn compact_distinct_page(
        source: &mut ColumnBatch, positions: &mut Runs<Held<Position>>, start: usize, count: usize, context: &dyn KeyWork,
    ) -> Result<()> {
        let bytes = count.checked_mul(size_of::<(usize, usize)>()).ok_or_else(size_error)?;
        let _scratch = match context.memory().reserve(bytes) {
            Ok(scratch) => scratch,
            Err(error) if error.is_memory_exhausted() => return Ok(()),
            Err(error) => return Err(error),
        };
        let mut picks = Vec::with_capacity(count);
        for index in 0..count {
            context.check_cancelled_at(index)?;
            picks.push((0, positions.rows().item(start + index).item.row));
        }
        Self::apply_compacted_distinct(source, positions, start, count, &picks, context)
    }

    pub fn finish_distinct_argument(&mut self, retained_source: Option<(usize, usize)>, context: &dyn KeyWork) -> Result<()> {
        let Some((page, start)) = retained_source else { return Ok(()); };
        let positions = &mut self.positions.rows;
        let (Some((source, _)), Some(count)) = (self.batches.get_mut(page), positions.len().checked_sub(start)) else {
            return Err(absent_page());
        };
        let typed_ok = source.columns.first().and_then(TypedKeyColumn::bind).is_some();
        if !batch_keys_step::distinct_arg_should_compact(count, source.len, typed_ok) {
            return Ok(());
        }
        Self::compact_distinct_page(source, positions, start, count, context)
    }

    pub fn distinct(
        &mut self,
        batch: &ColumnBatch,
        shape: BatchShape,
        bits: &mut BooleanBufferBuilder,
        context: &dyn KeyWork,
        schema: &rtdb_plan::Schema,
        mut accept: impl FnMut(u32, &Key<'_>) -> Result<bool>,
    ) -> Result<()> {
        self.identify_keys(batch, shape, context, schema, |_, _, first, hash, key| {
            bits.append(batch_keys_step::distinct_bit(first, || accept(hash, key))?);
            Ok(true)
        })
    }

    pub fn identify<'a>(
        &mut self,
        columns: impl Into<KeyColumns<'a>>,
        shape: BatchShape,
        context: &dyn KeyWork,
        schema: &rtdb_plan::Schema,
        mut visit: impl FnMut(usize, usize, bool) -> Result<()>,
    ) -> Result<()> {
        self.identify_keys(columns, shape, context, schema, |row, index, first, _, _| {
            visit(row, index, first)?;
            Ok(true)
        })
    }

    pub(crate) fn admit_groups(
        &mut self, columns: KeyColumns<'_>, shape: BatchShape, context: &dyn KeyWork, schema: &rtdb_plan::Schema,
        mut admit: impl FnMut(usize, usize, bool) -> Result<bool>,
    ) -> Result<()> {
        self.identify_keys(columns, shape, context, schema, |row, index, first, _, _| admit(row, index, first))
    }

    #[allow(clippy::too_many_arguments)]
    fn find_in_current(
        current: &mut Positions, current_decoded: &mut DecodedKeys, typed: Option<&TypedKeys<'_>>,
        batch: &ColumnBatch, positions: Option<&[usize]>, shape: BatchShape, row: usize,
        hash: u32, key: &Key<'_>, hashing: KeyHash, context: &dyn KeyWork,
    ) -> Result<Option<usize>> {
        let direct = key.decodable();
        current.find(u64::from(hash), false, context, |index, position| {
            if let Some(typed) = typed { return Ok(typed.equal_rows(row, position.row)); }
            if direct {
                let columns = (0..key.len()).map(|index| key.column(index));
                if let Some(Decoded::Scalars(stored)) = current_decoded.get(index, columns, position.row, true, context.memory())?
                    && let Some(equal) = decoded_equal(key.direct_parts(), stored, hashing.equality())
                {
                    return Ok(equal);
                }
            }
            key.equals(ArrowKey { columns: &batch.columns, row: position.row, shape }, positions, hashing, context)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn admit_current_row(
        current: &mut Positions, hashes: &mut Vec<u32>, scratch: &mut Arc<MemoryReservation>,
        admitted: &mut usize, base_bytes: usize, batch_len: usize, row: usize, hash: u32, is_typed: bool,
    ) -> Result<()> {
        let first_seen = current.rows.len();
        if first_seen == *admitted {
            let next = batch_keys_step::next_admitted_capacity(*admitted, batch_len);
            let pick_bytes = next.checked_mul(size_of::<(usize, usize)>()).ok_or_else(size_error)?;
            let with_base = batch_keys_step::checked_key_bytes_add(pick_bytes, base_bytes).ok_or_else(size_error)?;
            let key_bytes = batch_keys_step::checked_key_bytes_add(with_base, Positions::allocation_bound(next)?).ok_or_else(size_error)?;
            super::super::sole(scratch)?.cover(key_bytes)?;
            *admitted = next;
        }
        current.push(u64::from(hash), 0, row)?;
        if is_typed { *hashes.get_mut(first_seen).ok_or_else(absent_hash)? = hash; } else { hashes.push(hash); }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_identified_page(
        &mut self, batch: &ColumnBatch, positions: Option<&[usize]>, shape: BatchShape,
        current: Positions, current_decoded: DecodedKeys, mut hashes: Vec<u32>,
        mut scratch: Arc<MemoryReservation>, bytes: usize, context: &dyn KeyWork,
    ) -> Result<()> {
        if current.rows.len() == 0 { return Ok(()); }
        let picks: Vec<_> = current.rows.finish().into_rows().iter().map(|position| (0, position.item.item.row)).collect();
        drop((current.firsts, current_decoded));
        let remaining = picks.len().checked_mul(size_of::<(usize, usize)>())
            .and_then(|picks| batch_keys_step::checked_key_bytes_add(picks, bytes)).ok_or_else(size_error)?;
        super::super::sole(&mut scratch)?.settle_to(remaining)?;
        let compact = if batch_keys_step::use_select_keys_compaction(positions.is_some(), self.compact) {
            select_keys(batch, &picks, context.memory())?
        } else {
            compact_group_key_columns(batch, &picks, positions, context.memory())?
        };
        hashes.truncate(picks.len());
        self.append(compact, shape, &hashes)
    }

    fn identify_keys<'a>(
        &mut self,
        columns: impl Into<KeyColumns<'a>>,
        shape: BatchShape,
        context: &dyn KeyWork,
        schema: &rtdb_plan::Schema,
        mut visit: impl FnMut(usize, usize, bool, u32, &Key<'_>) -> Result<bool>,
    ) -> Result<()> {
        let columns = columns.into();
        let KeyColumns { batch, positions } = columns;
        let typed = columns.bind_typed(context)?;
        let width = batch_keys_step::projection_width(positions.map(<[usize]>::len), batch.columns.len());
        let bytes = batch.len.checked_mul(size_of::<u32>())
            .and_then(|bytes| width.checked_mul(size_of::<usize>()).and_then(|cols| batch_keys_step::checked_key_bytes_add(bytes, cols)))
            .ok_or_else(size_error)?;
        let mut scratch = context.memory().reserve(bytes)?;
        let (mut admitted, mut current, mut current_decoded) = (0usize, Positions::default(), DecodedKeys::default());
        let previous = self.positions.rows.len();
        let mut hashes = Vec::with_capacity(batch.len);
        if let Some(typed) = &typed && batch.len != 0 {
            context.check_cancelled()?;
            validate_distinct_types(schema)?;
            hashes.resize(batch.len, 0);
            typed.hash_into(&mut hashes, context, self.hashing)?;
        }
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            self.identify_row(
                columns, shape, context, schema, typed.as_ref(), &mut hashes, previous,
                &mut current, &mut current_decoded, &mut scratch, &mut admitted, bytes, row, &mut visit,
            )?;
        }
        self.finish_identified_page(batch, positions, shape, current, current_decoded, hashes, scratch, bytes, context)
    }

    #[allow(clippy::too_many_arguments)]
    fn identify_row<'a>(
        &mut self,
        columns: KeyColumns<'a>,
        shape: BatchShape,
        context: &dyn KeyWork,
        schema: &rtdb_plan::Schema,
        typed: Option<&TypedKeys<'a>>,
        hashes: &mut Vec<u32>,
        previous: usize,
        current: &mut Positions,
        current_decoded: &mut DecodedKeys,
        scratch: &mut Arc<MemoryReservation>,
        admitted: &mut usize,
        bytes: usize,
        row: usize,
        visit: &mut impl FnMut(usize, usize, bool, u32, &Key<'_>) -> Result<bool>,
    ) -> Result<()> {
        let KeyColumns { batch, positions } = columns;
        let (hash, key) = match typed {
            Some(typed) => (hashes.get(row).copied().ok_or_else(absent_hash)?, Key { index_temporals: true, ..typed.key(row, shape) }),
            None => {
                let pair = Key::bind(columns, row, shape, context, self.hashing, true)?;
                if row == 0 { validate_distinct_types(schema)?; }
                pair
            }
        };
        if let Some(index) = self.find(hash, &key, false, context)? {
            visit(row, index, false, hash, &key)?;
            return Ok(());
        }
        let known = Self::find_in_current(current, current_decoded, typed, batch, positions, shape, row, hash, &key, self.hashing, context)?;
        let index = batch_keys_step::identify_row_index(previous, known, current.rows.len()).ok_or_else(size_error)?;
        if visit(row, index, known.is_none(), hash, &key)? && known.is_none() {
            Self::admit_current_row(current, hashes, scratch, admitted, bytes, batch.len, row, hash, typed.is_some())?;
        }
        Ok(())
    }
}

fn absent_page() -> rtdb_value::error::Anomaly { super::super::broken("A stored key has no page") }
fn absent_hash() -> rtdb_value::error::Anomaly { super::super::broken("A key row has no hash") }
pub(super) fn size_error() -> rtdb_value::error::Anomaly {
    invalid(super::super::errors::SET_SIZE, "Set key index exceeds addressable memory")
}

pub fn validate_distinct_types(schema: &rtdb_plan::Schema) -> Result<()> {
    for field in schema.fields() { rtdb_plan::validate_equality_types(&field.data_type, &field.data_type)?; }
    Ok(())
}

/// Test-only seam: makes a chosen key cell hash fail, standing in for a key whose hashing fails after it was packed.
#[cfg(test)]
pub(crate) mod hash_failure {
    use std::cell::Cell;

    use rtdb_value::error::{Anomaly, Result};

    pub(crate) const CODE: &str = "rtdb.query-operators/injected-hash-failure";

    thread_local! {
        static ARMED: Cell<Option<usize>> = const { Cell::new(None) };
    }

    /// Fails the key cell hash that follows `cells` successful ones on this thread, once; dropping the guard disarms it.
    pub(crate) fn fail_after(cells: usize) -> Armed {
        ARMED.with(|armed| armed.set(Some(cells)));
        Armed(())
    }

    /// Whether the injector is still waiting to fail a hash, so no key cell hash ran since it was armed.
    pub(crate) fn armed() -> bool {
        ARMED.with(|armed| armed.get().is_some())
    }

    pub(super) fn check() -> Result<()> {
        ARMED.with(|armed| match armed.get() {
            Some(0) => {
                armed.set(None);
                Err(Anomaly::from_code(rtdb_value::error::Code::new(CODE, rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "Injected key hash failure"))
            }
            Some(cells) => {
                armed.set(Some(cells - 1));
                Ok(())
            }
            None => Ok(()),
        })
    }

    pub(crate) struct Armed(());

    impl Drop for Armed {
        fn drop(&mut self) {
            ARMED.with(|armed| armed.set(None));
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use rtdb_columnar::FundedBatch;
    use rtdb_budget::memory::MemoryBudget;

    use super::*;
    use rtdb_columnar::{PredicateSelection, SelectedColumn};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TestContext {
        memory: Arc<MemoryBudget>,
        timezone: &'static str,
        comparisons: AtomicUsize,
    }

    impl rtdb_columnar::BatchWork for TestContext {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
        fn check_cancelled(&self) -> Result<()> { Ok(()) }
    }

    /// The comparison every production caller uses, without the count.
    struct Reference<'a>(&'a Arc<MemoryBudget>, &'a str);

    impl rtdb_columnar::BatchWork for Reference<'_> {
        fn memory(&self) -> &Arc<MemoryBudget> { self.0 }
        fn check_cancelled(&self) -> Result<()> { Ok(()) }
    }

    impl KeyWork for Reference<'_> {
        fn timezone(&self) -> &str { self.1 }
    }

    impl KeyWork for TestContext {
        fn timezone(&self) -> &str { self.timezone }
        fn compare_key_values(&self, left: &Value, right: &Value, equality: NullEquality, scope: &AllocationScope) -> Result<Option<bool>> {
            self.comparisons.fetch_add(1, Ordering::Relaxed);
            Reference(&self.memory, self.timezone).compare_key_values(left, right, equality, scope)
        }
    }

    fn context() -> TestContext {
        TestContext { memory: MemoryBudget::new(1 << 20), timezone: "UTC", comparisons: AtomicUsize::new(0) }
    }

    #[test]
    fn flat_probe_reads_only_its_window_and_skips_null_before_hashing() {
        let context = context();
        let hashing = KeyHash::join("America/New_York");
        let array: ArrayRef = Arc::new(Float64Array::from(vec![Some(10.0), None, Some(-0.0), Some(7.5), None]));
        let logical = LogicalType::Scalar(ScalarType::F64).maybe();
        let field = Arc::new(rtdb_columnar::to_field("k", &logical).unwrap());
        let column = Column::Selected(SelectedColumn {
            sources: Arc::new(vec![Some((array, field, Some(logical), None))]),
            cells: rtdb_columnar::SelectedRows::Span(1..4),
        });
        let page = ColumnBatch::settled(vec![column], 3, context.memory.reserve(4096).unwrap()).unwrap();
        let _held = context.memory.reserve(context.memory.available_bytes()).unwrap();
        let probe = FlatProbe::bind(&page, &[0], hashing).unwrap();
        {
            let _guard = hash_failure::fail_after(0);
            assert_eq!(probe.hash(0).unwrap(), None);
            assert_eq!(probe.hash(1).unwrap_err().code.name, hash_failure::CODE);
        }
        for (row, value) in [(1, Value::I64(0)), (2, Value::F64(7.5))] {
            assert_eq!(probe.hash(row).unwrap(), Some(combine_cell_hash(0, hashing.value(&value).unwrap() as i32)));
        }
        assert!(probe.hash(3).is_err());
        assert!(FlatProbe::bind(&page, &[0, 0], hashing).is_none());
    }

    #[test]
    fn only_fallback_keys_call_the_scalar_equality_port() {
        let context = context();
        let (col, lease) = rtdb_columnar::pack_evaluated_column(&[Value::I64(7), Value::IntervalYearMonth(3)], &context.memory).unwrap();
        let batch = ColumnBatch::settled(vec![col], 2, lease).unwrap();
        let direct = Key::for_columns(&batch, 0, BatchShape::Native, &[0], &context).unwrap();
        assert_eq!(direct.equal_at(&direct, 0, NullEquality::Unknown, &context, None).unwrap(), Some(true));
        assert_eq!(context.comparisons.load(Ordering::Relaxed), 0);

        let fallback = Key::for_columns(&batch, 1, BatchShape::Native, &[0], &context).unwrap();
        let scope = AllocationScope::new(&context.memory).unwrap();
        let bytes = context.memory.used_bytes();
        assert_eq!(fallback.equal_at(&fallback, 0, NullEquality::Unknown, &context, Some(&scope)).unwrap(), Some(true));
        assert_eq!(context.comparisons.load(Ordering::Relaxed), 1);
        assert_eq!(context.memory.used_bytes(), bytes);
    }

    fn batch(numbers: ArrayRef, texts: Vec<Option<&str>>, context: &TestContext) -> ColumnBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", numbers.data_type().clone(), true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let batch =
            RecordBatch::try_new(schema, vec![numbers, Arc::new(StringArray::from(texts))])
                .unwrap();
        ColumnBatch::from_funded(FundedBatch::admit_raw(batch, &context.memory).unwrap(), &context.memory).unwrap()
    }

    #[test]
    fn single_key_readers_are_inline_and_composite_keys_are_prepaid() {
        let context = context();
        let mut page = batch(Arc::new(Int64Array::from(vec![Some(-2), None])), vec![Some("a"), Some("b")], &context);
        let (complex, charge) = rtdb_columnar::pack_evaluated_column(&[Value::list(vec![Value::I64(4)]), Value::Null], &context.memory).unwrap();
        page.append_column(complex, charge, &context.memory).unwrap();
        let hashing = KeyHash::group(context.timezone);
        let pressure = context.memory.reserve(context.memory.available_bytes()).unwrap();
        for positions in [&[][..], &[0][..], &[1][..]] {
            let typed = KeyColumns::projection(&page, positions).bind_typed(&context).unwrap().unwrap();
            let mut hashes = [u32::MAX; 2];
            typed.hash_into(&mut hashes, &context, hashing).unwrap();
            for (row, hash) in hashes.into_iter().enumerate() {
                let key = Key::for_columns(&page, row, BatchShape::Native, positions, &context).unwrap();
                assert_eq!(hash, key.hash(hashing).unwrap());
            }
        }
        assert!(KeyColumns::projection(&page, &[0, 2]).bind_typed(&context).unwrap().is_none());
        assert!(matches!(KeyColumns::projection(&page, &[0, 1]).bind_typed(&context), Err(error) if error.is_memory_exhausted()));
        assert!(matches!(KeyColumns::projection(&page, &[0, 3]).bind_typed(&context), Err(error) if error.code == rtdb_columnar::errors::COLUMN_GATHER));
        drop(pressure);
        let before = context.memory.used_bytes();
        let typed = KeyColumns::projection(&page, &[1, 0, 1]).bind_typed(&context).unwrap().unwrap();
        assert_eq!(context.memory.used_bytes() - before, 3 * size_of::<TypedKeyColumn<'_>>());
        drop(typed);
        assert_eq!(context.memory.used_bytes(), before);
    }

    #[test]
    fn typed_selected_key_hashes_match_value_hashes_in_projection_order() {
        let context = context();
        let nan = f64::from_bits(0x7ff8_0000_0000_1357);
        let input = batch(
            Arc::new(Float64Array::from(vec![Some(-0.0), Some(nan), None, Some(13.0)])),
            vec![Some("zero"), Some("nan"), Some("nil"), Some("number")],
            &context,
        );
        let positions = Arc::new(vec![(0, 3), (0, 1), (1, 0), (0, 2), (0, 0), (0, 3)]);
        let columns = input.columns.iter().enumerate().map(|(index, column)| {
            let Column::Arrow { array, field, logical } = column else { panic!("Expected an Arrow vector") };
            let source = (Arc::clone(array), Arc::clone(field), logical.clone(),
                Some(Arc::clone(input.column_reservation(index))));
            Column::Selected(SelectedColumn::new(vec![Some(source), None], Arc::clone(&positions)))
        }).collect();
        let selected = ColumnBatch::settled(columns, positions.len(), context.memory.reserve(4096).unwrap()).unwrap();
        let typed = KeyColumns::projection(&selected, &[1, 0, 1]).bind_typed(&context).unwrap().unwrap();
        let mut hashes = vec![u32::MAX; selected.len];
        typed.hash_into(&mut hashes, &context, KeyHash::group(context.timezone)).unwrap();

        for (row, (number, text)) in [
            (Some(13.0), Some("number")), (Some(nan), Some("nan")), (None, None),
            (None, Some("nil")), (Some(-0.0), Some("zero")), (Some(13.0), Some("number")),
        ].into_iter().enumerate() {
            let number = number.map_or(Value::Null, Value::F64);
            let text = text.map_or(Value::Null, |value| Value::Utf8(value.into()));
            let values = [text.clone(), number, text];
            assert_eq!(hashes[row], super::super::equality::group_hash(&values, context.timezone));
        }

        let nulls = typed.key(2, BatchShape::Native);
        let nan = typed.key(1, BatchShape::Native);
        assert_eq!(nulls.equal_at(&nulls, 1, NullEquality::Grouped, &context, None).unwrap(), Some(true));
        assert_eq!(nulls.equal_at(&nulls, 1, NullEquality::Unknown, &context, None).unwrap(), None);
        assert_eq!(nan.equal_at(&nan, 1, NullEquality::Grouped, &context, None).unwrap(), Some(true));
        assert!(typed.equal_rows(0, 5));
    }

    #[test]
    fn join_hashes_agree_with_numeric_equality_across_typed_and_row_readers() {
        let context = context();
        let large = 1_i64 << 53;
        let pages = [
            batch(Arc::new(Int64Array::from(vec![Some(0), Some(large), Some(large + 1), None])),
                vec![Some("key"); 4], &context),
            batch(Arc::new(Float32Array::from(vec![Some(-0.0), Some(1.5), Some(f32::NAN), None])),
                vec![Some("key"); 4], &context),
            batch(Arc::new(Float64Array::from(vec![Some(0.0), Some(1.5), Some(large as f64),
                Some(f64::from_bits(0x7ff8_0000_0000_0123)), None])), vec![Some("key"); 5], &context),
        ];
        let projection = [1, 0];
        let scope = rtdb_budget::allocation::AllocationScope::new(&context.memory).unwrap();
        for left in &pages {
            let typed_left = KeyColumns::projection(left, &projection).bind_typed(&context).unwrap().unwrap();
            let mut left_hashes = vec![0; left.len];
            typed_left.hash_into(&mut left_hashes, &context, KeyHash::join("UTC")).unwrap();
            for right in &pages {
                let typed_right = KeyColumns::projection(right, &projection).bind_typed(&context).unwrap().unwrap();
                let mut right_hashes = vec![0; right.len];
                typed_right.hash_into(&mut right_hashes, &context, KeyHash::join("UTC")).unwrap();
                for (l, &hash) in left_hashes.iter().enumerate() {
                    let row = Key::for_columns(left, l, BatchShape::Native, &projection, &context).unwrap();
                    assert_eq!(row.hash(KeyHash::join("UTC")).unwrap(), hash);
                    for (r, &right_hash) in right_hashes.iter().enumerate() {
                        let lvalue = left.columns[0].value(l).unwrap();
                        let rvalue = right.columns[0].value(r).unwrap();
                        let expected = rtdb_lang::sql_eq(&lvalue, &rvalue, &scope).unwrap();
                        let left = typed_left.key(l, BatchShape::Native);
                        let right = typed_right.key(r, BatchShape::Native);
                        assert_eq!(left.equal_at(&right, 1, NullEquality::Unknown, &context, None).unwrap(), expected);
                        let both_null = matches!((&lvalue, &rvalue), (Value::Null, Value::Null));
                        if both_null || expected == Some(true) {
                            assert_eq!(left.equal_at(&right, 1, NullEquality::Grouped, &context, None).unwrap(), Some(true));
                            assert_eq!(hash, right_hash);
                        }
                    }
                }
            }
        }

        let positive = Key::for_columns(&pages[2], 0, BatchShape::Native, &[0], &context).unwrap();
        let negative = Key::for_columns(&pages[1], 0, BatchShape::Native, &[0], &context).unwrap();
        for hashing in [KeyHash::group("UTC"), KeyHash::join("UTC")] {
            assert_eq!(positive.hash(hashing).unwrap(), negative.hash(hashing).unwrap(), "both zeros are one key");
        }
    }

    #[test]
    fn a_list_that_holds_null_groups_with_its_equals_and_joins_nothing() {
        let context = context();
        let page = |values: &[Value]| {
            let (column, lease) = rtdb_columnar::pack_evaluated_column(values, &context.memory).unwrap();
            ColumnBatch::settled(vec![column], values.len(), lease).unwrap()
        };
        let ints = page(&[Value::list(vec![Value::I64(1), Value::Null]), Value::list(vec![Value::I64(1), Value::I64(2)])]);
        let floats = page(&[Value::list(vec![Value::F64(1.0), Value::Null]), Value::list(vec![Value::Null, Value::F64(1.0)])]);
        // A column of two element types reads its lists as values, so a float list meets a value list too.
        let mixed = page(&[Value::list(vec![Value::F64(1.0), Value::Null]), Value::list(vec![Value::Utf8("a".into()), Value::Null])]);
        for left in [&ints, &floats, &mixed] {
            for right in [&ints, &floats, &mixed] {
                for (row, equal) in [(0, true), (1, std::ptr::eq(left, right))] {
                    let l = Key::for_columns(left, row, BatchShape::Native, &[0], &context).unwrap();
                    let r = Key::for_columns(right, row, BatchShape::Native, &[0], &context).unwrap();
                    assert_eq!(l.equal_at(&r, 0, NullEquality::Grouped, &context, None).unwrap(), Some(equal));
                    if equal {
                        let hashing = KeyHash::group(context.timezone);
                        assert_eq!(l.hash(hashing).unwrap(), r.hash(hashing).unwrap());
                    }
                }
                let l = Key::for_columns(left, 0, BatchShape::Native, &[0], &context).unwrap();
                let r = Key::for_columns(right, 0, BatchShape::Native, &[0], &context).unwrap();
                assert_eq!(l.equal_at(&r, 0, NullEquality::Unknown, &context, None).unwrap(), None);
            }
        }
    }

    /// A direct cell and one read as a value, each with and without a key, as a table that joins and one that groups meet them.
    #[test]
    fn rows_without_a_key_join_nothing_and_make_one_group() {
        let context = context();
        let page = |values: &[Value]| {
            let (column, lease) = rtdb_columnar::pack_evaluated_column(values, &context.memory).unwrap();
            ColumnBatch::settled(vec![column], values.len(), lease).unwrap()
        };
        let direct = page(&[Value::I64(1), Value::Null]);
        let read = page(&[Value::list(vec![Value::I64(1), Value::Utf8("a".into())]), Value::Null]);
        for page in [&direct, &read] {
            for (left, right) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
                let [l, r] = [left, right].map(|row| Key::for_columns(page, row, BatchShape::Native, &[0], &context).unwrap());
                for (hashing, together) in [(KeyHash::join(context.timezone), left == 0 && right == 0), (KeyHash::group(context.timezone), left == right)] {
                    let met = l.equal_at(&r, 0, hashing.equality(), &context, None).unwrap() == Some(true);
                    assert_eq!(met, together, "{left} {right}");
                    if together { assert_eq!(l.hash(hashing).unwrap(), r.hash(hashing).unwrap()); }
                }
            }
        }
    }

    #[test]
    fn a_direct_join_hash_is_the_hash_of_the_value_it_reads() {
        let mut context = context();
        context.timezone = "America/New_York";
        let hashing = KeyHash::join(context.timezone);
        let timestamp = |value, unit, zone: Option<&str>| Value::timestamp(value, unit, zone.map(str::to_owned)).unwrap();
        for value in [
            Value::Null, Value::F32(-0.0), Value::I64((1 << 53) + 1), Value::Uri("HTTP://EXAMPLE.test/%ab".into()),
            Value::list(vec![Value::F64(-0.0), Value::Null]), Value::list(vec![Value::I64(1), Value::I64(2)]),
            Value::DateDay(20_000), Value::DateMilli(20_000 * rtdb_storage_encoding::calendar::MILLIS_PER_DAY + 5),
            timestamp(1_772_955_000, TimeUnit::Second, None), timestamp(31_556_889_832_780_799, TimeUnit::Second, None),
            timestamp(i64::MAX, TimeUnit::Second, Some("UTC")),
            timestamp(1_835_899_331_714_642_000, TimeUnit::Nanosecond, Some("UTC")),
        ] {
            let (column, lease) = rtdb_columnar::pack_evaluated_column(std::slice::from_ref(&value), &context.memory).unwrap();
            let batch = ColumnBatch::settled(vec![column], 1, lease).unwrap();
            let key = Key::for_columns(&batch, 0, BatchShape::Native, &[0], &context).unwrap();
            assert_eq!(key.hash(hashing).unwrap(), combine_cell_hash(0, hashing.value(&value).unwrap() as i32), "{value:?}");
        }
    }

    #[test]
    fn a_membership_index_finds_every_key_sql_equality_finds() {
        let mut context = context();
        context.timezone = "America/New_York";
        let local = |value| Value::timestamp(value, TimeUnit::Second, None).unwrap();
        let zoned = |value| Value::instant(value, TimeUnit::Second, "UTC");
        let page = |value: &Value| {
            let (column, lease) = rtdb_columnar::pack_evaluated_column(std::slice::from_ref(value), &context.memory).unwrap();
            ColumnBatch::settled(vec![column], 1, lease).unwrap()
        };
        // New York skipped 02:30 on 2026-03-08, which resolves to the instant of 03:30 and is another reading.
        for (build, probe, equal) in [
            (local(1_772_937_000), local(1_772_937_000), true),
            (local(1_772_937_000), local(1_772_940_600), false),
            // The skipped reading sits just before the transition, so it equals no instant.
            (local(1_772_937_000), zoned(1_772_955_000), false),
            (local(1_772_940_600), zoned(1_772_955_000), true),
            (local(1_772_940_600), zoned(1_772_940_600), false),
            (Value::F64(0.0), Value::F64(-0.0), true),
            (Value::Uri("http://example.test/a".into()), Value::Uri("HTTP://EXAMPLE.test/a".into()), true),
        ] {
            let mut index = BatchKeyIndex::membership(&context).unwrap();
            index.build(page(&build), BatchShape::Native, &context).unwrap();
            let mut marks = Vec::new();
            index.mark_column(&page(&probe), 0, BatchShape::Native, &context, |mark| marks.push(mark)).unwrap();
            assert_eq!(marks, [Some(equal)], "{probe:?} in {build:?}");
        }
    }

    #[test]
    fn membership_borrows_key_windows_and_checks_collisions_across_pages() {
        let context = context();
        let mut index = BatchKeyIndex::membership(&context).unwrap();
        let n = 1_i64 << 55;
        for values in [vec![Value::I64(n), Value::Null], vec![Value::I32(3)], vec![Value::F64(-0.0)]] {
            let (column, charge) = rtdb_columnar::pack_evaluated_column(&values, &context.memory).unwrap();
            let page = ColumnBatch::settled(vec![column], values.len(), charge).unwrap();
            index.build(page, BatchShape::Native, &context).unwrap();
        }
        let input = batch(Arc::new(Int64Array::from(vec![Some(3), Some(n + 1), Some(n), None, Some(0), Some(3), Some(n)])),
            vec![Some("payload"); 7], &context);
        let Column::Arrow { array, field, logical } = &input.columns[0] else { panic!("Expected an Arrow vector") };
        let source = (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(input.column_reservation(0))));
        let selected = Column::Selected(SelectedColumn::new(vec![Some(source)], Arc::new((1..6).map(|row| (0, row)).collect())));
        let mut probe = input.project(&[1], &context.memory).unwrap().slice(1, 5, &context.memory).unwrap();
        probe.append_column(selected, context.memory.reserve(4096).unwrap(), &context.memory).unwrap();
        let mut marks = Vec::new();
        index.mark_column(&probe, 1, BatchShape::Projected, &context, |mark| marks.push(mark)).unwrap();
        assert_eq!(marks, [Some(false), Some(true), None, Some(true), Some(true)]);
        assert!(index.decoded.keys.is_empty());
        assert_eq!(context.comparisons.load(Ordering::Relaxed), 0);
        drop((probe, index));
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn membership_probes_text_without_budget_for_a_decoded_key() {
        let context = context();
        let key = "page".repeat(8192);
        let input = |values: [Option<&str>; 3]| {
            let texts = StringArray::from_iter(values);
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
            let page = RecordBatch::try_new(schema, vec![Arc::new(texts)]).unwrap();
            ColumnBatch::from_funded(FundedBatch::admit_raw(page, &context.memory).unwrap(), &context.memory).unwrap()
        };
        let mut index = BatchKeyIndex::membership(&context).unwrap();
        let k = Some(key.as_str());
        index.build(input([k, None, k]), BatchShape::Native, &context).unwrap();
        let probe = input([k, Some("absent"), None]);
        let pressure = context.memory.reserve(context.memory.available_bytes()).unwrap();
        let mut marks = Vec::new();
        index.mark_column(&probe, 0, BatchShape::Native, &context, |mark| marks.push(mark)).unwrap();
        assert_eq!(marks, [Some(true), Some(false), None]);
        drop(pressure);
        index.mark_column(&probe, 0, BatchShape::Native, &context, |_| {}).unwrap();
        assert!(index.decoded.keys.is_empty());
        drop((probe, index));
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn group_keys_keep_first_seen_ordinals_across_numeric_widths_and_nulls() {
        let context = context();
        let large = 1_i64 << 55;
        let batches = [
            batch(Arc::new(Int64Array::from(vec![Some(large), Some(large + 1), None, Some(0), Some(large)])),
                vec![Some("key"); 5], &context),
            batch(Arc::new(Float32Array::from(vec![Some(large as f32), None, Some(-0.0), Some(f32::NAN), Some(f32::NAN)])),
                vec![Some("key"); 5], &context),
            batch(Arc::new(Float64Array::from(vec![-0.0, 0.0, f64::NAN])),
                vec![Some("key"); 3], &context),
        ];
        let mut index = BatchKeyIndex::groups(&context).unwrap();
        let mut groups = Vec::new();
        for batch in &batches {
            index.identify(KeyColumns::projection(batch, &[1, 0]), BatchShape::Native, &context,
                &rtdb_plan::Schema::default(), |_, ordinal, first| {
                    groups.push((ordinal, first));
                    Ok(())
                }).unwrap();
        }
        // Both zeros join the group of the integer zero: a group puts together what `=` equates.
        assert_eq!(groups, [
            (0, true), (1, true), (2, true), (3, true), (0, false),
            (0, false), (2, false), (3, false), (4, true), (4, false),
            (3, false), (3, false), (4, false),
        ]);
        let keys = index.into_group_keys(2, &context).unwrap().unwrap();
        assert_eq!(keys.len, 5);
        for (row, expected) in [Value::I64(large), Value::I64(large + 1), Value::Null, Value::I64(0)]
            .into_iter().enumerate()
        {
            assert_eq!(keys.columns[1].value(row).unwrap(), expected);
        }
    }

    /// A date, a local time and their instant in two units: two groups in every row order, page split and spill partition.
    #[test]
    fn a_mixed_local_and_zoned_key_groups_alike_in_every_order() {
        let mut context = context();
        context.timezone = "America/New_York";
        let at = |value, unit, zoned: bool| Value::timestamp(value, unit, zoned.then(|| "UTC".into())).unwrap();
        let (midnight, instant) = (20_520 * 86_400, 20_520 * 86_400 + 5 * 3_600);
        let rows = [Value::DateDay(20_520), at(midnight, TimeUnit::Second, false), at(instant, TimeUnit::Second, true),
            at(instant * 1_000_000, TimeUnit::Microsecond, true)];
        let zoned = |value: &Value| matches!(value, Value::Timestamp { timezone: Some(_), .. });
        let page = |values: &[Value]| {
            let (column, lease) = rtdb_columnar::pack_evaluated_column(values, &context.memory).unwrap();
            ColumnBatch::settled(vec![column], values.len(), lease).unwrap()
        };
        let mut partitions = [0; 4];
        partition_hashes(&page(&rows), None, BatchShape::Native, &mut partitions, &context).unwrap();
        assert_eq!((partitions[0], partitions[2]), (partitions[1], partitions[3]), "one partition holds each group");

        for order in 0..256_usize {
            let order = [order & 3, order >> 2 & 3, order >> 4 & 3, order >> 6];
            let values = order.map(|index| rows[index].clone());
            for split in 0..=values.len() {
                let mut groups = Vec::new();
                let mut index = BatchKeyIndex::groups(&context).unwrap();
                let mut set = BatchKeyIndex::new(&context).unwrap();
                let mut arguments = BatchKeyIndex::groups(&context).unwrap();
                let mut admitted = 0;
                for part in [&values[..split], &values[split..]] {
                    if part.is_empty() { continue; }
                    let batch = page(part);
                    index.identify(&batch, BatchShape::Native, &context, &rtdb_plan::Schema::default(), |_, group, _| {
                        groups.push(group);
                        Ok(())
                    }).unwrap();
                    set.identify(&batch, BatchShape::Native, &context, &rtdb_plan::Schema::default(), |_, _, _| Ok(())).unwrap();
                    let mut source = None;
                    for row in 0..part.len() {
                        admitted += usize::from(arguments.insert_distinct_argument(&batch, 0, row, 0, BatchShape::Native, None, &mut source, &context).unwrap());
                    }
                    arguments.finish_distinct_argument(source, &context).unwrap();
                }
                for (left, group) in values.iter().zip(&groups) {
                    for (right, other) in values.iter().zip(&groups) {
                        assert_eq!(group == other, zoned(left) == zoned(right), "{values:?} split at {split}");
                    }
                }
                let kinds = usize::from(values.iter().any(zoned)) + usize::from(!values.iter().all(zoned));
                assert_eq!((index.len(), set.len(), admitted), (kinds, kinds, kinds), "{values:?} split at {split}");
            }
        }
        let mut joined = BatchKeyIndex::membership(&context).unwrap();
        joined.build(page(&rows[2..3]), BatchShape::Native, &context).unwrap();
        let mut marks = Vec::new();
        joined.mark_column(&page(&rows), 0, BatchShape::Native, &context, |mark| marks.push(mark)).unwrap();
        assert_eq!(marks, [Some(true); 4], "a membership test compares instants");
    }

    #[test]
    fn typed_keys_reuse_first_seen_text_and_nulls_across_reversed_selections() {
        let context = context();
        let count = 768;
        let texts = (0..count).map(|i| format!("clé {i}")).collect::<Vec<_>>();
        let input = batch(Arc::new(Int64Array::from_iter((0..count as i64).map(Some).chain([None]))),
            texts.iter().map(|text| Some(text.as_str())).chain([None]).collect(), &context);
        let picks = Arc::new(std::iter::once((1, 0)).chain((0..count).rev().map(|row| (0, row))).collect());
        let columns = input.columns.iter().enumerate().map(|(index, column)| {
            let Column::Arrow { array, field, logical } = column else { panic!("Expected an Arrow vector"); };
            let source = (Arc::clone(array), Arc::clone(field), logical.clone(),
                Some(Arc::clone(input.column_reservation(index))));
            Column::Selected(SelectedColumn::new(vec![Some(source), None], Arc::clone(&picks)))
        }).collect();
        let selected = ColumnBatch::settled(columns, count + 1, context.memory.reserve(16_384).unwrap()).unwrap();
        let schema = rtdb_plan::Schema::default();
        for groups in [false, true] {
            let mut index = if groups { BatchKeyIndex::groups(&context) } else { BatchKeyIndex::new(&context) }.unwrap();
            index.identify(&input, BatchShape::Native, &context, &schema, |row, ordinal, first| {
                assert_eq!((ordinal, first), (row, true));
                Ok(())
            }).unwrap();
            let retained = context.memory.used_bytes();
            index.identify(&selected, BatchShape::Native, &context, &schema, |row, ordinal, first| {
                assert_eq!((ordinal, first), (count - row, false));
                Ok(())
            }).unwrap();
            assert_eq!(context.memory.used_bytes(), retained);
            let keys = index.into_group_keys(2, &context).unwrap().unwrap();
            assert_eq!(keys.len, count + 1);
            for (row, text) in texts.iter().enumerate() {
                assert_eq!(keys.columns[1].value(row).unwrap(), Value::Utf8(text.clone()));
            }
            assert_eq!(keys.columns[1].value(count).unwrap(), Value::Null);
        }
    }

    #[test]
    fn grouping_and_distinct_keep_high_cardinality_keys_within_the_budget() {
        const PAGE_ROWS: usize = 256;
        const TOTAL_ROWS: usize = 8 * PAGE_ROWS;
        const FIRST_KEY: i64 = 1 << 55;

        let context = context();
        let memory = &context.memory;
        let schema = rtdb_plan::Schema::default();
        for grouped in [true, false] {
            let pressure = memory.reserve(memory.available_bytes() - (512 << 10)).unwrap();
            let mut index = if grouped {
                BatchKeyIndex::groups(&context).unwrap()
            } else {
                BatchKeyIndex::new(&context).unwrap()
            };
            for repeated in [false, true] {
                for start in (0..TOTAL_ROWS).step_by(PAGE_ROWS) {
                    let numbers = Int64Array::from_iter_values(
                        (start..start + PAGE_ROWS).map(|row| FIRST_KEY + row as i64),
                    );
                    let input = batch(Arc::new(numbers), vec![Some("key"); PAGE_ROWS], &context);
                    if grouped {
                        index.identify(&input, BatchShape::Native, &context, &schema, |row, ordinal, first| {
                            assert_eq!((ordinal, first), (start + row, !repeated));
                            Ok(())
                        }).unwrap();
                    } else {
                        let selection = PredicateSelection::build(PAGE_ROWS, memory, |bits| {
                            index.distinct(&input, BatchShape::Native, bits, &context, &schema, |_, _| Ok(true))
                        }).unwrap();
                        assert!((0..PAGE_ROWS).all(|row| selection.contains(row) != repeated));
                    }
                }
                assert_eq!(index.len(), TOTAL_ROWS);
            }
            if grouped {
                let _finish_pressure = memory.reserve(memory.available_bytes() - (16 << 10)).unwrap();
                let output = index.into_group_keys(2, &context).unwrap().unwrap();
                assert_eq!(output.len, TOTAL_ROWS);
                for row in 0..output.len {
                    assert_eq!(output.columns[0].value(row).unwrap(), Value::I64(FIRST_KEY + row as i64));
                    assert_eq!(output.columns[1].value(row).unwrap(), Value::Utf8("key".into()));
                }
            } else {
                drop(index);
            }
            drop(pressure);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn sparse_distinct_arguments_keep_group_membership_and_detach_text_backing() {
        let context = context();
        let oversized = "x".repeat(1 << 16);
        let input = batch(Arc::new(Int64Array::from(vec![0; 4])),
            vec![Some(&oversized), Some("é"), None, Some(&oversized)], &context);
        let mut index = BatchKeyIndex::groups(&context).unwrap();
        let mut source = None;
        for row in [1, 2] {
            assert!(index.insert_distinct_argument(&input, 1, row, 2, BatchShape::Native, None, &mut source, &context).unwrap());
        }
        index.finish_distinct_argument(source, &context).unwrap();
        drop(input);
        assert!(context.memory.used_bytes() < oversized.len());

        let probe = batch(Arc::new(Int64Array::from(vec![0; 2])), vec![Some("é"), None], &context);
        let mut source = None;
        assert!(!index.insert_distinct_argument(&probe, 1, 0, 2, BatchShape::Native, None, &mut source, &context).unwrap());
        assert!(index.insert_distinct_argument(&probe, 1, 0, 3, BatchShape::Native, None, &mut source, &context).unwrap());
        assert!(index.insert_distinct_argument(&probe, 1, 1, 2, BatchShape::Native, None, &mut source, &context).unwrap());
    }

    /// Each hash reads a cell either directly from Arrow or as a decoded value; a cell must hash alike either way.
    #[test]
    fn every_key_hash_path_agrees_on_each_cell() {
        let context = context();
        let values = [
            Value::Null, Value::Bool(true), Value::I8(-3), Value::I16(300), Value::I32(-70_000), Value::I64(1 << 40),
            Value::F32(1.5), Value::F64(-2.25), Value::Utf8("text".into()), Value::Binary(vec![1, 2, 3]),
            Value::FixedSizeBinary(vec![4; 8]), Value::Uuid([7; 16]), Value::Oid(5), Value::Uri("http://example.com/a".into()),
            Value::list(vec![Value::F64(1.0), Value::Null, Value::F64(2.5)]), Value::list(vec![Value::I64(1), Value::I64(2)]),
            Value::DateDay(19_000), Value::instant(1_700_000_000_000_000, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC"),
        ];
        for value in values {
            let logical = value.logical_type();
            let field = rtdb_columnar::to_field("k", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
            let record = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
            let batch = ColumnBatch::from_funded(FundedBatch::admit_raw(record, &context.memory).unwrap(), &context.memory).unwrap();
            let cells = std::slice::from_ref(&value);

            let (group, key) = Key::bind(&batch, 0, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
            assert_eq!(group, super::super::equality::group_hash(cells, context.timezone), "group hash of {value:?}");
            if let Some(direct) = DirectKey::from_value(&value) {
                assert_eq!(direct.clone().stored_hash(rtdb_columnar::xxhash32, 0), rtdb_columnar::hash_value(&value, 0).unwrap(), "direct and vector cell hash of {value:?}");
                let hashing = KeyHash::group(context.timezone);
                assert_eq!(direct.clone().key_hash(hashing), hashing.value(&value).unwrap(), "direct and group cell hash of {value:?}");
                let seed = rtdb_keys::memory::stats_seed();
                assert_eq!(direct_bloom_hashes(&batch.columns[0], 0, seed).map(|key| key.hashes),
                    Some((rtdb_columnar::hash_value(&value, seed.bloom.0).unwrap(), rtdb_columnar::hash_value_murmur3(&value, seed.bloom.1).unwrap())),
                    "Bloom hashes of {value:?}");
            }
        }
    }

    #[test]
    fn decorated_scalar_lists_borrow_children_for_hashes_and_three_valued_equality() {
        use std::collections::HashMap;
        use arrow_buffer::OffsetBuffer;

        let context = context();
        let batch = |kind, decorated| {
            let metadata = || if decorated { HashMap::from([("origin".into(), "test".into())]) } else { HashMap::new() };
            let child = Arc::new(Field::new("item", DataType::Int64, true).with_metadata(metadata()));
            let values = Arc::new(Int64Array::from(vec![Some(4), Some(7), None, Some(7), Some(4), Some(8)]));
            let array: arrow_array::ArrayRef = match kind {
                ListKind::List => Arc::new(ListArray::new(child, OffsetBuffer::new(vec![0, 2, 4, 6].into()), values, None)),
                ListKind::FixedSizeList(2) => Arc::new(FixedSizeListArray::new(child, 2, values, None)),
                _ => unreachable!(),
            };
            let field = Arc::new(Field::new("key", array.data_type().clone(), false).with_metadata(metadata()));
            let logical = rtdb_columnar::from_field(&field).unwrap();
            ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(logical) }],
                3, context.memory.reserve(4096).unwrap()).unwrap()
        };

        for kind in [ListKind::List, ListKind::FixedSizeList(2)] {
            let plain = batch(kind.clone(), false);
            let decorated = batch(kind, true);
            for row in 0..decorated.len {
                let value = decorated.columns[0].value(row).unwrap();
                let (hash, key) = Key::bind(&decorated, row, BatchShape::Projected, &context, KeyHash::group(context.timezone), true).unwrap();
                assert!(key.cached(0).is_none());
                assert_eq!(hash, super::super::equality::group_hash(std::slice::from_ref(&value), context.timezone));
                let seed = rtdb_keys::memory::stats_seed();
                let bloom = direct_bloom_hashes(&decorated.columns[0], row, seed).unwrap();
                assert_eq!(bloom.hashes, (rtdb_columnar::hash_value(&value, seed.bloom.0).unwrap(), rtdb_columnar::hash_value_murmur3(&value, seed.bloom.1).unwrap()));
            }
            for (left, right, expected) in [(0, 0, Some(true)), (0, 1, None), (2, 1, Some(false))] {
                assert_eq!(direct_key_equal(&plain.columns[0], left, &decorated.columns[0], right, NullEquality::Unknown), Some(expected));
            }
        }

        let plain = batch(ListKind::List, true);
        let Column::Arrow { array, field, logical } = &plain.columns[0] else { unreachable!() };
        for (annotation, value) in [
            (rtdb_columnar::EXTENSION_NAME_KEY, "unknown"),
            (rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY, "1000"),
        ] {
            let metadata = HashMap::from([(annotation.into(), value.into())]);
            let invalid = (**field).clone().with_metadata(metadata.clone());
            let cell = ArrowCell { array: array.as_ref(), field: &invalid, row: 0 };
            assert!(PlainListKey::arrow(cell, logical.as_ref().unwrap()).is_none());

            let child = Arc::new(Field::new("item", DataType::Int64, true).with_metadata(metadata));
            let array = ListArray::new(child, OffsetBuffer::new(vec![0, 1].into()), Arc::new(Int64Array::from(vec![1])), None);
            let field = Field::new("key", array.data_type().clone(), false);
            let cell = ArrowCell { array: &array, field: &field, row: 0 };
            assert!(PlainListKey::arrow(cell, logical.as_ref().unwrap()).is_none());
        }
    }

    #[test]
    fn a_float_slice_hashes_and_compares_only_its_absolute_children() {
        let child = Arc::new(Field::new("item", DataType::Float64, true));
        let cells = Arc::new(Float64Array::from(vec![Some(-5.0), None, Some(1.25), Some(42.0)]));
        let offsets = arrow_buffer::OffsetBuffer::new(vec![0, 1, 3, 4].into());
        let array = ListArray::new(child, offsets, cells, None);
        let field = Field::new("key", array.data_type().clone(), false);
        let logical = rtdb_columnar::from_field(&field).unwrap();
        let cell = ArrowCell { array: &array, field: &field, row: 1 };
        let slice = ListReader::Floats(FloatVector::arrow(cell, &logical).unwrap());
        let value = Value::list(vec![Value::Null, Value::F64(1.25)]);
        let decoded = ListReader::Floats(FloatVector::value(&value).unwrap());
        assert_eq!(lists_equal(&slice, &decoded, NullEquality::Grouped), Some(true));
        assert_eq!(lists_equal(&slice, &decoded, NullEquality::Unknown), None);
        let hashing = KeyHash::group("UTC");
        assert_eq!(list_hash(&slice, |key| hashing.scalar(key)), hashing.value(&value).unwrap());
    }

    /// A column of each list type holds the same elements, with the other side read from its column and as a value.
    #[test]
    fn a_list_equals_a_fixed_size_list_of_the_same_elements() {
        let context = context();
        let page = |value: &Value| {
            let logical = value.logical_type();
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(value)).unwrap();
            let field = Arc::new(rtdb_columnar::to_field("key", &logical).unwrap());
            ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(logical) }], 1, context.memory.reserve(4096).unwrap()).unwrap()
        };
        let scope = AllocationScope::new(&context.memory).unwrap();
        let float = |value| Value::F64(value);
        let past = 1_i64 << 53;
        for (left, right, expected) in [
            (vec![float(1.0), float(2.5)], vec![float(1.0), float(2.5)], Some(true)),
            (vec![float(1.0), float(2.5)], vec![float(1.0), float(2.0)], Some(false)),
            (vec![float(1.0), Value::Null], vec![float(1.0), float(2.5)], None),
            (vec![Value::I64(1), Value::I64(2)], vec![Value::I64(1), Value::I64(2)], Some(true)),
            (vec![float(1.0), float(2.0)], vec![Value::I64(1), Value::I64(2)], Some(true)),
            (vec![float(past as f64)], vec![Value::I64(past + 1)], Some(false)),
            (vec![Value::Utf8("a".into())], vec![Value::Utf8("a".into())], Some(true)),
        ] {
            for (left, right) in [
                (Value::list(left.clone()), Value::FixedSizeList(right.clone().into())),
                (Value::FixedSizeList(left.clone().into()), Value::list(right.clone())),
                (Value::list(left.clone()), Value::list(right.clone())),
            ] {
                assert_eq!(rtdb_lang::sql_eq_in_timezone(&left, &right, context.timezone, &scope).unwrap(), expected, "{left:?} = {right:?}");
                let (build, probe) = (page(&left), page(&right));
                if let Some(direct) = direct_key_equal(&build.columns[0], 0, &probe.columns[0], 0, NullEquality::Unknown) {
                    assert_eq!(direct, expected, "columns {left:?} = {right:?}");
                }
                let hashing = KeyHash::join(context.timezone);
                if expected == Some(true) { assert_eq!(hashing.value(&left).unwrap(), hashing.value(&right).unwrap()); }
                let mut index = BatchKeyIndex::new(&context).unwrap();
                index.build(build, BatchShape::Native, &context).unwrap();
                assert_eq!(index.matches(&probe, 0, BatchShape::Native, false, &context).unwrap(), expected == Some(true), "membership {left:?} = {right:?}");
            }
        }
    }

    #[test]
    fn date_keys_share_hashes_and_compare_by_the_containing_day() {
        let context = context();
        let days = [Value::DateDay(-1), Value::DateDay(i32::MAX)];
        let millis = [Value::DateMilli(-1), Value::DateMilli(i64::from(i32::MAX) * rtdb_storage_encoding::calendar::MILLIS_PER_DAY)];
        let page = |values: &[Value]| {
            let logical = values[0].logical_type();
            let array = rtdb_columnar::copy_array(&logical, values).unwrap();
            let field = Arc::new(rtdb_columnar::to_field("key", &logical).unwrap());
            ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(logical) }],
                values.len(), context.memory.reserve(4096).unwrap()).unwrap()
        };
        let build = page(&days);
        let probe = page(&millis);
        for row in 0..build.len {
            let (hash, l) = Key::bind(&build, row, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
            let (right_hash, r) = Key::bind(&probe, row, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
            assert!(l.cached(0).is_none() && r.cached(0).is_none());
            assert_eq!(hash, right_hash);
            assert_eq!(hash, super::super::equality::group_hash(&days[row..=row], context.timezone));
            let seed = rtdb_keys::memory::stats_seed();
            let bloom = direct_bloom_hashes(&probe.columns[0], row, seed).unwrap();
            assert_eq!(bloom.hashes, (rtdb_columnar::hash_value(&millis[row], seed.bloom.0).unwrap(), rtdb_columnar::hash_value_murmur3(&millis[row], seed.bloom.1).unwrap()));
            assert!(bloom.scalar.is_none() && bloom.retain_iid_limit);
            assert_eq!(l.equal_at(&r, 0, NullEquality::Unknown, &context, None).unwrap(), Some(true));
        }
        let mut index = BatchKeyIndex::new(&context).unwrap();
        index.build(build, BatchShape::Native, &context).unwrap();
        assert!(index.matches(&probe, 0, BatchShape::Native, true, &context).unwrap());
        assert!(index.matches(&probe, 1, BatchShape::Native, true, &context).unwrap());
        drop(index);
        let timestamp = page(&[Value::instant(-86_400, TimeUnit::Second, "UTC")]);
        assert_eq!(direct_key_equal(&probe.columns[0], 0, &timestamp.columns[0], 0, NullEquality::Unknown), None);
        let mut index = BatchKeyIndex::new(&context).unwrap();
        index.build(probe, BatchShape::Native, &context).unwrap();
        assert!(!index.matches(&timestamp, 0, BatchShape::Native, false, &context).unwrap(), "a set keeps a date apart from a zoned timestamp");
        drop((index, timestamp));
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn generic_row_key_releases_its_scratch() {
        let context = context();
        let mut fields = rtdb_storage_encoding::ordered::StructFields::new();
        fields.insert("text".into(), Value::Utf8("payload".repeat(4096)));
        let value = Value::Struct(fields);
        let (col, lease) = rtdb_columnar::pack_evaluated_column(std::slice::from_ref(&value), &context.memory).unwrap();
        let page = ColumnBatch::settled(vec![col], 1, lease).unwrap();
        let before = context.memory.used_bytes();
        let (hash, key) = Key::bind(&page, 0, BatchShape::Projected, &context, KeyHash::group(context.timezone), true).unwrap();
        assert_eq!(key.cached(0).unwrap(), &value);
        assert_eq!(hash, super::super::equality::group_hash(std::slice::from_ref(&value), context.timezone));
        assert!(context.memory.used_bytes() > before);
        drop(key);
        assert_eq!(context.memory.used_bytes(), before);
    }


    #[test]
    fn projected_row_key_admits_calendar_objects_on_an_owned_copy() {
        use rtdb_storage_encoding::calendar::{CalendarDate, CivilDate, DateUnit};

        let context = context();
        let mut fields = rtdb_storage_encoding::ordered::StructFields::new();
        fields.insert("day".into(), Value::Date(CalendarDate::new(CivilDate::from_epoch_day(7).unwrap(), DateUnit::Day)));
        let (col, lease) = rtdb_columnar::pack_evaluated_column(&[Value::Struct(fields)], &context.memory).unwrap();
        let page = ColumnBatch::settled(vec![col], 1, lease).unwrap();
        let key = Key::for_columns(&page, 0, BatchShape::Projected, &[0], &context).unwrap();
        let Some(Value::Struct(admitted)) = key.cached(0) else { panic!("Expected a struct key") };
        assert_eq!(admitted.get("day"), Some(&Value::DateDay(7)));
    }

    #[test]
    fn timestamp_keys_match_value_hashes_without_owned_values() {
        let context = context();
        let values = [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond]
            .into_iter().flat_map(|unit| [None, Some("America/New_York".into())].into_iter().map(move |timezone|
                Value::timestamp(-7 * unit.units_per_second() - 1, unit, timezone).unwrap()));
        for value in values {
            let logical = value.logical_type().maybe();
            let field = rtdb_columnar::to_field("t", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, &[value.clone(), Value::Null]).unwrap();
            let record = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
            let batch = ColumnBatch::from_funded(FundedBatch::admit_raw(record, &context.memory).unwrap(), &context.memory).unwrap();
            let Column::Arrow { array, field, logical } = &batch.columns[0] else { panic!("Expected Arrow timestamps") };
            let source = (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(batch.column_reservation(0))));
            let selected = ColumnBatch::settled(
                vec![Column::Selected(SelectedColumn::new(vec![Some(source), None], Arc::new(vec![(0, 1), (0, 0), (1, 0)])))],
                3, context.memory.reserve(4096).unwrap(),
            ).unwrap();
            for (row, value) in [Value::Null, value, Value::Null].iter().enumerate() {
                let (set, key) = Key::bind(&selected, row, BatchShape::Projected, &context, KeyHash::group(context.timezone), true).unwrap();
                assert!(key.values.is_empty());
                assert_eq!(set, super::super::equality::group_hash(std::slice::from_ref(value), context.timezone));
            }
        }
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn timestamp_keys_with_different_units_keep_the_checked_comparator() {
        let context = context();
        let timestamp = |value, unit, timezone: Option<&str>| Value::timestamp(value, unit, timezone.map(str::to_owned)).unwrap();
        const MAX_LOCAL_SECOND: i64 = 31_556_889_832_780_799;
        let (c0, l0) = rtdb_columnar::pack_evaluated_column(&[
            timestamp(1, TimeUnit::Second, Some("UTC")),
            timestamp(MAX_LOCAL_SECOND, TimeUnit::Second, None),
            timestamp(7, TimeUnit::Second, Some("Europe/Paris")),
        ], &context.memory).unwrap();
        let (c1, l1) = rtdb_columnar::pack_evaluated_column(&[
            timestamp(1000, TimeUnit::Millisecond, Some("Europe/Paris")),
            timestamp(1, TimeUnit::Nanosecond, None),
            timestamp(7, TimeUnit::Second, None),
        ], &context.memory).unwrap();
        let mut values = ColumnBatch::settled(vec![c0], 3, l0).unwrap();
        values.append_column(c1, l1, &context.memory).unwrap();
        let left = Key::for_columns(&values, 0, BatchShape::Native, &[0], &context).unwrap();
        let right = Key::for_columns(&values, 0, BatchShape::Native, &[1], &context).unwrap();
        assert_eq!(left.equal_at(&right, 0, NullEquality::Unknown, &context, None).unwrap(), Some(true));
        assert_eq!(left.hash(KeyHash::group("UTC")).unwrap(), right.hash(KeyHash::group("UTC")).unwrap());
        let left = Key::for_columns(&values, 1, BatchShape::Native, &[0], &context).unwrap();
        let right = Key::for_columns(&values, 1, BatchShape::Native, &[1], &context).unwrap();
        let scope = rtdb_budget::allocation::AllocationScope::new(&context.memory).unwrap();
        assert!(direct_key_equal(&values.columns[0], 1, &values.columns[1], 1, NullEquality::Unknown).is_none());
        let expected = rtdb_lang::sql_eq_in_timezone(
            &timestamp(MAX_LOCAL_SECOND, TimeUnit::Second, None), &timestamp(1, TimeUnit::Nanosecond, None), context.timezone, &scope,
        ).unwrap();
        assert_eq!(left.equal_at(&right, 0, NullEquality::Unknown, &context, None).unwrap(), expected);
        let left = Key::for_columns(&values, 2, BatchShape::Native, &[0], &context).unwrap();
        let right = Key::for_columns(&values, 2, BatchShape::Native, &[1], &context).unwrap();
        assert!(direct_key_equal(&values.columns[0], 2, &values.columns[1], 2, NullEquality::Unknown).is_none());
        assert_eq!(left.equal_at(&right, 0, NullEquality::Unknown, &context, None).unwrap(), Some(true));
    }

    #[test]
    fn timestamp_comparison_cache_admits_sparse_positions_and_falls_back_under_pressure() {
        let context = context();
        let value = |value| Value::instant(value, TimeUnit::Microsecond, "UTC");
        let n = 1_i64 << 55;
        let (column, lease) = rtdb_columnar::pack_evaluated_column(&[value(n), value(n + 1)], &context.memory).unwrap();
        let values = ColumnBatch::settled(vec![column], 2, lease).unwrap();
        let mut decoded = DecodedKeys::default();
        let slot = 1 << 30;
        let before = context.memory.used_bytes();
        let pressure = context.memory.reserve(context.memory.available_bytes()).unwrap();
        assert!(decoded.get(slot, values.columns.iter().map(Some), 0, true, &context.memory).unwrap().is_none());
        assert!(decoded.keys.is_empty());
        assert!(decoded.charge.is_none());
        drop(pressure);

        let Some(Decoded::Scalars(stored)) = decoded.get(slot, values.columns.iter().map(Some), 0, true, &context.memory).unwrap() else {
            panic!("Expected a cached timestamp key");
        };
        for (row, equal) in [true, false].into_iter().enumerate() {
            let key = Key::bind(&values, row, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap().1;
            assert_eq!(decoded_equal(key.direct_parts(), stored, NullEquality::Grouped), Some(equal));
        }
        assert_eq!(decoded.keys.len(), 1);
        drop(decoded);
        assert_eq!(context.memory.used_bytes(), before);
    }

    #[test]
    fn decoded_keys_compare_as_the_column_keys_they_copy() {
        let stored = [OwnedScalar::Signed(1), OwnedScalar::Text("a".into()), OwnedScalar::Null];
        let parts = |keys: &[ScalarKey<'static>]| keys.to_vec().into_iter().map(|key| Some(DirectKey::Scalar(key)));
        assert_eq!(decoded_equal(parts(&[ScalarKey::Float(1.0), ScalarKey::Keyword("a"), ScalarKey::Null]), &stored, NullEquality::Grouped),
            Some(ScalarKey::Float(1.0).equal(ScalarKey::Signed(1)) == Some(true) && ScalarKey::Keyword("a").equal(ScalarKey::Text("a")) == Some(true)));
        assert_eq!(decoded_equal(parts(&[ScalarKey::Signed(2), ScalarKey::Text("a"), ScalarKey::Null]), &stored, NullEquality::Grouped), Some(false));
        assert_eq!(decoded_equal(parts(&[ScalarKey::Signed(1), ScalarKey::Text("a"), ScalarKey::Signed(0)]), &stored, NullEquality::Grouped), Some(false), "null differs from a value");
        assert_eq!(decoded_equal(parts(&[ScalarKey::Signed(1)]), &stored, NullEquality::Grouped), None, "a different width takes the general comparison");
        assert_eq!(decoded_equal(parts(&[ScalarKey::Uri("https://example.com"), ScalarKey::Text("a"), ScalarKey::Null]), &stored, NullEquality::Grouped), None);
        assert!(OwnedScalar::payload_bytes(DirectKey::Scalar(ScalarKey::Uri("https://example.com"))).is_none());
    }

    #[test]
    fn arrow_set_index_preserves_collision_order_and_all_multiplicities() {
        let context = context();
        let n = 1_i64 << 55;
        let right = batch(
            Arc::new(Int64Array::from(vec![
                Some(n),
                Some(n + 1),
                Some(n),
                Some(5),
                None,
            ])),
            vec![Some("same"), Some("same"), Some("same"), None, Some("null")],
            &context,
        );
        let (first, key) = Key::bind(&right, 0, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
        let (second, _) = Key::bind(&right, 1, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
        assert!(key.values.is_empty());
        assert_eq!(first, second);
        let mut index = BatchKeyIndex::new(&context).unwrap();
        index.build(right, BatchShape::Native, &context).unwrap();
        let left = batch(
            Arc::new(Int64Array::from(vec![n, n, n, n + 1, n + 1])),
            vec![Some("same"); 5],
            &context,
        );
        let matched: Vec<_> = (0..left.len)
            .map(|row| index.matches(&left, row, BatchShape::Native, true, &context).unwrap())
            .collect();
        assert_eq!(matched, [true, true, false, true, false]);
        let narrow = batch(
            Arc::new(Int32Array::from(vec![Some(5), None])),
            vec![None, Some("null")],
            &context,
        );
        for row in 0..narrow.len {
            assert!(index.matches(&narrow, row, BatchShape::Native, false, &context).unwrap());
        }
        drop((index, left, narrow));
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn distinct_shares_the_buffers_of_an_all_unique_binary_batch() {
        use arrow_array::BinaryArray;

        let context = context();
        let values: Vec<_> = (0..16).map(|value| vec![value; 32_768]).collect();
        let array = BinaryArray::from_iter_values(values.iter().map(Vec::as_slice));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "data",
            DataType::Binary,
            false,
        )]));
        let input = RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap();
        let input =
            ColumnBatch::from_funded(FundedBatch::admit_raw(input, &context.memory).unwrap(), &context.memory).unwrap();
        let mut index = BatchKeyIndex::new(&context).unwrap();
        let selection = PredicateSelection::build(input.len, &context.memory, |bits| {
            index.distinct(
                &input,
                BatchShape::Native,
                bits,
                &context,
                &rtdb_plan::Schema::default(),
                |_, _| Ok(true),
            )
        }).unwrap();
        assert!((0..input.len).all(|row| selection.contains(row)));
        let [Column::Arrow { array: retained, .. }] = index.batches[0].0.columns.as_slice() else {
            panic!("Expected an Arrow key page");
        };
        let [Column::Arrow { array: source, .. }] = input.columns.as_slice() else {
            panic!("Expected an Arrow input page");
        };
        assert!(Arc::ptr_eq(retained, source));
        drop((input, selection));
        assert!(context.memory.used_bytes() < 600 * 1024);
        drop(index);
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn distinct_key_span_shares_proportionate_backing() {
        let context = context();
        let input = batch(
            Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
            vec![None, Some("one"), Some("two"), None],
            &context,
        );
        let data = |array: &dyn Array| array.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ptr();
        let (source, _, _, _) = input.columns[0].arrow_cell(0).unwrap().unwrap();
        let ptr = data(source).wrapping_add(1);
        let keys = select_keys(&input, &[(0, 1), (0, 2)], &context.memory).unwrap();
        drop(input);
        let (retained, _, _, _) = keys.columns[0].arrow_cell(0).unwrap().unwrap();
        assert_eq!(data(retained), ptr);
        assert_eq!(keys.columns[0].value(0).unwrap(), Value::I64(1));
        assert_eq!(keys.columns[1].value(1).unwrap(), Value::Utf8("two".into()));
        drop(keys);
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn distinct_key_span_detaches_even_a_full_page_with_oversized_backing() {
        let context = context();
        let large = "x".repeat(1 << 16);
        let input = batch(
            Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
            vec![Some(large.as_str()), Some("a"), Some("b"), Some(large.as_str())],
            &context,
        ).slice(1, 2, &context.memory).unwrap();
        let keys = select_keys(&input, &[(0, 0), (0, 1)], &context.memory).unwrap();
        drop(input);
        assert!(context.memory.used_bytes() < large.len());
        assert_eq!(keys.columns[0].value(0).unwrap(), Value::I64(1));
        assert_eq!(keys.columns[1].value(1).unwrap(), Value::Utf8("b".into()));
        drop(keys);
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn distinct_keeps_one_zero_column_row_across_pages() {
        let context = context();
        let mut index = BatchKeyIndex::new(&context).unwrap();
        let decide = |index: &mut BatchKeyIndex, input: &ColumnBatch| {
            PredicateSelection::build(input.len, &context.memory, |bits| {
                index.distinct(input, BatchShape::Native, bits, &context, &rtdb_plan::Schema::default(), |_, _| Ok(true))
            }).unwrap()
        };
        let input = ColumnBatch::settled(vec![], 9, context.memory.reserve(256).unwrap()).unwrap();
        let selection = decide(&mut index, &input);
        assert!(selection.contains(0));
        assert!((1..input.len).all(|row| !selection.contains(row)));
        let output = input.select_predicate(&selection, &context.memory).unwrap();
        assert_eq!(output.len, 1);
        assert!(output.columns.is_empty());
        assert!(decide(&mut index, &output).is_empty());
        drop((index, output, selection));
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn a_failed_build_restores_positions_chains_and_admission() {
        let context = context();
        let page = |values: Vec<Value>| {
            let len = values.len();
            let (col, lease) = rtdb_columnar::pack_evaluated_column(&values, &context.memory).unwrap();
            ColumnBatch::settled(vec![col], len, lease).unwrap()
        };
        let probe = page(vec![Value::I64(1), Value::I64(2)]);
        for spare in [false, true] {
            let mut index = BatchKeyIndex::groups(&context).unwrap();
            index.build(page(vec![Value::I64(1); 4]), BatchShape::Native, &context).unwrap();
            if spare {
                index.build(page(vec![Value::I64(3)]), BatchShape::Native, &context).unwrap();
            }
            let before = index.len();
            assert!(index.matches(&probe, 0, BatchShape::Native, true, &context).unwrap());
            let bytes = context.memory.used_bytes();
            let rejected = page(vec![Value::I64(1), Value::I64(2), Value::I64(3)]);
            let injected = super::hash_failure::fail_after(2);
            assert_eq!(index.build(rejected, BatchShape::Native, &context).unwrap_err().code.name, super::hash_failure::CODE);
            drop(injected);
            assert_eq!(index.len(), before);
            assert_eq!(context.memory.used_bytes(), bytes);

            assert!(!index.matches(&probe, 1, BatchShape::Native, false, &context).unwrap());
            index.build(page(vec![Value::I64(1)]), BatchShape::Native, &context).unwrap();
            for _ in 0..4 {
                assert!(index.matches(&probe, 0, BatchShape::Native, true, &context).unwrap());
            }
            assert!(!index.matches(&probe, 0, BatchShape::Native, true, &context).unwrap());
        }
        drop(probe);
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn direct_key_candidates_preserve_scalar_uri_preflight_on_hash_collisions() {
        use arrow_array::BinaryArray;
        use rtdb_storage_encoding::value::Value;

        let context = context();
        let n = 1_i64 << 55;
        let binary = [37, 123, 18, 74];
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, false),
            Field::new("c", DataType::Binary, false),
        ]));
        let left = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![n])),
                Arc::new(StringArray::from(vec!["https://a.example/"])),
                Arc::new(BinaryArray::from_iter_values([binary])),
            ],
        )
        .unwrap();
        let left =
            ColumnBatch::from_funded(FundedBatch::admit_raw(left, &context.memory).unwrap(), &context.memory).unwrap();
        let right = ColumnBatch::from_rows(
            &[vec![Value::I64(n + 1), Value::Uri("https://a.example/".into()), Value::F16(0)]],
            &context.memory,
        ).unwrap();
        let (left_hash, _) = Key::bind(&left, 0, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
        let mut index = BatchKeyIndex::new(&context).unwrap();
        // Force a bucket collision independently of the hash encoding of each type.
        index.append(right, BatchShape::Native, &[left_hash]).unwrap();
        let matched = index.matches(&left, 0, BatchShape::Native, true, &context);
        assert!(!matches!(matched, Ok(true)), "rows that differ in `a` never match despite colliding hashes");
    }

    #[test]
    fn composite_keys_decode_only_the_column_that_needs_scalar_semantics() {
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

        let context = context();
        let vector = |value| Value::list(vec![value]);
        let left = [Value::IntervalYearMonth(3), vector(Value::F32(-0.0))];
        let right = [Value::IntervalYearMonth(3), vector(Value::F64(-0.0))];
        let batch = |values: &[Value]| {
            let types = [values[0].logical_type(), LogicalType::list(LogicalType::from_legs([
                LogicalType::Scalar(ScalarType::F32), LogicalType::Null, LogicalType::Scalar(ScalarType::F64),
            ]))];
            let fields = types.iter().enumerate().map(|(i, ty)| rtdb_columnar::to_field(&format!("k{i}"), ty).unwrap()).collect::<Vec<_>>();
            let arrays = types.iter().zip(values).map(|(ty, value)| rtdb_columnar::copy_array(ty, std::slice::from_ref(value)).unwrap()).collect();
            ColumnBatch::from_funded(FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap(), &context.memory).unwrap(), &context.memory).unwrap()
        };
        let left_batch = batch(&left);
        let right_batch = batch(&right);
        assert!(KeyColumns::from(&left_batch).bind_typed(&context).unwrap().is_none());
        let (hash, key) = Key::bind(&left_batch, 0, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
        assert_eq!(key.values.len(), 1);
        assert_eq!(key.cached(0), Some(&left[0]));
        assert_eq!(hash, super::super::equality::group_hash(&left, context.timezone));
        assert_eq!(hash, super::super::equality::group_hash(&right, context.timezone));
        let mut index = BatchKeyIndex::new(&context).unwrap();
        index.build(left_batch, BatchShape::Native, &context).unwrap();
        assert!(index.matches(&right_batch, 0, BatchShape::Native, true, &context).unwrap());
        assert!(!index.matches(&right_batch, 0, BatchShape::Native, true, &context).unwrap());

        let join = Key::for_columns(&right_batch, 0, BatchShape::Native, &[0, 1], &context).unwrap();
        assert_eq!(join.values.len(), 1);
        assert_eq!(join.cached(0), Some(&right[0]));
        assert!(matches!(join.direct(1), Some(DirectKey::FloatList(_))));
    }

    #[test]
    fn selected_uri_alias_keys_borrow_the_text_and_meet_by_uri_equality() {
        use arrow_array::{Array, UnionArray};
        use arrow_schema::UnionFields;
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

        let context = context();
        let uri = LogicalType::Scalar(ScalarType::Uri);
        let texts = ["http://EXAMPLE.com/a%2f", "http://example.com/a%2F"];
        let fields = UnionFields::try_new([0, 1], [
            Field::new("uri", DataType::Utf8, false),
            rtdb_columnar::to_field("unused", &uri).unwrap(),
        ]).unwrap();
        let array = Arc::new(UnionArray::try_new(fields, vec![0_i8, 0].into(), Some(vec![0_i32, 1].into()), vec![
            Arc::new(StringArray::from(Vec::from(texts))),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ]).unwrap());
        let field = Arc::new(Field::new("key", array.data_type().clone(), false));
        let logical = rtdb_columnar::from_field(&field).unwrap();
        let reservation = context.memory.reserve(array.get_array_memory_size() + 4096).unwrap();
        let batch = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(logical) }], 2, reservation).unwrap();
        let (hash, first) = Key::bind(&batch, 0, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
        let (_, second) = Key::bind(&batch, 1, BatchShape::Native, &context, KeyHash::group(context.timezone), true).unwrap();
        let expected = [Value::Uri(texts[0].into())];
        assert!(first.values.is_empty());
        assert!(second.values.is_empty());
        assert_eq!(hash, super::super::equality::group_hash(&expected, context.timezone));
        assert_eq!(first.equal_at(&second, 0, NullEquality::Unknown, &context, None).unwrap(), Some(true));
        assert!(first.equals(ArrowKey { columns: &batch.columns, row: 1, shape: BatchShape::Native }, None, KeyHash::group(context.timezone), &context).unwrap());
        let seed = rtdb_keys::memory::stats_seed();
        assert_eq!(direct_bloom_hashes(&batch.columns[0], 0, seed).unwrap().hashes, (
            rtdb_columnar::hash_value(&expected[0], seed.bloom.0).unwrap(),
            rtdb_columnar::hash_value_murmur3(&expected[0], seed.bloom.1).unwrap(),
        ));
    }

}

/// The hash a grouping spill partitions its rows by, so that one partition holds every row of a group.
pub(crate) fn partition_hashes(
    batch: &ColumnBatch, positions: Option<&[usize]>, shape: BatchShape, hashes: &mut [u32], work: &dyn KeyWork,
) -> Result<()> {
    let columns = KeyColumns { batch, positions };
    let hashing = KeyHash::group(work.timezone());
    if let Some(keys) = columns.bind_typed(work)? {
        return keys.hash_into(hashes, work, hashing);
    }
    for (row, hash) in hashes.iter_mut().enumerate() {
        work.check_cancelled_at(row)?;
        *hash = Key::bind(columns, row, shape, work, hashing, true)?.0;
    }
    Ok(())
}
