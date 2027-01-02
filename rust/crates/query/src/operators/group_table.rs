//! Numbering the keys of a `GROUP BY` or a window partition in first-seen order.
//!
//! [`GroupTable`] numbers the distinct keys in the order in which it first meets them. [`Keys`] keeps the keys of one type
//! flat, and [`Groups`] finds a key through a [`SlotTable`] whose cells name group numbers. Both are generic, so a search
//! for one integer is a loop over integers with slots of four bytes, and the table is chosen once for a batch and not for
//! each row.

use std::sync::Arc;

use arrow_array::types::{
    ArrowTimestampType, Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow_array::{Array, ArrayRef, BooleanArray, PrimitiveArray, StringArray};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_budget::paid::PaidVec;
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_plan::Schema;
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::{LogicalType, ScalarType, TimeUnit}};

use super::flat_keys::{HashedPlace, KeyCell, KeyColumn, KeyKind, KeyView, Place, SourceReaders};
use super::group_order::{Numbers, Refused};
use super::keys::{BatchKeyIndex, KeyColumns, KeyWork};
use super::BatchShape;
use super::group_table_step::{self, FlatKeyTag, GroupLayoutKind, SlotStoreOutcome};
use super::invalid;
use super::reduction::without_nullability;
use super::slot_table::{SlotTable, Vacancy, joined_hash, slot_hash, word_hash};
use super::errors::agg_size_error;

/// The keys of the groups by group number, and how a slot stands for one. A key here is never NULL.
trait Keys {
    type Key<'k>: Copy;
    type Cell: Copy;
    fn hash(key: Self::Key<'_>) -> u32;
    fn cell(hash: u32, group: Place) -> Self::Cell;
    fn group(cell: Self::Cell) -> Place;
    /// Whether `cell` stands for `key`, whose hash is `hash`.
    fn is(&self, cell: Self::Cell, hash: u32, key: Self::Key<'_>) -> bool;
    /// The hash of the key that `cell` stands for.
    fn hash_of(&self, cell: Self::Cell) -> u32;
    fn key(&self, group: usize) -> Self::Key<'_>;
    /// Keeps the key of the next group, or a filler for the NULL group.
    fn push(&mut self, key: Option<Self::Key<'_>>) -> Result<()>;
    fn retained_bytes(&self) -> usize;
}

#[derive(Default)]
struct Integers(Vec<i64>);

#[allow(clippy::indexing_slicing, reason = "Every group number is below the number of pushed keys.")]
impl Keys for Integers {
    type Key<'k> = i64;
    type Cell = Place;
    #[inline]
    fn hash(key: i64) -> u32 { slot_hash(word_hash(key as u64)) }
    #[inline]
    fn cell(_: u32, group: Place) -> Place { group }
    #[inline]
    fn group(cell: Place) -> Place { cell }
    #[inline]
    fn is(&self, cell: Place, _: u32, key: i64) -> bool { self.0[cell.number()] == key }
    #[inline]
    fn hash_of(&self, cell: Place) -> u32 { Self::hash(self.0[cell.number()]) }
    fn key(&self, group: usize) -> i64 { self.0[group] }
    fn push(&mut self, key: Option<i64>) -> Result<()> {
        self.0.push(key.unwrap_or(0));
        Ok(())
    }
    fn retained_bytes(&self) -> usize { self.0.capacity().saturating_mul(size_of::<i64>()) }
}

struct Texts {
    bytes: Vec<u8>,
    offsets: Vec<i32>,
}

impl Default for Texts {
    fn default() -> Self { Self { bytes: Vec::new(), offsets: vec![0] } }
}

#[inline(always)]
fn fast_text_hash(bytes: &[u8]) -> u32 {
    const K: u64 = 0x517c_c1b7_2722_0a95;
    let mut h = (bytes.len() as u64).wrapping_mul(K) ^ 0x9e37_79b9_7f4a_7c15;
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        if let Ok(arr) = <[u8; 8]>::try_from(chunk) {
            h = (h.rotate_left(5) ^ u64::from_le_bytes(arr)).wrapping_mul(K);
        }
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        let mut tail = 0u64;
        for (shift, &byte) in rem.iter().enumerate() {
            tail |= (byte as u64) << (shift * 8);
        }
        h = (h.rotate_left(5) ^ tail).wrapping_mul(K);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    slot_hash(h)
}

#[inline(always)]
fn fast_bytes_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    if let (Ok(x), Ok(y)) = (<[u8; 8]>::try_from(a), <[u8; 8]>::try_from(b)) {
        return u64::from_ne_bytes(x) == u64::from_ne_bytes(y);
    }
    if a.len() <= 16 {
        return a.iter().zip(b).all(|(x, y)| x == y);
    }
    a == b
}

#[allow(clippy::indexing_slicing, reason = "Every group number is below the number of pushed keys.")]
impl Keys for Texts {
    type Key<'k> = &'k [u8];
    type Cell = HashedPlace;
    #[inline(always)]
    fn hash(key: &[u8]) -> u32 { fast_text_hash(key) }
    #[inline(always)]
    fn cell(hash: u32, place: Place) -> HashedPlace { HashedPlace { hash, place } }
    #[inline(always)]
    fn group(cell: HashedPlace) -> Place { cell.place }
    #[inline(always)]
    fn is(&self, cell: HashedPlace, hash: u32, key: &[u8]) -> bool {
        cell.hash == hash
            && group_table_step::hashed_key_matches(cell.hash, hash, fast_bytes_eq(self.key(cell.place.number()), key))
    }
    #[inline(always)]
    fn hash_of(&self, cell: HashedPlace) -> u32 { cell.hash }
    #[inline(always)]
    fn key(&self, group: usize) -> &[u8] { &self.bytes[self.offsets[group] as usize..self.offsets[group + 1] as usize] }
    fn push(&mut self, key: Option<&[u8]>) -> Result<()> {
        let text = key.unwrap_or(&[]);
        let end = group_table_step::text_offset_end(self.bytes.len(), text.len()).ok_or_else(agg_size_error)?;
        self.bytes.extend_from_slice(text);
        self.offsets.push(end);
        Ok(())
    }
    fn retained_bytes(&self) -> usize {
        self.bytes.capacity().saturating_add(self.offsets.capacity().saturating_mul(size_of::<i32>()))
    }
}

/// One key column in group order, with an Arrow validity bitmap only after the first NULL.
enum KeyStore {
    Integers { cells: Integers, present: NullBufferBuilder },
    Bools(Vec<Option<bool>>),
    Texts { cells: Texts, present: NullBufferBuilder },
}

fn flat_key_tag(kind: KeyKind) -> FlatKeyTag {
    match kind {
        KeyKind::I64 => FlatKeyTag::I64,
        KeyKind::Instant(_) => FlatKeyTag::Instant,
        KeyKind::Bool => FlatKeyTag::Bool,
        KeyKind::Utf8 => FlatKeyTag::Utf8,
        KeyKind::Binary => FlatKeyTag::Binary,
    }
}

impl KeyStore {
    /// `None` for a kind that this table does not group.
    fn new(kind: KeyKind) -> Option<Self> {
        if !group_table_step::key_store_supported(flat_key_tag(kind)) { return None; }
        match kind {
            KeyKind::I64 | KeyKind::Instant(_) =>
                Some(Self::Integers { cells: Integers::default(), present: NullBufferBuilder::new(0) }),
            KeyKind::Bool => Some(Self::Bools(Vec::new())),
            KeyKind::Utf8 => Some(Self::Texts { cells: Texts::default(), present: NullBufferBuilder::new(0) }),
            KeyKind::Binary => None,
        }
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "Every group number is below the number of pushed keys.")]
    fn cell(&self, group: usize) -> KeyCell<'_> {
        match self {
            Self::Integers { cells, present } if present.is_valid(group) => KeyCell::I64(cells.key(group)),
            Self::Bools(cells) => cells[group].map_or(KeyCell::Null, KeyCell::Bool),
            Self::Texts { cells, present } if present.is_valid(group) => KeyCell::Bytes(cells.key(group)),
            Self::Integers { .. } | Self::Texts { .. } => KeyCell::Null,
        }
    }

    fn push(&mut self, cell: KeyCell<'_>) -> Result<()> {
        match (self, cell) {
            (Self::Integers { cells, present }, KeyCell::I64(value)) => {
                cells.push(Some(value))?;
                present.append_non_null();
            }
            (Self::Integers { cells, present }, KeyCell::Null) => {
                cells.push(None)?;
                present.append_null();
            }
            (Self::Bools(cells), KeyCell::Bool(value)) => cells.push(Some(value)),
            (Self::Bools(cells), KeyCell::Null) => cells.push(None),
            (Self::Texts { cells, present }, KeyCell::Bytes(text)) => {
                cells.push(Some(text))?;
                present.append_non_null();
            }
            (Self::Texts { cells, present }, KeyCell::Null) => {
                cells.push(None)?;
                present.append_null();
            }
            _ => return Err(super::broken("A group key has another kind than its column")),
        }
        Ok(())
    }

    fn retained_bytes(&self) -> usize {
        match self {
            Self::Integers { cells, present } => cells.retained_bytes().saturating_add(present.allocated_size()),
            Self::Bools(cells) => cells.capacity().saturating_mul(size_of::<Option<bool>>()),
            Self::Texts { cells, present } => cells.retained_bytes().saturating_add(present.allocated_size()),
        }
    }

    fn into_column(self, name: &str, declared: &LogicalType) -> Result<Column> {
        let base = without_nullability(declared);
        let (array, has_nulls): (ArrayRef, bool) = match self {
            Self::Integers { cells: Integers(values), present } => {
                let nulls = present.build();
                let has_nulls = nulls.is_some();
                let array: ArrayRef = match base {
                    LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(zone) }) =>
                        instants(*unit, values, nulls, zone),
                    _ => Arc::new(PrimitiveArray::<Int64Type>::new(ScalarBuffer::from(values), nulls)),
                };
                (array, has_nulls)
            }
            Self::Bools(values) => {
                let nulls = some_null(values.iter().map(Option::is_some).collect());
                let has_nulls = nulls.is_some();
                let bits: BooleanBuffer = values.iter().map(|value| *value == Some(true)).collect();
                (Arc::new(BooleanArray::new(bits, nulls)), has_nulls)
            }
            Self::Texts { cells: Texts { bytes, offsets }, present } => {
                let nulls = present.build();
                let has_nulls = nulls.is_some();
                let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
                (Arc::new(StringArray::new(offsets, Buffer::from_vec(bytes), nulls)), has_nulls)
            }
        };
        let logical = if has_nulls { declared.clone().maybe() } else { base.clone() };
        let field = Arc::new(rtdb_columnar::to_field(name, &logical)?);
        Ok(Column::Arrow { array, field, logical: Some(logical) })
    }
}

type GroupColumn<'a> = KeyView<'a, KeyColumn<'a>>;

/// The key of a row over several columns. A NULL cell is a part like any other.
#[derive(Clone, Copy)]
enum RowKey<'k> {
    Batch(&'k [GroupColumn<'k>], usize),
    Held(&'k [KeyStore], usize),
}

impl<'k> RowKey<'k> {
    #[inline]
    #[allow(clippy::indexing_slicing, reason = "The keys of one table all have its key columns.")]
    fn cell(self, column: usize) -> KeyCell<'k> {
        match self {
            Self::Batch(columns, row) => columns[column].cell(row),
            Self::Held(columns, group) => columns[column].cell(group),
        }
    }

    fn width(self) -> usize {
        match self {
            Self::Batch(columns, _) => columns.len(),
            Self::Held(columns, _) => columns.len(),
        }
    }
}

struct Rows(Vec<KeyStore>);

impl Keys for Rows {
    type Key<'k> = RowKey<'k>;
    type Cell = HashedPlace;
    #[inline]
    fn hash(key: RowKey<'_>) -> u32 {
        slot_hash((0..key.width()).fold(0, |hash, column| joined_hash(hash, key.cell(column).hash())))
    }
    #[inline]
    fn cell(hash: u32, place: Place) -> HashedPlace { HashedPlace { hash, place } }
    #[inline]
    fn group(cell: HashedPlace) -> Place { cell.place }
    #[inline]
    fn is(&self, cell: HashedPlace, hash: u32, key: RowKey<'_>) -> bool {
        cell.hash == hash
            && self.0.iter().enumerate().all(|(column, held)| held.cell(cell.place.number()) == key.cell(column))
    }
    #[inline]
    fn hash_of(&self, cell: HashedPlace) -> u32 { cell.hash }
    fn key(&self, group: usize) -> RowKey<'_> { RowKey::Held(&self.0, group) }
    fn push(&mut self, key: Option<RowKey<'_>>) -> Result<()> {
        let key = key.ok_or_else(|| super::broken("A key of several columns is NULL as a whole"))?;
        self.0.iter_mut().enumerate().try_for_each(|(column, held)| held.push(key.cell(column)))
    }
    fn retained_bytes(&self) -> usize { self.0.iter().map(KeyStore::retained_bytes).fold(0, usize::saturating_add) }
}

/// Numbers keys in the order in which it takes them.
trait Numbering {
    type Key<'k>: Copy;
    /// Where the search for a new key ended.
    type Free;
    fn len(&self) -> usize;
    fn find(&self, key: Self::Key<'_>) -> std::result::Result<Place, Self::Free>;
    /// Takes `key` as the next group, after [`Self::find`] has not found it.
    fn insert(&mut self, free: Self::Free, key: Self::Key<'_>, memory: &Arc<MemoryBudget>) -> Result<usize>;

    fn place(&mut self, key: Self::Key<'_>, memory: &Arc<MemoryBudget>) -> Result<usize> {
        match self.find(key) {
            Ok(group) => Ok(group.number()),
            Err(free) => self.insert(free, key, memory),
        }
    }
}

/// The place of a new key.
fn next_group(numbers: &mut Numbers, is_null: bool) -> Result<Place> {
    let group = numbers.next(is_null).map_err(|refused| match refused {
        Refused::Full => invalid(super::errors::GROUP_COUNT, "Aggregate group count exceeds the reference vector limit"),
        Refused::SecondNull => super::broken("NULL is a new key a second time"),
    })?;
    Place::new(group).ok_or_else(agg_size_error)
}

/// The groups of keys of one type. The NULL group needs no slot.
struct Groups<K: Keys> {
    keys: K,
    numbers: Numbers,
    slots: SlotTable<K::Cell>,
}

impl<K: Keys> Groups<K> {
    fn new(keys: K) -> Self { Self { keys, numbers: Numbers::new(), slots: SlotTable::new() } }

    fn retained_bytes(&self) -> usize {
        self.keys.retained_bytes().saturating_add(self.slots.slots().saturating_mul(size_of::<Option<K::Cell>>()))
    }

    fn key(&self, group: usize) -> Option<K::Key<'_>> {
        self.numbers.has_value(group).then(|| self.keys.key(group))
    }

    /// A single key can have at most one NULL group.
    fn into_cells(self) -> (K, NullBufferBuilder) {
        drop(self.slots);
        let len = self.numbers.len();
        let mut present = NullBufferBuilder::new(len);
        if let Some((before, after)) = group_table_step::non_null_runs(len, self.numbers.null()) {
            present.append_n_non_nulls(before);
            present.append_null();
            present.append_n_non_nulls(after);
        } else {
            present.append_n_non_nulls(len);
        }
        (self.keys, present)
    }
}

impl<K: Keys> Numbering for Groups<K> {
    type Key<'k> = Option<K::Key<'k>>;
    /// `None` for the NULL key.
    type Free = Option<Vacancy>;

    fn len(&self) -> usize { self.numbers.len() }

    #[inline(always)]
    fn find(&self, key: Option<K::Key<'_>>) -> std::result::Result<Place, Option<Vacancy>> {
        let Some(key) = key else { return self.numbers.null().and_then(Place::new).ok_or(None) };
        let hash = K::hash(key);
        self.slots.find(hash, |cell| self.keys.is(cell, hash, key)).map(K::group).map_err(Some)
    }

    fn insert(&mut self, free: Option<Vacancy>, key: Option<K::Key<'_>>, memory: &Arc<MemoryBudget>) -> Result<usize> {
        let group = next_group(&mut self.numbers, free.is_none())?;
        self.keys.push(key)?;
        if let Some(vacancy) = free {
            let cell = K::cell(vacancy.hash(), group);
            let stored = self.slots.store(vacancy, cell);
            match group_table_step::slot_store_outcome(stored, self.slots.crowded()) {
                SlotStoreOutcome::Conflict => return Err(super::broken("The slot of a new group is taken")),
                SlotStoreOutcome::Stored => {}
                SlotStoreOutcome::StoredAndGrow => {
                    let wide = group_table_step::doubled_slots_bytes(self.slots.slots(), size_of::<Option<K::Cell>>());
                    let _wide = memory.reserve(wide)?;
                    self.slots = self.slots.doubled(|cell| self.keys.hash_of(cell)).ok_or_else(agg_size_error)?;
                }
            }
        }
        Ok(group.number())
    }
}

/// The at most three groups of a boolean key, found by the key itself.
#[derive(Default)]
struct BoolGroups {
    /// The groups of false, true and NULL.
    groups: [Option<Place>; 3],
    numbers: Numbers,
    keys: Vec<Option<bool>>,
}

#[allow(clippy::indexing_slicing, reason = "The three slots are false, true and NULL.")]
impl Numbering for BoolGroups {
    type Key<'k> = Option<bool>;
    type Free = ();

    fn len(&self) -> usize { self.numbers.len() }

    #[inline]
    fn find(&self, key: Option<bool>) -> std::result::Result<Place, ()> {
        self.groups[group_table_step::bool_group_slot(key)].ok_or(())
    }

    fn insert(&mut self, (): (), key: Option<bool>, _: &Arc<MemoryBudget>) -> Result<usize> {
        let group = next_group(&mut self.numbers, key.is_none())?;
        self.keys.push(key);
        self.groups[group_table_step::bool_group_slot(key)] = Some(group);
        Ok(group.number())
    }
}

/// The groups of each key type, chosen when the table is made.
enum KeyGroups {
    Integers(Groups<Integers>, Box<[IntCacheEntry; L1_CACHE_SLOTS]>),
    Bools(BoolGroups),
    Texts(Groups<Texts>, Box<[ShortTextCacheEntry; L1_CACHE_SLOTS]>),
    Rows(Groups<Rows>),
}

fn some_null(nulls: NullBuffer) -> Option<NullBuffer> {
    group_table_step::has_any_nulls(nulls.null_count()).then_some(nulls)
}

fn instants(unit: TimeUnit, values: Vec<i64>, nulls: Option<NullBuffer>, zone: &str) -> ArrayRef {
    fn of<T: ArrowTimestampType>(values: Vec<i64>, nulls: Option<NullBuffer>, zone: &str) -> ArrayRef {
        Arc::new(PrimitiveArray::<T>::new(ScalarBuffer::from(values), nulls).with_timezone(zone))
    }
    match unit {
        TimeUnit::Second => of::<TimestampSecondType>(values, nulls, zone),
        TimeUnit::Millisecond => of::<TimestampMillisecondType>(values, nulls, zone),
        TimeUnit::Microsecond => of::<TimestampMicrosecondType>(values, nulls, zone),
        TimeUnit::Nanosecond => of::<TimestampNanosecondType>(values, nulls, zone),
    }
}

/// A batch that cannot bind as flat keys switches the stream to general grouping.
/// Transferring the distinct keys in order preserves all numbers already handed out.
pub(super) enum GroupIndex {
    Vectorized(GroupTable),
    General(BatchKeyIndex),
}

impl GroupIndex {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Vectorized(table) => table.len(),
            Self::General(index) => index.len(),
        }
    }

    pub(super) fn start(schema: &Schema, context: &dyn KeyWork) -> Result<Self> {
        Ok(match GroupTable::try_new(schema, context.memory())? {
            Some(table) => Self::Vectorized(table),
            None => Self::General(BatchKeyIndex::groups(context)?),
        })
    }

    pub(super) fn admit(
        &mut self, batch: &ColumnBatch, positions: &[usize], schema: &Schema, shape: BatchShape, context: &impl KeyWork,
        mut admit_row: impl FnMut(usize, usize, bool) -> Result<bool>,
    ) -> Result<()> {
        use group_table_step::Admission;
        let flat = match self {
            Self::Vectorized(table) => Some(table.try_admit_batch(batch, positions, context, &mut admit_row)?),
            Self::General(_) => None,
        };
        let prior = match group_table_step::admission(flat) {
            Admission::Complete => return Ok(()),
            Admission::Transfer => {
                let old = std::mem::replace(self, Self::General(BatchKeyIndex::groups(context)?));
                old.finish(schema, positions.len(), context)?
            }
            Admission::General => None,
        };
        let Self::General(index) = self else { return Err(super::broken("Group keys did not switch to general storage")); };
        if let Some(keys) = prior {
            index.identify(&keys, BatchShape::Native, context, schema, |_, _, _| Ok(()))?;
        }
        index.admit_groups(KeyColumns::projection(batch, positions), shape, context, schema, admit_row)
    }

    pub(super) fn finish(self, schema: &Schema, width: usize, context: &dyn KeyWork) -> Result<Option<ColumnBatch>> {
        match self {
            Self::Vectorized(table) => table.into_group_keys(schema),
            Self::General(index) => index.into_group_keys(width, context),
        }
    }
}

/// Distinct keys, numbered in first-seen order and charged to a [`MemoryBudget`].
pub(crate) struct GroupTable {
    kinds: Vec<KeyKind>,
    groups: KeyGroups,
    memory: Arc<MemoryBudget>,
    reservation: Arc<MemoryReservation>,
}

impl GroupTable {
    /// `None` unless every key column has a flat kind and the budget holds an empty table.
    pub(crate) fn try_new(key_schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let kinds: Option<Vec<KeyKind>> = key_schema.fields().iter().map(|field| KeyKind::of(&field.data_type)).collect();
        match kinds {
            Some(kinds) if !kinds.is_empty() => Ok(Self::of_kinds(kinds, memory)),
            _ => Ok(None),
        }
    }

    pub(crate) fn new_empty_like(&self) -> Option<Self> { Self::of_kinds(self.kinds.clone(), &self.memory) }

    fn of_kinds(kinds: Vec<KeyKind>, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let first = flat_key_tag(*kinds.first()?);
        let groups = match group_table_step::choose_group_layout(kinds.len(), first) {
            GroupLayoutKind::Integers => KeyGroups::Integers(Groups::new(Integers::default()), Box::new([IntCacheEntry::EMPTY; L1_CACHE_SLOTS])),
            GroupLayoutKind::Bools => KeyGroups::Bools(BoolGroups::default()),
            GroupLayoutKind::Texts => KeyGroups::Texts(Groups::new(Texts::default()), Box::new([ShortTextCacheEntry::EMPTY; L1_CACHE_SLOTS])),
            GroupLayoutKind::Rows => KeyGroups::Rows(Groups::new(Rows(
                kinds.iter().copied().map(KeyStore::new).collect::<Option<_>>()?,
            ))),
        };
        let reservation = memory.try_reserve(groups.retained_bytes())?;
        Some(Self { kinds, groups, memory: Arc::clone(memory), reservation })
    }

    pub(crate) fn len(&self) -> usize {
        match &self.groups {
            KeyGroups::Integers(groups, _) => groups.len(),
            KeyGroups::Bools(groups) => groups.len(),
            KeyGroups::Texts(groups, _) => groups.len(),
            KeyGroups::Rows(groups) => groups.len(),
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize { self.groups.retained_bytes() }

    pub(crate) fn sync_reservation(&mut self) -> Result<()> {
        let bytes = self.retained_bytes();
        let lease = super::sole(&mut self.reservation)?;
        lease.cover(bytes)?;
        Ok(())
    }

    fn bind(wanted: KeyKind, (kind, column): (Option<KeyKind>, KeyColumn<'_>)) -> Option<KeyColumn<'_>> {
        group_table_step::column_kind_compatible(kind.is_some(), kind == Some(wanted)).then_some(column)
    }

    pub(crate) fn can_bind_arrow_batch(&self, batch: &ColumnBatch, positions: &[usize]) -> bool {
        group_table_step::batch_positions_match(positions.len(), self.kinds.len())
            && positions.iter().zip(&self.kinds).all(|(&at, &kind)| {
                batch.columns.get(at).and_then(|column| KeyColumn::bind(column, batch.len))
                    .and_then(|reader| Self::bind(kind, reader)).is_some()
            })
    }

    /// The number here of group `group` of a table with the same key kinds.
    #[allow(clippy::indexing_slicing, reason = "A merge names only groups that `source` has.")]
    pub(crate) fn insert_from_table(&mut self, source: &Self, group: usize) -> Result<usize> {
        let memory = &self.memory;
        match (&mut self.groups, &source.groups) {
            (KeyGroups::Integers(groups, _), KeyGroups::Integers(source, _)) => groups.place(source.key(group), memory),
            (KeyGroups::Bools(groups), KeyGroups::Bools(source)) => groups.place(source.keys[group], memory),
            (KeyGroups::Texts(groups, _), KeyGroups::Texts(source, _)) => groups.place(source.key(group), memory),
            (KeyGroups::Rows(groups), KeyGroups::Rows(source)) => groups.place(source.key(group), memory),
            _ => Err(super::broken("Two tables of one grouping have different key kinds")),
        }
    }

    /// Finds the group of every row and tells it to `admit(row, group, is_new)`. A new key becomes a group only where
    /// `admit` answers true. `Ok(false)` says that the batch has another layout and that nothing was admitted.
    pub(crate) fn try_admit_batch(
        &mut self,
        batch: &ColumnBatch,
        positions: &[usize],
        work: &impl BatchWork,
        admit: impl FnMut(usize, usize, bool) -> Result<bool>,
    ) -> Result<bool> {
        if !group_table_step::batch_positions_match(positions.len(), self.kinds.len()) { return Ok(false); }
        let (rows, memory) = (batch.len, &self.memory);
        let mut inline = [GroupColumn::Direct(KeyColumn::Nulls); 2];
        let mut wide;
        let bound = match inline.get_mut(..positions.len()) {
            Some(keys) => keys,
            None => {
                wide = PaidVec::with_capacity(memory, positions.len())?;
                wide.fill_to(positions.len(), GroupColumn::Direct(KeyColumn::Nulls))?;
                &mut wide[..]
            }
        };
        let Some(mut sources) = SourceReaders::for_keys(batch, positions, KeyColumn::Nulls, memory) else { return Ok(false) };
        if !sources.bind(batch, positions, bound, work,
            |i, column| Self::bind(*self.kinds.get(i)?, KeyColumn::bind(column, rows)?),
            |i, source| Self::bind(*self.kinds.get(i)?, KeyColumn::bind_source(source)?),
        )? { return Ok(false); }
        match (&mut self.groups, &*bound) {
            (KeyGroups::Integers(groups, cache), [column]) => admit_integers_batch(groups, cache, column, rows, memory, work, admit)?,
            (KeyGroups::Bools(groups), [column]) => admit_bools_batch(groups, column, rows, memory, work, admit)?,
            (KeyGroups::Texts(groups, cache), [column]) => admit_texts_batch(groups, cache, column, rows, memory, work, admit)?,
            (KeyGroups::Rows(groups), columns) =>
                admit_rows(groups, rows, |row| Some(RowKey::Batch(columns, row)), memory, work, admit)?,
            _ => return Err(super::broken("A table of one key bound several columns")),
        }
        self.sync_reservation()?;
        Ok(true)
    }

    /// The keys of the groups, by group number.
    pub(crate) fn into_group_keys(mut self, key_schema: &rtdb_plan::Schema) -> Result<Option<ColumnBatch>> {
        let len = self.len();
        if len == 0 { return Ok(None); }
        let width = self.kinds.len();
        if key_schema.fields().len() != width { return Err(super::broken("Group keys and schema differ in width")); }
        let mut bytes = group_table_step::group_keys_header_bytes(width, size_of::<Column>());
        let lease = super::sole(&mut self.reservation)?;
        lease.cover(bytes)?;
        let mut columns = Vec::with_capacity(width);
        let mut emit = |store: KeyStore| -> Result<()> {
            let field = key_schema.fields().get(columns.len()).ok_or_else(|| super::broken("Missing group key field"))?;
            bytes = bytes.saturating_add(store.retained_bytes());
            lease.cover(bytes)?;
            columns.push(store.into_column(&field.name, &field.data_type)?);
            Ok(())
        };
        match self.groups {
            KeyGroups::Integers(groups, _) => {
                let (cells, present) = groups.into_cells();
                emit(KeyStore::Integers { cells, present })?;
            }
            KeyGroups::Bools(groups) => emit(KeyStore::Bools(groups.keys))?,
            KeyGroups::Texts(groups, _) => {
                let (cells, present) = groups.into_cells();
                emit(KeyStore::Texts { cells, present })?;
            }
            KeyGroups::Rows(groups) => {
                drop(groups.slots);
                for store in groups.keys.0 { emit(store)?; }
            }
        }
        ColumnBatch::settled(columns, len, self.reservation).map(Some)
    }
}

const L1_CACHE_SLOTS: usize = 128;
const L1_CACHE_MASK: usize = L1_CACHE_SLOTS - 1;
const SHORT_TEXT_EMPTY: u8 = u8::MAX;

#[derive(Clone, Copy)]
struct IntCacheEntry {
    key: i64,
    group: u32,
    valid: u8,
}

impl IntCacheEntry {
    const EMPTY: Self = Self { key: 0, group: 0, valid: 0 };
}

#[derive(Clone, Copy)]
struct ShortTextCacheEntry {
    word: u64,
    group: u32,
    len: u8,
}

impl ShortTextCacheEntry {
    const EMPTY: Self = Self { word: 0, group: 0, len: SHORT_TEXT_EMPTY };
}

#[inline(always)]
fn pack_short_text(bytes: &[u8]) -> u64 {
    if let Ok(arr) = <[u8; 8]>::try_from(bytes) {
        return u64::from_le_bytes(arr);
    }
    let mut buf = [0u8; 8];
    if let Some(dst) = buf.get_mut(..bytes.len()) {
        dst.copy_from_slice(bytes);
    }
    u64::from_le_bytes(buf)
}

#[inline(always)]
fn short_text_cache_slot(len: usize, word: u64) -> usize {
    let mixed = (word ^ (word >> 33) ^ (len as u64)).wrapping_mul(0xff51_afd7_ed55_8ccd);
    ((mixed >> 57) as usize) & L1_CACHE_MASK
}

#[inline(always)]
fn int_cache_slot(value: i64) -> usize {
    let mut h = (value as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    h ^= h >> 33;
    ((h >> 57) as usize) & L1_CACHE_MASK
}

#[allow(clippy::indexing_slicing, reason = "`bind` admits a column only with a value for each row of the batch.")]
fn admit_integers_batch(
    groups: &mut Groups<Integers>,
    cache: &mut [IntCacheEntry; L1_CACHE_SLOTS],
    column: &GroupColumn<'_>,
    rows: usize,
    memory: &Arc<MemoryBudget>,
    work: &impl BatchWork,
    mut admit: impl FnMut(usize, usize, bool) -> Result<bool>,
) -> Result<()> {
    match column.integer_span() {
        Some((values, None)) => {
            let values = &values[..rows];
            for (row, &value) in values.iter().enumerate() {
                work.check_cancelled_at(row)?;
                let slot = int_cache_slot(value);
                let entry = cache[slot];
                if entry.valid != 0 && entry.key == value {
                    admit(row, entry.group as usize, false)?;
                    continue;
                }
                match groups.find(Some(value)) {
                    Ok(group) => {
                        let number = group.number();
                        if let Ok(group_u32) = u32::try_from(number) {
                            cache[slot] = IntCacheEntry { key: value, group: group_u32, valid: 1 };
                        }
                        admit(row, number, false)?;
                    }
                    Err(free) => {
                        let next = groups.len();
                        if admit(row, next, true)? {
                            groups.insert(free, Some(value), memory)?;
                            if let Ok(group_u32) = u32::try_from(next) {
                                cache[slot] = IntCacheEntry { key: value, group: group_u32, valid: 1 };
                            }
                        }
                    }
                }
            }
            Ok(())
        }
        Some((values, Some(nulls))) => {
            let values = &values[..rows];
            admit_rows(groups, rows, |row| nulls.present(row).then(|| values[row]), memory, work, admit)
        }
        None => admit_rows(groups, rows, |row| match column.cell(row) {
            KeyCell::I64(value) => Some(value),
            _ => None,
        }, memory, work, admit),
    }
}

fn admit_bools_batch(
    groups: &mut BoolGroups,
    column: &GroupColumn<'_>,
    rows: usize,
    memory: &Arc<MemoryBudget>,
    work: &impl BatchWork,
    admit: impl FnMut(usize, usize, bool) -> Result<bool>,
) -> Result<()> {
    if let Some((KeyColumn::Bool(values), first)) = column.run() {
        return admit_rows(groups, rows, |row| {
            let at = first + row;
            values.is_valid(at).then(|| values.value(at))
        }, memory, work, admit);
    }
    admit_rows(groups, rows, |row| match column.cell(row) {
        KeyCell::Bool(value) => Some(value),
        _ => None,
    }, memory, work, admit)
}

#[allow(clippy::indexing_slicing, reason = "`bind` admits a column only with a value for each row of the batch, and Arrow `StringArray` offsets are monotonic within `value_data`.")]
fn admit_texts_batch(
    groups: &mut Groups<Texts>,
    cache: &mut [ShortTextCacheEntry; L1_CACHE_SLOTS],
    column: &GroupColumn<'_>,
    rows: usize,
    memory: &Arc<MemoryBudget>,
    work: &impl BatchWork,
    mut admit: impl FnMut(usize, usize, bool) -> Result<bool>,
) -> Result<()> {
    match column.run() {
        Some((KeyColumn::Utf8(texts), first)) => match texts.nulls() {
            None => {
                let offsets = &texts.value_offsets()[first..first + rows + 1];
                let values = texts.value_data();
                let mut start = offsets[0] as usize;
                let mut chunk_start = 0usize;
                while chunk_start < rows {
                    work.check_cancelled()?;
                    let chunk_end = (chunk_start + 1024).min(rows);
                    for row in chunk_start..chunk_end {
                        let end = offsets[row + 1] as usize;
                        let key = &values[start..end];
                        start = end;
                        let key_len = key.len();
                        if key_len <= 8 {
                            let word = pack_short_text(key);
                            let slot = short_text_cache_slot(key_len, word);
                            let entry = cache[slot];
                            if entry.len == key_len as u8 && entry.word == word {
                                admit(row, entry.group as usize, false)?;
                                continue;
                            }
                            match groups.find(Some(key)) {
                                Ok(group) => {
                                    let number = group.number();
                                    if let Ok(group_u32) = u32::try_from(number) {
                                        cache[slot] = ShortTextCacheEntry { word, group: group_u32, len: key_len as u8 };
                                    }
                                    admit(row, number, false)?;
                                }
                                Err(free) => {
                                    let next = groups.len();
                                    if admit(row, next, true)? {
                                        groups.insert(free, Some(key), memory)?;
                                        if let Ok(group_u32) = u32::try_from(next) {
                                            cache[slot] = ShortTextCacheEntry { word, group: group_u32, len: key_len as u8 };
                                        }
                                    }
                                }
                            }
                        } else {
                            match groups.find(Some(key)) {
                                Ok(group) => { admit(row, group.number(), false)?; }
                                Err(free) => if admit(row, groups.len(), true)? { groups.insert(free, Some(key), memory)?; },
                            }
                        }
                    }
                    chunk_start = chunk_end;
                }
                Ok(())
            }
            Some(nulls) => admit_rows(groups, rows, |row| {
                let at = first + row;
                nulls.is_valid(at).then(|| texts.value(at).as_bytes())
            }, memory, work, admit),
        },
        _ => admit_rows(groups, rows, |row| match column.cell(row) {
            KeyCell::Bytes(value) => Some(value),
            _ => None,
        }, memory, work, admit),
    }
}

impl KeyGroups {
    fn retained_bytes(&self) -> usize {
        group_table_step::retained_with_overhead(match self {
            Self::Integers(groups, _) => groups.retained_bytes(),
            Self::Bools(groups) => groups.keys.capacity().saturating_mul(size_of::<Option<bool>>()),
            Self::Texts(groups, _) => groups.retained_bytes(),
            Self::Rows(groups) => groups.retained_bytes(),
        })
    }
}

/// The one loop that groups the rows of a batch, compiled for each key type and each way to read a key.
fn admit_rows<'k, G: Numbering>(
    groups: &mut G,
    rows: usize,
    key: impl Fn(usize) -> G::Key<'k>,
    memory: &Arc<MemoryBudget>,
    work: &impl BatchWork,
    mut admit: impl FnMut(usize, usize, bool) -> Result<bool>,
) -> Result<()> {
    for row in 0..rows {
        work.check_cancelled_at(row)?;
        let key = key(row);
        match groups.find(key) {
            Ok(group) => { admit(row, group.number(), false)?; }
            Err(free) => if admit(row, groups.len(), true)? { groups.insert(free, key, memory)?; },
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use rtdb_columnar::SelectedColumn;
    use rtdb_plan::{ColumnId, Field, Schema};
    use rtdb_storage_encoding::value::Value;

    use super::*;

    struct Work(Arc<MemoryBudget>);

    impl BatchWork for Work {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
        fn check_cancelled(&self) -> Result<()> { Ok(()) }
    }

    fn schema(types: &[LogicalType]) -> Schema {
        Schema::new(types.iter().enumerate().map(|(id, data_type)| Field {
            id: ColumnId(id as u32),
            name: format!("k{id}"),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: data_type.clone(),
        }).collect()).unwrap()
    }

    fn batch(schema: &Schema, arrays: Vec<ArrayRef>, memory: &Arc<MemoryBudget>) -> ColumnBatch {
        let len = arrays[0].len();
        let columns = arrays.into_iter().zip(schema.fields()).map(|(array, field)| Column::Arrow {
            array,
            field: Arc::new(rtdb_columnar::to_field(&field.name, &field.data_type).unwrap()),
            logical: Some(field.data_type.clone()),
        }).collect();
        ColumnBatch::settled(columns, len, memory.reserve(4096).unwrap()).unwrap()
    }

    #[test]
    fn groups_keep_their_first_seen_numbers_through_growth_and_a_merge() {
        let memory = MemoryBudget::new(64 << 20);
        let work = Work(Arc::clone(&memory));
        let schema = schema(&[
            LogicalType::Scalar(ScalarType::I64).maybe(), LogicalType::Scalar(ScalarType::Utf8).maybe(),
            LogicalType::Scalar(ScalarType::Bool).maybe(), LogicalType::Scalar(ScalarType::I64),
        ]);
        let numbers: Vec<Option<i64>> = (0..4000).map(|row| (row % 7 != 0).then_some(row % 500)).collect();
        let texts: Vec<Option<String>> = (0..4000).map(|row| (row % 5 != 0).then(|| format!("t{}", row % 3))).collect();
        let page = batch(&schema, vec![
            Arc::new(Int64Array::from(numbers.clone())), Arc::new(StringArray::from(texts.clone())),
            Arc::new(BooleanArray::from((0..4000).map(|row| (row % 11 != 0).then_some(row % 2 == 0)).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..4000).map(|row| row % 700).collect::<Vec<i64>>())),
        ], &memory);

        for positions in [&[0][..], &[1], &[2], &[3], &[0, 1], &[2, 0, 3]] {
            let keys = Schema::new(positions.iter().map(|&at| schema.fields()[at].clone()).collect()).unwrap();
            let mut expected: Vec<Vec<Value>> = Vec::new();
            let mut wanted = Vec::new();
            for row in 0..page.len {
                let key: Vec<Value> = positions.iter().map(|&at| page.columns[at].value(row).unwrap()).collect();
                let group = expected.iter().position(|held| *held == key).unwrap_or_else(|| { expected.push(key); expected.len() - 1 });
                wanted.push(group);
            }

            let mut table = GroupTable::try_new(&keys, &memory).unwrap().unwrap();
            let mut met = Vec::new();
            assert!(table.try_admit_batch(&page, positions, &work, |_, group, _| { met.push(group); Ok(true) }).unwrap());
            assert_eq!(met, wanted);

            let mut merged = table.new_empty_like().unwrap();
            for group in (0..table.len()).rev() { merged.insert_from_table(&table, group).unwrap(); }
            for group in 0..table.len() {
                assert_eq!(merged.insert_from_table(&table, group).unwrap(), table.len() - 1 - group);
            }

            let out = table.into_group_keys(&keys).unwrap().unwrap();
            let rows: Vec<Vec<Value>> = (0..out.len)
                .map(|row| out.columns.iter().map(|column| column.value(row).unwrap()).collect()).collect();
            assert_eq!(rows, expected);
        }
    }

    #[test]
    fn single_key_output_reuses_the_table_charge_and_packs_just_the_null_group() {
        let memory = MemoryBudget::new(1 << 20);
        let work = Work(Arc::clone(&memory));
        let schema = schema(&[LogicalType::Scalar(ScalarType::I64).maybe()]);
        for null in [None, Some(0), Some(65), Some(1023)] {
            let values = (0..1024).map(|row| (Some(row) != null).then_some(row as i64)).collect::<Vec<_>>();
            let page = batch(&schema, vec![Arc::new(Int64Array::from(values.clone()))], &memory);
            let mut table = GroupTable::try_new(&schema, &memory).unwrap().unwrap();
            assert!(table.try_admit_batch(&page, &[0], &work, |_, _, _| Ok(true)).unwrap());
            let KeyGroups::Integers(groups, _) = &table.groups else { panic!() };
            let cells = groups.keys.0.as_ptr();
            let owner = Arc::as_ptr(&table.reservation);
            let _held = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();
            let output = table.into_group_keys(&schema).unwrap().unwrap();
            assert_eq!(Arc::as_ptr(output.column_reservation(0)), owner);
            let Column::Arrow { array, .. } = &output.columns[0] else { panic!() };
            let array = array.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(array.values().as_ptr(), cells);
            assert_eq!(array.nulls().is_some(), null.is_some());
            assert!(array.iter().eq(values));
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn composite_keys_transfer_their_sparse_validity_but_allocate_none_for_total_columns() {
        let memory = MemoryBudget::new(1 << 20);
        let work = Work(Arc::clone(&memory));
        let schema = schema(&[LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8).maybe()]);
        let page = batch(&schema, vec![
            Arc::new(Int64Array::from(vec![7, 7, 7, 9])),
            Arc::new(StringArray::from(vec![Some(""), None, None, Some("nine")])),
        ], &memory);
        let mut table = GroupTable::try_new(&schema, &memory).unwrap().unwrap();
        assert!(table.try_admit_batch(&page, &[0, 1], &work, |_, _, _| Ok(true)).unwrap());
        let KeyGroups::Rows(groups) = &table.groups else { panic!() };
        let KeyStore::Integers { present, .. } = &groups.keys.0[0] else { panic!() };
        assert_eq!(present.allocated_size(), 0);
        let KeyStore::Texts { present, .. } = &groups.keys.0[1] else { panic!() };
        let validity = present.as_slice().unwrap().as_ptr();
        let output = table.into_group_keys(&schema).unwrap().unwrap();
        let Column::Arrow { array, .. } = &output.columns[1] else { panic!() };
        assert_eq!(array.nulls().unwrap().validity().as_ptr(), validity);
        assert!(array.as_any().downcast_ref::<StringArray>().unwrap().iter().eq([Some(""), None, Some("nine")]));
    }

    #[test]
    fn contiguous_group_keys_use_the_same_physical_range_for_values_and_validity() {
        let memory = MemoryBudget::new(1 << 20);
        let work = Work(Arc::clone(&memory));
        let integers: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(99), Some(5), None, Some(8), Some(5), None]));
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some(""), None, Some("b"), None, Some("a"), Some("b"), None]));
        let flags: ArrayRef = Arc::new(BooleanArray::from(vec![None, None, Some(false), None, Some(true), Some(false), None]));
        for (ty, array) in [(ScalarType::I64, integers), (ScalarType::Utf8, texts), (ScalarType::Bool, flags)] {
            let logical = LogicalType::Scalar(ty).maybe();
            let keys = schema(std::slice::from_ref(&logical));
            let field = Arc::new(rtdb_columnar::to_field("k0", &logical).unwrap());
            let sources = Arc::new(vec![Some((array.slice(1, 6), field, Some(logical), None))]);
            let key = Column::Selected(SelectedColumn { sources, cells: rtdb_columnar::SelectedRows::Span(1..6) });
            let page = ColumnBatch::settled(vec![key], 5, memory.reserve(4096).unwrap()).unwrap();
            let mut table = GroupTable::try_new(&keys, &memory).unwrap().unwrap();
            let mut ordinals = Vec::new();
            assert!(table.try_admit_batch(&page, &[0], &work, |_, group, _| {
                ordinals.push(group);
                Ok(true)
            }).unwrap());
            assert_eq!(ordinals, [0, 1, 2, 0, 1]);
            let output = table.into_group_keys(&keys).unwrap().unwrap();
            for row in 0..3 {
                assert_eq!(output.columns[0].value(row).unwrap(), page.columns[0].value(row).unwrap());
            }
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn selected_keys_keep_first_seen_order_across_sources_absences_and_direct_pages() {
        let memory = MemoryBudget::new(1 << 20);
        let work = Work(Arc::clone(&memory));
        let schema = schema(&[
            LogicalType::Scalar(ScalarType::I64).maybe(),
            LogicalType::Scalar(ScalarType::Utf8).maybe(),
            LogicalType::Scalar(ScalarType::Bool).maybe(),
        ]);
        let prior = batch(&schema, vec![
            Arc::new(Int64Array::from(vec![Some(-2), None])),
            Arc::new(StringArray::from(vec![Some("a"), None])),
            Arc::new(BooleanArray::from(vec![Some(true), None])),
        ], &memory);
        let picks = Arc::new(vec![(0, 1), (2, 0), (1, 7), (0, 0), (2, 1), (2, 0), (0, 2), (1, 0)]);
        let selected = |at: usize, left: ArrayRef, right: ArrayRef| {
            let field = &schema.fields()[at];
            let source = |array| Some((
                array, Arc::new(rtdb_columnar::to_field(&field.name, &field.data_type).unwrap()),
                Some(field.data_type.clone()), None,
            ));
            Column::Selected(SelectedColumn::new(vec![source(left), None, source(right)], Arc::clone(&picks)))
        };
        let page = ColumnBatch::settled(vec![
            selected(0,
                Arc::new(Int64Array::from(vec![Some(5), Some(-2), None])),
                Arc::new(Int64Array::from(vec![5, 6]))),
            selected(1,
                Arc::new(StringArray::from(vec![Some(""), Some("a"), None])),
                Arc::new(StringArray::from(vec!["b", "a"]))),
            selected(2,
                Arc::new(BooleanArray::from(vec![Some(true), Some(true), None])),
                Arc::new(BooleanArray::from(vec![false, false]))),
        ], picks.len(), memory.reserve(4096).unwrap()).unwrap();
        let held = memory.used_bytes();
        for positions in [&[0][..], &[1], &[2], &[0, 1, 2]] {
            let keys = Schema::new(positions.iter().map(|&at| schema.fields()[at].clone()).collect()).unwrap();
            let mut table = GroupTable::try_new(&keys, &memory).unwrap().unwrap();
            let mut groups = Vec::new();
            for batch in [&prior, &page, &prior] {
                assert!(table.try_admit_batch(batch, positions, &work, |row, group, new| {
                    let key: Vec<_> = positions.iter().map(|&at| batch.columns[at].value(row).unwrap()).collect();
                    let found = groups.iter().position(|old| *old == key);
                    assert_eq!((group, new), (found.unwrap_or(groups.len()), found.is_none()));
                    if new { groups.push(key); }
                    Ok(true)
                }).unwrap());
            }
            let out = table.into_group_keys(&keys).unwrap().unwrap();
            assert_eq!(out.len, groups.len());
            for (row, group) in groups.iter().enumerate() {
                let key: Vec<_> = out.columns.iter().map(|column| column.value(row).unwrap()).collect();
                assert_eq!(&key, group);
            }
            drop(out);
            assert_eq!(memory.used_bytes(), held);
        }
    }

    #[test]
    fn a_selected_group_binds_every_source_and_offset_before_admission() {
        let memory = MemoryBudget::new(1 << 20);
        let work = Work(Arc::clone(&memory));
        let integer = LogicalType::Scalar(ScalarType::I64);
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let keys = schema(std::slice::from_ref(&integer));
        let mut table = GroupTable::try_new(&keys, &memory).unwrap().unwrap();
        let source = |logical: &LogicalType, array: ArrayRef| {
            Some((array, Arc::new(rtdb_columnar::to_field("k0", logical).unwrap()), Some(logical.clone()), None))
        };
        let valid = source(&integer, Arc::new(Int64Array::from(vec![7])));
        let wrong = source(&text, Arc::new(StringArray::from(vec!["seven"])));
        let held = memory.used_bytes();
        for (last, offset, exhaust) in [(wrong, 0, false), (valid.clone(), 1, false), (valid.clone(), 0, true)] {
            let column = SelectedColumn::new(
                vec![valid.clone(), None, None, None, last], Arc::new(vec![(0, 0), (4, offset)]),
            );
            let page = ColumnBatch::settled(vec![Column::Selected(column)], 2, memory.reserve(4096).unwrap()).unwrap();
            let block = if exhaust {
                Some(memory.reserve(memory.available_bytes()).unwrap())
            } else { None };
            assert!(!table.try_admit_batch(&page, &[0], &work, |_, _, _| panic!()).unwrap());
            assert_eq!(table.len(), 0);
            drop((page, block));
            assert_eq!(memory.used_bytes(), held);
        }
    }

    #[test]
    fn binding_checks_every_key_before_admission_even_outside_inline_storage() {
        let memory = MemoryBudget::new(1 << 20);
        let work = Work(Arc::clone(&memory));
        let key = LogicalType::Scalar(ScalarType::I64);
        let schema = schema(&[key.clone(), key.clone(), key]);
        let page = batch(&schema, (0..3).map(|_| Arc::new(Int64Array::from(vec![1])) as ArrayRef).collect(), &memory);
        for width in 1..=3 {
            let keys = Schema::new(schema.fields()[..width].to_vec()).unwrap();
            let mut table = GroupTable::try_new(&keys, &memory).unwrap().unwrap();
            let baseline = memory.used_bytes();
            let mut positions = (0..width).collect::<Vec<_>>();
            positions[width - 1] = 3;
            for wrong in [&positions[..width - 1], positions.as_slice()] {
                assert!(!table.can_bind_arrow_batch(&page, wrong));
                assert!(!table.try_admit_batch(&page, wrong, &work, |_, _, _| panic!()).unwrap());
            }
            assert_eq!(memory.used_bytes(), baseline);
            positions[width - 1] = width - 1;
            assert!(table.can_bind_arrow_batch(&page, &positions));
            assert!(table.try_admit_batch(&page, &positions, &work, |_, _, _| Ok(true)).unwrap());
            assert_eq!(table.len(), 1);
        }
    }

    #[test]
    fn a_refused_key_is_no_group() {
        let memory = MemoryBudget::new(1 << 20);
        let work = Work(Arc::clone(&memory));
        let schema = schema(&[LogicalType::Scalar(ScalarType::I64)]);
        let page = batch(&schema, vec![Arc::new(Int64Array::from(vec![4, 5, 4, 5, 6]))], &memory);
        let mut table = GroupTable::try_new(&schema, &memory).unwrap().unwrap();
        let mut met = Vec::new();
        table.try_admit_batch(&page, &[0], &work, |row, group, new| { met.push((group, new)); Ok(row != 1 && row != 3) }).unwrap();
        assert_eq!(met, [(0, true), (1, true), (0, false), (1, true), (1, true)]);
        assert_eq!(table.len(), 2);
    }

    #[test]
    fn text_groups_preserve_distinct_lengths_and_growth() {
        let memory = MemoryBudget::new(1 << 20);
        let mut groups = Groups::new(Texts::default());
        let samples: Vec<String> = (0..120).map(|i| match i % 5 {
            0 => String::new(),
            1 => format!("k{i}"),
            2 => format!("region-{}", i % 10),
            3 => format!("medium-key-{i:04}"),
            _ => format!("long-partition-group-key-payload-{i:06}"),
        }).collect();
        let mut first_seen = std::collections::HashMap::new();
        for s in &samples {
            let id = groups.place(Some(s.as_bytes()), &memory).unwrap();
            let expected = *first_seen.entry(s.clone()).or_insert(id);
            assert_eq!(id, expected);
        }
        let null_id = groups.place(None, &memory).unwrap();
        assert_eq!(groups.place(None, &memory).unwrap(), null_id);
        for (k, &id) in &first_seen {
            assert_eq!(groups.find(Some(k.as_bytes())).ok().map(Place::number), Some(id));
        }
        // Suffix-differing 8-byte keys must avalanche into distinct low slot bits.
        let buckets: std::collections::BTreeSet<u32> = (0..10)
            .map(|i| fast_text_hash(format!("region-{i}").as_bytes()) & 63)
            .collect();
        assert!(buckets.len() >= 8, "expected distinct hash buckets, got {buckets:?}");
    }

    #[test]
    fn short_text_and_integer_l1_caches_preserve_first_seen_order_across_evictions_and_slices() {
        let memory = MemoryBudget::new(64 << 20);
        let work = Work(Arc::clone(&memory));

        // Text keys: empty string, NUL byte, <=8B strings (>64 distinct to force L1 evictions), >8B strings, and sliced array.
        let text_schema = schema(&[LogicalType::Scalar(ScalarType::Utf8)]);
        let mut all_texts: Vec<String> = vec!["pad0".into(), "pad1".into(), "pad2".into()];
        let mut expected_keys: Vec<String> = vec![String::new(), "\0".into(), "\0\0".into()];
        for i in 0..80 {
            expected_keys.push(format!("r-{i:02}"));
        }
        expected_keys.push("longer-than-eight-bytes-key-a".into());
        expected_keys.push("longer-than-eight-bytes-key-b".into());
        let mut input_texts = Vec::new();
        for k in &expected_keys {
            input_texts.push(k.clone());
        }
        // Repeat all keys in reverse order to exercise both cache hits and cache evictions/refills.
        for k in expected_keys.iter().rev() {
            input_texts.push(k.clone());
        }
        all_texts.extend(input_texts.iter().cloned());
        let full_array: ArrayRef = Arc::new(StringArray::from(all_texts));
        let sliced_array: ArrayRef = full_array.slice(3, input_texts.len());
        let text_batch = batch(&text_schema, vec![sliced_array], &memory);

        let mut table = GroupTable::try_new(&text_schema, &memory).unwrap().unwrap();
        let mut seen = Vec::new();
        assert!(table.try_admit_batch(&text_batch, &[0], &work, |_, group, is_new| {
            seen.push((group, is_new));
            Ok(true)
        }).unwrap());
        assert_eq!(table.len(), expected_keys.len());
        for (i, &(group, is_new)) in seen[..expected_keys.len()].iter().enumerate() {
            assert_eq!(group, i);
            assert!(is_new);
        }
        for (offset, &(group, is_new)) in seen[expected_keys.len()..].iter().enumerate() {
            assert_eq!(group, expected_keys.len() - 1 - offset);
            assert!(!is_new);
        }

        // Integer keys: >64 distinct keys + repeats + refused new group.
        let int_schema = schema(&[LogicalType::Scalar(ScalarType::I64)]);
        let mut ints: Vec<i64> = (0..96).map(|i| i * 64 - 500).collect();
        ints.extend((0..96).rev().map(|i| i * 64 - 500));
        ints.push(999_999); // refused once, then repeated to ensure cache wasn't poisoned
        ints.push(999_999);
        let int_array: ArrayRef = Arc::new(Int64Array::from(ints.clone()));
        let int_batch = batch(&int_schema, vec![int_array], &memory);

        let mut int_table = GroupTable::try_new(&int_schema, &memory).unwrap().unwrap();
        let mut int_seen = Vec::new();
        assert!(int_table.try_admit_batch(&int_batch, &[0], &work, |row, group, is_new| {
            if ints[row] == 999_999 {
                int_seen.push((group, is_new));
                return Ok(false);
            }
            int_seen.push((group, is_new));
            Ok(true)
        }).unwrap());
        assert_eq!(int_table.len(), 96);
        for (i, &(group, is_new)) in int_seen[..96].iter().enumerate() {
            assert_eq!(group, i);
            assert!(is_new);
        }
        for (offset, &(group, is_new)) in int_seen[96..192].iter().enumerate() {
            assert_eq!(group, 95 - offset);
            assert!(!is_new);
        }
        // Verify suffix-varying 8-byte keys spread cleanly across the L1 cache slots (no suffix collapse).
        let region_slots: std::collections::BTreeSet<usize> = (0..10)
            .map(|i| {
                let s = format!("region-{i}");
                short_text_cache_slot(s.len(), pack_short_text(s.as_bytes()))
            })
            .collect();
        assert!(region_slots.len() >= 8, "expected >= 8 distinct cache slots for region-0..9, got {region_slots:?}");

        // Both refused rows must report is_new=true and group=96 (not cached as admitted).
        assert_eq!(int_seen[192], (96, true));
        assert_eq!(int_seen[193], (96, true));
    }
}
