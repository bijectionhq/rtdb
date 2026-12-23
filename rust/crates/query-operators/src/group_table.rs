//! The groups of a `GROUP BY` over flat key columns.
//!
//! [`GroupTable`] numbers the distinct keys in the order in which it first meets them. It keeps each key column flat, and
//! it finds a key through [`SlotTable`], whose places are the group numbers. A row of a batch and a group of another
//! table are both read as cells ([`KeyCell`]), so there is one search and one insertion for both.

use std::sync::Arc;

use arrow_array::types::{
    ArrowTimestampType, Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow_array::{ArrayRef, BooleanArray, PrimitiveArray, StringArray};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::{
    error::Result,
    logical::{LogicalType, ScalarType, TimeUnit},
};

use crate::flat_keys::{KeyCell, KeyColumn, KeyKind};
use crate::invalid;
use crate::reduction::without_nullability;
use crate::slot_table::{Cell, SlotTable, Vacancy, joined_hash, slot_hash};
use crate::vectorized_agg::agg_size_error;

/// The key cells of the groups, by group number.
enum KeyStore {
    I64 { values: Vec<i64>, present: Vec<bool> },
    Bool(Vec<Option<bool>>),
    Utf8 { bytes: Vec<u8>, offsets: Vec<i32>, present: Vec<bool> },
}

impl KeyStore {
    /// `None` for a kind that this table does not group.
    fn new(kind: KeyKind) -> Option<Self> {
        match kind {
            KeyKind::I64 | KeyKind::Instant(_) => Some(Self::I64 { values: Vec::new(), present: Vec::new() }),
            KeyKind::Bool => Some(Self::Bool(Vec::new())),
            KeyKind::Utf8 => Some(Self::Utf8 { bytes: Vec::new(), offsets: vec![0], present: Vec::new() }),
            KeyKind::Binary => None,
        }
    }

    #[inline]
    fn cell(&self, group: usize) -> KeyCell<'_> {
        match self {
            Self::I64 { values, present } if present[group] => KeyCell::I64(values[group]),
            Self::Bool(values) => values[group].map_or(KeyCell::Null, KeyCell::Bool),
            Self::Utf8 { bytes, offsets, present } if present[group] =>
                KeyCell::Bytes(&bytes[offsets[group] as usize..offsets[group + 1] as usize]),
            Self::I64 { .. } | Self::Utf8 { .. } => KeyCell::Null,
        }
    }

    fn push(&mut self, cell: KeyCell<'_>) -> Result<()> {
        match (self, cell) {
            (Self::I64 { values, present }, KeyCell::I64(value)) => {
                values.push(value);
                present.push(true);
            }
            (Self::I64 { values, present }, KeyCell::Null) => {
                values.push(0);
                present.push(false);
            }
            (Self::Bool(values), KeyCell::Bool(value)) => values.push(Some(value)),
            (Self::Bool(values), KeyCell::Null) => values.push(None),
            (Self::Utf8 { bytes, offsets, present }, KeyCell::Bytes(text)) => {
                let end = bytes.len().checked_add(text.len()).and_then(|end| i32::try_from(end).ok())
                    .ok_or_else(agg_size_error)?;
                bytes.extend_from_slice(text);
                offsets.push(end);
                present.push(true);
            }
            (Self::Utf8 { offsets, present, .. }, KeyCell::Null) => {
                offsets.push(offsets[offsets.len() - 1]);
                present.push(false);
            }
            _ => unreachable!("a key column is bound by its kind"),
        }
        Ok(())
    }

    fn retained_bytes(&self) -> usize {
        match self {
            Self::I64 { values, present } => values.capacity().saturating_mul(size_of::<i64>())
                .saturating_add(present.capacity()),
            Self::Bool(values) => values.capacity().saturating_mul(size_of::<Option<bool>>()),
            Self::Utf8 { bytes, offsets, present } => bytes.capacity()
                .saturating_add(offsets.capacity().saturating_mul(size_of::<i32>()))
                .saturating_add(present.capacity()),
        }
    }

    fn into_column(self, name: &str, declared: &LogicalType) -> Result<Column> {
        let base = without_nullability(declared);
        let (array, has_nulls): (ArrayRef, bool) = match self {
            Self::I64 { values, present } => {
                let nulls = some_null(NullBuffer::from(present));
                let has_nulls = nulls.is_some();
                let array: ArrayRef = match base {
                    LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(zone) }) =>
                        instants(*unit, values, nulls, zone),
                    _ => Arc::new(PrimitiveArray::<Int64Type>::new(ScalarBuffer::from(values), nulls)),
                };
                (array, has_nulls)
            }
            Self::Bool(values) => {
                let nulls = some_null(values.iter().map(Option::is_some).collect());
                let has_nulls = nulls.is_some();
                let bits: BooleanBuffer = values.iter().map(|value| *value == Some(true)).collect();
                (Arc::new(BooleanArray::new(bits, nulls)), has_nulls)
            }
            Self::Utf8 { bytes, offsets, present } => {
                let nulls = some_null(NullBuffer::from(present));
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

fn some_null(nulls: NullBuffer) -> Option<NullBuffer> { (nulls.null_count() > 0).then_some(nulls) }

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

/// Distinct keys, numbered in first-seen order and charged to a [`MemoryBudget`].
pub(crate) struct GroupTable {
    kinds: Vec<KeyKind>,
    columns: Vec<KeyStore>,
    len: usize,
    slots: SlotTable,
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
        let columns = kinds.iter().copied().map(KeyStore::new).collect::<Option<Vec<_>>>()?;
        let slots = SlotTable::new();
        let reservation = memory.try_reserve(Self::bytes(&columns, &slots))?;
        Some(Self { kinds, columns, len: 0, slots, memory: Arc::clone(memory), reservation })
    }

    pub(crate) fn len(&self) -> usize { self.len }

    pub(crate) fn retained_bytes(&self) -> usize { Self::bytes(&self.columns, &self.slots) }

    fn bytes(columns: &[KeyStore], slots: &SlotTable) -> usize {
        columns.iter().map(KeyStore::retained_bytes).fold(256, usize::saturating_add)
            .saturating_add(slots.cells().saturating_mul(size_of::<Cell>()))
    }

    pub(crate) fn sync_reservation(&mut self) -> Result<()> {
        let bytes = self.retained_bytes();
        let lease = Arc::get_mut(&mut self.reservation).expect("group table owns its reservation");
        if bytes > lease.bytes() {
            lease.grow_to(bytes)?;
        }
        Ok(())
    }

    /// The key columns of `batch`, or `None` when one of them does not have the layout of this table.
    fn bind<'b>(&self, batch: &'b ColumnBatch, positions: &[usize]) -> Option<Vec<KeyColumn<'b>>> {
        if positions.len() != self.kinds.len() { return None; }
        positions.iter().zip(&self.kinds).map(|(&position, &wanted)| {
            let (kind, column) = KeyColumn::bind(batch.columns.get(position)?, batch.len)?;
            kind.is_none_or(|kind| kind == wanted).then_some(column)
        }).collect()
    }

    pub(crate) fn can_bind_batch(&self, batch: &ColumnBatch, positions: &[usize]) -> bool {
        self.bind(batch, positions).is_some()
    }

    /// The group of the key whose cell in key column `c` is `key(c)`, or where the table takes it.
    #[inline]
    fn search<'k>(&self, key: impl Fn(usize) -> KeyCell<'k>) -> std::result::Result<u32, Vacancy> {
        let hash = (0..self.columns.len()).fold(0, |hash, column| joined_hash(hash, key(column).hash()));
        self.slots.find(slot_hash(hash), |group| {
            self.columns.iter().enumerate().all(|(column, held)| held.cell(group as usize) == key(column))
        })
    }

    fn insert<'k>(&mut self, vacancy: Vacancy, key: impl Fn(usize) -> KeyCell<'k>) -> Result<usize> {
        let group = self.len;
        if group >= i32::MAX as usize {
            return Err(invalid(
                crate::errors::GROUP_COUNT,
                "Aggregate group count exceeds the reference vector limit",
            ));
        }
        for (column, held) in self.columns.iter_mut().enumerate() { held.push(key(column))?; }
        self.slots.store(vacancy, group as u32);
        self.len += 1;
        if self.slots.crowded() {
            let _wide = self.memory.reserve(self.slots.cells().saturating_mul(2 * size_of::<Cell>()))?;
            self.slots = self.slots.doubled().ok_or_else(agg_size_error)?;
        }
        Ok(group)
    }

    /// The number here of group `group` of a table with the same key kinds.
    pub(crate) fn insert_from_table(&mut self, source: &Self, group: usize) -> Result<usize> {
        let key = |column: usize| source.columns[column].cell(group);
        match self.search(key) {
            Ok(found) => Ok(found as usize),
            Err(vacancy) => self.insert(vacancy, key),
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
        let Some(bound) = self.bind(batch, positions) else { return Ok(false) };
        match bound.as_slice() {
            [only] => self.admit_rows(batch.len, |_, row| only.cell(row), work, admit)?,
            columns => self.admit_rows(batch.len, |column, row| columns[column].cell(row), work, admit)?,
        }
        self.sync_reservation()?;
        Ok(true)
    }

    fn admit_rows<'k>(
        &mut self,
        rows: usize,
        cell: impl Fn(usize, usize) -> KeyCell<'k>,
        work: &impl BatchWork,
        mut admit: impl FnMut(usize, usize, bool) -> Result<bool>,
    ) -> Result<()> {
        for row in 0..rows {
            work.check_cancelled_at(row)?;
            let key = |column: usize| cell(column, row);
            match self.search(key) {
                Ok(group) => { admit(row, group as usize, false)?; }
                Err(vacancy) => if admit(row, self.len, true)? { self.insert(vacancy, key)?; },
            }
        }
        Ok(())
    }

    /// The keys of the groups, by group number.
    pub(crate) fn into_group_keys(self, key_schema: &rtdb_plan::Schema) -> Result<Option<ColumnBatch>> {
        if self.len == 0 { return Ok(None); }
        let columns = self.columns.into_iter().zip(key_schema.fields())
            .map(|(column, field)| column.into_column(&field.name, &field.data_type))
            .collect::<Result<Vec<_>>>()?;
        let mut bytes = columns.len().saturating_mul(size_of::<Column>()).saturating_add(256);
        for column in &columns {
            bytes = bytes.saturating_add(column.retained_bytes()?);
        }
        let charge = self.memory.reserve(bytes)?;
        drop(self.reservation);
        ColumnBatch::settled(columns, self.len, charge).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, Int64Array};
    use rtdb_plan::{ColumnId, Field, Schema};
    use rtdb_value::value::Value;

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
        let schema = schema(&[LogicalType::Scalar(ScalarType::I64).maybe(), LogicalType::Scalar(ScalarType::Utf8).maybe()]);
        let numbers: Vec<Option<i64>> = (0..4000).map(|row| (row % 7 != 0).then_some(row % 500)).collect();
        let texts: Vec<Option<String>> = (0..4000).map(|row| (row % 5 != 0).then(|| format!("t{}", row % 3))).collect();
        let page = batch(&schema, vec![
            Arc::new(Int64Array::from(numbers.clone())), Arc::new(StringArray::from(texts.clone())),
        ], &memory);

        for positions in [&[0][..], &[1], &[0, 1]] {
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
}
