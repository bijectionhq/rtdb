use std::collections::BTreeMap;
use std::{ops::Range, sync::Arc};

use arrow_array::{Array, RecordBatch, StructArray, UnionArray};
use arrow_schema::{DataType, Field, Fields};
use rtdb_columnar::{ColumnPresence, StoredCell};
use rtdb_storage_encoding::hll::{Hll, DEFAULT_REGISTER_COUNT, invalid};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hll_step;
use rtdb_ipc::funded::sole_grant;
use {rtdb_storage_encoding::id::StatsSeed, rtdb_value::error::Result, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

pub fn from_column(field: &Field, array: &dyn Array, seed: StatsSeed) -> Result<Vec<u8>> {
    let mut hll = Hll::default();
    let reader = ColumnPresence::new(field)?;
    if !reader.is_bottom() {
        if reader.uses_parent_validity() && let Some(hasher) = rtdb_columnar::ColumnHasher::try_open(field, array, 0) {
            for row in 0..array.len() {
                if let Some(canonical) = hasher.hash_present(row)? {
                    hll.insert_hash(seed.hll_hash(canonical));
                }
            }
        } else {
            for row in 0..array.len() {
                if let Some(hash) = cell_hash(&reader, field, array, row, seed)? { hll.insert_hash(hash); }
            }
        }
    }
    Ok(hll.into_bytes())
}

pub fn from_event_batch(batch: &RecordBatch, rows: Range<usize>, seed: StatsSeed) -> Result<BTreeMap<String, Vec<u8>>> {
    event_sketches([(batch, rows)], seed, |_| Ok(Hll::default()))
}

/// Raise the file registers directly with this page's hashes.
/// Only touched columns need private registers while the caller can still refuse the page.
pub(crate) fn page_updates(
    batch: &RecordBatch, seed: StatsSeed, previous: &BTreeMap<String, Hll>,
) -> Result<impl Iterator<Item = (String, Hll)> + use<>> {
    let mut updates = BTreeMap::new();
    fold_event_batch(batch, 0..batch.num_rows(), seed, &mut updates, &mut |name| {
        Ok(previous.get(name).cloned().unwrap_or_default())
    })?;
    Ok(updates.into_iter().map(|(name, (_, sketch))| (name, sketch)))
}

#[cfg(test)]
pub fn from_event_batches<'a>(
    batches: impl IntoIterator<Item = (&'a RecordBatch, Range<usize>)>,
    reservation: &mut MemoryReservation,
    seed: StatsSeed,
) -> Result<BTreeMap<String, Vec<u8>>> {
    event_sketches(batches, seed, |name| {
        admit_sketch(reservation, name)
    })
}

fn admit_sketch(reservation: &mut MemoryReservation, name: &str) -> Result<Hll> {
    reservation.extend(hll_step::sketch_charge(name.len(), DEFAULT_REGISTER_COUNT * 4 + 256))?;
    Ok(Hll::default())
}

/// A funded fold over event rows that can resume when its caller proves the physical prefix.
pub struct EventSketches {
    seed: StatsSeed,
    columns: BTreeMap<String, (usize, Hll)>,
    reservation: Arc<MemoryReservation>,
}

impl EventSketches {
    /// A fold whose sketches hash under `seed`, as every later `extend` of it does.
    pub fn new<'a>(
        batches: impl IntoIterator<Item = (&'a RecordBatch, Range<usize>)>, memory: &Arc<MemoryBudget>, seed: StatsSeed,
    ) -> Result<Self> {
        Self { seed, columns: BTreeMap::new(), reservation: memory.reserve(0)? }.fold(batches)
    }

    pub fn extend<'a>(
        &self, batches: impl IntoIterator<Item = (&'a RecordBatch, Range<usize>)>, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let reservation = memory.reserve(self.reservation.bytes())?;
        Self { seed: self.seed, columns: self.columns.clone(), reservation }.fold(batches)
    }

    fn fold<'a>(mut self, batches: impl IntoIterator<Item = (&'a RecordBatch, Range<usize>)>) -> Result<Self> {
        let reservation = sole_grant(&mut self.reservation)?;
        for (batch, rows) in batches {
            fold_event_batch(batch, rows, self.seed, &mut self.columns, &mut |name| admit_sketch(reservation, name))?;
        }
        Ok(self)
    }

    pub fn into_columns(self) -> (BTreeMap<String, Vec<u8>>, Arc<MemoryReservation>) {
        (self.columns.into_iter().map(|(name, (_, sketch))| (name, sketch.into_bytes())).collect(), self.reservation)
    }
}

fn event_sketches<'a>(
    batches: impl IntoIterator<Item = (&'a RecordBatch, Range<usize>)>,
    seed: StatsSeed,
    mut admit_column: impl FnMut(&str) -> Result<Hll>,
) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut sketches = BTreeMap::<String, (usize, Hll)>::new();
    for (batch, rows) in batches {
        fold_event_batch(batch, rows, seed, &mut sketches, &mut admit_column)?;
    }
    Ok(sketches.into_iter().map(|(name, (_, sketch))| (name, sketch.into_bytes())).collect())
}

fn fold_event_batch(
    batch: &RecordBatch,
    rows: Range<usize>,
    seed: StatsSeed,
    sketches: &mut BTreeMap<String, (usize, Hll)>,
    admit_column: &mut impl FnMut(&str) -> Result<Hll>,
) -> Result<()> {
    if !hll_step::range_fits(rows.start, rows.end, batch.num_rows()) { return Err(invalid("HLL event range exceeds batch length")); }
    let op = event_operations(batch)?;
    let Some((put_id, put_field)) = put_leg(op)? else { return Ok(()); };
    let put = op.child(put_id).as_any().downcast_ref::<StructArray>().ok_or_else(|| invalid("Put operations must contain a struct"))?;
    let DataType::Struct(fields) = put_field.data_type() else { return Err(invalid("Put schema must be a struct")); };

    admit_fields(fields, sketches, admit_column)?;
    fold_puts(&Puts { op, put_id, put, rows }, fields, seed, sketches)
}

fn event_operations(batch: &RecordBatch) -> Result<&UnionArray> {
    let op_index = batch.schema_ref().index_of("op").map_err(invalid)?;
    batch.column(op_index).as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Event operations must be a union"))
}

fn put_leg(op: &UnionArray) -> Result<Option<(i8, &Arc<Field>)>> {
    let DataType::Union(fields, _) = op.data_type() else { return Err(invalid("Event operation union has no fields")); };
    Ok(fields.iter().find(|(_, field)| field.name() == "put"))
}

/// The rows of a batch of events, and the documents that its puts hold.
struct Puts<'a> {
    op: &'a UnionArray,
    put_id: i8,
    put: &'a StructArray,
    rows: Range<usize>,
}

/// Gives each name a sketch, and notes the last child of that name.
fn admit_fields(
    fields: &Fields, sketches: &mut BTreeMap<String, (usize, Hll)>, admit_column: &mut impl FnMut(&str) -> Result<Hll>,
) -> Result<()> {
    for (index, field) in fields.iter().enumerate() {
        if let Some((last, _)) = sketches.get_mut(field.name()) {
            *last = index;
        } else {
            let sketch = admit_column(field.name())?;
            sketches.insert(field.name().clone(), (index, sketch));
        }
    }
    Ok(())
}

/// Every duplicate child still runs its read and hash checks in physical order.
/// Only the last child contributes registers.
fn fold_puts(
    puts: &Puts<'_>, fields: &Fields, seed: StatsSeed, sketches: &mut BTreeMap<String, (usize, Hll)>,
) -> Result<()> {
    let Puts { op, put_id, put, rows } = puts;
    for (index, field) in fields.iter().enumerate() {
        let reader = ColumnPresence::new(field)?;
        if reader.is_bottom() { continue; }
        let (last, hll) = sketches.get_mut(field.name()).ok_or_else(|| invalid("A put field has no sketch"))?;
        let col = put.column(index).as_ref();
        if reader.uses_parent_validity() && let Some(hasher) = rtdb_columnar::ColumnHasher::try_open(field, col, 0) {
            for row in rows.clone().filter(|&row| hll_step::is_put(op.type_id(row), *put_id)) {
                let hash = hasher.hash_present(op.value_offset(row))?.map(|canonical| seed.hll_hash(canonical));
                if let Some(hash) = hll_step::added_hash(hash, index, *last) { hll.insert_hash(hash); }
            }
        } else {
            for row in rows.clone().filter(|&row| hll_step::is_put(op.type_id(row), *put_id)) {
                let hash = cell_hash(&reader, field, col, op.value_offset(row), seed)?;
                if let Some(hash) = hll_step::added_hash(hash, index, *last) { hll.insert_hash(hash); }
            }
        }
    }
    Ok(())
}

fn cell_hash(reader: &ColumnPresence<'_>, field: &Field, array: &dyn Array, row: usize, seed: StatsSeed) -> Result<Option<i32>> {
    // A sketch counts distinct values, and a damaged cell has none.
    if reader.stored(array, row)? == StoredCell::Present {
        return rtdb_columnar::hash_cell(field, array, row, 0).map(|canonical| Some(seed.hll_hash(canonical)));
    }
    Ok(None)
}

#[cfg(test)]
#[test]
fn union_and_run_end_nulls_do_not_add_hll_registers() {
    use rtdb_storage_encoding::{logical::{LogicalType, RunEndWidth}, value::Value};

    let values = [Value::Null, Value::Utf8("hello".into()), Value::Utf8("hello".into()), Value::I64(7), Value::Null];
    let ty = LogicalType::join_all(values.iter().map(Value::logical_type).collect::<Vec<_>>().iter());
    let seed = rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]);
    let mut expected = Hll::default();
    for value in values.iter().filter(|value| **value != Value::Null) {
        expected.insert_hash(seed.hll_hash(rtdb_columnar::hash_value(value, 0).unwrap()));
    }
    let encoded = ty.clone().run_end_encoded(RunEndWidth::I32).unwrap();
    for ty in [ty, encoded] {
        let field = rtdb_columnar::to_field("v", &ty).unwrap();
        let array = rtdb_columnar::build_array(&ty, &values).unwrap();
        assert_eq!(from_column(&field, array.as_ref(), seed).unwrap(), expected.clone().into_bytes());
    }
}

#[cfg(test)]
#[test]
fn event_chunks_keep_last_named_child_and_fold_only_selected_puts() {
    use std::sync::Arc;
    use arrow_array::{ArrayRef, Int64Array, NullArray};
    use arrow_schema::{Schema, UnionFields};
    use {rtdb_budget::memory::MemoryBudget, rtdb_storage_encoding::value::Value};

    let batch = |fields: Vec<Field>, columns: Vec<ArrayRef>| {
        let document = rtdb_columnar::build_struct_array(fields.into(), &columns, 2, None).unwrap();
        let legs = UnionFields::try_new([0, 1], [
            Field::new("delete", DataType::Null, true),
            Field::new("put", document.data_type().clone(), false),
        ]).unwrap();
        let op = UnionArray::try_new(legs, vec![1, 0, 1].into(), Some(vec![1, 0, 0].into()),
            vec![Arc::new(NullArray::new(1)), document]).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("op", op.data_type().clone(), false)]));
        RecordBatch::try_new(schema, vec![Arc::new(op)]).unwrap()
    };
    let ints = |values| Arc::new(Int64Array::from(values)) as ArrayRef;
    let v = Field::new("v", DataType::Int64, true);
    let bottom = Field::new("bottom", DataType::Null, false);
    let first = batch(vec![v.clone(), v.clone(), bottom], vec![
        ints(vec![Some(10), Some(11)]), ints(vec![Some(23), Some(29)]), Arc::new(NullArray::new(2)),
    ]);
    let empty_range = batch(vec![Field::new("empty", DataType::Int64, true)], vec![ints(vec![Some(5), None])]);
    let last = batch(vec![v], vec![ints(vec![None, Some(31)])]);

    let seed = rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]);
    let memory = MemoryBudget::new(16 * 1024);
    let mut reservation = memory.reserve(0).unwrap();
    let sketches = from_event_batches([(&first, 1..3), (&empty_range, 0..0), (&last, 0..3)],
        Arc::get_mut(&mut reservation).unwrap(), seed).unwrap();
    let mut expected = Hll::default();
    for value in [23, 31] {
        expected.insert_hash(seed.hll_hash(rtdb_columnar::hash_value(&Value::I64(value), 0).unwrap()));
    }
    assert_eq!(sketches, BTreeMap::from([
        ("bottom".to_owned(), Hll::default().into_bytes()),
        ("empty".to_owned(), Hll::default().into_bytes()),
        ("v".to_owned(), expected.clone().into_bytes()),
    ]));
    assert_eq!(from_event_batch(&first, 0..4, seed).unwrap_err().code.name, "rtdb.format/invalid-hll");
    let mut previous = BTreeMap::new();
    let updates = page_updates(&last, seed, &previous).unwrap();
    previous.extend(updates);
    let changes = page_updates(&first, seed, &previous).unwrap().collect::<BTreeMap<_, _>>();
    let mut combined = expected;
    combined.insert_hash(seed.hll_hash(rtdb_columnar::hash_value(&Value::I64(29), 0).unwrap()));
    assert_eq!(changes["v"], combined);
    assert_eq!(changes["bottom"], Hll::default());
    assert_eq!(previous.len(), 1);
    assert_eq!(previous["v"].as_bytes(), from_event_batch(&last, 0..3, seed).unwrap()["v"].as_slice());
    assert!(reservation.bytes() >= sketches.values().map(Vec::len).sum::<usize>());
    drop(sketches);
    drop(reservation);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn two_lineages_sketch_the_same_values_into_different_registers() {
    use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value};

    let ty = LogicalType::Scalar(ScalarType::Utf8);
    let values: Vec<_> = (0..256).map(|index| Value::Utf8(format!("name-{index}"))).collect();
    let field = rtdb_columnar::to_field("v", &ty).unwrap();
    let array = rtdb_columnar::build_array(&ty, &values).unwrap();
    let one = from_column(&field, array.as_ref(), StatsSeed::from_subkey(&[1; 32])).unwrap();
    let two = from_column(&field, array.as_ref(), StatsSeed::from_subkey(&[2; 32])).unwrap();
    assert_ne!(one, two);
    assert_eq!(one, from_column(&field, array.as_ref(), StatsSeed::from_subkey(&[1; 32])).unwrap());
}
