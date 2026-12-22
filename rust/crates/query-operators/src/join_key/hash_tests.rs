use crate::BatchShape;
use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use crate::keys::{KeyWork, NullEquality};
use rtdb_columnar::{BatchWork, ColumnBatch};
use rtdb_value::{error::Result, value::Value};

struct HashWork(Arc<MemoryBudget>);

impl BatchWork for HashWork {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
    fn check_cancelled(&self) -> Result<()> { Ok(()) }
}

impl KeyWork for HashWork {
    fn timezone(&self) -> &str { "UTC" }
    fn compare_key_values(&self, left: &rtdb_value::value::Value, right: &rtdb_value::value::Value, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        rtdb_lang::sql_eq_in_timezone(left, right, self.timezone(), scope)
    }
}

#[test]
fn mixed_join_hash_borrows_list_and_timestamp_under_the_decode_budget() {
    use {rtdb_columnar::Column, crate::{keys::{JoinHash, Key}}, super::hash_join_row};
    use crate::keys::hash_values;
    use rtdb_value::logical::TimeUnit;

    let work = HashWork(MemoryBudget::new(1 << 27));
    let context = &work;
    let memory = &context.0;
    let list = Value::list(vec![Value::Utf8("key".repeat(32 * 1024)), Value::Null]);
    let timestamp = Value::Timestamp { value: -3400, unit: TimeUnit::Millisecond, timezone: Some("America/New_York".into()) };
    let fallback = Value::IntervalYearMonth(3);
    let zero = Value::F64(-0.0);
    let columns = [&list, &zero, &timestamp, &fallback].map(|value| {
        let logical = value.logical_type();
        let field = Arc::new(rtdb_columnar::to_field("key", &logical).unwrap());
        let array = rtdb_columnar::build_array_refs(&logical, &[value]).unwrap();
        Column::Arrow { array, field, logical: Some(logical) }
    });
    let batch = ColumnBatch::settled(Vec::from(columns), 1, memory.reserve(1 << 20).unwrap()).unwrap();
    let _held = memory.reserve(memory.available_bytes() - (4 << 10)).unwrap();
    let before = memory.used_bytes();
    assert!(batch.columns[0].bound(0).unwrap() > memory.available_bytes());

    let raw = hash_values([&timestamp, &zero, &fallback, &list]).unwrap();
    let hashing = JoinHash::in_zone(context.timezone());
    let joined = |zero: &Value| [&timestamp, zero, &fallback, &list].into_iter()
        .fold(0, |hash, value| crate::keys::combine_cell_hash(hash, hashing.value(value).unwrap() as i32));
    assert_eq!(joined(&zero), joined(&Value::F64(0.0)), "both zeros share a bucket beside a key of any type");
    let positions = [2, 1, 3, 0];
    assert_eq!(Key::for_columns(&batch, 0, BatchShape::Native, &positions, context).unwrap().vector_hash().unwrap(), raw);
    assert_eq!(hash_join_row(&batch, 0, &positions, BatchShape::Native, hashing, context).unwrap(), joined(&zero));

    let key = Key::for_columns(&batch, 0, BatchShape::Native, &positions, context).unwrap();
    assert!(key.cached(0).is_none());
    assert_eq!(key.cached(2), Some(&fallback));
    assert!(key.cached(3).is_none());
    assert_eq!(key.equal_at(&key, 0, NullEquality::Unknown, context, None).unwrap(), Some(true));
    assert_eq!(key.equal_at(&key, 3, NullEquality::Unknown, context, None).unwrap(), None);
    let seed = rtdb_keys::memory::stats_seed();
    let bloom = crate::keys::direct_bloom_hashes(&batch.columns[2], 0, seed).unwrap();
    assert_eq!(bloom.hashes, (rtdb_columnar::hash_value(&timestamp, seed.bloom.0).unwrap(), rtdb_columnar::hash_value_murmur3(&timestamp, seed.bloom.1).unwrap()));
    drop(key);
    assert_eq!(memory.used_bytes(), before);
}

#[test]
fn mixed_join_hash_reports_a_later_read_error_before_an_earlier_hash_error() {
    use {rtdb_columnar::Column, crate::keys::{JoinHash, hash_failure}, super::hash_join_row};

    let work = HashWork(MemoryBudget::new(1 << 27));
    let context = &work;
    let (f16_col, f16_charge) = rtdb_columnar::pack_evaluated_column(&[Value::F16(0)], &context.0).unwrap();
    let mut batch = ColumnBatch::settled(vec![f16_col], 1, f16_charge).unwrap();
    let empty_selected = rtdb_columnar::SelectedColumn::new(vec![None], Arc::new(Vec::new()));
    batch.append_column(Column::Selected(empty_selected), context.0.reserve(256).unwrap(), &context.0).unwrap();
    let hash = |positions: &[usize]| hash_join_row(&batch, 0, positions, BatchShape::Native, JoinHash::in_zone("UTC"), context);
    hash(&[0]).expect("half-precision floats hash natively");
    {
        let _injected = hash_failure::fail_after(0);
        assert_eq!(hash(&[0]).unwrap_err().code.name, hash_failure::CODE);
    }
    let _injected = hash_failure::fail_after(0);
    assert_eq!(hash(&[0, 1]).unwrap_err().code.name, "rtdb.query/column-row");
    assert!(hash_failure::armed(), "the later read error surfaced before the earlier cell was hashed");
}

#[test]
fn mixed_list_hash_collision_compares_children_without_decoding_either_list() {
    use {rtdb_columnar::Column, crate::keys::Key};

    let work = HashWork(MemoryBudget::new(1 << 27));
    let context = &work;
    let memory = &context.0;
    let floats = Value::list(vec![Value::F64(1.0); 4096]);
    let bytes = Value::list(vec![Value::Binary(1.0f64.to_bits().to_be_bytes().to_vec()); 4096]);
    let page = |value: &Value| {
        let logical = value.logical_type();
        let array = rtdb_columnar::build_array_refs(&logical, &[value]).unwrap();
        let field = Arc::new(rtdb_columnar::to_field("key", &logical).unwrap());
        ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(logical) }],
            1, memory.reserve(1 << 20).unwrap()).unwrap()
    };
    let floats = page(&floats);
    let bytes = page(&bytes);
    let _held = memory.reserve(memory.available_bytes() - 4096).unwrap();
    let left = Key::for_columns(&floats, 0, BatchShape::Native, &[0], context).unwrap();
    let right = Key::for_columns(&bytes, 0, BatchShape::Native, &[0], context).unwrap();
    assert_eq!(left.vector_hash().unwrap(), right.vector_hash().unwrap());
    assert_eq!(left.equal_at(&right, 0, NullEquality::Unknown, context, None).unwrap(), Some(false));
}
