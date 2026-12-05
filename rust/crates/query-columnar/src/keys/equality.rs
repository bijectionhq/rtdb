use rtdb_value::{logical::LogicalType, value::Value};

use crate::ScalarKey;
#[cfg(test)]
use {crate::keys::hash_values, rtdb_expr::null_eq_in_timezone, rtdb_value::error::Result, std::sync::Arc};

pub(super) fn has_uri(value: &Value) -> bool {
    match value {
        Value::Uri(_) => true,
        Value::Set(values) => values.iter().any(has_uri),
        Value::List(values) | Value::FixedSizeList(values) => matches!(values.view(), rtdb_value::list_value::ListView::Values(values) if values.iter().any(has_uri)),
        Value::Struct(fields) => fields.values().any(has_uri),
        Value::Map { entries, .. } => entries.iter().any(|(key,value)| has_uri(key) || has_uri(value)),
        _ => false,
    }
}

#[cfg(test)]
fn uri_hashes_match(left: &[Value], right: &[Value], memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<bool> {
    if !left.iter().chain(right).any(has_uri) { return Ok(true); }
    let _scratch = memory.reserve(4096)?;
    Ok(hash_values(left)? == hash_values(right)?)
}

#[cfg(test)]
fn rows_equal(left: &[Value], right: &[Value], timezone: &str, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<bool> {
    if left.len() != right.len() || !uri_hashes_match(left,right,memory)? { return Ok(false); }
    for (left, right) in left.iter().zip(right) {
        let allocation = rtdb_budget::allocation::AllocationScope::new(memory)?;
        if !null_eq_in_timezone(left, right, timezone, &allocation)? { return Ok(false); }
    }
    Ok(true)
}
/// Hashes rows under SQL equality in the session zone.
/// A date or timestamp equals one of another unit or zone once the session zone localizes it, so it hashes as the
/// wall-clock time it reads as there, at any depth inside lists and structs.
#[cfg(test)]
pub(super) fn equality_hash(values: &[Value], timezone: &str) -> u32 {
    values.iter().fold(0, |hash, value| combine_equality_hash(hash, equality_cell_hash(value, timezone)))
}

const TEMPORAL_HASH: u32 = 0x7e3a_11c5;

fn holds_temporal(value: &Value) -> bool {
    match value {
        Value::Timestamp { .. } | Value::DateDay(_) | Value::DateMilli(_) | Value::Date(_) | Value::TimestampTzRange { .. } => true,
        Value::Set(values) => values.iter().any(holds_temporal),
        Value::List(values) | Value::FixedSizeList(values) => match values.view() {
            rtdb_value::list_value::ListView::Values(values) => values.iter().any(holds_temporal),
            rtdb_value::list_value::ListView::Scalars(_) => values.element_type().legs().iter().any(|leg|
                matches!(leg, LogicalType::Scalar(rtdb_value::logical::ScalarType::Timestamp { .. }
                    | rtdb_value::logical::ScalarType::DateDay | rtdb_value::logical::ScalarType::DateMilli))),
            rtdb_value::list_value::ListView::Union(_) => values.iter().any(|value| holds_temporal(value.as_ref())),
            _ => false,
        },
        Value::Struct(fields) => fields.values().any(holds_temporal),
        Value::Map { entries, .. } => entries.iter().any(|(key, value)| holds_temporal(key) || holds_temporal(value)),
        _ => false,
    }
}

pub(super) fn equality_cell_hash(value: &Value, timezone: &str) -> u32 {
    match value {
        Value::Timestamp { .. } | Value::DateDay(_) | Value::DateMilli(_) =>
            local_micros_equality_hash(value.local_micros(timezone)),
        // Lists and structs compare element by element under the session zone, so their date-times hash as above.
        Value::List(values) | Value::FixedSizeList(values) if holds_temporal(value) => values.iter()
            .fold(TEMPORAL_HASH ^ values.len() as u32, |hash, value| combine_equality_hash(hash, equality_cell_hash(value.as_ref(), timezone))),
        Value::Struct(fields) if holds_temporal(value) => fields.values()
            .fold(TEMPORAL_HASH ^ fields.len() as u32, |hash, value| combine_equality_hash(hash, equality_cell_hash(value, timezone))),
        // Ranges compare structurally; sets and maps do too, but their struct members compare regardless of field order.
        Value::TimestampTzRange { .. } => rtdb_columnar::hash_value(value, 0).map_or(TEMPORAL_HASH, |cell| cell as u32),
        Value::Set(_) | Value::Map { .. } if holds_temporal(value) => TEMPORAL_HASH ^ member_hash(value, timezone),
        value if holds_temporal(value) => TEMPORAL_HASH,
        value => rtdb_columnar::hash_value(value, 0).map_or(0x5bd1_e995, |cell| cell as u32),
    }
}

pub(super) fn local_micros_equality_hash(micros: Option<i64>) -> u32 {
    micros.map_or(TEMPORAL_HASH, |value| ScalarKey::Signed(value).hash() ^ TEMPORAL_HASH)
}

/// A hash that a set's or map's members equal under `rows_equal` share whatever order they arrive in: set members and
/// map entries add up rather than fold, and struct fields, which compare regardless of order there, add up by name.
fn member_hash(value: &Value, timezone: &str) -> u32 {
    let unordered = |tag: u32, len: usize, hashes: &mut dyn Iterator<Item = u32>| {
        hashes.fold(tag ^ len as u32, |sum, hash| sum.wrapping_add(combine_equality_hash(0, hash)))
    };
    match value {
        Value::Set(values) => unordered(0x51e7_0001, values.len(), &mut values.iter().map(|value| member_hash(value, timezone))),
        Value::Map { entries, .. } => unordered(0x3a90_0002, entries.len(), &mut entries.iter()
            .map(|(key, value)| combine_equality_hash(member_hash(key, timezone), member_hash(value, timezone)))),
        Value::Struct(fields) => unordered(0x57c7_0003, fields.len(), &mut fields.iter()
            .map(|(name, value)| combine_equality_hash(field_name_hash(name), member_hash(value, timezone)))),
        Value::List(values) | Value::FixedSizeList(values) => values.iter()
            .fold(0x11e7_0004 ^ values.len() as u32, |hash, value| combine_equality_hash(hash, member_hash(value.as_ref(), timezone))),
        value => equality_cell_hash(value, timezone),
    }
}

fn field_name_hash(name: &str) -> u32 {
    name.bytes().fold(0x811c_9dc5, |hash, byte| (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193))
}

pub(super) fn combine_equality_hash(hash: u32, cell: u32) -> u32 {
    (hash ^ cell.wrapping_mul(0xcc9e_2d51).rotate_left(15)).rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64)
}

#[cfg(test)]
mod uri_equality_tests {
    use super::*;

    fn equality_scope() -> rtdb_budget::allocation::AllocationScope {
        rtdb_budget::allocation::AllocationScope::new(&rtdb_budget::memory::MemoryBudget::new(64 * 1024 * 1024)).unwrap()
    }

    #[test]
    fn uri_candidate_hash_scratch_is_reserved_and_released_before_object_equality() {
        let left = [Value::Uri("HTTP://EXAMPLE.com/%ab".into())];
        let right = [Value::Uri("http://example.com/%AB".into())];
        let memory = rtdb_budget::memory::MemoryBudget::new(4096);
        assert!(rtdb_expr::null_eq(&left[0],&right[0], &equality_scope()).unwrap());
        assert!(!rows_equal(&left,&right,"UTC",&memory).unwrap());
        assert!(rows_equal(&left,&left,"UTC",&memory).unwrap());
        assert_eq!(memory.used_bytes(),0);
        let too_small = rtdb_budget::memory::MemoryBudget::new(4095);
        assert!(rows_equal(&left,&right,"UTC",&too_small).is_err());
        assert_eq!(too_small.used_bytes(),0);
    }
}

#[cfg(test)]
mod equality_allocation_tests {
    use super::*;
    use {rtdb_value::transit_value::TransitValue, rtdb_format::transit::encode_msgpack};

    #[test]
    fn packed_temporal_lists_share_the_hash_of_equivalent_scalar_lists() {
        let target = rtdb_plan::CastTarget::List(Box::new(rtdb_plan::CastTarget::Fixed(
            LogicalType::Scalar(rtdb_value::logical::ScalarType::DateDay),
        )));
        let source = Value::list(vec![Value::Utf8("1970-01-02".into())]);
        let packed = [rtdb_expr::cast_target(&source, &target, "UTC").unwrap()];
        let scalar = [Value::list(vec![Value::DateDay(1)])];
        assert!(matches!(packed[0].list_view(), Some(rtdb_value::list_value::ListView::Scalars(_))));
        assert_eq!(equality_hash(&packed, "UTC"), equality_hash(&scalar, "UTC"));
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        assert!(rows_equal(&packed, &scalar, "UTC", &memory).unwrap());
    }

    fn timestamp(value: i64, unit: rtdb_value::logical::TimeUnit, timezone: Option<&str>) -> Value {
        Value::Timestamp { value, unit, timezone: timezone.map(str::to_owned) }
    }

    fn wrapped(value: Value) -> Value {
        Value::Struct(rtdb_value::ordered::StructFields::from([("at".to_owned(), Value::list(vec![value])), ("n".to_owned(), Value::I64(1))]))
    }

    #[test]
    fn nested_date_times_equal_under_the_session_zone_share_a_hash() {
        use rtdb_value::logical::TimeUnit::{Microsecond, Millisecond};
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let micros = [wrapped(timestamp(86_400_000_000, Microsecond, None))];
        let equal = [
            [wrapped(timestamp(86_400_000, Millisecond, None))],
            [wrapped(timestamp(86_400_000_000, Microsecond, Some("UTC")))],
            [wrapped(Value::DateDay(1))],
        ];
        assert!(rows_equal(&micros, &equal[0], "UTC", &memory).unwrap());
        for other in &equal {
            if rows_equal(&micros, other, "UTC", &memory).unwrap() {
                assert_eq!(equality_hash(&micros, "UTC"), equality_hash(other, "UTC"), "{other:?}");
            }
        }
        let later = [wrapped(timestamp(86_400_000_001, Microsecond, None))];
        assert!(!rows_equal(&micros, &later, "UTC", &memory).unwrap());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn sets_and_maps_of_date_times_hash_by_their_members_in_any_order() {
        use rtdb_value::logical::TimeUnit::{Microsecond, Millisecond};
        let at = |seconds: i64| timestamp(seconds * 1_000_000, Microsecond, None);
        let set = Value::Set(vec![at(1), at(2), Value::DateDay(3)]);
        let reordered = Value::Set(vec![Value::DateDay(3), timestamp(2_000, Millisecond, None), at(1)]);
        assert_eq!(equality_hash(&[set], "UTC"), equality_hash(&[reordered], "UTC"));
        let structs = |first: bool| {
            let fields = [("at".to_owned(), at(1)), ("n".to_owned(), Value::I64(1))];
            let fields = if first { fields } else { let [a, b] = fields; [b, a] };
            Value::Set(vec![Value::Struct(rtdb_value::ordered::StructFields::from(fields))])
        };
        assert_eq!(equality_hash(&[structs(true)], "UTC"), equality_hash(&[structs(false)], "UTC"));
        let map = |entries: Vec<(Value, Value)>| Value::Map { entries, sorted: false };
        assert_eq!(
            equality_hash(&[map(vec![(Value::I64(1), at(1)), (Value::I64(2), at(2))])], "UTC"),
            equality_hash(&[map(vec![(Value::I64(2), at(2)), (Value::I64(1), at(1))])], "UTC"),
        );
        let sets: std::collections::HashSet<u32> = (0..1_000i64)
            .map(|second| equality_hash(&[Value::Set(vec![at(second), at(second + 1)])], "UTC"))
            .collect();
        assert!(sets.len() > 990, "same-size sets spread: {} distinct hashes", sets.len());
    }

    #[test]
    fn distinct_nested_date_times_spread_across_hashes() {
        let hashes: std::collections::HashSet<u32> = (0..1_000i64)
            .map(|second| equality_hash(&[wrapped(timestamp(second * 1_000_000, rtdb_value::logical::TimeUnit::Microsecond, None))], "UTC"))
            .collect();
        assert!(hashes.len() > 990, "{} distinct hashes", hashes.len());
    }

    #[test]
    fn transit_comparison_scopes_release_between_cells_rows_and_failures() {
        let value = Value::Transit(encode_msgpack(&TransitValue::Integer(7)).unwrap());
        let row = [value.clone(),value];
        let memory = rtdb_budget::memory::MemoryBudget::new(32 * 1024);
        for _ in 0..64 {
            assert!(rows_equal(&row,&row,"UTC",&memory).unwrap());
            assert_eq!(memory.used_bytes(),0);
        }
        assert!(rows_equal(&[Value::Transit(vec![0xc1])],&row[..1],"UTC",&memory).is_err());
        assert_eq!(memory.used_bytes(),0);
    }
}
