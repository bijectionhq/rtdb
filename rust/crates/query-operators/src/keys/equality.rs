use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, order::OrderKey, uri::UriParts, value::Value, zone::ZoneId};

use crate::ScalarKey;
#[cfg(test)]
use {crate::keys::hash_values, rtdb_lang::null_eq_in_timezone, std::sync::Arc};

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
/// A date or timestamp equals one of another unit or zone once the session zone places it, so it hashes as the
/// instant it is placed at, at any depth inside lists and structs.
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
            rtdb_value::list_value::ListView::TimeBins(_) => true,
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
            JoinHash::in_zone(timezone).placed(|zone| OrderKey::from_value(value, zone)),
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

pub(super) fn fold_member(hash: u32, member: u32) -> u32 { hash.wrapping_mul(31).wrapping_add(member) }

/// The hash a join or a membership test keys its table by.
///
/// A row outside the probe's bucket is skipped without being compared, so any two values SQL equality calls equal in
/// the session zone share this hash. It may be coarser than equality and never finer.
#[derive(Clone, Copy)]
pub struct JoinHash { zone: Option<ZoneId> }

impl JoinHash {
    /// In a zone that does not parse nothing is placed, and comparing two date-times reports it.
    pub fn in_zone(timezone: &str) -> Self { Self { zone: ZoneId::parse(timezone).ok() } }

    /// Both zeros share a hash, and a URI hashes as its other spellings do.
    pub fn scalar(self, key: ScalarKey<'_>) -> u32 {
        match key {
            ScalarKey::Float(value) if value == 0.0 => ScalarKey::Float(0.0).hash(),
            ScalarKey::Uri(text) => UriParts::parse(text).map_or(0, |uri| uri.java_hash_code() as u32),
            key => key.hash(),
        }
    }

    /// The hash of the instant a date or timestamp is placed at. Values that cannot be placed share one hash, and
    /// comparing them reports why.
    ///
    /// Two readings that a zone skipped can resolve to different instants, one of them equal to a date and one to a local
    /// time of that same midnight, so every instant that stands for a skipped reading hashes as the transition.
    pub(super) fn placed<'a>(self, place: impl FnOnce(ZoneId) -> Result<OrderKey<'a>>) -> u32 {
        let Some(zone) = self.zone else { return TEMPORAL_HASH; };
        let (seconds, nanos) = match place(zone) {
            Ok(OrderKey::Day(day)) => (day.wrapping_mul(86_400), 0),
            Ok(OrderKey::Local(local)) => (local.instant().seconds(), local.instant().nanos()),
            Ok(OrderKey::Instant(instant)) => (instant.seconds(), instant.nanos()),
            _ => return TEMPORAL_HASH,
        };
        fold_member(ScalarKey::Signed(zone.gap_representative(seconds)).hash(), nanos) ^ TEMPORAL_HASH
    }

    pub fn value(self, value: &Value) -> Result<u32> {
        if let Some(key) = ScalarKey::from_value(value) { return Ok(self.scalar(key)); }
        let integer = |value: i128| ScalarKey::Signed(value as i64).hash();
        Ok(match value {
            Value::F16(_) => self.scalar(rtdb_value::numeric::number(value).map_or(ScalarKey::Null, ScalarKey::Float)),
            Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) | Value::Timestamp { .. } =>
                self.placed(|zone| OrderKey::from_value(value, zone)),
            // Two units, widths or splits of one length of time are equal.
            Value::Time { .. } | Value::Duration { .. } | Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. }
            | Value::IntervalMonthDayNano { .. } | Value::IntervalMonthDayMicro { .. } => match OrderKey::from_value(value, ZoneId::utc()) {
                Ok(OrderKey::TimeNanos(nanos) | OrderKey::DurationNanos(nanos) | OrderKey::IntervalDayNanos(nanos)) => integer(nanos),
                Ok(OrderKey::IntervalYearMonth(months)) => integer(months.into()),
                Ok(OrderKey::IntervalDayTime { days, millis }) => fold_member(integer(days.into()), integer(millis.into())),
                Ok(OrderKey::IntervalMonthDayNano { months, days, nanos }) =>
                    fold_member(fold_member(integer(months.into()), integer(days.into())), integer(nanos.into())),
                _ => 0,
            },
            Value::List(values) | Value::FixedSizeList(values) => values.iter()
                .try_fold(0, |hash, member| Ok::<_, Anomaly>(fold_member(hash, self.value(member.as_ref())?)))?,
            // Members, entries and fields compare whatever order they arrive in, so their hashes add up.
            Value::Set(values) => self.unordered(values.iter().map(|member| self.value(member)))?,
            Value::Map { entries, .. } => self.unordered(entries.iter()
                .map(|(key, value)| Ok::<_, Anomaly>(fold_member(self.value(key)?, self.value(value)?))))?,
            Value::Struct(fields) => self.unordered(fields.iter()
                .map(|(name, value)| Ok::<_, Anomaly>(fold_member(field_name_hash(name), self.value(value)?))))?,
            Value::Uri(_) => 0,
            value => rtdb_columnar::hash_value(value, 0)? as u32,
        })
    }

    fn unordered(self, mut members: impl Iterator<Item = Result<u32>>) -> Result<u32> {
        members.try_fold(0u32, |sum, member| Ok(sum.wrapping_add(combine_equality_hash(0, member?))))
    }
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
        let canonical = [Value::Uri("http://example.com/%AB".into())];
        let right = [Value::Uri("http://example.com/%AC".into())];
        let memory = rtdb_budget::memory::MemoryBudget::new(4096);
        assert!(!rtdb_lang::null_eq(&left[0], &right[0], &equality_scope()).unwrap());
        assert!(!rows_equal(&left,&right,"UTC",&memory).unwrap());
        assert!(rtdb_lang::null_eq(&left[0], &canonical[0], &equality_scope()).unwrap());
        // Candidate matching first uses the byte-wise vector hash, even for equal URI objects.
        assert!(!rows_equal(&left, &canonical, "UTC", &memory).unwrap());
        assert!(rows_equal(&canonical, &canonical, "UTC", &memory).unwrap());
        assert_eq!(memory.used_bytes(),0);
        let too_small = rtdb_budget::memory::MemoryBudget::new(4095);
        assert!(rows_equal(&left,&right,"UTC",&too_small).is_err());
        assert_eq!(too_small.used_bytes(),0);
    }
}

#[cfg(test)]
mod equality_allocation_tests {
    use super::*;

    #[test]
    fn packed_temporal_lists_share_the_hash_of_equivalent_scalar_lists() {
        let ty = LogicalType::Scalar(rtdb_value::logical::ScalarType::DateDay);
        let field = std::sync::Arc::new(rtdb_columnar::to_field("item", &ty).unwrap());
        let array = std::sync::Arc::new(arrow_array::Date32Array::from(vec![1]));
        let packed = Value::List(rtdb_value::list_value::ListValue::from_scalar_arrow(field, array).unwrap());
        let packed = [packed];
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
}

#[cfg(test)]
mod join_hash_tests {
    use super::*;
    use rtdb_value::{logical::TimeUnit::{Microsecond, Millisecond, Nanosecond, Second}, ordered::StructFields};

    #[test]
    fn values_sql_equality_calls_equal_share_a_join_hash() {
        let timestamp = |value, unit, zone: Option<&str>| Value::Timestamp { value, unit, timezone: zone.map(str::to_owned) };
        let fields = |reversed: bool| {
            let fields = [("a".to_owned(), Value::F64(0.0)), ("b".to_owned(), Value::I64(1))];
            Value::Struct(if reversed { let [a, b] = fields; StructFields::from([b, a]) } else { StructFields::from(fields) })
        };
        let mut values = vec![
            // Midnight in Tokyo on 2026-01-01 as a date, an instant and a local time.
            Value::DateDay(20_454), timestamp(1_767_193_200, Second, Some("UTC")), timestamp(1_767_225_600, Second, None),
            timestamp(1_767_225_600_000, Millisecond, None),
            // One instant whose seconds round apart in two units.
            timestamp(1_835_899_331_714_642_000, Nanosecond, Some("UTC")), timestamp(1_835_899_331_714_642, Microsecond, Some("UTC")),
            // A local time New York skips, the later one it resolves with, and their instant.
            timestamp(1_772_937_000, Second, None), timestamp(1_772_937_000_000, Millisecond, None), timestamp(1_772_940_600, Second, None),
            timestamp(1_772_955_000, Second, Some("UTC")),
            // Toronto skipped 23:30 to 00:30 over this midnight, here with both instants that stand for it.
            Value::DateDay(-18_539), timestamp(-1_601_769_600, Second, None), timestamp(-1_601_753_400, Second, Some("UTC")), timestamp(-1_601_751_600, Second, Some("UTC")),
            // Apia had no 2011-12-30.
            Value::DateDay(15_338), Value::DateDay(15_339),
            Value::F64(0.0), Value::F64(-0.0), Value::F32(-0.0), Value::F16(0x8000), Value::I64(0),
            Value::I64(1 << 53), Value::F64((1_i64 << 53) as f64), Value::I64((1 << 53) + 1), Value::F64(f64::NAN),
            Value::Uri("http://example.test/%ab".into()), Value::Uri("HTTP://EXAMPLE.test/%AB".into()),
            Value::Utf8("k".into()), Value::Binary(b"k".to_vec()),
            Value::Time { value: 1, unit: Second, bit_width: 32 }, Value::Time { value: 1_000_000, unit: Microsecond, bit_width: 64 },
            Value::Duration { value: 1_835_899_331_714_642, unit: Microsecond }, Value::Duration { value: 1_835_899_331_714_642_000, unit: Nanosecond },
            Value::IntervalMonthDayNano { months: 0, days: 1, nanoseconds: 0 },
            Value::IntervalMonthDayNano { months: 0, days: 0, nanoseconds: 86_400_000_000_000 },
            Value::list(vec![Value::F64(0.0)]), Value::list(vec![Value::F64(-0.0)]), Value::list(vec![Value::I64(0)]),
            fields(false), fields(true),
        ];
        values.push(Value::list(vec![Value::DateDay(20_454)]));
        values.push(Value::list(vec![timestamp(1_767_225_600, Second, None)]));
        let scope = rtdb_budget::allocation::AllocationScope::new(&rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
        let mut met = 0;
        for zone in ["UTC", "Asia/Tokyo", "America/New_York", "America/Toronto", "Pacific/Apia"] {
            let hashing = JoinHash::in_zone(zone);
            for (index, left) in values.iter().enumerate() {
                for right in &values[index + 1..] {
                    if rtdb_lang::sql_eq_in_timezone(left, right, zone, &scope).unwrap() == Some(true) {
                        met += 1;
                        assert_eq!(hashing.value(left).unwrap(), hashing.value(right).unwrap(), "{left:?} = {right:?} in {zone}");
                    }
                }
            }
        }
        assert!(met > 40, "the values meet each other: {met}");
    }
}
