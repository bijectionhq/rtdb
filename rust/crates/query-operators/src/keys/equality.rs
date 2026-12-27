use std::{borrow::Cow, hash::{Hash, Hasher}};

use rtdb_value::{decimal_float::decimal_bytes_to_f64, error::Result, gather::{Gather, gather}, list_value::ListView, order::{DecimalCoeff, OrderKey, TimePlace}, scalar_order::Numeral, uri::UriParts, value::Value, zone::ZoneId};

use crate::{ScalarKey, keys::{KeyPurpose, NullEquality, member_hash::{add_member, fold_member, interval_hash}, number_word::NumberWord}};
#[cfg(test)]
use std::sync::Arc;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod equality_step;

use super::batch::list_node::{ListNode, list};
use equality_step::Holds;

pub(super) fn has_uri(value: &Value) -> bool {
    match value {
        Value::Uri(_) => true,
        Value::Set(values) => values.iter().any(has_uri),
        Value::List(values) | Value::FixedSizeList(values) => list_has_uri(values.view()),
        Value::Struct(fields) => fields.values().any(has_uri),
        Value::Map { entries, .. } => entries.iter().any(entry_has_uri),
        _ => false,
    }
}

/// A list that is held in a packed form holds no URI.
fn list_has_uri(view: ListView<'_>) -> bool {
    if let ListView::Values(values) = view { values.iter().any(has_uri) } else { false }
}

fn entry_has_uri((key, value): &(Value, Value)) -> bool { has_uri(key) || has_uri(value) }

/// Whether a grouping puts two rows together: SQL equality with NULL beside NULL, URIs included.
#[cfg(test)]
fn rows_equal(left: &[Value], right: &[Value], timezone: &str, _memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<bool> {
    if left.len() != right.len() { return Ok(false); }
    for (left, right) in left.iter().zip(right) {
        if !rtdb_lang::same_group_in_timezone(left, right, timezone)? { return Ok(false); }
    }
    Ok(true)
}

/// The hash a grouping index keys a row by.
#[cfg(test)]
pub(super) fn group_hash(values: &[Value], timezone: &str) -> u32 {
    let hashing = KeyHash::group(timezone);
    values.iter().fold(0, |hash, value| crate::keys::combine_cell_hash(hash, hashing.value(value).unwrap() as i32))
}

const TEMPORAL_HASH: u32 = 0x7e3a_11c5;

/// The hash a table of keys is built by, with the equality it follows.
///
/// A row outside the probe's bucket is skipped without being compared, so any two values that equality puts together in
/// the session zone share this hash. It may be coarser than equality and never finer, in groups as in joins.
///
/// Contract, for every two values and at every depth (Lean `RTDB.Query.KeyHash.hash_of_together`):
/// `same_sql_group(a, b)` implies `group.value(a) == group.value(b)`, and `sql_eq(a, b) == Some(true)` implies the same of
/// `join`. A leaf hashes only what its equality reads: a number its [`NumberWord`] (verified area `equal_keys`, so `=`
/// across numbers never splits a bucket), with one zero and one NaN, and a text, keyword, binary or UUID its bytes alone, whatever its type. A date or
/// a time hashes its normal form (`Time.hash_of_same`), and so does a URI (`rtdb_value::uri::UriForm`). The members of a set, a map or a struct are summed,
/// because equality sorts them first (`unordered_of_tied`, Verus `member_hash` and `rtdb_value::gather`).
#[derive(Clone, Copy)]
pub struct KeyHash { zone: Option<ZoneId>, purpose: KeyPurpose }

impl KeyHash {
    /// For a join or a membership test, which compare keys as a filter does.
    /// In a zone that does not parse nothing is placed, and comparing two date-times reports it.
    pub fn join(timezone: &str) -> Self { Self { zone: ZoneId::parse(timezone).ok(), purpose: KeyPurpose::Pair } }

    /// For GROUP BY, DISTINCT, set operations, window partitions and distinct aggregates.
    pub fn group(timezone: &str) -> Self { Self { purpose: KeyPurpose::Group, ..Self::join(timezone) } }


    /// The equality the hash follows. A join or a membership test never pairs a NULL.
    pub(crate) fn equality(self) -> NullEquality { self.purpose.nulls() }

    /// The hash of a cell that a direct reader gives ([`Self::key`]).
    pub fn scalar(self, key: ScalarKey<'_>) -> u32 { self.key(&key.order_key()) }

    /// The hash of a key without members.
    /// It reads only the key's [`Word`](rtdb_value::order::Word), and equal keys have one word
    /// (verified `order::key_word::equal_heads_have_one_word`), because the one zone of this hash places every date and time
    /// of a table (`OrderKey::from_day`, `OrderKey::from_timestamp`) and [`nearest`] reads only the value of a number. A URI
    /// can be written in more ways than one and is read by its normal form.
    fn key(self, key: &OrderKey<'_>) -> u32 {
        use word_step::HashInput as H;
        match word_step::hash_input_step(key.word(nearest)) {
            H::Fixed(hash) => hash,
            H::Number(bits) => number(NumberWord::double(bits)),
            H::Bytes(bytes) => rtdb_columnar::xxhash32(bytes, 0),
            H::Uri(text) => equality_step::uri_word(UriParts::parse(text).map(|uri| fnv(uri.form()))),
            H::Time(place) => time_hash(place),
            H::One(count) => integer(equality_step::signed_count(count)),
            H::Two(first, second) => fold_member(integer(first), integer(second)),
            H::Three(first, second, third) => interval_hash(integer(first), integer(second), integer(third)),
        }
    }

    /// The hash of a date or timestamp, by the normal form that decides its equality in the session zone.
    /// Values that cannot be placed share one hash, and comparing them reports why.
    pub(super) fn placed<'a>(self, place: impl FnOnce(ZoneId) -> Result<OrderKey<'a>>) -> u32 {
        self.zone.and_then(|zone| place(zone).ok()).map_or(TEMPORAL_HASH, |key| self.key(&key))
    }

    /// The one walk over the members is [`gather`]. A list folds them in their order. The members of a set, the entries of
    /// a map and the fields of a struct compare whatever order they arrive in, so their hashes add up.
    pub fn value(self, value: &Value) -> Result<u32> {
        self.level(&Keyed::Value(Cow::Borrowed(value)))
    }

    /// Gather a level while its parent is borrowed, even when a packed cell supplied an owned value.
    fn level(self, node: &Keyed<'_>) -> Result<u32> {
        let root = list(node, 0, equality_step::member_count(node.holds()));
        gather(&root, |request| match request {
            ListNode::List(parent, ..) => self.says(parent),
            ListNode::Cell(parent, at) => Ok(Gather::Leaf(self.level(&parent.child(*at)?)?)),
        }, fold_member, |sum, member| add_member(sum, combine_equality_hash(0, member)))
    }

    fn says(self, node: &Keyed<'_>) -> Result<Gather> {
        Ok(match node {
            Keyed::Entry(..) | Keyed::Field(..) => Gather::Fold,
            Keyed::Name(name) => Gather::Leaf(fnv(*name)),
            Keyed::Value(value) => match value.as_ref() {
                Value::List(_) | Value::FixedSizeList(_) => Gather::Fold,
                Value::Set(_) | Value::Map { .. } | Value::Struct(_) => Gather::Sum,
                leaf => Gather::Leaf(self.leaf(leaf)?),
            },
        })
    }

    /// The hash of a value without members: that of the key by which it is compared.
    fn leaf(self, value: &Value) -> Result<u32> {
        Ok(match value {
            Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) | Value::Timestamp { .. } =>
                self.placed(|zone| OrderKey::from_value(value, zone)),
            // This refuses a decimal whose coefficient does not have its declared width.
            Value::Decimal(value) => number(NumberWord::double(rtdb_columnar::decimal_double(value)?.to_bits())),
            // No zone moves any other value.
            value => self.key(&OrderKey::from_value(value, ZoneId::utc())?),
        })
    }
}

/// A node of a key as its hash reads it: a value, an entry of a map with its key and value, or a field with its name and
/// value.
enum Keyed<'a> {
    Value(Cow<'a, Value>),
    Entry(&'a Value, &'a Value),
    Field(&'a str, &'a Value),
    Name(&'a str),
}

impl<'a> Keyed<'a> {
    fn at(value: &'a Value, at: usize) -> Option<Self> {
        match value {
            Value::List(values) | Value::FixedSizeList(values) => values.get(at).map(Self::Value),
            Value::Set(values) => values.get(at).map(|member| Self::Value(Cow::Borrowed(member))),
            Value::Map { entries, .. } => entries.get(at).map(|(key, value)| Self::Entry(key, value)),
            Value::Struct(fields) => fields.get_index(at).map(|(name, value)| Self::Field(name, value)),
            _ => None,
        }
    }

    fn holds(&self) -> Holds {
        match self {
            Self::Entry(..) | Self::Field(..) => Holds::Pair,
            Self::Name(_) => Holds::Nothing,
            Self::Value(value) => match value.as_ref() {
                Value::List(values) | Value::FixedSizeList(values) => Holds::Members(values.len()),
                Value::Set(values) => Holds::Members(values.len()),
                Value::Map { entries, .. } => Holds::Members(entries.len()),
                Value::Struct(fields) => Holds::Members(fields.len()),
                _ => Holds::Nothing,
            },
        }
    }

    fn child(&self, at: usize) -> Result<Keyed<'_>> {
        match self {
            Self::Value(value) => Keyed::at(value.as_ref(), at),
            Self::Entry(key, value) => Some(Keyed::Value(Cow::Borrowed(equality_step::pair_at(at, *key, *value)))),
            Self::Field(name, value) => Some(equality_step::pair_at(at, Keyed::Name(name), Keyed::Value(Cow::Borrowed(*value)))),
            Self::Name(_) => None,
        }.ok_or_else(|| crate::broken("A key has fewer members than its declared shape"))
    }
}

fn time_hash(place: TimePlace) -> u32 {
    let hash = |seconds, nanos| fold_member(integer(equality_step::signed_count(seconds)), nanos);
    match place {
        TimePlace::At { seconds, nanos } => hash(seconds, nanos),
        TimePlace::Skipped { seconds, nanos } => equality_step::skipped_hash(hash(seconds, nanos)),
    }
}

fn integer(value: i64) -> u32 { number(NumberWord::integer(value)) }

/// The bits of the double nearest to a number. Trusted (`order::key_word::rounds`): the rounding reads only the value, and
/// the double nearest to a double is that double.
fn nearest(key: &OrderKey<'_>) -> u64 {
    match key {
        OrderKey::Int(value) => *value as f64,
        OrderKey::Float(value) => value.get(),
        OrderKey::Decimal { unscaled: DecimalCoeff::I128(value), scale } => decimal_bytes_to_f64(&value.to_be_bytes(), *scale),
        OrderKey::Decimal { unscaled: DecimalCoeff::Bytes(bytes), scale } => decimal_bytes_to_f64(bytes, *scale),
        _ => 0.0,
    }.to_bits()
}

/// The hash of a number. The integer and the double that `=` puts together round to one double.
fn number(word: NumberWord) -> u32 {
    let nearest = match word.read() {
        Numeral::Integer(value) => value as f64,
        Numeral::Double(bits) => f64::from_bits(bits),
    };
    rtdb_columnar::xxhash32(&nearest.to_bits().to_be_bytes(), 0)
}

/// FNV-1a over what a value gives its derived hash.
struct Fnv(u32);

impl Hasher for Fnv {
    fn write(&mut self, bytes: &[u8]) { self.0 = equality_step::with_bytes(self.0, bytes); }
    fn finish(&self) -> u64 { self.0.into() }
}

fn fnv(value: impl Hash) -> u32 {
    let mut state = Fnv(0x811c_9dc5);
    value.hash(&mut state);
    state.0
}

fn combine_equality_hash(hash: u32, cell: u32) -> u32 { equality_step::with_cell(hash, cell) }

#[cfg(test)]
mod uri_equality_tests {
    use super::*;

    fn equality_scope() -> rtdb_budget::allocation::AllocationScope {
        rtdb_budget::allocation::AllocationScope::new(&rtdb_budget::memory::MemoryBudget::new(64 * 1024 * 1024)).unwrap()
    }

    #[test]
    fn a_group_puts_together_the_spellings_of_one_uri_and_shares_their_hash() {
        let left = [Value::Uri("HTTP://EXAMPLE.com/%ab".into())];
        let canonical = [Value::Uri("http://example.com/%AB".into())];
        let right = [Value::Uri("http://example.com/%AC".into())];
        let memory = rtdb_budget::memory::MemoryBudget::new(4096);
        assert_eq!(rtdb_lang::sql_eq(&left[0], &right[0], &equality_scope()).unwrap(), Some(false));
        assert!(!rows_equal(&left,&right,"UTC",&memory).unwrap());
        assert_eq!(rtdb_lang::sql_eq(&left[0], &canonical[0], &equality_scope()).unwrap(), Some(true));
        assert!(rows_equal(&left, &canonical, "UTC", &memory).unwrap());
        assert_eq!(group_hash(&left, "UTC"), group_hash(&canonical, "UTC"));
        assert_eq!(memory.used_bytes(),0);
    }
}

#[cfg(test)]
mod equality_allocation_tests {
    use super::*;
    use rtdb_value::logical::LogicalType;

    #[test]
    fn packed_temporal_lists_share_the_hash_of_equivalent_scalar_lists() {
        let ty = LogicalType::Scalar(rtdb_value::logical::ScalarType::DateDay);
        let field = std::sync::Arc::new(rtdb_columnar::to_field("item", &ty).unwrap());
        let array = std::sync::Arc::new(arrow_array::Date32Array::from(vec![1]));
        let packed = Value::List(rtdb_value::list_value::ListValue::from_scalar_arrow(field, array).unwrap().unwrap());
        let packed = [packed];
        let scalar = [Value::list(vec![Value::DateDay(1)])];
        assert!(matches!(packed[0].list_view(), Some(rtdb_value::list_value::ListView::Scalars(_))));
        assert_eq!(group_hash(&packed, "UTC"), group_hash(&scalar, "UTC"));
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        assert!(rows_equal(&packed, &scalar, "UTC", &memory).unwrap());
    }

    fn timestamp(value: i64, unit: rtdb_value::logical::TimeUnit, timezone: Option<&str>) -> Value {
        Value::timestamp(value, unit, timezone.map(str::to_owned)).unwrap()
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
                assert_eq!(group_hash(&micros, "UTC"), group_hash(other, "UTC"), "{other:?}");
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
        assert_eq!(group_hash(&[set], "UTC"), group_hash(&[reordered], "UTC"));
        let structs = |first: bool| {
            let fields = [("at".to_owned(), at(1)), ("n".to_owned(), Value::I64(1))];
            let fields = if first { fields } else { let [a, b] = fields; [b, a] };
            Value::Set(vec![Value::Struct(rtdb_value::ordered::StructFields::from(fields))])
        };
        assert_eq!(group_hash(&[structs(true)], "UTC"), group_hash(&[structs(false)], "UTC"));
        let map = |entries: Vec<(Value, Value)>| Value::Map { entries, sorted: false };
        assert_eq!(
            group_hash(&[map(vec![(Value::I64(1), at(1)), (Value::I64(2), at(2))])], "UTC"),
            group_hash(&[map(vec![(Value::I64(2), at(2)), (Value::I64(1), at(1))])], "UTC"),
        );
        let sets: std::collections::HashSet<u32> = (0..1_000i64)
            .map(|second| group_hash(&[Value::Set(vec![at(second), at(second + 1)])], "UTC"))
            .collect();
        assert!(sets.len() > 990, "same-size sets spread: {} distinct hashes", sets.len());
    }

    #[test]
    fn distinct_nested_date_times_spread_across_hashes() {
        let hashes: std::collections::HashSet<u32> = (0..1_000i64)
            .map(|second| group_hash(&[wrapped(timestamp(second * 1_000_000, rtdb_value::logical::TimeUnit::Microsecond, None))], "UTC"))
            .collect();
        assert!(hashes.len() > 990, "{} distinct hashes", hashes.len());
    }
}

#[cfg(test)]
mod join_hash_tests {
    use super::*;
    use rtdb_value::{logical::TimeUnit::{Microsecond, Millisecond, Nanosecond, Second}, ordered::StructFields};

    #[test]
    fn a_wide_count_keeps_its_low_sign_and_an_interval_keeps_all_three_hashes() {
        for hashing in [KeyHash::join("UTC"), KeyHash::group("UTC")] {
            for (count, low) in [(i128::MIN, 0), (i128::MAX, -1), (1i128 << 63, i64::MIN), (-(1i128 << 64) + 7, 7)] {
                assert_eq!(hashing.key(&OrderKey::DurationNanos(count)), integer(low));
            }
            let interval = OrderKey::IntervalMonthDayNano { months: -2, days: 7, nanos: 43 };
            assert_eq!(hashing.key(&interval), fold_member(fold_member(integer(-2), integer(7)), integer(43)));
            assert_eq!(hashing.key(&OrderKey::Uri(Cow::Borrowed("bad%"))), 0);
        }
    }

    #[test]
    fn nested_fields_and_entries_fold_both_children_before_the_unordered_sum() {
        let map = Value::Map { entries: vec![(Value::Bool(true), Value::Bool(false))], sorted: false };
        let value = Value::Struct(StructFields::from([("key".to_owned(), Value::list(vec![map, Value::Bool(true)]))]));
        let entry = fold_member(17, 19);
        let list = fold_member(combine_equality_hash(0, entry), 17);
        let field = fold_member(fnv("key"), list);
        for hashing in [KeyHash::join("UTC"), KeyHash::group("UTC")] {
            assert_eq!(hashing.value(&value).unwrap(), combine_equality_hash(0, field));
            let forward = (Value::Bool(true), Value::Bool(false));
            let reverse = (Value::Bool(false), Value::Bool(true));
            let both = add_member(combine_equality_hash(0, entry), combine_equality_hash(0, fold_member(19, 17)));
            for entries in [vec![forward.clone(), reverse.clone()], vec![reverse, forward]] {
                assert_eq!(hashing.value(&Value::Map { entries, sorted: false }).unwrap(), both);
            }
        }
    }

    #[test]
    fn every_nan_shares_each_hash_and_both_zeros_share_one() {
        let nans = [Value::F64(f64::NAN), Value::F64(f64::from_bits(0xfff8_0000_0000_0123)), Value::F32(-f32::NAN), Value::F16(0xfe01)];
        for hashing in [KeyHash::join("UTC"), KeyHash::group("UTC")] {
            for nan in &nans {
                assert_eq!(hashing.value(nan).unwrap(), hashing.value(&nans[0]).unwrap(), "{nan:?}");
                assert_eq!(hashing.value(&Value::list(vec![nan.clone()])).unwrap(), hashing.value(&Value::list(vec![nans[0].clone()])).unwrap());
            }
            let zeros = hashing.value(&Value::F64(0.0)).unwrap() == hashing.value(&Value::F64(-0.0)).unwrap();
            assert!(zeros);
        }
    }

    #[test]
    fn values_equality_puts_together_share_a_hash() {
        let timestamp = |value, unit, zone: Option<&str>| Value::timestamp(value, unit, zone.map(str::to_owned)).unwrap();
        let fields = |reversed: bool| {
            let fields = [("a".to_owned(), Value::F64(0.0)), ("b".to_owned(), Value::I64(1))];
            Value::Struct(if reversed { let [a, b] = fields; StructFields::from([b, a]) } else { StructFields::from(fields) })
        };
        let decimal = |unscaled: i128, scale| Value::Decimal(rtdb_value::decimal_text::DecimalValue {
            unscaled: unscaled.to_be_bytes().to_vec(), precision: 38, scale, bit_width: 128,
        });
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
            Value::I64(1 << 53), Value::F64((1_i64 << 53) as f64), Value::I64((1 << 53) + 1), Value::F64(f64::NAN), Value::F64(f64::from_bits(0xfff8_0000_0000_0123)), Value::F32(-f32::NAN),
            Value::Uri("http://example.test/%ab".into()), Value::Uri("HTTP://EXAMPLE.test/%AB".into()),
            Value::U32(4_000_000_000), Value::I64(4_000_000_000), Value::U64(1 << 63), Value::F64((1_u64 << 63) as f64),
            decimal(0, 3), decimal(4_000_000_000_000, 3), decimal(1 << 53, 0), decimal(((1 << 53) + 1) * 10, 1),
            Value::Utf8("k".into()), Value::Binary(b"k".to_vec()), Value::Keyword(rtdb_value::id::Keyword::from_name("k")), Value::FixedSizeBinary(b"k".to_vec()),
            Value::Uuid([7; 16]), Value::Binary(vec![7; 16]), Value::Oid(0), Value::RegClass(0),
            Value::TimestampTzRange(rtdb_value::period_relation::Period::new(Some(1), Some(2)).unwrap()), Value::TimestampTzRange(rtdb_value::period_relation::Period::new(Some(1), Some(2)).unwrap()),
            Value::Time { value: 1, unit: Second, bit_width: 32 }, Value::Time { value: 1_000_000, unit: Microsecond, bit_width: 64 },
            Value::Duration { value: 1_835_899_331_714_642, unit: Microsecond }, Value::Duration { value: 1_835_899_331_714_642_000, unit: Nanosecond },
            Value::IntervalMonthDayNano { months: 0, days: 1, nanoseconds: 0 },
            Value::IntervalMonthDayNano { months: 0, days: 0, nanoseconds: 86_400_000_000_000 },
            Value::list(vec![Value::F64(0.0)]), Value::list(vec![Value::F64(-0.0)]), Value::list(vec![Value::I64(0)]),
            fields(false), fields(true),
            Value::list(vec![Value::F64(1.0), Value::Null]), Value::list(vec![Value::I64(1), Value::Null]),
        ];
        values.push(Value::list(vec![Value::DateDay(20_454)]));
        values.push(Value::list(vec![timestamp(1_767_225_600, Second, None)]));
        // Each value again inside a list, a set, a map and a struct, two levels deep.
        let leaves = values.clone();
        for leaf in leaves {
            let list = Value::list(vec![Value::Null, leaf.clone()]);
            values.push(Value::Struct(StructFields::from([("a".to_owned(), list.clone())])));
            values.push(Value::Map { entries: vec![(Value::I64(1), leaf.clone())], sorted: false });
            values.push(Value::Set(vec![leaf, Value::Null]));
            values.push(list);
        }
        let scope = rtdb_budget::allocation::AllocationScope::new(&rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
        let mut met = 0;
        for zone in ["UTC", "Asia/Tokyo", "America/New_York", "America/Toronto", "Pacific/Apia"] {
            let (joined, grouped) = (KeyHash::join(zone), KeyHash::group(zone));
            for (index, left) in values.iter().enumerate() {
                for right in &values[index + 1..] {
                    if rtdb_lang::sql_eq_in_timezone(left, right, zone, &scope).unwrap() == Some(true) {
                        met += 1;
                        assert_eq!(joined.value(left).unwrap(), joined.value(right).unwrap(), "{left:?} = {right:?} in {zone}");
                    }
                    if rtdb_lang::same_group_in_timezone(left, right, zone).unwrap() {
                        assert_eq!(grouped.value(left).unwrap(), grouped.value(right).unwrap(), "{left:?} groups with {right:?} in {zone}");
                    }
                }
            }
        }
        assert!(met > 40, "the values meet each other: {met}");
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod word_step {
    use super::equality_step;
    use rtdb_value::order::{TimePlace, Word};
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
    pub(super) enum HashInput<'a> {
        Fixed(u32), Number(u64), Bytes(&'a [u8]), Uri(&'a str), Time(TimePlace),
        One(i128), Two(i64, i64), Three(i64, i64, i64),
    }

    /// The member walk owns collections. Interval parts sign-extend before folding.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match word {
            Word::Absent | Word::Members => HashInput::Fixed(0),
            Word::Truth(truth) => HashInput::Fixed(if truth { 17u32 } else { 19u32 }),
            Word::Number(bits) => HashInput::Number(bits),
            Word::Bytes(bytes) => HashInput::Bytes(bytes),
            Word::Uri(text) => HashInput::Uri(text),
            Word::Time(place) => HashInput::Time(place),
            Word::One(count) => HashInput::One(count),
            Word::Two(a, b) => HashInput::Two(a, b),
            Word::Three(a, b, c) => HashInput::Three(a as i64, b as i64, c),
        },
    ))]
    pub(super) fn hash_input_step<'a>(word: Word<'a>) -> HashInput<'a> {
        match word {
            Word::Absent | Word::Members => HashInput::Fixed(0),
            Word::Truth(truth) => HashInput::Fixed(equality_step::truth_hash(truth)),
            Word::Number(bits) => HashInput::Number(bits),
            Word::Bytes(bytes) => HashInput::Bytes(bytes),
            Word::Uri(text) => HashInput::Uri(text),
            Word::Time(place) => HashInput::Time(place),
            Word::One(count) => HashInput::One(count),
            Word::Two(first, second) => HashInput::Two(first, second),
            Word::Three(first, second, third) => HashInput::Three(first as i64, second as i64, third),
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn interval_components_keep_their_order_and_signs() {
    use word_step::{HashInput, hash_input_step};
    use rtdb_value::order::Word;
    assert!(matches!(hash_input_step(Word::Three(-3, 5, 7)), HashInput::Three(-3, 5, 7)));
}
