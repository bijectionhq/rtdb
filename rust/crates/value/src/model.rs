//! Typed cell values and their column declarations.
use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, collections::BTreeMap};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod charge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_type;
pub use decimal_type::{decimal_digits, decimal_scale, DECIMAL_END, MAX_DECIMAL_PRECISION};

/// Narrowing to a vector component must preserve the order word, including the sign of zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (key as nat == crate::float_bits::word_of(widened_bits)),
))]
fn typed_key_matches(key: u64, widened_bits: u64) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { crate::float_bits::arithmetic(widened_bits); }
    key == crate::float_bits::key(widened_bits)
}

macro_rules! total_float {
    ($(#[$doc:meta])* $name:ident, $float:ty) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug)]
        #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
        pub struct $name(pub $float);

        impl $name {
            pub fn order_key(self) -> u64 {
                crate::float_order::f64_key(f64::from(self.0))
            }
        }

        // Human-readable records name identities. Binary history carries the
        // physical sample, including the original NaN payload.
        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                if serializer.is_human_readable() {
                    serializer.serialize_str(&format!("{:016x}", self.order_key()))
                } else {
                    self.0.serialize(serializer)
                }
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
                if !decoder.is_human_readable() {
                    return <$float>::deserialize(decoder).map(Self);
                }
                let text = String::deserialize(decoder)?;
                let Some(key) = rtdb_scalar::ordered_hex::parse_u64_hex16(&text) else {
                    return Err(serde::de::Error::custom("expected a 16-digit lowercase float key"));
                };
                #[allow(clippy::cast_possible_truncation)]
                let value = Self(crate::float_order::f64_from_key(key) as $float);
                if !typed_key_matches(key, f64::from(value.0).to_bits()) {
                    return Err(serde::de::Error::custom("invalid typed float order key"));
                }
                Ok(value)
            }
        }

        impl PartialEq for $name {
            fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
        }

        impl Eq for $name {}

        impl std::hash::Hash for $name {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                std::hash::Hash::hash(&self.order_key(), state);
            }
        }

        impl Ord for $name {
            fn cmp(&self, other: &Self) -> Ordering {
                // Widening f32 preserves finite order and signed zero. NaN payloads do not participate.
                self.order_key().cmp(&other.order_key())
            }
        }

        impl PartialOrd for $name {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
        }
    };
}

total_float!(
    /// An f64 under the total order.
    F64,
    f64
);

total_float!(
    /// An f32 vector component under the total order.
    F32,
    f32
);

impl F64 {
    pub fn get(self) -> f64 { self.0 }

    /// The bits of the number, which a stored value keeps.
    pub fn bits(self) -> u64 { self.0.to_bits() }

    pub fn of_bits(bits: u64) -> Self { Self(f64::from_bits(bits)) }
}

impl F32 {
    /// The bits of the number, which a stored value keeps.
    pub fn bits(self) -> u32 { self.0.to_bits() }

    pub fn of_bits(bits: u32) -> Self { Self(f32::from_bits(bits)) }
}

impl From<F32> for f32 {
    fn from(value: F32) -> Self { value.0 }
}

#[cfg(test)]
mod float_tests {
    use super::*;
    use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};

    #[test]
    fn persisted_keys_reflect_order_and_binary_samples_keep_payloads() {
        let samples = [f64::NEG_INFINITY, -0.0, 0.0, f64::from_bits(1), f64::INFINITY, f64::NAN,
            f64::from_bits(0xfff0_0000_0000_0001)];
        for x in samples.map(F64) {
            let encoded = serde_json::to_string(&x).unwrap();
            assert_eq!(serde_json::from_str::<F64>(&encoded).unwrap(), x);
            let physical = bincode::serialize(&x).unwrap();
            assert_eq!(bincode::deserialize::<F64>(&physical).unwrap().0.to_bits(), x.0.to_bits());
            for y in samples.map(F64) {
                assert_eq!(x.cmp(&y), encoded.cmp(&serde_json::to_string(&y).unwrap()));
            }
        }
        assert!(serde_json::from_str::<F64>("0").is_err());
        assert!(serde_json::from_str::<F64>(r#""0000000000000000""#).is_err());
        assert!(serde_json::from_str::<F64>(r#""FFFFFFFFFFFFFFFF""#).is_err());
        assert!(serde_json::from_str::<F64>("null").is_err());
        assert!(serde_json::from_value::<F32>(serde_json::to_value(F64(1.0 + f64::EPSILON)).unwrap()).is_err());
        for sample in [F32(-0.0), F32(0.0), F32(f32::INFINITY), F32(f32::NAN), F32::of_bits(1)] {
            let key = serde_json::to_value(sample).unwrap();
            assert_eq!(serde_json::from_value::<F32>(key).unwrap(), sample);
        }
    }

    #[test]
    fn canonical_nested_floats_only_replace_nan_bits() {
        let value = Value::Struct(BTreeMap::from([("samples".into(), Value::List(vec![
            Value::Point { lon: F64::of_bits(0xfff0_0000_0000_0001), lat: F64(-0.0) },
            Value::Vector(vec![F32::of_bits(0xff80_0001), F32(-0.0), F32(f32::INFINITY), F32::of_bits(1)]),
        ]))]));
        let Value::Struct(fields) = value.canonical() else { panic!() };
        let Value::List(list) = &fields["samples"] else { panic!() };
        let [Value::Point { lon, lat }, Value::Vector(items)] = list.as_slice() else { panic!() };
        assert_eq!((lon.bits(), lat.bits()), (0x7ff8_0000_0000_0000, (-0.0_f64).to_bits()));
        assert_eq!(items.iter().map(|item| item.bits()).collect::<Vec<_>>(), [0x7fc0_0000, 0x8000_0000, 0x7f80_0000, 1]);
    }

    #[test]
    fn typed_floats_use_value_order_and_hash_equal_nans_together() {
        let hashes = BuildHasherDefault::<DefaultHasher>::default();
        let values = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY, f64::NAN,
            f64::from_bits(0xfff0_0000_0000_0001), f64::from_bits(0x7ff8_0000_0000_1234)];
        for left in values.map(F64) {
            for right in values.map(F64) {
                assert_eq!(left.cmp(&right), crate::float_order::cmp_f64(left.0, right.0));
                assert_eq!(left == right, left.cmp(&right).is_eq());
                if left == right {
                    assert_eq!(hashes.hash_one(left), hashes.hash_one(right));
                }
            }
        }

        let values = [f32::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f32::INFINITY, f32::NAN,
            f32::from_bits(0xff80_0001), f32::from_bits(0x7fc0_1234)];
        for left in values.map(F32) {
            for right in values.map(F32) {
                assert_eq!(left.cmp(&right), crate::float_order::cmp_f64(f64::from(left.0), f64::from(right.0)));
                assert_eq!(left == right, left.cmp(&right).is_eq());
                if left == right {
                    assert_eq!(hashes.hash_one(left), hashes.hash_one(right));
                }
            }
        }
        assert!(F64(-0.0) < F64(0.0));
        assert!(F32(-0.0) < F32(0.0));
        assert!(F64(f64::INFINITY) < F64(f64::NAN));
        assert!(F32(f32::INFINITY) < F32(f32::NAN));
    }
}

/// One typed value.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum Value {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(F64),
    Utf8(String),
    Binary(Vec<u8>),
    /// Microseconds since the Unix epoch, UTC.
    Timestamp(i64),
    /// A reference to a row's `_id`.
    Id(Vec<u8>),
    Vector(Vec<F32>),
    /// A WGS84 point, longitude then latitude in degrees.
    Point { lon: F64, lat: F64 },
    List(Vec<Value>),
    Struct(BTreeMap<String, Value>),
    Decimal { scale: u8, unscaled: i128 },
    /// A WGS84 XY geometry of any kind as its canonical WKB.
    Geometry(Vec<u8>),
}

impl Value {
    /// The one form of this value in the native typed profile: every NaN is one NaN, and the two zeros stay two values.
    /// SQL has another profile, where the zeros are one number.
    pub fn canonical(mut self) -> Self {
        self.normalize_floats();
        self
    }

    fn normalize_floats(&mut self) {
        match self {
            Self::List(values) => values.iter_mut().for_each(Self::normalize_floats),
            Self::Struct(fields) => fields.values_mut().for_each(Self::normalize_floats),
            leaf => normalize_leaf(leaf),
        }
    }
}

fn normalize_leaf(value: &mut Value) {
    match value {
        Value::Vector(values) => normalize_f32s(values),
        Value::Float64(value) => normalize_f64(value),
        Value::Point { lon, lat } => {
            let (x, y) = canonical_point(lon.bits(), lat.bits());
            *lon = F64::of_bits(x);
            *lat = F64::of_bits(y);
        }
        Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Utf8(_) | Value::Binary(_) | Value::Timestamp(_)
        | Value::Id(_) | Value::Decimal { .. } | Value::Geometry(_) | Value::List(_) | Value::Struct(_) => {}
    }
}

/// A leaf contributes its two byte counts directly. Containers lend their children to the caller's fold.
#[cfg_attr(verus_keep_ghost, verus_verify)]
enum Payload<'a> {
    Leaf { heap: usize, charged: usize },
    List(&'a [Value]),
    Struct(&'a BTreeMap<String, Value>),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Value {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Null)))]
    pub fn is_null(&self) -> bool { matches!(self, Self::Null) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> scale <= MAX_DECIMAL_PRECISION && -DECIMAL_END < unscaled < DECIMAL_END,
        out matches Some(value) ==> value == (Value::Decimal { scale: scale as u8, unscaled }),
    ))]
    pub fn decimal(unscaled: i128, scale: u32) -> Option<Self> {
        Some(Self::Decimal { scale: decimal_scale(unscaled, scale)?, unscaled })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match *self {
            Value::Null => out == Payload::Leaf { heap: 0, charged: 0 },
            Value::Bool(_) => out == Payload::Leaf { heap: 0, charged: 1 },
            Value::Int64(_) | Value::Float64(_) | Value::Timestamp(_) => out == Payload::Leaf { heap: 0, charged: 8 },
            Value::Point { .. } => out == Payload::Leaf { heap: 0, charged: 16 },
            Value::Decimal { .. } => out == Payload::Leaf { heap: 0, charged: 17 },
            Value::Utf8(text) => out matches Payload::Leaf { heap, charged }
                && heap == vstd::utf8::encode_utf8(text@).len() && charged == heap,
            Value::Binary(data) | Value::Id(data) | Value::Geometry(data) => out matches Payload::Leaf { heap, charged }
                && heap == data@.len() && charged == heap,
            Value::Vector(items) => out matches Payload::Leaf { heap, charged }
                && heap == charge::capped(items@.len() * vstd::layout::size_of::<F32>() as int)
                && charged == charge::capped(4 * items@.len() as int),
            Value::List(items) => out matches Payload::List(children) && children@ == items@,
            Value::Struct(fields) => out matches Payload::Struct(children) && *children == fields,
        },
    ))]
    fn payload(&self) -> Payload<'_> {
        match self {
            Self::Null => Payload::Leaf { heap: 0, charged: 0 },
            Self::Bool(_) => Payload::Leaf { heap: 0, charged: charge::BOOL },
            Self::Int64(_) | Self::Float64(_) | Self::Timestamp(_) => Payload::Leaf { heap: 0, charged: charge::WORD },
            Self::Point { .. } => Payload::Leaf { heap: 0, charged: charge::POINT },
            Self::Decimal { .. } => Payload::Leaf { heap: 0, charged: charge::DECIMAL },
            Self::Utf8(text) => Payload::Leaf { heap: text.as_str().as_bytes().len(), charged: text.as_str().as_bytes().len() },
            Self::Binary(data) | Self::Id(data) | Self::Geometry(data) => Payload::Leaf { heap: data.len(), charged: data.len() },
            Self::Vector(items) => Payload::Leaf {
                heap: items.len().saturating_mul(size_of::<F32>()),
                charged: charge::vector(items.len()),
            },
            Self::List(items) => Payload::List(items.as_slice()),
            Self::Struct(fields) => Payload::Struct(fields),
        }
    }
}

impl Value {
    /// The bytes this value holds in memory beyond its own slot, as a clone of it allocates them.
    pub fn heap_bytes(&self) -> usize {
        match self.payload() {
            Payload::Leaf { heap, .. } => heap,
            Payload::List(items) => items.iter().fold(0, |bytes, item| charge::plus(bytes, item.held_bytes())),
            Payload::Struct(fields) => fields_bytes(fields),
        }
    }

    /// The bytes this value holds in memory, its own slot included. [`Self::charged_bytes`] measures an envelope instead.
    pub fn held_bytes(&self) -> usize { charge::plus(size_of::<Self>(), self.heap_bytes()) }

    /// The value bytes a submit's envelope charges for this value: its payload at its fixed width, a struct's field
    /// names with their values, and nothing for `Null`.
    pub fn charged_bytes(&self) -> usize {
        match self.payload() {
            Payload::Leaf { charged, .. } => charged,
            Payload::List(items) => items.iter().fold(0, |bytes, item| charge::plus(bytes, item.charged_bytes())),
            Payload::Struct(fields) => fields.iter()
                .fold(0, |bytes, (name, value)| charge::named(bytes, name.len(), value.charged_bytes())),
        }
    }
}

/// The type of a declared column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum ColumnType {
    Bool,
    Int64,
    Float64,
    Utf8,
    Binary,
    Timestamp,
    Id,
    Vector { dims: u16 },
    Point,
    List(Box<ColumnType>),
    Struct(Vec<FieldType>),
    Decimal { precision: u8, scale: u8 },
    /// One WGS84 XY geometry of any kind: points, lines, polygons with holes, their collections or empty.
    Geometry,
}

/// One field of a struct column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub struct FieldType {
    pub name: String,
    pub ty: ColumnType,
    pub nullable: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ColumnType {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> 1 <= precision <= MAX_DECIMAL_PRECISION && scale <= precision,
        out matches Some(column) ==> column == (ColumnType::Decimal { precision: precision as u8, scale: scale as u8 }),
    ))]
    pub fn decimal(precision: u32, scale: u32) -> Option<Self> {
        let (precision, scale) = decimal_digits(precision, scale)?;
        Some(Self::Decimal { precision, scale })
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == crate::float_bits::canonical_of(lon),
    out.1 == crate::float_bits::canonical_of(lat),
))]
fn canonical_point(lon: u64, lat: u64) -> (u64, u64) {
    (crate::float_bits::canonical(lon), crate::float_bits::canonical(lat))
}

fn normalize_f64(value: &mut F64) {
    *value = F64::of_bits(crate::float_bits::canonical(value.bits()));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if bits & 0x7fff_ffff > 0x7f80_0000 { 0x7fc0_0000u32 } else { bits },
))]
fn canonical_component(bits: u32) -> u32 {
    if bits & 0x7fff_ffff > 0x7f80_0000 { 0x7fc0_0000 } else { bits }
}

fn normalize_f32s(values: &mut [F32]) {
    for value in values {
        *value = F32::of_bits(canonical_component(value.bits()));
    }
}

/// An upper bound on the bytes one `BTreeMap` entry occupies beyond its heap payload. Every node but the root is at
/// least 5/11 full, which costs under 2.7 slots an entry with the interior nodes and their edges included.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 3 * vstd::layout::size_of::<(K, V)>() <= usize::MAX,
    ensures out == 3 * vstd::layout::size_of::<(K, V)>(),
))]
pub const fn entry_bytes<K, V>() -> usize { 3 * size_of::<(K, V)>() }

/// The bytes a lowered row holds: its entries, field names and values.
pub fn fields_bytes(fields: &BTreeMap<String, Value>) -> usize {
    fields.iter().fold(0, |bytes, (name, value)| charge::plus(bytes, field_bytes(name, value)))
}

/// The bytes one named field holds in a row.
pub fn field_bytes(name: &str, value: &Value) -> usize {
    charge::named(entry_bytes::<String, Value>(), name.len(), value.heap_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_constructors_keep_the_admitted_digits_and_coefficient() {
        assert_eq!(ColumnType::decimal(38, 7), Some(ColumnType::Decimal { precision: 38, scale: 7 }));
        assert_eq!(ColumnType::decimal(7, 8), None);
        assert_eq!(Value::decimal(1 - DECIMAL_END, 38), Some(Value::Decimal { unscaled: 1 - DECIMAL_END, scale: 38 }));
        assert_eq!(Value::decimal(-DECIMAL_END, 38), None);
        assert_eq!(Value::decimal(0, 39), None);
    }

    #[test]
    fn nested_values_charge_names_and_payloads_but_hold_slots_too() {
        assert!(Value::Null.is_null());
        assert!(!Value::Bool(false).is_null());
        let list = Value::List(vec![
            Value::Null, Value::Bool(false), Value::Decimal { scale: 2, unscaled: 42 },
            Value::Utf8("é".into()), Value::Vector(vec![F32(1.0), F32(-0.0)]),
        ]);
        let value = Value::Struct(BTreeMap::from([("λ".into(), list)]));
        let heap = 3 * size_of::<(String, Value)>() + 2 + 5 * size_of::<Value>() + 2 + 2 * size_of::<F32>();
        assert_eq!(value.heap_bytes(), heap);
        assert_eq!(value.held_bytes(), size_of::<Value>() + heap);
        assert_eq!(value.charged_bytes(), 2 + 1 + 17 + 2 + 8);
    }
}
