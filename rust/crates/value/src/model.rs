//! Typed cell values and their column declarations.
use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, collections::BTreeMap};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod charge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_type;
pub use decimal_type::{decimal_digits, decimal_scale, DECIMAL_END, MAX_DECIMAL_PRECISION};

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
                if text.len() != 16 || !text.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)) {
                    return Err(serde::de::Error::custom("expected a 16-digit lowercase float key"));
                }
                let key = u64::from_str_radix(&text, 16).map_err(serde::de::Error::custom)?;
                #[allow(clippy::cast_possible_truncation)]
                let value = Self(crate::float_order::f64_from_key(key) as $float);
                if value.order_key() != key {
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
    use std::hash::{BuildHasherDefault, DefaultHasher};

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
            Self::Float64(value) => normalize_f64(value),
            Self::Point { lon, lat } => { normalize_f64(lon); normalize_f64(lat); }
            Self::Vector(values) => normalize_f32s(values),
            Self::List(values) => values.iter_mut().for_each(Self::normalize_floats),
            Self::Struct(fields) => fields.values_mut().for_each(Self::normalize_floats),
            _ => {}
        }
    }

    pub fn is_null(&self) -> bool { matches!(self, Self::Null) }

    pub fn decimal(unscaled: i128, scale: u32) -> Option<Self> {
        decimal_scale(unscaled, scale).map(|scale| Self::Decimal { scale, unscaled })
    }

    /// The bytes this value holds in memory beyond its own slot, as a clone of it allocates them.
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Null | Self::Bool(_) | Self::Int64(_) | Self::Float64(_) | Self::Timestamp(_) | Self::Point { .. }
            | Self::Decimal { .. } => 0,
            Self::Utf8(text) => text.len(),
            Self::Binary(bytes) | Self::Id(bytes) | Self::Geometry(bytes) => bytes.len(),
            Self::Vector(items) => items.len().saturating_mul(size_of::<F32>()),
            Self::List(items) => items.iter().fold(0, |bytes, item| bytes.saturating_add(item.held_bytes())),
            Self::Struct(fields) => fields_bytes(fields),
        }
    }

    /// The bytes this value holds in memory, its own slot included. [`Self::charged_bytes`] measures an envelope instead.
    pub fn held_bytes(&self) -> usize { size_of::<Self>().saturating_add(self.heap_bytes()) }

    /// The value bytes a submit's envelope charges for this value: its payload at its fixed width, a struct's field
    /// names with their values, and nothing for `Null`.
    pub fn charged_bytes(&self) -> usize {
        if let Some(fixed) = self.fixed_charged_bytes() {
            return fixed;
        }
        match self {
            Self::Utf8(text) => text.len(),
            Self::Binary(bytes) | Self::Id(bytes) | Self::Geometry(bytes) => bytes.len(),
            Self::Vector(items) => charge::vector(items.len()),
            Self::List(items) => items.iter().fold(0, |bytes, item| charge::plus(bytes, item.charged_bytes())),
            Self::Struct(fields) => fields.iter()
                .fold(0, |bytes, (name, value)| charge::named(bytes, name.len(), value.charged_bytes())),
            _ => 0,
        }
    }

    fn fixed_charged_bytes(&self) -> Option<usize> {
        match self {
            Self::Null => Some(0),
            Self::Bool(_) => Some(charge::BOOL),
            Self::Int64(_) | Self::Float64(_) | Self::Timestamp(_) => Some(charge::WORD),
            Self::Point { .. } => Some(charge::POINT),
            Self::Decimal { .. } => Some(charge::DECIMAL),
            _ => None,
        }
    }
}

/// The type of a declared column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct FieldType {
    pub name: String,
    pub ty: ColumnType,
    pub nullable: bool,
}

impl ColumnType {
    pub fn decimal(precision: u32, scale: u32) -> Option<Self> {
        decimal_digits(precision, scale).map(|(precision, scale)| Self::Decimal { precision, scale })
    }
}

fn normalize_f64(value: &mut F64) {
    if value.0.is_nan() { value.0 = f64::NAN; }
}

fn normalize_f32s(values: &mut [F32]) {
    for value in values {
        if value.0.is_nan() { value.0 = f32::NAN; }
    }
}

/// An upper bound on the bytes one `BTreeMap` entry occupies beyond its heap payload. Every node but the root is at
/// least 5/11 full, which costs under 2.7 slots an entry with the interior nodes and their edges included.
pub const fn entry_bytes<K, V>() -> usize { 3 * size_of::<(K, V)>() }

/// The bytes a lowered row holds: its entries, field names and values.
pub fn fields_bytes(fields: &BTreeMap<String, Value>) -> usize {
    fields.iter().fold(0, |bytes, (name, value)| bytes.saturating_add(field_bytes(name, value)))
}

/// The bytes one named field holds in a row.
pub fn field_bytes(name: &str, value: &Value) -> usize {
    entry_bytes::<String, Value>().saturating_add(name.len()).saturating_add(value.heap_bytes())
}
