//! The typed table model the adapter serves (`dev/doc/typed-tables.adoc`): table definitions, typed values and rows.
//!
//! A typed table is an ordinary table whose rows carry the system cells `_id` (the binary entity id), `_place`,
//! `_units` and, where declared, `_expires`, beside one cell per declared column.
//! Valid time is the table's native valid time.
//! Every value has one total order: `Null` first, then by variant, then by contents, with floats ordering signed
//! zeros apart and all NaNs equal and last.

use rtdb_index::projection::RouterScheme;

use std::{cmp::Ordering, collections::{BTreeMap, BTreeSet}};

use rtdb_value::index_key::FieldValue;
use rtdb_value::place::row_key;
use serde::{Deserialize, Serialize};

use rtdb_index::total::Overflow;

use crate::filter::instants;

/// The longest table, column or index name, in bytes.
pub const MAX_NAME_BYTES: usize = 63;

/// The pseudo-column an ordered index may name to order rows by the version filled at commit (SHARD-v2 R60, RECONCILED-52 T2): the
/// log position of the batch that wrote the row version, which is the commit's place on the one version line, whichever shard owns
/// the row. It is never declared, written or stored (no declared name starts with `_`); a read of a table with such an index shows
/// it as an `Int64` column, so a keyset cursor over it resumes. A kernel that records each request's ordinal within its commit in
/// a declared `Int64` column indexes `(_written, ordinal)`, which orders every request of every commit across owners.
pub const WRITTEN_COLUMN: &str = "_written";

/// The type of [`WRITTEN_COLUMN`].
static WRITTEN_TYPE: ColumnType = ColumnType::Int64;
/// The most declared columns one table holds.
pub const MAX_COLUMNS: usize = 1024;
/// The most indexes one table declares.
pub const MAX_INDEXES: usize = 64;
/// The longest vector a vector column holds.
pub const MAX_VECTOR_DIMS: u16 = 4096;
/// A Decimal128 coefficient can hold every signed coefficient of this precision.
pub const MAX_DECIMAL_PRECISION: u8 = 38;
/// The longest `_id`, place or unit, in bytes.
pub const MAX_KEY_BYTES: usize = 1024;
/// The cap on ordinary row units and, independently, on exact wrapping generations.
pub const MAX_ROW_UNITS: usize = 64;
/// The most terms one filter holds, counting every node.
pub const MAX_FILTER_TERMS: usize = 1024;
/// The most rows one answer returns, and the limit a zero limit selects.
pub const MAX_ANSWER_ROWS: u32 = 4096;
/// The most queries one read carries.
pub const MAX_QUERIES: usize = 64;

/// A declared identifier: lowercase, at most [`MAX_NAME_BYTES`], and never starting with `_`.
pub fn declared_identifier(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_NAME_BYTES
        && bytes[0].is_ascii_lowercase()
        && bytes.iter().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
}

/// The schemas typed tables live in: guest tables in `app`, kernel records in `sys`.
pub const SCHEMAS: [&str; 2] = ["app", "sys"];

/// Whether `schema.name` names a typed table.
pub fn typed_table(schema: &str, name: &str) -> bool {
    SCHEMAS.contains(&schema) && declared_identifier(name)
}

/// The system cells of a typed row.
pub const ID: &str = "_id";
pub const PLACE: &str = "_place";
pub use rtdb_value::unit_digest::UNITS;
pub const EXPIRES: &str = "_expires";
pub const VALID_FROM: &str = "_valid_from";
pub const VALID_TO: &str = "_valid_to";

macro_rules! total_float {
    ($(#[$doc:meta])* $name:ident, $float:ty) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug)]
        pub struct $name(pub $float);

        impl $name {
            fn order_key(self) -> u64 {
                rtdb_value::float_order::f64_key(f64::from(self.0))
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
                let value = Self(rtdb_value::float_order::f64_from_key(key) as $float);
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
    }

    #[test]
    fn typed_floats_use_value_order_and_hash_equal_nans_together() {
        let hashes = BuildHasherDefault::<DefaultHasher>::default();
        let values = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY, f64::NAN,
            f64::from_bits(0xfff0_0000_0000_0001), f64::from_bits(0x7ff8_0000_0000_1234)];
        for left in values.map(F64) {
            for right in values.map(F64) {
                assert_eq!(left.cmp(&right), rtdb_value::float_order::cmp_f64(left.0, right.0));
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
                assert_eq!(left.cmp(&right), rtdb_value::float_order::cmp_f64(f64::from(left.0), f64::from(right.0)));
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
    /// A WGS84 XY geometry of any kind as its canonical WKB ([`canonical_geometry`]).
    Geometry(Vec<u8>),
}

impl Value {
    /// Owned projection for binary identity preimages. Binary history itself keeps physical bits.
    pub(crate) fn identity(&self) -> Self { self.clone().canonical() }

    /// The one form of this value in the native typed profile: every NaN is one NaN, and the two zeros stay two values.
    /// SQL has another profile, where the zeros are one number (`rtdb_value::order::OrderKey::same_sql_group`).
    pub(crate) fn canonical(mut self) -> Self {
        self.normalize_floats();
        self
    }

    fn normalize_floats(&mut self) {
        let normalize = |value: &mut F64| {
            if value.0.is_nan() { value.0 = f64::NAN; }
        };
        match self {
            Self::Float64(value) => normalize(value),
            Self::Point { lon, lat } => { normalize(lon); normalize(lat); }
            Self::Vector(values) => {
                for value in values {
                    if value.0.is_nan() { value.0 = f32::NAN; }
                }
            }
            Self::List(values) => values.iter_mut().for_each(Self::normalize_floats),
            Self::Struct(fields) => fields.values_mut().for_each(Self::normalize_floats),
            Self::Null | Self::Bool(_) | Self::Int64(_) | Self::Utf8(_) | Self::Binary(_)
            | Self::Timestamp(_) | Self::Id(_) | Self::Decimal { .. } | Self::Geometry(_) => {}
        }
    }

    pub fn is_null(&self) -> bool { matches!(self, Self::Null) }

    pub fn decimal(unscaled: i128, scale: u32) -> Option<Self> {
        let scale = u8::try_from(scale).ok()?;
        ColumnType::Decimal { precision: MAX_DECIMAL_PRECISION, scale }.admits_decimal(unscaled, scale)
            .then_some(Self::Decimal { scale, unscaled })
    }

    /// The value as an index reads it ([`rtdb_value::index_key::FieldValue`]).
    pub fn field(&self) -> FieldValue<'_> {
        match self {
            Self::Null => FieldValue::Null,
            Self::Bool(flag) => FieldValue::Bool(*flag),
            Self::Int64(number) => FieldValue::Int64(*number),
            Self::Float64(float) => FieldValue::Float64(float.0),
            Self::Decimal { unscaled, .. } => FieldValue::Decimal(*unscaled),
            Self::Utf8(text) => FieldValue::Utf8(text),
            Self::Binary(bytes) => FieldValue::Binary(bytes),
            Self::Timestamp(micros) => FieldValue::Timestamp(*micros),
            Self::Id(bytes) => FieldValue::Id(bytes),
            Self::Vector(components) => FieldValue::Vector(components.iter().map(|component| component.0).collect()),
            Self::List(_) | Self::Struct(_) => FieldValue::Composite,
            Self::Point { lon, lat } => FieldValue::Point { lon: lon.0, lat: lat.0 },
            Self::Geometry(wkb) => FieldValue::Geometry(wkb),
        }
    }

    /// What an ordered index holds of this value, and `None` where it holds none. A vector's field would copy it.
    pub(crate) fn ordered_scalar(&self) -> Option<rtdb_value::index_key::Scalar<'_>> {
        if matches!(self, Self::Vector(_)) { return None; }
        rtdb_value::index_key::ordered_scalar(&self.field())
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
            Self::Struct(fields) => crate::workspace::fields_bytes(fields),
        }
    }

    /// The bytes this value holds in memory, its own slot included. [`Self::charged_bytes`] measures an envelope instead.
    pub fn held_bytes(&self) -> usize { size_of::<Self>().saturating_add(self.heap_bytes()) }

    /// The value bytes a submit's envelope charges for this value: its payload at its fixed width, a struct's field
    /// names with their values, and nothing for `Null`.
    pub fn charged_bytes(&self) -> usize {
        match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Int64(_) | Self::Float64(_) | Self::Timestamp(_) => 8,
            Self::Utf8(text) => text.len(),
            Self::Binary(bytes) | Self::Id(bytes) => bytes.len(),
            Self::Vector(items) => items.len().saturating_mul(4),
            Self::Point { .. } => 16,
            Self::Geometry(wkb) => wkb.len(),
            Self::Decimal { .. } => 17,
            Self::List(items) => items.iter().fold(0, |bytes, item| bytes.saturating_add(item.charged_bytes())),
            Self::Struct(fields) => fields.iter()
                .fold(0, |bytes, (name, value)| bytes.saturating_add(name.len()).saturating_add(value.charged_bytes())),
        }
    }
}

/// The type of a declared column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

/// The longest stored geometry, in WKB bytes.
pub const MAX_GEOMETRY_BYTES: usize = 1 << 20;

/// Whether `wkb` is an admitted WGS84 XY geometry written canonically, as `rtdb_geometry::Geometry::wkb` writes it:
/// valid rings and holes, finite coordinates in range, `-0` written as `0`. Nothing is repaired.
pub fn canonical_geometry(wkb: &[u8]) -> bool {
    wkb.len() <= MAX_GEOMETRY_BYTES
        && rtdb_index::spatial::stored_shape(wkb).is_some_and(|geometry| geometry.wkb() == wkb)
}

/// One field of a struct column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldType {
    pub name: String,
    pub ty: ColumnType,
    pub nullable: bool,
}

impl ColumnType {
    pub fn decimal(precision: u32, scale: u32) -> Option<Self> {
        let ty = Self::Decimal { precision: u8::try_from(precision).ok()?, scale: u8::try_from(scale).ok()? };
        ty.valid().then_some(ty)
    }

    fn admits_decimal(&self, unscaled: i128, scale: u8) -> bool {
        let Self::Decimal { precision, scale: declared } = *self else { return false };
        scale == declared && self.valid() && unscaled.unsigned_abs() < 10u128.pow(u32::from(precision))
    }

    /// Whether a non-null `value` has this type.
    pub fn admits(&self, value: &Value) -> bool {
        match (self, value) {
            (Self::Bool, Value::Bool(_))
            | (Self::Int64, Value::Int64(_))
            | (Self::Float64, Value::Float64(_))
            | (Self::Utf8, Value::Utf8(_))
            | (Self::Binary, Value::Binary(_))
            | (Self::Timestamp, Value::Timestamp(_))
            | (Self::Id, Value::Id(_))
            | (Self::Point, Value::Point { .. }) => true,
            (Self::Geometry, Value::Geometry(wkb)) => canonical_geometry(wkb),
            (Self::Decimal { .. }, Value::Decimal { scale, unscaled }) => self.admits_decimal(*unscaled, *scale),
            (Self::Vector { dims }, Value::Vector(vector)) => vector.len() == usize::from(*dims),
            (Self::List(item), Value::List(items)) => items.iter().all(|value| !value.is_null() && item.admits(value)),
            (Self::Struct(fields), Value::Struct(values)) => {
                values.keys().all(|key| fields.iter().any(|field| &field.name == key))
                    && fields.iter().all(|field| match values.get(&field.name) {
                        // Arrow has one missing-member representation. Only omission
                        // survives opening a nullable child as the same typed map.
                        None => field.nullable,
                        Some(Value::Null) => false,
                        Some(value) => field.ty.admits(value),
                    })
            }
            _ => false,
        }
    }

    /// Whether an index can order, range and compare this type.
    pub fn ordered(&self) -> bool {
        matches!(self, Self::Bool | Self::Int64 | Self::Float64 | Self::Utf8 | Self::Binary | Self::Timestamp | Self::Id)
    }

    /// Whether this type can be declared, including all nested fields.
    pub fn valid(&self) -> bool {
        match self {
            Self::Vector { dims } => (1..=MAX_VECTOR_DIMS).contains(dims),
            Self::Decimal { precision, scale } => (1..=MAX_DECIMAL_PRECISION).contains(precision) && scale <= precision,
            Self::List(item) => item.valid(),
            Self::Struct(fields) => {
                !fields.is_empty()
                    && fields.iter().map(|field| &field.name).collect::<BTreeSet<_>>().len() == fields.len()
                    && fields.iter().all(|field| declared_identifier(&field.name) && field.ty.valid())
            }
            _ => true,
        }
    }
}

/// One declared column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    pub ty: ColumnType,
    pub nullable: bool,
    /// The value the versions written before the define that added this column read for it; versions written from that
    /// define on read exactly what they were put with, null included.
    /// Only the define that adds the column sets it: a later define repeats it unchanged or omits it, keeping it.
    #[serde(default)]
    pub backfill: Option<Value>,
}

impl ColumnDef {
    /// An ordered key for this column can carry the version's stored visibility label.
    pub fn has_stored_label_key(&self) -> bool {
        matches!(self.ty, ColumnType::Binary | ColumnType::Id)
            && self.backfill.as_ref().is_none_or(Value::is_null)
    }
}

/// The analyzer named by a typed text declaration, including its stop-word policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TextAnalyzer(pub rtdb_text::Analyzer);

impl TryFrom<String> for TextAnalyzer {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        rtdb_text::Analyzer::parse(&name).map(Self).ok_or_else(|| format!("Unknown text analyzer {name}"))
    }
}

impl From<TextAnalyzer> for String {
    fn from(analyzer: TextAnalyzer) -> Self { analyzer.0.name().to_owned() }
}


/// What happens to a total's contribution when an event expires.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum OnExpire {
    #[default]
    Drop,
    Fold,
}

/// What an index serves. `_place` leads every index, so every lookup stays inside the places a read names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexKind {
    /// An ordered index over `(_place, columns…, _id)`.
    Ordered { columns: Vec<String> },
    /// A ranked full-text index over one `Utf8` column, scored using corpus statistics from the selected places.
    Text {
        column: String,
        #[serde(default)]
        analyzer: TextAnalyzer,
        #[serde(default)]
        filter_fields: Vec<String>,
    },
    /// Cosine distance over one fixed-width vector column.
    Vector {
        column: String,
        #[serde(default)]
        filter_fields: Vec<String>,
        recall: Option<F64>,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        router: RouterScheme,
    },
    /// Distance and containment over one `Point` column.
    Spatial {
        column: String,
        #[serde(default)]
        partition_fields: Vec<String>,
    },
    /// An ordered projection over group fields with a count and exact fixed-scale sums.
    Total {
        group_by: Vec<String>,
        sums: Vec<String>,
        #[serde(default)]
        keeps_erased: bool,
        #[serde(default)]
        overflow: Overflow,
        #[serde(default)]
        on_expire: OnExpire,
        /// An optional escrowed bound on the total (SHARD-v2 R59): R45's capacity condition over a declared total.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bound: Option<TotalBound>,
    },
}

/// A bound on a declared total (SHARD-v2 R59), the escrowed form of R45's capacity condition. Every write, and every `BoundedAdd`, that
/// changes the bounded quantity spends against it; a spend that would take the quantity above `max` refuses `CapacityExceeded`, only
/// after a reclaim of every block at one cut. Refunds and credits are negative amounts and are never refused. Escrow is invisible to a
/// caller: at one owner the whole of `max` is the owner's block, so every spend is a local add.
///
/// The quantity is read through an ordinary `Total` read, under the read's visibility, at one cut: there is no special "used" read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TotalBound {
    /// The `Int64` sum the bound limits, one of the total's `sums`; empty bounds the total's row count.
    #[serde(default)]
    pub sum: String,
    /// The maximum the ordinary capacity judge applies, from zero through `i64::MAX`.
    /// Lowering it on a redefine reclaims every block above it.
    pub max: u64,
    /// The `group_by` columns that scope the bound: each distinct value of them is its own bound, one parent each. Empty is one bound over
    /// the whole total. It is a subset of the total's `group_by`, and a redefine cannot change it.
    #[serde(default)]
    pub scope: Vec<String>,

}

impl TotalBound {
    pub fn new(sum: String, max: u64, scope: Vec<String>) -> Self {
        Self { sum, max, scope }
    }

    /// Whether the bound fits the total it is declared on: its sum is one of `sums` with an `Int64` type (or the row count), its scope
    /// is distinct columns of `group_by`, and its maximum is a nonnegative `i64`.
    pub fn fits(&self, group_by: &[String], sums: &[String], column: impl Fn(&str) -> Option<ColumnType>) -> bool {
        (self.sum.is_empty() || (sums.contains(&self.sum) && column(&self.sum) == Some(ColumnType::Int64)))
            && i64::try_from(self.max).is_ok()
            && self.scope.iter().collect::<BTreeSet<_>>().len() == self.scope.len()
            && self.scope.iter().all(|scoped| group_by.contains(scoped))

    }

    /// Whether `next` may replace this bound in a redefine: the `max` moves freely (lowering reclaims), the sum and the scope never do.
    pub fn evolves_to(&self, next: &Self) -> bool { self.sum == next.sum && self.scope == next.scope }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub name: String,
    pub kind: IndexKind,
}

impl IndexDef {
    /// The bound of a bounded total.
    pub fn bound(&self) -> Option<&TotalBound> {
        match &self.kind {
            IndexKind::Total { bound, .. } => bound.as_ref(),
            _ => None,
        }
    }

    /// Whether this index orders by the version filled at commit ([`WRITTEN_COLUMN`]).
    pub fn reads_written(&self) -> bool {
        matches!(&self.kind, IndexKind::Ordered { columns } if columns.iter().any(|column| column == WRITTEN_COLUMN))
    }

    pub fn fields(&self) -> impl Iterator<Item = &str> {
        let (first, rest) = match &self.kind {
            IndexKind::Ordered { columns } => (columns.as_slice(), &[][..]),
            IndexKind::Total { group_by, sums, .. } => (group_by.as_slice(), sums.as_slice()),
            IndexKind::Text { column, filter_fields, .. } | IndexKind::Vector { column, filter_fields, .. } =>
                (std::slice::from_ref(column), filter_fields.as_slice()),
            IndexKind::Spatial { column, partition_fields } =>
                (std::slice::from_ref(column), partition_fields.as_slice()),
        };
        first.iter().chain(rest).map(String::as_str)
    }
}

/// A staged index retains the target shape of the new fields it reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedIndex {
    #[serde(flatten)]
    pub index: IndexDef,
    pub added_columns: Vec<ColumnDef>,
    pub target_expires: bool,
    pub owner: Vec<u8>,
    pub expires_at_micros: i64,
    /// The generation this stage began for a bound the table does not yet declare: the log position of the stage. Its ledger counts
    /// the table's rows while the stage stands, whether or not the lease is live ([`crate::bound::SeedRow`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
}

/// A one-shot expiry nomination. Its stamp binds the full staged projection and its lease.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexStageExpiry {
    pub table: TableName,
    pub name: String,
    pub expires_at_micros: i64,
    pub stamp: [u8; 32],
}

impl StagedIndex {
    pub fn bound(&self) -> Option<&TotalBound> { self.index.bound() }

    pub fn expiry(&self, table: &TableName) -> rtdb_value::error::Result<IndexStageExpiry> {
        use sha2::{Digest, Sha256};

        let encoded = serde_json::to_vec(&(table, self)).map_err(|error| {
            rtdb_value::error::Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, error.to_string())
        })?;
        let stamp = Sha256::new_with_prefix(b"rtdb.index-stage-expiry/v1\0").chain_update(encoded).finalize().into();
        Ok(IndexStageExpiry {
            table: table.clone(), name: self.index.name.clone(), expires_at_micros: self.expires_at_micros, stamp,
        })
    }
}

/// A typed table, `schema.name` with `schema` one of [`SCHEMAS`].
/// It serializes as the one string `schema.name`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TableName {
    pub schema: String,
    pub name: String,
}

impl TryFrom<String> for TableName {
    type Error = &'static str;

    fn try_from(qualified: String) -> Result<Self, Self::Error> {
        let (schema, name) = qualified.split_once('.').ok_or("A typed table is schema.name")?;
        Self::new(schema, name).ok_or("A typed table is app.<name> or sys.<name>")
    }
}

impl From<TableName> for String {
    fn from(table: TableName) -> Self { table.to_string() }
}

impl TableName {
    pub fn is_legal_hold(&self) -> bool { rtdb_value::id::matches_legal_hold_table(&self.schema, &self.name) }

    pub fn new(schema: &str, name: &str) -> Option<Self> {
        typed_table(schema, name).then(|| Self { schema: schema.to_owned(), name: name.to_owned() })
    }

    pub fn table_ref(&self) -> rtdb_value::id::TableRef { rtdb_value::id::TableRef::new(&self.schema, &self.name) }
}

impl std::fmt::Display for TableName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}", self.schema, self.name)
    }
}

/// A typed table whose keys determine its placement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlaceBy {}

impl PlaceBy {
    pub fn place() -> Self { Self {} }
}

/// The immutable valid-time representation of a table.
/// Wire values zero and one retain the original boolean interpretation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(i32)]
pub enum ValidMode {
    #[default]
    None = 0,
    Period = 1,
    Instant = 2,
}

impl From<bool> for ValidMode {
    fn from(period: bool) -> Self {
        if period { Self::Period } else { Self::None }
    }
}

impl TryFrom<i32> for ValidMode {
    type Error = &'static str;

    fn try_from(value: i32) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::None),
            1 => Ok(Self::Period),
            2 => Ok(Self::Instant),
            _ => Err("Unknown valid-time mode"),
        }
    }
}

/// A table's whole definition.
/// An evolving definition keeps existing rows. A change that would discard or reinterpret them refuses
/// `IncompatibleDefinition`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDef {
    pub table: TableName,
    pub columns: Vec<ColumnDef>,
    pub indexes: Vec<IndexDef>,
    pub valid_mode: ValidMode,
    /// The table uses `_expires`.
    pub expires: bool,
    /// The table is placed across owners by its key's place; absent, it stays at Home, unplaced. A definition keeps
    /// the placement it was made with: a later define that adds, changes or drops it is refused
    /// ([`TableDef::evolution`]). A definition stored before placement existed holds none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place_by: Option<PlaceBy>,
    /// The dependency domain the table's rows belong to (`rtdb_value::domain`), whose epoch each committed write of them
    /// advances; absent, they advance no domain. A definition keeps the domain it was made with: a later define that
    /// adds, changes or drops it is refused ([`TableDef::evolution`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<rtdb_value::domain::DomainDecl>,
}

impl TableDef {
    pub fn valid_time(&self) -> bool { self.valid_mode != ValidMode::None }

    /// System time columns survive projection even when no declared field does.
    pub fn check_row_times(&self, valid: ValidTime, expires: Option<i64>) -> Result<(), String> {
        if !self.valid_time() && valid != ValidTime::ALWAYS {
            return Err(format!("Table {} has no valid time", self.table));
        }
        if !self.expires && expires.is_some() {
            return Err(format!("Table {} has no lifetime", self.table));
        }
        Ok(())
    }

    pub fn instant_series(&self) -> bool { self.valid_mode == ValidMode::Instant }

    /// The definition this one makes of `current`, the defined table of the same name, keeping every row version: each
    /// current column kept with its type (relaxing it to nullable) and its backfill (omitted keeps it, and no later
    /// define sets or changes it), added columns nullable or backfilled, a lifetime added and indexes changed freely.
    /// Anything else would discard or reinterpret stored values.
    pub fn evolution(&self, current: &TableDef) -> Result<TableDef, String> {
        let table = &self.table;
        if self.table != current.table { return Err(format!("Table {table} cannot evolve {}", current.table)); }
        if self.valid_mode != current.valid_mode { return Err(format!("Table {table} cannot change valid-time mode")); }
        if current.expires && !self.expires { return Err(format!("Table {table} cannot remove its lifetime")); }
        if self.place_by != current.place_by { return Err(format!("Table {table} cannot change how it is placed")); }
        if self.domain != current.domain { return Err(format!("Table {table} cannot change its dependency domain")); }
        for column in &current.columns {
            let Some(next) = self.column(&column.name) else { return Err(format!("Table {table} cannot remove column {}", column.name)) };
            if next.ty != column.ty { return Err(format!("Column {} of {table} cannot change its type", column.name)); }
            if column.nullable && !next.nullable { return Err(format!("Column {} of {table} cannot become required", column.name)); }
            if next.backfill.is_some() && next.backfill != column.backfill {
                return Err(format!("Column {} of {table} cannot change its backfill", column.name));
            }
        }
        for column in self.columns.iter().filter(|column| current.column(&column.name).is_none()) {
            if !column.nullable && column.backfill.as_ref().is_none_or(|value| *value == Value::Null) {
                return Err(format!("Column {} added to {table} is neither nullable nor backfilled", column.name));
            }
        }
        // A bound's maximum moves freely on a redefine; its sum and its scope are what its parents are keyed by, and never change.
        for index in &current.indexes {
            let (IndexKind::Total { bound: Some(was), .. }, Some(IndexDef { kind: IndexKind::Total { bound: Some(now), .. }, .. })) =
                (&index.kind, self.index(&index.name))
            else { continue };
            if !was.evolves_to(now) {
                return Err(format!("Index {} of {table} cannot change the sum or the scope of its bound", index.name));
            }
        }
        // A bound begun over rows is seeded by counting the stored ones. A total that keeps erased rows also counts rows no longer stored.
        if let Some((index, _)) = crate::bound::beginning(self, current)
            .find(|(index, _)| matches!(index.kind, IndexKind::Total { keeps_erased: true, .. }))
        {
            return Err(format!("Index {} of {table} cannot begin a bound that counts rows erased before it", index.name));
        }
        let mut evolved = self.clone();
        for column in &mut evolved.columns {
            if let Some(kept) = current.column(&column.name) { column.backfill.clone_from(&kept.backfill); }
        }
        Ok(evolved)
    }

    pub fn column(&self, name: &str) -> Option<&ColumnDef> { self.columns.iter().find(|column| column.name == name) }

    pub fn index(&self, name: &str) -> Option<&IndexDef> { self.indexes.iter().find(|index| index.name == name) }

    /// Whether an index of this table orders by the version filled at commit, so its rows read with [`WRITTEN_COLUMN`].
    pub fn reads_written(&self) -> bool { self.indexes.iter().any(IndexDef::reads_written) }

    /// The type of `name` as a read or an order sees it: a declared column's, or [`WRITTEN_COLUMN`]'s `Int64` where an index of
    /// this table orders by it.
    pub fn readable_type(&self, name: &str) -> Option<&ColumnType> {
        match self.column(name) {
            Some(column) => Some(&column.ty),
            None if name == WRITTEN_COLUMN && self.reads_written() => Some(&WRITTEN_TYPE),
            None => None,
        }
    }

    /// Distinct names, valid types, and indexes over existing columns of a fitting type.
    pub fn validate(&self) -> Result<(), String> {
        if self.instant_series() && (!(self.columns.len() == 2 || self.columns.len() == 3
                && self.column("accepted_micros").is_some_and(|c| c.ty == ColumnType::Int64 && c.nullable && c.backfill.is_none()))
            || ["value", "label"].iter().any(|name| !self.column(name).is_some_and(|column|
                column.ty == ColumnType::Binary && !column.nullable && column.backfill.is_none()))
            || !self.indexes.is_empty() || self.domain.is_some())
        {
            return Err(format!("Instant series {} has a fixed sample schema", self.table));
        }
        if self.columns.len() > MAX_COLUMNS || self.indexes.len() > MAX_INDEXES {
            return Err(format!("Table {} declares too many columns or indexes", self.table));
        }
        if self.columns.iter().any(|column| !declared_identifier(&column.name))
            || self.indexes.iter().any(|index| !declared_identifier(&index.name))
        {
            return Err(format!("Table {} declares a name that is not an identifier", self.table));
        }
        if self.columns.iter().map(|column| &column.name).collect::<BTreeSet<_>>().len() != self.columns.len() {
            return Err(format!("Table {} declares a column twice", self.table));
        }
        if let Some(column) = self.columns.iter().find(|column| !column.ty.valid()) {
            return Err(format!("Column {} of {} has an invalid type", column.name, self.table));
        }
        if self.indexes.iter().map(|index| &index.name).collect::<BTreeSet<_>>().len() != self.indexes.len() {
            return Err(format!("Table {} declares an index twice", self.table));
        }
        if let Some(domain) = &self.domain {
            domain.validate().map_err(|error| format!("Table {}: {}", self.table, error.message.unwrap_or_default()))?;
            // A partition column hashes the value a write puts: the key's place, or a declared column of a key-like type.
            let partitions = |name: &String| name == PLACE || self.column(name)
                .is_some_and(|column| matches!(column.ty, ColumnType::Utf8 | ColumnType::Binary | ColumnType::Id | ColumnType::Int64));
            if let Some(column) = domain.partition_columns().iter().find(|name| !partitions(name)) {
                return Err(format!("Table {} partitions its domain by {column}, which is not a UTF-8, binary, id or integer column", self.table));
            }
        }
        for index in &self.indexes {
            let fits = |column: &String, admits: &dyn Fn(&ColumnType) -> bool| self.column(column).is_some_and(|column| admits(&column.ty));
            let valid = match &index.kind {
                IndexKind::Ordered { columns } => {
                    !columns.is_empty()
                        && columns.iter().collect::<BTreeSet<_>>().len() == columns.len()
                        && columns.iter().all(|column| column == WRITTEN_COLUMN || fits(column, &ColumnType::ordered))
                }
                IndexKind::Total { group_by, sums, keeps_erased, on_expire, bound, .. } => {
                    if *on_expire == OnExpire::Fold && (!self.expires || self.valid_time()) {
                        return Err(format!("A folding total of {} requires event expiry without valid-time slices", self.table));
                    }
                    // SHARD-v2 R44: a placed table's grouped residues are each owner's partial, handed off with their places
                    // and their settle-once ledger and merged at one pinned cut, so placement admits them; an escrowed bound does not.
                    if (*keeps_erased || *on_expire == OnExpire::Fold) && (!group_by.is_empty() || !sums.is_empty()) && bound.is_some() {
                        return Err(format!("A grouped kept total of {} has no capacity bound", self.table));
                    }
                    bound.as_ref().is_none_or(|bound| bound.fits(group_by, sums, |name| self.column(name).map(|column| column.ty.clone())))
                        && group_by.iter().collect::<BTreeSet<_>>().len() == group_by.len()
                        && group_by.iter().all(|column| fits(column, &ColumnType::ordered))
                        && sums.iter().collect::<BTreeSet<_>>().len() == sums.len()
                        && sums.iter().all(|column| fits(column, &|ty| matches!(ty, ColumnType::Int64 | ColumnType::Decimal { .. })))
                }
                IndexKind::Text { column, filter_fields, .. } => fits(column, &|ty| *ty == ColumnType::Utf8)
                    && filter_fields.iter().collect::<BTreeSet<_>>().len() == filter_fields.len()
                    && filter_fields.iter().all(|field| fits(field, &ColumnType::ordered)),
                IndexKind::Vector { column, filter_fields, recall, model, .. } => fits(column, &|ty| matches!(ty, ColumnType::Vector { .. }))
                    && filter_fields.iter().collect::<BTreeSet<_>>().len() == filter_fields.len()
                    && filter_fields.iter().all(|field| fits(field, &ColumnType::ordered))
                    && recall.is_none_or(|target| target.0 > 0.0 && target.0 <= 1.0)
                    && model.as_ref().is_none_or(|model| !model.is_empty()),
                IndexKind::Spatial { column, partition_fields } => fits(column, &|ty| matches!(ty, ColumnType::Point | ColumnType::Geometry))
                    && partition_fields.iter().collect::<BTreeSet<_>>().len() == partition_fields.len()
                    && partition_fields.iter().all(|field| fits(field, &ColumnType::ordered)),
            };
            if !valid {
                return Err(format!("Index {} of {} does not fit its columns", index.name, self.table));
            }
        }
        Ok(())
    }
}

/// A defined table as the registry keeps it: its definition, and the log position of the define that added each column
/// an evolving define added.
/// A version of the table written before that position predates the column and reads its backfill; one written at or
/// after it reads what it was put with, null included.
/// A column the table was defined with has no position: no version of the table's generation predates it.
/// A live staged index is maintained and backfilled until its lease expires or a define removes it from the staged set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Defined {
    pub def: TableDef,
    pub added: BTreeMap<String, u64>,
    pub staged: Vec<StagedIndex>,
    /// The log position of the define that began each index's bound: the generation its ledger rows are keyed by.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bounds: BTreeMap<String, u64>,
    /// Application fields outside unit coverage for kept summaries, fixed when the table is born.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub uncovered_fields: BTreeSet<String>,
}

impl Defined {
    pub fn live_staged(&self, now_micros: i64) -> impl Iterator<Item = &StagedIndex> {
        self.staged.iter().filter(move |stage| rtdb_index::lifecycle::stage_live_at(now_micros, stage.expires_at_micros))
    }

    /// A table defined anew, every column with it.
    pub fn fresh(def: TableDef) -> Self { Self::fresh_at(def, 0) }

    /// A table the define at log position `position` starts, every column and bound with it.
    pub fn fresh_at(def: TableDef, position: u64) -> Self {
        let bounds = crate::bound::bounded(&def).map(|(index, _)| (index.to_owned(), position)).collect();
        Self { def, added: BTreeMap::new(), staged: Vec::new(), bounds, uncovered_fields: BTreeSet::new() }
    }

    /// The bounds an evolution to `next` keeps, each with the generation it was begun at.
    pub fn kept_bounds(&self, next: &TableDef) -> BTreeMap<String, u64> {
        let kept: BTreeSet<&str> = crate::bound::bounded(next).map(|(index, _)| index).collect();
        self.bounds.iter().filter(|(index, _)| kept.contains(index.as_str())).map(|(index, at)| (index.clone(), *at)).collect()
    }

    /// The generation a stage has begun for `bound` on `index`. Its ledger holds the sum over each scope group, whatever the maximum.
    pub fn seeded(&self, index: &str, bound: &TotalBound) -> Option<u64> {
        self.staged.iter().find(|stage| stage.index.name == index && stage.bound().is_some_and(|held| held.evolves_to(bound)))?.seed
    }

    /// Whether a version written at log position `written` predates `column`; a version without its written position
    /// predates every column an evolving define added, as it predates the table's generation.
    pub fn predates(&self, column: &str, written: Option<u64>) -> bool {
        self.added.get(column).is_some_and(|added| written.is_none_or(|written| written < *added))
    }
}

/// A row version's valid time `[from, to)` in microseconds; a table without valid time keeps [`ValidTime::ALWAYS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ValidTime {
    pub from: i64,
    pub to: Option<i64>,
}

impl ValidTime {
    pub const ALWAYS: Self = Self { from: i64::MIN, to: None };

    /// The open end is the last instant and is not part of the valid time, so a version that starts there holds nowhere.
    pub fn new(from: i64, to: Option<i64>) -> Option<Self> { (from < to.unwrap_or(i64::MAX)).then_some(Self { from, to }) }

    /// The first instant the version holds.
    pub fn from(&self) -> i64 { self.from }

    /// The instant the version stops holding (`None`: never).
    pub fn to(&self) -> Option<i64> { self.to }

    pub fn contains(&self, instant: i64) -> bool { instants::contains(self.from, self.to, instant) }

    pub fn overlaps(&self, other: &Self) -> bool {
        instants::overlaps(self.from, self.to, other.from, other.to)
    }

    /// The changed endpoints of an overwritten slice. A disjoint edit has no effect.
    pub fn overwrite_edges(self, edit: Self) -> Option<[Option<Self>; 2]> {
        let overlap = self.intersection(edit)?;
        Some([
            Self::new(self.from, Some(overlap.from)),
            overlap.to.and_then(|end| Self::new(end, self.to)),
        ])
    }

    pub fn intersection(self, other: Self) -> Option<Self> {
        let to = match (self.to, other.to) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (left, right) => left.or(right),
        };
        Self::new(self.from.max(other.from), to)
    }
}

impl Default for ValidTime {
    fn default() -> Self { Self::ALWAYS }
}

pub use crate::liveness::{ends_by_time, expiry_live_at};

/// One row version: its system cells and its declared columns. An absent declared column reads as `Null`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub units: BTreeSet<Vec<u8>>,
    pub valid: ValidTime,
    /// Microseconds; set only in a table with `_expires`.
    pub expires: Option<i64>,
    pub columns: BTreeMap<String, Value>,
}

impl Row {
    /// The row's storage key, from its place and id.
    pub fn key(&self) -> Vec<u8> { row_key(&self.place, &self.id) }

    /// The value this row holds in the partition column `column` of a dependency domain, as its stored cell reads: the
    /// place, or a UTF-8, binary, id or integer column; `None` for null.
    pub fn partition_value(&self, column: &str) -> Option<rtdb_value::domain::PartitionValue<'_>> {
        use rtdb_value::domain::PartitionValue;
        if column == PLACE { return Some(PartitionValue::Binary(&self.place)); }
        match self.columns.get(column)? {
            Value::Utf8(text) => Some(PartitionValue::Utf8(text)),
            Value::Binary(bytes) | Value::Id(bytes) => Some(PartitionValue::Binary(bytes)),
            Value::Int64(value) => Some(PartitionValue::Int64(*value)),
            _ => None,
        }
    }

    /// The logical label of this row under a checked visibility declaration.
    pub fn visibility_label(&self, column: &str) -> Option<&[u8]> {
        if column == PLACE { return Some(&self.place); }
        match self.columns.get(column) {
            Some(Value::Binary(label)) => Some(label),
            Some(Value::Id(label)) if column == crate::erase::HOLD_ID => Some(label),
            _ => None,
        }
    }

    /// The bytes this row holds in memory, as a clone of it allocates them.
    pub fn held_bytes(&self) -> usize {
        let units = self.units.iter().fold(0usize, |bytes, unit| {
            bytes.saturating_add(crate::workspace::entry_bytes::<Vec<u8>, ()>()).saturating_add(unit.len())
        });
        size_of::<Self>().saturating_add(self.place.len()).saturating_add(self.id.len()).saturating_add(units)
            .saturating_add(crate::workspace::fields_bytes(&self.columns))
    }

    /// The key and value bytes a submit's envelope charges each time a put names this row (`AppendEnvelope`): its
    /// storage key, its units, its valid time and expiry, and every column's name and value.
    pub fn charged_bytes(&self) -> usize {
        let key = self.place.len().saturating_add(self.id.len()).saturating_add(2);
        let units = self.units.iter().fold(0usize, |bytes, unit| bytes.saturating_add(unit.len()));
        let times = 16usize.saturating_add(if self.expires.is_some() { 8 } else { 0 });
        let columns = self.columns.iter()
            .fold(0usize, |bytes, (name, value)| bytes.saturating_add(name.len()).saturating_add(value.charged_bytes()));
        key.saturating_add(units).saturating_add(times).saturating_add(columns)
    }

    /// Whether the row satisfies `def`: known columns of their types, and every non-nullable column present.
    pub fn conforms(&self, def: &TableDef) -> Result<(), String> {
        if self.id.is_empty() || self.id.len() > MAX_KEY_BYTES || self.place.is_empty() || self.place.len() > MAX_KEY_BYTES
            || !admitted_row_units(&self.units)
            || self.units.iter().any(|unit| unit.is_empty() || unit.len() > MAX_KEY_BYTES)
        {
            return Err(format!("A row of {} has an invalid id, place or unit", def.table));
        }
        def.check_row_times(self.valid, self.expires)?;
        if let Some(name) = self.columns.keys().find(|name| name.as_str() != WRITTEN_COLUMN && def.column(name).is_none()) {
            return Err(format!("Table {} has no column {name}", def.table));
        }
        for column in &def.columns {
            match self.columns.get(&column.name) {
                None | Some(Value::Null) if column.nullable => {}
                None | Some(Value::Null) => return Err(format!("Column {} of {} is not nullable", column.name, def.table)),
                Some(value) if !column.ty.admits(value) => {
                    return Err(format!("Column {} of {} does not admit the value", column.name, def.table));
                }
                Some(_) => {}
            }
        }
        Ok(())
    }
}

/// A row can attach one exact generation per wrapping protection, up to the unit cap. The held units of a copy have the
/// cap of the units of its image, beside the unit of its hold.
pub(crate) fn admitted_row_units(units: &BTreeSet<Vec<u8>>) -> bool {
    use rtdb_value::unit_digest::{GenerationUnit, is_held_unit};

    let mut protections = BTreeSet::new();
    let (mut ordinary, mut held) = (0, 0);
    for unit in units {
        if let Some(generation) = GenerationUnit::from_unit(unit) {
            if !protections.insert(generation.protection) { return false; }
        } else if is_held_unit(unit) {
            held += 1;
        } else {
            ordinary += 1;
        }
    }
    protections.len() <= MAX_ROW_UNITS && ordinary <= MAX_ROW_UNITS && held <= MAX_ROW_UNITS
}

/// The table held copies live in.
pub fn legal_hold_definition() -> TableDef {
    let column = |name: &str, ty| ColumnDef { name: name.to_owned(), ty, nullable: false, backfill: None };
    TableDef {
        table: TableName { schema: rtdb_value::id::LEGAL_HOLD_TABLE.0.to_owned(), name: rtdb_value::id::LEGAL_HOLD_TABLE.1.to_owned() },
        columns: vec![
            column("hold", ColumnType::Id),
            column("source_table", ColumnType::Utf8),
            column("source_id", ColumnType::Id),
            column("source_place", ColumnType::Binary),
            column("origin", ColumnType::Int64),
            column("image", ColumnType::Binary),
        ],
        // The copies of one record may name several tables, since a relation can be replaced, so its id comes first.
        indexes: [("by_hold", ["hold", "source_table", "source_id"].as_slice()), ("by_source", ["source_id", "source_table"].as_slice())]
            .map(|(name, columns)| IndexDef {
                name: name.to_owned(),
                kind: IndexKind::Ordered { columns: columns.iter().map(|&column| column.to_owned()).collect() },
            }).into(),
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instant_valid_mode_is_immutable_and_preserves_boolean_wire_values() {
        assert_eq!(ValidMode::from(false), ValidMode::None);
        assert_eq!(ValidMode::from(true), ValidMode::Period);
        assert!(ValidMode::try_from(3).is_err());
        let mut def = placed(None);
        def.columns = ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into();
        def.indexes.clear();
        def.valid_mode = ValidMode::Instant;
        def.validate().unwrap();
        for mode in [ValidMode::None, ValidMode::Period, ValidMode::Instant] {
            assert_eq!(ValidMode::try_from(mode as i32), Ok(mode));
            let next = TableDef { valid_mode: mode, ..def.clone() };
            assert_eq!(next.evolution(&def).is_ok(), mode == ValidMode::Instant);
            assert_eq!(def.evolution(&next).is_ok(), mode == ValidMode::Instant);
        }
    }

    #[test]
    fn a_vector_declaration_in_the_existing_registry_defaults_its_new_options() {
        let kind: IndexKind = serde_json::from_str(r#"{"Vector":{"column":"embedding"}}"#).unwrap();
        assert_eq!(kind, IndexKind::Vector { column: "embedding".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace });
    }


    fn backfilled(backfill: Option<Value>) -> TableDef {
        let mut def = legal_hold_definition();
        def.table = TableName::new("app", "t").unwrap();
        def.columns.push(ColumnDef { name: "count".to_owned(), ty: ColumnType::Int64, nullable: true, backfill });
        def
    }

    #[test]
    fn a_later_define_cannot_set_or_change_a_kept_columns_backfill() {
        let current = backfilled(Some(Value::Int64(0)));
        assert!(backfilled(Some(Value::Int64(1))).evolution(&current).is_err());
        assert!(backfilled(Some(Value::Int64(0))).evolution(&backfilled(None)).is_err());
        assert_eq!(backfilled(Some(Value::Int64(0))).evolution(&current).unwrap(), current);
    }

    fn placed(place_by: Option<PlaceBy>) -> TableDef {
        let mut def = legal_hold_definition();
        def.table = TableName::new("app", "t").unwrap();
        def.place_by = place_by;
        def
    }

    #[test]
    fn a_define_cannot_add_change_or_drop_a_tables_placement() {
        let placed_by_place = placed(Some(PlaceBy::place()));
        assert_eq!(placed_by_place.evolution(&placed_by_place).unwrap(), placed_by_place, "repeating the placement changes nothing");
        assert!(placed(None).evolution(&placed(None)).is_ok(), "an unplaced table stays unplaced");
        assert!(placed_by_place.evolution(&placed(None)).is_err(), "a placement cannot be added");
        assert!(placed(None).evolution(&placed_by_place).is_err(), "a placement cannot be dropped");
    }

    fn in_domain(partition: Option<&[&str]>) -> TableDef {
        let mut def = backfilled(None);
        def.columns.push(ColumnDef { name: "holder".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None });
        def.domain = Some(rtdb_value::domain::DomainDecl {
            name: rtdb_value::domain::DomainName::new("grants").unwrap(),
            partition: partition.map(|columns| columns.iter().map(|column| (*column).to_owned()).collect()),
        });
        def
    }

    #[test]
    fn a_define_keeps_its_dependency_domain_and_partitions_only_by_key_like_columns() {
        let whole = in_domain(None);
        assert_eq!(whole.evolution(&whole).unwrap(), whole, "repeating the domain changes nothing");
        assert!(in_domain(Some(&["holder"])).evolution(&whole).is_err(), "a domain cannot change its partitioning");
        assert!(backfilled(None).evolution(&whole).is_err(), "a domain cannot be dropped");
        assert!(whole.evolution(&backfilled(None)).is_err(), "a domain cannot be added");
        assert!(in_domain(Some(&["holder", PLACE])).validate().is_ok());
        assert!(in_domain(Some(&["count"])).validate().is_ok(), "an integer column partitions");
        assert!(in_domain(Some(&["missing"])).validate().is_err());
        assert!(in_domain(Some(&["holder", "holder"])).validate().is_err());
    }

    #[test]
    fn a_placement_names_no_column_so_only_a_tables_own_place_can_place_it() {
        assert!(placed(Some(PlaceBy::place())).validate().is_ok());
        assert_eq!(serde_json::to_string(&PlaceBy::place()).unwrap(), "{}", "the marker carries no column to name");
    }

    #[test]
    fn a_definition_stored_before_placement_decodes_unplaced_and_an_unplaced_one_encodes_no_placement() {
        let json = serde_json::to_string(&placed(None)).unwrap();
        assert!(!json.contains("place_by"), "{json}");
        assert_eq!(serde_json::from_str::<TableDef>(&json).unwrap().place_by, None);
        let placed_json = serde_json::to_string(&placed(Some(PlaceBy::place()))).unwrap();
        assert_eq!(serde_json::from_str::<TableDef>(&placed_json).unwrap().place_by, Some(PlaceBy::place()));
    }

    // SHARD-v2 R60 (fixtures are guesses, unrun): an ordered index may order by the version filled at commit and a declared column.
    #[test]
    fn an_ordered_index_may_name_the_version_filled_at_commit_and_no_row_may_write_it() {
        let mut def = backfilled(None);
        def.indexes = vec![IndexDef { name: "by_commit".to_owned(), kind: IndexKind::Ordered { columns: vec![WRITTEN_COLUMN.to_owned(), "count".to_owned()] } }];
        assert!(def.validate().is_ok());
        assert!(def.reads_written());
        assert_eq!(def.readable_type(WRITTEN_COLUMN), Some(&ColumnType::Int64), "a read and an order see it as an Int64");
        assert_eq!(backfilled(None).readable_type(WRITTEN_COLUMN), None, "a table with no such index has no such column");
        assert!(!declared_identifier(WRITTEN_COLUMN), "no declared column can take its name");
    }

    #[test]
    fn a_later_define_omitting_a_backfill_keeps_it() {
        let current = backfilled(Some(Value::Int64(0)));
        assert_eq!(backfilled(None).evolution(&current).unwrap(), current);
    }

    #[test]
    fn an_added_required_column_needs_a_backfill() {
        let current = legal_hold_definition();
        let mut next = current.clone();
        next.columns.push(ColumnDef { name: "count".to_owned(), ty: ColumnType::Int64, nullable: false, backfill: None });
        assert!(next.evolution(&current).is_err());
        next.columns.last_mut().unwrap().backfill = Some(Value::Int64(0));
        assert_eq!(next.evolution(&current).unwrap(), next);
    }

    #[test]
    fn only_versions_written_before_a_columns_define_predate_it() {
        let defined = Defined { def: backfilled(Some(Value::Int64(0))), added: BTreeMap::from([("count".to_owned(), 5)]), staged: Vec::new(), bounds: Default::default(), uncovered_fields: Default::default() };
        assert!(defined.predates("count", Some(4)));
        assert!(!defined.predates("count", Some(5)));
        assert!(!defined.predates("count", Some(6)));
        assert!(!defined.predates("hold", Some(1)), "a column the table was defined with predates no version");
    }

    #[test]
    fn a_table_name_serializes_as_its_qualified_name() {
        let catalog = TableName::new("sys", "catalog").unwrap();
        assert_eq!(serde_json::to_value(&catalog).unwrap(), serde_json::json!("sys.catalog"));
        assert_eq!(serde_json::from_value::<TableName>(serde_json::json!("sys.catalog")).unwrap(), catalog);
        for invalid in ["catalog", "public.catalog", "sys._id", "sys.Catalog"] {
            assert!(serde_json::from_value::<TableName>(serde_json::json!(invalid)).is_err(), "{invalid}");
        }
    }
    #[test]
    fn a_rows_charge_counts_its_key_units_times_and_each_columns_name_and_value() {
        let row = Row {
            id: b"id".to_vec(),
            place: b"place".to_vec(),
            units: BTreeSet::from([b"unit".to_vec()]),
            valid: ValidTime::ALWAYS,
            expires: Some(9),
            columns: BTreeMap::from([
                ("body".to_owned(), Value::Binary(vec![0; 100])),
                ("n".to_owned(), Value::Int64(1)),
                ("gone".to_owned(), Value::Null),
                ("nested".to_owned(), Value::Struct(BTreeMap::from([("at".to_owned(), Value::Point { lon: F64(0.0), lat: F64(0.0) })]))),
            ]),
        };
        assert_eq!(row.charged_bytes(), (5 + 2 + 2) + 4 + (16 + 8) + (4 + 100) + (1 + 8) + 4 + (6 + 2 + 16));
    }

    #[test]
    fn a_row_is_live_strictly_before_its_expiry_and_always_without_one() {
        let row = |expires| Row {
            id: b"k".to_vec(), place: b"p".to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires, columns: BTreeMap::new(),
        };
        assert!(row(Some(10)).live_at(9));
        assert!(!row(Some(10)).live_at(10), "a row is absent from its expiry on");
        assert!(!row(Some(10)).live_at(11));
        assert!(row(None).live_at(i64::MAX));
        assert!(ValidTime::new(i64::MAX, None).is_none(), "a version that starts at the open end holds nowhere");
        assert_eq!(ValidTime::new(i64::MAX - 1, None), Some(ValidTime { from: i64::MAX - 1, to: None }));
        for now in [i64::MIN, -1, 0, 9, 10, i64::MAX] {
            let filter = crate::filter::Filter::live_at(now);
            for end in [None, Some(i64::MIN), Some(-1), Some(0), Some(10), Some(i64::MAX)] {
                let candidate = row(end);
                assert_eq!(candidate.live_at(now), end.is_none_or(|t| t > now));
                assert_eq!(candidate.live_at(now), filter.matches(&candidate));
            }
        }
    }

    // SHARD-v2 R59 (fixtures are guesses, unrun): a declared total carries an optional escrowed bound.
    fn bounded(group_by: &[&str], bound: Option<TotalBound>) -> TableDef {
        let mut def = backfilled(None);
        def.indexes = vec![IndexDef {
            name: "spent".to_owned(),
            kind: IndexKind::Total {
                group_by: group_by.iter().map(|column| (*column).to_owned()).collect(), sums: vec!["count".to_owned()],
                keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound,
            },
        }];
        def
    }

    fn bound(sum: &str, max: u64, scope: &[&str]) -> Option<TotalBound> {
        Some(TotalBound::new(sum.to_owned(), max, scope.iter().map(|column| (*column).to_owned()).collect()))
    }

    /// SHARD-v2 R44 (unrun): a grouped kept total is admitted on a placed table as on a Home one, and never under a bound.
    #[test]
    fn a_grouped_kept_total_is_admitted_placed_or_at_home_and_never_bounded() {
        let grouped = |place_by: Option<PlaceBy>, bound: Option<TotalBound>| {
            let mut def = bounded(&["count"], bound);
            def.place_by = place_by;
            if let IndexKind::Total { keeps_erased, .. } = &mut def.indexes[0].kind { *keeps_erased = true; }
            def
        };
        assert!(grouped(None, None).validate().is_ok(), "a Home table");
        assert!(grouped(Some(PlaceBy::place()), None).validate().is_ok(), "a placed table");
        assert!(grouped(Some(PlaceBy::place()), bound("count", 100, &[])).validate().is_err(), "a bounded grouped kept total");
    }

    #[test]
    fn a_bound_fits_an_int64_sum_or_the_count_and_a_scope_inside_the_group() {
        assert!(bounded(&[], bound("count", 100, &[])).validate().is_ok(), "a bound on a sum");
        assert!(bounded(&[], bound("", 100, &[])).validate().is_ok(), "a bound on the count");
        assert!(bounded(&["count"], bound("count", 100, &["count"])).validate().is_ok(), "a scope inside the group");
        assert!(bounded(&[], bound("missing", 100, &[])).validate().is_err(), "a sum the total does not keep");
        assert!(bounded(&[], bound("count", 0, &[])).validate().is_ok());
        assert!(bounded(&[], bound("", 0, &[])).validate().is_ok());
        assert!(bounded(&[], bound("count", i64::MAX as u64, &[])).validate().is_ok());
        assert!(bounded(&[], bound("count", i64::MAX as u64 + 1, &[])).validate().is_err());
        assert!(bounded(&[], bound("count", 100, &["count"])).validate().is_err(), "a scope outside the group");
    }

    #[test]
    fn a_redefine_moves_the_maximum_and_never_the_sum_or_the_scope() {
        let current = bounded(&["count"], bound("count", 100, &["count"]));
        assert!(bounded(&["count"], bound("count", 40, &["count"])).evolution(&current).is_ok(), "lowering reclaims");
        assert!(bounded(&["count"], bound("count", 400, &["count"])).evolution(&current).is_ok(), "raising makes room");
        assert!(bounded(&["count"], bound("", 100, &["count"])).evolution(&current).is_err(), "the sum is fixed");
        assert!(bounded(&["count"], bound("count", 100, &[])).evolution(&current).is_err(), "the scope is fixed");
        assert!(bounded(&["count"], None).evolution(&current).is_ok(), "a bound may be lifted");
        assert!(current.evolution(&bounded(&["count"], None)).is_ok(), "a bound may begin on a table with rows, once seeded");
        assert!(current.evolution(&backfilled(None)).is_ok(), "or with its total");
        let mut kept = bounded(&[], bound("", 100, &[]));
        if let IndexKind::Total { sums, keeps_erased, .. } = &mut kept.indexes[0].kind { (*sums, *keeps_erased) = (Vec::new(), true); }
        let mut unbounded = kept.clone();
        if let IndexKind::Total { bound, .. } = &mut unbounded.indexes[0].kind { *bound = None; }
        assert!(kept.evolution(&unbounded).is_err(), "erased rows are no longer there to count");
    }

    #[test]
    fn a_total_without_a_bound_encodes_as_it_did_before() {
        let json = serde_json::to_string(&bounded(&[], None)).unwrap();
        assert!(!json.contains("bound"), "{json}");
        let with = serde_json::to_string(&bounded(&[], bound("count", 7, &[]))).unwrap();
        assert_eq!(serde_json::from_str::<TableDef>(&with).unwrap(), bounded(&[], bound("count", 7, &[])));
    }
}

#[cfg(test)]
mod wrapping_generation_tests {
    use super::*;
    use rtdb_value::unit_digest::GenerationUnit;

    #[test]
    fn a_row_refuses_two_generations_of_one_protection_or_more_than_the_generation_cap() {
        let old = GenerationUnit { protection: [7; 32], generation: 1 };
        let next = GenerationUnit { generation: 2, ..old };
        assert!(!admitted_row_units(&BTreeSet::from([old.to_unit(), next.to_unit()])));

        let protections: BTreeSet<_> = (0..=MAX_ROW_UNITS).map(|id| {
            GenerationUnit { protection: [id as u8; 32], generation: 1 }.to_unit()
        }).collect();
        assert!(!admitted_row_units(&protections));
    }
}
