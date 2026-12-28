//! The typed table model the adapter serves (`dev/doc/typed-tables.adoc`): table definitions, typed values and rows.
//!
//! A typed table is an ordinary table whose rows carry the system cells `_id` (the binary entity id), `_key_prefix`,
//! `_units` and, where declared, `_expires`, beside one cell per declared column.
//! Valid time is the table's native valid time.
//! Every value has one total order: `Null` first, then by variant, then by contents, with floats ordering signed
//! zeros apart and all NaNs equal and last.

use rtdb_index::{direction::Direction, projection::RouterScheme};

use std::{cmp::Ordering, collections::{BTreeMap, BTreeSet}};

#[cfg(test)]
use rtdb_storage_encoding::row_key::row_key;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use {rtdb_storage_encoding::row_key::{one_row, row_key_spec}, vstd::prelude::*};
use serde::{Deserialize, Serialize};

use rtdb_index::total::Overflow;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod charge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_type;
mod index_value;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod model_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod model_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod valid_time;

pub use decimal_type::{decimal_digits, decimal_scale, DECIMAL_END, MAX_DECIMAL_PRECISION};
pub(crate) use rtdb_domain::typed_tables::table_name;
pub use rtdb_domain::typed_tables::{ID, MAX_NAME_BYTES, OWN, TableName, declared_identifier, is_application_schema, is_own_table, typed_table};
pub use valid_time::ValidTime;

/// The stored cell that says when a row version was written. An erase that cannot decode it names it among the columns a row does
/// not tell.
pub const WRITTEN_BASIS: &str = "_rtdb_written_basis";

/// The most declared columns one table holds.
pub const MAX_COLUMNS: usize = 1024;

/// A top-level field can start with an underscore outside the system namespace.
pub fn declared_column(name: &str) -> bool {
    model_step::column_name_admitted(
        name.len(), MAX_NAME_BYTES, declared_identifier(name),
        name.strip_prefix('_').map(declared_identifier), rtdb_storage_encoding::id::reserved_column(name),
    )
}

/// The most indexes one table declares.
pub const MAX_INDEXES: usize = 64;
/// The largest vector width a column declaration and its projection admit.
pub use rtdb_index::projection::MAX_DIMENSIONS as MAX_VECTOR_DIMS;
/// The longest `_id`, place or unit, in bytes.
pub use model_step::MAX_KEY_BYTES;
pub use model_step::MAX_ROW_UNITS;
/// The most terms one filter holds, counting every node.
pub const MAX_FILTER_TERMS: usize = 1024;
/// The most queries one read carries.
pub const MAX_QUERIES: usize = 64;

/// The system cells of a typed row.
pub const KEY_PREFIX: &str = rtdb_storage_encoding::id::KEY_PREFIX_COLUMN;
pub use rtdb_domain::liveness::EXPIRES;
pub use rtdb_storage_encoding::key_id::UNITS;
/// The column that holds the amount of a counter row.
pub const COUNT: &str = "n";
pub const VALID_FROM: &str = "_valid_from";
pub const VALID_TO: &str = "_valid_to";

macro_rules! total_float {
    ($(#[$doc:meta])* $name:ident, $float:ty) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug)]
        #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
        pub struct $name(pub $float);

        impl $name {
            pub(crate) fn order_key(self) -> u64 {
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

/// The numbers of a vector, without the order that [`F32`] gives them.
fn plain_components(components: &[F32]) -> std::borrow::Cow<'_, [f32]> {
    components.iter().map(|component| component.0).collect()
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
    /// A WGS84 XY geometry of any kind as its canonical WKB ([`canonical_geometry`]).
    Geometry(Vec<u8>),
}

impl Value {
    /// The one form of this value in the native typed profile: every NaN is one NaN, and the two zeros stay two values.
    /// SQL has another profile, where the zeros are one number (`rtdb_value::order::OrderKey::same_sql_group`).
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
            Self::Struct(fields) => crate::workspace::fields_bytes(fields),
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

/// The longest stored geometry, in WKB bytes.
pub const MAX_GEOMETRY_BYTES: usize = 1 << 20;

/// Whether `wkb` is an admitted WGS84 XY geometry written canonically, as `rtdb_geometry::Geometry::wkb` writes it:
/// valid rings and holes, finite coordinates in range, `-0` written as `0`. Nothing is repaired.
pub fn canonical_geometry(wkb: &[u8]) -> bool {
    model_step::geometry_bytes_within_limit(wkb.len())
        && rtdb_index::spatial::stored_shape(wkb).is_some_and(|geometry| geometry.wkb() == wkb)
}

/// What the components of a stored vector say of its direction.
pub fn direction(vector: &[F32]) -> Direction { rtdb_index::router::direction_of(vector.iter().map(|component| component.0)) }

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

    fn admits_decimal(&self, unscaled: i128, scale: u8) -> bool {
        let Self::Decimal { precision, scale: declared } = *self else { return false };
        scale == declared && self.valid() && unscaled.unsigned_abs() < 10u128.pow(u32::from(precision))
    }

    /// Whether a non-null `value` has this type, its geometries are valid and its vectors finite: what a write needs.
    pub fn admits(&self, value: &Value) -> bool {
        self.fits(value, canonical_geometry, |vector| !matches!(direction(vector), Direction::NotFinite))
    }

    /// Whether a non-null `value` that a row holds has this type. A geometry is taken as its bytes, and a vector as its
    /// components: whoever carries a row on does not judge them again, or one that was admitted by an earlier rule would stop
    /// it for good.
    pub fn holds(&self, value: &Value) -> bool { self.fits(value, |_| true, |_| true) }

    fn fits_scalar(&self, value: &Value) -> bool {
        matches!(
            (self, value),
            (Self::Bool, Value::Bool(_))
                | (Self::Int64, Value::Int64(_))
                | (Self::Float64, Value::Float64(_))
                | (Self::Utf8, Value::Utf8(_))
                | (Self::Binary, Value::Binary(_))
                | (Self::Timestamp, Value::Timestamp(_))
                | (Self::Id, Value::Id(_))
                | (Self::Point, Value::Point { .. })
        )
    }

    fn fits_struct(fields: &[FieldType], values: &BTreeMap<String, Value>, shape: fn(&[u8]) -> bool, numbers: fn(&[F32]) -> bool) -> bool {
        let all_known = values.keys().all(|key| fields.iter().any(|field| &field.name == key));
        all_known && fields.iter().all(|field| Self::fits_struct_field(field, values.get(&field.name), shape, numbers))
    }

    fn fits_struct_field(field: &FieldType, entry: Option<&Value>, shape: fn(&[u8]) -> bool, numbers: fn(&[F32]) -> bool) -> bool {
        // Arrow has one missing-member representation. Only omission
        // survives opening a nullable child as the same typed map.
        match entry {
            None => model_step::struct_field_fits(false, false, field.nullable, false),
            Some(Value::Null) => model_step::struct_field_fits(true, true, field.nullable, false),
            Some(value) => model_step::struct_field_fits(true, false, field.nullable, field.ty.fits(value, shape, numbers)),
        }
    }

    fn fits_compound(&self, value: &Value, shape: fn(&[u8]) -> bool, numbers: fn(&[F32]) -> bool) -> bool {
        match (self, value) {
            (Self::Vector { dims }, Value::Vector(vector)) => vector.len() == usize::from(*dims) && numbers(vector),
            (Self::List(item), Value::List(items)) => items.iter().all(|v| !v.is_null() && item.fits(v, shape, numbers)),
            (Self::Struct(fields), Value::Struct(values)) => Self::fits_struct(fields, values, shape, numbers),
            _ => false,
        }
    }

    fn fits(&self, value: &Value, shape: fn(&[u8]) -> bool, numbers: fn(&[F32]) -> bool) -> bool {
        if self.fits_scalar(value) {
            return true;
        }
        match (self, value) {
            (Self::Geometry, Value::Geometry(wkb)) => shape(wkb),
            (Self::Decimal { .. }, Value::Decimal { scale, unscaled }) => self.admits_decimal(*unscaled, *scale),
            _ => self.fits_compound(value, shape, numbers),
        }
    }

    /// Whether an index can order, range and compare this type.
    pub fn ordered(&self) -> bool {
        crate::query::names::keyed(crate::filter::kind::Kind::of_type(self))
    }

    fn valid_struct_fields(fields: &[FieldType]) -> bool {
        !fields.is_empty()
            && fields.iter().map(|field| &field.name).collect::<BTreeSet<_>>().len() == fields.len()
            && fields.iter().all(|field| declared_identifier(&field.name) && field.ty.valid())
    }

    /// Whether this type can be declared, including all nested fields.
    pub fn valid(&self) -> bool {
        match self {
            Self::Vector { dims } => model_step::vector_dims_valid(*dims, MAX_VECTOR_DIMS),
            Self::Decimal { precision, scale } => decimal_digits(u32::from(*precision), u32::from(*scale)).is_some(),
            Self::List(item) => item.valid(),
            Self::Struct(fields) => Self::valid_struct_fields(fields),
            _ => true,
        }
    }
}

/// One declared column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
    /// An ordered key for this column can carry the version's stored scope label.
    pub fn has_stored_label_key(&self) -> bool {
        model_step::column_has_stored_label_key(
            matches!(self.ty, ColumnType::Binary | ColumnType::Id),
            self.backfill.as_ref().is_none_or(Value::is_null),
        )
    }
}

/// The analyzer named by a typed text declaration, including its stop-word policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum OnExpire {
    #[default]
    Drop,
    Fold,
}

/// What an index serves. `_key_prefix` leads every index, so every lookup stays inside the places a read names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum IndexKind {
    /// An ordered index over `(_key_prefix, columns…, _id)`.
    Ordered { columns: Vec<String> },
    /// A ranked full-text index over one `Utf8` column, scored using corpus statistics from the selected places.
    Text {
        column: String,
        #[serde(default)]
        analyzer: TextAnalyzer,
        #[serde(default)]
        filter_fields: Vec<String>,
    },
    /// Cosine distance over one fixed-width vector column. A zero vector has no distance to any probe, so no search could answer
    /// its row: a write of one is refused while the index is declared or staged ([`IndexDef::undirected`]), the build of the
    /// index stops at one, and a search that still finds one refuses. A row without a vector is no answer of a search.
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
    /// Distance and containment over one `Point` or `Geometry` column.
    Spatial {
        column: String,
        #[serde(default)]
        filter_fields: Vec<String>,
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

/// A bound on a declared total (SHARD-v2 R59), the escrowed form of R45's capacity condition. Every write that
/// changes the bounded quantity spends against it; a spend that would take the quantity above `max` refuses `CapacityExceeded`, only
/// after a reclaim of every block at one cut. Refunds and credits are negative amounts and are never refused. Escrow is invisible to a
/// caller: at one owner the whole of `max` is the owner's block, so every spend is a local add.
///
/// The quantity is read through an ordinary `Total` read, under the read's visibility, at one cut: there is no special "used" read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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

    /// Whether this index searches by the direction of a vector that is zero in the column that `value` gives.
    pub fn undirected<'v>(&self, value: impl Fn(&str) -> Option<&'v Value>) -> bool {
        matches!(&self.kind, IndexKind::Vector { column, .. }
            if matches!(value(column), Some(Value::Vector(vector)) if matches!(direction(vector), Direction::Zero)))
    }

    pub fn fields(&self) -> impl Iterator<Item = &str> {
        let (first, rest) = match &self.kind {
            IndexKind::Ordered { columns } => (columns.as_slice(), &[][..]),
            IndexKind::Total { group_by, sums, .. } => (group_by.as_slice(), sums.as_slice()),
            IndexKind::Text { column, filter_fields, .. }
            | IndexKind::Vector { column, filter_fields, .. }
            | IndexKind::Spatial { column, filter_fields } =>
                (std::slice::from_ref(column), filter_fields.as_slice()),
        };
        first.iter().chain(rest).map(String::as_str)
    }
}

/// A staged index retains the target shape of the new fields it reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct StagedIndex {
    #[serde(flatten)]
    pub index: IndexDef,
    pub added_columns: Vec<ColumnDef>,
    pub target_expires: bool,
    pub definition_digest: [u8; 32],
    pub declared_at_micros: i64,
    pub declared_position: u64,
    pub ordinal: u32,
    /// The generation this stage began for a bound the table does not yet declare: the log position of the stage. Its ledger counts
    /// the table's rows while the build is pending ([`crate::bound::SeedRow`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
}

use rtdb_domain::typed_tables::IndexActivation;

impl StagedIndex {
    pub fn bound(&self) -> Option<&TotalBound> { self.index.bound() }

    pub fn activation(&self, table: &TableName) -> rtdb_value::error::Result<IndexActivation> {
        use sha2::{Digest, Sha256};

        let encoded = serde_json::to_vec(&(table, self)).map_err(|error| {
            rtdb_value::error::Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, error.to_string())
        })?;
        let stamp = Sha256::new_with_prefix(b"rtdb.index-activation/v1\0").chain_update(encoded).finalize().into();
        Ok(IndexActivation {
            table: table.clone(), name: self.index.name.clone(), declared_at_micros: self.declared_at_micros, stamp,
        })
    }
}

/// The immutable valid-time representation of a table.
/// Wire values zero and one retain the original boolean interpretation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(i32)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ValidMode {
    #[default]
    None = 0,
    Period = 1,
    Instant = 2,
}

impl From<bool> for ValidMode {
    fn from(period: bool) -> Self {
        match model_step::valid_mode_from_bool(period) {
            model_step::ValidModeTag::None => Self::None,
            model_step::ValidModeTag::Period => Self::Period,
            model_step::ValidModeTag::Instant => Self::Instant,
        }
    }
}

impl TryFrom<i32> for ValidMode {
    type Error = &'static str;

    fn try_from(value: i32) -> Result<Self, Self::Error> {
        match model_step::valid_mode_from_i32(value) {
            Some(model_step::ValidModeTag::None) => Ok(Self::None),
            Some(model_step::ValidModeTag::Period) => Ok(Self::Period),
            Some(model_step::ValidModeTag::Instant) => Ok(Self::Instant),
            None => Err("Unknown valid-time mode"),
        }
    }
}

/// A table's whole definition.
/// An evolving definition keeps existing rows. A change that would discard or reinterpret them refuses
/// `IncompatibleDefinition`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TableDef {
    /// Ordered, distinct key columns. A sole `_id` denotes an opaque address.
    pub primary_key: Vec<String>,
    pub table: TableName,
    pub columns: Vec<ColumnDef>,
    pub indexes: Vec<IndexDef>,
    pub valid_mode: ValidMode,
    /// The table uses `_expires`.
    pub expires: bool,
    /// When present, partition rows and secondary entries by the leading primary key column.
    pub partition_by: Option<String>,
}

impl TableDef {
    pub fn valid_time(&self) -> bool { self.valid_mode != ValidMode::None }

    /// System time columns survive projection even when no declared field does.
    pub fn check_row_times(&self, valid: ValidTime, expires: Option<i64>) -> Result<(), String> {
        match model_step::row_times_verdict(self.valid_time(), valid == ValidTime::ALWAYS, self.expires, expires.is_some()) {
            model_step::RowTimesVerdict::Ok => Ok(()),
            model_step::RowTimesVerdict::NoValidTime => Err(format!("Table {} has no valid time", self.table)),
            model_step::RowTimesVerdict::NoLifetime => Err(format!("Table {} has no lifetime", self.table)),
        }
    }

    pub fn instant_series(&self) -> bool { self.valid_mode == ValidMode::Instant }

    /// Whether a reader of the rows sees the same under either definition of the table. An index and a
    /// placement change how rows are stored and found, and no row that a reader is shown.
    pub fn shows_rows_as(&self, other: &TableDef) -> bool {
        let TableDef { primary_key, table, columns, indexes: _, valid_mode, expires, partition_by: _ } = self;
        *primary_key == other.primary_key && *table == other.table && *columns == other.columns && *valid_mode == other.valid_mode && *expires == other.expires
    }

    fn check_evolution_header(&self, current: &TableDef) -> Result<(), String> {
        let table = &self.table;
        if self.primary_key != current.primary_key {
            return Err(format!("Table {table} cannot change its primary key"));
        }
        if self.partition_by != current.partition_by {
            return Err(format!("Table {table} cannot change how it is placed"));
        }
        match model_step::table_evolution_header_verdict(
            self.table == current.table,
            self.valid_mode == current.valid_mode,
            current.expires,
            self.expires,
            true,
        ) {
            model_step::EvolutionHeaderVerdict::Ok | model_step::EvolutionHeaderVerdict::PlacementChanged => Ok(()),
            model_step::EvolutionHeaderVerdict::DifferentTable => Err(format!("Table {table} cannot evolve {}", current.table)),
            model_step::EvolutionHeaderVerdict::ValidModeChanged => Err(format!("Table {table} cannot change valid-time mode")),
            model_step::EvolutionHeaderVerdict::LifetimeRemoved => Err(format!("Table {table} cannot remove its lifetime")),
        }
    }

    fn kept_column_verdict(&self, column: &ColumnDef) -> model_step::KeptColumnVerdict {
        match self.column(&column.name) {
            None => model_step::kept_column_evolution_verdict(false, false, column.nullable, false, false, false),
            Some(next) => model_step::kept_column_evolution_verdict(
                true, next.ty == column.ty, column.nullable, next.nullable, next.backfill.is_some(), next.backfill == column.backfill,
            ),
        }
    }

    fn check_kept_column(&self, column: &ColumnDef) -> Result<(), String> {
        let table = &self.table;
        match self.kept_column_verdict(column) {
            model_step::KeptColumnVerdict::Ok => Ok(()),
            model_step::KeptColumnVerdict::Removed => Err(format!("Table {table} cannot remove column {}", column.name)),
            model_step::KeptColumnVerdict::TypeChanged => Err(format!("Column {} of {table} cannot change its type", column.name)),
            model_step::KeptColumnVerdict::BecameRequired => Err(format!("Column {} of {table} cannot become required", column.name)),
            model_step::KeptColumnVerdict::BackfillChanged => Err(format!("Column {} of {table} cannot change its backfill", column.name)),
        }
    }

    fn check_added_columns(&self, current: &TableDef) -> Result<(), String> {
        for column in self.columns.iter().filter(|column| current.column(&column.name).is_none()) {
            let has_backfill = column.backfill.as_ref().is_some_and(|value| *value != Value::Null);
            if !model_step::added_column_evolution_ok(column.nullable, has_backfill) {
                return Err(format!("Column {} added to {} is neither nullable nor backfilled", column.name, self.table));
            }
        }
        Ok(())
    }

    fn check_evolved_bounds(&self, current: &TableDef) -> Result<(), String> {
        let table = &self.table;
        // A bound's maximum moves freely on a redefine; its sum and its scope are what its parents are keyed by, and never change.
        for index in &current.indexes {
            let (Some(was), Some(now)) = (index.bound(), self.index(&index.name).and_then(IndexDef::bound)) else { continue };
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
        Ok(())
    }

    /// The definition this one makes of `current`, the defined table of the same name, keeping every row version: each
    /// current column kept with its type (relaxing it to nullable) and its backfill (omitted keeps it, and no later
    /// define sets or changes it), added columns nullable or backfilled, a lifetime added and indexes changed freely.
    /// Anything else would discard or reinterpret stored values.
    pub fn evolution(&self, current: &TableDef) -> Result<TableDef, String> {
        self.check_evolution_header(current)?;
        for column in &current.columns {
            self.check_kept_column(column)?;
        }
        self.check_added_columns(current)?;
        self.check_evolved_bounds(current)?;
        let mut evolved = self.clone();
        for column in &mut evolved.columns {
            if let Some(kept) = current.column(&column.name) { column.backfill.clone_from(&kept.backfill); }
        }
        Ok(evolved)
    }

    /// Names this definition. Definitions that differ in anything, the order of their columns too, have different names.
    pub fn digest(&self) -> Result<[u8; 32], rtdb_value::error::Anomaly> {
        use rtdb_value::error::{Anomaly, IncorrectKind, Kind};
        use sha2::{Digest as _, Sha256};
        let encoded = serde_json::to_vec(self)
            .map_err(|error| Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), error.to_string()))?;
        Ok(Sha256::new_with_prefix(b"rtdb/table-definition/v1\0").chain_update(encoded).finalize().into())
    }

    pub fn column(&self, name: &str) -> Option<&ColumnDef> { self.columns.iter().find(|column| column.name == name) }

    pub fn index(&self, name: &str) -> Option<&IndexDef> { self.indexes.iter().find(|index| index.name == name) }

    /// The type of the declared column `name`, as a read or an order sees it.
    pub fn readable_type(&self, name: &str) -> Option<&ColumnType> { self.column(name).map(|column| &column.ty) }

    fn has_instant_column(&self, name: &str, ty: ColumnType, nullable: bool) -> bool {
        self.column(name).is_some_and(|c| c.ty == ty && c.nullable == nullable && c.backfill.is_none())
    }

    fn validate_instant_series(&self) -> Result<(), String> {
        if !self.instant_series() {
            return Ok(());
        }
        let accepted_ok = self.has_instant_column("accepted_micros", ColumnType::Int64, true);
        let samples_ok = self.has_instant_column("value", ColumnType::Binary, false)
            && self.has_instant_column("label", ColumnType::Binary, false);
        if !model_step::instant_series_schema_valid(self.columns.len(), accepted_ok, samples_ok, self.indexes.is_empty()) {
            return Err(format!("Instant series {} has a fixed sample schema", self.table));
        }
        Ok(())
    }

    fn validate_column_types(&self) -> Result<(), String> {
        if self.columns.iter().map(|c| &c.name).collect::<BTreeSet<_>>().len() != self.columns.len() {
            return Err(format!("Table {} declares a column twice", self.table));
        }
        if let Some(column) = self.columns.iter().find(|column| !column.ty.valid()) {
            return Err(format!("Column {} of {} has an invalid type", column.name, self.table));
        }
        if self.indexes.iter().map(|i| &i.name).collect::<BTreeSet<_>>().len() != self.indexes.len() {
            return Err(format!("Table {} declares an index twice", self.table));
        }
        Ok(())
    }

    fn validate_columns_and_names(&self) -> Result<(), String> {
        if !model_step::table_bounds_within_limits(self.columns.len(), self.indexes.len()) {
            return Err(format!("Table {} declares too many columns or indexes", self.table));
        }
        if self.columns.iter().any(|column| !declared_column(&column.name))
            || self.indexes.iter().any(|index| !declared_identifier(&index.name))
        {
            return Err(format!("Table {} declares a name that is not an identifier", self.table));
        }
        self.validate_column_types()
    }

    fn column_fits(&self, name: &str, admits: fn(&ColumnType) -> bool) -> bool {
        self.column(name).is_some_and(|column| admits(&column.ty))
    }

    fn ordered_columns_fit(&self, names: &[String]) -> bool {
        distinct_names(names) && names.iter().all(|field| self.column_fits(field, ColumnType::ordered))
    }

    fn total_index_columns_fit(&self, group_by: &[String], sums: &[String], bound: &Option<TotalBound>) -> bool {
        let bound_ok = bound.as_ref().is_none_or(|bound| bound.fits(group_by, sums, |name| self.column(name).map(|c| c.ty.clone())));
        let sums_ok = distinct_names(sums) && sums.iter().all(|c| self.column_fits(c, is_summable_type));
        bound_ok && self.ordered_columns_fit(group_by) && sums_ok
    }

    fn validate_total_index(
        &self, group_by: &[String], sums: &[String], keeps_erased: bool, on_expire: OnExpire, bound: &Option<TotalBound>,
    ) -> Result<bool, String> {
        let has_group_or_sum = !group_by.is_empty() || !sums.is_empty();
        match model_step::total_index_policy_verdict(
            on_expire == OnExpire::Fold, self.expires, self.valid_time(), keeps_erased, has_group_or_sum, bound.is_some(),
        ) {
            model_step::TotalIndexPolicyVerdict::FoldingRequiresExpiryOnly =>
                return Err(format!("A folding total of {} requires event expiry without valid-time slices", self.table)),
            model_step::TotalIndexPolicyVerdict::GroupedKeptTotalCannotBind =>
                return Err(format!("A grouped kept total of {} has no capacity bound", self.table)),
            model_step::TotalIndexPolicyVerdict::Ok => {}
        }
        Ok(self.total_index_columns_fit(group_by, sums, bound))
    }

    fn validate_vector_index(&self, column: &str, filter_fields: &[String], recall: Option<F64>, model: Option<&str>) -> bool {
        self.column_fits(column, is_vector_type) && self.ordered_columns_fit(filter_fields)
            && crate::query::answer_admission::vector_options_valid(
                recall.map(|target| target.0.to_bits()), model.map(str::len),
            )
    }

    fn validate_secondary_index(&self, kind: &IndexKind) -> bool {
        match kind {
            IndexKind::Text { column, filter_fields, .. } =>
                self.column_fits(column, is_utf8_type) && self.ordered_columns_fit(filter_fields),
            IndexKind::Vector { column, filter_fields, recall, model, .. } =>
                self.validate_vector_index(column, filter_fields, *recall, model.as_deref()),
            IndexKind::Spatial { column, filter_fields } =>
                self.column_fits(column, is_spatial_type) && self.ordered_columns_fit(filter_fields),
            _ => false,
        }
    }

    fn column_fits_dyn(&self, name: &str, admits: &dyn Fn(&ColumnType) -> bool) -> bool {
        self.column(name).is_some_and(|column| admits(&column.ty))
    }

    fn validate_index(&self, index: &IndexDef) -> Result<(), String> {
        let fits = |column: &String, admits: &dyn Fn(&ColumnType) -> bool| self.column_fits_dyn(column, admits);
        let valid = match &index.kind {
            IndexKind::Ordered { columns } => {
                !columns.is_empty() && distinct_names(columns)
                    && columns.iter().all(|column| fits(column, &ColumnType::ordered))
            }
            IndexKind::Total { group_by, sums, keeps_erased, on_expire, bound, .. } =>
                self.validate_total_index(group_by, sums, *keeps_erased, *on_expire, bound)?,
            other => self.validate_secondary_index(other),
        };
        if !valid {
            return Err(format!("Index {} of {} does not fit its columns", index.name, self.table));
        }
        Ok(())
    }

    fn validate_primary_key(&self) -> Result<(), String> {
        use model_step::PrimaryShape;
        let leads = self.partition_by.as_ref().map(|name| self.primary_key.first() == Some(name));
        let invalid = || format!("Table {} needs distinct, non-null, ordered primary key columns", self.table);
        match model_step::primary_shape_step(leads, self.primary_key == ["_id"], self.primary_key.len()) {
            PrimaryShape::Misplaced => return Err(format!("Partition column must lead the primary key of {}", self.table)),
            PrimaryShape::Implicit => return Ok(()),
            PrimaryShape::Empty => return Err(invalid()),
            PrimaryShape::Columns => {}
        }
        let mut seen = BTreeSet::new();
        for name in &self.primary_key {
            let column = self.column(name).map(|c| (c.nullable, c.ty.ordered()));
            if !model_step::primary_column_step(seen.insert(name), column) { return Err(invalid()); }
        }
        Ok(())
    }

    /// The first component routes the row. The remaining fields form a self-delimiting sort key.
    pub fn primary_address(&self, columns: &BTreeMap<String, Value>) -> Result<PrimaryKey, String> {
        use model_step::PrimaryPart;
        self.validate_primary_key()?;
        let mut prefix = Vec::new();
        let mut suffix = Vec::new();
        for (i, name) in self.primary_key.iter().enumerate() {
            let column = self.column(name).ok_or_else(|| format!("{} requires an explicit address", self.table))?;
            let value = columns.get(name).ok_or_else(|| format!("Missing primary key column {name}"))?;
            let invalid = || format!("Invalid primary key column {name}");
            let part = match model_step::primary_part_step(i, value.is_null(), column.ty.admits(value)) {
                PrimaryPart::Prefix => &mut prefix,
                PrimaryPart::Suffix => &mut suffix,
                PrimaryPart::Invalid => return Err(invalid()),
            };
            if !rtdb_storage_encoding::index_key::ordered_field(&value.field(), part) { return Err(invalid()); }
        }
        let suffix = model_step::primary_suffix_step(suffix);
        if !model_step::row_key_sizes_valid(suffix.len(), prefix.len()) {
            return Err(format!("Primary key of {} exceeds the key limit", self.table));
        }
        Ok(PrimaryKey { prefix, suffix })
    }

    /// Distinct names, valid types, and indexes over existing columns of a fitting type.
    pub fn validate(&self) -> Result<(), String> {
        self.validate_instant_series()?;
        self.validate_columns_and_names()?;
        self.validate_primary_key()?;
        for index in &self.indexes {
            self.validate_index(index)?;
        }
        Ok(())
    }
}

/// A defined table as the registry keeps it: its definition, and the log position of the define that added each column
/// an evolving define added.
/// A version of the table written before that position predates the column and reads its backfill; one written at or
/// after it reads what it was put with, null included.
/// A column the table was defined with has no position: no version of the table's generation predates it.
/// A staged index is maintained until activation or a superseding declaration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
    pub fn live_staged(&self, _now_micros: i64) -> impl Iterator<Item = &StagedIndex> {
        self.staged.iter()
    }

    /// Reassemble the ordered declaration after all its projections have been built.
    pub fn activated_definition(&self) -> Option<TableDef> {
        let mut def = self.def.clone();
        for stage in &self.staged {
            def.indexes.retain(|index| index.name != stage.index.name);
            let ordinal = stage.ordinal as usize;
            if ordinal > def.indexes.len() { return None; }
            def.indexes.insert(ordinal, stage.index.clone());
        }
        def.validate().ok()?;
        Some(def)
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
        model_step::column_predates_version(self.added.get(column).copied(), written)
    }
}

impl ValidTime {
    pub const ALWAYS: Self = Self { from: i64::MIN, to: None };
}

impl Default for ValidTime {
    fn default() -> Self { Self::ALWAYS }
}

/// Ordered primary key. The first field determines the partition and the remaining
/// fields form a self-delimiting suffix within it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct PrimaryKey {
    pub prefix: Vec<u8>,
    pub suffix: Vec<u8>,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl PrimaryKey {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
        ensures out@ == row_key_spec(self.prefix@, self.suffix@),
    ))]
    pub fn encoded(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        rtdb_storage_encoding::row_key::row_key_into(&self.prefix, &self.suffix, &mut bytes);
        bytes
    }

    /// Each prefix byte can escape to two bytes, followed by the two-byte terminator and the raw suffix.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
        ensures
            out matches Some(key) ==> {
                &&& bytes@ == row_key_spec(key.prefix@, key.suffix@)
                &&& bytes@.len() <= 3 * MAX_KEY_BYTES + 2
                &&& 0 < key.prefix@.len() <= MAX_KEY_BYTES
                &&& 0 < key.suffix@.len() <= MAX_KEY_BYTES
            },
            out is None && bytes@.len() <= 3 * MAX_KEY_BYTES + 2 ==>
                forall|p: Seq<u8>, s: Seq<u8>| 0 < p.len() <= MAX_KEY_BYTES && 0 < s.len() <= MAX_KEY_BYTES
                    ==> bytes@ != #[trigger] row_key_spec(p, s),
    ))]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > MAX_KEY_BYTES * 3 + 2 { return None; }
        let (prefix, suffix) = rtdb_storage_encoding::row_key::split_key(bytes)?;
        if !model_step::row_key_sizes_valid(suffix.len(), prefix.len()) {
            #[cfg(all(verus_keep_ghost, feature = "verus"))]
            proof! {
                assert forall|p: Seq<u8>, s: Seq<u8>| 0 < p.len() <= MAX_KEY_BYTES && 0 < s.len() <= MAX_KEY_BYTES
                    implies bytes@ != #[trigger] row_key_spec(p, s) by {
                    if bytes@ == row_key_spec(p, s) { one_row(prefix@, suffix@, p, s); }
                }
            }
            return None;
        }
        Some(Self { prefix, suffix: suffix.to_vec() })
    }
}

/// One row version: its system cells and its declared columns. An absent declared column reads as `Null`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Row {
    pub key: PrimaryKey,
    pub units: BTreeSet<Vec<u8>>,
    pub valid: ValidTime,
    /// Microseconds; set only in a table with `_expires`.
    pub expires: Option<i64>,
    pub columns: BTreeMap<String, Value>,
}

impl Row {
    /// The ordered storage address of the row.
    pub fn key(&self) -> Vec<u8> { self.key.encoded() }

    /// The logical label of this row under a checked visibility declaration.
    pub fn scope_label(&self, column: &str) -> Option<&[u8]> {
        if column == KEY_PREFIX { return Some(&self.key.prefix); }
        match self.columns.get(column) {
            Some(Value::Binary(label)) => Some(label),
            _ => None,
        }
    }

    /// The bytes this row holds in memory, as a clone of it allocates them.
    pub fn held_bytes(&self) -> usize {
        Self::image_bytes(self.key.suffix.len(), self.key.prefix.len(), &self.units, crate::workspace::fields_bytes(&self.columns))
    }

    /// Shared by a materialized row and the same logical row still in Arrow arrays.
    pub(crate) fn image_bytes(id: usize, place: usize, units: &BTreeSet<Vec<u8>>, fields: usize) -> usize {
        let units = units.iter().fold(0usize, |bytes, unit| {
            bytes.saturating_add(crate::workspace::entry_bytes::<Vec<u8>, ()>()).saturating_add(unit.len())
        });
        model_w41_step::row_bytes(size_of::<Self>(), place, id, units, fields)
    }

    /// The key and value bytes a submit's envelope charges each time a put names this row (`AppendEnvelope`): its
    /// storage key, its units, its valid time and expiry, and every column's name and value.
    pub fn charged_bytes(&self) -> usize {
        let units = self.units.iter().fold(0, |bytes, unit| charge::plus(bytes, unit.len()));
        let columns = self.columns.iter().fold(0, |bytes, (name, value)| charge::named(bytes, name.len(), value.charged_bytes()));
        charge::row(charge::prefix(&self.key.prefix), self.key.suffix.len(), units, self.expires.is_some(), columns)
    }

    fn check_row_identity(&self, table: &TableName) -> Result<(), String> {
        let keys_ok = model_step::row_key_sizes_valid(self.key.suffix.len(), self.key.prefix.len());
        let units_ok = admitted_row_units(&self.units)
            && self.units.iter().all(|unit| model_step::row_unit_len_valid(unit.len()));
        if !keys_ok || !units_ok {
            return Err(format!("A row of {table} has an invalid id, place or unit"));
        }
        Ok(())
    }

    fn check_row_column(&self, column: &ColumnDef, table: &TableName) -> Result<(), String> {
        let value = self.columns.get(&column.name);
        let missing_or_null = value.is_none_or(Value::is_null);
        let admits = value.is_some_and(|v| !v.is_null() && column.ty.admits(v));
        match model_step::row_column_admission_verdict(missing_or_null, column.nullable, admits) {
            model_step::RowColumnVerdict::Ok => Ok(()),
            model_step::RowColumnVerdict::NullNotAllowed => Err(format!("Column {} of {table} is not nullable", column.name)),
            model_step::RowColumnVerdict::TypeMismatch => Err(format!("Column {} of {table} does not admit the value", column.name)),
        }
    }

    /// Whether the row satisfies `def`: known columns of their types, and every non-nullable column present.
    pub fn conforms(&self, def: &TableDef) -> Result<(), String> {
        self.check_row_identity(&def.table)?;
        if def.primary_key != ["_id"] {
            if self.key != def.primary_address(&self.columns)? {
                return Err(format!("Row address disagrees with the primary key of {}", def.table));
            }
        }
        def.check_row_times(self.valid, self.expires)?;
        if let Some(name) = self.columns.keys().find(|name| def.column(name).is_none()) {
            return Err(format!("Table {} has no column {name}", def.table));
        }
        for column in &def.columns {
            self.check_row_column(column, &def.table)?;
        }
        Ok(())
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

fn distinct_names(names: &[String]) -> bool {
    names.iter().collect::<BTreeSet<_>>().len() == names.len()
}

fn is_summable_type(ty: &ColumnType) -> bool {
    matches!(ty, ColumnType::Int64 | ColumnType::Decimal { .. })
}

fn is_utf8_type(ty: &ColumnType) -> bool {
    *ty == ColumnType::Utf8
}

fn is_vector_type(ty: &ColumnType) -> bool {
    matches!(ty, ColumnType::Vector { .. })
}

fn is_spatial_type(ty: &ColumnType) -> bool {
    matches!(ty, ColumnType::Point | ColumnType::Geometry)
}

/// One limit covers all opaque keys attached to a version.
pub fn admitted_row_units(units: &BTreeSet<Vec<u8>>) -> bool {
    model_step::row_unit_count_valid(units.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_options_require_a_nonempty_model_and_positive_recall_at_most_one() {
        use crate::query::answer_admission::vector_options_valid;
        assert!(vector_options_valid(None, None));
        assert!(!vector_options_valid(None, Some(0)));
        for recall in [f64::from_bits(1), 0.5, 1.0] {
            assert!(vector_options_valid(Some(recall.to_bits()), Some(1)));
            assert!(!vector_options_valid(Some(recall.to_bits()), Some(0)));
        }
        for recall in [-0.0, 0.0, -1.0, 1.0_f64.next_up(), f64::INFINITY, f64::NAN] {
            assert!(!vector_options_valid(Some(recall.to_bits()), None));
        }
    }

    #[test]
    fn row_unit_limit_counts_distinct_keys_and_includes_the_last_slot() {
        let mut units: BTreeSet<_> = (0..64u8).map(|key| vec![key]).collect();
        assert!(admitted_row_units(&units));
        assert!(!units.insert(vec![0]));
        assert!(admitted_row_units(&units));
        units.insert(vec![64]);
        assert!(!admitted_row_units(&units));
    }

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
    fn a_table_declares_no_system_column() {
        for name in ["_id", "_rtdb_written_basis", UNITS, KEY_PREFIX] {
            let mut def = placed(None);
            def.columns.push(ColumnDef { name: name.into(), ty: ColumnType::Binary, nullable: true, backfill: None });
            assert!(def.validate().is_err(), "{name}");
        }
    }

    #[test]
    fn a_private_column_counts_its_underscore_toward_the_name_limit() {
        for name in ["_span", "_written", "amount"] {
            assert!(declared_column(name));
        }
        for name in ["_", "__name", "_9", "_rtdb_private", "_valid_from"] {
            assert!(!declared_column(name));
        }
        let longest = format!("_{}", "a".repeat(MAX_NAME_BYTES - 1));
        assert!(declared_column(&longest));
        assert!(!declared_column(&format!("{longest}a")));
    }

    #[test]
    fn primary_key_decoding_bounds_the_unescaped_components() {
        let key = PrimaryKey { prefix: vec![0; MAX_KEY_BYTES], suffix: vec![0xff; MAX_KEY_BYTES] };
        let bytes = key.encoded();
        assert_eq!(bytes.len(), 3 * MAX_KEY_BYTES + 2);
        assert_eq!(PrimaryKey::decode(&bytes), Some(key));
        assert_eq!(PrimaryKey::decode(&[0, 2, 1]), None);
        for size in [0, MAX_KEY_BYTES + 1] {
            let component = vec![1; size];
            assert_eq!(PrimaryKey::decode(&row_key(&component, b"id")), None);
            assert_eq!(PrimaryKey::decode(&row_key(b"place", &component)), None);
        }
    }

    #[test]
    fn a_vector_declaration_in_the_existing_registry_defaults_its_new_options() {
        let kind: IndexKind = serde_json::from_str(r#"{"Vector":{"column":"embedding"}}"#).unwrap();
        assert_eq!(kind, IndexKind::Vector { column: "embedding".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPartition });
    }

    fn backfilled(backfill: Option<Value>) -> TableDef {
        let mut def = TableDef {
            table: TableName::new("app", "records").unwrap(), columns: Vec::new(), indexes: Vec::new(),
            valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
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

    #[test]
    fn partition_precedes_implicit_key_and_single_component_has_a_suffix() {
        let mut def = placed(Some("tenant".into()));
        assert!(def.validate_primary_key().unwrap_err().starts_with("Partition column"));
        def.primary_key.clear();
        assert!(def.validate_primary_key().unwrap_err().starts_with("Partition column"));
        def.primary_key.push("tenant".into());
        def.columns.push(ColumnDef { name: "tenant".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        let address = |value| def.primary_address(&BTreeMap::from([("tenant".into(), value)]));
        assert!(address(Value::Null).is_err());
        assert!(address(Value::Utf8("1".into())).is_err());
        let key = address(Value::Int64(1)).unwrap();
        assert!(!key.prefix.is_empty());
        assert_eq!(key.suffix, [0]);
    }

    #[test]
    fn primary_key_orders_each_component_and_binds_the_address() {
        let mut def = placed(None);
        def.primary_key = vec!["tenant".into(), "sequence".into(), "tag".into()];
        def.columns = def.primary_key.iter().zip([ColumnType::Binary, ColumnType::Int64, ColumnType::Utf8])
            .map(|(name, ty)| ColumnDef { name: name.clone(), ty, nullable: false, backfill: None }).collect();
        def.validate().unwrap();
        let row = |tenant: &[u8], sequence, tag: &str| {
            let columns = BTreeMap::from([
                ("tenant".into(), Value::Binary(tenant.to_vec())), ("sequence".into(), Value::Int64(sequence)),
                ("tag".into(), Value::Utf8(tag.into())),
            ]);
            let key = def.primary_address(&columns).unwrap();
            assert_eq!(PrimaryKey::decode(&key.encoded()).as_ref(), Some(&key));
            Row { key, columns, valid: ValidTime::ALWAYS, expires: None, units: [b"unit".to_vec()].into() }
        };
        let mut first = row(b"a\0", -1, "z");
        first.conforms(&def).unwrap();
        assert_eq!(PrimaryKey::decode(&first.key()).as_ref(), Some(&first.key));
        assert!(first.key() < row(b"a\0", 0, "a").key());
        assert!(first.key() < row(b"b", -2, "a").key());
        assert!(first.key() < row(b"a\0", -1, "z\0").key());
        first.key.suffix.push(0);
        assert!(first.conforms(&def).is_err());
        first.columns.remove("tag");
        assert!(def.primary_address(&first.columns).is_err());
        let mut changed = def.clone();
        changed.primary_key.swap(1, 2);
        assert!(changed.evolution(&def).is_err());
        changed.primary_key.push("tag".into());
        assert!(changed.validate().is_err());
        def.columns[0].nullable = true;
        assert!(def.validate().is_err());
    }

    fn placed(partition_by: Option<String>) -> TableDef {
        let mut def = TableDef {
            table: TableName::new("app", "records").unwrap(), columns: Vec::new(), indexes: Vec::new(),
            valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        def.table = TableName::new("app", "t").unwrap();
        def.partition_by = partition_by;
        def
    }

    #[test]
    fn a_define_cannot_add_change_or_drop_a_tables_placement() {
        let placed_by_place = placed(Some("_id".to_owned()));
        assert_eq!(placed_by_place.evolution(&placed_by_place).unwrap(), placed_by_place, "repeating the placement changes nothing");
        assert!(placed(None).evolution(&placed(None)).is_ok(), "an unplaced table stays unplaced");
        assert!(placed_by_place.evolution(&placed(None)).is_err(), "a placement cannot be added");
        assert!(placed(None).evolution(&placed_by_place).is_err(), "a placement cannot be dropped");
    }

    #[test]
    fn only_the_leading_primary_column_can_partition_a_table() {
        let mut def = placed(None);
        def.primary_key = vec!["_place".into(), "sequence".into()];
        def.columns = def.primary_key.iter().map(|name| ColumnDef {
            name: name.clone(), ty: ColumnType::Int64, nullable: false, backfill: None,
        }).collect();
        def.partition_by = Some("sequence".into());
        assert!(def.validate().is_err());
        def.partition_by = Some("_place".into());
        def.validate().unwrap();
        assert_eq!(serde_json::from_str::<TableDef>(&serde_json::to_string(&def).unwrap()).unwrap(), def);
    }

    #[test]
    fn an_ordered_index_names_declared_columns_only() {
        let mut def = backfilled(None);
        let by = |columns: &[&str]| vec![IndexDef { name: "by_commit".to_owned(), kind: IndexKind::Ordered { columns: columns.iter().map(|column| (*column).to_owned()).collect() } }];
        def.indexes = by(&["count"]);
        assert!(def.validate().is_ok());
        def.indexes = by(&["_written", "count"]);
        assert!(def.validate().is_err());
        assert_eq!(def.readable_type("_written"), None);
    }

    #[test]
    fn a_later_define_omitting_a_backfill_keeps_it() {
        let current = backfilled(Some(Value::Int64(0)));
        assert_eq!(backfilled(None).evolution(&current).unwrap(), current);
    }

    #[test]
    fn an_added_required_column_needs_a_backfill() {
        let current = TableDef {
            table: TableName::new("app", "records").unwrap(), columns: Vec::new(), indexes: Vec::new(),
            valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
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
            key: crate::model::PrimaryKey { prefix: b"place".to_vec(), suffix: b"id".to_vec() },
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
            key: crate::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"k".to_vec() }, units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires, columns: BTreeMap::new(),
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
        let grouped = |partition_by: Option<String>, bound: Option<TotalBound>| {
            let mut def = bounded(&["count"], bound);
            def.partition_by = partition_by;
            if let IndexKind::Total { keeps_erased, .. } = &mut def.indexes[0].kind { *keeps_erased = true; }
            def
        };
        assert!(grouped(None, None).validate().is_ok(), "a Home table");
        assert!(grouped(Some("_id".to_owned()), None).validate().is_ok(), "a placed table");
        assert!(grouped(Some("_id".to_owned()), bound("count", 100, &[])).validate().is_err(), "a bounded grouped kept total");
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

