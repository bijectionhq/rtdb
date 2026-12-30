#[path = "scalar_key_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scalar_key_step;

use std::{borrow::Cow, convert::Infallible};
use arrow_array::Array;
use arrow_schema::{DataType, Field};
use rtdb_columnar::{ArrowCell, Cells, Raw};
use rtdb_storage_encoding::column_type::ColumnKind;
use rtdb_storage_encoding::id::StatsSeed;
use {rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    order::{OrderKey, TotalF64},
    uri::UriParts,
    value::Value,
}, rtdb_scalar::truth::{NullEquality, absent_equality}};

use super::join_sides::KeyReader;
use flat_key::FlatKey;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flat_key;

/// The catalog that an object id names an object of. Ids of two catalogs are never equal, nor is an id and a number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReferenceKind { Oid, Class, Procedure }

#[derive(Clone, Copy, PartialEq)]
pub enum ScalarKey<'a> {
    Null,
    Bool(bool),
    Signed(i64),
    Float(f64),
    Text(&'a str),
    Keyword(&'a str),
    Bytes(&'a [u8]),
    FixedBytes(&'a [u8]),
    Uuid(&'a [u8; 16]),
    Reference(ReferenceKind, i32),
    Uri(&'a str),
}

/// A column whose cells are keys of one kind as they stand. A column of nulls has no cells to read.
#[derive(Clone, Copy)]
pub struct ScalarColumn<'a> { reader: KeyReader, cells: Option<Cells<'a>> }

impl<'a> ScalarColumn<'a> {
    pub fn bind(array: &'a dyn Array, field: &Field, logical: Option<&LogicalType>) -> Option<Self> {
        if !scalar_key_step::bare(field.metadata().len()) { return None; }
        Self::bind_plain(array, field, logical?)
    }

    pub fn bind_plain(array: &'a dyn Array, field: &Field, logical: &LogicalType) -> Option<Self> {
        if !scalar_key_step::bindable(array.data_type() == field.data_type(), plain_key_metadata(field)) {
            return None;
        }
        let scalar = match logical { LogicalType::Maybe(inner) => inner, logical => logical };
        let LogicalType::Scalar(scalar) = scalar else {
            let empty = scalar_key_step::null_column(array.data_type() == &DataType::Null, scalar == &LogicalType::Null, field.is_nullable());
            return empty.then(Self::nulls);
        };
        let cells = Cells::open(array).ok()??;
        let reader = plain_reader(cells.kind(), scalar)?;
        Some(Self { reader, cells: Some(cells) })
    }

    /// A column of which every row is null.
    pub fn nulls() -> Self { Self { reader: KeyReader::Null, cells: None } }

    /// Which reader this is. Trusted reading of `visit`: the NULL column yields only `ScalarKey::Null`, and every other
    /// reader NULL or one key kind of `join_sides::reader_rank`'s rank: `Bool` booleans, the integer readers
    /// `Signed`, the float readers `Float`, `Text` text and `Bytes` binary values.
    pub fn reader(self) -> KeyReader { self.reader }

    pub fn read(self, row: usize) -> ScalarKey<'a> {
        let mut value = ScalarKey::Null;
        let Ok(()) = self.visit(std::iter::once(Some(row)), |key| {
            value = key;
            Ok::<_, Infallible>(())
        });
        value
    }

    /// Tells `visit` the key of each row in turn. A row that is absent is a null.
    #[allow(clippy::expect_used, reason = "A row outside its column, or a text outside its bytes, must not pass for a null.")]
    pub fn visit<E>(
        self,
        rows: impl IntoIterator<Item = Option<usize>>,
        mut visit: impl FnMut(ScalarKey<'a>) -> Result<(), E>,
    ) -> Result<(), E> {
        let Some(cells) = self.cells else { return rows.into_iter().try_for_each(|_| visit(ScalarKey::Null)); };
        cells.visit(rows, |raw| visit(match raw.expect("a key is read from a row of its column") {
            Some(raw) => ScalarKey::plain(raw).expect("a bound column holds keys"),
            None => ScalarKey::Null,
        }))
    }
}

fn plain_reader(kind: ColumnKind, scalar: &ScalarType) -> Option<KeyReader> {
    Some(match (kind, scalar) {
        (ColumnKind::Boolean, ScalarType::Bool) => KeyReader::Bool,
        (ColumnKind::Utf8, ScalarType::Utf8) => KeyReader::Text,
        (ColumnKind::Binary, ScalarType::Binary) => KeyReader::Bytes,
        _ => return numeric_reader(kind, scalar),
    })
}

fn numeric_reader(kind: ColumnKind, scalar: &ScalarType) -> Option<KeyReader> {
    Some(match (kind, scalar) {
        (ColumnKind::Int8, ScalarType::I8) => KeyReader::I8,
        (ColumnKind::Int16, ScalarType::I16) => KeyReader::I16,
        (ColumnKind::Int32, ScalarType::I32) => KeyReader::I32,
        (ColumnKind::Int64, ScalarType::I64) => KeyReader::I64,
        (ColumnKind::Float32, ScalarType::F32) => KeyReader::F32,
        (ColumnKind::Float64, ScalarType::F64) => KeyReader::F64,
        _ => return None,
    })
}

pub fn plain_key_metadata(field: &Field) -> bool {
    scalar_key_step::bare(field.metadata().len()) || scalar_key_step::plain_metadata(
        field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY),
        rtdb_storage_encoding::decimal_arrow::decimal_field_parameters(field).is_ok(),
    )
}

impl<'a> ScalarKey<'a> {
    pub fn read(cell: Option<(&'a dyn Array, &'a Field, Option<&'a LogicalType>, usize)>) -> Option<Self> {
        let Some((array, field, logical, row)) = cell else {
            return Some(Self::Null);
        };
        ScalarColumn::bind(array, field, logical).map(|column| column.read(row))
    }

    /// The key that a cell shows on its own. `None` where the type of its column has to say more, or where it has no key here.
    fn plain(raw: Raw<'a>) -> Option<Self> {
        Some(match raw {
            Raw::Bool(value) => Self::Bool(value),
            Raw::F32(value) => Self::Float(f64::from(value)),
            Raw::F64(value) => Self::Float(value),
            Raw::Text(value) => Self::Text(value),
            Raw::Bytes(value) => Self::Bytes(value),
            Raw::Fixed(value) => Self::FixedBytes(value),
            raw => Self::Signed(raw.signed()?),
        })
    }

    pub fn read_resolved(cell: ArrowCell<'a>, logical: &LogicalType) -> Option<Self> {
        let logical = match logical { LogicalType::Maybe(inner) => inner, logical => logical };
        let LogicalType::Scalar(scalar) = logical else {
            let empty = scalar_key_step::null_column(cell.array.data_type() == &DataType::Null, logical == &LogicalType::Null, cell.field.is_nullable());
            return empty.then_some(Self::Null);
        };
        let keyed = matches!(scalar, ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
            | ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64 | ScalarType::F32 | ScalarType::F64
            | ScalarType::Oid | ScalarType::RegClass | ScalarType::RegProc | ScalarType::Utf8 | ScalarType::Keyword | ScalarType::Uri
            | ScalarType::Binary | ScalarType::FixedSizeBinary(_) | ScalarType::Uuid);
        if !scalar_key_step::readable(keyed, cell.has_scalar_storage(scalar)) { return None; }
        Self::read_storage(cell, scalar)
    }

    fn read_storage(cell: ArrowCell<'a>, scalar: &ScalarType) -> Option<Self> {
        let cells = Cells::open(cell.array).ok()??;
        let Some(raw) = cells.get(cell.row).ok()? else { return Some(Self::Null); };
        Self::resolved_raw(scalar, raw)
    }

    fn resolved_raw(scalar: &ScalarType, raw: Raw<'a>) -> Option<Self> {
        Some(match (scalar, raw) {
            (ScalarType::Oid, Raw::I32(value)) => Self::Reference(ReferenceKind::Oid, value),
            (ScalarType::RegClass, Raw::I32(value)) => Self::Reference(ReferenceKind::Class, value),
            (ScalarType::RegProc, Raw::I32(value)) => Self::Reference(ReferenceKind::Procedure, value),
            (ScalarType::Keyword, Raw::Text(value)) => Self::Keyword(value),
            (ScalarType::Uri, Raw::Text(value)) => Self::uri(value)?,
            (ScalarType::Uuid, Raw::Fixed(value)) => Self::Uuid(value.try_into().ok()?),
            (_, raw) => Self::plain(raw)?,
        })
    }

    fn uri(value: &'a str) -> Option<Self> {
        UriParts::parse(value).ok()?;
        Some(Self::Uri(value))
    }

    pub fn from_value(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::Null | Value::Undefined => Self::Null,
            Value::Bool(value) => Self::Bool(*value),
            Value::I8(value) => Self::Signed(scalar_key_step::widen_i8(*value)),
            Value::I16(value) => Self::Signed(scalar_key_step::widen_i16(*value)),
            Value::I32(value) => Self::Signed(scalar_key_step::widen_i32(*value)),
            Value::I64(value) => Self::Signed(*value),
            other => return Self::from_non_integer(other),
        })
    }

    fn from_non_integer(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::F32(value) => Self::Float(f64::from(*value)),
            Value::F64(value) => Self::Float(*value),
            other => return Self::from_bytes_or_reference(other),
        })
    }

    fn from_bytes_or_reference(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::Utf8(value) => Self::Text(value),
            Value::Keyword(value) => Self::Keyword(value.as_str()),
            Value::Binary(value) => Self::Bytes(value),
            Value::FixedSizeBinary(value) => Self::FixedBytes(value),
            Value::Uuid(value) => Self::Uuid(value),
            Value::Uri(value) => Self::uri(value)?,
            other => return Self::from_reference(other),
        })
    }

    fn from_reference(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::Oid(value) => Self::Reference(ReferenceKind::Oid, *value),
            Value::RegClass(value) => Self::Reference(ReferenceKind::Class, *value),
            Value::RegProc(value) => Self::Reference(ReferenceKind::Procedure, *value),
            _ => return None,
        })
    }

    /// The two hashes a persisted value bloom written under `seed` holds for this key.
    pub fn bloom_hashes(self, seed: StatsSeed) -> (i32, i32) {
        scalar_key_step::bloom_pair(
            self.stored_hash(rtdb_columnar::xxhash32, seed.bloom.0),
            self.stored_hash(rtdb_scalar::murmur3::murmur3_32, seed.bloom.1),
        )
    }

    /// Equality of two keys, with a null equal to a null: that of `OrderKey::sql_eq` for two present ones. Two keys of one flat
    /// kind need no order over all values ([`FlatKey::equal`], law FLAT-KEY-1).
    pub fn equal(self, other: Self) -> Option<bool> {
        let absent = |key: Self| matches!(key, Self::Null);
        if let Some(decided) = absent_equality(NullEquality::Grouped, absent(self), absent(other)) { return decided; }
        if let (Some(left), Some(right)) = (self.flat(), other.flat())
            && let Some(equal) = left.equal(right) { return Some(equal); }
        self.order_key().sql_eq(&other.order_key())
    }

    fn flat(self) -> Option<FlatKey<'a>> {
        Some(match self {
            Self::Bool(value) => FlatKey::Bool(value),
            Self::Signed(value) => FlatKey::Integer(value),
            Self::Text(value) => FlatKey::Text(value),
            Self::Bytes(value) | Self::FixedBytes(value) => FlatKey::Bytes(value),
            Self::Null | Self::Float(_) | Self::Keyword(_) | Self::Uuid(_) | Self::Reference(..) | Self::Uri(_) => return None,
        })
    }

    /// The key as SQL's equality reads it.
    pub(crate) fn order_key(self) -> OrderKey<'a> {
        match self {
            Self::Null | Self::Bool(_) | Self::Signed(_) | Self::Text(_) | Self::Bytes(_) | Self::FixedBytes(_) => {
                self.flat().map_or(OrderKey::Null, FlatKey::order_key)
            }
            Self::Float(value) => OrderKey::Float(TotalF64::new(value)),
            Self::Keyword(value) => OrderKey::Keyword(Cow::Borrowed(value)),
            Self::Uuid(value) => OrderKey::Uuid(*value),
            Self::Reference(kind, value) => reference_order(kind, value),
            Self::Uri(value) => OrderKey::Uri(Cow::Borrowed(value)),
        }
    }

    /// The hash that stored statistics keep. It reads a float's own bits, so it separates the two zeros and the NaNs that
    /// `=` puts together: a table of keys takes [`super::keys::KeyHash`], which does not.
    pub fn stored_hash(self, hash: fn(&[u8], u32) -> u32, seed: u32) -> u32 {
        match self {
            Self::Null => 0,
            Self::Bool(value) => scalar_key_step::boolean_hash(value),
            Self::Signed(value) => hash(&(value as f64).to_bits().to_be_bytes(), seed),
            Self::Float(value) => hash(&value.to_bits().to_be_bytes(), seed),
            Self::Text(text) | Self::Keyword(text) | Self::Uri(text) => hash(text.as_bytes(), seed),
            Self::Bytes(bytes) | Self::FixedBytes(bytes) => hash(bytes, seed),
            Self::Uuid(bytes) => hash(bytes, seed),
            Self::Reference(_, value) => hash(&f64::from(value).to_bits().to_be_bytes(), seed),
        }
    }
}

fn reference_order(kind: ReferenceKind, value: i32) -> OrderKey<'static> {
    match kind {
        ReferenceKind::Oid => OrderKey::Oid(value),
        ReferenceKind::Class => OrderKey::RegClass(value),
        ReferenceKind::Procedure => OrderKey::RegProc(value),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::id::StatsSeed;
    use rtdb_storage_encoding::value::Value;

    use super::ScalarKey;

    #[test]
    fn a_direct_comparison_answers_as_sql_equality_does() {
        let scope = rtdb_budget::allocation::AllocationScope::new(&rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
        let values = [
            Value::Bool(true), Value::I32(1), Value::I64(1), Value::F64(1.0), Value::F64(0.0), Value::F64(-0.0), Value::I64(0),
            Value::F64(f64::NAN), Value::F32(-f32::NAN), Value::Oid(1), Value::RegClass(1), Value::RegProc(1), Value::Oid(2),
            Value::Utf8("k".into()), Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("k")), Value::Binary(b"k".to_vec()),
            Value::FixedSizeBinary(vec![3; 16]), Value::Uuid([3; 16]), Value::Uri("http://e.test/%ab".into()), Value::Uri("HTTP://e.test/%AB".into()),
        ];
        let mut met = 0;
        for left in &values {
            for right in &values {
                let direct = ScalarKey::from_value(left).unwrap().equal(ScalarKey::from_value(right).unwrap());
                if direct.is_some() {
                    assert_eq!(direct, rtdb_lang::sql_eq(left, right, &scope).unwrap(), "{left:?} = {right:?}");
                    met += usize::from(direct == Some(true));
                }
            }
        }
        assert!(met > values.len(), "distinct spellings meet: {met}");
    }

    #[test]
    fn join_hashes_stay_unseeded_while_bloom_hashes_follow_the_stats_seed() {
        let seed = StatsSeed::from_subkey(&[1; 32]);
        for value in [Value::I64(7), Value::Utf8("x".into()), Value::F64(-0.0), Value::Uuid([3; 16])] {
            let key = ScalarKey::from_value(&value).unwrap();
            let unseeded = key.stored_hash(rtdb_columnar::xxhash32, 0) as i32;
            assert_eq!(unseeded, rtdb_columnar::hash_value(&value, 0).unwrap(), "{value:?}");
            assert_eq!(key.bloom_hashes(seed), (
                rtdb_columnar::hash_value(&value, seed.bloom.0).unwrap(),
                rtdb_columnar::hash_value_murmur3(&value, seed.bloom.1).unwrap(),
            ), "{value:?}");
            assert_ne!(key.bloom_hashes(seed).0, unseeded, "{value:?}");
        }
    }
}
