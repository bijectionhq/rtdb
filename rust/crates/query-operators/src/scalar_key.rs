use std::{borrow::Cow, convert::Infallible};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringArray,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type},
};
use arrow_schema::{DataType, Field};
use rtdb_columnar::ArrowCell;
use rtdb_value::{logical::{LogicalType, ScalarType}, id::StatsSeed, order::{OrderKey, TotalF64}, uri::UriParts, value::Value};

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

#[derive(Clone, Copy)]
pub enum ScalarColumn<'a> {
    Null,
    Bool(&'a BooleanArray),
    I8(&'a Int8Array),
    I16(&'a Int16Array),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    Text(&'a StringArray),
    Bytes(&'a BinaryArray),
}

impl<'a> ScalarColumn<'a> {
    pub fn bind(array: &'a dyn Array, field: &Field, logical: Option<&LogicalType>) -> Option<Self> {
        if !field.metadata().is_empty() { return None; }
        Self::bind_plain(array, field, logical?)
    }

    pub fn bind_plain(array: &'a dyn Array, field: &Field, logical: &LogicalType) -> Option<Self> {
        if array.data_type() != field.data_type() || !plain_key_metadata(field) {
            return None;
        }
        let logical = match logical { LogicalType::Maybe(inner) => inner, logical => logical };
        let array_type = array.as_any();
        Some(match (array.data_type(), logical) {
            (DataType::Null, LogicalType::Null) if field.is_nullable() => Self::Null,
            (DataType::Boolean, LogicalType::Scalar(ScalarType::Bool)) => Self::Bool(array_type.downcast_ref()?),
            (DataType::Int8, LogicalType::Scalar(ScalarType::I8)) => Self::I8(array_type.downcast_ref()?),
            (DataType::Int16, LogicalType::Scalar(ScalarType::I16)) => Self::I16(array_type.downcast_ref()?),
            (DataType::Int32, LogicalType::Scalar(ScalarType::I32)) => Self::I32(array_type.downcast_ref()?),
            (DataType::Int64, LogicalType::Scalar(ScalarType::I64)) => Self::I64(array_type.downcast_ref()?),
            (DataType::Float32, LogicalType::Scalar(ScalarType::F32)) => Self::F32(array_type.downcast_ref()?),
            (DataType::Float64, LogicalType::Scalar(ScalarType::F64)) => Self::F64(array_type.downcast_ref()?),
            (DataType::Utf8, LogicalType::Scalar(ScalarType::Utf8)) => Self::Text(array_type.downcast_ref()?),
            (DataType::Binary, LogicalType::Scalar(ScalarType::Binary)) => Self::Bytes(array_type.downcast_ref()?),
            _ => return None,
        })
    }

    /// Which reader this is. Trusted reading of `visit`: the NULL column yields only `ScalarKey::Null`, and every other
    /// reader NULL or one key kind of `join_sides::reader_rank`'s rank: `Bool` booleans, the integer readers
    /// `Signed`, the float readers `Float`, `Text` text and `Bytes` binary values.
    pub fn reader(self) -> crate::join_sides::KeyReader {
        use crate::join_sides::KeyReader;
        match self {
            Self::Null => KeyReader::Null,
            Self::Bool(_) => KeyReader::Bool,
            Self::I8(_) => KeyReader::I8,
            Self::I16(_) => KeyReader::I16,
            Self::I32(_) => KeyReader::I32,
            Self::I64(_) => KeyReader::I64,
            Self::F32(_) => KeyReader::F32,
            Self::F64(_) => KeyReader::F64,
            Self::Text(_) => KeyReader::Text,
            Self::Bytes(_) => KeyReader::Bytes,
        }
    }

    pub fn read(self, row: usize) -> ScalarKey<'a> {
        let mut value = ScalarKey::Null;
        let Ok(()) = self.visit(std::iter::once(Some(row)), |key| {
            value = key;
            Ok::<_, Infallible>(())
        });
        value
    }

    pub fn visit<E>(
        self,
        rows: impl IntoIterator<Item = Option<usize>>,
        mut visit: impl FnMut(ScalarKey<'a>) -> Result<(), E>,
    ) -> Result<(), E> {
        fn read_rows<'a, E>(
            array: &impl Array,
            rows: impl IntoIterator<Item = Option<usize>>,
            read: impl Fn(usize) -> ScalarKey<'a>,
            mut visit: impl FnMut(ScalarKey<'a>) -> Result<(), E>,
        ) -> Result<(), E> {
            for row in rows {
                let key = match row {
                    Some(row) if array.is_valid(row) => read(row),
                    _ => ScalarKey::Null,
                };
                visit(key)?;
            }
            Ok(())
        }

        match self {
            Self::Null => rows.into_iter().try_for_each(|_| visit(ScalarKey::Null)),
            Self::Bool(array) => read_rows(array, rows, |row| ScalarKey::Bool(array.value(row)), visit),
            Self::I8(array) => read_rows(array, rows, |row| ScalarKey::Signed(i64::from(array.value(row))), visit),
            Self::I16(array) => read_rows(array, rows, |row| ScalarKey::Signed(i64::from(array.value(row))), visit),
            Self::I32(array) => read_rows(array, rows, |row| ScalarKey::Signed(i64::from(array.value(row))), visit),
            Self::I64(array) => read_rows(array, rows, |row| ScalarKey::Signed(array.value(row)), visit),
            Self::F32(array) => read_rows(array, rows, |row| ScalarKey::Float(f64::from(array.value(row))), visit),
            Self::F64(array) => read_rows(array, rows, |row| ScalarKey::Float(array.value(row)), visit),
            Self::Text(array) => read_rows(array, rows, |row| ScalarKey::Text(array.value(row)), visit),
            Self::Bytes(array) => read_rows(array, rows, |row| ScalarKey::Bytes(array.value(row)), visit),
        }
    }
}

pub fn plain_key_metadata(field: &Field) -> bool {
    field.metadata().is_empty() || (!field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY)
        && rtdb_value::decimal_arrow::decimal_field_parameters(field).is_ok())
}

impl<'a> ScalarKey<'a> {
    pub fn read(cell: Option<(&'a dyn Array, &'a Field, Option<&'a LogicalType>, usize)>) -> Option<Self> {
        let Some((array, field, logical, row)) = cell else {
            return Some(Self::Null);
        };
        ScalarColumn::bind(array, field, logical).map(|column| column.read(row))
    }

    pub fn read_resolved(cell: ArrowCell<'a>, logical: &LogicalType) -> Option<Self> {
        let ArrowCell { array, field, row } = cell;
        let logical = match logical { LogicalType::Maybe(inner) => inner, logical => logical };
        let null = array.is_null(row).then_some(Self::Null);
        Some(match (array.data_type(), logical) {
            (DataType::Null, LogicalType::Null) if field.is_nullable() => Self::Null,
            (DataType::Boolean, LogicalType::Scalar(ScalarType::Bool)) => {
                null.unwrap_or_else(|| Self::Bool(array.as_boolean().value(row)))
            }
            (DataType::Int8, LogicalType::Scalar(ScalarType::I8)) => null.unwrap_or_else(|| {
                Self::Signed(i64::from(array.as_primitive::<Int8Type>().value(row)))
            }),
            (DataType::Int16, LogicalType::Scalar(ScalarType::I16)) => null.unwrap_or_else(|| {
                Self::Signed(i64::from(array.as_primitive::<Int16Type>().value(row)))
            }),
            (DataType::Int32, LogicalType::Scalar(ScalarType::I32)) => null.unwrap_or_else(|| {
                Self::Signed(i64::from(array.as_primitive::<Int32Type>().value(row)))
            }),
            (DataType::Int64, LogicalType::Scalar(ScalarType::I64)) => {
                null.unwrap_or_else(|| Self::Signed(array.as_primitive::<Int64Type>().value(row)))
            }
            (DataType::Float32, LogicalType::Scalar(ScalarType::F32)) => {
                null.unwrap_or_else(|| {
                    Self::Float(f64::from(array.as_primitive::<Float32Type>().value(row)))
                })
            }
            (DataType::Float64, LogicalType::Scalar(ScalarType::F64)) => {
                null.unwrap_or_else(|| Self::Float(array.as_primitive::<Float64Type>().value(row)))
            }
            (DataType::UInt8, LogicalType::Scalar(ScalarType::U8)) =>
                null.unwrap_or_else(|| Self::Signed(i64::from(array.as_primitive::<UInt8Type>().value(row) as i8))),
            (DataType::UInt16, LogicalType::Scalar(ScalarType::U16)) =>
                null.unwrap_or_else(|| Self::Signed(i64::from(array.as_primitive::<UInt16Type>().value(row) as i16))),
            (DataType::UInt32, LogicalType::Scalar(ScalarType::U32)) =>
                null.unwrap_or_else(|| Self::Signed(i64::from(array.as_primitive::<UInt32Type>().value(row) as i32))),
            (DataType::UInt64, LogicalType::Scalar(ScalarType::U64)) =>
                null.unwrap_or_else(|| Self::Signed(array.as_primitive::<UInt64Type>().value(row) as i64)),
            (DataType::Int32, LogicalType::Scalar(scalar @ (ScalarType::Oid | ScalarType::RegClass | ScalarType::RegProc))) => {
                let kind = match scalar {
                    ScalarType::Oid => ReferenceKind::Oid,
                    ScalarType::RegClass => ReferenceKind::Class,
                    _ => ReferenceKind::Procedure,
                };
                null.unwrap_or_else(|| Self::Reference(kind, array.as_primitive::<Int32Type>().value(row)))
            }
            (DataType::Utf8, LogicalType::Scalar(ScalarType::Utf8)) => {
                null.unwrap_or_else(|| Self::Text(array.as_string::<i32>().value(row)))
            }
            (DataType::Utf8, LogicalType::Scalar(ScalarType::Keyword)) =>
                null.unwrap_or_else(|| Self::Keyword(array.as_string::<i32>().value(row))),
            (DataType::Utf8, LogicalType::Scalar(ScalarType::Uri)) => {
                if let Some(null) = null { return Some(null); }
                let value = array.as_string::<i32>().value(row);
                UriParts::parse(value).ok()?;
                Self::Uri(value)
            }
            (DataType::Binary, LogicalType::Scalar(ScalarType::Binary)) => {
                null.unwrap_or_else(|| Self::Bytes(array.as_binary::<i32>().value(row)))
            }
            (DataType::FixedSizeBinary(_), LogicalType::Scalar(ScalarType::FixedSizeBinary(_))) =>
                null.unwrap_or_else(|| Self::FixedBytes(array.as_fixed_size_binary().value(row))),
            (DataType::FixedSizeBinary(16), LogicalType::Scalar(ScalarType::Uuid)) => {
                if let Some(null) = null { return Some(null); }
                Self::Uuid(array.as_fixed_size_binary().value(row).try_into().ok()?)
            }
            _ => return None,
        })
    }

    pub fn from_value(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::Null | Value::Undefined => Self::Null,
            Value::Bool(value) => Self::Bool(*value),
            Value::I8(value) => Self::Signed(i64::from(*value)),
            Value::I16(value) => Self::Signed(i64::from(*value)),
            Value::I32(value) => Self::Signed(i64::from(*value)),
            Value::I64(value) => Self::Signed(*value),
            Value::F32(value) => Self::Float(f64::from(*value)),
            Value::F64(value) => Self::Float(*value),
            Value::Utf8(value) => Self::Text(value),
            Value::Keyword(value) => Self::Keyword(value.as_str()),
            Value::Binary(value) => Self::Bytes(value),
            Value::FixedSizeBinary(value) => Self::FixedBytes(value),
            Value::Uuid(value) => Self::Uuid(value),
            Value::Oid(value) => Self::Reference(ReferenceKind::Oid, *value),
            Value::RegClass(value) => Self::Reference(ReferenceKind::Class, *value),
            Value::RegProc(value) => Self::Reference(ReferenceKind::Procedure, *value),
            Value::Uri(value) if UriParts::parse(value).is_ok() => Self::Uri(value),
            _ => return None,
        })
    }

    /// The two hashes a persisted value bloom written under `seed` holds for this key.
    pub fn bloom_hashes(self, seed: StatsSeed) -> (i32, i32) {
        (self.stored_hash(rtdb_columnar::xxhash32, seed.bloom.0) as i32, self.stored_hash(rtdb_value::murmur3::murmur3_32, seed.bloom.1) as i32)
    }

    /// SQL equality of two present keys: that of `OrderKey::sql_eq`. Two keys of one flat kind need no more than their own
    /// `==` (verified `a_flat_key_decides_alone`).
    pub fn equal(self, other: Self) -> Option<bool> {
        match (self, other) {
            (Self::Null, _)
            | (_, Self::Null)
            | (Self::Bool(_), Self::Bool(_))
            | (Self::Signed(_), Self::Signed(_))
            | (Self::Text(_), Self::Text(_))
            | (Self::Bytes(_), Self::Bytes(_)) => Some(self == other),
            _ => self.order_key().sql_eq(&other.order_key()),
        }
    }

    /// The key as SQL's equality reads it.
    pub(crate) fn order_key(self) -> OrderKey<'a> {
        match self {
            Self::Null => OrderKey::Null,
            Self::Bool(value) => OrderKey::Bool(value),
            Self::Signed(value) => OrderKey::Int(i128::from(value)),
            Self::Float(value) => OrderKey::Float(TotalF64::new(value)),
            Self::Text(value) => OrderKey::Text(Cow::Borrowed(value)),
            Self::Keyword(value) => OrderKey::Keyword(Cow::Borrowed(value)),
            Self::Bytes(value) | Self::FixedBytes(value) => OrderKey::Binary(Cow::Borrowed(value)),
            Self::Uuid(value) => OrderKey::Uuid(*value),
            Self::Reference(ReferenceKind::Oid, value) => OrderKey::Oid(value),
            Self::Reference(ReferenceKind::Class, value) => OrderKey::RegClass(value),
            Self::Reference(ReferenceKind::Procedure, value) => OrderKey::RegProc(value),
            Self::Uri(value) => OrderKey::Uri(Cow::Borrowed(value)),
        }
    }

    /// The hash that stored statistics keep. It reads a float's own bits, so it separates the two zeros and the NaNs that
    /// `=` puts together: a table of keys takes [`crate::keys::KeyHash`], which does not.
    pub fn stored_hash(self, hash: fn(&[u8], u32) -> u32, seed: u32) -> u32 {
        match self {
            Self::Null => 0,
            Self::Bool(value) => {
                if value {
                    17
                } else {
                    19
                }
            }
            Self::Signed(value) => hash(&(value as f64).to_bits().to_be_bytes(), seed),
            Self::Float(value) => hash(&value.to_bits().to_be_bytes(), seed),
            Self::Text(text) | Self::Keyword(text) | Self::Uri(text) => hash(text.as_bytes(), seed),
            Self::Bytes(bytes) | Self::FixedBytes(bytes) => hash(bytes, seed),
            Self::Uuid(bytes) => hash(bytes, seed),
            Self::Reference(_, value) => hash(&f64::from(value).to_bits().to_be_bytes(), seed),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{id::StatsSeed, value::Value};

    use super::ScalarKey;

    #[test]
    fn a_direct_comparison_answers_as_sql_equality_does() {
        let scope = rtdb_budget::allocation::AllocationScope::new(&rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
        let values = [
            Value::Bool(true), Value::I32(1), Value::I64(1), Value::F64(1.0), Value::F64(0.0), Value::F64(-0.0), Value::I64(0),
            Value::F64(f64::NAN), Value::F32(-f32::NAN), Value::Oid(1), Value::RegClass(1), Value::RegProc(1), Value::Oid(2),
            Value::Utf8("k".into()), Value::Keyword(rtdb_value::id::Keyword::from_name("k")), Value::Binary(b"k".to_vec()),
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
