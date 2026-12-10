//! Unified ordered-index scalar family and order-preserving byte [`KeyCodec`] (Pass K K-06r).

use std::borrow::Cow;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, RunArray, StringArray, TimestampMicrosecondArray, UInt8Array, UInt16Array,
    UInt32Array, UInt64Array, UnionArray,
    types::{Int16Type, Int32Type, Int64Type},
};
use arrow_schema::{DataType, Field, TimeUnit as ArrowTimeUnit, UnionMode};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    logical::{LogicalType, ScalarType, TimeUnit},
    order::{DecimalCoeff, OrderKey, OwnedOrderKey, TotalF64},
    timestamp::Timestamp,
    value::Value,
};
use sha2::{Digest, Sha256};

/// The catalog kind of a SQL ordered declaration.
pub const ORDERED_KIND: crate::derived::KindId = crate::derived::KindId::literal("ordered-index");

fn format_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::ORDERED_INDEX_KEY, error.to_string())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scalar<Text, Binary> {
    Bool(bool),
    Integer(i128),
    Text(Text),
    Binary(Binary),
    Uuid([u8; 16]),
    Day(i64),
    InstantMicros(i64),
    FloatOrder(u64),
    Decimal128(u8, i8, i128),
    Unordered,
    Null,
}

pub type Atom = Scalar<String, Vec<u8>>;
pub type AtomRef<'a> = Scalar<&'a str, &'a [u8]>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Family {
    Bool,
    Integer,
    Text,
    Binary,
    Uuid,
    Day,
    InstantMicros,
    Float,
    Decimal128(u8, i8),
}

impl Atom {
    pub fn of(value: &Value) -> Option<Self> {
        AtomRef::of(value).map(AtomRef::owned)
    }

    pub fn borrowed(&self) -> AtomRef<'_> {
        match self {
            Self::Bool(value) => Scalar::Bool(*value),
            Self::Integer(value) => Scalar::Integer(*value),
            Self::Text(value) => Scalar::Text(value),
            Self::Binary(value) => Scalar::Binary(value),
            Self::Uuid(value) => Scalar::Uuid(*value),
            Self::Day(value) => Scalar::Day(*value),
            Self::InstantMicros(value) => Scalar::InstantMicros(*value),
            Self::FloatOrder(value) => Scalar::FloatOrder(*value),
            Self::Decimal128(precision, scale, value) => {
                Scalar::Decimal128(*precision, *scale, *value)
            }
            Self::Unordered => Scalar::Unordered,
            Self::Null => Scalar::Null,
        }
    }

    pub fn to_order_key(&self) -> OwnedOrderKey {
        match self {
            Self::Null | Self::Unordered => OrderKey::Null,
            Self::Bool(v) => OrderKey::Bool(*v),
            Self::Integer(v) => OrderKey::Int(*v),
            Self::FloatOrder(bits) => OrderKey::Float(TotalF64::new(float_from_order(*bits))),
            Self::Decimal128(_, scale, coeff) => OrderKey::Decimal {
                unscaled: DecimalCoeff::I128(*coeff),
                scale: i32::from(*scale),
            },
            Self::Text(s) => OrderKey::Text(Cow::Owned(s.clone())),
            Self::Binary(b) => OrderKey::Binary(Cow::Owned(b.clone())),
            Self::Uuid(u) => OrderKey::Uuid(*u),
            Self::Day(d) => OrderKey::Day(*d),
            Self::InstantMicros(t) => OrderKey::Instant(Timestamp(*t).into()),
        }
    }
}

impl<'a> AtomRef<'a> {
    pub fn of(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::Null | Value::Undefined => Self::Null,
            Value::Bool(value) => Self::Bool(*value),
            Value::I8(value) => Self::Integer((*value).into()),
            Value::I16(value) => Self::Integer((*value).into()),
            Value::I32(value) => Self::Integer((*value).into()),
            Value::I64(value) => Self::Integer((*value).into()),
            Value::U8(value) => Self::Integer(i128::from(*value)),
            Value::U16(value) => Self::Integer(i128::from(*value)),
            Value::U32(value) => Self::Integer(i128::from(*value)),
            Value::U64(value) => Self::Integer(i128::from(*value)),
            Value::F32(value) if *value != 0.0 && !value.is_nan() => {
                Self::FloatOrder(float_order(f64::from(*value)))
            }
            Value::F64(value) if *value != 0.0 && !value.is_nan() => {
                Self::FloatOrder(float_order(*value))
            }
            Value::Utf8(value) => Self::Text(value),
            Value::Binary(value) => Self::Binary(value),
            Value::Uuid(value) => Self::Uuid(*value),
            Value::Decimal(value) if value.bit_width == 128 => {
                let precision = value.precision.try_into().ok()?;
                let scale = value.scale.try_into().ok()?;
                let coefficient =
                    i128::from_be_bytes(value.unscaled.as_slice().try_into().ok()?);
                if !decimal_coefficient_fits(precision, coefficient) {
                    return None;
                }
                Self::Decimal128(precision, scale, coefficient)
            }
            Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
                Self::Day(value.date_days()?)
            }
            Value::Timestamp {
                value,
                unit: TimeUnit::Microsecond,
                timezone: Some(_),
            } => Self::InstantMicros(*value),
            _ => return None,
        })
    }

    pub fn is_bound(self) -> bool {
        !matches!(self, Self::FloatOrder(bits)
            if bits == FLOAT_NAN_ORDER || bits == float_order(0.0) || bits == float_order(-0.0))
    }

    pub fn owned(self) -> Atom {
        match self {
            Self::Bool(value) => Scalar::Bool(value),
            Self::Integer(value) => Scalar::Integer(value),
            Self::Text(value) => Scalar::Text(value.to_owned()),
            Self::Binary(value) => Scalar::Binary(value.to_vec()),
            Self::Uuid(value) => Scalar::Uuid(value),
            Self::Day(value) => Scalar::Day(value),
            Self::InstantMicros(value) => Scalar::InstantMicros(value),
            Self::FloatOrder(value) => Scalar::FloatOrder(value),
            Self::Decimal128(precision, scale, value) => {
                Scalar::Decimal128(precision, scale, value)
            }
            Self::Unordered => Scalar::Unordered,
            Self::Null => Scalar::Null,
        }
    }

    pub fn from_arrow(field: &Field, array: &'a dyn Array, row: usize) -> Result<Self> {
        if field.data_type() != array.data_type() || row >= array.len() {
            return Err(format_error(
                "Indexed column disagrees with its Arrow layout",
            ));
        }
        if let DataType::Union(fields, UnionMode::Dense) = field.data_type() {
            let union = arrow::<UnionArray>(array)?;
            let id = union.type_id(row);
            let child = fields
                .iter()
                .find_map(|(tag, field)| (tag == id).then_some(field))
                .ok_or_else(|| format_error("Indexed union has an unknown leg"))?;
            return Self::from_arrow(child, union.child(id).as_ref(), union.value_offset(row));
        }
        if let DataType::RunEndEncoded(ends, values) = field.data_type() {
            macro_rules! run_value {
                ($ty:ty) => {{
                    let runs = arrow::<RunArray<$ty>>(array)?;
                    Self::from_arrow(values, runs.values().as_ref(), runs.get_physical_index(row))
                }};
            }
            return match ends.data_type() {
                DataType::Int16 => run_value!(Int16Type),
                DataType::Int32 => run_value!(Int32Type),
                DataType::Int64 => run_value!(Int64Type),
                _ => Err(format_error("Indexed column has an invalid run-end width")),
            };
        }
        if array.is_null(row) || field.data_type() == &DataType::Null {
            return Ok(Self::Null);
        }
        macro_rules! value {
            ($ty:ty) => {
                arrow::<$ty>(array)?.value(row)
            };
        }
        if let Some(extension) = field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY) {
            return Ok(match rtdb_columnar::ExtensionType::from_name(extension) {
                Some(rtdb_columnar::ExtensionType::Uuid) => Self::Uuid(
                    value!(FixedSizeBinaryArray)
                        .try_into()
                        .map_err(format_error)?,
                ),
                _ => Self::Unordered,
            });
        }
        Ok(match field.data_type() {
            DataType::Boolean => Self::Bool(value!(BooleanArray)),
            DataType::Int8 => Self::Integer(value!(Int8Array).into()),
            DataType::Int16 => Self::Integer(value!(Int16Array).into()),
            DataType::Int32 => Self::Integer(value!(Int32Array).into()),
            DataType::Int64 => Self::Integer(value!(Int64Array).into()),
            DataType::Decimal128(precision, scale) => {
                let coefficient = value!(Decimal128Array);
                if !decimal_coefficient_fits(*precision, coefficient) {
                    return Err(format_error(
                        "Decimal128 coefficient exceeds its path declaration",
                    ));
                }
                Self::Decimal128(*precision, *scale, coefficient)
            }
            DataType::UInt8 => Self::Integer(i128::from(value!(UInt8Array))),
            DataType::UInt16 => Self::Integer(i128::from(value!(UInt16Array))),
            DataType::UInt32 => Self::Integer(i128::from(value!(UInt32Array))),
            DataType::UInt64 => Self::Integer(i128::from(value!(UInt64Array))),
            DataType::Float32 => Self::FloatOrder(float_order(f64::from(value!(Float32Array)))),
            DataType::Float64 => Self::FloatOrder(float_order(value!(Float64Array))),
            DataType::Utf8 => Self::Text(value!(StringArray)),
            DataType::Binary => Self::Binary(value!(BinaryArray)),
            DataType::Date32 => Self::Day(value!(Date32Array).into()),
            DataType::Date64 => {
                Self::Day(value!(Date64Array).div_euclid(rtdb_value::calendar::MILLIS_PER_DAY))
            }
            DataType::Timestamp(ArrowTimeUnit::Microsecond, Some(_)) => {
                Self::InstantMicros(value!(TimestampMicrosecondArray))
            }
            _ => Self::Unordered,
        })
    }
}

pub fn decimal_coefficient_fits(precision: u8, coefficient: i128) -> bool {
    (1..=38).contains(&precision) && coefficient.unsigned_abs() < 10_u128.pow(u32::from(precision))
}

pub const FLOAT_NAN_ORDER: u64 = u64::MAX;

pub fn float_order(value: f64) -> u64 {
    const SIGN: u64 = 1 << 63;
    if value.is_nan() {
        return FLOAT_NAN_ORDER;
    }
    let bits = value.to_bits();
    if bits & SIGN == 0 { bits ^ SIGN } else { !bits }
}

pub fn float_from_order(ordered: u64) -> f64 {
    const SIGN: u64 = 1 << 63;
    if ordered == FLOAT_NAN_ORDER {
        return f64::NAN;
    }
    let bits = if ordered & SIGN != 0 {
        ordered ^ SIGN
    } else {
        !ordered
    };
    f64::from_bits(bits)
}

pub fn arrow<T: 'static>(array: &dyn Array) -> Result<&T> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| format_error("Unexpected ordered index Arrow array"))
}

impl<Text, Binary> Scalar<Text, Binary> {
    pub fn family(&self) -> Option<Family> {
        Some(match self {
            Self::Null | Self::Unordered => return None,
            Self::Bool(_) => Family::Bool,
            Self::Integer(_) => Family::Integer,
            Self::Text(_) => Family::Text,
            Self::Binary(_) => Family::Binary,
            Self::Uuid(_) => Family::Uuid,
            Self::Day(_) => Family::Day,
            Self::InstantMicros(_) => Family::InstantMicros,
            Self::FloatOrder(_) => Family::Float,
            Self::Decimal128(precision, scale, _) => Family::Decimal128(*precision, *scale),
        })
    }
}

pub fn family(logical: &LogicalType) -> Option<Family> {
    use ScalarType as S;
    let mut family = None;
    for leg in logical.legs() {
        let next = match leg {
            LogicalType::Null => continue,
            LogicalType::Scalar(S::Bool) => Family::Bool,
            LogicalType::Scalar(
                S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64,
            ) => Family::Integer,
            LogicalType::Scalar(S::F32 | S::F64) => Family::Float,
            LogicalType::Scalar(S::Utf8) => Family::Text,
            LogicalType::Scalar(S::Binary) => Family::Binary,
            LogicalType::Scalar(S::Uuid) => Family::Uuid,
            LogicalType::Scalar(S::DateDay | S::DateMilli) => Family::Day,
            LogicalType::Scalar(S::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: Some(_),
            }) => Family::InstantMicros,
            _ => return None,
        };
        if family.is_some_and(|prior| prior != next) {
            return None;
        }
        family = Some(next);
    }
    family
}

/// Unified order-preserving byte codec and specification digest for Format 16 ordered-index `CowTree` keys.
pub struct KeyCodec;

impl KeyCodec {
    const TAG_BOOL: u8 = 1;
    const TAG_INT: u8 = 2;
    const TAG_FLOAT: u8 = 3;
    const TAG_DECIMAL128: u8 = 4;
    const TAG_TEXT: u8 = 5;
    const TAG_BINARY: u8 = 6;
    const TAG_UUID: u8 = 7;
    const TAG_DAY: u8 = 8;
    const TAG_INSTANT: u8 = 9;
    const TAG_UNORDERED: u8 = 10;
    const TAG_NULL: u8 = 11;

    pub fn spec_digest(table: &TableRef, columns: &[String], spec: &[u8]) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rtdb.ordered-index.v16");
        hasher.update(&(table.schema.len() as u32).to_be_bytes());
        hasher.update(table.schema.as_bytes());
        hasher.update(&(table.table.len() as u32).to_be_bytes());
        hasher.update(table.table.as_bytes());
        hasher.update(&(columns.len() as u32).to_be_bytes());
        for col in columns {
            hasher.update(&(col.len() as u32).to_be_bytes());
            hasher.update(col.as_bytes());
        }
        hasher.update(&(spec.len() as u32).to_be_bytes());
        hasher.update(spec);
        hasher.finalize().into()
    }

    pub fn encode_atom(atom: AtomRef<'_>, out: &mut Vec<u8>) {
        match atom {
            Scalar::Bool(v) => {
                out.push(Self::TAG_BOOL);
                out.push(u8::from(v));
            }
            Scalar::Integer(v) => {
                out.push(Self::TAG_INT);
                out.extend_from_slice(&encode_i128(v));
            }
            Scalar::FloatOrder(bits) => {
                out.push(Self::TAG_FLOAT);
                out.extend_from_slice(&bits.to_be_bytes());
            }
            Scalar::Decimal128(precision, scale, coeff) => {
                out.push(Self::TAG_DECIMAL128);
                out.push(precision);
                out.push((scale as u8) ^ 0x80);
                out.extend_from_slice(&encode_i128(coeff));
            }
            Scalar::Text(text) => {
                out.push(Self::TAG_TEXT);
                encode_escaped_bytes(text.as_bytes(), out);
            }
            Scalar::Binary(bytes) => {
                out.push(Self::TAG_BINARY);
                encode_escaped_bytes(bytes, out);
            }
            Scalar::Uuid(uuid) => {
                out.push(Self::TAG_UUID);
                out.extend_from_slice(&uuid);
            }
            Scalar::Day(day) => {
                out.push(Self::TAG_DAY);
                out.extend_from_slice(&encode_i64(day));
            }
            Scalar::InstantMicros(micros) => {
                out.push(Self::TAG_INSTANT);
                out.extend_from_slice(&encode_i64(micros));
            }
            Scalar::Unordered => out.push(Self::TAG_UNORDERED),
            Scalar::Null => out.push(Self::TAG_NULL),
        }
    }

    pub fn decode_atom(input: &mut &[u8]) -> Result<Atom> {
        let (&tag, rest) = input
            .split_first()
            .ok_or_else(|| format_error("Truncated ordered-index key atom"))?;
        *input = rest;
        match tag {
            Self::TAG_BOOL => {
                let (&b, tail) = input
                    .split_first()
                    .ok_or_else(|| format_error("Truncated bool key atom"))?;
                *input = tail;
                match b {
                    0 => Ok(Scalar::Bool(false)),
                    1 => Ok(Scalar::Bool(true)),
                    _ => Err(format_error("Invalid bool key atom")),
                }
            }
            Self::TAG_INT => {
                let bytes = take_array::<16>(input)?;
                Ok(Scalar::Integer(decode_i128(bytes)))
            }
            Self::TAG_FLOAT => {
                let bytes = take_array::<8>(input)?;
                Ok(Scalar::FloatOrder(u64::from_be_bytes(bytes)))
            }
            Self::TAG_DECIMAL128 => {
                let header = take_array::<2>(input)?;
                let coeff = decode_i128(take_array::<16>(input)?);
                Ok(Scalar::Decimal128(header[0], (header[1] ^ 0x80) as i8, coeff))
            }
            Self::TAG_TEXT => {
                let bytes = decode_escaped_bytes(input)?;
                let text = String::from_utf8(bytes)
                    .map_err(|_| format_error("Ordered-index text key is not valid UTF-8"))?;
                Ok(Scalar::Text(text))
            }
            Self::TAG_BINARY => Ok(Scalar::Binary(decode_escaped_bytes(input)?)),
            Self::TAG_UUID => Ok(Scalar::Uuid(take_array::<16>(input)?)),
            Self::TAG_DAY => Ok(Scalar::Day(decode_i64(take_array::<8>(input)?))),
            Self::TAG_INSTANT => Ok(Scalar::InstantMicros(decode_i64(take_array::<8>(input)?))),
            Self::TAG_UNORDERED => Ok(Scalar::Unordered),
            Self::TAG_NULL => Ok(Scalar::Null),
            _ => Err(format_error("Unknown ordered-index key tag")),
        }
    }

    /// Encodes an unresolved event entry key: `(key_atoms..., iid, system_from, valid_from, valid_to)`.
    pub fn encode_entry_key(
        atoms: &[AtomRef<'_>],
        iid: Iid,
        system_from: i64,
        valid_from: i64,
        valid_to: i64,
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(atoms.len() * 12 + 40);
        for &atom in atoms {
            Self::encode_atom(atom, &mut out);
        }
        out.extend_from_slice(&iid.0);
        out.extend_from_slice(&encode_i64(system_from));
        out.extend_from_slice(&encode_i64(valid_from));
        out.extend_from_slice(&encode_i64(valid_to));
        out
    }

    pub fn decode_entry_key(
        key: &[u8],
        column_count: usize,
    ) -> Result<(Vec<Atom>, Iid, i64, i64, i64)> {
        let mut rest = key;
        let mut atoms = Vec::with_capacity(column_count);
        for _ in 0..column_count {
            atoms.push(Self::decode_atom(&mut rest)?);
        }
        let iid = Iid(take_array::<16>(&mut rest)?);
        let system_from = decode_i64(take_array::<8>(&mut rest)?);
        let valid_from = decode_i64(take_array::<8>(&mut rest)?);
        let valid_to = decode_i64(take_array::<8>(&mut rest)?);
        if !rest.is_empty() {
            return Err(format_error("Trailing bytes in ordered-index entry key"));
        }
        Ok((atoms, iid, system_from, valid_from, valid_to))
    }

    pub fn prefix_bound(atoms: &[AtomRef<'_>]) -> Vec<u8> {
        let mut out = Vec::new();
        for &atom in atoms {
            Self::encode_atom(atom, &mut out);
        }
        out
    }

    /// Returns the smallest byte vector strictly greater than every key starting with `prefix`.
    pub fn prefix_successor(prefix: &[u8]) -> Vec<u8> {
        let mut next = prefix.to_vec();
        for idx in (0..next.len()).rev() {
            if next[idx] < u8::MAX {
                next[idx] += 1;
                next.truncate(idx + 1);
                return next;
            }
        }
        vec![u8::MAX; prefix.len() + 1]
    }
}

fn encode_i64(v: i64) -> [u8; 8] {
    ((v as u64) ^ (1u64 << 63)).to_be_bytes()
}

fn decode_i64(bytes: [u8; 8]) -> i64 {
    (u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64
}

fn encode_i128(v: i128) -> [u8; 16] {
    ((v as u128) ^ (1u128 << 127)).to_be_bytes()
}

fn decode_i128(bytes: [u8; 16]) -> i128 {
    (u128::from_be_bytes(bytes) ^ (1u128 << 127)) as i128
}

fn encode_escaped_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    for &b in bytes {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x00);
}

fn decode_escaped_bytes(input: &mut &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut idx = 0;
    while idx < input.len() {
        let b = input[idx];
        if b == 0x00 {
            let Some(&next) = input.get(idx + 1) else {
                return Err(format_error("Truncated escape sequence in ordered-index key"));
            };
            match next {
                0x00 => {
                    *input = &input[idx + 2..];
                    return Ok(out);
                }
                0xFF => {
                    out.push(0x00);
                    idx += 2;
                }
                _ => return Err(format_error("Invalid escape byte in ordered-index key")),
            }
        } else {
            out.push(b);
            idx += 1;
        }
    }
    Err(format_error("Unterminated variable-length ordered-index key"))
}

fn take_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    if input.len() < N {
        return Err(format_error("Truncated fixed-width ordered-index key field"));
    }
    let arr: [u8; N] = input[..N].try_into().unwrap();
    *input = &input[N..];
    Ok(arr)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_codec_preserves_order_and_round_trips_all_families() {
        let samples = vec![
            Scalar::Bool(false),
            Scalar::Bool(true),
            Scalar::Integer(i128::MIN),
            Scalar::Integer(-5),
            Scalar::Integer(0),
            Scalar::Integer(42),
            Scalar::Integer(i128::MAX),
            Scalar::FloatOrder(float_order(-10.5)),
            Scalar::FloatOrder(float_order(2.25)),
            Scalar::Decimal128(38, 17, -100),
            Scalar::Decimal128(38, 17, 100),
            Scalar::Text("a".into()),
            Scalar::Text("a\0b".into()),
            Scalar::Text("ab".into()),
            Scalar::Binary(vec![0, 1]),
            Scalar::Binary(vec![0, 2]),
            Scalar::Uuid([1; 16]),
            Scalar::Day(-1),
            Scalar::Day(10),
            Scalar::InstantMicros(-100),
            Scalar::InstantMicros(100),
            Scalar::Null,
        ];
        let encoded: Vec<Vec<u8>> = samples
            .iter()
            .map(|atom| {
                let mut out = Vec::new();
                KeyCodec::encode_atom(atom.borrowed(), &mut out);
                out
            })
            .collect();
        for pair in encoded.windows(2) {
            assert!(pair[0] < pair[1], "encoded keys must be strictly increasing");
        }
        for (orig, raw) in samples.iter().zip(&encoded) {
            let mut slice = raw.as_slice();
            let decoded = KeyCodec::decode_atom(&mut slice).unwrap();
            assert!(slice.is_empty());
            assert_eq!(&decoded, orig);
        }
    }
}
