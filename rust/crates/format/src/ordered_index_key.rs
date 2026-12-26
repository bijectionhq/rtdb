//! The values a SQL index key holds and the families they compare in.

use std::borrow::Cow;

use rtdb_value::{
    error::{Anomaly, Result},
    index_key::{OrderedField, Scalar as KeyScalar, WideField, append_scalar, split_ordered_field, split_wide_field},
    logical::{LogicalType, ScalarType, TimeUnit},
    order::{DecimalCoeff, OrderKey, OwnedOrderKey, TotalF64},
    timestamp::Timestamp,
    value::Value,
};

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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family;
pub use family::Family;
#[allow(clippy::indexing_slicing, reason = "The three fields of a family occupy exactly three bytes.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "ordered_index_key_step.rs"]
mod step;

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

    /// The value's place in SQL order, or `None` for a value whose key says nothing about its order.
    pub fn to_order_key(&self) -> Option<OwnedOrderKey> {
        Some(match self {
            Self::Unordered => return None,
            Self::Null => OrderKey::Null,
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
        })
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
            // SQL reads unsigned storage at its signed width, so the key holds the value that SQL compares.
            Value::U8(value) => Self::Integer((*value as i8).into()),
            Value::U16(value) => Self::Integer((*value as i16).into()),
            Value::U32(value) => Self::Integer((*value as i32).into()),
            Value::U64(value) => Self::Integer((*value as i64).into()),
            Value::F32(value) => Self::FloatOrder(step::number_atom(f64::from(*value).to_bits())?),
            Value::F64(value) => Self::FloatOrder(step::number_atom(value.to_bits())?),
            Value::Utf8(value) => Self::Text(value),
            Value::Binary(value) => Self::Binary(value),
            Value::Uuid(value) => Self::Uuid(*value),
            Value::Decimal(value) if value.bit_width == 128 => {
                let precision = value.precision.try_into().ok()?;
                let scale = value.scale.try_into().ok()?;
                let coefficient =
                    i128::from_be_bytes(value.unscaled.as_slice().try_into().ok()?);
                if !step::fits_precision(precision, coefficient) {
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
                timezone: Some(_), ..
            } => Self::InstantMicros(*value),
            _ => return None,
        })
    }

    /// The value as the shared key encoder writes it.
    pub fn scalar(&self) -> KeyScalar<'_> {
        match *self {
            Self::Bool(value) => KeyScalar::Bool(value),
            Self::Integer(value) => KeyScalar::Int128(value),
            Self::Text(value) => KeyScalar::Utf8(value.as_bytes()),
            Self::Binary(value) => KeyScalar::Binary(value),
            Self::Uuid(ref value) => KeyScalar::Id(value),
            Self::Day(value) => KeyScalar::Day(value),
            Self::InstantMicros(value) => KeyScalar::Timestamp(value),
            Self::FloatOrder(value) => KeyScalar::Float64(value),
            Self::Decimal128(precision, scale, value) => KeyScalar::Decimal(precision, step::encode_scale(scale), value),
            Self::Unordered => KeyScalar::Unordered,
            Self::Null => KeyScalar::Null,
        }
    }

    /// Whether the key range of a comparison with this value answers it (`verification/verus/sql_key_order`).
    pub fn is_bound(self) -> bool {
        step::range_bound(match self {
            Self::FloatOrder(word) => Some(word),
            Self::Bool(_) | Self::Integer(_) | Self::Text(_) | Self::Binary(_) | Self::Uuid(_)
            | Self::Day(_) | Self::InstantMicros(_) | Self::Decimal128(..) | Self::Unordered | Self::Null => None,
        })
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
}

pub use rtdb_value::float_order::{f64_from_key as float_from_order, f64_key as float_order};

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
        if !step::agrees(family, next) {
            return None;
        }
        family = Some(next);
    }
    family
}

/// The key bytes of one SQL value, written by the encoder typed keys use.
pub struct KeyCodec;

impl KeyCodec {
    pub fn encode_atom(atom: AtomRef<'_>, out: &mut Vec<u8>) { append_scalar(atom.scalar(), out); }

    pub fn decode_atom(input: &mut &[u8]) -> Result<Atom> {
        let malformed = || format_error("Malformed ordered-index key atom");
        let key = *input;
        let (atom, rest) = if let Some((field, rest)) = split_ordered_field(key) {
            let atom = match field {
                OrderedField::Null => Scalar::Null,
                OrderedField::Bool(value) => Scalar::Bool(value),
                OrderedField::Float64(value) => Scalar::FloatOrder(float_order(value)),
                OrderedField::Utf8(text) => Scalar::Text(text),
                OrderedField::Binary(bytes) => Scalar::Binary(bytes),
                OrderedField::Timestamp(micros) => Scalar::InstantMicros(micros),
                OrderedField::Id(bytes) => Scalar::Uuid(bytes.try_into().map_err(|_| malformed())?),
                OrderedField::Int64(_) => return Err(malformed()),
            };
            (atom, rest)
        } else {
            let (field, rest) = split_wide_field(key).ok_or_else(malformed)?;
            let atom = match field {
                WideField::Int128(value) => Scalar::Integer(value),
                WideField::Decimal(precision, scale, value) => Scalar::Decimal128(precision, step::decode_scale(scale), value),
                WideField::Day(day) => Scalar::Day(day),
                WideField::Unordered => Scalar::Unordered,
            };
            (atom, rest)
        };
        *input = rest;
        Ok(atom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(atom: &Atom) -> Vec<u8> {
        let mut out = Vec::new();
        KeyCodec::encode_atom(atom.borrowed(), &mut out);
        out
    }

    #[test]
    fn atoms_round_trip_and_order_as_values_inside_their_family() {
        let families: Vec<Vec<Atom>> = vec![
            vec![Scalar::Bool(false), Scalar::Bool(true)],
            [i128::MIN, -(1 << 64), i128::from(i64::MIN) - 1, -5, -1, 0, 42, (1 << 64) - 1, 1 << 64, i128::MAX]
                .map(Scalar::Integer).to_vec(),
            [f64::NEG_INFINITY, -10.5, -0.0, 0.0, 2.25, f64::INFINITY, f64::NAN]
                .map(|value| Scalar::FloatOrder(float_order(value))).to_vec(),
            vec![
                Scalar::Decimal128(38, -1, 7), Scalar::Decimal128(38, 0, i128::MIN), Scalar::Decimal128(38, 17, -100),
                Scalar::Decimal128(38, 17, 100),
            ],
            ["", "\0", "\0\0", "\0\u{1}", "\u{1}", "a", "a\0", "a\0b", "a\u{1}", "ab"]
                .map(|text| Scalar::Text(text.into())).to_vec(),
            [&[][..], &[0], &[0, 0xFF], &[0, 0xFF, 0xFF], &[1], &[0xFF], &[0xFF, 0], &[0xFF, 0xFF]]
                .map(|bytes| Scalar::Binary(bytes.to_vec())).to_vec(),
            vec![Scalar::Uuid([0; 16]), Scalar::Uuid([1; 16]), Scalar::Uuid([0xFF; 16])],
            [i64::MIN, -1, 10, i64::MAX].map(Scalar::Day).to_vec(),
            [i64::MIN, -100, 100, i64::MAX].map(Scalar::InstantMicros).to_vec(),
            vec![Scalar::Unordered],
            vec![Scalar::Null],
        ];
        for family in &families {
            for pair in family.windows(2) { assert!(encode(&pair[0]) < encode(&pair[1]), "{pair:?}"); }
        }
        let atoms = families.into_iter().flatten().collect::<Vec<_>>();
        for atom in &atoms {
            let key = encode(atom);
            let mut rest = key.as_slice();
            assert_eq!(&KeyCodec::decode_atom(&mut rest).unwrap(), atom);
            assert!(rest.is_empty());
            for other in atoms.iter().filter(|other| *other != atom) {
                assert!(!encode(other).starts_with(&key), "{atom:?} begins {other:?}");
            }
        }
    }

    #[test]
    fn a_key_range_answers_sql_and_a_walk_in_key_order_is_in_sql_order() {
        use rtdb_value::index_key::{Comparison, compare_scalars, compared_range};

        let mut atoms: Vec<Atom> = vec![Scalar::Bool(false), Scalar::Bool(true)];
        atoms.extend([i128::from(i64::MIN), -1, 0, 1, i128::from(u64::MAX)].map(Scalar::Integer));
        atoms.extend([-f64::NAN, f64::NEG_INFINITY, -1.5, -f64::from_bits(1), -0.0, 0.0, f64::from_bits(1), 1.5, f64::INFINITY, f64::NAN]
            .map(|value| Scalar::FloatOrder(float_order(value))));
        atoms.extend([-2, 38].into_iter().flat_map(|scale| [-10, -1, 0, 1, 10].map(|value| Scalar::Decimal128(38, scale, value))));
        atoms.extend(["", "\0", "a", "a\0", "é"].map(|text| Scalar::Text(text.into())));
        atoms.extend([&[][..], &[0], &[0xFF], &[0xFF, 0]].map(|bytes| Scalar::Binary(bytes.to_vec())));
        atoms.extend([[0; 16], [0x7F; 16], [0x80; 16]].map(Scalar::Uuid));
        atoms.extend([i64::MIN, -1, 0, 1, i64::MAX].map(Scalar::Day));
        atoms.extend([i64::MIN, -1_000_001, -1_000_000, -1, 0, 1, 999_999, 1_000_000, i64::MAX].map(Scalar::InstantMicros));
        for bound in &atoms {
            let (value, sql) = (bound.borrowed(), bound.to_order_key().unwrap());
            for held in atoms.iter().filter(|held| held.family() == bound.family()) {
                let order = held.to_order_key().unwrap().sql_cmp(&sql).unwrap();
                if compare_scalars(held.borrowed().scalar(), value.scalar()).is_lt() { assert!(order.is_le(), "{held:?} {bound:?}"); }
                if !value.is_bound() { continue; }
                let key = encode(held);
                for (op, answers) in [
                    (Comparison::Eq, order.is_eq()), (Comparison::Lt, order.is_lt()), (Comparison::LtEq, order.is_le()),
                    (Comparison::Gt, order.is_gt()), (Comparison::GtEq, order.is_ge()),
                ] {
                    let (lower, upper) = compared_range(&[], op, value.scalar());
                    assert_eq!(key >= lower && key < upper, answers, "{held:?} {op:?} {bound:?}");
                }
            }
        }
        for unbounded in [0.0, -0.0, f64::NAN, -f64::NAN] {
            assert!(!Atom::FloatOrder(float_order(unbounded)).borrowed().is_bound(), "{unbounded}");
        }
    }

    #[test]
    fn an_unsigned_value_is_keyed_as_sql_compares_it() {
        for mut value in [Value::U8(200), Value::U16(7), Value::U32(u32::MAX), Value::U64(u64::MAX), Value::U64(5)] {
            let keyed = Atom::of(&value);
            rtdb_columnar::admit_execution_value(&mut value).unwrap();
            assert_eq!(keyed, Atom::of(&value), "{value:?}");
        }
        assert_eq!(Atom::of(&Value::U64(u64::MAX)), Some(Atom::Integer(-1)));
    }

    #[test]
    fn a_family_round_trips_through_its_code() {
        for family in [Family::Bool, Family::Integer, Family::Text, Family::Binary, Family::Uuid, Family::Day,
            Family::InstantMicros, Family::Float, Family::Decimal128(38, -2)] {
            assert_eq!(Family::of_code(family.code()), Some(family));
        }
        assert_eq!(Family::of_code([1, 1, 0]), None);
        assert_eq!(Family::of_code([9, 0, 0]), None);
        for scale in i8::MIN..=i8::MAX {
            let family = Family::Decimal128(38, scale);
            assert_eq!(family.code(), [8, 38, scale as u8]);
            assert_eq!(Family::of_code(family.code()), Some(family));
        }
        for tag in 0..8 {
            assert_eq!(Family::of_code([tag, 0, 1]), None);
            assert_eq!(Family::of_code([tag, 1, 0]), None);
        }
    }

    #[test]
    fn decimal_atom_bounds_exclude_both_powers_of_ten() {
        assert!(!step::fits_precision(0, 0));
        assert!(!step::fits_precision(39, 0));
        for precision in 1..=38 {
            let limit = 10_i128.pow(u32::from(precision));
            for value in [-limit + 1, 0, limit - 1] { assert!(step::fits_precision(precision, value)); }
            for value in [i128::MIN, -limit, limit, i128::MAX] { assert!(!step::fits_precision(precision, value)); }
        }
    }

    #[test]
    fn signed_scales_sort_across_zero_and_round_trip_within_their_claim() {
        let mut previous = None;
        for scale in i8::MIN..=i8::MAX {
            let atom = Atom::Decimal128(38, scale, 0);
            let key = encode(&atom);
            let mut input = key.as_slice();
            assert_eq!(KeyCodec::decode_atom(&mut input).unwrap(), atom);
            assert!(input.is_empty());
            if let Some(prior) = previous { assert!(prior < key); }
            previous = Some(key);
            let family = Family::Decimal128(38, scale);
            assert!(step::agrees(None, family));
            assert!(step::agrees(Some(family), family));
            assert!(!step::agrees(Some(family), Family::Decimal128(37, scale)));
            assert!(!step::agrees(Some(family), Family::Decimal128(38, scale.wrapping_add(1))));
        }
    }

    #[test]
    fn sql_float_atoms_reject_both_zeros_and_all_nan_signs() {
        for value in [-0.0, 0.0, f64::NAN, -f64::NAN] {
            assert_eq!(Atom::of(&Value::F64(value)), None);
            assert_eq!(Atom::of(&Value::F32(value as f32)), None);
        }
        for value in [f64::NEG_INFINITY, -f64::from_bits(1), f64::from_bits(1), f64::INFINITY] {
            assert_eq!(Atom::of(&Value::F64(value)), Some(Atom::FloatOrder(float_order(value))));
        }
    }

    #[test]
    fn a_value_without_a_key_has_no_order_key() {
        assert_eq!(Atom::Unordered.to_order_key(), None);
        assert_eq!(Atom::Null.to_order_key(), Some(OrderKey::Null));
        let mut typed_integer = &[3, 0x80, 0, 0, 0, 0, 0, 0, 7][..];
        assert!(KeyCodec::decode_atom(&mut typed_integer).is_err());
    }
}
