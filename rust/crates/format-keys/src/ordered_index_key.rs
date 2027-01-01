//! The values a SQL index key holds and the families they compare in.

use std::borrow::Cow;

use rtdb_storage_encoding::index_key::{append_scalar, split_ordered_field, split_wide_field};
use {rtdb_storage_encoding::{
    decimal_text::DecimalValue,
    logical::LogicalType,
    order::{DecimalCoeff, OrderKey, OwnedOrderKey, TotalF64},
    value::Value,
}, rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
}};

/// The catalog kind of a SQL ordered declaration.
pub const ORDERED_KIND: rtdb_schema_vocab::index_declaration::KindId = rtdb_schema_vocab::index_declaration::KindId::literal("ordered-index");

fn format_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::ORDERED_INDEX_KEY, error.to_string())
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "ordered_atom_step.rs"]
mod atom;
pub use atom::{Atom, AtomRef, Scalar};
use atom::{Measure, Ordered, Plain};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod declared;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family;
pub use family::Family;
#[allow(clippy::indexing_slicing, reason = "The three fields of a family occupy exactly three bytes.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "ordered_index_key_step.rs"]
mod step;

/// A primary key uses the same prefix-free scalar order as an ordered index.
pub fn primary_key(columns: &[String], cells: &rtdb_storage_encoding::ordered::StructFields<Value>) -> Result<rtdb_storage_encoding::id::EntityId> {
    let mut key = Vec::new();
    for column in columns {
        let atom = cells.get(column).and_then(AtomRef::of).and_then(atom::primary_component)
            .ok_or_else(|| format_error(format!("Primary key column {column} requires a non-null ordered value")))?;
        KeyCodec::encode_atom(atom, &mut key);
    }
    let text = String::with_capacity(rtdb_storage_encoding::ordered_hex::fixed::text_len(&key));
    atom::primary_text(&key, text).map(rtdb_storage_encoding::id::EntityId::String)
        .ok_or_else(|| format_error("A primary key cannot be empty"))
}

impl Atom {
    pub fn of(value: &Value) -> Option<Self> {
        AtomRef::of(value).map(AtomRef::owned)
    }

    /// The value's place in SQL order, or `None` for a value whose key says nothing about its order.
    pub fn to_order_key(&self) -> Option<OwnedOrderKey> {
        Some(match atom::ordered(self.borrowed())? {
            Ordered::Plain(value) => plain_order_key(value),
            Ordered::Measure(value) => measure_order_key(value),
        })
    }
}

fn plain_order_key(value: Plain<'_>) -> OwnedOrderKey {
    match value {
        Plain::Null => OrderKey::Null,
        Plain::Bool(v) => OrderKey::Bool(v),
        Plain::Text(s) => OrderKey::Text(Cow::Owned(s.to_owned())),
        Plain::Binary(b) => OrderKey::Binary(Cow::Owned(b.to_vec())),
        Plain::Uuid(u) => OrderKey::Uuid(u),
    }
}

fn measure_order_key(value: Measure) -> OwnedOrderKey {
    match value {
        Measure::Integer(v) => OrderKey::Int(v),
        Measure::Float(bits) => OrderKey::Float(TotalF64::new(float_from_order(bits))),
        Measure::Decimal(s, n) => OrderKey::Decimal { unscaled: DecimalCoeff::I128(n), scale: i32::from(s) },
        Measure::Day(d) => OrderKey::Day(d),
        Measure::Instant(t) => OrderKey::Instant(Timestamp(t).into()),
    }
}

impl<'a> AtomRef<'a> {
    pub fn of(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::Null | Value::Undefined => Self::Null,
            Value::Bool(value) => Self::Bool(*value),
            Value::Utf8(value) => Self::Text(value),
            Value::Binary(value) => Self::Binary(value),
            _ => return Self::of_measure(value),
        })
    }

    fn of_measure(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::F32(value) => Self::FloatOrder(step::number_atom(f64::from(*value).to_bits())?),
            Value::F64(value) => Self::FloatOrder(step::number_atom(value.to_bits())?),
            Value::Decimal(value) => return Self::of_decimal(value),
            _ => return Self::of_fixed(value),
        })
    }

    fn of_fixed(value: &'a Value) -> Option<Self> {
        match value {
            Value::Uuid(value) => Some(Self::Uuid(*value)),
            Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => value.date_days().map(Self::Day),
            Value::Timestamp { value, unit, timezone, .. } => {
                atom::instant_atom(*value, declared::instant(*unit, timezone.is_some()))
            }
            _ => Self::of_signed(value),
        }
    }

    fn of_decimal(value: &DecimalValue) -> Option<Self> {
        let coefficient = i128::from_be_bytes(value.unscaled.as_slice().try_into().ok()?);
        atom::decimal(value.bit_width, value.precision, value.scale, coefficient)
    }

    fn of_signed(value: &Value) -> Option<Self> {
        Some(match value {
            Value::I8(value) => Self::Integer((*value).into()),
            Value::I16(value) => Self::Integer((*value).into()),
            Value::I32(value) => Self::Integer((*value).into()),
            Value::I64(value) => Self::Integer((*value).into()),
            _ => return Self::of_unsigned(value),
        })
    }

    fn of_unsigned(value: &Value) -> Option<Self> {
        Some(match value {
            // SQL reads unsigned storage at its signed width, so the key holds the value that SQL compares.
            Value::U8(value) => Self::Integer((*value as i8).into()),
            Value::U16(value) => Self::Integer((*value as i16).into()),
            Value::U32(value) => Self::Integer((*value as i32).into()),
            Value::U64(value) => Self::Integer((*value as i64).into()),
            _ => return None,
        })
    }
}

pub use rtdb_value::float_order::{f64_from_key as float_from_order, f64_key as float_order};

pub fn family(logical: &LogicalType) -> Option<Family> {
    let mut family = None;
    for leg in logical.legs() {
        let next = match leg {
            LogicalType::Null => continue,
            LogicalType::Scalar(scalar) => declared::comparison(&scalar)?,
            LogicalType::Nothing | LogicalType::List { .. } | LogicalType::Struct(_) | LogicalType::Maybe(_)
            | LogicalType::Union(_) | LogicalType::RunEndEncoded { .. } => return None,
        };
        family = Some(step::merge_family(family, next)?);
    }
    family
}

/// The key bytes of one SQL value, written by the encoder typed keys use.
pub struct KeyCodec;

impl KeyCodec {
    pub fn encode_atom(atom: AtomRef<'_>, out: &mut Vec<u8>) {
        // Include the tag and any terminator. Let the writer grow for embedded
        // zero escapes without scanning variable-width inputs twice.
        let room = match atom {
            AtomRef::Unordered | AtomRef::Null => 1,
            AtomRef::Bool(_) => 2,
            AtomRef::Day(_) | AtomRef::InstantMicros(_) | AtomRef::FloatOrder(_) => 9,
            AtomRef::Integer(_) => 17,
            AtomRef::Decimal128(..) => 19,
            AtomRef::Text(s) => s.len() + 3,
            AtomRef::Binary(b) => b.len() + 3,
            AtomRef::Uuid(id) => id.len() + 3,
        };
        out.reserve(room);
        append_scalar(atom.scalar(), out);
    }

    pub fn decode_atom(input: &mut &[u8]) -> Result<Atom> {
        let malformed = || format_error("Malformed ordered-index key atom");
        let key = *input;
        let (atom, rest) = if let Some((field, rest)) = split_ordered_field(key) {
            (atom::read_shared(field, float_order).ok_or_else(malformed)?, rest)
        } else {
            let (field, rest) = split_wide_field(key).ok_or_else(malformed)?;
            (atom::read_wide(field), rest)
        };
        *input = rest;
        Ok(atom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primary_keys_require_every_component_and_spell_them_in_declared_order() {
        let cells = [
            ("a".into(), Value::Bool(true)),
            ("b".into(), Value::Bool(false)),
            ("c".into(), Value::Null),
        ].into();
        assert_eq!(primary_key(&["b".into(), "a".into()], &cells).unwrap(),
            rtdb_storage_encoding::id::EntityId::String("02000201".into()));
        assert!(primary_key(&[], &cells).is_err());
        for column in ["c", "missing"] {
            assert!(primary_key(&["a".into(), column.into()], &cells).is_err());
        }
        assert_eq!(atom::primary_component(AtomRef::Unordered), None);
        assert_eq!(atom::primary_text(&[0, 0x0a, 0xff], "stale".into()).as_deref(), Some("000aff"));
    }

    #[test]
    fn composite_primary_keys_use_the_shared_scalar_bytes_and_reserved_text() {
        let binary = vec![0, 1, 0, 255];
        let text = "é".repeat(4096);
        let mut bytes = Vec::new();
        for field in [AtomRef::Integer(-17), AtomRef::Text(&text), AtomRef::Binary(&binary), AtomRef::Uuid([0; 16])] {
            append_scalar(field.scalar(), &mut bytes);
        }
        let cells = [
            ("n".into(), Value::I64(-17)), ("s".into(), Value::Utf8(text)),
            ("b".into(), Value::Binary(binary)), ("u".into(), Value::Uuid([0; 16])),
        ].into();
        let columns = ["n", "s", "b", "u"].map(str::to_owned);
        let mut buffer = String::with_capacity(2 * bytes.len());
        buffer.push_str("old");
        let start = buffer.as_ptr();
        let key = atom::primary_text(&bytes, buffer).unwrap();
        assert_eq!(key.as_ptr(), start);
        assert_eq!(key, rtdb_storage_encoding::ordered_hex::hex_bytes(&bytes));
        assert_eq!(primary_key(&columns, &cells).unwrap(), rtdb_storage_encoding::id::EntityId::String(key));
    }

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
            let view = atom.borrowed();
            let held = view.owned();
            assert_eq!(held.family(), view.family());
            if let Some(family) = view.family() {
                assert_eq!(Family::of_code(family.code()), Some(family));
            }
            assert_eq!(&held, atom);
            assert_eq!(encode(&held), key);
            let mut rest = key.as_slice();
            assert_eq!(&KeyCodec::decode_atom(&mut rest).unwrap(), atom);
            assert!(rest.is_empty());
            for other in atoms.iter().filter(|other| *other != atom) {
                assert!(!encode(other).starts_with(&key), "{atom:?} begins {other:?}");
            }
        }
    }

    #[test]
    fn only_a_complete_sql_atom_consumes_the_prefix_of_a_composite_key() {
        let suffix = encode(&Atom::Integer(42));
        for atom in [
            Atom::Integer(i128::MIN), Atom::Decimal128(38, i8::MIN, i128::MAX),
            Atom::Day(i64::MAX), Atom::Unordered, Atom::Uuid([0; 16]),
            Atom::Bool(false), Atom::Null, Atom::InstantMicros(i64::MIN),
            Atom::Text("x\0é".into()), Atom::Binary(vec![0, 0xff, 0]),
            Atom::FloatOrder(float_order(f64::NEG_INFINITY)),
        ] {
            let mut key = encode(&atom);
            for end in 0..key.len() {
                let mut cut = &key[..end];
                assert!(KeyCodec::decode_atom(&mut cut).is_err());
                assert_eq!(cut, &key[..end]);
            }
            key.extend_from_slice(&suffix);
            let mut input = key.as_slice();
            let restored = KeyCodec::decode_atom(&mut input).unwrap();
            assert_eq!(restored, atom);
            assert_eq!(input, suffix.as_slice());
            let mut rewritten = encode(&restored);
            rewritten.extend_from_slice(input);
            assert_eq!(rewritten, key);
        }
        use rtdb_storage_encoding::index_key::Scalar as KeyScalar;
        for field in [KeyScalar::Id(&[3; 15]), KeyScalar::Id(&[3; 17]), KeyScalar::Int64(-1)] {
            let mut key = Vec::new();
            append_scalar(field, &mut key);
            key.extend_from_slice(&suffix);
            let mut input = key.as_slice();
            assert!(KeyCodec::decode_atom(&mut input).is_err());
            assert_eq!(input, key.as_slice());
        }
    }

    #[test]
    fn a_key_range_answers_sql_and_a_walk_in_key_order_is_in_sql_order() {
        use rtdb_storage_encoding::index_key::{Comparison, compare_scalars, compared_range};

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
    fn declared_families_require_agreement_and_the_same_instant_as_the_key() {
        use rtdb_storage_encoding::logical::{ScalarType as S, TimeUnit};
        use LogicalType::{Null, Scalar};
        assert_eq!(family(&Null), None);
        assert_eq!(family(&LogicalType::from_legs([Null, Scalar(S::U8), Scalar(S::I64)])), Some(Family::Integer));
        assert_eq!(family(&LogicalType::from_legs([Scalar(S::I64), Scalar(S::DateDay)])), None);
        assert_eq!(family(&LogicalType::from_legs([Scalar(S::Utf8), Scalar(S::Uri)])), None);
        for unit in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            for timezone in [None, Some("UTC".to_owned())] {
                let expected = (unit == TimeUnit::Microsecond && timezone.is_some()).then_some(Family::InstantMicros);
                let value = Value::timestamp(-17, unit, timezone.clone()).unwrap();
                let declared = Scalar(S::Timestamp { unit, timezone });
                assert_eq!(family(&declared), expected);
                assert_eq!(Atom::of(&value).and_then(|atom| atom.family()), expected);
            }
        }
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
