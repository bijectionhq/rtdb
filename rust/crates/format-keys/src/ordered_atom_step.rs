//! SQL ordered atoms, their comparison families and their projections onto the shared key codec.

#![allow(unexpected_cfgs)]

use super::{family::Family, step};
use rtdb_storage_encoding::index_key::{OrderedField, Scalar as KeyScalar, WideField};
use {rtdb_storage_encoding::ordered_hex::fixed as hex, rtdb_value::record_field::fixed};
#[cfg(verus_keep_ghost)]
use {rtdb_scalar::decimal_order::ten_to, vstd::{prelude::*, utf8::encode_utf8}};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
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

/// A primary key component keeps its value and must belong to a comparison family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if atom is Null || atom is Unordered { None } else { Some(atom) },
))]
pub(super) fn primary_component(atom: AtomRef<'_>) -> Option<AtomRef<'_>> {
    atom.family()?;
    Some(atom)
}

/// The entity identifier spells every byte of the composite key with two lowercase digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> bytes@.len() == 0,
    out matches Some(text) ==> encode_utf8(text@) == hex::hex(bytes@) && text@.len() == 2 * bytes@.len(),
))]
pub(super) fn primary_text(bytes: &[u8], buffer: String) -> Option<String> {
    if bytes.is_empty() { return None; }
    let mut text = buffer;
    text.clear();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(text@ =~= Seq::<char>::empty());
        assert(encode_utf8(text@) =~= Seq::<u8>::empty());
        assert(Seq::<u8>::empty() + hex::hex(bytes@) =~= hex::hex(bytes@));
    }
    hex::append(&mut text, bytes);
    Some(text)
}

/// A shared field has its usual meaning except that SQL integers use the wide tag and UUIDs have exactly sixteen bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|value: f64| #[trigger] call_requires(float_word, (value,)),
    ensures match field {
        OrderedField::Null => out == Some(Scalar::Null),
        OrderedField::Bool(flag) => out == Some(Scalar::Bool(flag)),
        OrderedField::Int64(_) => out is None,
        OrderedField::Float64(value) =>
            out matches Some(Scalar::FloatOrder(word)) && call_ensures(float_word, (value,), word),
        OrderedField::Utf8(text) => out == Some(Scalar::Text(text)),
        OrderedField::Binary(bytes) => out == Some(Scalar::Binary(bytes)),
        OrderedField::Timestamp(micros) => out == Some(Scalar::InstantMicros(micros)),
        OrderedField::Id(bytes) => match out {
            Some(Scalar::Uuid(id)) => id@ == bytes@,
            None => bytes@.len() != 16,
            _ => false,
        },
    },
))]
pub(super) fn read_shared(field: OrderedField, float_word: impl FnOnce(f64) -> u64) -> Option<Atom> {
    Some(match field {
        OrderedField::Null => Scalar::Null,
        OrderedField::Bool(value) => Scalar::Bool(value),
        OrderedField::Float64(value) => Scalar::FloatOrder(float_word(value)),
        OrderedField::Utf8(text) => Scalar::Text(text),
        OrderedField::Binary(bytes) => Scalar::Binary(bytes),
        OrderedField::Timestamp(micros) => Scalar::InstantMicros(micros),
        OrderedField::Id(bytes) => Scalar::Uuid(fixed(bytes.as_slice())?),
        OrderedField::Int64(_) => return None,
    })
}

/// The wide tags are disjoint from the shared tags. Only the decimal scale changes representation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match field {
    WideField::Int128(number) => out == Scalar::Integer(number),
    WideField::Decimal(p, byte, value) =>
        out matches Scalar::Decimal128(precision, scale, coefficient)
            && p == precision && byte == step::biased(scale) && value == coefficient,
    WideField::Day(day) => out == Scalar::Day(day),
    WideField::Unordered => out == Scalar::Unordered,
}))]
pub(super) fn read_wide(field: WideField) -> Atom {
    match field {
        WideField::Int128(value) => Scalar::Integer(value),
        WideField::Decimal(precision, scale, value) => Scalar::Decimal128(precision, step::decode_scale(scale), value),
        WideField::Day(day) => Scalar::Day(day),
        WideField::Unordered => Scalar::Unordered,
    }
}

/// The scale in a SQL index is signed even though its order byte is unsigned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> -128 <= scale <= 127,
    out matches Some(value) ==> value == scale,
))]
pub(super) fn sql_scale(scale: i32) -> Option<i8> {
    if scale < i8::MIN as i32 || scale > i8::MAX as i32 { None } else { Some(scale as i8) }
}

/// Only decimal128 values with exact parameters and a coefficient inside the declared precision are indexable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> width == 128 && 1 <= precision <= 38 && -128 <= scale <= 127
        && -ten_to(precision as nat) < coefficient < ten_to(precision as nat),
    out matches Some(value) ==> value == Scalar::Decimal128(precision as u8, scale as i8, coefficient),
))]
pub(super) fn decimal<'a>(width: u16, precision: i32, scale: i32, coefficient: i128) -> Option<AtomRef<'a>> {
    if width != 128 || precision < 0 || precision > u8::MAX as i32 { return None; }
    let scale = match sql_scale(scale) { Some(value) => value, None => return None };
    let precision = precision as u8;
    if !step::fits_precision(precision, coefficient) { return None; }
    Some(Scalar::Decimal128(precision, scale, coefficient))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Scalar<String, Vec<u8>> {
    /// Borrowing a decoded field preserves its SQL family and its payload.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        Scalar::Bool(value) => out == Scalar::Bool(value),
        Scalar::Integer(value) => out == Scalar::Integer(value),
        Scalar::Text(value) => out matches Scalar::Text(text) && text@ == value@,
        Scalar::Binary(value) => out matches Scalar::Binary(bytes) && bytes@ == value@,
        Scalar::Uuid(value) => out == Scalar::Uuid(value),
        Scalar::Day(value) => out == Scalar::Day(value),
        Scalar::InstantMicros(value) => out == Scalar::InstantMicros(value),
        Scalar::FloatOrder(value) => out == Scalar::FloatOrder(value),
        Scalar::Decimal128(p, s, value) => out == Scalar::Decimal128(p, s, value),
        Scalar::Unordered => out == Scalar::Unordered,
        Scalar::Null => out == Scalar::Null,
    }))]
    pub fn borrowed(&self) -> AtomRef<'_> {
        match self {
            Self::Bool(value) => Scalar::Bool(*value),
            Self::Integer(value) => Scalar::Integer(*value),
            Self::Text(value) => Scalar::Text(value.as_str()),
            Self::Binary(value) => Scalar::Binary(value.as_slice()),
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
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Scalar<&'a str, &'a [u8]> {
    /// Owning the key preserves the payload used for comparison, including the signed decimal scale.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        Scalar::Bool(value) => out == Scalar::Bool(value),
        Scalar::Integer(value) => out == Scalar::Integer(value),
        Scalar::Text(value) => out matches Scalar::Text(text) && text@ == value@,
        Scalar::Binary(value) => out matches Scalar::Binary(bytes) && bytes@ == value@,
        Scalar::Uuid(value) => out == Scalar::Uuid(value),
        Scalar::Day(value) => out == Scalar::Day(value),
        Scalar::InstantMicros(value) => out == Scalar::InstantMicros(value),
        Scalar::FloatOrder(value) => out == Scalar::FloatOrder(value),
        Scalar::Decimal128(p, s, value) => out == Scalar::Decimal128(p, s, value),
        Scalar::Unordered => out == Scalar::Unordered,
        Scalar::Null => out == Scalar::Null,
    }))]
    pub fn owned(self) -> Atom {
        match self {
            Self::Bool(value) => Scalar::Bool(value),
            Self::Integer(value) => Scalar::Integer(value),
            Self::Text(value) => {
                let mut text = String::new();
                text.push_str(value);
                #[cfg(verus_keep_ghost)]
                proof! { assert(text@ =~= value@); }
                Scalar::Text(text)
            }
            Self::Binary(value) => {
                let mut bytes = Vec::new();
                bytes.extend_from_slice(value);
                #[cfg(verus_keep_ghost)]
                proof! { assert(bytes@ =~= value@); }
                Scalar::Binary(bytes)
            }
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

    /// The value as the shared key encoder writes it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        Scalar::Bool(value) => out == KeyScalar::Bool(value),
        Scalar::Integer(value) => out == KeyScalar::Int128(value),
        Scalar::Text(value) => out matches KeyScalar::Utf8(bytes) && bytes@ == encode_utf8(value@),
        Scalar::Binary(value) => out == KeyScalar::Binary(value),
        Scalar::Uuid(value) => out matches KeyScalar::Id(bytes) && bytes@ == value@,
        Scalar::Day(value) => out == KeyScalar::Day(value),
        Scalar::InstantMicros(value) => out == KeyScalar::Timestamp(value),
        Scalar::FloatOrder(value) => out == KeyScalar::Float64(value),
        Scalar::Decimal128(p, s, value) => out == KeyScalar::Decimal(p, step::biased(s), value),
        Scalar::Unordered => out == KeyScalar::Unordered,
        Scalar::Null => out == KeyScalar::Null,
    }))]
    pub fn scalar(&self) -> KeyScalar<'_> {
        match *self {
            Self::Bool(value) => KeyScalar::Bool(value),
            Self::Integer(value) => KeyScalar::Int128(value),
            Self::Text(value) => KeyScalar::Utf8(value.as_bytes()),
            Self::Binary(value) => KeyScalar::Binary(value),
            Self::Uuid(ref value) => KeyScalar::Id(value.as_slice()),
            Self::Day(value) => KeyScalar::Day(value),
            Self::InstantMicros(value) => KeyScalar::Timestamp(value),
            Self::FloatOrder(value) => KeyScalar::Float64(value),
            Self::Decimal128(precision, scale, value) => KeyScalar::Decimal(precision, step::encode_scale(scale), value),
            Self::Unordered => KeyScalar::Unordered,
            Self::Null => KeyScalar::Null,
        }
    }

    /// Whether the key range of a comparison with this value answers it (`verification/verus/sql_key_order`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match self {
        Scalar::FloatOrder(word) => word != u64::MAX && word != 0x8000_0000_0000_0000u64 && word != 0x7fff_ffff_ffff_ffffu64,
        _ => true,
    }))]
    pub fn is_bound(self) -> bool {
        step::range_bound(match self {
            Self::FloatOrder(word) => Some(word),
            Self::Bool(_) | Self::Integer(_) | Self::Text(_) | Self::Binary(_) | Self::Uuid(_)
            | Self::Day(_) | Self::InstantMicros(_) | Self::Decimal128(..) | Self::Unordered | Self::Null => None,
        })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Text, Binary> Scalar<Text, Binary> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match *self {
        Scalar::Null | Scalar::Unordered => None,
        Scalar::Bool(_) => Some(Family::Bool),
        Scalar::Integer(_) => Some(Family::Integer),
        Scalar::Text(_) => Some(Family::Text),
        Scalar::Binary(_) => Some(Family::Binary),
        Scalar::Uuid(_) => Some(Family::Uuid),
        Scalar::Day(_) => Some(Family::Day),
        Scalar::InstantMicros(_) => Some(Family::InstantMicros),
        Scalar::FloatOrder(_) => Some(Family::Float),
        Scalar::Decimal128(p, s, _) => Some(Family::Decimal128(p, s)),
    }))]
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn decimal_admission_requires_exact_signed_parameters_and_magnitude() {
        for scale in [i8::MIN, 0, i8::MAX] {
            let atom = decimal(128, 2, i32::from(scale), -99).unwrap();
            assert_eq!(atom.family(), Some(Family::Decimal128(2, scale)));
            assert!(matches!(atom.scalar(), KeyScalar::Decimal(2, byte, -99) if step::decode_scale(byte) == scale));
        }
        for scale in [i32::MIN, -129, 128, i32::MAX] {
            assert_eq!(decimal(128, 2, scale, 9), None);
        }
        for p in [-1, 0, 39, 258] {
            assert_eq!(decimal(128, p, 0, 9), None);
        }
        assert_eq!(decimal(256, 2, 0, 9), None);
        assert_eq!(decimal(128, 2, 0, -100), None);
        assert_eq!(decimal(128, 2, 0, 100), None);
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Measure {
    Integer(i128),
    Float(u64),
    Decimal(i8, i128),
    Day(i64),
    Instant(i64),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Plain<'a> {
    Null,
    Bool(bool),
    Text(&'a str),
    Binary(&'a [u8]),
    Uuid([u8; 16]),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Ordered<'a> {
    Plain(Plain<'a>),
    Measure(Measure),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match value {
    Scalar::Unordered => out is None,
    Scalar::Null => out == Some(Ordered::Plain(Plain::Null)),
    Scalar::Bool(b) => out == Some(Ordered::Plain(Plain::Bool(b))),
    Scalar::Text(s) => out == Some(Ordered::Plain(Plain::Text(s))),
    Scalar::Binary(b) => out == Some(Ordered::Plain(Plain::Binary(b))),
    Scalar::Uuid(u) => out == Some(Ordered::Plain(Plain::Uuid(u))),
    Scalar::Integer(n) => out == Some(Ordered::Measure(Measure::Integer(n))),
    Scalar::FloatOrder(n) => out == Some(Ordered::Measure(Measure::Float(n))),
    Scalar::Decimal128(_, s, n) => out == Some(Ordered::Measure(Measure::Decimal(s, n))),
    Scalar::Day(d) => out == Some(Ordered::Measure(Measure::Day(d))),
    Scalar::InstantMicros(t) => out == Some(Ordered::Measure(Measure::Instant(t))),
}))]
pub(super) fn ordered(value: AtomRef<'_>) -> Option<Ordered<'_>> {
    Some(match value {
        Scalar::Unordered => return None,
        Scalar::Null => Ordered::Plain(Plain::Null),
        Scalar::Bool(b) => Ordered::Plain(Plain::Bool(b)),
        Scalar::Text(s) => Ordered::Plain(Plain::Text(s)),
        Scalar::Binary(b) => Ordered::Plain(Plain::Binary(b)),
        Scalar::Uuid(u) => Ordered::Plain(Plain::Uuid(u)),
        Scalar::Integer(n) => Ordered::Measure(Measure::Integer(n)),
        Scalar::FloatOrder(n) => Ordered::Measure(Measure::Float(n)),
        Scalar::Decimal128(_, s, n) => Ordered::Measure(Measure::Decimal(s, n)),
        Scalar::Day(d) => Ordered::Measure(Measure::Day(d)),
        Scalar::InstantMicros(t) => Ordered::Measure(Measure::Instant(t)),
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if instant { Some(Scalar::InstantMicros(value)) } else { None },
))]
pub(super) fn instant_atom<'a>(value: i64, instant: bool) -> Option<AtomRef<'a>> {
    if instant { Some(Scalar::InstantMicros(value)) } else { None }
}
