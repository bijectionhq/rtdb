//! The ordered byte codec every index key is built from: typed tables' fixed indexes and the one index model
//! (`dev/architecture/index.md`) alike.
//!
//! An index entry's key leads with the ordered form of its row's place, so the entries of one place are one key range
//! and the members of a place family are another.
//! Each indexed value is written as a tag ordering the variants, then a body ordered within the variant and prefix-free,
//! so a composite key splits back into its values and equal values give equal bytes.

use std::borrow::Cow;

/// A key range `[lo, hi)`; an empty `hi` is unbounded.
pub type KeyRange = (Vec<u8>, Vec<u8>);

/// One column value an index reads from a row version, borrowed from whichever row representation holds it.
#[derive(Clone, Debug, PartialEq)]
pub enum FieldValue<'a> {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    /// The unscaled coefficient of a declared fixed-scale measure.
    Decimal(i128),
    Utf8(&'a str),
    Binary(&'a [u8]),
    /// Microseconds since the Unix epoch, UTC.
    Timestamp(i64),
    /// A reference to a row's `_id`.
    Id(&'a [u8]),
    Vector(Cow<'a, [f32]>),
    /// A WGS84 point, longitude then latitude in degrees.
    Point { lon: f64, lat: f64 },
    /// A WGS84 XY geometry as its canonical WKB.
    Geometry(&'a [u8]),
    /// A list or struct: no index keys it.
    Composite,
}

impl FieldValue<'_> {
    pub fn is_null(&self) -> bool { matches!(self, Self::Null) }
}

/// A place's ordered form: zero bytes escaped as `00 FF`, ended by `00 01`.
pub fn ordered_place(place: &[u8]) -> Vec<u8> {
    let mut ordered = Vec::with_capacity(place.len() + 2);
    ordered_bytes(place, &mut ordered);
    ordered
}

/// The place an ordered form names, and what follows it in the key.
pub fn split_ordered_place(key: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let mut place = Vec::new();
    let mut index = 0;
    while index < key.len() {
        match (key[index], key.get(index + 1)) {
            (0, Some(0xFF)) => { place.push(0); index += 2; }
            (0, Some(1)) => return Some((place, &key[index + 2..])),
            (0, _) => return None,
            (byte, _) => { place.push(byte); index += 1; }
        }
    }
    None
}

/// The least key above every key `prefix` begins: empty where none is, which a range reads as unbounded.
pub fn successor(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return end;
        }
    }
    Vec::new()
}

/// The keys every key `prefix` begins lie in.
pub fn prefix_range(prefix: Vec<u8>) -> KeyRange {
    let end = successor(&prefix);
    (prefix, end)
}

/// Variable-length bytes in ordered, prefix-free form: zero bytes escaped as `00 FF`, ended by `00 01`.
pub fn ordered_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    for byte in bytes {
        out.push(*byte);
        if *byte == 0 { out.push(0xFF); }
    }
    out.extend_from_slice(&[0, 1]);
}

/// A signed instant or integer as eight bytes ordered as the numbers are.
pub fn ordered_instant(micros: i64) -> [u8; 8] { ((micros as u64) ^ (1 << 63)).to_be_bytes() }

/// An f64 as eight bytes ordered by the total order.
pub fn ordered_float(float: f64) -> [u8; 8] { crate::float_order::f64_key(float).to_be_bytes() }

/// Appends the ordered form of one indexed value: a tag ordering the variants, then a body ordered within it and
/// prefix-free. `false` for a value no ordered key holds (a vector, a point, a list or a struct).
pub fn ordered_field(value: &FieldValue<'_>, out: &mut Vec<u8>) -> bool {
    append_field(value, out, ordered_float)
}

/// Encodes a scalar in the stable Total ledger or residual index payload format.
/// The format retains the original NaN bits, including group addresses whose source rows are gone.
pub fn retained_field(value: &FieldValue<'_>, out: &mut Vec<u8>) -> bool {
    append_field(value, out, |float| {
        let bits = float.to_bits();
        (if bits >> 63 == 0 { bits ^ (1 << 63) } else { !bits }).to_be_bytes()
    })
}

fn append_field(value: &FieldValue<'_>, out: &mut Vec<u8>, float_key: impl FnOnce(f64) -> [u8; 8]) -> bool {
    match value {
        FieldValue::Null => out.push(1),
        FieldValue::Bool(flag) => out.extend_from_slice(&[2, u8::from(*flag)]),
        FieldValue::Int64(number) => { out.push(3); out.extend_from_slice(&ordered_instant(*number)); }
        FieldValue::Float64(float) => { out.push(4); out.extend_from_slice(&float_key(*float)); }
        FieldValue::Utf8(text) => { out.push(5); ordered_bytes(text.as_bytes(), out); }
        FieldValue::Binary(bytes) => { out.push(6); ordered_bytes(bytes, out); }
        FieldValue::Timestamp(micros) => { out.push(7); out.extend_from_slice(&ordered_instant(*micros)); }
        FieldValue::Id(bytes) => { out.push(8); ordered_bytes(bytes, out); }
        FieldValue::Decimal(_) | FieldValue::Vector(_) | FieldValue::Point { .. } | FieldValue::Geometry(_) | FieldValue::Composite => {
            return false
        }
    }
    true
}

/// An owned scalar decoded from an ordered index key.
#[derive(Clone, Debug, PartialEq)]
pub enum OrderedField {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Utf8(String),
    Binary(Vec<u8>),
    Timestamp(i64),
    Id(Vec<u8>),
}

/// Decodes the first ordered scalar and returns the remaining key bytes.
pub fn split_ordered_field(key: &[u8]) -> Option<(OrderedField, &[u8])> {
    split_field(key, crate::float_order::f64_from_key)
}

/// Inverse of retained_field. All bit patterns are values here, including
/// the all-ones key that the ordered codec reserves for canonical NaN.
pub fn split_retained_field(key: &[u8]) -> Option<(OrderedField, &[u8])> {
    split_field(key, |bits| {
        let sign = 1 << 63;
        f64::from_bits(if bits & sign == 0 { !bits } else { bits ^ sign })
    })
}

fn split_field(key: &[u8], float: fn(u64) -> f64) -> Option<(OrderedField, &[u8])> {
    let (tag, rest) = key.split_first()?;
    let word = || rest.split_first_chunk::<8>().map(|(bytes, end)| (u64::from_be_bytes(*bytes), end));
    Some(match tag {
        1 => (OrderedField::Null, rest),
        2 => {
            let (byte, end) = rest.split_first()?;
            let value = match byte { 0 => false, 1 => true, _ => return None };
            (OrderedField::Bool(value), end)
        }
        3 | 7 => {
            let (bits, end) = word()?;
            let value = (bits ^ (1 << 63)) as i64;
            (if *tag == 3 { OrderedField::Int64(value) } else { OrderedField::Timestamp(value) }, end)
        }
        4 => {
            let (bits, end) = word()?;
            (OrderedField::Float64(float(bits)), end)
        }
        5 | 6 | 8 => {
            let (bytes, end) = split_ordered_place(rest)?;
            let value = match tag {
                5 => OrderedField::Utf8(String::from_utf8(bytes).ok()?),
                6 => OrderedField::Binary(bytes),
                _ => OrderedField::Id(bytes),
            };
            (value, end)
        }
        _ => return None,
    })
}

/// The bytes after one ordered value at the start of `key`.
pub fn skip_ordered_field(key: &[u8]) -> Option<&[u8]> {
    let (tag, rest) = key.split_first()?;
    match tag {
        1 => Some(rest),
        2 => rest.get(1..),
        3 | 4 | 7 => rest.get(8..),
        5 | 6 | 8 => {
            let mut index = 0;
            loop {
                match (rest.get(index)?, rest.get(index + 1)) {
                    (0, Some(0xFF)) => index += 2,
                    (0, Some(1)) => return rest.get(index + 2..),
                    (0, _) => return None,
                    _ => index += 1,
                }
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(value: FieldValue<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        assert!(ordered_field(&value, &mut out));
        out
    }

    #[test]
    fn ordered_fields_order_as_their_values_and_each_skips_to_the_next() {
        let values = [
            FieldValue::Null, FieldValue::Bool(false), FieldValue::Bool(true), FieldValue::Int64(i64::MIN),
            FieldValue::Int64(-1), FieldValue::Int64(0), FieldValue::Int64(7), FieldValue::Float64(-2.5),
            FieldValue::Float64(0.0), FieldValue::Float64(3.0), FieldValue::Utf8(""), FieldValue::Utf8("a"),
            FieldValue::Utf8("a\0"), FieldValue::Utf8("ab"), FieldValue::Binary(&[0]), FieldValue::Binary(&[1]),
            FieldValue::Timestamp(-5), FieldValue::Timestamp(5), FieldValue::Id(&[]), FieldValue::Id(&[9]),
        ];
        for pair in values.windows(2) {
            assert!(encode(pair[0].clone()) < encode(pair[1].clone()), "{:?} orders before {:?}", pair[0], pair[1]);
        }
        for value in values {
            let mut key = encode(value);
            key.extend_from_slice(b"tail");
            assert_eq!(skip_ordered_field(&key), Some(b"tail".as_slice()));
        }
        for unkeyed in [FieldValue::Vector(Cow::Borrowed(&[1.0])), FieldValue::Point { lon: 0.0, lat: 0.0 }, FieldValue::Composite] {
            assert!(!ordered_field(&unkeyed, &mut Vec::new()));
        }
    }

    #[test]
    fn ordered_float_fields_preserve_numeric_keys_and_canonicalize_nan() {
        let cases = [
            (f64::NEG_INFINITY, 0x000f_ffff_ffff_ffff),
            (-0.0, 0x7fff_ffff_ffff_ffff),
            (0.0, 0x8000_0000_0000_0000),
            (f64::INFINITY, 0xfff0_0000_0000_0000),
            (f64::NAN, u64::MAX),
            (f64::from_bits(0xfff0_0000_0000_0001), u64::MAX),
            (f64::from_bits(0x7ff8_0000_0000_1234), u64::MAX),
        ];
        for (value, bits) in cases {
            let key = encode(FieldValue::Float64(value));
            assert_eq!(key[0], 4);
            assert_eq!(key[1..], bits.to_be_bytes());
            let (OrderedField::Float64(decoded), tail) = split_ordered_field(&key).unwrap() else { panic!() };
            assert!(tail.is_empty());
            assert_eq!(decoded.to_bits(), if value.is_nan() { f64::NAN.to_bits() } else { value.to_bits() });
        }
    }

    #[test]
    fn ordered_scalars_decode_their_value_and_preserve_the_tail() {
        let cases = [
            (FieldValue::Null, OrderedField::Null),
            (FieldValue::Bool(true), OrderedField::Bool(true)),
            (FieldValue::Int64(i64::MIN), OrderedField::Int64(i64::MIN)),
            (FieldValue::Float64(-2.5), OrderedField::Float64(-2.5)),
            (FieldValue::Float64(2.5), OrderedField::Float64(2.5)),
            (FieldValue::Utf8("a\0b"), OrderedField::Utf8("a\0b".into())),
            (FieldValue::Binary(b"\0a"), OrderedField::Binary(b"\0a".to_vec())),
            (FieldValue::Timestamp(-12), OrderedField::Timestamp(-12)),
            (FieldValue::Id(b"abc"), OrderedField::Id(b"abc".to_vec())),
        ];
        for (input, expected) in cases {
            let mut key = encode(input);
            key.extend_from_slice(b"tail");
            assert_eq!(split_ordered_field(&key), Some((expected, b"tail".as_slice())));
        }
    }

    #[test]
    fn an_ordered_place_round_trips_and_its_prefix_range_holds_no_longer_place() {
        for place in [b"".as_slice(), b"\0", b"a\0\0b", b"\xff\0"] {
            let mut key = ordered_place(place);
            key.extend_from_slice(b"rest");
            assert_eq!(split_ordered_place(&key), Some((place.to_vec(), b"rest".as_slice())));
        }
        let (lo, hi) = prefix_range(ordered_place(b"a"));
        let longer = ordered_place(b"ab");
        assert!(!(longer.as_slice() >= lo.as_slice() && longer.as_slice() < hi.as_slice()));
        assert_eq!(successor(&[0xFF, 0xFF]), Vec::<u8>::new());
        assert_eq!(successor(&[1, 0xFF]), vec![2]);
    }
}
