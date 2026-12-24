//! The ordered byte codec every index key is built from: typed tables' fixed indexes and the one index model
//! (`dev/architecture/index.md`) alike.
//!
//! An index entry's key leads with the ordered form of its row's place, so the entries of one place are one key range
//! and the members of a place family are another.
//! Each indexed value is written as a tag ordering the variants, then a body ordered within the variant and prefix-free,
//! so a composite key splits back into its values and equal values give equal bytes.

use std::borrow::Cow;

/// A key range `[lo, hi)`; an empty `hi` is unbounded. [`KeySpan`] says which keys it holds.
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

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod comparison;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod field;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ordered;
mod ranges;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod span;
pub use bound::successor;
pub use comparison::{Comparison, compared_range};
pub use cut::{RangeCut, lower_cut, upper_cut};
pub use field::{Scalar, append_scalar, ordered_instant, signed_order, split_instant};
#[cfg(verus_keep_ghost)]
pub use field::signed_spec;
pub use order::compare_scalars;
pub use ordered::{ordered_bytes, ordered_place};
pub use ranges::KeyRanges;
pub use span::{KeySpan, intersection};

#[inline]
fn find_zero(bytes: &[u8]) -> Option<usize> {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    let mut offset = 0usize;
    let mut rest = bytes;
    while let Some((chunk, tail)) = rest.split_first_chunk::<8>() {
        let word = u64::from_le_bytes(*chunk);
        let has_zero = word.wrapping_sub(LO) & !word & HI;
        if has_zero != 0 {
            return Some(offset + (has_zero.trailing_zeros() / 8) as usize);
        }
        offset += 8;
        rest = tail;
    }
    rest.iter().position(|byte| *byte == 0).map(|at| offset + at)
}

/// What precedes the first zero byte of `key`, the byte after that zero, and what follows both.
#[inline]
fn split_zero(key: &[u8]) -> Option<(&[u8], u8, &[u8])> {
    let (before, marked) = key.split_at_checked(find_zero(key)?)?;
    let [_, mark, rest @ ..] = marked else { return None };
    Some((before, *mark, rest))
}

/// Validate and skip an escaped place without materializing its bytes.
#[inline]
pub fn skip_ordered_place(mut key: &[u8]) -> Option<&[u8]> {
    loop {
        match split_zero(key)? {
            (_, 0xff, rest) => key = rest,
            (_, 1, rest) => return Some(rest),
            _ => return None,
        }
    }
}

/// The place an ordered form names, borrowing when unescaped, and what follows it in the key.
#[inline]
pub fn split_ordered_place_cow(key: &[u8]) -> Option<(Cow<'_, [u8]>, &[u8])> {
    match split_zero(key)? {
        (place, 1, rest) => Some((Cow::Borrowed(place), rest)),
        (first, 0xFF, rest) => split_ordered_place_escaped(first, rest).map(|(place, rest)| (Cow::Owned(place), rest)),
        _ => None,
    }
}

/// The place an ordered form names, and what follows it in the key.
#[inline]
pub fn split_ordered_place(key: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    match split_zero(key)? {
        (place, 1, rest) => Some((place.to_vec(), rest)),
        (first, 0xFF, rest) => split_ordered_place_escaped(first, rest),
        _ => None,
    }
}

/// The place that starts with `first` and an escaped zero, and goes on in `rest`.
#[cold]
fn split_ordered_place_escaped<'a>(first: &[u8], mut rest: &'a [u8]) -> Option<(Vec<u8>, &'a [u8])> {
    let mut place = Vec::with_capacity(first.len().saturating_add(16));
    place.extend_from_slice(first);
    place.push(0);
    loop {
        let (run, mark, after) = split_zero(rest)?;
        place.extend_from_slice(run);
        match mark {
            0xFF => {
                place.push(0);
                rest = after;
            }
            1 => return Some((place, after)),
            _ => return None,
        }
    }
}

/// The keys every key `prefix` begins lie in.
pub fn prefix_range(prefix: Vec<u8>) -> KeyRange {
    let end = successor(&prefix);
    (prefix, end)
}

/// Appends the ordered form of one indexed value ([`append_scalar`]). Every NaN has one form, which sorts last.
/// `false` for a value no ordered key holds (a decimal, a vector, a point, a geometry, a list or a struct), which appends nothing.
pub fn ordered_field(value: &FieldValue<'_>, out: &mut Vec<u8>) -> bool {
    append_field(ordered_scalar(value), out)
}

/// What an ordered key holds of one indexed value: the scalar that [`ordered_field`] encodes and [`compare_scalars`]
/// compares. `None` for a value that no ordered key holds.
pub fn ordered_scalar<'a>(value: &FieldValue<'a>) -> Option<Scalar<'a>> { scalar(value, crate::float_bits::key) }

/// Encodes a scalar in the stable Total ledger or residual index payload format.
/// The format retains the original NaN bits, including group addresses whose source rows are gone.
pub fn retained_field(value: &FieldValue<'_>, out: &mut Vec<u8>) -> bool {
    append_field(scalar(value, crate::float_bits::retained), out)
}

fn scalar<'a>(value: &FieldValue<'a>, float_word: impl FnOnce(u64) -> u64) -> Option<Scalar<'a>> {
    Some(match value {
        FieldValue::Null => Scalar::Null,
        FieldValue::Bool(flag) => Scalar::Bool(*flag),
        FieldValue::Int64(number) => Scalar::Int64(*number),
        FieldValue::Float64(float) => Scalar::Float64(float_word(float.to_bits())),
        FieldValue::Utf8(text) => Scalar::Utf8(text.as_bytes()),
        FieldValue::Binary(bytes) => Scalar::Binary(bytes),
        FieldValue::Timestamp(micros) => Scalar::Timestamp(*micros),
        FieldValue::Id(bytes) => Scalar::Id(bytes),
        FieldValue::Decimal(_) | FieldValue::Vector(_) | FieldValue::Point { .. } | FieldValue::Geometry(_) | FieldValue::Composite => {
            return None
        }
    })
}

fn append_field(scalar: Option<Scalar<'_>>, out: &mut Vec<u8>) -> bool {
    let Some(scalar) = scalar else { return false };
    if let Scalar::Utf8(bytes) | Scalar::Binary(bytes) | Scalar::Id(bytes) = scalar {
        out.reserve(bytes.len().saturating_add(3));
    }
    append_scalar(scalar, out);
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

/// Decodes the first value that [`retained_field`] wrote. All bit patterns are values here, including
/// the all-ones key that the ordered codec reserves for canonical NaN.
pub fn split_retained_field(key: &[u8]) -> Option<(OrderedField, &[u8])> {
    split_field(key, |word| f64::from_bits(crate::float_bits::from_retained(word)))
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
            let (value, end) = split_instant(rest)?;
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

/// A value only a SQL row's key holds. No typed column has one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WideField {
    Int128(i128),
    Decimal(u8, u8, i128),
    Day(i64),
    Unordered,
}

/// Decodes the first value of a SQL key that [`split_ordered_field`] does not know.
pub fn split_wide_field(key: &[u8]) -> Option<(WideField, &[u8])> {
    fn wide(rest: &[u8]) -> Option<(i128, &[u8])> {
        let (bytes, rest) = rest.split_first_chunk::<16>()?;
        Some(((u128::from_be_bytes(*bytes) ^ (1 << 127)) as i128, rest))
    }
    let (tag, rest) = key.split_first()?;
    Some(match tag {
        9 => {
            let (value, rest) = wide(rest)?;
            (WideField::Int128(value), rest)
        }
        10 => {
            let ([precision, scale], rest) = rest.split_first_chunk::<2>()?;
            let (value, rest) = wide(rest)?;
            (WideField::Decimal(*precision, *scale, value), rest)
        }
        11 => {
            let (day, rest) = split_instant(rest)?;
            (WideField::Day(day), rest)
        }
        12 => (WideField::Unordered, rest),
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
        5 | 6 | 8 => skip_ordered_place(rest),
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

    /// Every pair of the values below, alone and with bytes after it, sorts by value and never by what follows.
    #[test]
    fn no_ordered_value_begins_equals_or_missorts_another() {
        let long = [0xFF; 9];
        let ascending = [
            FieldValue::Null, FieldValue::Bool(false), FieldValue::Bool(true),
            FieldValue::Int64(i64::MIN), FieldValue::Int64(-256), FieldValue::Int64(-1), FieldValue::Int64(0), FieldValue::Int64(255),
            FieldValue::Int64(256), FieldValue::Int64(i64::MAX),
            FieldValue::Float64(f64::NEG_INFINITY), FieldValue::Float64(f64::MIN), FieldValue::Float64(-f64::from_bits(1)),
            FieldValue::Float64(-0.0), FieldValue::Float64(0.0), FieldValue::Float64(f64::from_bits(1)), FieldValue::Float64(f64::MAX),
            FieldValue::Float64(f64::INFINITY), FieldValue::Float64(f64::NAN),
            FieldValue::Utf8(""), FieldValue::Utf8("\0"), FieldValue::Utf8("\0\0"), FieldValue::Utf8("\0\u{1}"), FieldValue::Utf8("\u{1}"),
            FieldValue::Utf8("a"), FieldValue::Utf8("a\0"), FieldValue::Utf8("a\u{1}"), FieldValue::Utf8("\u{10ffff}"),
            FieldValue::Binary(b""), FieldValue::Binary(b"\0"), FieldValue::Binary(b"\0\x01"), FieldValue::Binary(b"\0\xFF"),
            FieldValue::Binary(b"\xFF"), FieldValue::Binary(b"\xFF\0"), FieldValue::Binary(&long[..8]), FieldValue::Binary(&long),
            FieldValue::Timestamp(i64::MIN), FieldValue::Timestamp(i64::MAX),
            FieldValue::Id(b"\0"), FieldValue::Id(b"\xFF"),
        ].map(encode);
        for (i, left) in ascending.iter().enumerate() {
            for right in &ascending[i + 1..] {
                for (low, high) in [(&long[..0], &long[..0]), (&long[..], &long[..0]), (&long[..0], &long[..])] {
                    let left = [left.as_slice(), low].concat();
                    let right = [right.as_slice(), high].concat();
                    assert!(left < right, "{left:?} before {right:?}");
                    assert!(!right.starts_with(&left));
                }
            }
        }
    }

    #[test]
    fn a_value_without_an_ordered_form_appends_nothing() {
        for value in [
            FieldValue::Decimal(1), FieldValue::Vector(Cow::Borrowed(&[1.0])), FieldValue::Point { lon: 0.0, lat: 0.0 },
            FieldValue::Geometry(b"g"), FieldValue::Composite,
        ] {
            let mut out = vec![9];
            assert!(!ordered_field(&value, &mut out) && !retained_field(&value, &mut out));
            assert_eq!(out, [9]);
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
    fn a_retained_float_is_read_back_bit_for_bit_and_a_number_has_its_ordered_form() {
        for bits in [0, 1, 1 << 63, 1.5_f64.to_bits(), (-1.5_f64).to_bits(), f64::INFINITY.to_bits(), f64::NEG_INFINITY.to_bits(),
            f64::NAN.to_bits(), 0x7fff_ffff_ffff_ffff, 0xfff0_0000_0000_0001, u64::MAX]
        {
            let value = FieldValue::Float64(f64::from_bits(bits));
            let mut kept = Vec::new();
            assert!(retained_field(&value, &mut kept));
            let (OrderedField::Float64(read), tail) = split_retained_field(&kept).unwrap() else { panic!() };
            assert_eq!((read.to_bits(), tail), (bits, [].as_slice()));
            if !read.is_nan() { assert_eq!(kept, encode(value)); }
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
            assert_eq!(skip_ordered_place(&key), Some(b"rest".as_slice()));
            for end in 0..key.len() - 4 {
                assert!(skip_ordered_place(&key[..end]).is_none());
            }
            assert_eq!(split_ordered_place(&key), Some((place.to_vec(), b"rest".as_slice())));
        }
        let (lo, hi) = prefix_range(ordered_place(b"a"));
        let longer = ordered_place(b"ab");
        assert!(!(longer.as_slice() >= lo.as_slice() && longer.as_slice() < hi.as_slice()));
        assert_eq!(successor(&[0xFF, 0xFF]), Vec::<u8>::new());
        assert_eq!(successor(&[1, 0xFF]), vec![2]);
    }

    #[test]
    fn ordered_bytes_and_split_match_reference_across_alignments_and_escapes() {
        fn reference_ordered(bytes: &[u8]) -> Vec<u8> {
            let mut out = Vec::new();
            for &byte in bytes {
                out.push(byte);
                if byte == 0 { out.push(0xFF); }
            }
            out.extend_from_slice(&[0, 1]);
            out
        }

        let mut cases: Vec<Vec<u8>> = vec![
            vec![],
            vec![0],
            vec![0, 0],
            vec![1, 0],
            vec![0, 1],
            vec![0x80, 0xFF, 0x01, 0x7F, 0x81, 0xFE, 0x02, 0x00, 0x01],
        ];
        for len in 1..=35 {
            let base: Vec<u8> = (0..len).map(|i| ((i * 37) % 255 + 1) as u8).collect();
            cases.push(base.clone());
            for pos in 0..len {
                let mut with_zero = base.clone();
                with_zero[pos] = 0;
                cases.push(with_zero);
            }
        }
        for input in cases {
            let expected = reference_ordered(&input);
            let mut encoded = Vec::new();
            ordered_bytes(&input, &mut encoded);
            assert_eq!(encoded, expected);
            assert_eq!(ordered_place(&input), expected);
            let mut framed = encoded;
            framed.extend_from_slice(b"tail");
            assert_eq!(skip_ordered_place(&framed), Some(b"tail".as_slice()));
            assert_eq!(split_ordered_place(&framed), Some((input.clone(), b"tail".as_slice())));
            let (cow, rest) = split_ordered_place_cow(&framed).unwrap();
            assert_eq!(cow.as_ref(), input.as_slice());
            assert_eq!(rest, b"tail".as_slice());
            assert_eq!(matches!(cow, Cow::Borrowed(_)), !input.contains(&0));
        }
        for bad in [b"".as_slice(), b"\0", b"\0\x02", b"abcdefgh\0", b"abcdefgh\0\xff", b"abcdefgh\0\xff\0\x02"] {
            assert_eq!(split_ordered_place(bad), None);
            assert_eq!(split_ordered_place_cow(bad), None);
            assert_eq!(skip_ordered_place(bad), None);
        }
    }
}
