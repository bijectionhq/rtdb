//! The ordered byte codec every index key is built from: typed tables' fixed indexes and the one index model
//! (`dev/architecture/index.md`) alike.
//!
//! Rows with the same leading component occupy a single range.
//! Each indexed value is written as a tag ordering the variants, then a body ordered within the variant and prefix-free,
//! so a composite key splits back into its values and equal values give equal bytes.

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
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fields;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ordered;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod component;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefix;
mod ranges;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod span;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod value;
#[path = "index_key_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_key_step;
pub use bound::{prefix_range, successor};
#[cfg(verus_keep_ghost)]
pub use bound::{below_successor, extends, extension_is_not_before, successor_spec, within};
pub use comparison::{Comparison, compared_range};
pub use cut::{RangeCut, lower_cut, upper_cut};
pub use field::{Scalar, append_scalar};
#[cfg(verus_keep_ghost)]
pub use field::{Key, key, key_before, split_extends, splits, words_split};
#[cfg(verus_keep_ghost)]
pub use value::key_with;
pub use fields::{WideField, skip_ordered_field, split_wide_field};
pub use order::compare_scalars;
pub use ordered::{ordered_bytes, ordered_component};
#[cfg(verus_keep_ghost)]
pub use ordered::ordered_spec;
#[cfg(verus_keep_ghost)]
pub use component::{component_is_its_form, component_of, component_read_back};
pub use component::{skip_ordered_component, split_ordered_component, split_ordered_component_cow, split_ordered_component_len};
pub use prefix::consumed;
pub use ranges::{KeyRange, KeyRanges};
pub use span::{KeySpan, intersection};
#[cfg(verus_keep_ghost)]
pub use span::{ends_above, lies_in};
pub use value::{FieldValue, OrderedField};
use rtdb_value::float_order;
use fields::split_held;
use value::append_field;

/// Appends the ordered form of one indexed value ([`append_scalar`]). Every NaN has one form, which sorts last.
/// `false` for a value no ordered key holds (a decimal, a vector, a point, a geometry, a list or a struct), which appends nothing.
pub fn ordered_field(value: &FieldValue<'_>, out: &mut Vec<u8>) -> bool {
    append_field(ordered_scalar(value), out)
}

/// What an ordered key holds of one indexed value: the scalar that [`ordered_field`] encodes and [`compare_scalars`]
/// compares. `None` for a value that no ordered key holds.
pub fn ordered_scalar<'a>(value: &FieldValue<'a>) -> Option<Scalar<'a>> { value::scalar(value, float_order::f64_key) }

/// Encodes a scalar in the stable Total ledger or residual index payload format.
/// The format retains the original NaN bits, including group addresses whose source rows are gone.
pub fn retained_field(value: &FieldValue<'_>, out: &mut Vec<u8>) -> bool {
    append_field(value::scalar(value, float_order::f64_retained), out)
}

/// Decodes the first value that [`ordered_field`] wrote and returns the remaining key bytes. A NaN has the one word
/// `u64::MAX` here, so a word of [`retained_field`] that keeps the bits of another NaN is refused.
pub fn split_ordered_field(key: &[u8]) -> Option<(OrderedField, &[u8])> {
    index_key_step::first_value(split_held(key), |held| held.read(float_order::f64_from_written_key, utf8))
}

/// Decodes the first value that [`retained_field`] wrote. All bit patterns are values here, including
/// the all-ones key that the ordered codec reserves for canonical NaN.
pub fn split_retained_field(key: &[u8]) -> Option<(OrderedField, &[u8])> {
    index_key_step::first_value(split_held(key), |held| held.read(float_order::f64_from_retained, utf8))
}

fn utf8(bytes: Vec<u8>) -> Option<String> { index_key_step::undamaged(String::from_utf8(bytes)) }

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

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

    /// A word that no value has, a byte that is no Bool and a text that is no UTF-8 are damage.
    #[test]
    fn a_key_that_no_value_writes_is_refused() {
        let word = |word: u64| [&[4][..], &word.to_be_bytes()].concat();
        for bits in [0x7fff_ffff_ffff_ffff_u64, 0x7ff0_0000_0000_0001, 0xfff8_0000_0000_0000, u64::MAX] {
            let mut kept = Vec::new();
            assert!(retained_field(&FieldValue::Float64(f64::from_bits(bits)), &mut kept));
            let (OrderedField::Float64(read), _) = split_retained_field(&kept).unwrap() else { panic!() };
            assert_eq!(read.to_bits(), bits);
            // The bits 0x7fff_ffff_ffff_ffff are kept as the word that the ordered form has for every NaN.
            assert_eq!(split_ordered_field(&kept).is_some(), kept == word(u64::MAX));
        }
        for damaged in [0, 0x000f_ffff_ffff_fffe, 0xfff0_0000_0000_0001, u64::MAX - 1] {
            assert_eq!(split_ordered_field(&word(damaged)), None);
            assert_eq!(skip_ordered_field(&word(damaged)), Some([].as_slice()), "a retained value can have this word");
        }
        for key in [&[2, 2][..], &[2, 0xFF], &[2], &[0], &[13], &[9], &[3, 0, 0, 0, 0, 0, 0, 0], &[6, 1, 0, 2], &[]] {
            assert_eq!(split_ordered_field(key), None, "{key:?}");
            assert_eq!(split_retained_field(key), None, "{key:?}");
            assert_eq!(skip_ordered_field(key), None, "{key:?}");
        }
        assert_eq!(split_ordered_field(&[5, 0xC3, 0, 1]), None);
    }

    #[test]
    fn a_wide_value_is_read_back_and_a_cut_one_is_refused() {
        for (scalar, field) in [
            (Scalar::Int128(i128::MIN), WideField::Int128(i128::MIN)), (Scalar::Int128(-1), WideField::Int128(-1)),
            (Scalar::Decimal(38, 0x82, i128::MAX), WideField::Decimal(38, 0x82, i128::MAX)),
            (Scalar::Day(-7), WideField::Day(-7)), (Scalar::Unordered, WideField::Unordered),
        ] {
            let mut key = Vec::new();
            append_scalar(scalar, &mut key);
            for end in 0..key.len() { assert_eq!(split_wide_field(&key[..end]), None); }
            assert_eq!(split_ordered_field(&key), None);
            key.extend_from_slice(b"tail");
            assert_eq!(split_wide_field(&key), Some((field, b"tail".as_slice())));
        }
    }

    #[test]
    fn an_ordered_component_round_trips_and_its_prefix_range_holds_no_longer_component() {
        for component in [b"".as_slice(), b"\0", b"a\0\0b", b"\xff\0"] {
            let mut key = ordered_component(component);
            key.extend_from_slice(b"rest");
            assert_eq!(skip_ordered_component(&key), Some(b"rest".as_slice()));
            for end in 0..key.len() - 4 {
                assert!(skip_ordered_component(&key[..end]).is_none());
            }
            assert_eq!(split_ordered_component(&key), Some((component.to_vec(), b"rest".as_slice())));
        }
        let (lo, hi) = prefix_range(ordered_component(b"a"));
        let longer = ordered_component(b"ab");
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
            assert_eq!(ordered_component(&input), expected);
            let mut framed = encoded;
            framed.extend_from_slice(b"tail");
            assert_eq!(skip_ordered_component(&framed), Some(b"tail".as_slice()));
            assert_eq!(split_ordered_component_len(&framed), Some((input.len(), b"tail".as_slice())));
            assert_eq!(split_ordered_component(&framed), Some((input.clone(), b"tail".as_slice())));
            let (cow, rest) = split_ordered_component_cow(&framed).unwrap();
            assert_eq!(cow.as_ref(), input.as_slice());
            assert_eq!(rest, b"tail".as_slice());
            assert_eq!(matches!(cow, Cow::Borrowed(_)), !input.contains(&0));
        }
        for bad in [b"".as_slice(), b"\0", b"\0\x02", b"abcdefgh\0", b"abcdefgh\0\xff", b"abcdefgh\0\xff\0\x02"] {
            assert_eq!(split_ordered_component(bad), None);
            assert_eq!(split_ordered_component_cow(bad), None);
            assert_eq!(split_ordered_component_len(bad), None);
            assert_eq!(skip_ordered_component(bad), None);
        }
    }
}
