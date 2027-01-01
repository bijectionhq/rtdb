//! The canonical key of every scalar, whose bytes sort as the scalars do.
//!
//! A key is one tag byte and a payload. Two scalars have one key exactly if they are one scalar, and the byte order of two
//! keys is [`Scalar`]'s order: the kinds in the order of their tags, and within a kind by value. No key is a proper prefix of
//! another, so the order also holds for keys that stand one after the other in a compound key, whatever follows them.
//!
//! | Kind | Tag | Payload |
//! | --- | --- | --- |
//! | Boolean | 3 | `00` for false, `01` for true |
//! | Integer | 4 | 8 bytes, big-endian, the sign bit flipped |
//! | Float | 5 | 8 bytes, [`crate::float_bits::key`] big-endian |
//! | Decimal | 6 | the sign, then the place of the leading digit and the digits ([`write_decimal`]) |
//! | Date | 7 | days, 4 bytes, big-endian, the sign bit flipped |
//! | Instant | 8 | microseconds, 8 bytes, big-endian, the sign bit flipped |
//! | Text | 9 | the UTF-8 bytes, escaped and ended ([`write_escaped`]) |
//! | Bytes | 10 | the bytes, escaped and ended |
//! | Duration | 14 | `00`, then nanoseconds, 16 bytes, big-endian, the sign bit flipped |
//!
//! The other tags belong to whoever composes keys: 1 and 2 for an absent field and a null, and 11 to 13 for references and
//! containers. A duration that has no fixed length, such as a month, has no lawful order and no key here. Its form can stand
//! after every exact one under another byte than the `00` that follows the tag.
//!
//! **Floats.** The order is IEEE 754 `totalOrder`, except that all NaNs are one value: negative infinity, the negative
//! numbers, negative zero, positive zero, the positive numbers, positive infinity, NaN. The one NaN is the payload
//! `ff ff ff ff ff ff ff ff`, whatever the sign and the payload bits of the value were, and it reads back as the quiet NaN
//! `0x7ff8_0000_0000_0000`. `-0.0` and `0.0` are two scalars with two keys.
//!
//! **Reading is strict.** [`read`] accepts only bytes that [`write`] gives, so a key that reads back is canonical.

use std::{borrow::Cow, cmp::Ordering};

use crate::{decimal_order, float_order};

#[path = "scalar_key_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scalar_key_step;
use scalar_key_step::{self as step, Fixed, Kind, Mark, Sign, Varied};

pub const BOOLEAN: u8 = step::tag_of(Kind::Fixed(Fixed::Boolean));
pub const INTEGER: u8 = step::tag_of(Kind::Fixed(Fixed::Integer));
pub const FLOAT: u8 = step::tag_of(Kind::Fixed(Fixed::Float));
pub const DECIMAL: u8 = step::tag_of(Kind::Varied(Varied::Decimal));
pub const DATE: u8 = step::tag_of(Kind::Fixed(Fixed::Date));
pub const INSTANT: u8 = step::tag_of(Kind::Fixed(Fixed::Instant));
pub const TEXT: u8 = step::tag_of(Kind::Varied(Varied::Text));
pub const BYTES: u8 = step::tag_of(Kind::Varied(Varied::Bytes));
pub const DURATION: u8 = step::tag_of(Kind::Fixed(Fixed::Duration));

/// What follows [`DURATION`] for a duration of a fixed length.
pub const EXACT_DURATION: u8 = 0;

/// What follows a zero byte of an escaped payload that goes on, and of one that ends there. The end is the lesser one, so a
/// payload stands before every longer one that it begins.
const ESCAPED: u8 = 0xff;
const END: u8 = 1;

#[cfg(test)]
const NEGATIVE: u8 = 0;
const ZERO: u8 = 1;
#[cfg(test)]
const POSITIVE: u8 = 2;
/// The place of the leading digit of a decimal, as an unsigned word.
const PLACE_BIAS: i32 = 0x8000;

/// One scalar. Its order is the order of its keys.
#[derive(Clone, Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum Scalar<'a> {
    Boolean(bool),
    Integer(i64),
    /// Every NaN is one value.
    Float(f64),
    /// `coefficient * 10^-scale`. Two forms of one number are one scalar.
    Decimal { coefficient: i128, scale: u8 },
    /// Days from an epoch that the caller chose.
    Date(i32),
    /// Microseconds from an epoch that the caller chose.
    Instant(i64),
    Text(Cow<'a, str>),
    Bytes(Cow<'a, [u8]>),
    /// Nanoseconds.
    Duration(i128),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dispatch {
    use super::{Cow, Fixed, Kind, Scalar, Varied};
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    pub(super) enum Word {
        Boolean(bool),
        Signed(i64),
        Float(f64),
        Date(i32),
        Duration(i128),
    }

    pub(super) enum Payload<'s, 'a> {
        Fixed(Word),
        Decimal(i128, u8),
        Text(&'s Cow<'a, str>),
        Bytes(&'s Cow<'a, [u8]>),
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match scalar {
            Scalar::Boolean(v) => out == (Kind::Fixed(Fixed::Boolean), Payload::Fixed(Word::Boolean(*v))),
            Scalar::Integer(v) => out == (Kind::Fixed(Fixed::Integer), Payload::Fixed(Word::Signed(*v))),
            Scalar::Instant(v) => out == (Kind::Fixed(Fixed::Instant), Payload::Fixed(Word::Signed(*v))),
            Scalar::Float(v) => out == (Kind::Fixed(Fixed::Float), Payload::Fixed(Word::Float(*v))),
            Scalar::Date(v) => out == (Kind::Fixed(Fixed::Date), Payload::Fixed(Word::Date(*v))),
            Scalar::Duration(v) => out == (Kind::Fixed(Fixed::Duration), Payload::Fixed(Word::Duration(*v))),
            Scalar::Decimal { coefficient, scale } => out == (Kind::Varied(Varied::Decimal), Payload::Decimal(*coefficient, *scale)),
            Scalar::Text(v) => out == (Kind::Varied(Varied::Text), Payload::Text(v)),
            Scalar::Bytes(v) => out == (Kind::Varied(Varied::Bytes), Payload::Bytes(v)),
        },
    ))]
    pub(super) fn split<'s, 'a>(scalar: &'s Scalar<'a>) -> (Kind, Payload<'s, 'a>) {
        match scalar {
            Scalar::Boolean(v) => (Kind::Fixed(Fixed::Boolean), Payload::Fixed(Word::Boolean(*v))),
            Scalar::Integer(v) => (Kind::Fixed(Fixed::Integer), Payload::Fixed(Word::Signed(*v))),
            Scalar::Instant(v) => (Kind::Fixed(Fixed::Instant), Payload::Fixed(Word::Signed(*v))),
            Scalar::Float(v) => (Kind::Fixed(Fixed::Float), Payload::Fixed(Word::Float(*v))),
            Scalar::Date(v) => (Kind::Fixed(Fixed::Date), Payload::Fixed(Word::Date(*v))),
            Scalar::Duration(v) => (Kind::Fixed(Fixed::Duration), Payload::Fixed(Word::Duration(*v))),
            Scalar::Decimal { coefficient, scale } => (Kind::Varied(Varied::Decimal), Payload::Decimal(*coefficient, *scale)),
            Scalar::Text(v) => (Kind::Varied(Varied::Text), Payload::Text(v)),
            Scalar::Bytes(v) => (Kind::Varied(Varied::Bytes), Payload::Bytes(v)),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (if instant { Scalar::Instant(value) } else { Scalar::Integer(value) }),
    ))]
    pub(super) fn signed_scalar(instant: bool, value: i64) -> Scalar<'static> {
        if instant { Scalar::Instant(value) } else { Scalar::Integer(value) }
    }
}

impl Scalar<'_> {
    pub fn tag(&self) -> u8 {
        step::tag_of(dispatch::split(self).0)
    }

    /// Compare durations and variable payloads, or order different kinds by tag.
    fn cmp_varied(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Decimal { coefficient: left, scale }, Self::Decimal { coefficient: right, scale: other }) =>
                decimal_order::exact(*left, *scale, *right, *other).into(),
            (Self::Text(left), Self::Text(right)) => left.as_bytes().cmp(right.as_bytes()),
            (Self::Duration(left), Self::Duration(right)) => left.cmp(right),
            (Self::Bytes(left), Self::Bytes(right)) => left.cmp(right),
            _ => self.tag().cmp(&other.tag()),
        }
    }
}

impl Ord for Scalar<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Boolean(left), Self::Boolean(right)) => left.cmp(right),
            (Self::Integer(left), Self::Integer(right)) | (Self::Instant(left), Self::Instant(right)) => left.cmp(right),
            (Self::Float(left), Self::Float(right)) => float_order::cmp_f64(*left, *right),
            (Self::Date(left), Self::Date(right)) => left.cmp(right),
            _ => self.cmp_varied(other),
        }
    }
}

impl PartialOrd for Scalar<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl PartialEq for Scalar<'_> {
    fn eq(&self, other: &Self) -> bool { self.cmp(other) == Ordering::Equal }
}

impl Eq for Scalar<'_> {}

/// The key of one scalar.
pub fn encode(scalar: &Scalar<'_>) -> Vec<u8> {
    let mut key = Vec::new();
    write(scalar, &mut key);
    key
}

/// Appends the key of `scalar`, after whatever `out` holds.
pub fn write(scalar: &Scalar<'_>, out: &mut Vec<u8>) {
    use dispatch::Payload;
    let (kind, payload) = dispatch::split(scalar);
    out.push(step::tag_of(kind));
    match payload {
        Payload::Fixed(word) => write_word(word, out),
        Payload::Decimal(coefficient, scale) => write_decimal(coefficient, scale, out),
        Payload::Text(text) => write_escaped(text.as_bytes(), out),
        Payload::Bytes(bytes) => write_escaped(bytes, out),
    }
}

fn write_word(word: dispatch::Word, out: &mut Vec<u8>) {
    use dispatch::Word;
    match word {
        Word::Boolean(bit) => out.push(boolean(bit)),
        Word::Signed(number) => out.extend_from_slice(&integer(number)),
        Word::Float(number) => out.extend_from_slice(&float(number)),
        Word::Date(days) => out.extend_from_slice(&date(days)),
        Word::Duration(nanos) => write_duration(nanos, out),
    }
}

fn write_duration(nanos: i128, out: &mut Vec<u8>) {
    out.push(EXACT_DURATION);
    out.extend_from_slice(&duration(nanos));
}

/// The scalar whose key `bytes` begins with, and what follows that key. `None` unless [`write`] gives exactly this key.
pub fn read(bytes: &[u8]) -> Option<(Scalar<'_>, &[u8])> {
    let (tag, payload) = bytes.split_first()?;
    match step::kind_of(*tag)? {
        Kind::Fixed(kind) => read_fixed(kind, payload),
        Kind::Varied(kind) => read_varied(kind, payload),
    }
}

fn read_fixed(kind: Fixed, payload: &[u8]) -> Option<(Scalar<'_>, &[u8])> {
    match kind {
        Fixed::Boolean => payload.split_first().and_then(|(bit, rest)| Some((Scalar::Boolean(read_boolean(*bit)?), rest))),
        Fixed::Integer | Fixed::Instant => payload.split_first_chunk().map(|(word, rest)| {
            (dispatch::signed_scalar(step::instant_kind(kind), read_integer(*word)), rest)
        }),
        Fixed::Float => payload.split_first_chunk().and_then(|(word, rest)| Some((Scalar::Float(read_float(*word)?), rest))),
        Fixed::Date => payload.split_first_chunk().map(|(word, rest)| (Scalar::Date(read_date(*word)), rest)),
        Fixed::Duration => read_exact_duration(payload),
    }
}

fn read_exact_duration(payload: &[u8]) -> Option<(Scalar<'_>, &[u8])> {
    let (form, rest) = payload.split_first()?;
    if *form != EXACT_DURATION { return None; }
    let (word, rest) = rest.split_first_chunk()?;
    Some((Scalar::Duration(read_duration(*word)), rest))
}

fn read_varied(kind: Varied, payload: &[u8]) -> Option<(Scalar<'_>, &[u8])> {
    match kind {
        Varied::Decimal => read_decimal(payload).map(|((coefficient, scale), rest)| (Scalar::Decimal { coefficient, scale }, rest)),
        Varied::Text => read_text(payload),
        Varied::Bytes => read_escaped(payload).map(|(bytes, rest)| (Scalar::Bytes(bytes), rest)),
    }
}

fn read_text(payload: &[u8]) -> Option<(Scalar<'_>, &[u8])> {
    let (bytes, rest) = read_escaped(payload)?;
    let text = match bytes {
        Cow::Borrowed(bytes) => std::str::from_utf8(bytes).map(Cow::Borrowed),
        Cow::Owned(bytes) => String::from_utf8(bytes).map(Cow::Owned).map_err(|error| error.utf8_error()),
    }.ok()?;
    Some((Scalar::Text(text), rest))
}

/// The scalar whose whole key is `key`.
pub fn decode(key: &[u8]) -> Option<Scalar<'_>> {
    let (scalar, rest) = read(key)?;
    rest.is_empty().then_some(scalar)
}

pub const fn boolean(bit: bool) -> u8 { bit as u8 }

pub const fn read_boolean(byte: u8) -> Option<bool> { step::bit_of(byte) }

pub const fn integer(number: i64) -> [u8; 8] { step::word_64(number).to_be_bytes() }

pub const fn read_integer(word: [u8; 8]) -> i64 { step::number_64(u64::from_be_bytes(word)) }

/// The word of a float, and the one word `u64::MAX` for every NaN.
pub fn float(number: f64) -> [u8; 8] { float_order::f64_key(number).to_be_bytes() }

/// Refuses a word that no float has: those between positive infinity and the NaN, and those below negative infinity.
pub fn read_float(word: [u8; 8]) -> Option<f64> { float_order::f64_from_written_key(u64::from_be_bytes(word)) }

pub const fn date(days: i32) -> [u8; 4] { step::word_32(days).to_be_bytes() }

pub const fn read_date(word: [u8; 4]) -> i32 { step::number_32(u32::from_be_bytes(word)) }

pub const fn instant(micros: i64) -> [u8; 8] { integer(micros) }

pub const fn read_instant(word: [u8; 8]) -> i64 { read_integer(word) }

pub const fn duration(nanos: i128) -> [u8; 16] { step::word_128(nanos).to_be_bytes() }

pub const fn read_duration(word: [u8; 16]) -> i128 { step::number_128(u128::from_be_bytes(word)) }

/// Appends `payload` with `00 ff` in the place of each zero byte, and `00 01` at the end.
pub fn write_escaped(payload: &[u8], out: &mut Vec<u8>) {
    out.reserve(payload.len() + 2);
    for (at, run) in payload.split(|byte| *byte == 0).enumerate() {
        if at > 0 { out.extend_from_slice(&[0, ESCAPED]); }
        out.extend_from_slice(run);
    }
    out.extend_from_slice(&[0, END]);
}

/// The payload that [`write_escaped`] wrote at the front of `bytes`, and what follows its end. It is borrowed where it holds
/// no zero byte.
pub fn read_escaped(bytes: &[u8]) -> Option<(Cow<'_, [u8]>, &[u8])> {
    let mut unescaped: Option<Vec<u8>> = None;
    let mut rest = bytes;
    loop {
        let (run, after) = rest.split_at_checked(rest.iter().position(|byte| *byte == 0)?)?;
        let (&[_, mark], after) = after.split_first_chunk::<2>()?;
        match (step::mark_of(mark)?, &mut unescaped) {
            (Mark::End, None) => return Some((Cow::Borrowed(run), after)),
            (Mark::End, Some(payload)) => {
                payload.extend_from_slice(run);
                return Some((Cow::Owned(unescaped?), after));
            }
            (Mark::Zero, _) => {
                let payload = unescaped.get_or_insert_default();
                payload.extend_from_slice(run);
                payload.push(0);
            }
        }
        rest = after;
    }
}

/// Appends the payload of `coefficient * 10^-scale`. It depends on the number alone, so `1.0` and `1.00` have one.
///
/// Zero is the byte `01`. Another number is its sign, `00` or `02`, and then its magnitude `0.d1d2d3… * 10^place` without
/// trailing zeros: the place as two big-endian bytes above `0x8000`, each pair of digits as one byte from 1 to 100, and the
/// byte `00`. An odd last digit is paired with a zero. All that follows the sign of a negative number is complemented, so the
/// greater magnitude comes first. A payload has at most 24 bytes.
pub fn write_decimal(coefficient: i128, scale: u8, out: &mut Vec<u8>) {
    let mut rest = coefficient.unsigned_abs();
    if rest == 0 {
        out.push(ZERO);
        return;
    }
    let mut place = -i32::from(scale);
    while rest % 10 == 0 {
        rest /= 10;
        place += 1;
    }
    let count = rest.ilog10() as i32 + 1;
    place += count;
    let (sign, flip) = step::decimal_prefix(coefficient);
    out.push(sign);
    // A magnitude has 1 to 39 digits and a scale is below 256, so the place is far inside the word.
    out.extend(((place + PLACE_BIAS) as u16).to_be_bytes().map(|byte| byte ^ flip));
    write_pairs(rest, count, flip, out);
}

fn write_pairs(rest: u128, count: i32, flip: u8, out: &mut Vec<u8>) {
    // The digits left of each pair, from the first pair to the last.
    let mut below = count;
    while below > 0 {
        let pair = if below == 1 { rest % 10 * 10 } else { rest / 10u128.pow(below as u32 - 2) % 100 };
        out.push((pair as u8 + 1) ^ flip);
        below -= 2;
    }
    out.push(flip);
}

/// The coefficient and scale of the payload at the front of `bytes`, as [`decimal_order::reduced`] gives them, and what
/// follows it.
pub fn read_decimal(bytes: &[u8]) -> Option<((i128, u8), &[u8])> {
    let (sign, after) = bytes.split_first()?;
    let flip = match step::sign_of(*sign)? {
        Sign::Zero => return Some(((0, 0), after)),
        Sign::Negative => 0xff,
        Sign::Positive => 0,
    };
    read_nonzero(bytes, after, flip)
}

fn read_nonzero<'a>(bytes: &'a [u8], after: &'a [u8], flip: u8) -> Option<((i128, u8), &'a [u8])> {
    let (place, after) = after.split_first_chunk::<2>()?;
    let place = step::place_of(u16::from_be_bytes(place.map(|byte| byte ^ flip)));
    let (pairs, end) = after.split_at_checked(after.iter().position(|byte| *byte == flip)?)?;
    let (_, rest) = end.split_first()?;
    let (magnitude, count) = read_pairs(pairs, flip)?;
    let (magnitude, scale) = with_unsigned_scale(magnitude, count - place)?;
    let coefficient = with_sign(magnitude, flip)?;
    // A zero in front or at the end is another spelling of the number. Only its one payload is read.
    let mut written = Vec::new();
    write_decimal(coefficient, scale, &mut written);
    let taken = bytes.len() - rest.len();
    (bytes.get(..taken)? == written).then_some(((coefficient, scale), rest))
}

/// The digits of a magnitude and how many they are, from their pairs under `flip`.
fn read_pairs(pairs: &[u8], flip: u8) -> Option<(u128, i32)> {
    let (last, first) = pairs.split_last()?;
    let mut magnitude = 0u128;
    let mut count = 0i32;
    for pair in first {
        magnitude = magnitude.checked_mul(100)?.checked_add(step::pair_of(*pair, flip)?.into())?;
        count += 2;
    }
    // Padding in the last pair is no digit, and counting it could leave the word.
    let (weight, last, width) = step::last_pair(step::pair_of(*last, flip)?);
    Some((magnitude.checked_mul(weight.into())?.checked_add(last.into())?, count + width))
}

fn with_unsigned_scale(magnitude: u128, scale: i32) -> Option<(u128, u8)> {
    if scale < 0 { return Some((magnitude.checked_mul(10u128.checked_pow(scale.unsigned_abs())?)?, 0)); }
    Some((magnitude, u8::try_from(scale).ok()?))
}

fn with_sign(magnitude: u128, flip: u8) -> Option<i128> {
    if flip == 0 { i128::try_from(magnitude).ok() } else { 0i128.checked_sub_unsigned(magnitude) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(coefficient: i128, scale: u8) -> Scalar<'static> { Scalar::Decimal { coefficient, scale } }
    fn text(text: &str) -> Scalar<'_> { Scalar::Text(text.into()) }
    fn bytes(bytes: &[u8]) -> Scalar<'_> { Scalar::Bytes(bytes.into()) }

    /// Every scalar here is less than the next one.
    fn ascending() -> Vec<Scalar<'static>> {
        let smallest = f64::from_bits(1);
        let mut scalars = vec![Scalar::Boolean(false), Scalar::Boolean(true)];
        scalars.extend([i64::MIN, i64::MIN + 1, -256, -255, -1, 0, 1, 255, 256, i64::MAX].map(Scalar::Integer));
        scalars.extend([
            f64::NEG_INFINITY, f64::MIN, -1.5, -1.0, -f64::MIN_POSITIVE, -smallest, -0.0, 0.0, smallest, f64::MIN_POSITIVE, 1.0, 1.5,
            f64::MAX, f64::INFINITY, f64::NAN,
        ].map(Scalar::Float));
        scalars.extend([
            decimal(i128::MIN, 0), decimal(-i128::MAX, 0), decimal(-100, 0), decimal(-99, 0), decimal(-124, 2), decimal(-123, 2),
            decimal(-12, 1), decimal(-1, 0), decimal(-1, 1), decimal(-1, 255), decimal(0, 7), decimal(1, 255), decimal(i128::MAX, 255),
            decimal(1, 38), decimal(9, 2), decimal(1, 1), decimal(101, 3), decimal(11, 2), decimal(1, 0), decimal(1_000_001, 6),
            decimal(12, 1), decimal(1201, 3), decimal(123, 2), decimal(9, 0), decimal(10, 0), decimal(99, 0), decimal(100, 0),
            decimal(i128::MAX - 1, 0), decimal(i128::MAX, 0),
        ]);
        scalars.extend([i32::MIN, -1, 0, 1, i32::MAX].map(Scalar::Date));
        scalars.extend([i64::MIN, -1, 0, 1, i64::MAX].map(Scalar::Instant));
        scalars.extend(["", "\0", "\0\0", "\0a", "\u{1}", "a", "a\0", "a\0b", "a\u{1}", "aa", "b", "\u{7f}", "é", "\u{ffff}", "\u{10ffff}"].map(text));
        scalars.extend([&b""[..], &[0], &[0, 0], &[0, 1], &[0, 0xff], &[1], &[0x7f], &[0x80], &[0xff], &[0xff, 0], &[0xff, 0xff]].map(bytes));
        scalars.extend([i128::MIN, -(1 << 64), -1, 0, 1, 1 << 64, i128::MAX].map(Scalar::Duration));
        scalars
    }

    #[test]
    fn keys_sort_as_their_scalars_whatever_follows_them() {
        let scalars = ascending();
        for (at, left) in scalars.iter().enumerate() {
            for (other, right) in scalars.iter().enumerate() {
                assert_eq!(left.cmp(right), at.cmp(&other), "{left:?} {right:?}");
                let (left_key, right_key) = (encode(left), encode(right));
                assert_eq!(left_key.cmp(&right_key), at.cmp(&other), "{left:?} {right:?}");
                if at < other {
                    let followed = |key: &[u8], next: u8| [key, &[next]].concat();
                    assert!(followed(&left_key, 0xff) < followed(&right_key, 0), "{left:?} {right:?}");
                }
            }
        }
    }

    #[test]
    fn a_key_reads_back_and_leaves_what_follows_it() {
        for scalar in ascending() {
            let mut key = encode(&scalar);
            assert_eq!(decode(&key).as_ref(), Some(&scalar));
            for short in 0..key.len() { assert_eq!(read(&key[..short]), None, "{scalar:?} {short}"); }
            key.extend_from_slice(b"\0rest");
            assert_eq!(read(&key), Some((scalar, &b"\0rest"[..])));
            assert_eq!(decode(&key), None);
        }
    }

    #[test]
    fn every_nan_has_the_one_key_and_reads_back_as_the_quiet_one() {
        for bits in [0x7ff8_0000_0000_0000, 0x7ff0_0000_0000_0001, 0xfff8_0000_0000_0000, 0xffff_ffff_ffff_ffff, 0x7fff_ffff_ffff_ffff] {
            assert_eq!(float(f64::from_bits(bits)), [0xff; 8]);
        }
        assert_eq!(read_float([0xff; 8]).map(f64::to_bits), Some(0x7ff8_0000_0000_0000));
        assert_eq!(encode(&Scalar::Float(-0.0)), [FLOAT, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
        assert_eq!(encode(&Scalar::Float(0.0)), [FLOAT, 0x80, 0, 0, 0, 0, 0, 0, 0]);
        for word in [0, 0xffff_ffff_ffff_fffe, 0xfff0_0000_0000_0001u64] { assert_eq!(read_float(word.to_be_bytes()), None); }
    }

    #[test]
    fn a_decimal_has_one_key_for_all_its_forms_and_reads_back_reduced() {
        for (coefficient, scale) in [
            (0, 9), (1, 0), (100, 0), (100, 1), (100, 2), (100, 3), (-1200, 2), (12_345, 3), (i128::MAX, 0), (i128::MIN, 0), (i128::MIN, 255),
            (10i128.pow(38), 0), (10i128.pow(38), 38), (10i128.pow(38), 255), (-(10i128.pow(37)), 40), (1, 255),
        ] {
            let key = encode(&decimal(coefficient, scale));
            assert!(key.len() <= 25, "{coefficient} {scale}");
            let Some(Scalar::Decimal { coefficient: read, scale: at }) = decode(&key) else { panic!("{coefficient} {scale}") };
            assert_eq!((read, at), decimal_order::reduced(coefficient, scale));
        }
        assert_eq!(encode(&decimal(10, 1)), encode(&decimal(1000, 3)));
        assert_eq!(encode(&decimal(123, 2)), [DECIMAL, POSITIVE, 0x80, 1, 13, 31, 0]);
        assert_eq!(encode(&decimal(-123, 2)), [DECIMAL, NEGATIVE, 0x7f, 0xfe, 0xff - 13, 0xff - 31, 0xff]);
    }

    #[test]
    fn a_key_that_no_scalar_has_is_refused() {
        let refused: &[&[u8]] = &[
            &[], &[0], &[1], &[2], &[11], &[15], &[BOOLEAN, 2], &[TEXT, b'a'], &[TEXT, 0, 2], &[TEXT, 0xff, 0, 1], &[BYTES, 0, 0],
            &[DURATION, 1, 0, 1], &[DECIMAL, 3],
            // No digits, a leading zero, a trailing zero pair, a pair above 99, and a number that leaves the word.
            &[DECIMAL, POSITIVE, 0x80, 1, 0], &[DECIMAL, POSITIVE, 0x80, 1, 2, 0], &[DECIMAL, POSITIVE, 0x80, 1, 11, 1, 0],
            &[DECIMAL, POSITIVE, 0x80, 1, 101, 0], &[DECIMAL, POSITIVE, 0xff, 0xff, 11, 0], &[DECIMAL, POSITIVE, 0, 0, 11, 0],
        ];
        for key in refused { assert_eq!(decode(key), None, "{key:?}"); }
    }

    #[test]
    fn a_payload_without_a_zero_byte_is_borrowed() {
        let (words, plain, zeroed) = (encode(&text("plain")), encode(&bytes(b"plain")), encode(&bytes(b"a\0b")));
        assert!(matches!(decode(&words), Some(Scalar::Text(Cow::Borrowed("plain")))));
        assert!(matches!(decode(&plain), Some(Scalar::Bytes(Cow::Borrowed(b"plain")))));
        assert!(matches!(decode(&zeroed), Some(Scalar::Bytes(Cow::Owned(payload))) if payload == b"a\0b"));
        assert_eq!(zeroed, [BYTES, b'a', 0, 0xff, b'b', 0, 1]);
    }
}
