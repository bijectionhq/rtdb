use crate::logical::ScalarType;
use serde::{Deserialize, Serialize};
use crate::error::{Anomaly, Result};
use std::{borrow::Cow, fmt};

/// A validated Java decimal spelling with ASCII digits and its signed 32-bit scale.
/// ASCII input is borrowed; normalization retains at most the input's UTF-8 byte length.
#[derive(Debug, PartialEq, Eq)]
pub struct DecimalSpelling<'a> {
    ascii: Cow<'a, str>,
    scale: i32,
}

impl DecimalSpelling<'_> {
    /// Borrows the normalized spelling, including the original ASCII signs, point, and exponent marker.
    pub fn ascii(&self) -> &str { &self.ascii }

    /// Returns fractional digit count minus the signed exponent.
    pub fn scale(&self) -> i32 { self.scale }
}

/// Returns OpenJDK 21's `Character.digit(char, 10)` value.
/// Only Unicode 15.0 BMP decimal digits qualify; supplementary-plane digits return `None`.
pub fn decimal_digit(character: char) -> Option<u8> {
    let code = u32::from(character);
    if character.is_ascii_digit() { return Some(code as u8 - b'0'); }
    // OpenJDK jdk-21+35 src/java.base/share/data/unicodedata/UnicodeData.txt, category Nd.
    const ZEROES: &[u32] = &[
        0x0660, 0x06f0, 0x07c0, 0x0966, 0x09e6, 0x0a66, 0x0ae6, 0x0b66,
        0x0be6, 0x0c66, 0x0ce6, 0x0d66, 0x0de6, 0x0e50, 0x0ed0, 0x0f20,
        0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80, 0x1a90,
        0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620, 0xa8d0, 0xa900, 0xa9d0,
        0xa9f0, 0xaa50, 0xabf0, 0xff10,
    ];
    let digit = code - ZEROES.get(ZEROES.partition_point(|zero| *zero <= code).checked_sub(1)?)?;
    (digit < 10).then_some(digit as u8)
}

/// Returns the Java hexadecimal digit value for a BMP character.
pub fn hexadecimal_digit(character: char) -> Option<u8> {
    match character {
        'a'..='f' => Some(character as u8 - b'a' + 10),
        'A'..='F' => Some(character as u8 - b'A' + 10),
        'ａ'..='ｆ' => Some((u32::from(character) - u32::from('ａ')) as u8 + 10),
        'Ａ'..='Ｆ' => Some((u32::from(character) - u32::from('Ａ')) as u8 + 10),
        _ => decimal_digit(character),
    }
}

/// Normalizes Java decimal digits and validates the coefficient, exponent, and final scale.
/// - ASCII input allocates nothing; other input allocates at most `text.len()` bytes before validation.
///   The caller must include that scratch/retained allocation in its input reservation.
/// - Invalid syntax or a final scale outside signed 32 bits returns `rtdb.value/invalid-decimal`.
pub fn decimal_spelling(text: &str) -> Result<DecimalSpelling<'_>> {
    let ascii = if text.is_ascii() { Cow::Borrowed(text) } else {
        let mut normalized = String::with_capacity(text.len());
        for character in text.chars() {
            if character.is_ascii() { normalized.push(character); }
            else { normalized.push(char::from(b'0' + decimal_digit(character).ok_or_else(invalid)?)); }
        }
        Cow::Owned(normalized)
    };
    let scale = ascii_scale(&ascii)?;
    Ok(DecimalSpelling { ascii, scale })
}

/// Validates a Java decimal spelling and returns its signed 32-bit scale.
/// Unicode normalization has the same allocation contract as `decimal_spelling`.
pub fn decimal_text_scale(text: &str) -> Result<i32> { Ok(decimal_spelling(text)?.scale()) }

fn invalid() -> Anomaly { Anomaly::from_code(crate::errors::INVALID_DECIMAL, "Invalid decimal text or scale") }

fn ascii_scale(text: &str) -> Result<i32> {
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).map_or((unsigned, None), |(mantissa, exponent)| (mantissa, Some(exponent)));
    let (mut point, mut count, mut fraction) = (false, 0usize, 0i64);
    for byte in mantissa.bytes() {
        if byte.is_ascii_digit() { count += 1; if point { fraction = fraction.checked_add(1).ok_or_else(invalid)?; } }
        else if byte == b'.' && !point { point = true; }
        else { return Err(invalid()); }
    }
    if count == 0 { return Err(invalid()); }
    let exponent = if let Some(exponent) = exponent {
        let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) || digits.trim_start_matches('0').len() > 10 { return Err(invalid()); }
        exponent.parse::<i64>().map_err(|_| invalid())?
    } else { 0 };
    i32::try_from(fraction.checked_sub(exponent).ok_or_else(invalid)?).map_err(|_| invalid())
}

/// Parses OpenJDK 21 decimal syntax with a signed 32-bit result scale.
/// BMP decimal digits are normalized; supplementary-plane digits and non-ASCII signs are rejected.
/// Normalization and coefficient allocation are proportional to input bytes and must be reserved by the caller.
pub fn parse_decimal(text: &str) -> Result<bigdecimal::BigDecimal> {
    let invalid = || Anomaly::from_code(crate::errors::INVALID_DECIMAL, "Invalid decimal text or scale");
    let spelling = decimal_spelling(text)?;
    let value = spelling.ascii().parse::<bigdecimal::BigDecimal>().map_err(|_| invalid())?;
    Ok(value)
}

/// Formats the canonical Java BigDecimal representation, including its scale and scientific exponent.
/// The output length is bounded by coefficient digits plus exponent digits, including at i32 scale limits.
pub fn decimal_text(value: &DecimalValue) -> String {
    decimal_parts_text(&num_bigint::BigInt::from_signed_bytes_be(&value.unscaled), value.scale)
}

/// Formats a Java BigDecimal coefficient and signed scale without exponent-sized padding.
/// The caller admits coefficient scratch and the returned text; storage is proportional to coefficient digits.
#[allow(clippy::expect_used, reason = "A `String` takes every write, and a big integer writes at least one digit.")]
pub fn decimal_parts_text(coefficient: &num_bigint::BigInt, scale: i32) -> String {
    let signed = coefficient.to_str_radix(10);
    let mut result = String::new();
    write_decimal_digits(&mut result, signed.trim_start_matches('-'), coefficient.sign() == num_bigint::Sign::Minus, scale)
        .expect("writing to String");
    result
}

pub fn write_decimal_digits(result: &mut impl fmt::Write, digits: &str, negative: bool, scale: i32) -> fmt::Result {
    let adjusted = digits.len() as i64 - 1 - i64::from(scale);
    if negative { result.write_char('-')?; }
    if scale == 0 { return result.write_str(digits); }
    if scale >= 0 && adjusted >= -6 {
        let point = digits.len() as i64 - i64::from(scale);
        if point > 0 {
            let (whole, fraction) = digits.split_at_checked(point as usize).ok_or(fmt::Error)?;
            result.write_str(whole)?;
            result.write_char('.')?;
            result.write_str(fraction)
        } else {
            result.write_str("0.")?;
            for _ in point..0 { result.write_char('0')?; }
            result.write_str(digits)
        }
    } else {
        let (first, rest) = digits.split_at_checked(1).ok_or(fmt::Error)?;
        result.write_str(first)?;
        if !rest.is_empty() {
            result.write_char('.')?;
            result.write_str(rest)?;
        }
        result.write_char('E')?;
        if adjusted >= 0 { result.write_char('+')?; }
        write!(result, "{adjusted}")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecimalValue {
    /// Signed two's-complement coefficient, most significant byte first.
    pub unscaled: Vec<u8>,
    pub precision: i32,
    pub scale: i32,
    pub bit_width: u16,
}

impl DecimalValue {
    /// Preserves raw vector metadata and checks coefficient width; ordinary writes validate precision separately.
    pub fn new(unscaled: Vec<u8>, precision: i32, scale: i32, bit_width: u16) -> Result<Self> {
        ScalarType::Decimal { precision, scale, bit_width }.validate()?;
        if unscaled.len() != usize::from(bit_width / 8) {
            return Err(Anomaly::from_code(crate::errors::INVALID_DECIMAL, "Decimal coefficient width does not match its type"));
        }
        Ok(Self { unscaled, precision, scale, bit_width })
    }
}
