#[path = "decimal_text_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_text_step;
#[path = "decimal_text_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_text_w29_step;

use crate::logical::ScalarType;
use serde::{Deserialize, Serialize};
use rtdb_value::error::{Anomaly, Result};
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
    if let Some(digit) = decimal_text_step::digit_at(code, 48) { return Some(digit); }
    // OpenJDK jdk-21+35 src/java.base/share/data/unicodedata/UnicodeData.txt, category Nd.
    const ZEROES: &[u32] = &[
        0x0660, 0x06f0, 0x07c0, 0x0966, 0x09e6, 0x0a66, 0x0ae6, 0x0b66,
        0x0be6, 0x0c66, 0x0ce6, 0x0d66, 0x0de6, 0x0e50, 0x0ed0, 0x0f20,
        0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80, 0x1a90,
        0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620, 0xa8d0, 0xa900, 0xa9d0,
        0xa9f0, 0xaa50, 0xabf0, 0xff10,
    ];
    decimal_text_w29_step::digit_among(code, ZEROES)
}

/// Returns the Java hexadecimal digit value for a BMP character.
pub fn hexadecimal_digit(character: char) -> Option<u8> {
    decimal_text_step::hex_letter(u32::from(character)).or_else(|| decimal_digit(character))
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
            else { normalized.push(char::from(decimal_text_w29_step::ascii_digit(decimal_digit(character).ok_or_else(invalid)?))); }
        }
        Cow::Owned(normalized)
    };
    let scale = ascii_scale(&ascii)?;
    Ok(DecimalSpelling { ascii, scale })
}

/// Validates a Java decimal spelling and returns its signed 32-bit scale.
/// Unicode normalization has the same allocation contract as `decimal_spelling`.
pub fn decimal_text_scale(text: &str) -> Result<i32> { Ok(decimal_spelling(text)?.scale()) }

fn invalid() -> Anomaly { Anomaly::from_code(rtdb_value::errors::INVALID_DECIMAL, "Invalid decimal text or scale") }

/// The text behind its sign, if it has one.
fn unsigned(text: &str) -> Result<&str> {
    text.get(decimal_text_w29_step::sign_width(text.as_bytes())..).ok_or_else(invalid)
}

fn ascii_scale(text: &str) -> Result<i32> {
    let unsigned = unsigned(text)?;
    let at = decimal_text_w29_step::exponent_at(unsigned.as_bytes());
    let (mantissa, marked) = unsigned.split_at_checked(at).ok_or_else(invalid)?;
    let fraction = decimal_text_w29_step::fraction_digits(mantissa.as_bytes()).ok_or_else(invalid)?;
    decimal_text_step::scale(fraction, signed_exponent(marked.get(1..))?).ok_or_else(invalid)
}

fn signed_exponent(exponent: Option<&str>) -> Result<i64> {
    let Some(exponent) = exponent else { return Ok(0) };
    let digits = unsigned(exponent)?.as_bytes();
    if !decimal_text_step::valid_exponent(digits.len(), decimal_text_step::numeric(digits), decimal_text_w29_step::significant_digits(digits)) {
        return Err(invalid());
    }
    exponent.parse::<i64>().map_err(|_| invalid())
}

/// Parses OpenJDK 21 decimal syntax with a signed 32-bit result scale.
/// BMP decimal digits are normalized; supplementary-plane digits and non-ASCII signs are rejected.
/// Normalization and coefficient allocation are proportional to input bytes and must be reserved by the caller.
pub fn parse_decimal(text: &str) -> Result<bigdecimal::BigDecimal> {
    let spelling = decimal_spelling(text)?;
    let value = spelling.ascii().parse::<bigdecimal::BigDecimal>().map_err(|_| invalid())?;
    Ok(value)
}

/// The text that Java's `BigDecimal` writes for a decimal spelling.
/// It takes the syntax and the allocation contract of [`parse_decimal`], and the layout of [`decimal_parts_text`].
pub fn canonical_decimal_text(text: &str) -> Result<String> {
    let spelling = decimal_spelling(text)?;
    let value = spelling.ascii().parse::<bigdecimal::BigDecimal>().map_err(|_| invalid())?;
    let (coefficient, _) = value.as_bigint_and_exponent();
    Ok(decimal_parts_text(&coefficient, spelling.scale()))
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
    use decimal_text_step::Layout;
    if negative { result.write_char('-')?; }
    match decimal_text_step::layout(digits.len(), scale) {
        Layout::Integer => result.write_str(digits),
        Layout::Split(point) => {
            let (whole, fraction) = digits.split_at_checked(point).ok_or(fmt::Error)?;
            result.write_str(whole)?;
            result.write_char('.')?;
            result.write_str(fraction)
        }
        Layout::Leading(zeros) => {
            result.write_str("0.")?;
            for _ in 0..zeros { result.write_char('0')?; }
            result.write_str(digits)
        }
        Layout::Scientific(power) => write_scientific(result, digits, power),
    }
}

fn write_scientific(result: &mut impl fmt::Write, digits: &str, adjusted: i128) -> fmt::Result {
    let (first, rest) = digits.split_at_checked(1).ok_or(fmt::Error)?;
    result.write_str(first)?;
    if !rest.is_empty() {
        result.write_char('.')?;
        result.write_str(rest)?;
    }
    result.write_char('E')?;
    if decimal_text_step::plus_sign(adjusted) { result.write_char('+')?; }
    write!(result, "{adjusted}")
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
        if !decimal_text_step::fits_width(unscaled.len(), bit_width) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_DECIMAL, "Decimal coefficient width does not match its type"));
        }
        Ok(Self { unscaled, precision, scale, bit_width })
    }
}

#[cfg(test)]
mod tests {
    use super::canonical_decimal_text;

    #[test]
    fn a_decimal_spelling_is_written_as_java_writes_it() {
        for (written, canonical) in [
            ("1.00", "1.00"), ("+012", "12"), ("-0.50", "-0.50"), ("0.00", "0.00"), ("1E+9", "1E+9"), ("-12e3", "-1.2E+4"),
            ("0.000001", "0.000001"), ("0.0000001", "1E-7"), ("12.5e-1", "1.25"),
        ] {
            assert_eq!(canonical_decimal_text(written).unwrap(), canonical, "{written}");
        }
        assert!(canonical_decimal_text("1e").is_err());
        assert!(canonical_decimal_text("1e-2147483648").is_err());
    }
}
