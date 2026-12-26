use arrow_schema::{DataType, Field};
use crate::error::{Anomaly, Result};

#[path = "decimal_arrow_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_arrow_step;
use decimal_arrow_step as step;

pub use crate::decimal_storage::{decimal_storage_precision, decimal_storage_scale};

/// Reserved native field metadata; external Arrow schemas must reject this key on ingress.
pub const INTERNAL_DECIMAL_SCALE_KEY: &str = "rtdb:internal:decimal-scale-i32";
/// Reserved native field metadata; external Arrow schemas must reject this key on ingress.
pub const INTERNAL_DECIMAL_PRECISION_KEY: &str = "rtdb:internal:decimal-precision-i32";

/// Logical decimal metadata; signed precision and scale do not constrain the physical coefficient until an ordinary write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecimalParameters { pub precision: i32, pub scale: i32, pub bit_width: u16 }

/// Reads physical storage parameters, including dictionary values; logical annotations are read by `decimal_field_parameters`.
pub fn decimal_parameters(data_type: &DataType) -> Option<(u8, i8, u16)> {
    match data_type {
        DataType::Decimal32(p, s) => Some((*p, *s, 32)),
        DataType::Decimal64(p, s) => Some((*p, *s, 64)),
        DataType::Decimal128(p, s) => Some((*p, *s, 128)),
        DataType::Decimal256(p, s) => Some((*p, *s, 256)),
        DataType::Dictionary(_, value) => decimal_parameters(value),
        _ => None,
    }
}

/// Reads signed logical decimal parameters and checks their physical carriers and canonical annotations.
pub fn decimal_field_parameters(field: &Field) -> Result<Option<DecimalParameters>> {
    let precision = field.metadata().get(INTERNAL_DECIMAL_PRECISION_KEY);
    let scale = field.metadata().get(INTERNAL_DECIMAL_SCALE_KEY);
    let storage = decimal_parameters(field.data_type());
    if step::is_stray(storage.is_some(), precision.is_some(), scale.is_some()) {
        return Err(invalid("Decimal annotation requires decimal storage"));
    }
    let Some((stored_precision, stored_scale, bit_width)) = storage else { return Ok(None); };
    Ok(Some(DecimalParameters {
        precision: annotated(precision, i32::from(stored_precision), step::fits_precision)?,
        scale: annotated(scale, i32::from(stored_scale), step::fits_scale)?,
        bit_width,
    }))
}

/// The annotated value, or the stored one where there is no annotation. `narrow` says that the carrier holds a value itself.
fn annotated(value: Option<&String>, stored: i32, narrow: fn(i32) -> bool) -> Result<i32> {
    let Some(value) = value else { return Ok(stored); };
    let parsed = value.parse::<i32>().map_err(|_| invalid("Invalid full-width decimal parameter"))?;
    if !step::settles(narrow(parsed), stored, step::is_canonical(value.as_bytes(), parsed == 0)) {
        return Err(invalid("Decimal annotation disagrees with its carrier"));
    }
    Ok(parsed)
}

/// Reads the true scale of a native field, validating both logical decimal parameters.
pub fn decimal_scale(field: &Field) -> Result<Option<i32>> { Ok(decimal_field_parameters(field)?.map(|parameters| parameters.scale)) }

/// Attaches logical parameters after the caller has established matching physical decimal storage.
pub fn with_decimal_parameters(mut field: Field, parameters: DecimalParameters) -> Result<Field> {
    let (precision, scale) = (decimal_storage_precision(parameters.precision), decimal_storage_scale(parameters.scale));
    if !step::carries(decimal_parameters(field.data_type()), precision, scale, parameters.bit_width) {
        return Err(invalid("Decimal storage disagrees with its logical parameters"));
    }
    let mut metadata = field.metadata().clone();
    metadata.remove(INTERNAL_DECIMAL_SCALE_KEY);
    metadata.remove(INTERNAL_DECIMAL_PRECISION_KEY);
    if !step::fits_scale(parameters.scale) { metadata.insert(INTERNAL_DECIMAL_SCALE_KEY.into(), parameters.scale.to_string()); }
    if !step::fits_precision(parameters.precision) { metadata.insert(INTERNAL_DECIMAL_PRECISION_KEY.into(), parameters.precision.to_string()); }
    field.set_metadata(metadata);
    Ok(field)
}

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::DECIMAL_METADATA, message) }


pub fn decimal_coefficient_display(coefficient: [u8; 32], scale: i32) -> impl std::fmt::Display {
    DecimalCoefficient { coefficient, scale }
}

struct DecimalCoefficient {
    coefficient: [u8; 32],
    scale: i32,
}

impl std::fmt::Display for DecimalCoefficient {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let coefficient = arrow_buffer::i256::from_be_bytes(self.coefficient);
        let negative = coefficient < arrow_buffer::i256::ZERO;
        let mut digits = [0u8; 77];
        let start = spell_digits(coefficient, &mut digits).ok_or(std::fmt::Error)?;
        let digits = digits.get(start..).and_then(|digits| std::str::from_utf8(digits).ok()).ok_or(std::fmt::Error)?;
        crate::decimal_text::write_decimal_digits(out, digits, negative, self.scale)
    }
}

/// Writes the digits of a coefficient at the end of `digits`, 18 at a time, and answers where they begin.
fn spell_digits(mut coefficient: arrow_buffer::i256, digits: &mut [u8; 77]) -> Option<usize> {
    let divisor = arrow_buffer::i256::from(1_000_000_000_000_000_000i64);
    let mut start = digits.len();
    loop {
        let quotient = coefficient / divisor;
        let last = quotient == arrow_buffer::i256::ZERO;
        let chunk = (coefficient - quotient * divisor).as_i128().unsigned_abs();
        start = step::spell_chunk(digits, start, chunk, last)?;
        if last { return Some(start); }
        coefficient = quotient;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wave4_decimal_annotations_keep_their_canonical_spellings() {
        for (text, expected) in [("-200", Some(-200)), ("200", Some(200)), ("+200", None), ("0200", None),
            ("-0200", None), ("-2147483648", Some(i32::MIN)), ("2147483647", Some(i32::MAX))] {
            let field = Field::new("value", DataType::Decimal128(10, 1), false)
                .with_metadata([(INTERNAL_DECIMAL_SCALE_KEY.into(), text.into())].into());
            match expected {
                Some(scale) => assert_eq!(decimal_scale(&field).unwrap(), Some(scale)),
                None => assert_eq!(decimal_scale(&field).unwrap_err().code.name, "rtdb/decimal-metadata"),
            }
        }
    }

    #[test]
    fn writing_a_chunk_preserves_both_neighbours_and_needs_room_for_every_inner_zero() {
        let mut digits = [b'#'; 77];
        assert_eq!(step::spell_chunk(&mut digits, 20, 37, false), Some(2));
        assert_eq!(digits.get(..20), Some(b"##000000000000000037".as_slice()));
        assert_eq!(step::spell_chunk(&mut digits, 2, 0, true), Some(1));
        assert_eq!(digits.get(..20), Some(b"#0000000000000000037".as_slice()));
        assert_eq!(step::spell_chunk(&mut digits, 1, 0, false), None);
        assert_eq!(digits.get(..20), Some(b"00000000000000000037".as_slice()));
        assert!(digits.iter().skip(20).all(|&b| b == b'#'));
    }

    #[test]
    fn a_coefficient_keeps_the_zeros_inside_its_chunks() {
        for value in [0, 7, -10, 1_000_000_000_000_000_000, -1_000_000_000_000_000_007, i128::MAX, i128::MIN] {
            let coefficient = arrow_buffer::i256::from_i128(value).to_be_bytes();
            assert_eq!(decimal_coefficient_display(coefficient, 0).to_string(), value.to_string());
        }
    }
}
