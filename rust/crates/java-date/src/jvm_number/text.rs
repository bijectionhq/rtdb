use rtdb_value::decimal_text::write_decimal_digits;
use std::fmt;
#[cfg(feature = "arrow")]
use std::fmt::Write as _;
#[cfg(feature = "arrow")]
use arrow_buffer::i256;

#[cfg(feature = "arrow")]
pub fn decimal_coefficient_display(coefficient: [u8; 32], scale: i32) -> impl fmt::Display {
    DecimalCoefficient { coefficient, scale }
}

#[cfg(feature = "arrow")]
pub fn write_decimal_coefficient(out: &mut String, coefficient: [u8; 32], scale: i32) {
    write!(out, "{}", decimal_coefficient_display(coefficient, scale)).expect("writing to String");
}

#[cfg(feature = "arrow")]
struct DecimalCoefficient {
    coefficient: [u8; 32],
    scale: i32,
}

#[cfg(feature = "arrow")]
impl fmt::Display for DecimalCoefficient {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut coefficient = i256::from_be_bytes(self.coefficient);
        let negative = coefficient < i256::ZERO;
        let mut digits = [0; 77];
        let mut start = digits.len();
        let divisor = i256::from(1_000_000_000_000_000_000i64);
        loop {
            let quotient = coefficient / divisor;
            let mut chunk = (coefficient - quotient * divisor).as_i128().unsigned_abs();
            let end = start;
            loop {
                start -= 1;
                digits[start] = b'0' + (chunk % 10) as u8;
                chunk /= 10;
                if chunk == 0 && (quotient == i256::ZERO || end - start == 18) { break; }
            }
            if quotient == i256::ZERO { break; }
            coefficient = quotient;
        }
        let digits = str::from_utf8(&digits[start..]).expect("coefficient digits are ASCII");
        write_decimal_digits(out, digits, negative, self.scale)
    }
}
