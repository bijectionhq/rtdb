#[path = "float_text_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod float_text_step;
use float_text_step as step;

use std::{fmt::Write as _, io::Write as _};

/// Uses fixed notation for decimal exponents -3 through 6 and scientific notation elsewhere.
/// Preserves signed zero and uses `NaN`, `Infinity`, and `-Infinity` for non-finite values.
pub fn java_f64_text(value: f64) -> String {
    let mut text = String::new();
    write_java_float(&mut text, value, None);
    text
}

/// Formats a single-precision value without widening its shortest decimal spelling.
pub fn java_f32_text(value: f32) -> String {
    let mut text = String::new();
    write_java_float(&mut text, f64::from(value), Some(value));
    text
}

pub fn write_java_float(out: &mut String, value: f64, single: Option<f32>) {
    if step::minus(value.is_sign_negative(), value.is_nan()) { out.push('-'); }
    if value.is_nan() { out.push_str("NaN"); }
    else if value.is_infinite() { out.push_str("Infinity"); }
    else if value == 0.0 { out.push_str("0.0"); }
    else { finite(out, value, single); }
}

#[allow(clippy::expect_used, clippy::indexing_slicing, reason = "The unused suffix gives the length of the ASCII float spelling.")]
fn finite(out: &mut String, value: f64, single: Option<f32>) {
    let mut buffer = [0; 64];
    let mut dst = buffer.as_mut_slice();
    match single {
        Some(value) => write!(dst, "{:?}", value.abs()),
        None => write!(dst, "{:?}", value.abs()),
    }.expect("float debug text fits");
    let length = 64 - dst.len();
    let text = str::from_utf8(&buffer[..length]).expect("float debug text is ASCII");
    let (mantissa, power) = text.split_once('e').map_or((text, 0), |(mantissa, power)| (mantissa, power.parse::<i32>().unwrap_or(0)));
    let mut buffer = [0; 64];
    let (digits, exponent) = significant(&mut buffer, mantissa, power);
    if let Some(place) = step::fixed_place(exponent) {
        fixed(out, digits, place);
    } else if step::round_scientific(digits.len()) {
        rounded(out, value, single);
    } else {
        write!(out, "{}.{}E{exponent}", &digits[..1], &digits[1..]).expect("writing to String");
    }
}

#[allow(clippy::expect_used, clippy::indexing_slicing, reason = "The mantissa is a substring of the 64-byte ASCII spelling.")]
fn significant<'a>(digits: &'a mut [u8; 64], mantissa: &str, power: i32) -> (&'a str, i32) {
    let dot = mantissa.split_once('.').map_or(mantissa.len(), |(whole, _)| whole.len());
    let mut length = 0;
    let mut leading = 0;
    for byte in mantissa.bytes().filter(|&byte| step::digit(byte)) {
        if step::leading_zero(length, byte) { leading += 1; continue; }
        digits[length] = byte;
        length += 1;
    }
    while length > 0 && step::trim_zero(length, digits[length - 1]) { length -= 1; }
    let digits = str::from_utf8(&digits[..length]).expect("float digits are ASCII");
    (digits, step::exponent(dot as i32, leading, power))
}

fn fixed(out: &mut String, digits: &str, place: i32) {
    if let Some(n) = step::leading_padding(place) {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', n));
        out.push_str(digits);
    } else if let Some(n) = step::trailing_padding(place as usize, digits.len()) {
        out.push_str(digits);
        out.extend(std::iter::repeat_n('0', n));
        out.push_str(".0");
    } else {
        let (integer, fraction) = digits.split_at(place as usize);
        out.push_str(integer);
        out.push('.');
        out.push_str(fraction);
    }
}

#[allow(clippy::expect_used, clippy::indexing_slicing, reason = "Scientific format includes an integer exponent and fits the ASCII buffer.")]
fn rounded(out: &mut String, value: f64, single: Option<f32>) {
    let mut buffer = [0; 64];
    let mut dst = buffer.as_mut_slice();
    match single {
        Some(value) => write!(dst, "{:.1e}", value.abs()),
        None => write!(dst, "{:.1e}", value.abs()),
    }.expect("rounded float text fits");
    let length = 64 - dst.len();
    let precise = str::from_utf8(&buffer[..length]).expect("rounded float text is ASCII");
    let (mantissa, power) = precise.split_once('e').expect("scientific format contains exponent");
    let power: i32 = power.parse().expect("scientific exponent is an integer");
    write!(out, "{mantissa}E{power}").expect("writing to String");
}
