#[path = "float_text_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod float_text_step;
use float_text_step as step;

use std::fmt::Write as _;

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

fn finite(out: &mut String, value: f64, single: Option<f32>) {
    let start = out.len();
    let _ = match single {
        Some(number) => write!(out, "{:?}", number.abs()),
        None => write!(out, "{:?}", value.abs()),
    };
    let mut buffer = [0; 64];
    let (digits, exponent) = significant(&mut buffer, out.split_at(start).1);
    out.truncate(start);
    emit_digits(out, value, single, &digits, exponent);
}

fn emit_digits(out: &mut String, value: f64, single: Option<f32>, digits: &str, exponent: i32) {
    if let Some(place) = step::fixed_place(exponent) {
        fixed(out, digits, place);
    } else if step::round_scientific(digits.len()) {
        rounded(out, value, single);
    } else {
        let (first, rest) = digits.split_at(1);
        let _ = write!(out, "{first}.{rest}E{exponent}");
    }
}

fn separate_power(text: &str) -> (&str, i32) {
    let Some((mantissa, power)) = text.split_once('e') else { return (text, 0) };
    (mantissa, power.parse().unwrap_or(0))
}

fn significant<'a>(buffer: &'a mut [u8; 64], text: &str) -> (std::borrow::Cow<'a, str>, i32) {
    let (mantissa, power) = separate_power(text);
    let dot = mantissa.split_once('.').map_or(mantissa.len(), |(whole, _)| whole.len());
    let (mut digits, leading) = collect_digits(buffer, mantissa);
    while let Some((last, rest)) = digits.split_last() {
        if !step::trim_zero(digits.len(), *last) { break; }
        digits = rest;
    }
    (String::from_utf8_lossy(digits), step::exponent(dot as i32, leading, power))
}

// A shortest binary64 spelling has at most 17 significant decimal digits.
fn collect_digits<'a>(buffer: &'a mut [u8; 64], mantissa: &str) -> (&'a [u8], i32) {
    let mut length = 0;
    let mut leading = 0;
    let retained = mantissa.bytes().filter(|byte| {
        let (keep, zero) = step::digit_action(length, *byte);
        leading += i32::from(zero);
        length += usize::from(keep);
        keep
    });
    for (slot, byte) in buffer.iter_mut().zip(retained) {
        *slot = byte;
    }
    (buffer.split_at(length).0, leading)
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

fn rounded(out: &mut String, value: f64, single: Option<f32>) {
    let _ = match single {
        Some(number) => write!(out, "{:.1E}", number.abs()),
        None => write!(out, "{:.1E}", value.abs()),
    };
}
