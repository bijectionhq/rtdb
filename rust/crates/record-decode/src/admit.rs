//! Exact value-admission primitives shared across Kafka decoders, `rtdb-pg-codec`, and `Mirror`
//! `RowTransform` casts (Pass F §3.3, D4, I10-04, I10-27).
//!
//! Every conversion either succeeds exactly or returns a typed [`Refusal`]:
//! - Integer narrowing goes strictly through `TryFrom` (no `as i8`, no `unwrap_or(0)`).
//! - Floating-point narrowing rejects NaN/Inf overflow to non-finite.
//! - Decimals fit exact precision and scale into 128-bit or 256-bit two's-complement width.
//! - Text decoding via closed WHATWG charsets rejects malformed byte sequences (no `'?'`, no U+FFFD).
//! - Timestamps reject sub-microsecond truncation and overflow.

use std::str::FromStr;

use bigdecimal::BigDecimal;
use encoding_rs::Encoding;
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use rtdb_source_state::{Charset, RefusalCode};
use rtdb_value::{
    decimal_text::DecimalValue,
    logical::TimeUnit,
    timestamp::Timestamp,
    value::Value,
};

use crate::Refusal;

pub fn admit_i8(value: i64) -> Result<i8, Refusal> {
    i8::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} overflows i8")))
}

pub fn admit_i16(value: i64) -> Result<i16, Refusal> {
    i16::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} overflows i16")))
}

pub fn admit_i32(value: i64) -> Result<i32, Refusal> {
    i32::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} overflows i32")))
}

pub fn admit_i64_from_i128(value: i128) -> Result<i64, Refusal> {
    i64::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} overflows i64")))
}

pub fn admit_i64_from_u64(value: u64) -> Result<i64, Refusal> {
    i64::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} overflows i64")))
}

pub fn admit_u8(value: u64) -> Result<u8, Refusal> {
    u8::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} overflows u8")))
}

pub fn admit_u16(value: u64) -> Result<u16, Refusal> {
    u16::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} overflows u16")))
}

pub fn admit_u32(value: u64) -> Result<u32, Refusal> {
    u32::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} overflows u32")))
}

pub fn admit_u64_from_i64(value: i64) -> Result<u64, Refusal> {
    u64::try_from(value).map_err(|_| Refusal::new(RefusalCode::Overflow, format!("{value} is negative for u64")))
}

/// Admits an exact integer from an `f64`, refusing NaN, Inf, fractional parts, and out-of-range
/// magnitudes where IEEE-754 doubles lose unit precision (`|v| > 2^53`).
pub fn admit_f64_to_i64(value: f64) -> Result<i64, Refusal> {
    if !value.is_finite() {
        return Err(Refusal::new(RefusalCode::Overflow, format!("Non-finite float {value} cannot convert to i64")));
    }
    if value.fract() != 0.0 {
        return Err(Refusal::new(RefusalCode::PrecisionLoss, format!("Fractional float {value} cannot convert exactly to i64")));
    }
    // Exact integer range of IEEE-754 f64 is [-2^53, 2^53].
    const MAX_EXACT: f64 = 9_007_199_254_740_992.0; // 2^53
    if !(-MAX_EXACT..=MAX_EXACT).contains(&value) {
        return Err(Refusal::new(RefusalCode::PrecisionLoss, format!("Float {value} exceeds exact i64 precision")));
    }
    Ok(value as i64)
}

/// Narrows `f64` to `f32`, refusing finite values that overflow to `f32::INFINITY` or `-f32::INFINITY`.
pub fn admit_f64_to_f32(value: f64) -> Result<f32, Refusal> {
    let narrowed = value as f32;
    if value.is_finite() && !narrowed.is_finite() {
        return Err(Refusal::new(RefusalCode::Overflow, format!("Float {value} overflows f32")));
    }
    Ok(narrowed)
}

/// Strict UTF-8 text admission: rejects any invalid UTF-8 sequence without replacement.
pub fn admit_utf8(bytes: &[u8]) -> Result<String, Refusal> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|e| Refusal::new(RefusalCode::InvalidUtf8, format!("Invalid UTF-8: {e}")))
}

/// Strict closed-WHATWG charset decoding via `encoding_rs` immutable tables.
/// Refuses any unmappable or malformed byte sequence without inserting `'?'` or U+FFFD (I10-01, I10-04).
pub fn admit_charset(bytes: &[u8], charset: Charset) -> Result<String, Refusal> {
    if charset == Charset::Utf8 {
        return admit_utf8(bytes);
    }
    let encoding = encoding_for(charset);
    encoding
        .decode_without_bom_handling_and_without_replacement(bytes)
        .map(|cow| cow.into_owned())
        .ok_or_else(|| {
            Refusal::new(
                RefusalCode::InvalidCharset,
                format!("Byte sequence is not valid {}", charset.whatwg_name()),
            )
        })
}

pub fn encoding_for(charset: Charset) -> &'static Encoding {
    match charset {
        Charset::Utf8 => encoding_rs::UTF_8,
        Charset::Ibm866 => encoding_rs::IBM866,
        Charset::Iso88592 => encoding_rs::ISO_8859_2,
        Charset::Iso88593 => encoding_rs::ISO_8859_3,
        Charset::Iso88594 => encoding_rs::ISO_8859_4,
        Charset::Iso88595 => encoding_rs::ISO_8859_5,
        Charset::Iso88596 => encoding_rs::ISO_8859_6,
        Charset::Iso88597 => encoding_rs::ISO_8859_7,
        Charset::Iso88598 => encoding_rs::ISO_8859_8,
        Charset::Iso88598I => encoding_rs::ISO_8859_8_I,
        Charset::Iso885910 => encoding_rs::ISO_8859_10,
        Charset::Iso885913 => encoding_rs::ISO_8859_13,
        Charset::Iso885914 => encoding_rs::ISO_8859_14,
        Charset::Iso885915 => encoding_rs::ISO_8859_15,
        Charset::Iso885916 => encoding_rs::ISO_8859_16,
        Charset::Koi8R => encoding_rs::KOI8_R,
        Charset::Koi8U => encoding_rs::KOI8_U,
        Charset::Macintosh => encoding_rs::MACINTOSH,
        Charset::Windows874 => encoding_rs::WINDOWS_874,
        Charset::Windows1250 => encoding_rs::WINDOWS_1250,
        Charset::Windows1251 => encoding_rs::WINDOWS_1251,
        Charset::Windows1252 => encoding_rs::WINDOWS_1252,
        Charset::Windows1253 => encoding_rs::WINDOWS_1253,
        Charset::Windows1254 => encoding_rs::WINDOWS_1254,
        Charset::Windows1255 => encoding_rs::WINDOWS_1255,
        Charset::Windows1256 => encoding_rs::WINDOWS_1256,
        Charset::Windows1257 => encoding_rs::WINDOWS_1257,
        Charset::Windows1258 => encoding_rs::WINDOWS_1258,
        Charset::XMacCyrillic => encoding_rs::X_MAC_CYRILLIC,
        Charset::Gbk => encoding_rs::GBK,
        Charset::Gb18030 => encoding_rs::GB18030,
        Charset::Big5 => encoding_rs::BIG5,
        Charset::EucJp => encoding_rs::EUC_JP,
        Charset::Iso2022Jp => encoding_rs::ISO_2022_JP,
        Charset::ShiftJis => encoding_rs::SHIFT_JIS,
        Charset::EucKr => encoding_rs::EUC_KR,
        Charset::Utf16Be => encoding_rs::UTF_16BE,
        Charset::Utf16Le => encoding_rs::UTF_16LE,
    }
}

/// Admits an exact decimal from signed two's-complement big-endian unscaled bytes and declared
/// `(precision, scale)` into RTDB's `DecimalValue` (128-bit for precision <= 38, 256-bit for <= 76).
pub fn admit_decimal_bytes_be(
    unscaled_be: &[u8],
    precision: Option<i32>,
    scale: i32,
) -> Result<DecimalValue, Refusal> {
    if unscaled_be.is_empty() {
        return Err(Refusal::new(RefusalCode::InvalidDecimal, "Empty decimal byte payload"));
    }
    let coeff = BigInt::from_signed_bytes_be(unscaled_be);
    admit_decimal_bigint(&coeff, precision, scale)
}

/// Admits an exact decimal from ASCII decimal text (e.g. `"123.45"`, `"-0.001"`, `"1.5E+3"`).
pub fn admit_decimal_str(text: &str, expected_scale: Option<i32>) -> Result<DecimalValue, Refusal> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(Refusal::new(RefusalCode::InvalidDecimal, "Empty decimal string"));
    }
    let bd = BigDecimal::from_str(trimmed)
        .map_err(|e| Refusal::new(RefusalCode::InvalidDecimal, format!("Invalid decimal {trimmed:?}: {e}")))?;
    let (mut coeff, raw_scale) = bd.into_bigint_and_exponent();
    let mut scale = i32::try_from(raw_scale)
        .map_err(|_| Refusal::new(RefusalCode::Overflow, format!("Decimal scale {raw_scale} overflows i32")))?;
    if let Some(target_scale) = expected_scale {
        if scale > target_scale {
            return Err(Refusal::new(
                RefusalCode::PrecisionLoss,
                format!("Decimal scale {scale} exceeds target scale {target_scale}"),
            ));
        }
        let diff = u32::try_from(target_scale - scale)
            .map_err(|_| Refusal::new(RefusalCode::Overflow, "Decimal scale adjustment overflow"))?;
        coeff *= BigInt::from(10u8).pow(diff);
        scale = target_scale;
    }
    admit_decimal_bigint(&coeff, None, scale)
}

pub fn admit_decimal_bigint(
    coeff: &BigInt,
    declared_precision: Option<i32>,
    scale: i32,
) -> Result<DecimalValue, Refusal> {
    let digits = coeff.magnitude().to_str_radix(10).len();
    let needed_digits = i32::try_from(digits).map_err(|_| {
        Refusal::new(RefusalCode::Overflow, "Decimal coefficient exceeds supported digit count")
    })?;
    let precision = match declared_precision {
        Some(p) => {
            if p <= 0 || needed_digits > p {
                return Err(Refusal::new(
                    RefusalCode::Overflow,
                    format!("Decimal coefficient ({needed_digits} digits) exceeds declared precision {p}"),
                ));
            }
            p
        }
        None => needed_digits.max(scale.max(0)).max(1),
    };
    let (bit_width, byte_width): (u16, usize) = if precision <= 38 {
        (128, 16)
    } else if precision <= 76 {
        (256, 32)
    } else {
        return Err(Refusal::new(
            RefusalCode::Overflow,
            format!("Decimal precision {precision} exceeds maximum 76"),
        ));
    };
    let raw = coeff.to_signed_bytes_be();
    if raw.len() > byte_width {
        return Err(Refusal::new(
            RefusalCode::Overflow,
            format!("Decimal coefficient requires {} bytes, exceeding {byte_width}-byte width", raw.len()),
        ));
    }
    let sign_pad = if coeff.sign() == num_bigint::Sign::Minus { 0xff } else { 0x00 };
    let mut padded = vec![sign_pad; byte_width];
    padded[byte_width - raw.len()..].copy_from_slice(&raw);
    DecimalValue::new(padded, precision, scale, bit_width)
        .map_err(|e| Refusal::new(RefusalCode::InvalidDecimal, format!("Invalid decimal metadata: {e}")))
}

/// Admits epoch milliseconds into a UTC `Timestamp` (microseconds) with overflow check.
pub fn admit_epoch_millis(millis: i64) -> Result<Timestamp, Refusal> {
    let micros = millis.checked_mul(1_000).ok_or_else(|| {
        Refusal::new(RefusalCode::Overflow, format!("Timestamp millis {millis} overflows microseconds"))
    })?;
    admit_epoch_micros(micros)
}

/// Admits epoch microseconds into `Timestamp`, refusing the reserved extrema (`i64::MIN`, `i64::MAX`).
pub fn admit_epoch_micros(micros: i64) -> Result<Timestamp, Refusal> {
    if micros == i64::MIN || micros == i64::MAX {
        return Err(Refusal::new(
            RefusalCode::Overflow,
            format!("Timestamp micros {micros} collides with reserved unbounded extremum"),
        ));
    }
    Ok(Timestamp(micros))
}

/// Admits epoch nanoseconds into `Timestamp` ONLY if exact (no sub-microsecond truncation).
pub fn admit_epoch_nanos_exact(nanos: i128) -> Result<Timestamp, Refusal> {
    if nanos % 1_000 != 0 {
        return Err(Refusal::new(
            RefusalCode::PrecisionLoss,
            format!("Timestamp nanos {nanos} has sub-microsecond precision"),
        ));
    }
    let micros = i64::try_from(nanos / 1_000).map_err(|_| {
        Refusal::new(RefusalCode::Overflow, format!("Timestamp nanos {nanos} overflows i64 micros"))
    })?;
    admit_epoch_micros(micros)
}

/// Admits a `Value::Timestamp` in microseconds with UTC timezone.
pub fn admit_utc_timestamp_value(ts: Timestamp) -> Value {
    Value::Timestamp {
        value: ts.0,
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    }
}

/// Admits a `BigInt` strictly into `i64`.
pub fn admit_bigint_to_i64(value: &BigInt) -> Result<i64, Refusal> {
    value
        .to_i64()
        .ok_or_else(|| Refusal::new(RefusalCode::Overflow, format!("Integer {value} overflows i64")))
}

/// Admits a UUID from 16 raw bytes or canonical hyphenated/hex string.
pub fn admit_uuid_str(text: &str) -> Result<[u8; 16], Refusal> {
    uuid::Uuid::parse_str(text)
        .map(|u| *u.as_bytes())
        .map_err(|e| Refusal::new(RefusalCode::InvalidField, format!("Invalid UUID {text:?}: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn narrowing_uses_try_from_and_refuses_overflow() {
        assert_eq!(admit_i8(127).unwrap(), 127);
        assert_eq!(admit_i8(-128).unwrap(), -128);
        assert_eq!(admit_i8(128).unwrap_err().code, RefusalCode::Overflow);
        assert_eq!(admit_i16(i64::from(i16::MAX) + 1).unwrap_err().code, RefusalCode::Overflow);
        assert_eq!(admit_i32(i64::from(i32::MAX) + 1).unwrap_err().code, RefusalCode::Overflow);
        assert_eq!(admit_u8(256).unwrap_err().code, RefusalCode::Overflow);
        assert_eq!(admit_u64_from_i64(-1).unwrap_err().code, RefusalCode::Overflow);
        assert_eq!(admit_f64_to_i64(1.5).unwrap_err().code, RefusalCode::PrecisionLoss);
        assert_eq!(admit_f64_to_i64(f64::NAN).unwrap_err().code, RefusalCode::Overflow);
        assert_eq!(admit_f64_to_i64(42.0).unwrap(), 42);
        assert_eq!(admit_f64_to_f32(1e300).unwrap_err().code, RefusalCode::Overflow);
    }

    #[test]
    fn strict_charset_decoding_refuses_malformed_bytes_without_replacement() {
        assert_eq!(admit_charset(b"hello", Charset::Utf8).unwrap(), "hello");
        assert_eq!(admit_charset(&[0xff, 0xfe], Charset::Utf8).unwrap_err().code, RefusalCode::InvalidUtf8);
        // Valid Shift_JIS for "あ" (0x82 0xA0) vs invalid lone lead byte 0x82.
        assert_eq!(admit_charset(&[0x82, 0xa0], Charset::ShiftJis).unwrap(), "あ");
        assert_eq!(admit_charset(&[0x82], Charset::ShiftJis).unwrap_err().code, RefusalCode::InvalidCharset);
    }

    #[test]
    fn exact_decimal_and_timestamp_admission_refuse_loss_and_overflow() {
        let dec = admit_decimal_str("123.45", Some(2)).unwrap();
        assert_eq!(dec.scale, 2);
        assert_eq!(dec.bit_width, 128);
        assert_eq!(admit_decimal_str("123.456", Some(2)).unwrap_err().code, RefusalCode::PrecisionLoss);
        assert_eq!(admit_decimal_str("NaN", None).unwrap_err().code, RefusalCode::InvalidDecimal);

        assert_eq!(admit_epoch_millis(1_000).unwrap(), Timestamp(1_000_000));
        assert_eq!(admit_epoch_millis(i64::MAX).unwrap_err().code, RefusalCode::Overflow);
        assert_eq!(admit_epoch_nanos_exact(1_000_000).unwrap(), Timestamp(1_000));
        assert_eq!(admit_epoch_nanos_exact(1_000_001).unwrap_err().code, RefusalCode::PrecisionLoss);
        assert_eq!(admit_epoch_micros(i64::MAX).unwrap_err().code, RefusalCode::Overflow);
    }
}
