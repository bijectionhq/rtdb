//! RTDB canonical value hashing (`ValueHash`, Pass H D24).
//!
//! One deterministic hash over RTDB's canonical value encoding; replaces Clojure `hasheq` and
//! duplicated JVM vector hashers.

#[cfg(feature = "arrow")]
use crate::{error::Result, value::Value};

/// A 32-byte digest used by persisted and wire encodings.
pub type Digest = [u8; 32];

/// Passive canonical hasher over bytes and RTDB values.
pub struct ValueHash;

impl ValueHash {
    /// Deterministic 64-bit hash (Sip-free FNV-1a + splitmix64 avalanche) over a byte slice.
    pub fn hash_bytes_64(bytes: &[u8], seed: u64) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325u64 ^ mix64(seed);
        for &byte in bytes {
            h ^= u64::from(byte);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= bytes.len() as u64;
        mix64(h)
    }

    /// Deterministic 32-bit hash over a byte slice.
    pub fn hash_bytes(bytes: &[u8], seed: u32) -> u32 {
        let h = Self::hash_bytes_64(bytes, u64::from(seed));
        ((h >> 32) ^ h) as u32
    }

    /// Deterministic 32-bit hash over UTF-8 text.
    pub fn hash_str(text: &str, seed: u32) -> u32 {
        Self::hash_bytes(text.as_bytes(), seed)
    }

    /// Deterministic pair of independent 32-bit hashes for bloom filters and sketches.
    pub fn hash_pair(bytes: &[u8], first: u32, second: u32) -> (i32, i32) {
        (
            Self::hash_bytes(bytes, first) as i32,
            Self::hash_bytes(bytes, second) as i32,
        )
    }

    /// Deterministic non-negative 32-bit OID derived from a catalog name.
    pub fn catalog_oid(parts: &[&str]) -> i32 {
        let mut h = Self::hash_bytes_64(b"rtdb.catalog.oid", 0);
        for part in parts {
            h = Self::hash_bytes_64(part.as_bytes(), h ^ (part.len() as u64));
        }
        (((h >> 32) ^ h) as i32) & i32::MAX
    }

    /// Canonical 32-bit hash of an RTDB `Value` under `seed`.
    #[cfg(feature = "arrow")]
    pub fn hash_value(value: &Value, seed: u32) -> Result<i32> {
        let h = hash_value_64(value, u64::from(seed))?;
        Ok(((h >> 32) ^ h) as i32)
    }

    /// Canonical 64-bit hash of an RTDB `Value` under `seed`.
    #[cfg(feature = "arrow")]
    pub fn hash_value_64(value: &Value, seed: u64) -> Result<u64> {
        hash_value_64(value, seed)
    }
}

fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(feature = "arrow")]
fn canonical_f64_bits(value: f64) -> u64 {
    if value == 0.0 {
        0.0f64.to_bits()
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

#[cfg(feature = "arrow")]
fn hash_tag(tag: u8, bytes: &[u8], seed: u64) -> u64 {
    let mut h = ValueHash::hash_bytes_64(&[tag], seed);
    h = ValueHash::hash_bytes_64(bytes, h);
    h
}

#[cfg(feature = "arrow")]
fn hash_value_64(value: &Value, seed: u64) -> Result<u64> {
    Ok(match value {
        Value::Undefined | Value::Null => hash_tag(0, &[], seed),
        Value::Bool(b) => hash_tag(1, &[u8::from(*b)], seed),
        Value::I8(v) => hash_tag(2, &i64::from(*v).to_le_bytes(), seed),
        Value::I16(v) => hash_tag(2, &i64::from(*v).to_le_bytes(), seed),
        Value::I32(v) => hash_tag(2, &i64::from(*v).to_le_bytes(), seed),
        Value::I64(v) => hash_tag(2, &v.to_le_bytes(), seed),
        Value::U8(v) => hash_tag(3, &u64::from(*v).to_le_bytes(), seed),
        Value::U16(v) => hash_tag(3, &u64::from(*v).to_le_bytes(), seed),
        Value::U32(v) => hash_tag(3, &u64::from(*v).to_le_bytes(), seed),
        Value::U64(v) => hash_tag(3, &v.to_le_bytes(), seed),
        Value::F16(bits) => hash_tag(
            4,
            &canonical_f64_bits(half::f16::from_bits(*bits).to_f64()).to_le_bytes(),
            seed,
        ),
        Value::F32(v) => hash_tag(4, &canonical_f64_bits(f64::from(*v)).to_le_bytes(), seed),
        Value::F64(v) => hash_tag(4, &canonical_f64_bits(*v).to_le_bytes(), seed),
        Value::Decimal(v) => hash_tag(5, crate::decimal_text::decimal_text(v).as_bytes(), seed),
        Value::Utf8(v) => hash_tag(6, v.as_bytes(), seed),
        Value::Uri(v) => hash_tag(7, v.as_bytes(), seed),
        Value::Keyword(v) => hash_tag(8, v.as_str().as_bytes(), seed),
        Value::Binary(v) | Value::FixedSizeBinary(v) => hash_tag(9, v, seed),
        Value::Uuid(v) => hash_tag(10, v, seed),
        Value::Oid(v) => hash_tag(11, &v.to_le_bytes(), seed),
        Value::RegClass(v) => hash_tag(12, &v.to_le_bytes(), seed),
        Value::RegProc(v) => hash_tag(13, &v.to_le_bytes(), seed),
        Value::Date(v) => hash_tag(14, &v.date().epoch_day().to_le_bytes(), seed),
        Value::DateDay(v) => hash_tag(14, &i64::from(*v).to_le_bytes(), seed),
        Value::DateMilli(v) => hash_tag(14, &v.div_euclid(crate::calendar::MILLIS_PER_DAY).to_le_bytes(), seed),
        Value::Time { value, unit, .. } => {
            let nanos = crate::temporal_text::nanos(*value, *unit);
            hash_tag(15, &nanos.to_le_bytes(), seed)
        }
        Value::Timestamp { value, unit, .. } => {
            let nanos = crate::temporal_text::nanos(*value, *unit);
            hash_tag(16, &nanos.to_le_bytes(), seed)
        }
        Value::Duration { value, unit } => {
            let nanos = crate::temporal_text::nanos(*value, *unit);
            hash_tag(17, &nanos.to_le_bytes(), seed)
        }
        Value::IntervalYearMonth(m) => hash_tag(18, &m.to_le_bytes(), seed),
        Value::IntervalDayTime { days, milliseconds } => {
            let mut buf = [0u8; 8];
            buf[..4].copy_from_slice(&days.to_le_bytes());
            buf[4..].copy_from_slice(&milliseconds.to_le_bytes());
            hash_tag(19, &buf, seed)
        }
        Value::IntervalMonthDayNano { months, days, nanoseconds }
        | Value::IntervalMonthDayMicro { months, days, nanoseconds } => {
            let mut buf = [0u8; 16];
            buf[..4].copy_from_slice(&months.to_le_bytes());
            buf[4..8].copy_from_slice(&days.to_le_bytes());
            buf[8..].copy_from_slice(&nanoseconds.to_le_bytes());
            hash_tag(20, &buf, seed)
        }
        Value::TimestampTzRange { lower, upper } => {
            let mut buf = [0u8; 16];
            buf[..8].copy_from_slice(&lower.to_le_bytes());
            buf[8..].copy_from_slice(&upper.to_le_bytes());
            hash_tag(21, &buf, seed)
        }
        Value::List(list) | Value::FixedSizeList(list) => {
            let mut h = ValueHash::hash_bytes_64(&[22], seed);
            let view = list.view();
            h = ValueHash::hash_bytes_64(&(view.len() as u64).to_le_bytes(), h);
            for item in view.iter() {
                h = mix64(h ^ hash_value_64(item.as_ref(), h)?);
            }
            h
        }
        Value::Set(items) => {
            let mut acc = 0u64;
            for item in items {
                acc = acc.wrapping_add(hash_value_64(item, seed)?);
            }
            hash_tag(23, &acc.to_le_bytes(), seed)
        }
        Value::Struct(fields) => {
            let mut h = ValueHash::hash_bytes_64(&[24], seed);
            for (name, val) in fields.iter() {
                h = ValueHash::hash_bytes_64(name.as_bytes(), h);
                h = mix64(h ^ hash_value_64(val, h)?);
            }
            h
        }
        Value::Map { entries, .. } => {
            let mut h = ValueHash::hash_bytes_64(&[25], seed);
            for (key, val) in entries {
                h = mix64(h ^ hash_value_64(key, h)?);
                h = mix64(h ^ hash_value_64(val, h)?);
            }
            h
        }
    })
}

#[cfg(test)]
mod tests {
    use super::ValueHash;

    #[test]
    fn value_hash_is_deterministic_and_distinct_across_inputs() {
        assert_eq!(ValueHash::hash_bytes(b"rtdb", 0), ValueHash::hash_bytes(b"rtdb", 0));
        assert_ne!(ValueHash::hash_bytes(b"rtdb", 0), ValueHash::hash_bytes(b"rtdb", 1));
        assert_ne!(ValueHash::hash_str("public", 0), ValueHash::hash_str("pg_catalog", 0));
        let oid_public = ValueHash::catalog_oid(&["public"]);
        let oid_pg = ValueHash::catalog_oid(&["pg_catalog"]);
        assert!(oid_public >= 0);
        assert!(oid_pg >= 0);
        assert_ne!(oid_public, oid_pg);
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn canonical_value_hash_normalizes_zero_and_distinguishes_types() {
        use crate::value::Value;
        assert_eq!(
            ValueHash::hash_value(&Value::F64(-0.0), 7).unwrap(),
            ValueHash::hash_value(&Value::F64(0.0), 7).unwrap(),
        );
        assert_eq!(
            ValueHash::hash_value(&Value::I32(42), 7).unwrap(),
            ValueHash::hash_value(&Value::I64(42), 7).unwrap(),
        );
        assert_ne!(
            ValueHash::hash_value(&Value::Utf8("a".into()), 7).unwrap(),
            ValueHash::hash_value(&Value::Uri("a".into()), 7).unwrap(),
        );
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn canonical_value_hash_covers_decimal_f16_date_range_and_lists() {
        use crate::{
            calendar::{CalendarDate, CivilDate, DateUnit},
            decimal_text::DecimalValue,
            value::Value,
        };
        let dec_a = Value::Decimal(DecimalValue::new(1234i128.to_be_bytes().to_vec(), 10, 2, 128).unwrap());
        let dec_b = Value::Decimal(DecimalValue::new(1235i128.to_be_bytes().to_vec(), 10, 2, 128).unwrap());
        assert_ne!(
            ValueHash::hash_value(&dec_a, 7).unwrap(),
            ValueHash::hash_value(&dec_b, 7).unwrap(),
        );
        assert_eq!(
            ValueHash::hash_value(&Value::F16(half::f16::from_f64(-0.0).to_bits()), 7).unwrap(),
            ValueHash::hash_value(&Value::F64(0.0), 7).unwrap(),
        );
        let date = CalendarDate::new(CivilDate::from_ymd(2025, 1, 2).unwrap(), DateUnit::Day);
        assert_eq!(
            ValueHash::hash_value(&Value::Date(date), 7).unwrap(),
            ValueHash::hash_value(&Value::DateDay(date.date().epoch_day() as i32), 7).unwrap(),
        );
        let range = Value::TimestampTzRange { lower: 10, upper: 20 };
        assert_eq!(
            ValueHash::hash_value(&range, 7).unwrap(),
            ValueHash::hash_value(&range, 7).unwrap(),
        );
        let list = Value::list(vec![Value::I32(1), Value::Utf8("x".into())]);
        assert_eq!(
            ValueHash::hash_value(&list, 7).unwrap(),
            ValueHash::hash_value(&Value::FixedSizeList(vec![Value::I64(1), Value::Utf8("x".into())].into()), 7).unwrap(),
        );
    }
}
