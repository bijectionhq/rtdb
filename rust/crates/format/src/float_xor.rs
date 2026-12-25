//! Bit-exact Gorilla XOR compression of `f64` value streams, a `Float64` fallback codec of `RTDBTS04` blocks.
//!
//! Each value is coded against the one before it by the XOR of their IEEE-754 bit patterns, so a repeated value costs one bit
//! and a slowly varying one costs only the bits that changed. Only bit patterns are compared and stored: `-0.0`, subnormals,
//! infinities and every NaN payload decode to the bits they were encoded from.
//!
//! Stream form, most significant bit first within each byte:
//!
//! * the first value's 64 bits;
//! * for each next value, with `x` the XOR of its bits and the previous value's:
//!   * `0` when `x` is zero;
//!   * `10` and the bits of the current window of `x` when its leading zeros, capped at 31, are at least the window's and its
//!     trailing zeros are at least the window's;
//!   * otherwise `11`, the capped leading zeros of `x` in 5 bits, the length of its meaningful bits less one in 6 bits, and
//!     those bits, which become the window;
//! * zero bits padding the last byte.
//!
//! The encoder takes the window whenever it fits, so the form is canonical: the decoder refuses a stream that opens a window
//! where the current one fits, a window whose bounds are not the value's own, a nonzero padding bit and a trailing byte.

use rtdb_value::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bit_stream;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod value_stream;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_step;
use value_stream::{Misread, read_values, write_values};

/// The encoded stream of `values`.
pub fn encode(values: &[f64]) -> Vec<u8> {
    write_values(&values.iter().map(|value| value.to_bits()).collect::<Vec<_>>())
}

/// The `count` values of the encoded stream `bytes`; refuses a stream that is not their canonical encoding.
pub fn decode(bytes: &[u8], count: usize) -> Result<Vec<f64>> {
    let values = read_values(bytes, count).map_err(misread)?;
    Ok(values.into_iter().map(f64::from_bits).collect())
}

fn reason(why: Misread) -> &'static str {
    match why {
        Misread::Count => "its value count exceeds its bytes",
        Misread::Truncated => "it ends inside a value",
        Misread::Unopened => "a value reuses a window none opened",
        Misread::Unchanged => "a changed value carries no changed bit",
        Misread::Wide => "a window is wider than a value",
        Misread::Loose => "a window is not the one that its value opens",
        Misread::Spare => "bytes follow its last value",
        Misread::Padding => "a padding bit is set",
    }
}

fn misread(why: Misread) -> Anomaly {
    crate::errors::XOR_FLOAT_STREAM.says(format!("A Gorilla XOR float stream is malformed: {}", reason(why)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bits(values: &[f64]) -> Vec<u64> { values.iter().map(|value| value.to_bits()).collect() }

    fn round_trip(values: &[f64]) -> Vec<u8> {
        let bytes = encode(values);
        assert_eq!(bits(&decode(&bytes, values.len()).unwrap()), bits(values), "every bit pattern survives");
        bytes
    }

    fn special() -> Vec<f64> {
        vec![
            0.0, -0.0, 0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -f64::NAN,
            f64::from_bits(0x7ff0_0000_0000_0001), f64::from_bits(0x7ff8_dead_beef_0001), f64::from_bits(0xfff4_0000_0000_0abc),
            f64::MIN_POSITIVE, f64::from_bits(1), f64::from_bits(0x000f_ffff_ffff_ffff), -f64::from_bits(3),
            f64::MAX, f64::MIN, f64::EPSILON, 1.0, -1.0,
        ]
    }

    #[test]
    fn negative_zero_infinities_subnormals_and_nan_payloads_round_trip_bit_exact() {
        round_trip(&special());
        let mut reversed = special();
        reversed.reverse();
        round_trip(&reversed);
        for value in special() { round_trip(&[value]); }
        round_trip(&[]);
    }

    #[test]
    fn constant_smooth_and_random_streams_round_trip_bit_exact() {
        let constant = vec![42.125; 1_000];
        assert_eq!(round_trip(&constant).len(), (64 + 999usize).div_ceil(8), "a repeat costs one bit");
        let smooth: Vec<f64> = (0..5_000).map(|i| 20.0 + f64::from(i / 40) * 0.25).collect();
        round_trip(&smooth);
        let wave: Vec<f64> = (0..5_000).map(|i| (f64::from(i) * 0.001).sin() * 1_000.0).collect();
        round_trip(&wave);
        let mut seed = 0x1234_5678_9abc_def0u64;
        let random: Vec<f64> = (0..5_000).map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            f64::from_bits(seed)
        }).collect();
        let bytes = round_trip(&random);
        assert!(bytes.len() <= 5_000 * 8 + 5_000 * 13 / 8 + 8, "random bits cost at most their control overhead");
    }

    #[test]
    fn a_slowly_stepping_gauge_compresses_far_below_eight_bytes_a_value() {
        let gauge: Vec<f64> = (0..10_000).map(|i| 100.0 + f64::from(i / 25) * 0.5).collect();
        let bytes = round_trip(&gauge);
        let ratio = (gauge.len() * 8) as f64 / bytes.len() as f64;
        assert!(ratio > 20.0, "{ratio:.1}x for a gauge that steps every 25 samples");
        let counter: Vec<f64> = (0..10_000).map(f64::from).collect();
        let ratio = (counter.len() * 8) as f64 / round_trip(&counter).len() as f64;
        assert!(ratio > 2.5, "{ratio:.1}x for an integral counter");
    }

    #[test]
    fn a_malformed_stream_is_refused() {
        let values = [1.5, 1.5, 2.25, -7.0, 1e300];
        let good = encode(&values);
        let code = |result: Result<Vec<f64>>| result.unwrap_err().code;
        assert_eq!(code(decode(&good[..good.len() - 1], values.len())), crate::errors::XOR_FLOAT_STREAM.code(), "a truncated stream");
        assert_eq!(code(decode(&[good.as_slice(), &[0]].concat(), values.len())), crate::errors::XOR_FLOAT_STREAM.code(), "a trailing byte");
        assert_eq!(code(decode(&good, values.len() + 64)), crate::errors::XOR_FLOAT_STREAM.code(), "a count the bytes cannot carry");
        let mut padded = encode(&[1.0, 1.0]);
        *padded.last_mut().unwrap() |= 1;
        assert_eq!(code(decode(&padded, 2)), crate::errors::XOR_FLOAT_STREAM.code(), "a set padding bit");
    }
}
