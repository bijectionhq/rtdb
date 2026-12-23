//! Bit-exact Gorilla XOR compression of `f64` value streams, a `Float64` fallback codec of `RTDBTS03` blocks.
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

/// The largest leading-zero count the 5-bit field records.
const MAX_LEADING: u32 = 31;

/// Packs bits most significant first.
#[derive(Default)]
struct BitWriter {
    bytes: Vec<u8>,
    /// Bits of the last byte in use, `0` when it is full or absent.
    used: u32,
}

impl BitWriter {
    /// Appends the low `count` bits of `value`, most significant first.
    fn write(&mut self, value: u64, count: u32) {
        debug_assert!(count <= 64 && (count == 64 || value >> count == 0));
        let mut left = count;
        while left > 0 {
            if self.used == 0 { self.bytes.push(0); }
            let free = 8 - self.used;
            let take = free.min(left);
            let chunk = ((value >> (left - take)) & ((1u64 << take) - 1)) as u8;
            if let Some(last) = self.bytes.last_mut() { *last |= chunk << (free - take); }
            self.used = (self.used + take) % 8;
            left -= take;
        }
    }

    fn bit(&mut self, bit: bool) { self.write(u64::from(bit), 1); }
}

/// Reads bits most significant first.
struct BitReader<'a> {
    bytes: &'a [u8],
    /// The position of the next bit.
    at: usize,
}

impl BitReader<'_> {
    fn read(&mut self, count: u32) -> Result<u64> {
        let count = count as usize;
        if self.bytes.len() * 8 - self.at < count { return Err(corrupt("it ends inside a value")); }
        let mut value = 0u64;
        let mut left = count;
        while left > 0 {
            let byte = *self.bytes.get(self.at / 8).ok_or_else(|| corrupt("it ends inside a value"))?;
            let offset = self.at % 8;
            let take = (8 - offset).min(left);
            let chunk = (u64::from(byte) >> (8 - offset - take)) & ((1u64 << take) - 1);
            value = if take == 64 { chunk } else { (value << take) | chunk };
            self.at += take;
            left -= take;
        }
        Ok(value)
    }

    fn bit(&mut self) -> Result<bool> { self.read(1).map(|bit| bit == 1) }

    /// Refuses a nonzero padding bit or a byte after the last value's.
    fn finish(mut self) -> Result<()> {
        if self.bytes.len() > self.at.div_ceil(8) { return Err(corrupt("bytes follow its last value")); }
        let padding = (8 - self.at % 8) % 8;
        if self.read(padding as u32)? != 0 { return Err(corrupt("a padding bit is set")); }
        Ok(())
    }
}

/// The meaningful-bit window the last opened control set: leading and trailing zero counts.
#[derive(Clone, Copy)]
struct Window {
    leading: u32,
    trailing: u32,
}

impl Window {
    fn of(xor: u64) -> Self { Self { leading: xor.leading_zeros().min(MAX_LEADING), trailing: xor.trailing_zeros() } }

    fn fits(self, xor: u64) -> bool {
        let own = Self::of(xor);
        own.leading >= self.leading && own.trailing >= self.trailing
    }

    fn len(self) -> u32 { 64 - self.leading - self.trailing }
}

/// A streaming encoder of one `f64` value stream.
#[derive(Default)]
pub struct XorFloatEncoder {
    out: BitWriter,
    previous: Option<u64>,
    window: Option<Window>,
    count: usize,
}

impl XorFloatEncoder {
    pub fn new() -> Self { Self::default() }

    /// The number of values pushed.
    pub fn len(&self) -> usize { self.count }

    pub fn is_empty(&self) -> bool { self.count == 0 }

    /// Appends `value`, by its bit pattern.
    pub fn push(&mut self, value: f64) { self.push_bits(value.to_bits()); }

    /// Appends the value whose IEEE-754 bit pattern is `bits`.
    pub fn push_bits(&mut self, bits: u64) {
        self.count += 1;
        let Some(previous) = self.previous.replace(bits) else {
            self.out.write(bits, 64);
            return;
        };
        let xor = bits ^ previous;
        if xor == 0 {
            self.out.bit(false);
            return;
        }
        self.out.bit(true);
        match self.window {
            Some(window) if window.fits(xor) => {
                self.out.bit(false);
                self.out.write(xor >> window.trailing, window.len());
            }
            _ => {
                let window = Window::of(xor);
                self.out.bit(true);
                self.out.write(u64::from(window.leading), 5);
                self.out.write(u64::from(window.len() - 1), 6);
                self.out.write(xor >> window.trailing, window.len());
                self.window = Some(window);
            }
        }
    }

    /// The encoded stream.
    pub fn finish(self) -> Vec<u8> { self.out.bytes }
}

/// The encoded stream of `values`.
pub fn encode(values: &[f64]) -> Vec<u8> {
    let mut encoder = XorFloatEncoder::new();
    for &value in values { encoder.push(value); }
    encoder.finish()
}

/// A streaming decoder of `count` values from one encoded stream, yielding each value's bits as they are reached.
pub struct XorFloatDecoder<'a> {
    input: BitReader<'a>,
    left: usize,
    previous: Option<u64>,
    window: Option<Window>,
}

impl<'a> XorFloatDecoder<'a> {
    pub fn new(bytes: &'a [u8], count: usize) -> Self {
        Self { input: BitReader { bytes, at: 0 }, left: count, previous: None, window: None }
    }

    /// The number of values not yet decoded.
    pub fn remaining(&self) -> usize { self.left }

    /// The next value's bits.
    pub fn next_bits(&mut self) -> Result<Option<u64>> {
        if self.left == 0 { return Ok(None); }
        self.left -= 1;
        let bits = match self.previous {
            None => self.input.read(64)?,
            Some(previous) => previous ^ self.next_xor()?,
        };
        self.previous = Some(bits);
        Ok(Some(bits))
    }

    fn next_xor(&mut self) -> Result<u64> {
        if !self.input.bit()? { return Ok(0); }
        if !self.input.bit()? {
            let window = self.window.ok_or_else(|| corrupt("a value reuses a window none opened"))?;
            let xor = self.input.read(window.len())? << window.trailing;
            if xor == 0 { return Err(corrupt("a changed value carries no changed bit")); }
            return Ok(xor);
        }
        let leading = self.input.read(5)? as u32;
        let len = self.input.read(6)? as u32 + 1;
        let trailing = 64u32.checked_sub(leading + len).ok_or_else(|| corrupt("a window is wider than a value"))?;
        let xor = self.input.read(len)? << trailing;
        let window = Window { leading, trailing };
        let own = Window::of(xor);
        if xor == 0 || own.leading != leading || own.trailing != trailing {
            return Err(corrupt("a window's bounds are not its value's"));
        }
        if self.window.is_some_and(|open| open.fits(xor)) { return Err(corrupt("a window opens where the open one fits")); }
        self.window = Some(window);
        Ok(xor)
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.left != 0 { return Err(corrupt("values remain unread")); }
        self.input.finish()
    }

    /// Decodes every remaining value and checks the stream ends after the last.
    pub fn finish_into(mut self, out: &mut Vec<f64>) -> Result<()> {
        out.reserve(self.left);
        while let Some(bits) = self.next_bits()? { out.push(f64::from_bits(bits)); }
        self.input.finish()
    }
}

/// The `count` values of the encoded stream `bytes`; refuses a stream that is not their canonical encoding.
pub fn decode(bytes: &[u8], count: usize) -> Result<Vec<f64>> {
    // A value takes at least one bit, so a count the bytes cannot carry is refused before it is allocated.
    if count.saturating_sub(64).div_ceil(8) > bytes.len() { return Err(corrupt("its value count exceeds its bytes")); }
    let mut out = Vec::new();
    XorFloatDecoder::new(bytes, count).finish_into(&mut out)?;
    Ok(out)
}

fn corrupt(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::XOR_FLOAT_STREAM, format!("A Gorilla XOR float stream is malformed: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bits(values: &[f64]) -> Vec<u64> { values.iter().map(|value| value.to_bits()).collect() }

    fn round_trip(values: &[f64]) -> Vec<u8> {
        let bytes = encode(values);
        assert_eq!(bits(&decode(&bytes, values.len()).unwrap()), bits(values), "every bit pattern survives");
        let mut decoder = XorFloatDecoder::new(&bytes, values.len());
        for &value in values { assert_eq!(decoder.next_bits().unwrap(), Some(value.to_bits())); }
        assert_eq!(decoder.next_bits().unwrap(), None);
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
        assert_eq!(code(decode(&good[..good.len() - 1], values.len())), crate::errors::XOR_FLOAT_STREAM, "a truncated stream");
        assert_eq!(code(decode(&[good.as_slice(), &[0]].concat(), values.len())), crate::errors::XOR_FLOAT_STREAM, "a trailing byte");
        assert_eq!(code(decode(&good, values.len() + 64)), crate::errors::XOR_FLOAT_STREAM, "a count the bytes cannot carry");
        let mut padded = encode(&[1.0, 1.0]);
        *padded.last_mut().unwrap() |= 1;
        assert_eq!(code(decode(&padded, 2)), crate::errors::XOR_FLOAT_STREAM, "a set padding bit");

        let mut reopened = BitWriter::default();
        reopened.write(1.0f64.to_bits(), 64);
        let first = 1.0f64.to_bits() ^ 3.0f64.to_bits();
        let window = Window::of(first);
        for _ in 0..2 {
            reopened.write(0b11, 2);
            reopened.write(u64::from(window.leading), 5);
            reopened.write(u64::from(window.len() - 1), 6);
            reopened.write(first >> window.trailing, window.len());
        }
        assert_eq!(code(decode(&reopened.bytes, 3)), crate::errors::XOR_FLOAT_STREAM, "a window opened where the open one fits");

        let mut loose = BitWriter::default();
        loose.write(0, 64);
        loose.write(0b11, 2);
        loose.write(0, 5);
        loose.write(63, 6);
        loose.write(1, 64);
        assert_eq!(code(decode(&loose.bytes, 2)), crate::errors::XOR_FLOAT_STREAM, "a window wider than its value's bits");
    }
}
