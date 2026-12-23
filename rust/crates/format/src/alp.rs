//! ALP decimal frames with bit-exact exceptions and independent XOR or raw pages.
use crate::{
    float_xor,
    series_pack::{Packed, ROWS, above, apart_of, exceptions_of, open, pack, raised, read, seal, take, width_of},
    timeseries::invalid,
};
use rtdb_value::error::Result;
use std::ops::Range;

const MAGIC: &[u8; 4] = b"ALP1";
const DECIMAL: u8 = 0;
const XOR: u8 = 1;
const RAW: u8 = 2;
const POW: [f64; 19] = [
    1., 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18,
];

#[allow(clippy::indexing_slicing, reason = "A scale holds 18 at most: `choose` tries no more, and `scan` refuses more.")]
fn pow(exponent: u8) -> f64 {
    POW[usize::from(exponent)]
}

#[derive(Clone, Copy)]
struct Scale {
    e: u8,
    f: u8,
}

impl Scale {
    fn restore(self, v: i64) -> f64 {
        v as f64 * pow(self.f) / pow(self.e)
    }

    fn integer(self, v: f64) -> Option<i64> {
        let q = (v * pow(self.e) / pow(self.f)).round();
        if !(-9223372036854775808.0..9223372036854775808.0).contains(&q) {
            return None;
        }
        let x = q as i64;
        (self.restore(x).to_bits() == v.to_bits()).then_some(x)
    }

    fn choose(page: &[f64]) -> Self {
        let mut best = Self { e: 0, f: 0 };
        let mut score = (usize::MAX, u32::MAX);
        for e in 0..=18 {
            for f in 0..=18 {
                let scale = Self { e, f };
                let (mut lo, mut hi) = (i64::MAX, i64::MIN);
                let mut misses = 0;
                let samples = page.len().min(16);
                let spread = (0..samples).filter_map(|i| page.get(i * (page.len() - 1) / (samples - 1).max(1)));
                for &v in spread {
                    if let Some(q) = scale.integer(v) {
                        lo = lo.min(q);
                        hi = hi.max(q);
                    } else {
                        misses += 1;
                    }
                }
                let candidate = (misses, 64 - hi.abs_diff(lo).leading_zeros());
                if candidate < score {
                    score = candidate;
                    best = scale;
                }
                if score == (0, 0) {
                    return best;
                }
            }
        }
        best
    }
}

fn decimal(page: &[f64]) -> Vec<u8> {
    let scale = Scale::choose(page);
    let mut ints = Vec::with_capacity(page.len());
    let mut apart = [None; ROWS];
    let (mut lo, mut hi) = (i64::MAX, i64::MIN);
    for (&v, apart) in page.iter().zip(&mut apart) {
        let integer = scale.integer(v);
        ints.push(integer);
        if let Some(q) = integer {
            lo = lo.min(q);
            hi = hi.max(q);
        } else {
            *apart = Some(v.to_bits());
        }
    }
    let exceptions = exceptions_of(&apart, page.len());
    let width = width_of(hi.abs_diff(lo));
    let mut out = vec![scale.e, scale.f, width, exceptions.len() as u8];
    out.extend_from_slice(&lo.to_le_bytes());
    // An exception keeps its place with a zero code.
    let codes = ints.into_iter().map(|q| q.map_or(0, |q| above(lo, q)));
    pack(&mut out, codes, width);
    for (row, bits) in exceptions {
        out.extend_from_slice(&(row as u16).to_le_bytes());
        out.extend_from_slice(&bits.to_le_bytes());
    }
    out
}

pub struct AlpBlock;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SeriesAggregate {
    pub count: usize,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

impl SeriesAggregate {
    fn merge(&mut self, count: usize, sum: f64, min: f64, max: f64) {
        self.count += count;
        self.sum += sum;
        self.min = self.min.min(min);
        self.max = self.max.max(max);
    }
}

impl AlpBlock {
    pub fn encode(values: &[f64]) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        out.extend_from_slice(&(values.len() as u64).to_le_bytes());
        for page in values.chunks(ROWS) {
            let frame = decimal(page);
            let xor = float_xor::encode(page);
            let raw_len = page.len() * 8;
            let (tag, data) = if frame.len() <= xor.len() && frame.len() <= raw_len {
                (DECIMAL, frame)
            } else if xor.len() < raw_len {
                (XOR, xor)
            } else {
                (RAW, page.iter().flat_map(|x| x.to_le_bytes()).collect())
            };
            out.push(tag);
            out.extend_from_slice(&(data.len() as u16).to_le_bytes());
            out.extend(data);
        }
        seal(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Vec<f64>> {
        let mut values = Vec::new();
        scan(bytes, None, None, |run| run.append(&mut values))?;
        Ok(values)
    }

    pub(crate) fn selected(bytes: &[u8], count: usize, range: Range<usize>) -> Result<Vec<f64>> {
        let mut values = Vec::new();
        scan(bytes, Some(count), Some(range), |run| {
            run.append(&mut values)
        })?;
        Ok(values)
    }

    /// Half-open row range. Empty extrema are +infinity and -infinity.
    /// Matches a decoded left-to-right fold starting at +0.0.
    pub fn aggregate_range(bytes: &[u8], range: Range<usize>) -> Result<SeriesAggregate> {
        Self::aggregate(bytes, range, Sum::Ordered)
    }

    /// Scale once per contiguous integer run. Rounding can differ from an ordered fold.
    pub fn aggregate_range_scaled(bytes: &[u8], range: Range<usize>) -> Result<SeriesAggregate> {
        Self::aggregate(bytes, range, Sum::Scaled)
    }

    fn aggregate(bytes: &[u8], range: Range<usize>, mode: Sum) -> Result<SeriesAggregate> {
        let mut result = SeriesAggregate {
            count: 0,
            sum: 0.,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        };
        scan(bytes, None, Some(range), |run| match run {
            Run::Float(v) => result.merge(1, v, v, v),
            Run::Integers(scale, ints) => {
                let mut sums = [0i128; 8];
                let mut lows = [i64::MAX; 8];
                let mut highs = [i64::MIN; 8];
                for chunk in ints.chunks(8) {
                    let lanes = sums.iter_mut().zip(&mut lows).zip(&mut highs);
                    for (((sum, low), high), &q) in lanes.zip(chunk) {
                        *sum += i128::from(q);
                        *low = (*low).min(q);
                        *high = (*high).max(q);
                    }
                }
                let low = lows.into_iter().fold(i64::MAX, i64::min);
                let high = highs.into_iter().fold(i64::MIN, i64::max);
                result.count += ints.len();
                result.min = result.min.min(scale.restore(low));
                result.max = result.max.max(scale.restore(high));
                let total = sums.iter().sum::<i128>();
                match mode {
                    Sum::Scaled => {
                        result.sum += total as f64 * pow(scale.f) / pow(scale.e)
                    }
                    Sum::Ordered => {
                        // On a binary grid with exact partial sums, reassociation is lossless.
                        // Otherwise preserve every rounding step of the decoded fold.
                        let grid = (1u64 << scale.e) as f64;
                        let divisor = 5i64.pow(u32::from(scale.e));
                        let prior = result.sum * grid;
                        let bound =
                            i128::from(low).abs().max(i128::from(high).abs()) * ints.len() as i128;
                        if scale.f == 0
                            && prior.fract() == 0.0
                            && prior.abs() <= (1u64 << 52) as f64
                            && bound <= 1i128 << 52
                            && ints.iter().all(|q| q % divisor == 0)
                        {
                            result.sum += (total / i128::from(divisor)) as f64 / grid;
                        } else {
                            for &q in ints {
                                result.sum += scale.restore(q);
                            }
                        }
                    }
                }
            }
        })?;
        Ok(result)
    }
}

enum Sum {
    Ordered,
    Scaled,
}

enum Run<'a> {
    Float(f64),
    Integers(Scale, &'a [i64]),
}

impl Run<'_> {
    fn append(self, out: &mut Vec<f64>) {
        match self {
            Self::Float(v) => out.push(v),
            Self::Integers(scale, ints) => out.extend(ints.iter().map(|&q| scale.restore(q))),
        }
    }
}

fn scan(
    bytes: &[u8],
    expected: Option<usize>,
    range: Option<Range<usize>>,
    mut visit: impl FnMut(Run<'_>),
) -> Result<()> {
    let (count, mut input) = open(bytes, MAGIC)?;
    let range = range.unwrap_or(0..count);
    if expected.is_some_and(|n| n != count) || range.start > range.end || range.end > count {
        return Err(invalid("Invalid float stream extent or scan range"));
    }
    for start in (0..count).step_by(ROWS) {
        let n = (count - start).min(ROWS);
        let [tag] = read::<1>(&mut input)?;
        let len = u16::from_le_bytes(read(&mut input)?) as usize;
        let mut page = take(&mut input, len)?;
        let lo = range.start.saturating_sub(start).min(n);
        let hi = range.end.saturating_sub(start).min(n);
        if len > 8 * n || len == 0 || tag > RAW || (tag == RAW && len != 8 * n) {
            return Err(invalid("Invalid float page header"));
        }
        if lo == hi {
            continue;
        }
        match tag {
            RAW => {
                for value in page.as_chunks::<8>().0.iter().take(hi).skip(lo) {
                    visit(Run::Float(f64::from_le_bytes(*value)));
                }
            }
            XOR => {
                let mut decoder = float_xor::XorFloatDecoder::new(page, n);
                for i in 0..hi {
                    let bits = decoder
                        .next_bits()?
                        .ok_or_else(|| invalid("Missing XOR value"))?;
                    if i >= lo {
                        visit(Run::Float(f64::from_bits(bits)));
                    }
                }
                if hi == n {
                    decoder.finish()?;
                }
            }
            DECIMAL => {
                let [e, f, width, k] = read::<4>(&mut page)?;
                if e > 18 || f > 18 || k as usize > n {
                    return Err(invalid("Invalid decimal scale or exception count"));
                }
                let scale = Scale { e, f };
                let base = i64::from_le_bytes(read(&mut page)?);
                let mut codes = [0; ROWS];
                Packed::parse(&mut page, n, width)?.unpack(&mut codes);
                let mut ints = [0; ROWS];
                for (int, &code) in ints.iter_mut().zip(&codes).take(hi).skip(lo) {
                    *int = raised(base, code)
                        .ok_or_else(|| invalid("Decimal frame overflow"))?;
                }
                let mut listed = Vec::with_capacity(k as usize);
                for _ in 0..k {
                    let index = u16::from_le_bytes(read(&mut page)?) as usize;
                    let bits = u64::from_le_bytes(read(&mut page)?);
                    if codes.get(index) != Some(&0) {
                        return Err(invalid("Invalid decimal exception index"));
                    }
                    listed.push((index, bits));
                }
                let apart = apart_of(&listed, n).ok_or_else(|| invalid("Invalid decimal exception index"))?;
                if !page.is_empty() {
                    return Err(invalid("Trailing decimal page bytes"));
                }
                // Each group of rows is one row stored apart, or a run of integers.
                let mut rows = ints.iter().zip(&apart).take(hi).skip(lo).peekable();
                let mut run = Vec::with_capacity(hi - lo);
                while let Some((&int, apart)) = rows.next() {
                    if let Some(bits) = apart {
                        visit(Run::Float(f64::from_bits(*bits)));
                        continue;
                    }
                    run.push(int);
                    if rows.peek().is_none_or(|(_, next)| next.is_some()) {
                        visit(Run::Integers(scale, &run));
                        run.clear();
                    }
                }
            }
            _ => return Err(invalid("Unknown float encoding")),
        }
    }
    if !input.is_empty() {
        return Err(invalid("Trailing float stream bytes"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(values: &[f64]) -> Vec<u8> {
        let bytes = AlpBlock::encode(values);
        let decoded = AlpBlock::decode(&bytes).unwrap();
        assert_eq!(decoded.len(), values.len());
        for (x, y) in decoded.iter().zip(values) {
            assert_eq!(x.to_bits(), y.to_bits());
        }
        bytes
    }

    #[test]
    fn special_bits_survive_decimal_exceptions_and_fallbacks() {
        round_trip(&[]);
        round_trip(&[-0.0]);
        let mut values: Vec<_> = (0..128).map(|i| [18.25, 0.001, -42.5][i % 3]).collect();
        values[1..9].copy_from_slice(&[
            -0.,
            0.,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::from_bits(1),
            f64::from_bits(0x7ff8000000000001),
            f64::from_bits(0x7ff0000000000002),
            f64::MAX,
        ]);
        let bytes = round_trip(&values);
        assert_eq!(bytes[12], DECIMAL);
        let result = AlpBlock::aggregate_range(&bytes, 0..128).unwrap();
        assert!(result.sum.is_nan());
        assert_eq!(
            (result.count, result.min, result.max),
            (128, f64::NEG_INFINITY, f64::INFINITY)
        );
        let mut seed = 0x932874af713c418eu64;
        let random: Vec<_> = (0..512)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                f64::from_bits(seed)
            })
            .collect();
        assert_eq!(round_trip(&random)[12], RAW);
        let repeated: Vec<_> = random.iter().flat_map(|&v| [v; 4]).collect();
        assert_eq!(round_trip(&repeated)[12], XOR);
    }

    #[test]
    fn prices_compress_and_ranges_match_ordered_folds() {
        for divisor in [100., 4.] {
            let values: Vec<_> = (0..1000)
                .map(|i| f64::from(1800 + i % 137) / divisor)
                .collect();
            let bytes = round_trip(&values);
            assert!(bytes.len() * 4 <= values.len() * 8);
            for range in [0..0, 0..1000, 127..129, 5..920, 256..384, 999..1000] {
                let v = &values[range.clone()];
                let result = AlpBlock::aggregate_range(&bytes, range.clone()).unwrap();
                assert_eq!(
                    result,
                    SeriesAggregate {
                        count: v.len(),
                        sum: v.iter().fold(0., |s, &x| s + x),
                        min: v.iter().copied().fold(f64::INFINITY, f64::min),
                        max: v.iter().copied().fold(f64::NEG_INFINITY, f64::max)
                    }
                );
                let scaled = AlpBlock::aggregate_range_scaled(&bytes, range).unwrap();
                assert!((result.sum - scaled.sum).abs() < 1e-8);
            }
            assert!(AlpBlock::aggregate_range(&bytes, 0..1001).is_err());
        }
    }

    #[test]
    fn rejects_truncation_corruption_and_invalid_frame_fields() {
        let mut values: Vec<_> = (0..128).map(|i| f64::from(i) / 100.).collect();
        values[3] = -0.;
        let bytes = round_trip(&values);
        assert_eq!(bytes[12], DECIMAL);
        for n in 0..bytes.len() {
            assert!(AlpBlock::decode(&bytes[..n]).is_err());
        }
        for at in [0, 4, 12, 13, 15, 16, 17, 18, bytes.len() - 18] {
            let mut bad = bytes.clone();
            bad[at] ^= 0xff;
            assert!(AlpBlock::aggregate_range(&bad, 0..1).is_err());
            bad.truncate(bad.len() - 8);
            assert!(AlpBlock::decode(&seal(bad)).is_err());
        }
    }
}
