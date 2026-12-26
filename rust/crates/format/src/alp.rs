//! ALP decimal frames with bit-exact exceptions and independent XOR or raw pages.
use crate::{
    float_xor,
    series_pack::{
        ROWS, above, apart_of, begin, exceptions_of,
        float_frame::{DecimalFrame, Encoding, MAX_EXPONENT, Misread, read_decimal, write_decimal},
        open, raised, run_end, seal, stream::{read_pages, write_pages}, width_of,
    },
    timeseries::{damaged, invalid},
};
use rtdb_value::error::{Anomaly, Result};
use std::ops::Range;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod alp_step;
use alp_step::Shortest;

const MAGIC: &[u8; 4] = b"ALP1";
const POW: [f64; 19] = [
    1., 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18,
];

#[allow(clippy::indexing_slicing, reason = "A scale holds 18 at most: `choose` tries no more, and `read_decimal` refuses more.")]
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
        alp_step::exact_integer(x, self.restore(x).to_bits(), v.to_bits())
    }

    fn choose(page: &[f64]) -> Self {
        let mut best = Self { e: 0, f: 0 };
        let mut score = (usize::MAX, u32::MAX);
        for e in 0..=MAX_EXPONENT {
            for f in 0..=MAX_EXPONENT {
                let scale = Self { e, f };
                let (misses, width) = scale.fit(page);
                if alp_step::is_closer(misses, width, score.0, score.1) {
                    score = (misses, width);
                    best = scale;
                }
                if alp_step::is_perfect(score.0, score.1) {
                    return best;
                }
            }
        }
        best
    }

    /// How many of the sampled values the scale misses, and the bits that the codes of the others take.
    fn fit(self, page: &[f64]) -> (usize, u32) {
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        let mut misses = 0;
        let samples = alp_step::sampled(page.len());
        let spread = (0..samples).filter_map(|i| page.get(i * (page.len() - 1) / (samples - 1).max(1)));
        for &v in spread {
            if let Some(q) = self.integer(v) {
                (lo, hi) = alp_step::widened(lo, hi, q);
            } else {
                misses += 1;
            }
        }
        (misses, 64 - hi.abs_diff(lo).leading_zeros())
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
            (lo, hi) = alp_step::widened(lo, hi, q);
        } else {
            *apart = Some(v.to_bits());
        }
    }
    // A value stored apart keeps its place with a zero code.
    let mut codes = [0; ROWS];
    for (code, q) in codes.iter_mut().zip(ints) { *code = q.map_or(0, |q| above(lo, q)); }
    let frame = DecimalFrame {
        e: scale.e,
        f: scale.f,
        width: width_of(hi.abs_diff(lo)),
        base: lo as u64,
        codes,
        listed: exceptions_of(&apart, page.len()),
    };
    write_decimal(&frame, page.len())
}

/// A page in the shortest of its encodings.
fn encoded(page: &[f64]) -> (Encoding, Vec<u8>) {
    let frame = decimal(page);
    let xor = float_xor::encode(page);
    match alp_step::shortest(frame.len(), xor.len(), alp_step::raw_bytes(page.len())) {
        Shortest::Decimal => (Encoding::Decimal, frame),
        Shortest::Xor => (Encoding::Xor, xor),
        Shortest::Raw => (Encoding::Raw, page.iter().flat_map(|x| x.to_le_bytes()).collect()),
    }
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

    /// Adds a contiguous run of integers of one scale.
    fn merge_run(&mut self, scale: Scale, ints: &[i64], mode: Sum) {
        let (low, high, total) = run_extent(ints);
        self.count += ints.len();
        self.min = self.min.min(scale.restore(low));
        self.max = self.max.max(scale.restore(high));
        self.sum = match mode {
            Sum::Scaled => self.sum + total as f64 * pow(scale.f) / pow(scale.e),
            Sum::Ordered => ordered_sum(self.sum, scale, ints, total, alp_step::farthest(low, high) * ints.len() as i128),
        };
    }
}

/// The least and the greatest integer of a run, and the sum of all.
fn run_extent(ints: &[i64]) -> (i64, i64, i128) {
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
    (low, high, sums.iter().sum::<i128>())
}

/// `sum` with the values of a run added from left to right. `total` is the sum of the integers, and no partial sum of them lies
/// farther from zero than `bound`.
fn ordered_sum(sum: f64, scale: Scale, ints: &[i64], total: i128, bound: i128) -> f64 {
    // On a binary grid with exact partial sums, reassociation is lossless.
    // Otherwise preserve every rounding step of the decoded fold.
    let grid = (1u64 << scale.e) as f64;
    let divisor = 5i64.pow(u32::from(scale.e));
    let prior = sum * grid;
    if alp_step::sums_exactly(scale.f, prior.fract() == 0.0, prior.abs() <= (1u64 << 52) as f64, bound)
        && ints.iter().all(|q| q % divisor == 0)
    {
        sum + (total / i128::from(divisor)) as f64 / grid
    } else {
        ints.iter().fold(sum, |sum, &q| sum + scale.restore(q))
    }
}

impl AlpBlock {
    pub fn encode(values: &[f64]) -> Vec<u8> {
        let pages: Vec<_> = values.chunks(ROWS).map(encoded).collect();
        let mut out = begin(MAGIC, values.len() as u64);
        write_pages(&mut out, &pages);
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
            Run::Integers(scale, ints) => result.merge_run(scale, ints, mode),
        })?;
        Ok(result)
    }
}

#[derive(Clone, Copy)]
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
    let (count, input) = open(bytes, MAGIC)?;
    let range = checked_range(count, expected, range)?;
    let pages = read_pages(input, count).map_err(misread)?;
    for (start, (encoding, page)) in (0..count).step_by(ROWS).zip(pages) {
        let n = alp_step::rows_from(start, count, ROWS);
        let Some((lo, hi)) = alp_step::page_part(range.start, range.end, start, n) else { continue };
        match encoding {
            Encoding::Raw => {
                for value in page.as_chunks::<8>().0.iter().take(hi).skip(lo) {
                    visit(Run::Float(f64::from_le_bytes(*value)));
                }
            }
            Encoding::Xor => {
                for &value in float_xor::decode(page, n)?.iter().take(hi).skip(lo) {
                    visit(Run::Float(value));
                }
            }
            Encoding::Decimal => scan_decimal(page, n, lo..hi, &mut visit)?,
        }
    }
    Ok(())
}

/// The range to read of a stream of `count` values, which is all of it where the caller names none.
fn checked_range(count: usize, expected: Option<usize>, range: Option<Range<usize>>) -> Result<Range<usize>> {
    let range = range.unwrap_or(0..count);
    if !alp_step::has_count(expected, count) { return Err(damaged("Float stream has another number of values than its block")); }
    if !alp_step::holds_range(range.start, range.end, count) { return Err(invalid("Scan range is not inside the float stream")); }
    Ok(range)
}

/// Visits the rows `part` of a decimal page of `n` rows, each run of integers at once.
fn scan_decimal(page: &[u8], n: usize, part: Range<usize>, visit: &mut impl FnMut(Run<'_>)) -> Result<()> {
    let frame = read_decimal(page, n).map_err(misread)?;
    let scale = Scale { e: frame.e, f: frame.f };
    let base = frame.base as i64;
    let mut ints = [0; ROWS];
    for (int, &code) in ints.iter_mut().zip(&frame.codes).take(part.end).skip(part.start) {
        *int = raised(base, code).ok_or_else(|| damaged("Decimal frame overflow"))?;
    }
    let apart = apart_of(&frame.listed, n).ok_or_else(|| damaged("Invalid decimal exception index"))?;
    let mut next = part.start;
    while next < part.end {
        if let Some(&Some(bits)) = apart.get(next) {
            visit(Run::Float(f64::from_bits(bits)));
            next += 1;
            continue;
        }
        let end = run_end(&apart, next, part.end);
        let run = ints.get(next..end).ok_or_else(|| damaged("Invalid decimal exception index"))?;
        visit(Run::Integers(scale, run));
        next = end;
    }
    Ok(())
}

fn misread(why: Misread) -> Anomaly { damaged(reason(why)) }

fn reason(why: Misread) -> &'static str {
    match why {
        Misread::Truncated => "Truncated float page",
        Misread::Page => "Invalid float page header",
        Misread::Scale => "Invalid decimal scale or exception count",
        Misread::Codes => "Invalid decimal codes",
        Misread::Length => "Decimal page length does not match its exceptions",
        Misread::Row => "Invalid decimal exception index",
        Misread::Spare => "Trailing float stream bytes",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::series_pack::float_frame::write_page;

    /// How a stream names the encoding of a page.
    const DECIMAL: u8 = 0;
    const XOR: u8 = 1;
    const RAW: u8 = 2;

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
    fn a_damaged_xor_page_is_refused_for_each_of_its_rows() {
        let stream = |xor: &[u8]| {
            let mut out = begin(MAGIC, 2);
            write_page(&mut out, Encoding::Xor, xor);
            seal(out)
        };
        let mut xor = float_xor::encode(&[1.5, 1.5]);
        assert_eq!(AlpBlock::selected(&stream(&xor), 2, 0..1).unwrap(), [1.5]);
        *xor.last_mut().unwrap() |= 1;
        assert!(AlpBlock::selected(&stream(&xor), 2, 0..1).is_err());
        assert!(AlpBlock::selected(&stream(&xor), 2, 1..2).is_err());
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
