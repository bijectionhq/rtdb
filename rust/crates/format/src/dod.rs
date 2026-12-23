//! Restartable delta-of-delta pages. Differences live in Z/(2^64), so
//! even a jump between signed extrema is reversible at full width.
use crate::{
    series_pack::{Packed, ROWS, open, pack, read, seal, take},
    time_rows::rows_within,
    timeseries::invalid,
};
use rtdb_value::error::Result;
use std::ops::Range;

const MAGIC: &[u8; 4] = b"DOD1";
const HEADER: usize = 33;

pub struct DodBlock;

impl DodBlock {
    pub fn encode(timestamps: &[i64]) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        out.extend_from_slice(&(timestamps.len() as u64).to_le_bytes());
        out.push(u8::from(timestamps.is_sorted()));
        let mut data = Vec::new();
        for page in timestamps.chunks(ROWS) {
            let Some(&first) = page.first() else { continue };
            let delta = page.get(1).copied().unwrap_or(first).wrapping_sub(first);
            let mut prev = delta;
            let mut codes = [0; ROWS];
            let mut high = 0u64;
            for (slot, (row, next)) in codes.iter_mut().zip(page.iter().zip(page.iter().skip(1)).skip(1)) {
                let d = next.wrapping_sub(*row);
                let dd = d.wrapping_sub(prev);
                *slot = ((dd << 1) ^ (dd >> 63)) as u64;
                high |= *slot;
                prev = d;
            }
            let width = (64 - high.leading_zeros()) as u8;
            out.extend_from_slice(&first.to_le_bytes());
            out.extend_from_slice(&page.iter().copied().fold(first, i64::max).to_le_bytes());
            // Pages are byte aligned, so offsets use byte units.
            out.extend_from_slice(&(data.len() as u64).to_le_bytes());
            out.extend_from_slice(&delta.to_le_bytes());
            out.push(width);
            pack(&mut data, codes.into_iter().take(page.len().saturating_sub(2)), width);
        }
        out.extend(data);
        seal(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Vec<i64>> {
        Ok(scan(bytes, None, None)?.1)
    }

    /// Inclusive timestamp bounds, returning half-open row indices.
    /// Unordered streams cannot in general be represented by one range.
    #[cfg(test)]
    pub fn range_indices(bytes: &[u8], from: i64, to: i64) -> Result<Range<usize>> {
        Ok(scan(bytes, Some((from, to)), None)?.0)
    }
}

/// A series read supplies outer bounds and materializes just the matching rows.
pub(crate) fn scan(
    bytes: &[u8],
    bounds: Option<(i64, i64)>,
    outer: Option<(usize, i64, i64)>,
) -> Result<(Range<usize>, Vec<i64>)> {
    let (count, mut input) = open(bytes, MAGIC)?;
    let [order] = read::<1>(&mut input)?;
    if order > 1 || (order == 0 && (bounds.is_some() || outer.is_some())) {
        return Err(invalid("Expected ordered timestamp stream"));
    }
    let directory = take(&mut input, count.div_ceil(ROWS) * HEADER)?;
    let length = input.len();
    let mut out = Vec::new();
    let mut start = 0;
    let mut end = 0;
    let mut last = None;
    let mut initial = 0;
    let (from, to) = bounds.unwrap_or((i64::MIN, i64::MAX));
    for (i, mut h) in directory.chunks_exact(HEADER).enumerate() {
        let n = (count - i * ROWS).min(ROWS);
        let first = i64::from_le_bytes(read(&mut h)?);
        let max = i64::from_le_bytes(read(&mut h)?);
        let offset = u64::from_le_bytes(read(&mut h)?);
        let mut delta = i64::from_le_bytes(read(&mut h)?);
        let [width] = read::<1>(&mut h)?;
        if first > max
            || offset != (length - input.len()) as u64
            || (order == 1 && last.is_some_and(|v| v > first))
            || (n == 1 && (delta != 0 || first != max))
            || (n <= 2 && width != 0)
        {
            return Err(invalid("Inconsistent timestamp directory"));
        }
        if i == 0 {
            initial = first;
        }
        last = Some(max);
        let packed = Packed::parse(&mut input, n.saturating_sub(2), width)?;
        if max < from {
            start += n;
            end += n;
            continue;
        }
        if first > to && order == 1 {
            continue;
        }
        if bounds.is_some() && outer.is_none() && first >= from && max <= to {
            end += n;
            continue;
        }
        let mut codes = [0; ROWS];
        packed.unpack(&mut codes);
        let mut page = [first; ROWS];
        let mut value = first;
        // The second row follows by the delta of the header. Each later row has a code.
        for (row, z) in page.iter_mut().take(n).skip(1).zip(std::iter::once(0).chain(codes)) {
            delta = delta.wrapping_add(((z >> 1) as i64) ^ -((z & 1) as i64));
            value = value.wrapping_add(delta);
            *row = value;
        }
        let page = page.get(..n).ok_or_else(|| invalid("Timestamp extent or bounds mismatch"))?;
        if page.iter().max() != Some(&max) || (order == 1 && !page.is_sorted()) {
            return Err(invalid("Timestamp page disagrees with directory"));
        }
        let rows = if bounds.is_some() { rows_within(page, from, to) } else { 0..n };
        start += rows.start;
        end += rows.end;
        if bounds.is_none() || outer.is_some() {
            out.extend_from_slice(page.get(rows).ok_or_else(|| invalid("Timestamp extent or bounds mismatch"))?);
        }
    }
    if !input.is_empty() || outer.is_some_and(|v| v != (count, initial, last.unwrap_or(0))) {
        return Err(invalid("Timestamp extent or bounds mismatch"));
    }
    Ok((if from > to { 0..0 } else { start..end }, out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_extrema_and_unordered_pages_are_lossless() {
        for ts in [
            vec![],
            vec![i64::MIN],
            vec![i64::MIN, i64::MAX],
            vec![0, 0, i64::MIN, i64::MAX, -1, 42, -42],
            vec![9, 1, 1, 0, 20],
        ] {
            let bytes = DodBlock::encode(&ts);
            assert_eq!(DodBlock::decode(&bytes).unwrap(), ts);
            assert_eq!(
                DodBlock::range_indices(&bytes, i64::MIN, i64::MAX).is_ok(),
                ts.is_sorted()
            );
        }
    }

    #[test]
    fn periodic_and_jittered_ranges_include_duplicates_across_restarts() {
        for step in [1_000_000i64, 300_000_000_000] {
            let regular: Vec<_> = (0..1000)
                .map(|i| 1_700_000_000_000_000 + i * step)
                .collect();
            let bytes = DodBlock::encode(&regular);
            assert!(bytes.len() * 4 <= regular.len() * 8);
            assert_eq!(DodBlock::decode(&bytes).unwrap(), regular);
            let mut ts: Vec<_> = regular
                .iter()
                .enumerate()
                .map(|(i, &t)| t + (i % 7) as i64)
                .collect();
            let duplicate = ts[127];
            ts[128..132].fill(duplicate);
            let bytes = DodBlock::encode(&ts);
            assert_eq!(DodBlock::decode(&bytes).unwrap(), ts);
            for (from, to) in [
                (i64::MIN, 0),
                (duplicate, duplicate),
                (ts[3] + 1, ts[900] - 1),
                (ts[100], ts[128]),
                (ts[999] + 1, i64::MAX),
                (i64::MIN, i64::MAX),
            ] {
                assert_eq!(
                    DodBlock::range_indices(&bytes, from, to).unwrap(),
                    ts.partition_point(|&v| v < from)..ts.partition_point(|&v| v <= to)
                );
            }
            assert_eq!(DodBlock::range_indices(&bytes, 2, 1).unwrap(), 0..0);
        }
    }

    #[test]
    fn rejects_damaged_streams_and_malformed_directories() {
        let bytes = DodBlock::encode(&[10, 12, 15, 20]);
        for n in 0..bytes.len() {
            assert!(DodBlock::decode(&bytes[..n]).is_err());
        }
        for at in [0, 4, 12, 13, 29, 45, 46] {
            let mut bad = bytes.clone();
            bad[at] ^= 0xff;
            assert!(DodBlock::range_indices(&bad, 10, 20).is_err());
            bad.truncate(bad.len() - 8);
            assert!(DodBlock::decode(&seal(bad)).is_err());
        }
    }
}
