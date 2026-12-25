//! Restartable delta-of-delta pages. Differences live in Z/(2^64), so
//! even a jump between signed extrema is reversible at full width.
use crate::{
    series_pack::{ROWS, begin, code_rows, open, pack, seal, unpacked},
    time_rows::rows_within,
    timeseries::damaged,
};
use rtdb_value::error::{Anomaly, Result};
use std::ops::Range;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod directory;
use directory::{Entry, Misread, read_directory, rows_at, write_directory};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page;
use page::{Taken, read_page};

const MAGIC: &[u8; 4] = b"DOD1";
const _: () = assert!(directory::ROWS == ROWS);

pub struct DodBlock;

impl DodBlock {
    pub fn encode(timestamps: &[i64]) -> Vec<u8> {
        let mut out = begin(MAGIC, timestamps.len() as u64);
        let mut entries = Vec::with_capacity(timestamps.len().div_ceil(ROWS));
        let mut data = Vec::new();
        for page in timestamps.chunks(ROWS) {
            let Some(&first) = page.first() else { continue };
            let (delta, codes, width) = code_rows(page);
            let max = page.iter().copied().fold(first, i64::max);
            // Pages are byte aligned, so offsets use byte units.
            entries.push(Entry { first, max, offset: data.len() as u64, delta, width });
            pack(&mut data, &codes, page.len().saturating_sub(2), width);
        }
        write_directory(&mut out, timestamps.is_sorted(), &entries, &data);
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
    let (count, input) = open(bytes, MAGIC)?;
    let (ordered, directory, mut input) = read_directory(input, count.div_ceil(ROWS)).map_err(misread)?;
    if !ordered && (bounds.is_some() || outer.is_some()) {
        return Err(misread(Misread::Order));
    }
    let length = input.len();
    let mut out = Vec::new();
    let mut start = 0;
    let mut end = 0;
    let mut last = None;
    let mut initial = 0;
    let (from, to) = bounds.unwrap_or((i64::MIN, i64::MAX));
    for (i, entry) in directory.iter().enumerate() {
        let n = rows_at(count, i);
        let Entry { first, max, .. } = *entry;
        if !entry.stands(n, (length - input.len()) as u64, ordered, last) {
            return Err(damaged("Inconsistent timestamp directory"));
        }
        if i == 0 {
            initial = first;
        }
        last = Some(max);
        let counts = bounds.is_some() && outer.is_none();
        let page = match read_page(&mut input, entry, n, ordered, from, to, counts).map_err(misread_page)? {
            Taken::Before => {
                start += n;
                end += n;
                continue;
            }
            Taken::After => continue,
            Taken::Within => {
                end += n;
                continue;
            }
            Taken::Rows(page) => page,
        };
        let page = page.get(..n).ok_or_else(|| damaged("Timestamp extent or bounds mismatch"))?;
        let rows = if bounds.is_some() { rows_within(page, from, to) } else { 0..n };
        start += rows.start;
        end += rows.end;
        if bounds.is_none() || outer.is_some() {
            out.extend_from_slice(page.get(rows).ok_or_else(|| damaged("Timestamp extent or bounds mismatch"))?);
        }
    }
    if !input.is_empty() || outer.is_some_and(|v| v != (count, initial, last.unwrap_or(0))) {
        return Err(damaged("Timestamp extent or bounds mismatch"));
    }
    Ok((if from > to { 0..0 } else { start..end }, out))
}

fn misread(why: Misread) -> Anomaly { damaged(reason(why)) }

fn misread_page(why: page::Misread) -> Anomaly {
    match why {
        page::Misread::Codes(why) => unpacked(why),
        page::Misread::Rows => damaged("Timestamp page disagrees with directory"),
    }
}

fn reason(why: Misread) -> &'static str {
    match why {
        Misread::Order => "Expected ordered timestamp stream",
        Misread::Truncated => "Truncated series page",
    }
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
