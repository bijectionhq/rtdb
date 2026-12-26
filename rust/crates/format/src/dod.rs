//! Restartable delta-of-delta pages. Differences live in Z/(2^64), so
//! even a jump between signed extrema is reversible at full width.
use crate::{
    series_pack::{ROWS, begin, code_rows, open, pack, seal, unpacked},
    timeseries::damaged,
};
use rtdb_value::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod directory;
use directory::{Entry, Misread, read_directory, rows_at, write_directory};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page;
use page::read_page;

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

    #[cfg(test)]
    pub fn decode(bytes: &[u8]) -> Result<Vec<i64>> { scan(bytes, None) }
}

/// The timestamps of an ordered stream of `outer.0` rows from `outer.1` to `outer.2`. Without `outer`, those of any stream.
pub(crate) fn scan(bytes: &[u8], outer: Option<(usize, i64, i64)>) -> Result<Vec<i64>> {
    let (count, input) = open(bytes, MAGIC)?;
    let (ordered, directory, mut input) = read_directory(input, count.div_ceil(ROWS)).map_err(misread)?;
    if !directory::accepts_order(ordered, outer) {
        return Err(misread(Misread::Order));
    }
    let length = input.len();
    let mut out = Vec::new();
    let mut last = None;
    let mut initial = 0;
    for (i, entry) in directory.iter().enumerate() {
        let n = rows_at(count, i);
        if !entry.stands(n, (length - input.len()) as u64, ordered, last) {
            return Err(damaged("Inconsistent timestamp directory"));
        }
        if i == 0 {
            initial = entry.first;
        }
        last = Some(entry.max);
        let page = read_page(&mut input, entry, n, ordered).map_err(misread_page)?;
        out.extend_from_slice(page.get(..n).ok_or_else(|| damaged("Timestamp extent or bounds mismatch"))?);
    }
    if !directory::covers_extent(input.len(), outer, count, initial, last) {
        return Err(damaged("Timestamp extent or bounds mismatch"));
    }
    Ok(out)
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
            let ends = (ts.len(), ts.first().copied().unwrap_or(0), ts.iter().copied().max().unwrap_or(0));
            assert_eq!(scan(&bytes, Some(ends)).is_ok(), ts.is_sorted());
        }
    }

    #[test]
    fn periodic_and_jittered_streams_keep_duplicates_across_restarts() {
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
            assert_eq!(scan(&bytes, Some((ts.len(), ts[0], ts[999]))).unwrap(), ts);
            assert!(scan(&bytes, Some((ts.len(), ts[0], ts[999] + 1))).is_err());
            assert!(scan(&bytes, Some((ts.len(), ts[0] - 1, ts[999]))).is_err());
            assert!(scan(&bytes, Some((ts.len() - 1, ts[0], ts[999]))).is_err());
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
            assert!(scan(&bad, Some((4, 10, 20))).is_err());
            bad.truncate(bad.len() - 8);
            assert!(DodBlock::decode(&seal(bad)).is_err());
        }
    }
}
