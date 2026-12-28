#![forbid(unsafe_code)]

//! One resolved table.timeline key per block.
//! All integers are little-endian. A checksummed fixed header precedes three
//! eight-byte columns (starts, ends, cumulative payload ends), the payload slab
//! and a SHA-256 digest of everything preceding it.
//! Only the last end can be unbounded. Its zero placeholder is distinguished
//! by the header flag, leaving every i64 instant available.

use rtdb_storage_encoding::field;
use bytes::Bytes;
use roaring::RoaringBitmap;
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segments_step;
use segments_step as step;

const MAGIC: &[u8; 8] = b"RTDBTL01";
const DIGEST: usize = 32;
pub const HEADER_LEN: usize = 32 + DIGEST;

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_schema_vocab::errors::INVALID_EVENT_DATA, message.to_string())
}

fn damaged(message: impl std::fmt::Display) -> Anomaly { crate::errors::CORRUPT_SERIES_BLOCK.because(message) }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimelineInterval {
    pub from: i64,
    pub to: Option<i64>,
}

impl TimelineInterval {
    pub fn new(from: i64, to: Option<i64>) -> Result<Self> {
        if !step::starts_before(from, to) {
            return Err(invalid("empty or reversed timeline interval"));
        }
        Ok(Self { from, to })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimelineZoneMap {
    pub min_from: i64,
    pub max_to: Option<i64>,
    pub segment_count: u32,
}

impl TimelineZoneMap {
    pub fn may_contain_instant(&self, at: i64) -> bool {
        step::may_contain(self.segment_count, self.min_from, self.max_to, at)
    }

    pub fn may_overlap_range(&self, from: i64, to: Option<i64>) -> bool {
        step::may_overlap(self.segment_count, self.min_from, self.max_to, from, to)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimelineSegmentRef<'a> {
    pub from: i64,
    pub to: Option<i64>,
    pub payload: &'a [u8],
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TimelineSegmentBlock {
    froms: Vec<i64>,
    tos: Vec<Option<i64>>,
    payloads: Vec<Bytes>,
}

impl TimelineSegmentBlock {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn zone_map(&self) -> TimelineZoneMap {
        TimelineZoneMap {
            min_from: self.froms.first().copied().unwrap_or(0),
            max_to: self.tos.last().copied().unwrap_or(Some(0)),
            segment_count: self.froms.len() as u32,
        }
    }

    fn row(&self, i: usize) -> Option<TimelineSegmentRef<'_>> {
        Some(TimelineSegmentRef {
            from: *self.froms.get(i)?,
            to: *self.tos.get(i)?,
            payload: self.payloads.get(i)?,
        })
    }

    pub fn point_at(&self, at: i64) -> Option<TimelineSegmentRef<'_>> {
        if !self.zone_map().may_contain_instant(at) {
            return None;
        }
        let i = self.froms.partition_point(|&start| start <= at).checked_sub(1)?;
        self.row(i).filter(|row| !step::has_ended(row.to, at))
    }

    fn intersections(&self, from: i64, to: Option<i64>) -> std::ops::Range<usize> {
        let start = self.tos.partition_point(|&end| step::has_ended(end, from));
        let stop = self.froms.partition_point(|&start| step::starts_before(start, to));
        start..stop
    }

    /// Returns entire intersecting segments, in ascending order.
    pub fn overlapping(
        &self,
        from: i64,
        to: Option<i64>,
    ) -> impl Iterator<Item = TimelineSegmentRef<'_>> {
        let range = if self.zone_map().may_overlap_range(from, to) {
            self.intersections(from, to)
        } else {
            0..0
        };
        range.filter_map(|i| self.row(i))
    }

    pub fn put_interval(
        &mut self,
        from: i64,
        to: Option<i64>,
        payload: impl AsRef<[u8]>,
    ) -> Result<()> {
        self.edit(
            TimelineInterval::new(from, to)?,
            Some(Bytes::copy_from_slice(payload.as_ref())),
        )
    }

    pub fn retract_interval(&mut self, from: i64, to: Option<i64>) -> Result<()> {
        self.edit(TimelineInterval::new(from, to)?, None)
    }

    /// Fold a mask indexed by the current segment order into physical gaps.
    pub fn apply_retractions(&mut self, mask: &RoaringBitmap) -> Result<()> {
        if !step::mask_within(mask.max(), self.froms.len()) {
            return Err(invalid("timeline retraction outside block"));
        }
        compact(&mut self.froms, mask);
        compact(&mut self.tos, mask);
        compact(&mut self.payloads, mask);
        Ok(())
    }

    /// The segments that an edit replaces, with a touching neighbour on each side so that both seams are normalized in one pass.
    fn replaced(&self, from: i64, to: Option<i64>) -> std::ops::Range<usize> {
        let mut range = self.intersections(from, to);
        if let Some(before) = range.start.checked_sub(1)
            && step::touches_before(self.tos.get(before).copied(), from)
        {
            range.start = before;
        }
        if step::touches_after(self.froms.get(range.end).copied(), to) {
            range.end += 1;
        }
        range
    }

    /// The start and payload of the first replaced segment, where it starts before the edit.
    fn head(&self, range: &std::ops::Range<usize>, from: i64) -> Option<(i64, Bytes)> {
        let start = *self.froms.get(range.start)?;
        if range.is_empty() || !step::starts_before(start, Some(from)) {
            return None;
        }
        Some((start, self.payloads.get(range.start)?.clone()))
    }

    /// The end and payload of the last replaced segment, where it goes on after the edit.
    fn tail(&self, range: &std::ops::Range<usize>, end: i64) -> Option<(Option<i64>, Bytes)> {
        let row = range.end.checked_sub(1)?;
        let last = *self.tos.get(row)?;
        if range.is_empty() || step::has_ended(last, end) {
            return None;
        }
        Some((last, self.payloads.get(row)?.clone()))
    }

    fn edit(&mut self, interval: TimelineInterval, replacement: Option<Bytes>) -> Result<()> {
        let TimelineInterval { from, to } = interval;
        let range = self.replaced(from, to);
        let mut patch = Self::new();
        if let Some((start, payload)) = self.head(&range, from) {
            patch.append(start, Some(from), payload);
        }
        if let Some(value) = replacement {
            patch.append(from, to, value);
        }
        if let Some(end) = to
            && let Some((last, payload)) = self.tail(&range, end)
        {
            patch.append(end, last, payload);
        }
        if !step::is_countable(self.froms.len(), range.len(), patch.froms.len()) {
            return Err(invalid("too many timeline segments"));
        }
        self.froms.splice(range.clone(), patch.froms);
        self.tos.splice(range.clone(), patch.tos);
        self.payloads.splice(range, patch.payloads);
        Ok(())
    }

    /// Appends a stored segment, which starts at or after the end of the last one and is not one that an edit had merged.
    fn follow(&mut self, interval: TimelineInterval, payload: Bytes) -> Result<()> {
        let follows = match self.tos.last().map(|&end| step::seam(end, interval.from)) {
            None | Some(step::Seam::Apart) => true,
            Some(step::Seam::Shared) => self.payloads.last() != Some(&payload),
            Some(step::Seam::Crossed) => false,
        };
        if !follows {
            return Err(damaged("unordered, overlapping or unmerged timeline segments"));
        }
        self.append(interval.from, interval.to, payload);
        Ok(())
    }

    fn append(&mut self, from: i64, to: Option<i64>, payload: Bytes) {
        if step::touches_before(self.tos.last().copied(), from)
            && self.payloads.last() == Some(&payload)
            && let Some(end) = self.tos.last_mut()
        {
            *end = to;
            return;
        }
        self.froms.push(from);
        self.tos.push(to);
        self.payloads.push(payload);
    }

    fn header(&self) -> Vec<u8> {
        let map = self.zone_map();
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&map.segment_count.to_le_bytes());
        out.extend_from_slice(&step::open_flag(map.max_to).to_le_bytes());
        out.extend_from_slice(&map.min_from.to_le_bytes());
        out.extend_from_slice(&step::stored_end(map.max_to).to_le_bytes());
        out
    }

    fn write_columns(&self, out: &mut Vec<u8>) {
        for from in &self.froms {
            out.extend_from_slice(&from.to_le_bytes());
        }
        for &to in &self.tos {
            out.extend_from_slice(&step::stored_end(to).to_le_bytes());
        }
        let mut offset = 0u64;
        for payload in &self.payloads {
            offset += payload.len() as u64;
            out.extend_from_slice(&offset.to_le_bytes());
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = self.header();
        let header_hash = Sha256::digest(&out);
        out.extend_from_slice(&header_hash);
        self.write_columns(&mut out);
        for payload in &self.payloads {
            out.extend_from_slice(payload);
        }
        let hash = Sha256::digest(&out);
        out.extend_from_slice(&hash);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_bytes(Bytes::copy_from_slice(bytes))
    }

    /// Share the input slab across decoded payloads and any subsequent splits.
    pub fn decode_bytes(bytes: Bytes) -> Result<Self> {
        let map = decode_zone_map(&bytes)?;
        let rows = map.segment_count as usize;
        let base = step::columns_end(rows, HEADER_LEN).ok_or_else(|| damaged("timeline columns overflow"))?;
        let (words, limit) = checked_columns(&bytes, base)?;
        let columns = StoredColumns { words, rows, open: map.max_to.is_none() };
        let mut block = Self::new();
        let mut start = 0;
        for row in 0..rows {
            let interval = columns.interval(row)?;
            let stop = columns.payload_end(row)?;
            if !step::is_extent(start, stop, limit - base) {
                return Err(damaged("invalid timeline payload extent"));
            }
            block.follow(interval, bytes.slice(base + start..base + stop))?;
            start = stop;
        }
        if start != limit - base || block.zone_map() != map {
            return Err(damaged("timeline extent or summary mismatch"));
        }
        Ok(block)
    }
}

/// Drops the entries of a column that the mask names.
fn compact<T>(column: &mut Vec<T>, mask: &RoaringBitmap) {
    let mut removed = mask.iter().peekable();
    let mut index = 0u32;
    column.retain(|_| {
        let keep = removed.next_if_eq(&index).is_none();
        index += 1;
        keep
    });
}

fn corrupt() -> Anomaly { damaged("truncated or corrupt timeline block") }

/// The words of the columns that end at `base`, and the length of the block before its digest, once the digest stands.
fn checked_columns(bytes: &[u8], base: usize) -> Result<(&[[u8; 8]], usize)> {
    let (body, digest) = bytes.split_last_chunk::<DIGEST>().ok_or_else(corrupt)?;
    let words = body.get(HEADER_LEN..base).ok_or_else(corrupt)?.as_chunks::<8>().0;
    if Sha256::digest(body)[..] != digest[..] {
        return Err(corrupt());
    }
    Ok((words, body.len()))
}

/// The starts, ends and payload ends of a stored block, one column after the other.
struct StoredColumns<'a> {
    words: &'a [[u8; 8]],
    rows: usize,
    /// Whether the last row has no end.
    open: bool,
}

impl StoredColumns<'_> {
    fn word(&self, index: usize) -> Result<[u8; 8]> { self.words.get(index).copied().ok_or_else(corrupt) }

    fn interval(&self, row: usize) -> Result<TimelineInterval> {
        let from = i64::from_le_bytes(self.word(row)?);
        let raw = i64::from_le_bytes(self.word(self.rows + row)?);
        let to = decode_end(raw, step::is_open_row(row, self.rows, self.open))?;
        TimelineInterval::new(from, to).map_err(damaged)
    }

    fn payload_end(&self, row: usize) -> Result<usize> {
        usize::try_from(u64::from_le_bytes(self.word(2 * self.rows + row)?))
            .map_err(|_| damaged("timeline offset overflow"))
    }
}

fn decode_end(raw: i64, open: bool) -> Result<Option<i64>> {
    step::read_end(raw, open).ok_or_else(|| damaged("invalid unbounded timeline end"))
}

/// The fields of the header after its magic, once its own digest stands.
fn header_fields(bytes: &[u8]) -> Result<&[u8]> {
    let (fields, digest) = bytes
        .split_first_chunk::<HEADER_LEN>()
        .and_then(|(header, _)| header.split_last_chunk::<DIGEST>())
        .ok_or_else(|| damaged("truncated timeline header"))?;
    fields
        .strip_prefix(MAGIC)
        .filter(|_| Sha256::digest(fields)[..] == digest[..])
        .ok_or_else(|| damaged("invalid timeline header"))
}

/// Verify only the fixed header. The rest of the block need not be present.
pub fn decode_zone_map(bytes: &[u8]) -> Result<TimelineZoneMap> {
    let truncated = || damaged("truncated timeline header");
    let mut fields = header_fields(bytes)?;
    let segment_count = field::u32_le(&mut fields).ok_or_else(truncated)?;
    let flags = field::u32_le(&mut fields).ok_or_else(truncated)?;
    let min_from = i64::from_le_bytes(field::array(&mut fields).ok_or_else(truncated)?);
    let end = i64::from_le_bytes(field::array(&mut fields).ok_or_else(truncated)?);
    let max_to = decode_end(end, flags == 1)?;
    if !step::is_summary(flags, segment_count, min_from, max_to) {
        return Err(damaged("invalid timeline summary"));
    }
    if segment_count != 0 {
        TimelineInterval::new(min_from, max_to).map_err(damaged)?;
    }
    Ok(TimelineZoneMap {
        segment_count,
        min_from,
        max_to,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    type Row = (i64, Option<i64>, u8);

    fn rows(block: &TimelineSegmentBlock) -> Vec<Row> {
        block
            .overlapping(i64::MIN, None)
            .map(|s| (s.from, s.to, s.payload[0]))
            .collect()
    }

    #[test]
    fn splits_trims_and_replaces_across_multiple_segments() {
        let mut b = TimelineSegmentBlock::new();
        b.put_interval(0, None, b"A").unwrap();
        b.put_interval(10, Some(20), b"B").unwrap();
        assert_eq!(
            rows(&b),
            [(0, Some(10), b'A'), (10, Some(20), b'B'), (20, None, b'A')]
        );
        b.put_interval(5, Some(25), b"C").unwrap();
        assert_eq!(
            rows(&b),
            [(0, Some(5), b'A'), (5, Some(25), b'C'), (25, None, b'A')]
        );
        b.retract_interval(-1, Some(3)).unwrap();
        b.retract_interval(27, None).unwrap();
        assert_eq!(
            rows(&b),
            [
                (3, Some(5), b'A'),
                (5, Some(25), b'C'),
                (25, Some(27), b'A')
            ]
        );
        b.retract_interval(4, Some(26)).unwrap();
        assert_eq!(rows(&b), [(3, Some(4), b'A'), (26, Some(27), b'A')]);
        b.put_interval(0, None, b"D").unwrap();
        assert_eq!(rows(&b), [(0, None, b'D')]);
        b.retract_interval(0, None).unwrap();
        assert!(rows(&b).is_empty());
        assert!(!b.zone_map().may_overlap_range(-1, None));
        assert!(!b.zone_map().may_contain_instant(0));
        assert_eq!(TimelineSegmentBlock::decode(&b.encode()).unwrap(), b);
    }

    #[test]
    fn coalesces_left_right_and_bridge_but_never_across_a_gap() {
        let mut b = TimelineSegmentBlock::new();
        b.put_interval(5, Some(10), [1]).unwrap();
        b.put_interval(0, Some(5), [1]).unwrap();
        assert_eq!(rows(&b), [(0, Some(10), 1)]);
        b.put_interval(10, None, [1]).unwrap();
        assert_eq!(rows(&b), [(0, None, 1)]);
        b.retract_interval(4, Some(8)).unwrap();
        b.retract_interval(5, Some(7)).unwrap();
        assert_eq!(rows(&b), [(0, Some(4), 1), (8, None, 1)]);
        assert!(b.point_at(4).is_none());
        assert_eq!(b.overlapping(4, Some(8)).count(), 0);
        assert_eq!(b.overlapping(3, Some(9)).count(), 2);
        b.put_interval(4, Some(8), [1]).unwrap();
        b.put_interval(3, Some(9), [1]).unwrap();
        assert_eq!(rows(&b), [(0, None, 1)]);
    }

    #[test]
    fn bitmap_uses_pre_edit_ordinals_and_rejects_out_of_bounds() {
        let mut b = TimelineSegmentBlock::new();
        for i in 0..4 {
            b.put_interval(i, Some(i + 1), [i as u8]).unwrap();
        }
        assert!(
            b.apply_retractions(&RoaringBitmap::from_iter([0, 4]))
                .is_err()
        );
        b.apply_retractions(&RoaringBitmap::from_iter([0, 2]))
            .unwrap();
        assert_eq!(rows(&b), [(1, Some(2), 1), (3, Some(4), 3)]);
    }

    #[test]
    fn header_alone_prunes_at_half_open_boundaries() {
        let mut b = TimelineSegmentBlock::new();
        b.put_interval(10, Some(20), b"payload").unwrap();
        let data = b.encode();
        let map = decode_zone_map(&data[..HEADER_LEN]).unwrap();
        assert_eq!(map, b.zone_map());
        for (at, hit) in [(9, false), (10, true), (19, true), (20, false)] {
            assert_eq!(map.may_contain_instant(at), hit);
            assert_eq!(b.point_at(at).is_some(), hit);
            assert_eq!(map.may_overlap_range(at, Some(at + 1)), hit);
            assert_eq!(b.overlapping(at, Some(at + 1)).count(), usize::from(hit));
        }
        assert!(!map.may_overlap_range(20, None));
        for end in [14, 15] {
            assert!(!map.may_overlap_range(15, Some(end)));
            assert_eq!(b.overlapping(15, Some(end)).count(), 0);
            assert!(b.put_interval(15, Some(end), b"x").is_err());
            assert!(b.retract_interval(15, Some(end)).is_err());
        }
        assert_eq!(b.encode(), data);
    }

    #[test]
    fn round_trip_distinguishes_maximum_instant_from_infinity() {
        let mut b = TimelineSegmentBlock::new();
        b.put_interval(i64::MIN, Some(0), b"").unwrap();
        b.put_interval(0, Some(i64::MAX), [0, 255]).unwrap();
        assert!(b.point_at(i64::MAX).is_none());
        assert_eq!(TimelineSegmentBlock::decode(&b.encode()).unwrap(), b);
        b.put_interval(i64::MAX, None, b"last").unwrap();
        let bytes = Bytes::from(b.encode());
        let decoded = TimelineSegmentBlock::decode_bytes(bytes.clone()).unwrap();
        assert_eq!(decoded, b);
        assert_eq!(decoded.zone_map().max_to, None);
        assert_eq!(decoded.point_at(i64::MAX).unwrap().payload, b"last");
        let hit = decoded.overlapping(i64::MAX, None).next().unwrap();
        assert_eq!(
            hit.payload.as_ptr(),
            bytes[bytes.len() - DIGEST - 4..].as_ptr()
        );
    }

    #[test]
    fn rejects_truncation_corruption_and_checksummed_invalid_columns() {
        let mut b = TimelineSegmentBlock::new();
        b.put_interval(1, Some(5), b"a").unwrap();
        b.put_interval(5, Some(9), b"b").unwrap();
        let data = b.encode();
        for n in 0..data.len() {
            assert!(TimelineSegmentBlock::decode(&data[..n]).is_err());
            let mut flipped = data.clone();
            flipped[n] ^= 1;
            assert!(TimelineSegmentBlock::decode(&flipped).is_err());
            if n < HEADER_LEN {
                assert!(decode_zone_map(&flipped).is_err());
            }
        }
        let limit = data.len() - DIGEST;
        let reject = |mut bad: Vec<u8>| {
            let digest = Sha256::digest(&bad[..limit]);
            bad[limit..].copy_from_slice(&digest);
            assert!(TimelineSegmentBlock::decode(&bad).is_err());
        };
        for (index, value) in [
            (0, 0i64),
            (1, 0),
            (1, 4),
            (2, 1),
            (2, -1),
            (3, 10),
            (4, 3),
            (5, 0),
        ] {
            let mut bad = data.clone();
            let pos = HEADER_LEN + index * 8;
            bad[pos..pos + 8].copy_from_slice(&value.to_le_bytes());
            reject(bad);
        }
        let mut unmerged = data;
        unmerged[limit - 1] = b'a';
        reject(unmerged);
    }
}
