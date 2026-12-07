//! Archived batch seals and keyless frame openings from a contiguous run of a segment.

use std::ops::Range;

use bytes::Bytes;
use logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal, Lsn, SegmentGenesis, chain_base};

use {rtdb_value::error::{Anomaly, Result}, crate::{frame_header::FrameOpening, writer_seal::WriterSeal}};

const MAGIC: &[u8] = b"RTDB-SEALS\x04";
const INDEX_STRIDE: u32 = 256;

/// Upper bound on the number of records in a placed segment.
pub const MAX_RECORDS: u64 = 1 << 20;
pub const HEADER_BYTES: u64 = MAGIC.len() as u64 + 29;

#[derive(Debug)]
pub struct Header {
    pub first: u64,
    pub last: u64,
    count: u32,
    genesis_bytes: u32,
    opening_bytes: u32,
    pub birth: bool,
}

impl Header {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes.strip_prefix(MAGIC).ok_or_else(malformed)?;
        let (first, rest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (last, rest) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (count, rest) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
        let (genesis_bytes, rest) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
        let (opening_bytes, birth) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
        let header = Self {
            first: u64::from_be_bytes(*first),
            last: u64::from_be_bytes(*last),
            count: u32::from_be_bytes(*count),
            genesis_bytes: u32::from_be_bytes(*genesis_bytes),
            opening_bytes: u32::from_be_bytes(*opening_bytes),
            birth: match birth { [0] => false, [1] => true, _ => return Err(malformed()) },
        };
        if header.first == 0 || header.last < header.first || header.count == 0
            || header.last - header.first >= MAX_RECORDS
            || u64::from(header.count) > header.last - header.first + 1
            || u64::from(header.opening_bytes) < (header.last - header.first + 1) * 74
        {
            return Err(malformed());
        }
        Ok(header)
    }

    pub fn genesis(&self) -> Range<u64> {
        HEADER_BYTES..HEADER_BYTES + u64::from(self.genesis_bytes)
    }

    pub fn index(&self) -> Range<u64> {
        let start = self.genesis().end;
        start..start + u64::from(self.count.div_ceil(INDEX_STRIDE)) * 8
    }

    fn offsets_end(&self) -> u64 {
        self.index().end + (self.last - self.first + 2) * 4
    }

    pub fn opening_offsets(&self, first: u64, last: u64) -> Result<Range<u64>> {
        if first < self.first || first > last || last > self.last { return Err(malformed()); }
        let start = self.index().end;
        Ok(start + (first - self.first) * 4..start + (last - self.first + 2) * 4)
    }

    pub fn opening_ranges(&self, offsets: &[u8]) -> Result<Vec<Range<u64>>> {
        let (offsets, rem) = offsets.as_chunks::<4>();
        if !rem.is_empty() || offsets.len() < 2 { return Err(malformed()); }
        let base = self.offsets_end();
        offsets.windows(2).map(|ends| {
            let start = u32::from_be_bytes(ends[0]);
            let end = u32::from_be_bytes(ends[1]);
            if end > self.opening_bytes || start >= end { return Err(malformed()); }
            Ok(base + u64::from(start)..base + u64::from(end))
        }).collect()
    }

    pub fn seals_at(&self, index: &[u8], position: u64, max: usize) -> Result<Range<u64>> {
        let (ends, rest) = index.as_chunks::<8>();
        if !rest.is_empty() || ends.len() != self.count.div_ceil(INDEX_STRIDE) as usize
            || ends.last().copied().map(u64::from_be_bytes) != Some(self.last)
            || !(self.first..=self.last).contains(&position)
        {
            return Err(malformed());
        }
        let block = ends.partition_point(|end| u64::from_be_bytes(*end) < position);
        self.seals(block as u32 * INDEX_STRIDE, max.saturating_add(INDEX_STRIDE as usize - 1))
    }

    fn seals(&self, ordinal: u32, max: usize) -> Result<Range<u64>> {
        if ordinal >= self.count { return Err(malformed()); }
        let size = BATCH_SEAL_BYTES as u64;
        let base = self.offsets_end() + u64::from(self.opening_bytes);
        let len = max.min((self.count - ordinal) as usize) as u64;
        let start = base + u64::from(ordinal) * size;
        Ok(start..start + len * size)
    }
}

pub fn encode(genesis: &SegmentGenesis, seals: &[BatchSeal], openings: &[FrameOpening]) -> Result<Bytes> {
    let first_batch = seals.first().ok_or_else(malformed)?;
    let first = Lsn(first_batch.previous_last.0.checked_add(1).ok_or_else(malformed)?);
    let last = seals.last().ok_or_else(malformed)?.last;
    let count = u32::try_from(seals.len()).map_err(|_| malformed())?;
    let frames = last.0.checked_sub(first.0).and_then(|span| span.checked_add(1)).ok_or_else(malformed)?;
    if first < genesis.base || frames > MAX_RECORDS || frames != openings.len() as u64 || !genesis.well_formed() {
        return Err(malformed());
    }

    let birth = openings.first().is_some_and(|opening| opening.header.birth().is_some());
    if birth && (first != genesis.base || first_batch.last != first) { return Err(malformed()); }
    if openings.iter().skip(1).any(|opening| opening.header.birth().is_some()) { return Err(malformed()); }
    let start = first_batch.previous_last;
    let mut previous_last = start;
    let mut previous = if first == genesis.base { chain_base(genesis.id()) } else { first_batch.previous };
    for batch in seals {
        if batch.previous_last != previous_last || batch.previous != previous
            || !batch.span_valid(genesis.base) || !batch.verifies_batch(&genesis.header())
        {
            return Err(malformed());
        }
        let from = usize::try_from(batch.previous_last.0 - start.0).map_err(|_| malformed())?;
        let end = usize::try_from(batch.last.0 - start.0).map_err(|_| malformed())?;
        let commits = openings.get(from..end).ok_or_else(malformed)?.iter().map(FrameOpening::commitment).collect::<Result<Vec<_>>>()?;
        if !batch.matches_plain_commits(commits.into_iter()) { return Err(malformed()); }
        (previous_last, previous) = (batch.last, batch.chain);
    }

    let genesis_bytes = genesis.bytes();
    let mut payload = Vec::new();
    let mut offsets = vec![0];
    for opening in openings {
        payload.extend(opening.encode()?);
        offsets.push(u32::try_from(payload.len()).map_err(|_| malformed())?);
    }
    let header = Header {
        first: first.0, last: last.0, count, genesis_bytes: u32::try_from(genesis_bytes.len()).map_err(|_| malformed())?,
        opening_bytes: *offsets.last().ok_or_else(malformed)?, birth,
    };
    let length = usize::try_from(header.seals(0, seals.len())?.end).map_err(|_| malformed())?;
    let mut bytes = Vec::with_capacity(length);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&first.0.to_be_bytes());
    bytes.extend_from_slice(&last.0.to_be_bytes());
    bytes.extend_from_slice(&count.to_be_bytes());
    bytes.extend_from_slice(&header.genesis_bytes.to_be_bytes());
    bytes.extend_from_slice(&header.opening_bytes.to_be_bytes());
    bytes.push(u8::from(header.birth));
    bytes.extend_from_slice(&genesis_bytes);
    for block in seals.chunks(INDEX_STRIDE as usize) {
        bytes.extend_from_slice(&block.last().ok_or_else(malformed)?.last.0.to_be_bytes());
    }
    for offset in offsets { bytes.extend_from_slice(&offset.to_be_bytes()); }
    bytes.extend(payload);
    for seal in seals { seal.put(&mut bytes); }
    Ok(bytes.into())
}

/// Verifies a window starting at the seal that contains `position`.
pub fn evidence(
    header: &Header, genesis: &[u8], seals: &[u8], database: uuid::Uuid, segment: u128, position: u64, max: usize,
) -> Result<Vec<WriterSeal>> {
    let genesis = SegmentGenesis::decode(genesis).ok_or_else(malformed)?;
    if !genesis.well_formed() || genesis.id().0 != segment || genesis.base.0 > header.first
        || (header.birth && genesis.base.0 != header.first)
        || crate::log_address::database(&genesis.db) != database
    {
        return Err(malformed());
    }
    let (batches, rest) = seals.as_chunks::<BATCH_SEAL_BYTES>();
    if !rest.is_empty() { return Err(malformed()); }
    let first = batches.partition_point(|batch| {
        BatchSeal::decode(batch).is_some_and(|seal| seal.last.0 < position)
    });
    let mut previous = None;
    let window = batches.get(first..).filter(|window| !window.is_empty()).ok_or_else(malformed)?;
    window.iter().take(max).map(|bytes| {
        let batch = BatchSeal::decode(bytes).ok_or_else(malformed)?;
        if !batch.span_valid(genesis.base) || batch.last.0 > header.last || !batch.verifies_batch(&genesis.header())
            || batch.previous_last.0 < header.first - 1
            || !previous.as_ref().map_or_else(|| batch.holds(Lsn(position)), |before| batch.links_onto(before))
        {
            return Err(malformed());
        }
        previous = Some(batch);
        Ok(WriterSeal { genesis: genesis.clone(), seal: Some(batch) })
    }).collect()
}

pub fn malformed() -> Anomaly {
    Anomaly::fault("rtdb.adapter/cut-evidence", "The committed frame and its Exact seal failed verification")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_batch_index_seeks_to_the_block_that_holds_the_cut() {
        let header = Header { first: 1, last: 513, count: 513, genesis_bytes: 64, opening_bytes: 513 * 74, birth: false };
        let index = [256u64, 512, 513].into_iter().flat_map(u64::to_be_bytes).collect::<Vec<_>>();
        let start = header.offsets_end() + u64::from(header.opening_bytes);
        let size = BATCH_SEAL_BYTES as u64;
        assert_eq!(header.seals_at(&index, 256, 2).unwrap(), start..start + 257 * size);
        assert_eq!(header.seals_at(&index, 257, 2).unwrap(), start + 256 * size..start + 513 * size);
        assert_eq!(header.seals_at(&index, 513, 2).unwrap(), start + 512 * size..start + 513 * size);
    }

    #[test]
    fn a_seal_pack_refuses_the_whole_segment_encoding() {
        let mut bytes = b"RTDB-SEALS\x03".to_vec();
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u32.to_be_bytes());
        bytes.extend(64u32.to_be_bytes());
        bytes.extend(74u32.to_be_bytes());
        bytes.push(0);
        assert!(Header::decode(&bytes).is_err());
    }

    #[test]
    fn a_seal_pack_refuses_the_format_with_plaintext_birth_batches() {
        let mut bytes = b"RTDB-SEALS\x02".to_vec();
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u32.to_be_bytes());
        bytes.extend(64u32.to_be_bytes());
        bytes.extend(0u32.to_be_bytes());
        assert_eq!(Header::decode(&bytes).unwrap_err().code, "rtdb.adapter/cut-evidence");
    }

    #[test]
    fn a_seal_pack_refuses_the_previous_per_cut_encoding() {
        let mut bytes = b"RTDB-CUT\x01".to_vec();
        bytes.resize(HEADER_BYTES as usize, 0);
        assert_eq!(Header::decode(&bytes).unwrap_err().code, "rtdb.adapter/cut-evidence");
    }
}
