//! The plaintext layout of a segment's archived batch seals and frame digests.

use std::ops::Range;

use bytes::Bytes;
use sha2::{Digest as _, Sha256};
use logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal, Lsn, SegmentGenesis, chain_base};

use crate::{Anomaly, Result, writer_seal::WriterSeal};

const MAGIC: &[u8] = b"RTDB-SEALS\x02";
const INDEX_STRIDE: u32 = 256;

/// Even with one seal per record, a placed segment's evidence fits a single upload.
pub const MAX_RECORDS: u64 = 1 << 20;
pub const HEADER_BYTES: u64 = MAGIC.len() as u64 + 28;

#[derive(Debug)]
pub struct Header {
    pub first: u64,
    pub last: u64,
    count: u32,
    genesis_bytes: u32,
    birth_bytes: u32,
}

impl Header {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes.strip_prefix(MAGIC).ok_or_else(malformed)?;
        let (first, rest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (last, rest) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (count, rest) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
        let (genesis_bytes, birth_bytes) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
        let header = Self {
            first: u64::from_be_bytes(*first),
            last: u64::from_be_bytes(*last),
            count: u32::from_be_bytes(*count),
            genesis_bytes: u32::from_be_bytes(*genesis_bytes),
            birth_bytes: u32::from_be_bytes(birth_bytes.try_into().map_err(|_| malformed())?),
        };
        if header.first == 0 || header.last < header.first || header.count == 0
            || header.last - header.first >= MAX_RECORDS
            || u64::from(header.count) > header.last - header.first + 1
        {
            return Err(malformed());
        }
        Ok(header)
    }

    pub fn birth(&self) -> Result<Option<Range<u64>>> {
        if self.birth_bytes == 0 { return Ok(None); }
        let start = self.seals(0, self.count as usize)?.end;
        Ok(Some(start..start + u64::from(self.birth_bytes)))
    }

    pub fn genesis(&self) -> Range<u64> {
        HEADER_BYTES..HEADER_BYTES + u64::from(self.genesis_bytes)
    }

    pub fn index(&self) -> Range<u64> {
        let start = self.genesis().end;
        start..start + u64::from(self.count.div_ceil(INDEX_STRIDE)) * 8
    }

    pub fn frame(&self, position: u64) -> Result<Range<u64>> {
        if !(self.first..=self.last).contains(&position) { return Err(malformed()); }
        let start = self.index().end + (position - self.first) * 32;
        Ok(start..start + 32)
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
        let base = self.frame(self.last)?.end;
        let len = max.min((self.count - ordinal) as usize) as u64;
        let start = base + u64::from(ordinal) * size;
        Ok(start..start + len * size)
    }
}

pub fn encode(genesis: &SegmentGenesis, seals: &[BatchSeal], digests: &[u8]) -> Result<Bytes> {
    encode_with_birth(genesis, seals, digests, None)
}

pub fn encode_with_birth(genesis: &SegmentGenesis, seals: &[BatchSeal], digests: &[u8], birth: Option<&[u8]>) -> Result<Bytes> {
    let first = genesis.base;
    let last = seals.last().ok_or_else(malformed)?.last;
    let count = u32::try_from(seals.len()).map_err(|_| malformed())?;
    let genesis_bytes = genesis.bytes();
    let birth_bytes = u32::try_from(birth.map_or(0, <[u8]>::len)).map_err(|_| malformed())?;
    let header = Header { first: first.0, last: last.0, count, genesis_bytes: u32::try_from(genesis_bytes.len()).map_err(|_| malformed())?, birth_bytes };
    if let Some(birth) = birth {
        let (digest, _) = digests.split_first_chunk::<32>().ok_or_else(malformed)?;
        check_birth(first.0, seals.first().ok_or_else(malformed)?, digest, birth)?;
    }
    let frames = last.0.checked_sub(first.0).and_then(|span| span.checked_add(1)).ok_or_else(malformed)?;
    if frames > MAX_RECORDS || frames * 32 != digests.len() as u64 || !genesis.well_formed() { return Err(malformed()); }

    let mut previous_last = genesis.predecessor_end();
    let mut previous = chain_base(genesis.id());
    for batch in seals {
        if batch.previous_last != previous_last || batch.previous != previous
            || !batch.span_valid(genesis.base) || !batch.verifies_batch(&genesis.header())
        {
            return Err(malformed());
        }
        (previous_last, previous) = (batch.last, batch.chain);
    }
    let length = usize::try_from(header.seals(0, seals.len())?.end + u64::from(birth_bytes)).map_err(|_| malformed())?;
    let mut bytes = Vec::with_capacity(length);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&first.0.to_be_bytes());
    bytes.extend_from_slice(&last.0.to_be_bytes());
    bytes.extend_from_slice(&count.to_be_bytes());
    bytes.extend_from_slice(&header.genesis_bytes.to_be_bytes());
    bytes.extend_from_slice(&birth_bytes.to_be_bytes());
    bytes.extend_from_slice(&genesis_bytes);
    for block in seals.chunks(INDEX_STRIDE as usize) {
        bytes.extend_from_slice(&block.last().ok_or_else(malformed)?.last.0.to_be_bytes());
    }
    bytes.extend_from_slice(digests);
    for seal in seals { seal.put(&mut bytes); }
    bytes.extend_from_slice(birth.unwrap_or_default());
    Ok(bytes.into())
}

/// Verifies a window starting at the seal that contains `position`.
pub fn evidence(
    header: &Header, genesis: &[u8], seals: &[u8], database: uuid::Uuid, segment: u128, position: u64, max: usize,
) -> Result<Vec<WriterSeal>> {
    let genesis = SegmentGenesis::decode(genesis).ok_or_else(malformed)?;
    if !genesis.well_formed() || genesis.id().0 != segment || genesis.base.0 != header.first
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
            || !previous.as_ref().map_or_else(|| batch.holds(Lsn(position)), |before| batch.links_onto(before))
        {
            return Err(malformed());
        }
        previous = Some(batch);
        Ok(WriterSeal { genesis: genesis.clone(), seal: Some(batch) })
    }).collect()
}

pub fn check_birth(first: u64, seal: &BatchSeal, digest: &[u8; 32], frame: &[u8]) -> Result<()> {
    if frame.is_empty() || seal.last.0 != first || seal.previous_last.0.checked_add(1) != Some(first)
        || *digest != <[u8; 32]>::from(Sha256::digest(frame))
    {
        return Err(malformed());
    }
    Ok(())
}

pub fn malformed() -> Anomaly {
    Anomaly::fault("rtdb.adapter/cut-evidence", "The committed frame and its Exact seal failed verification")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_batch_index_seeks_to_the_block_that_holds_the_cut() {
        let header = Header { first: 1, last: 513, count: 513, genesis_bytes: 64, birth_bytes: 0 };
        let index = [256u64, 512, 513].into_iter().flat_map(u64::to_be_bytes).collect::<Vec<_>>();
        let start = header.frame(513).unwrap().end;
        let size = BATCH_SEAL_BYTES as u64;
        assert_eq!(header.seals_at(&index, 256, 2).unwrap(), start..start + 257 * size);
        assert_eq!(header.seals_at(&index, 257, 2).unwrap(), start + 256 * size..start + 513 * size);
        assert_eq!(header.seals_at(&index, 513, 2).unwrap(), start + 512 * size..start + 513 * size);
    }

    #[test]
    fn a_seal_pack_refuses_the_format_without_birth_batches() {
        let mut bytes = b"RTDB-SEALS\x01".to_vec();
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
