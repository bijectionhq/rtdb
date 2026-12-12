//! Archived batch seals and keyless frame openings from a contiguous run of a segment.

use std::ops::Range;

use bytes::Bytes;
use logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal, Lsn, SegmentGenesis, chain_base};

use {rtdb_value::error::{Anomaly, Result}, rtdb_history::frame_header::FrameOpening, crate::writer_seal::WriterSeal};

const MAGIC: &[u8] = b"RTDB-SEALS\x04";
const INDEX_STRIDE: u32 = 256;

/// Upper bound on the number of records in a placed segment.
pub const MAX_RECORDS: u64 = 1 << 20;
pub const HEADER_BYTES: u64 = MAGIC.len() as u64 + 29;

/// One opening byte slice in a seal pack, tagged by whether its slot holds the pack's genesis frame
/// or a continuing frame so each variant enforces its own floor and decodes only its own header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpeningRange {
    Genesis(Range<u64>),
    Continuing(Range<u64>),
}

impl OpeningRange {
    pub fn range(&self) -> Range<u64> {
        match self {
            Self::Genesis(range) | Self::Continuing(range) => range.clone(),
        }
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<FrameOpening> {
        match self {
            Self::Genesis(_) => FrameOpening::decode_genesis(bytes),
            Self::Continuing(_) => FrameOpening::decode_continuing(bytes),
        }
    }
}

#[derive(Debug)]
pub struct Header {
    pub first: Lsn,
    pub last: Lsn,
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
            first: Lsn(u64::from_be_bytes(*first)),
            last: Lsn(u64::from_be_bytes(*last)),
            count: u32::from_be_bytes(*count),
            genesis_bytes: u32::from_be_bytes(*genesis_bytes),
            opening_bytes: u32::from_be_bytes(*opening_bytes),
            birth: match birth { [0] => false, [1] => true, _ => return Err(malformed()) },
        };
        if header.first == Lsn(0) || header.last < header.first || header.count == 0
            || header.last.0 - header.first.0 >= MAX_RECORDS
            || u64::from(header.count) > header.last.0 - header.first.0 + 1
        {
            return Err(malformed());
        }
        let frames = header.last.0 - header.first.0 + 1;
        let min_openings = if header.birth {
            FrameOpening::MIN_GENESIS_BYTES as u64 + (frames - 1) * FrameOpening::MIN_CONTINUING_BYTES as u64
        } else {
            frames * FrameOpening::MIN_CONTINUING_BYTES as u64
        };
        if u64::from(header.opening_bytes) < min_openings {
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
        self.index().end + (self.last.0 - self.first.0 + 2) * 4
    }

    pub fn opening_offsets(&self, first: Lsn, last: Lsn) -> Result<Range<u64>> {
        if first < self.first || first > last || last > self.last { return Err(malformed()); }
        let start = self.index().end;
        Ok(start + (first.0 - self.first.0) * 4..start + (last.0 - self.first.0 + 2) * 4)
    }

    pub fn opening_ranges(&self, first: Lsn, last: Lsn, offsets: &[u8]) -> Result<Vec<OpeningRange>> {
        if first < self.first || first > last || last > self.last { return Err(malformed()); }
        let (offsets, rem) = offsets.as_chunks::<4>();
        if !rem.is_empty() || offsets.len() as u64 != last.0 - first.0 + 2 { return Err(malformed()); }
        let base = self.offsets_end();
        offsets.windows(2).enumerate().map(|(index, ends)| {
            let start = u32::from_be_bytes(ends[0]);
            let end = u32::from_be_bytes(ends[1]);
            let len = end.checked_sub(start).ok_or_else(malformed)?;
            if end > self.opening_bytes { return Err(malformed()); }
            let range = base + u64::from(start)..base + u64::from(end);
            if self.birth && first == self.first && index == 0 {
                if (len as usize) < FrameOpening::MIN_GENESIS_BYTES { return Err(malformed()); }
                Ok(OpeningRange::Genesis(range))
            } else {
                if (len as usize) < FrameOpening::MIN_CONTINUING_BYTES { return Err(malformed()); }
                Ok(OpeningRange::Continuing(range))
            }
        }).collect()
    }

    pub fn seals_at(&self, index: &[u8], position: Lsn, max: usize) -> Result<Range<u64>> {
        let (ends, rest) = index.as_chunks::<8>();
        if !rest.is_empty() || ends.len() != self.count.div_ceil(INDEX_STRIDE) as usize
            || ends.last().copied().map(|end| Lsn(u64::from_be_bytes(end))) != Some(self.last)
            || !(self.first..=self.last).contains(&position)
        {
            return Err(malformed());
        }
        let block = ends.partition_point(|end| Lsn(u64::from_be_bytes(*end)) < position);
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
        first, last, count, genesis_bytes: u32::try_from(genesis_bytes.len()).map_err(|_| malformed())?,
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
    header: &Header, genesis: &[u8], seals: &[u8], database: uuid::Uuid, segment: u128, position: Lsn, max: usize,
) -> Result<Vec<WriterSeal>> {
    let genesis = SegmentGenesis::decode(genesis).ok_or_else(malformed)?;
    if !genesis.well_formed() || genesis.id().0 != segment || genesis.base > header.first
        || (header.birth && genesis.base != header.first)
        || crate::log_address::database(&genesis.db) != database
    {
        return Err(malformed());
    }
    let (batches, rest) = seals.as_chunks::<BATCH_SEAL_BYTES>();
    if !rest.is_empty() { return Err(malformed()); }
    let first = batches.partition_point(|batch| {
        BatchSeal::decode(batch).is_some_and(|seal| seal.last < position)
    });
    let mut previous = None;
    let window = batches.get(first..).filter(|window| !window.is_empty()).ok_or_else(malformed)?;
    window.iter().take(max).map(|bytes| {
        let batch = BatchSeal::decode(bytes).ok_or_else(malformed)?;
        if !batch.span_valid(genesis.base) || batch.last > header.last || !batch.verifies_batch(&genesis.header())
            || batch.previous_last.0 < header.first.0 - 1
            || !previous.as_ref().map_or_else(|| batch.holds(position), |before| batch.links_onto(before))
        {
            return Err(malformed());
        }
        previous = Some(batch);
        Ok(WriterSeal { genesis: genesis.clone(), seal: Some(batch) })
    }).collect()
}

pub fn malformed() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_EVIDENCE, "The committed frame and its Exact seal failed verification")
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{
        CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PoolId, Predecessor,
        Signer, Zone, plain_root,
    };
    use rtdb_history::lineage::Birth;
    use rtdb_value::coord::{DatabaseId, WriterEpoch};

    use rtdb_history::frame_header::{
        ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, hiding_digest, record_leaf,
    };

    use super::*;

    fn test_genesis(signer: &Signer, base: Lsn) -> SegmentGenesis {
        let members = (1..=3)
            .map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap() })
            .collect();
        SegmentGenesis {
            domain: logkeeper_contract::DomainId::new("domain").unwrap(),
            format: LOG_FORMAT,
            db: DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap(), db: DbId(7) },
            feed_key: FeedKey::new(b"db-7".to_vec()).unwrap(),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base,
            predecessor: Predecessor::Empty,
            members,
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(base.0 - 1 + logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor: 0,
        }
    }

    fn header_bytes(first: u64, last: u64, count: u32, genesis_bytes: u32, opening_bytes: u32, birth: bool) -> Vec<u8> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&first.to_be_bytes());
        bytes.extend_from_slice(&last.to_be_bytes());
        bytes.extend_from_slice(&count.to_be_bytes());
        bytes.extend_from_slice(&genesis_bytes.to_be_bytes());
        bytes.extend_from_slice(&opening_bytes.to_be_bytes());
        bytes.push(u8::from(birth));
        bytes
    }

    #[test]
    fn the_batch_index_seeks_to_the_block_that_holds_the_cut() {
        let header = Header {
            first: Lsn(1),
            last: Lsn(513),
            count: 513,
            genesis_bytes: 64,
            opening_bytes: 513 * FrameOpening::MIN_CONTINUING_BYTES as u32,
            birth: false,
        };
        let index = [256u64, 512, 513].into_iter().flat_map(u64::to_be_bytes).collect::<Vec<_>>();
        let start = header.offsets_end() + u64::from(header.opening_bytes);
        let size = BATCH_SEAL_BYTES as u64;
        assert_eq!(header.seals_at(&index, Lsn(256), 2).unwrap(), start..start + 257 * size);
        assert_eq!(header.seals_at(&index, Lsn(257), 2).unwrap(), start + 256 * size..start + 513 * size);
        assert_eq!(header.seals_at(&index, Lsn(513), 2).unwrap(), start + 512 * size..start + 513 * size);
    }

    #[test]
    fn seal_pack_header_and_ranges_follow_the_genesis_continuing_split() {
        let continuing_min = FrameOpening::MIN_CONTINUING_BYTES as u32;
        let genesis_min = FrameOpening::MIN_GENESIS_BYTES as u32;

        let continuing_only = Header::decode(&header_bytes(2, 4, 3, 64, 3 * continuing_min, false)).unwrap();
        assert!(!continuing_only.birth);
        assert_eq!(
            Header::decode(&header_bytes(2, 4, 3, 64, 3 * continuing_min - 1, false)).unwrap_err().code.name,
            "rtdb.adapter/cut-evidence",
        );

        let birth_pack = Header::decode(&header_bytes(1, 3, 3, 64, genesis_min + 2 * continuing_min, true)).unwrap();
        assert!(birth_pack.birth);
        assert_eq!(
            Header::decode(&header_bytes(1, 3, 3, 64, genesis_min + 2 * continuing_min - 1, true)).unwrap_err().code.name,
            "rtdb.adapter/cut-evidence",
        );
        assert_eq!(
            Header::decode(&header_bytes(1, 3, 3, 64, 3 * continuing_min, true)).unwrap_err().code.name,
            "rtdb.adapter/cut-evidence",
        );

        let offsets: Vec<u8> = [0u32, genesis_min, genesis_min + continuing_min, genesis_min + 2 * continuing_min]
            .into_iter().flat_map(u32::to_be_bytes).collect();
        let slots = birth_pack.opening_ranges(Lsn(1), Lsn(3), &offsets).unwrap();
        assert!(matches!(slots.as_slice(), [OpeningRange::Genesis(_), OpeningRange::Continuing(_), OpeningRange::Continuing(_)]));

        let short_genesis: Vec<u8> = [0u32, continuing_min, 2 * continuing_min, genesis_min + 2 * continuing_min]
            .into_iter().flat_map(u32::to_be_bytes).collect();
        assert_eq!(birth_pack.opening_ranges(Lsn(1), Lsn(3), &short_genesis).unwrap_err().code.name, "rtdb.adapter/cut-evidence");

        let signer = Signer::generate().unwrap();
        let genesis = test_genesis(&signer, Lsn(1));
        let birth_opening = FrameOpening {
            header: FrameHeader::Genesis { segment: genesis.id(),
                tenancy: None,
                birth: Birth::Created {
                    database: DatabaseId(crate::log_address::database(&genesis.db).into_bytes()),
                    writer_epoch: WriterEpoch(1),
                },
                coordinates: FrameCoordinates::default(),
                digest: hiding_digest(&[1; 32], b""),
            },
            record_leaf: record_leaf(&[1; 32], b""),
        };
        let untimed_opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), idle_rounds: Vec::new(),
                tenancy: None,
                time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(),
                digest: hiding_digest(&[2; 32], b"beacon"),
                placed: false, commitment: None,
            }),
            record_leaf: record_leaf(&[2; 32], b"beacon"),
        };
        assert_eq!(birth_opening.encode().unwrap().len(), FrameOpening::MIN_GENESIS_BYTES);
        assert_eq!(untimed_opening.encode().unwrap().len(), FrameOpening::MIN_CONTINUING_BYTES);

        let first_commit = birth_opening.commitment().unwrap();
        let first_seal = BatchSeal::sign_batch(
            &signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32],
            plain_root(Lsn(1), [first_commit].into_iter()).unwrap(), Lsn(1),
        );
        let second_commit = untimed_opening.commitment().unwrap();
        let second_seal = BatchSeal::sign_batch(
            &signer, genesis.id(), Lsn(2), Lsn(1), first_seal.chain, [9; 32],
            plain_root(Lsn(2), [second_commit].into_iter()).unwrap(), Lsn(2),
        );

        let packed = encode(&genesis, &[first_seal, second_seal], &[birth_opening.clone(), untimed_opening.clone()]).unwrap();
        let decoded_header = Header::decode(&packed[..HEADER_BYTES as usize]).unwrap();
        assert!(decoded_header.birth);
        let offsets_range = decoded_header.opening_offsets(Lsn(1), Lsn(2)).unwrap();
        let slots = decoded_header.opening_ranges(Lsn(1), Lsn(2), &packed[offsets_range.start as usize..offsets_range.end as usize]).unwrap();
        assert_eq!(slots.len(), 2);
        let first_bytes = &packed[slots[0].range().start as usize..slots[0].range().end as usize];
        let second_bytes = &packed[slots[1].range().start as usize..slots[1].range().end as usize];
        assert_eq!(slots[0].decode(first_bytes).unwrap(), birth_opening);
        assert_eq!(slots[1].decode(second_bytes).unwrap(), untimed_opening);
        assert!(slots[0].decode(second_bytes).is_err());
        assert!(slots[1].decode(first_bytes).is_err());

        let continuing_pack = encode(&genesis, &[second_seal], &[untimed_opening.clone()]).unwrap();
        let continuing_header = Header::decode(&continuing_pack[..HEADER_BYTES as usize]).unwrap();
        assert!(!continuing_header.birth);
        let offsets_range = continuing_header.opening_offsets(Lsn(2), Lsn(2)).unwrap();
        let slots = continuing_header.opening_ranges(Lsn(2), Lsn(2), &continuing_pack[offsets_range.start as usize..offsets_range.end as usize]).unwrap();
        assert!(matches!(slots.as_slice(), [OpeningRange::Continuing(_)]));
        let bytes = &continuing_pack[slots[0].range().start as usize..slots[0].range().end as usize];
        assert_eq!(slots[0].decode(bytes).unwrap(), untimed_opening);
        assert!(slots[0].decode(first_bytes).is_err());
    }

    #[test]
    fn a_seal_pack_refuses_the_whole_segment_encoding() {
        let mut bytes = b"RTDB-SEALS\x03".to_vec();
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u32.to_be_bytes());
        bytes.extend(64u32.to_be_bytes());
        bytes.extend((FrameOpening::MIN_CONTINUING_BYTES as u32).to_be_bytes());
        bytes.push(0);
        assert!(Header::decode(&bytes).is_err());
    }

    #[test]
    fn a_seal_pack_preserves_a_timed_control_mark_across_decreasing_physical_times() {
        use crate::sealed_frame::SealedFrames;
        use crate::segment_log::commitment::{FrameTime, StoredFrame, frame_evidence};
        use rtdb_history::frame_header::{ControlCommitment, ControlKind, FrameStream, HeaderCommitment};
        use rtdb_value::timestamp::Timestamp;

        let signer = Signer::generate().unwrap();
        let genesis = test_genesis(&signer, Lsn(1));
        let mark = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), idle_rounds: Vec::new(),
                tenancy: None,
                time: ContinuingTime::Committed(Timestamp(20)),
                coordinates: FrameCoordinates { stream: FrameStream::Control, offset: 3, ordinal: 0 },
                digest: [1; 32], placed: true,
                commitment: Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: [2; 32] })),
            }),
            record_leaf: [3; 32],
        };
        let home = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), idle_rounds: Vec::new(),
                tenancy: None,
                time: ContinuingTime::Committed(Timestamp(10)),
                coordinates: FrameCoordinates::aligned(1),
                digest: [4; 32], placed: true, commitment: None,
            }),
            record_leaf: [5; 32],
        };
        let openings = [mark, home];
        let commits = openings.iter().map(|opening| opening.commitment().unwrap());
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(3), Lsn(1), [6; 32], [7; 32],
            plain_root(Lsn(2), commits).unwrap(), Lsn(3));
        let packed = encode(&genesis, &[seal], &openings).unwrap();
        let header = Header::decode(&packed[..HEADER_BYTES as usize]).unwrap();
        let offsets = header.opening_offsets(Lsn(2), Lsn(3)).unwrap();
        let slots = header.opening_ranges(Lsn(2), Lsn(3), &packed[offsets.start as usize..offsets.end as usize]).unwrap();
        let reopened = slots.into_iter().map(|slot| {
            let range = slot.range();
            slot.decode(&packed[range.start as usize..range.end as usize]).unwrap()
        }).collect::<Vec<_>>();
        let exact = SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, reopened).unwrap().take(Lsn(2)).unwrap();
        exact.verify().unwrap();
        assert_eq!(exact.frame.opening.header.system_time(), Some(Timestamp(20)));

        let stored = |opening| StoredFrame { opening, ciphertext: b"frame" }.encode().unwrap();
        assert!(matches!(frame_evidence(&stored(openings[0].clone())).unwrap().1, FrameTime::Control));
        assert!(matches!(frame_evidence(&stored(openings[1].clone())).unwrap().1, FrameTime::Batch(10)));
    }

    #[test]
    fn a_seal_pack_refuses_the_format_with_plaintext_birth_batches() {
        let mut bytes = b"RTDB-SEALS\x02".to_vec();
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u32.to_be_bytes());
        bytes.extend(64u32.to_be_bytes());
        bytes.extend(0u32.to_be_bytes());
        assert_eq!(Header::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/cut-evidence");
    }

    #[test]
    fn a_seal_pack_refuses_the_previous_per_cut_encoding() {
        let mut bytes = b"RTDB-CUT\x01".to_vec();
        bytes.resize(HEADER_BYTES as usize, 0);
        assert_eq!(Header::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/cut-evidence");
    }
}
