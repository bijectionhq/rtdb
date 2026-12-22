//! Archived batch seals and keyless frame openings from a contiguous run of a segment.

use std::ops::Range;

use bytes::Bytes;
use logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal, Lsn, Replication, SegmentGenesis};
use rtdb_history::writer_evidence::VerifiedSeal;

use {rtdb_value::error::{Anomaly, Result}, rtdb_history::frame_header::FrameOpening, crate::writer_seal::WriterSeal};

mod seek;
mod window;
use window::Window;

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
        let ordinal = block as u32 * INDEX_STRIDE;
        let remaining = self.count.checked_sub(ordinal).ok_or_else(malformed)?;
        let before = if block == 0 { self.first.0.checked_sub(1).ok_or_else(malformed)? }
            else { u64::from_be_bytes(ends[block - 1]) };
        let through = u64::from_be_bytes(*ends.get(block).ok_or_else(malformed)?);
        let span = through.checked_sub(before).ok_or_else(malformed)?;
        let offset = position.0.checked_sub(before).and_then(|d| d.checked_sub(1)).ok_or_else(malformed)?;
        let (skip, len) = seek::select(
            remaining.min(INDEX_STRIDE), span, offset, remaining, max, self.birth && block == 0,
        ).ok_or_else(malformed)?;
        self.seals(ordinal + skip, len as usize)
    }

    fn seals(&self, ordinal: u32, max: usize) -> Result<Range<u64>> {
        let base = self.offsets_end() + u64::from(self.opening_bytes);
        let (start, end) = seek::extent(base, self.count, ordinal, max).ok_or_else(malformed)?;
        Ok(start..end)
    }
}

pub fn encode(genesis: &SegmentGenesis, seals: &[BatchSeal], openings: &[FrameOpening], replication: Replication) -> Result<Bytes> {
    let first_batch = seals.first().ok_or_else(malformed)?;
    let first = Lsn(first_batch.previous_last.0.checked_add(1).ok_or_else(malformed)?);
    let last = seals.last().ok_or_else(malformed)?.last;
    let count = u32::try_from(seals.len()).map_err(|_| malformed())?;
    let frames = last.0.checked_sub(first.0).and_then(|span| span.checked_add(1)).ok_or_else(malformed)?;
    if first < genesis.base || frames > MAX_RECORDS || frames != openings.len() as u64 || !genesis.well_formed_with_replication(replication) {
        return Err(malformed());
    }

    let birth = openings.first().is_some_and(|opening| opening.header.is_genesis());
    let segment = genesis.id();
    let start = first_batch.previous_last;
    let window = Window { before: start, at: first, through: last };
    window.collect(seals, |batch| VerifiedSeal::verify(genesis, batch).ok(), |verified| {
        let batch = verified.seal();
        let from = usize::try_from(batch.previous_last.0 - start.0).map_err(|_| malformed())?;
        let end = usize::try_from(batch.last.0 - start.0).map_err(|_| malformed())?;
        let commits = openings.get(from..end).ok_or_else(malformed)?.iter().enumerate().map(|(index, opening)| {
            if opening.header.segment() != segment || opening.batch_position(genesis, batch, index as u64).is_none() {
                return Err(malformed());
            }
            opening.commitment()
        }).collect::<Result<Vec<_>>>()?;
        if !batch.matches_plain_commits(commits.into_iter()) { return Err(malformed()); }
        Ok(())
    }, malformed)?;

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
    replication: Replication,
) -> Result<Vec<WriterSeal>> {
    let genesis = SegmentGenesis::decode(genesis).ok_or_else(malformed)?;
    if !genesis.well_formed_with_replication(replication) || genesis.id().0 != segment || genesis.base > header.first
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
    let suffix = batches.get(first..).filter(|words| !words.is_empty()).ok_or_else(malformed)?;
    let window = Window { before: Lsn(header.first.0 - 1), at: position, through: header.last };
    window.collect(&suffix[..max.min(suffix.len())], |bytes| {
        VerifiedSeal::verify(&genesis, &BatchSeal::decode(bytes)?).ok()
    }, |verified| {
        Ok(WriterSeal { genesis: genesis.clone(), seal: Some(*verified.seal()) })
    }, malformed)
}

pub fn malformed() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_EVIDENCE, "The committed frame and its Exact seal failed verification")
}

#[cfg(test)]
pub(crate) mod tests {
    use logkeeper_contract::{
        CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, Predecessor,
        Signer, Zone, chain_base, plain_root,
    };
    use rtdb_history::lineage::Birth;
    use rtdb_value::coord::{DatabaseId, WriterEpoch};

    use rtdb_history::frame_header::{
        ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, hiding_digest, record_leaf,
    };

    use super::*;

    pub(crate) fn test_genesis(signer: &Signer, base: Lsn) -> SegmentGenesis {
        let members = (1..=3)
            .map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) })
            .collect();
        logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT,
            db: DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool"), db: DbId(7) },
            feed_key: FeedKey::new(b"db-7".to_vec()).unwrap(),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base,
            predecessor: Predecessor::Empty,
            members,
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(base.0 - 1 + logkeeper_contract::MAX_SEGMENT_RECORDS),
        })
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
    fn the_batch_index_reads_only_the_possible_owners_and_requested_suffix() {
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
        assert_eq!(header.seals_at(&index, Lsn(256), 2).unwrap(), start + 255 * size..start + 257 * size);
        assert_eq!(header.seals_at(&index, Lsn(257), 2).unwrap(), start + 256 * size..start + 258 * size);
        assert_eq!(header.seals_at(&index, Lsn(513), 2).unwrap(), start + 512 * size..start + 513 * size);
        assert_eq!(header.seals_at(&index, Lsn(513), usize::MAX).unwrap(), start + 512 * size..start + 513 * size);
        assert_eq!(header.seals_at(&index, Lsn(1), 0).unwrap(), start..start);
    }

    #[test]
    fn ambiguous_boundaries_and_a_singleton_birth_have_distinct_read_costs() {
        let mut header = Header {
            first: Lsn(1), last: Lsn(7), count: 4, genesis_bytes: 64,
            opening_bytes: 7 * FrameOpening::MIN_CONTINUING_BYTES as u32, birth: false,
        };
        let index = 7u64.to_be_bytes();
        let start = header.offsets_end() + u64::from(header.opening_bytes);
        let size = BATCH_SEAL_BYTES as u64;
        assert_eq!(header.seals_at(&index, Lsn(2), 1).unwrap(), start..start + 2 * size);
        assert_eq!(header.seals_at(&index, Lsn(4), 1).unwrap(), start..start + 4 * size);
        assert_eq!(header.seals_at(&index, Lsn(6), 1).unwrap(), start + 2 * size..start + 4 * size);
        header.birth = true;
        assert_eq!(header.seals_at(&index, Lsn(1), 1).unwrap(), start..start + size);
        assert_eq!(header.seals_at(&index, Lsn(2), 1).unwrap(), start + size..start + 2 * size);
        assert_eq!(header.seals_at(&index, Lsn(4), 1).unwrap(), start + size..start + 4 * size);
        assert!(seek::select(2, 8193, 0, 2, 1, false).is_none());
        assert_eq!(seek::select(2, 8192, 4095, 2, 1, false), Some((0, 1)));
        assert_eq!(seek::select(2, 8192, 4096, 2, 1, false), Some((1, 1)));
        assert!(seek::select(2, 4098, 0, 2, 1, true).is_none());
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
                time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(),
                digest: hiding_digest(&[2; 32], b"beacon"),
                commitment: None,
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

        let packed = encode(&genesis, &[first_seal, second_seal], &[birth_opening.clone(), untimed_opening.clone()], Replication::Standard).unwrap();
        let decoded_header = Header::decode(&packed[..HEADER_BYTES as usize]).unwrap();
        assert!(decoded_header.birth);
        let page = |seals: &[BatchSeal], at, max| {
            let mut encoded = Vec::new();
            for batch in seals { batch.put(&mut encoded); }
            evidence(&decoded_header, &genesis.bytes(), &encoded, crate::log_address::database(&genesis.db),
                genesis.id().0, Lsn(at), max, Replication::Standard)
        };
        let pair = [first_seal, second_seal];
        let opened = page(&pair, 1, 2).unwrap();
        assert_eq!(opened.iter().map(|w| w.seal.unwrap()).collect::<Vec<_>>(), pair);
        assert_eq!(page(&pair, 2, 1).unwrap()[0].seal, Some(second_seal));
        assert!(page(&[second_seal], 1, 1).is_err());
        assert!(page(&[first_seal, first_seal, second_seal], 1, 3).is_err());
        let bad_end = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(2), Lsn(1), first_seal.chain,
            second_seal.chain, second_seal.plain_root, Lsn(genesis.last_allowed.0 + 1));
        let bad_link = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(2), Lsn(1), [6; 32],
            second_seal.chain, second_seal.plain_root, Lsn(2));
        for second in [bad_end, bad_link] {
            let seals = [first_seal, second];
            assert!(encode(&genesis, &seals, &[birth_opening.clone(), untimed_opening.clone()], Replication::Standard).is_err());
            assert!(page(&seals, 1, 2).is_err());
            assert_eq!(page(&seals, 1, 1).unwrap()[0].seal, Some(first_seal));
        }
        let offsets_range = decoded_header.opening_offsets(Lsn(1), Lsn(2)).unwrap();
        let slots = decoded_header.opening_ranges(Lsn(1), Lsn(2), &packed[offsets_range.start as usize..offsets_range.end as usize]).unwrap();
        assert_eq!(slots.len(), 2);
        let first_bytes = &packed[slots[0].range().start as usize..slots[0].range().end as usize];
        let second_bytes = &packed[slots[1].range().start as usize..slots[1].range().end as usize];
        assert_eq!(slots[0].decode(first_bytes).unwrap(), birth_opening);
        assert_eq!(slots[1].decode(second_bytes).unwrap(), untimed_opening);
        assert!(slots[0].decode(second_bytes).is_err());
        assert!(slots[1].decode(first_bytes).is_err());

        let continuing_pack = encode(&genesis, &[second_seal], &[untimed_opening.clone()], Replication::Standard).unwrap();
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
        use crate::segment_log::commitment::{StoredFrame, frame_digest};
        let signer = Signer::generate().unwrap();
        let genesis = test_genesis(&signer, Lsn(1));
        let header = |digest: [u8; 32], flags, time: i64, offset: u64| {
            let mut bytes = vec![10, 0x81];
            bytes.extend(genesis.id().0.to_be_bytes());
            bytes.extend(digest);
            bytes.push(flags);
            bytes.extend(time.to_be_bytes());
            bytes.extend(offset.to_be_bytes());
            bytes
        };
        let mut mark = header([1; 32], 0x19, 20, 3);
        mark.push(0x13);
        mark.extend([2; 32]);
        let mark = FrameOpening { header: FrameHeader::decode(&mark).unwrap(), record_leaf: [3; 32] };
        let home = FrameOpening { header: FrameHeader::decode(&header([4; 32], 0x11, 10, 1)).unwrap(), record_leaf: [5; 32] };
        let openings = [mark, home];
        let commits = openings.iter().map(|opening| opening.commitment().unwrap());
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(3), Lsn(1), [6; 32], [7; 32],
            plain_root(Lsn(2), commits).unwrap(), Lsn(3));
        let packed = encode(&genesis, &[seal], &openings, Replication::Standard).unwrap();
        let header = Header::decode(&packed[..HEADER_BYTES as usize]).unwrap();
        let offsets = header.opening_offsets(Lsn(2), Lsn(3)).unwrap();
        let slots = header.opening_ranges(Lsn(2), Lsn(3), &packed[offsets.start as usize..offsets.end as usize]).unwrap();
        let reopened = slots.into_iter().map(|slot| {
            let range = slot.range();
            slot.decode(&packed[range.start as usize..range.end as usize]).unwrap()
        }).collect::<Vec<_>>();
        let exact = SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, reopened, logkeeper_contract::Replication::Standard).unwrap().take(Lsn(2)).unwrap();
        exact.verify().unwrap();
        assert_eq!(exact.frame.opening, openings[0]);
        assert_eq!(exact.frame.opening.header.system_time().unwrap_err().code,
            rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);

        let stored = |opening| StoredFrame { opening, ciphertext: b"frame" }.encode().unwrap();
        assert_eq!(frame_digest(&stored(openings[0].clone())).unwrap(), [1; 32]);
        assert_eq!(frame_digest(&stored(openings[1].clone())).unwrap(), [4; 32]);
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
