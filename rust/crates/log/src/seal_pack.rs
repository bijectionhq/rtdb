//! Archived batch seals and keyless frame openings from a contiguous run of a segment.

use std::ops::Range;

use bytes::Bytes;
use {logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal, Lsn, Replication}, logkeeper_proto::SegmentGenesis};
use rtdb_frame_evidence::writer_evidence::VerifiedSeal;

use {rtdb_value::error::{Anomaly, Result}, rtdb_frame_evidence::frame_header::FrameOpening, crate::writer_seal::WriterSeal};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cuts;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod header;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seal_pack_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seek;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;
pub use header::{HEADER_BYTES, Header, MAX_RECORDS};
use header::INDEX_STRIDE;
use window::Window;

const GENESIS_MIN: u32 = FrameOpening::MIN_GENESIS_BYTES as u32;
const CONTINUING_MIN: u32 = FrameOpening::MIN_CONTINUING_BYTES as u32;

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

impl Header {
    /// Match the exact plaintext length and interval from the object
    /// and manifest before using any offset derived from this header.
    pub fn decode(bytes: &[u8], length: u64, first: Lsn, last: Lsn) -> Result<Self> {
        Self::matched(bytes, length, first, last, GENESIS_MIN, CONTINUING_MIN).ok_or_else(malformed)
    }

    fn opening_slice(&self, first: Lsn, last: Lsn) -> Result<(u32, u32, u32, u32)> {
        self.opening_cuts(first, last).ok_or_else(malformed)
    }

    pub fn opening_offsets(&self, first: Lsn, last: Lsn) -> Result<Range<u64>> {
        let (_, _, a, b) = self.opening_slice(first, last)?;
        let start = self.index().end;
        Ok(start + u64::from(a) * 4..start + u64::from(b) * 4)
    }

    pub fn opening_ranges(&self, first: Lsn, last: Lsn, offsets: &[u8]) -> Result<Vec<OpeningRange>> {
        let (from, to, a, b) = self.opening_slice(first, last)?;
        let (words, rem) = offsets.as_chunks::<4>();
        if !rem.is_empty() || words.len() != (b - a) as usize { return Err(malformed()); }
        let base = self.offsets_end();
        (from..=to).map(|piece| {
            let (start, end) = self.openings().interval(words, a, piece).ok_or_else(malformed)?;
            let len = end - start;
            let range = base + u64::from(start)..base + u64::from(end);
            if self.birth && piece == 0 {
                if !seal_pack_step::opening_fits(len, FrameOpening::MIN_GENESIS_BYTES) { return Err(malformed()); }
                Ok(OpeningRange::Genesis(range))
            } else {
                if !seal_pack_step::opening_fits(len, FrameOpening::MIN_CONTINUING_BYTES) { return Err(malformed()); }
                Ok(OpeningRange::Continuing(range))
            }
        }).collect()
    }

    pub fn seals_at(&self, index: &[u8], position: Lsn, max: usize) -> Result<Range<u64>> {
        let (words, rest) = index.as_chunks::<4>();
        if !rest.is_empty() { return Err(malformed()); }
        self.seek(words, position, max).ok_or_else(malformed)
    }
}

pub fn encode(genesis: &SegmentGenesis, seals: &[BatchSeal], openings: &[FrameOpening], replication: Replication) -> Result<Bytes> {
    let first_batch = seals.first().ok_or_else(malformed)?;
    let first = first_batch.previous_last.next().ok_or_else(malformed)?;
    let last = seals.last().ok_or_else(malformed)?.last;
    logkeeper_proto::Cause::refuse_other(replication, &genesis.members).map_err(crate::log_error)?;
    let count = stated(seals.len())?;
    let frames = rtdb_value::stretch::Stretch::new(first.0, last.0).ok_or_else(malformed)?.len();
    if !seal_pack_step::pack_admitted(frames, openings.len(), MAX_RECORDS, first.0, genesis.base.0)
        || !genesis.well_formed_with_replication(replication)
    {
        return Err(malformed());
    }
    let birth = verify_batches(genesis, seals, openings, first, last)?;
    let (payload, offsets) = opening_payload(openings)?;
    let genesis_bytes = genesis.bytes();
    let header = Header {
        first, last, count, genesis_bytes: stated(genesis_bytes.len())?, opening_bytes: *offsets.last().ok_or_else(malformed)?, birth,
    };
    write_pack(&header, genesis_bytes, seals, offsets, payload)
}

/// A length as the header states it.
fn stated(length: usize) -> Result<u32> { seal_pack_step::stated(length).ok_or_else(malformed) }

/// Verifies each batch of a pack from `first` to `last` against the openings that it signed, and says whether the pack holds
/// the birth of its segment.
fn verify_batches(genesis: &SegmentGenesis, seals: &[BatchSeal], openings: &[FrameOpening], first: Lsn, last: Lsn) -> Result<bool> {
    let first_batch = seals.first().ok_or_else(malformed)?;
    let birth = openings.first().is_some_and(|opening| opening.header.is_genesis());
    let segment = genesis.id();
    let start = first_batch.previous_last;
    let window = Window { before: start, at: first, through: last };
    window.collect(seals, |batch| VerifiedSeal::verify(genesis, batch).ok(), |verified| {
        let batch = verified.seal();
        let (from, end) = seal_pack_step::batch_span(start.0, batch.previous_last.0, batch.last.0).ok_or_else(malformed)?;
        let commits = openings.get(from..end).ok_or_else(malformed)?.iter().enumerate().map(|(index, opening)| {
            if opening.header.segment() != segment || opening.batch_position(genesis, batch, index as u64).is_none() {
                return Err(malformed());
            }
            opening.commitment()
        }).collect::<Result<Vec<_>>>()?;
        if !batch.matches_plain_commits(commits.into_iter()) { return Err(malformed()); }
        Ok(())
    }, malformed)?;
    Ok(birth)
}

/// The openings in their order, and where each of them ends.
fn opening_payload(openings: &[FrameOpening]) -> Result<(Vec<u8>, Vec<u32>)> {
    let mut payload = Vec::new();
    let mut offsets = Vec::with_capacity(openings.len());
    for opening in openings {
        payload.extend(opening.encode()?);
        offsets.push(u32::try_from(payload.len()).map_err(|_| malformed())?);
    }
    Ok((payload, offsets))
}

/// Writes a pack of verified batches in the layout that its header determines.
fn write_pack(header: &Header, genesis_bytes: Vec<u8>, seals: &[BatchSeal], offsets: Vec<u32>, payload: Vec<u8>) -> Result<Bytes> {
    let start = seals.first().ok_or_else(malformed)?.previous_last;
    let expected = header.measured(GENESIS_MIN, CONTINUING_MIN).ok_or_else(malformed)?;
    let length = usize::try_from(expected).map_err(|_| malformed())?;
    let mut bytes = Vec::with_capacity(length);
    header.write(&mut bytes);
    bytes.extend_from_slice(&genesis_bytes);
    for (i, block) in seals.chunks(INDEX_STRIDE as usize).enumerate() {
        let end = u32::try_from(block.last().ok_or_else(malformed)?.last.0 - start.0).map_err(|_| malformed())?;
        if !header.indexed().append(&mut bytes, i as u32 + 1, end) { return Err(malformed()); }
    }
    for (i, end) in offsets.into_iter().enumerate() {
        if !header.openings().append(&mut bytes, i as u32 + 1, end) { return Err(malformed()); }
    }
    bytes.extend(payload);
    for seal in seals { seal.put(&mut bytes); }
    if bytes.len() != length { return Err(malformed()); }
    Ok(bytes.into())
}

/// Whether `kept` and `offered` pack the same frames of the same batches. A later commit can sign a batch again, so the
/// batch seals alone may differ.
pub fn same_batches(kept: &[u8], offered: &[u8], first: Lsn, last: Lsn) -> Result<bool> {
    let unsigned = |pack: &[u8]| {
        let prefix = seal_pack_step::header_end(pack.len(), HEADER_BYTES).and_then(|end| pack.get(..end)).ok_or_else(malformed)?;
        Header::decode(prefix, pack.len() as u64, first, last).map(|header| header.seals_start() as usize)
    };
    let (kept_end, offered_end) = (unsigned(kept)?, unsigned(offered)?);
    Ok(kept.get(..kept_end).ok_or_else(malformed)? == offered.get(..offered_end).ok_or_else(malformed)?)
}

/// Verify from the batch holding `position` through the one holding `through`, up to `max` batches.
/// The sparse index can include later seal words. Only the requested packets may supply frame openings.
pub fn evidence(
    header: &Header, genesis: &[u8], seals: &[u8], database: uuid::Uuid, segment: u128, position: Lsn,
    through: Lsn, max: usize, replication: Replication,
) -> Result<Vec<WriterSeal>> {
    let genesis = SegmentGenesis::decode(genesis).ok_or_else(malformed)?;
    logkeeper_proto::Cause::refuse_other(replication, &genesis.members).map_err(crate::log_error)?;
    if !genesis.well_formed_with_replication(replication) || genesis.id().0 != segment || genesis.base > header.first
        || !seal_pack_step::birth_at_base(header.birth, genesis.base.0, header.first.0)
        || crate::log_address::database_id(genesis.log_ref.log) != database
    {
        return Err(malformed());
    }
    if seal_pack_step::ends_before(Some(through.0), position.0) { return Err(malformed()); }
    let suffix = seals_from(seals, position)?;
    let window = Window { before: Lsn(header.first.0 - 1), at: position, through: header.last };
    let (candidates, _) = suffix.split_at(max.min(suffix.len()));
    // A history cut may be inside the last requested batch. Its declared end is
    // only a stopping point until collect authenticates it and checks the join.
    let count = seal_pack_step::requested_prefix(candidates, through.0, header.last.0, |bytes| {
        !seal_pack_step::ends_before(Some(BatchSeal::from_bytes(bytes).last.0), through.0)
    });
    let (offered, _) = candidates.split_at(count);
    window.collect(offered, |bytes| {
        VerifiedSeal::verify(&genesis, &BatchSeal::decode(bytes)?).ok()
    }, |verified| {
        Ok(WriterSeal { genesis: genesis.clone(), seal: Some(*verified.seal()) })
    }, malformed)
}

/// The seals from the one that contains `position` on.
fn seals_from(seals: &[u8], position: Lsn) -> Result<&[[u8; BATCH_SEAL_BYTES]]> {
    let (batches, rest) = seals.as_chunks::<BATCH_SEAL_BYTES>();
    if !rest.is_empty() { return Err(malformed()); }
    // Scan the bounded index block in order. A malformed later word must
    // never redirect a binary search away from an earlier requested batch.
    let first = batches.iter().take_while(|batch| {
        seal_pack_step::ends_before(BatchSeal::decode(*batch).map(|seal| seal.last.0), position.0)
    }).count();
    seal_pack_step::owner_at(first, batches.len()).and_then(|at| batches.get(at..)).ok_or_else(malformed)
}

pub fn malformed() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_EVIDENCE, "The committed frame and its Exact seal failed verification")
}

#[cfg(test)]
pub(crate) mod tests {
    use {logkeeper_contract::{KeeperId, LOG_FORMAT, Member, NodeId, Signer, Zone, chain_base, plain_root}, logkeeper_proto::Predecessor};
    use rtdb_history::lineage::Birth;
    use rtdb_value::coord::{DatabaseId, WriterEpoch};

    use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, hiding_digest, record_leaf};

    use super::*;
    use super::header::MAGIC;

    pub(crate) fn test_genesis(signer: &Signer, base: Lsn) -> SegmentGenesis {
        let members = (1..=3)
            .map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) })
            .collect();
        logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref: crate::log_address::log_ref(&crate::memory::named("cell", "pool").db(uuid::Uuid::from_u128(7))),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base,
            predecessor: Predecessor::Empty { opaque_root_digest: [9; 32] },
            members,
            nonce: 1,
            last_allowed: Lsn(base.0 - 1 + logkeeper_contract::MAX_SEGMENT_RECORDS),
        })
    }

    fn example_header(first: u64, last: u64, count: u32, genesis_bytes: u32, opening_bytes: u32, birth: bool) -> Result<Header> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&first.to_be_bytes());
        bytes.extend_from_slice(&last.to_be_bytes());
        bytes.extend_from_slice(&count.to_be_bytes());
        bytes.extend_from_slice(&genesis_bytes.to_be_bytes());
        bytes.extend_from_slice(&opening_bytes.to_be_bytes());
        bytes.push(u8::from(birth));
        let length = HEADER_BYTES + u64::from(genesis_bytes) + u64::from((count - 1) / 256) * 4
            + (last - first) * 4 + u64::from(opening_bytes) + u64::from(count) * BATCH_SEAL_BYTES as u64;
        Header::decode(&bytes, length, Lsn(first), Lsn(last))
    }

    #[test]
    fn opening_cuts_rebase_before_narrowing_and_omit_both_outer_endpoints() {
        let end = u64::MAX;
        let mut h = Header {
            first: Lsn(end - 2), last: Lsn(end), count: 1, genesis_bytes: 1, opening_bytes: 1000, birth: false,
        };
        assert_eq!(h.opening_cuts(h.first, h.last), Some((0, 2, 0, 2)));
        assert_eq!(h.opening_cuts(h.last, h.last), Some((2, 2, 1, 2)));
        assert_eq!(h.opening_cuts(Lsn(end - 1), Lsn(end - 1)), Some((1, 1, 0, 2)));
        assert_eq!(h.opening_cuts(h.last, h.first), None);
        assert_eq!(h.opening_cuts(Lsn(end - 3), h.last), None);
        h.last = h.first;
        assert_eq!(h.opening_cuts(h.first, h.last), Some((0, 0, 0, 0)));
        assert_eq!(h.opening_cuts(h.first, Lsn(end)), None);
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
        let index = [256u32, 512].into_iter().flat_map(u32::to_be_bytes).collect::<Vec<_>>();
        assert_eq!(header.index().end - header.index().start, 8);
        let start = header.offsets_end() + u64::from(header.opening_bytes);
        let size = BATCH_SEAL_BYTES as u64;
        assert_eq!(header.seals_at(&index, Lsn(256), 2).unwrap(), start + 255 * size..start + 257 * size);
        assert_eq!(header.seals_at(&index, Lsn(257), 2).unwrap(), start + 256 * size..start + 258 * size);
        assert_eq!(header.seals_at(&index, Lsn(513), 2).unwrap(), start + 512 * size..start + 513 * size);
        assert_eq!(header.seals_at(&index, Lsn(513), usize::MAX).unwrap(), start + 512 * size..start + 513 * size);
        assert_eq!(header.seals_at(&index, Lsn(1), 0).unwrap(), start..start);
        for bad in [[255u32, 512], [256, 511], [257, 512], [0, 0], [512, 256]] {
            let words = bad.into_iter().flat_map(u32::to_be_bytes).collect::<Vec<_>>();
            assert!(header.seals_at(&words, Lsn(258), 1).is_err());
        }
        assert!(header.seals_at(&index[..4], Lsn(1), 1).is_err());
        assert!(header.seals_at(&index[..7], Lsn(1), 1).is_err());
        assert!(header.seals_at(&[index, 513u32.to_be_bytes().to_vec()].concat(), Lsn(1), 1).is_err());
    }

    #[test]
    fn a_final_sparse_block_can_have_two_owners_despite_the_complete_index() {
        let header = example_header(1000, 1260, 258, 64, 261 * CONTINUING_MIN, false).unwrap();
        let index = 256u32.to_be_bytes();
        let size = BATCH_SEAL_BYTES as u64;
        let start = header.seals_start() + 256 * size;
        // The last five positions can be split 2 + 3 or 3 + 2. They
        // have the same header and index but different owners of 1258.
        assert_eq!(header.seals_at(&index, Lsn(1256), 1).unwrap(), start..start + size);
        assert_eq!(header.seals_at(&index, Lsn(1258), 1).unwrap(), start..start + 2 * size);
        assert_eq!(header.seals_at(&index, Lsn(1260), 1).unwrap(), start + size..start + 2 * size);
        assert_eq!(header.seals_at(&index, Lsn(1255), 3).unwrap(), start - size..start + 2 * size);
        assert!(header.seals_at(&index, Lsn(999), 1).is_err());
        assert!(header.seals_at(&index, Lsn(1261), 1).is_err());
    }

    #[test]
    fn relative_sparse_end_handles_a_high_base_and_the_short_final_block() {
        let header = Header {
            first: Lsn(u64::MAX - 259), last: Lsn(u64::MAX), count: 257, genesis_bytes: 64,
            opening_bytes: 260 * FrameOpening::MIN_CONTINUING_BYTES as u32, birth: false,
        };
        let start = header.offsets_end() + u64::from(header.opening_bytes);
        let size = BATCH_SEAL_BYTES as u64;
        let index = 256u32.to_be_bytes();
        assert_eq!(header.index().end - header.index().start, 4);
        assert_eq!(header.seals_at(&index, Lsn(u64::MAX - 4), 1).unwrap(), start + 255 * size..start + 256 * size);
        for at in u64::MAX - 3..=u64::MAX {
            assert_eq!(header.seals_at(&index, Lsn(at), 1).unwrap(), start + 256 * size..start + 257 * size);
        }
        for bad in [0u32, 255, 260, u32::MAX] {
            assert!(header.seals_at(&bad.to_be_bytes(), header.last, 1).is_err());
        }
    }

    #[test]
    fn ambiguous_boundaries_and_a_singleton_birth_have_distinct_read_costs() {
        let mut header = Header {
            first: Lsn(1), last: Lsn(7), count: 4, genesis_bytes: 64,
            opening_bytes: 7 * FrameOpening::MIN_CONTINUING_BYTES as u32, birth: false,
        };
        let index = [];
        assert!(header.index().is_empty());
        assert!(header.seals_at(&7u32.to_be_bytes(), Lsn(1), 1).is_err());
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

        let continuing_only = example_header(2, 4, 3, 64, 3 * continuing_min, false).unwrap();
        assert!(!continuing_only.birth);
        assert_eq!(
            example_header(2, 4, 3, 64, 3 * continuing_min - 1, false).unwrap_err().code.name,
            "rtdb.adapter/cut-evidence",
        );

        let birth_pack = example_header(1, 3, 3, 64, genesis_min + 2 * continuing_min, true).unwrap();
        assert!(birth_pack.birth);
        assert_eq!(
            example_header(1, 3, 3, 64, genesis_min + 2 * continuing_min - 1, true).unwrap_err().code.name,
            "rtdb.adapter/cut-evidence",
        );
        assert_eq!(
            example_header(1, 3, 3, 64, 3 * continuing_min, true).unwrap_err().code.name,
            "rtdb.adapter/cut-evidence",
        );

        let offsets: Vec<u8> = [genesis_min, genesis_min + continuing_min]
            .into_iter().flat_map(u32::to_be_bytes).collect();
        let slots = birth_pack.opening_ranges(Lsn(1), Lsn(3), &offsets).unwrap();
        assert!(matches!(slots.as_slice(), [OpeningRange::Genesis(_), OpeningRange::Continuing(_), OpeningRange::Continuing(_)]));

        let start = birth_pack.index().end;
        for (first, last, a, b) in [(1, 1, 0, 4), (2, 2, 0, 8), (3, 3, 4, 8), (1, 2, 0, 8), (2, 3, 0, 8)] {
            let (f, l) = (Lsn(first), Lsn(last));
            assert_eq!(birth_pack.opening_offsets(f, l).unwrap(), start + a..start + b);
            assert_eq!(birth_pack.opening_ranges(f, l, &offsets[a as usize..b as usize]).unwrap(),
                slots[(first - 1) as usize..last as usize]);
            assert!(birth_pack.opening_ranges(f, l, &offsets[a as usize..b as usize - 1]).is_err());
        }
        assert!(birth_pack.opening_ranges(Lsn(3), Lsn(3), &offsets).is_err());
        assert!(birth_pack.opening_ranges(Lsn(3), Lsn(3), &u32::MAX.to_be_bytes()).is_err());
        let short_genesis: Vec<u8> = [continuing_min, 2 * continuing_min]
            .into_iter().flat_map(u32::to_be_bytes).collect();
        assert_eq!(birth_pack.opening_ranges(Lsn(1), Lsn(3), &short_genesis).unwrap_err().code.name, "rtdb.adapter/cut-evidence");

        let signer = Signer::draw(rtdb_effects::system::entropy().as_ref()).unwrap();
        let genesis = test_genesis(&signer, Lsn(1));
        let birth_opening = FrameOpening {
            header: FrameHeader::Genesis { segment: genesis.id(),
                birth: Birth::Created {
                    database: DatabaseId(crate::log_address::database_id(genesis.log_ref.log).into_bytes()),
                    writer_epoch: WriterEpoch(1),
                    terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))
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
        let bytes = &packed[..HEADER_BYTES as usize];
        let length = packed.len() as u64;
        let decoded_header = Header::decode(bytes, length, Lsn(1), Lsn(2)).unwrap();
        assert!(decoded_header.birth);
        assert_eq!(decoded_header.prefix(), (HEADER_BYTES..HEADER_BYTES + genesis.bytes().len() as u64, genesis.bytes().len()));
        for (size, first, last) in [(length - 1, 1, 2), (length + 1, 1, 2), (length, 2, 2), (length, 1, 3)] {
            assert!(Header::decode(bytes, size, Lsn(first), Lsn(last)).is_err());
        }
        assert!(Header::decode(&bytes[1..], length, Lsn(1), Lsn(2)).is_err());
        assert!(Header::decode(&packed[..HEADER_BYTES as usize + 1], length, Lsn(1), Lsn(2)).is_err());
        let mut unknown = bytes.to_vec();
        unknown[HEADER_BYTES as usize - 1] = 2;
        assert!(Header::decode(&unknown, length, Lsn(1), Lsn(2)).is_err());
        let bounded = |seals: &[BatchSeal], at, through, max| {
            let mut encoded = Vec::new();
            for batch in seals { batch.put(&mut encoded); }
            evidence(&decoded_header, &genesis.bytes(), &encoded, crate::log_address::database_id(genesis.log_ref.log),
                genesis.id().0, Lsn(at), Lsn(through), max, Replication::Standard)
        };
        let page = |seals: &[BatchSeal], at, max| bounded(seals, at, 2, max);
        let pair = [first_seal, second_seal];
        assert!(page(&[first_seal, second_seal, second_seal], 1, 3).is_err());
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
            let earlier = bounded(&seals, 1, 1, 2).unwrap();
            assert_eq!(earlier.len(), 1);
            assert_eq!(earlier[0].seal, Some(first_seal));
            assert_eq!(page(&seals, 1, 1).unwrap()[0].seal, Some(first_seal));
        }
        let offsets_range = decoded_header.opening_offsets(Lsn(1), Lsn(2)).unwrap();
        assert!(decoded_header.index().is_empty());
        assert_eq!(offsets_range.end - offsets_range.start, 4);
        let slots = decoded_header.opening_ranges(Lsn(1), Lsn(2), &packed[offsets_range.start as usize..offsets_range.end as usize]).unwrap();
        assert_eq!(slots.len(), 2);
        let first_bytes = &packed[slots[0].range().start as usize..slots[0].range().end as usize];
        let second_bytes = &packed[slots[1].range().start as usize..slots[1].range().end as usize];
        assert_eq!(slots[0].decode(first_bytes).unwrap(), birth_opening);
        assert_eq!(slots[1].decode(second_bytes).unwrap(), untimed_opening);
        assert!(slots[0].decode(second_bytes).is_err());
        assert!(slots[1].decode(first_bytes).is_err());

        let continuing_pack = encode(&genesis, &[second_seal], &[untimed_opening.clone()], Replication::Standard).unwrap();
        let continuing_header = Header::decode(&continuing_pack[..HEADER_BYTES as usize], continuing_pack.len() as u64, Lsn(2), Lsn(2)).unwrap();
        assert!(!continuing_header.birth);
        let offsets_range = continuing_header.opening_offsets(Lsn(2), Lsn(2)).unwrap();
        assert!(continuing_header.index().is_empty());
        assert!(offsets_range.is_empty());
        assert_eq!(continuing_header.seals_at(&[], Lsn(2), 1).unwrap().end, continuing_pack.len() as u64);
        assert!(continuing_header.opening_ranges(Lsn(2), Lsn(2), &0u32.to_be_bytes()).is_err());
        let slots = continuing_header.opening_ranges(Lsn(2), Lsn(2), &continuing_pack[offsets_range.start as usize..offsets_range.end as usize]).unwrap();
        assert!(matches!(slots.as_slice(), [OpeningRange::Continuing(_)]));
        let bytes = &continuing_pack[slots[0].range().start as usize..slots[0].range().end as usize];
        assert_eq!(slots[0].decode(bytes).unwrap(), untimed_opening);
        assert!(slots[0].decode(first_bytes).is_err());
    }

    #[test]
    fn a_seal_pack_refuses_prior_index_encodings() {
        let mut bytes = b"RTDB-SEALS\x03".to_vec();
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u64.to_be_bytes());
        bytes.extend(1u32.to_be_bytes());
        bytes.extend(64u32.to_be_bytes());
        bytes.extend((FrameOpening::MIN_CONTINUING_BYTES as u32).to_be_bytes());
        bytes.push(0);
        let length = HEADER_BYTES + 64 + u64::from(CONTINUING_MIN) + BATCH_SEAL_BYTES as u64;
        assert!(Header::decode(&bytes, length, Lsn(1), Lsn(1)).is_err());
        bytes[MAGIC.len() - 1] = 4;
        assert!(Header::decode(&bytes, length, Lsn(1), Lsn(1)).is_err());
        bytes[MAGIC.len() - 1] = 5;
        assert!(Header::decode(&bytes, length, Lsn(1), Lsn(1)).is_ok());
    }

    #[test]
    fn a_seal_pack_preserves_a_timed_control_mark_across_decreasing_physical_times() {
        use crate::sealed_frame::SealedFrames;
        use crate::segment_log::commitment::{StoredFrame, frame_digest};
        let signer = Signer::draw(rtdb_effects::system::entropy().as_ref()).unwrap();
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
        let header = Header::decode(&packed[..HEADER_BYTES as usize], packed.len() as u64, Lsn(2), Lsn(3)).unwrap();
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
            rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);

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
        let length = HEADER_BYTES + 64 + u64::from(CONTINUING_MIN) + BATCH_SEAL_BYTES as u64;
        assert_eq!(Header::decode(&bytes, length, Lsn(1), Lsn(1)).unwrap_err().code.name, "rtdb.adapter/cut-evidence");
    }

    #[test]
    fn a_seal_pack_refuses_the_previous_per_cut_encoding() {
        let mut bytes = b"RTDB-CUT\x01".to_vec();
        bytes.resize(HEADER_BYTES as usize, 0);
        let length = HEADER_BYTES + 64 + u64::from(CONTINUING_MIN) + BATCH_SEAL_BYTES as u64;
        assert_eq!(Header::decode(&bytes, length, Lsn(1), Lsn(1)).unwrap_err().code.name, "rtdb.adapter/cut-evidence");
    }
}
