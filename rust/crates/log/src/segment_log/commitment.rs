//! The public opening and the separate erasable ciphertext in a placed log record.

use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, PlainBatch, Record, SegmentRef};
use rtdb_history::{
    fork_filter::ForkFilter,
    frame_header::{
        CONTINUING_FRAME_OVERHEAD_MAX, FRAME_OVERHEAD_MAX, FrameAddress, RestoredControlFields,
    },
    lineage::FilterDigest,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_history::frame_header::{ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, RestoredRecordOpening}, crate::sealed_frame::FrameProof};
use uuid::Uuid;

const MAGIC: &[u8] = b"RTDB-RECORD\x03";
const OPENED: &[u8] = b"RTDB-OPENED\x03";

type EncodeContinuing<'a> = &'a (dyn Fn([u8; 32]) -> Result<FrameHeader> + Sync);
type EncodeGenesis<'a> = &'a (dyn Fn([u8; 32], Option<FilterDigest>) -> Result<FrameHeader> + Sync);
type EncodeRestored<'a> = &'a (dyn Fn([u8; 32], [u8; 32]) -> Result<FrameHeader> + Sync);

/// One append's header builder, supplied by the appender and invoked with commitments from the sealed payload.
pub enum SealHeader<'a> {
    Continuing(EncodeContinuing<'a>),
    Genesis {
        filter: Option<(&'a ForkFilter, &'a [u8])>,
        encode: EncodeGenesis<'a>,
    },
    Restored {
        fields: RestoredControlFields,
        encode: EncodeRestored<'a>,
    },
}

#[async_trait::async_trait]
pub trait RecordProtection: Send + Sync {
    async fn seal(
        &self, at: Lsn, address: FrameAddress, header: SealHeader<'_>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)>;

    async fn open(&self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8]) -> Result<Option<Bytes>>;

    /// Recovers the keyless `RestoredRecordOpening` of a committed `Record::Restored` frame using its record key.
    async fn open_restore_opening(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8],
    ) -> Result<Option<RestoredRecordOpening>>;

    /// Erases the frame at `at`, whose keyring unit `opening` names (SHARD-v1 §11 F3).
    async fn puncture(&self, at: Lsn, opening: &FrameOpening, sealed: &[u8]) -> Result<()>;

    async fn fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal);
}

pub struct StoredFrame<'a> {
    pub opening: FrameOpening,
    pub ciphertext: &'a [u8],
}

impl<'a> StoredFrame<'a> {
    pub(crate) fn bound_segment(bytes: &'a [u8]) -> Option<Result<logkeeper_contract::SegmentId>> {
        bytes.starts_with(b"RTDB-RECORD").then(|| Self::decode(bytes).map(|stored| stored.opening.header.segment()))
    }

    pub fn decode(bytes: &'a [u8]) -> Result<Self> {
        Self::decode_as(bytes, MAGIC, FrameHeader::decode)
    }

    pub(super) fn opened(bytes: &'a [u8]) -> Result<(Self, usize)> {
        Self::opened_with(bytes, FrameHeader::decode)
    }

    pub(super) fn opened_with(
        bytes: &'a [u8], decode: impl FnOnce(&[u8]) -> Result<FrameHeader>,
    ) -> Result<(Self, usize)> {
        let bytes = bytes.strip_prefix(OPENED).ok_or_else(invalid)?;
        let (length, rest) = bytes.split_first_chunk::<4>().ok_or_else(invalid)?;
        let stored_length = u32::from_be_bytes(*length) as usize;
        Ok((Self::decode_as(rest, &[], decode)?, stored_length))
    }

    pub(super) fn opened_charge(bytes: &[u8]) -> Result<u64> {
        let (_, length) = StoredFrame::opened(bytes)?;
        Ok(super::retained_charge(length))
    }

    pub fn opening(bytes: &'a [u8]) -> Result<FrameOpening> {
        let frame = if bytes.starts_with(OPENED) { Self::opened(bytes)?.0 } else { Self::decode(bytes)? };
        Ok(frame.opening)
    }

    fn decode_as(bytes: &'a [u8], magic: &[u8], decode: impl FnOnce(&[u8]) -> Result<FrameHeader>) -> Result<Self> {
        let bytes = bytes.strip_prefix(magic).ok_or_else(invalid)?;
        let (length, rest) = bytes.split_first_chunk::<4>().ok_or_else(invalid)?;
        let (opening, ciphertext) = rest.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid)?;
        Ok(Self { opening: FrameOpening::decode_with(opening, decode)?, ciphertext })
    }

    pub fn encode(&self) -> Result<Bytes> {
        self.encode_as(MAGIC)
    }

    pub(super) fn encode_opened(&self, stored_length: usize) -> Result<Bytes> {
        let length = u32::try_from(stored_length).map_err(|_| invalid())?;
        let mut prefix = OPENED.to_vec();
        prefix.extend(length.to_be_bytes());
        self.encode_as(&prefix)
    }

    fn encode_as(&self, magic: &[u8]) -> Result<Bytes> {
        let opening = self.opening.encode()?;
        let length = u32::try_from(opening.len()).map_err(|_| invalid())?;
        let overhead = magic.len() + 4 + opening.len();
        let max_overhead = match &self.opening.header {
            FrameHeader::Genesis { .. } => FRAME_OVERHEAD_MAX,
            FrameHeader::Continuing(_) if self.opening.header.idle_witness().is_some() => super::APPEND_BYTES,
            FrameHeader::Continuing(_) => CONTINUING_FRAME_OVERHEAD_MAX,
        };
        if overhead > max_overhead {
            return Err(invalid());
        }
        let mut bytes = Vec::with_capacity(overhead + self.ciphertext.len());
        bytes.extend(magic);
        bytes.extend(length.to_be_bytes());
        bytes.extend(opening);
        bytes.extend_from_slice(self.ciphertext);
        Ok(bytes.into())
    }
}

#[derive(Debug)]
pub enum FrameTime {
    Control,
    Batch(i64),
    Pending(i64),
    /// The log position of the timed transaction a terminal settles or refuses, which its header names by version and
    /// the terminal's own offset maps.
    Terminal(Lsn),
}

/// The digest an Exact read gives a frame, and the frame’s effect on recorded batch time.
pub fn frame_evidence(bytes: &[u8]) -> Result<([u8; 32], FrameTime)> {
    let header = StoredFrame::opening(bytes)?.header;
    let FrameHeader::Continuing(next) = &header else {
        return Ok((header.digest(), FrameTime::Control));
    };
    if next.coordinates.stream == rtdb_history::frame_header::FrameStream::Control {
        return Ok((header.digest(), FrameTime::Control));
    }
    let time = match next.time {
        ContinuingTime::Untimed | ContinuingTime::Idle(_) => FrameTime::Control,
        ContinuingTime::Committed(time) => FrameTime::Batch(time.0),
        ContinuingTime::Pending(time) => FrameTime::Pending(time.0),
        // The terminal and the transaction it names are frames of one aligned stream, so the terminal's own offset
        // maps the original's version to its log position (SHARD-v1 A32).
        ContinuingTime::Terminal(original) => FrameTime::Terminal(next.coordinates.own_lsn(original)?),
    };
    Ok((header.digest(), time))
}

pub fn verify_opening(segment: &SegmentRef, at: Lsn, record: &Record, batch: &PlainBatch) -> Result<FrameProof> {
    let opening = StoredFrame::decode(&record.bytes)?.opening;
    let path = batch.path(at).ok_or_else(invalid)?;
    let commit = opening.commitment()?;
    if opening.header.segment() != segment.id || commit != record.plain_commit
        || !batch.seal.verifies_plain_commitment(&segment.genesis.header(), at, &commit, &path)
        || opening.header.birth().is_some_and(|birth| {
            birth.database().0 != segment.genesis.db.db.0.to_be_bytes() || path.index != 0
                || batch.seal.last != at || segment.genesis.base != at
                || (birth.created().is_some()
                    && !matches!(segment.genesis.predecessor, logkeeper_contract::Predecessor::Empty))
        })
    {
        return Err(invalid());
    }
    Ok(FrameProof { opening, path })
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_OPENING, "Invalid committed log frame opening")
}

impl crate::DatabaseLog {
    pub async fn birth_evidence(&self, head: &logkeeper_contract::Head) -> Result<Option<crate::sealed_frame::SealedBirth>> {
        use logkeeper_contract::{Predecessor, Refusal, RootBasis};
        use crate::sealed_frame::SealedBirth;

        if let Some(registers) = &self.scoped_heads {
            return registers.birth(&self.db).await.map_err(crate::log_anomaly);
        }
        let mut segment = head.segment();
        while let Some(current) = segment {
            match &current.genesis.predecessor {
                Predecessor::Root { basis: RootBasis::Fork { .. }, .. } => {
                    return SealedBirth::from_batch(self.frame_batch(&current, current.genesis.base).await?).map(Some);
                }
                Predecessor::Empty => {
                    return match self.segments.plain_batch(&current, current.genesis.base).await {
                        Ok(_) => match self.frame_batch(&current, current.genesis.base).await {
                            Ok(batch) => Ok(SealedBirth::from_batch(batch).ok()),
                            Err(_) => Ok(None),
                        },
                        Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => Ok(None),
                        Err(error) => Err(crate::log_anomaly(error)),
                    };
                }
                _ => {}
            }
            segment = match self.segments.predecessor(&current).await {
                Ok(older) => older,
                Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => None,
                Err(error) => return Err(crate::log_anomaly(error)),
            };
        }
        Ok(None)
    }

    pub async fn fork_birth_evidence(&self, head: &logkeeper_contract::Head) -> Result<Option<crate::sealed_frame::SealedBirth>> {
        use logkeeper_contract::{Predecessor, Refusal, RootBasis};
        use crate::sealed_frame::SealedBirth;

        if let Some(registers) = &self.scoped_heads {
            return registers.fork_birth(&self.db).await.map_err(crate::log_anomaly);
        }
        let mut segment = head.segment();
        while let Some(current) = segment {
            if matches!(&current.genesis.predecessor, Predecessor::Root { basis: RootBasis::Fork { .. }, .. }) {
                return SealedBirth::from_batch(self.frame_batch(&current, current.genesis.base).await?).map(Some);
            }
            segment = match self.segments.predecessor(&current).await {
                Ok(older) => older,
                Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => None,
                Err(error) => return Err(crate::log_anomaly(error)),
            };
        }
        Ok(None)
    }

    pub async fn fork_birth_ciphertext(&self) -> Result<Option<(crate::sealed_frame::SealedBirth, Bytes)>> {
        let Some(registers) = &self.scoped_heads else { return Ok(None); };
        let Some(birth) = registers.fork_birth(&self.db).await.map_err(crate::log_anomaly)? else { return Ok(None); };
        if !birth.frame.opening.header.birth().is_some_and(|birth| birth.filter_digest().is_some()) {
            return Ok(None);
        }
        let segment = SegmentRef::new(birth.witness.genesis.clone());
        let at = segment.genesis.base;
        let page = match self.segments.read(&segment, at, 1).await {
            Ok(page) => page,
            Err(logkeeper_contract::Refusal::NotFound | logkeeper_contract::Refusal::Punctured | logkeeper_contract::Refusal::Trimmed { .. }) => return Ok(None),
            Err(error) => return Err(crate::log_anomaly(error)),
        };
        let (_, record) = page.records.first().filter(|(position, _)| *position == at).ok_or_else(invalid)?;
        let frame = StoredFrame::decode(&record.bytes)?;
        if frame.opening != birth.frame.opening || record.plain_commit != birth.frame.opening.commitment()? {
            return Err(invalid());
        }
        Ok(Some((birth, record.bytes.slice_ref(frame.ciphertext))))
    }

    pub async fn frame_batch(&self, segment: &SegmentRef, at: Lsn) -> Result<crate::sealed_frame::SealedFrames> {
        use crate::{sealed_frame::SealedFrames, writer_seal::WriterSeal};

        let batch = self.segments.plain_batch(segment, at).await.map_err(crate::log_anomaly)?;
        let mut next = Lsn(batch.seal.previous_last.0.checked_add(1).ok_or_else(invalid)?);
        let mut openings = Vec::new();
        while next <= batch.seal.last {
            let page = self.segments.read(segment, next, (batch.seal.last.0 - next.0 + 1) as usize)
                .await.map_err(crate::log_anomaly)?;
            if page.records.is_empty() { return Err(invalid()); }
            for (position, record) in page.records {
                if position != next { return Err(invalid()); }
                let opening = StoredFrame::decode(&record.bytes)?.opening;
                if opening.commitment()? != record.plain_commit { return Err(invalid()); }
                openings.push(opening);
                if next == batch.seal.last { break; }
                next.0 += 1;
            }
            let expected = next.0 - batch.seal.previous_last.0;
            if next == batch.seal.last && openings.len() as u64 == expected { break; }
        }
        let witness = WriterSeal { genesis: segment.genesis.clone(), seal: Some(batch.seal) };
        SealedFrames::open(witness, openings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::{
        frame_header::{ContinuingHeader, ControlCommitment, ControlKind, FrameStream, HeaderCommitment},
        lineage::{Birth, FilterDigest, ForkOrigin, ForkPoint, ForkedBirth, LossStart},
    };
    use rtdb_value::{
        coord::{Cut, DatabaseId, TimedCut, Version},
        timestamp::Timestamp,
    };
    use std::num::NonZeroU32;

    #[test]
    fn stored_and_opened_frames_fit_their_genesis_and_continuing_overhead_bounds() {
        let coordinates = FrameCoordinates {
            stream: FrameStream::Shard { shard: NonZeroU32::MIN, epoch: 1, home_epoch: 1 },
            offset: 1,
            ordinal: 1,
        };
        let point = ForkPoint {
            cut: TimedCut { basis: Cut::new([1; 16], u64::MAX), system_time: Timestamp(i64::MAX) },
            filter: Some(FilterDigest([2; 32])),
        };
        let birth = Birth::Forked(ForkedBirth::new(
            DatabaseId([3; 16]),
            ForkOrigin::SucceedsLoss { lost: DatabaseId([4; 16]), start: LossStart::At(point) },
        ).unwrap());
        let genesis = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), tenancy: None, birth, coordinates, digest: [5; 32] };
        let continuing = FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Committed(Timestamp(1)),
            coordinates,
            digest: [6; 32],
            placed: true,
            commitment: Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Xact, digest: [7; 32] })),
        });

        assert!(FRAME_OVERHEAD_MAX > CONTINUING_FRAME_OVERHEAD_MAX);
        for (header, max_overhead) in [(genesis, FRAME_OVERHEAD_MAX), (continuing, CONTINUING_FRAME_OVERHEAD_MAX)] {
            let frame = StoredFrame { opening: FrameOpening { header, record_leaf: [8; 32] }, ciphertext: b"payload" };
            let stored = frame.encode().unwrap();
            let opened = frame.encode_opened(stored.len()).unwrap();

            assert_eq!(stored.len() - frame.ciphertext.len(), max_overhead - 4);
            assert_eq!(opened.len() - frame.ciphertext.len(), max_overhead);
            assert_eq!(StoredFrame::decode(&stored).unwrap().opening, frame.opening);
            let (reopened, stored_length) = StoredFrame::opened(&opened).unwrap();
            assert_eq!(reopened.opening, frame.opening);
            assert_eq!(stored_length, stored.len());
        }
    }

    #[test]
    fn a_terminal_names_its_original_by_version_and_its_evidence_maps_it_through_the_frames_offset() {
        let time = ContinuingTime::Terminal(Version(14));
        for (offset, original) in [(0, Lsn(14)), (10, Lsn(4))] {
            let header = FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(), tenancy: None, time, coordinates: FrameCoordinates::aligned(offset), digest: [3; 32], placed: false, commitment: None });
            let frame = StoredFrame { opening: FrameOpening { header, record_leaf: [7; 32] }, ciphertext: b"ciphertext" }.encode().unwrap();
            let (_, time) = frame_evidence(&frame).unwrap();
            assert!(matches!(time, FrameTime::Terminal(at) if at == original), "offset {offset}");
        }
        let header = FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(), tenancy: None, time, coordinates: FrameCoordinates::aligned(15), digest: [3; 32], placed: false, commitment: None });
        let frame = StoredFrame { opening: FrameOpening { header, record_leaf: [7; 32] }, ciphertext: b"ciphertext" }.encode().unwrap();
        assert_eq!(frame_evidence(&frame).unwrap_err().code.name, "rtdb/version-unmapped");
    }
}
