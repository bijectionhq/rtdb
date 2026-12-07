//! The public opening and the separate erasable ciphertext in a placed log record.

use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, PlainBatch, Record, SegmentRef};
use {rtdb_value::error::{Anomaly, Result}, crate::{frame_header::{BirthRecord, FrameCoordinates, FrameKind, FrameOpening, RestoredControlFields, RestoredRecordOpening}, sealed_frame::FrameProof}};
use uuid::Uuid;

const MAGIC: &[u8] = b"RTDB-RECORD\x01";
const OPENED: &[u8] = b"RTDB-OPENED\x01";

#[async_trait::async_trait]
pub trait RecordProtection: Send + Sync {
    async fn seal(
        &self, at: Lsn, coordinates: FrameCoordinates, recorded_micros: i64, kind: FrameKind, birth: Option<BirthRecord<'_>>,
        restore: Option<RestoredControlFields>, staged_filter: Option<&[u8]>, plain: &[u8],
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
    pub fn decode(bytes: &'a [u8]) -> Result<Self> {
        Self::decode_as(bytes, MAGIC)
    }

    pub(super) fn opened(bytes: &'a [u8]) -> Result<(Self, usize)> {
        let bytes = bytes.strip_prefix(OPENED).ok_or_else(invalid)?;
        let (length, rest) = bytes.split_first_chunk::<4>().ok_or_else(invalid)?;
        let stored_length = u32::from_be_bytes(*length) as usize;
        Ok((Self::decode_as(rest, &[])?, stored_length))
    }

    pub(super) fn opened_charge(bytes: &[u8]) -> Result<u64> {
        let (_, length) = StoredFrame::opened(bytes)?;
        Ok(super::retained_charge(length))
    }

    pub fn opening(bytes: &'a [u8]) -> Result<FrameOpening> {
        let frame = if bytes.starts_with(OPENED) { Self::opened(bytes)?.0 } else { Self::decode(bytes)? };
        Ok(frame.opening)
    }

    fn decode_as(bytes: &'a [u8], magic: &[u8]) -> Result<Self> {
        let bytes = bytes.strip_prefix(magic).ok_or_else(invalid)?;
        let (length, rest) = bytes.split_first_chunk::<4>().ok_or_else(invalid)?;
        let (opening, ciphertext) = rest.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid)?;
        Ok(Self { opening: FrameOpening::decode(opening)?, ciphertext })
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
        let mut bytes = Vec::with_capacity(magic.len() + 4 + opening.len() + self.ciphertext.len());
        bytes.extend(magic);
        bytes.extend(length.to_be_bytes());
        bytes.extend(opening);
        bytes.extend_from_slice(self.ciphertext);
        Ok(bytes.into())
    }
}

pub fn verify_opening(segment: &SegmentRef, at: Lsn, record: &Record, batch: &PlainBatch) -> Result<FrameProof> {
    let opening = StoredFrame::decode(&record.bytes)?.opening;
    let path = batch.path(at).ok_or_else(invalid)?;
    let commit = opening.commitment()?;
    if commit != record.plain_commit
        || !batch.seal.verifies_plain_commitment(&segment.genesis.header(), at, &commit, &path)
        || opening.header.birth.as_ref().is_some_and(|birth| {
            birth.database() != Uuid::from_u128(segment.genesis.db.db.0) || path.index != 0
                || batch.seal.last != at || segment.genesis.base != at
        })
    {
        return Err(invalid());
    }
    Ok(FrameProof { opening, path })
}

fn invalid() -> Anomaly {
    Anomaly::fault("rtdb.log/record-opening", "Invalid committed log frame opening")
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
        if !birth.frame.opening.header.birth.as_ref().is_some_and(|birth| birth.filter_digest().is_some()) {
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
