use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, Refusal, SegmentRef};
use rtdb_keys::storage::receipt_seals;
use rtdb_log::{DatabaseLog, log_error};
use rtdb_types::writer_seal::WriterSeal;
use rtdb_types::{Anomaly, AnomalyCategory, CUT_UNSEALABLE, Result};
use uuid::Uuid;

use super::pipeline::WriteView;

const CUT_EVIDENCE_FORMAT: &[u8] = b"RTDB-CUT\x01";
const ARCHIVE_PAGE: usize = 128;

/// The identity of a committed frame and the writer's original seal of its batch.
struct CutEvidence {
    frame_digest: [u8; 32],
    seal: WriterSeal,
}

impl CutEvidence {
    fn encode(&self) -> Result<Bytes> {
        let seal = self.seal.bytes().ok_or_else(invalid_evidence)?;
        let mut bytes = Vec::with_capacity(CUT_EVIDENCE_FORMAT.len() + self.frame_digest.len() + seal.len());
        bytes.extend_from_slice(CUT_EVIDENCE_FORMAT);
        bytes.extend_from_slice(&self.frame_digest);
        bytes.extend_from_slice(&seal);
        Ok(bytes.into())
    }

    fn decode(bytes: &[u8], database: Uuid, at: Lsn) -> Result<Self> {
        let bytes = bytes.strip_prefix(CUT_EVIDENCE_FORMAT).ok_or_else(invalid_evidence)?;
        let (frame_digest, sealed) = bytes.split_first_chunk::<32>().ok_or_else(invalid_evidence)?;
        let seal = WriterSeal::decode(sealed).ok_or_else(invalid_evidence)?;
        if rtdb_types::log_address::database(&seal.genesis.db) != database
            || !seal.seal.is_some_and(|batch| batch.span_valid(seal.genesis.base) && batch.holds(at)
                && batch.verifies_batch(&seal.genesis.header()))
        {
            return Err(invalid_evidence());
        }
        Ok(Self { frame_digest: *frame_digest, seal })
    }
}

fn invalid_evidence() -> Anomaly {
    Anomaly::fault("rtdb.adapter/cut-evidence", "The committed frame and its Exact seal failed verification")
}

/// Reads the archived frame digest and batch seal using only the domain's object store.
pub async fn read_kept_cut(
    store: &dyn rtdb_keys::storage::ObjectStore, domain: &str, database: Uuid, at: Lsn,
) -> Result<Option<([u8; 32], WriterSeal)>> {
    receipt_seals::cut(store, domain, database, at.0).await?
        .map(|bytes| CutEvidence::decode(&bytes, database, at)
            .map(|evidence| (evidence.frame_digest, evidence.seal)))
        .transpose()
}

impl WriteView<'_> {
    /// Reads a retained frame's stable digest and original seal.
    /// `None` means the frame committed and its seal is pending.
    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        self.cut_evidence(position, None).await
    }

    pub(super) async fn cut_evidence(&self, position: u64, parked: Option<&DatabaseLog>) -> Result<Option<([u8; 32], WriterSeal)>> {
        if let Some(kept) = self.kept_cut(position).await? {
            return Ok(Some(kept));
        }
        let state = self.database.state();
        let at = Lsn(position);
        if at > state.head {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/basis-unretained", "The requested cut is not applied here"));
        }
        let mut committed = at.0.checked_sub(state.floor.0)
            .and_then(|offset| usize::try_from(offset).ok())
            .is_some_and(|offset| offset < state.records.len());
        let holding = match (self.cut_segment(at).await?, parked) {
            (None, Some(log)) => log.segment_holding(at).await.map_err(log_error)?.map(|segment| (log, segment)),
            (holding, _) => holding,
        };
        if let Some((log, segment)) = holding.filter(|(log, segment)| segment.genesis.db == log.db) {
            let batch = Self::original_batch_seal(log, &segment, at).await?;
            if batch.is_some() || !committed {
                match log.reads.read(&segment, at, 1).await {
                    Ok(page) => match page.records.into_iter().next().filter(|(found, _)| *found == at) {
                        Some((_, frame)) => match batch {
                            Some(batch) => {
                                let digest = self.frame_digest(at, &frame.bytes)?;
                                return Ok(Some((digest, WriterSeal { genesis: segment.genesis, seal: Some(batch) })));
                            }
                            None => committed = true,
                        },
                        None if batch.is_some() => return Err(invalid_evidence()),
                        None => {}
                    },
                    Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => {
                        committed |= batch.is_some();
                    }
                    Err(error) => return Err(log_error(error)),
                }
            }
        }
        // A drop may have published the archive between the first lookup and the keeper read.
        if let Some(kept) = self.kept_cut(position).await? {
            return Ok(Some(kept));
        }
        if committed { return Ok(None); }
        // A retained frame whose segment is gone has an archive entry before reclamation releases the key.
        Err(Anomaly::new(AnomalyCategory::NotFound, CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
            .with_context("position", position.into()))
    }

    pub(super) async fn kept_cut(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        let options = &self.database.options;
        read_kept_cut(self.database.store.as_ref(), &options.domain, options.database, Lsn(position)).await
    }

    /// The seal originally stored with the append. A re-sign can change the signed commit watermark.
    pub(super) async fn original_cut_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let at = Lsn(position);
        if let Some((log, segment)) = self.cut_segment(at).await?
            && let Some(seal) = Self::original_batch_seal(log, &segment, at).await?
        {
            return Ok(Some(WriterSeal { genesis: segment.genesis, seal: Some(seal) }));
        }
        Ok(self.kept_cut(position).await?.map(|(_, seal)| seal))
    }

    async fn cut_segment(&self, at: Lsn) -> Result<Option<(&DatabaseLog, SegmentRef)>> {
        if at > self.database.state().head {
            return Ok(None);
        }
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let stand = seat.stand();
        let segment = match stand.newest_first().find(|segment| at >= segment.genesis.base) {
            Some(segment) => Some(segment.clone()),
            None => seat.log.segment_holding(at).await.map_err(log_error)?,
        };
        Ok(segment.filter(|segment| segment.genesis.db == seat.log.db).map(|segment| (&seat.log, segment)))
    }

    async fn original_batch_seal(log: &DatabaseLog, segment: &SegmentRef, at: Lsn) -> Result<Option<BatchSeal>> {
        match log.reads.seal_holding(segment, at).await {
            Ok(seal) => Ok(Some(seal)),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    /// Publishes evidence through the covered end before reclamation may release the segment's key.
    pub(super) async fn keep_segment_evidence(&self, log: &DatabaseLog, segment: &SegmentRef, through: Lsn) -> Result<()> {
        let options = &self.database.options;
        let mut next = segment.genesis.base;
        let mut batch: Option<BatchSeal> = None;
        while next <= through {
            let page = match log.reads.read(segment, next, ARCHIVE_PAGE).await {
                Ok(page) => page,
                // A prior drop could have finished even though the writer never saw its reply.
                Err(Refusal::Punctured) => return Ok(()),
                Err(error) => return Err(log_error(error)),
            };
            let publication = self.database.flush_read().publications().publication();
            let start = next;
            for (at, record) in page.records.into_iter().take_while(|(at, _)| *at <= through) {
                if at != next { return Err(invalid_evidence()); }
                if !batch.is_some_and(|seal| seal.holds(at)) {
                    batch = Some(log.reads.seal_holding(segment, at).await.map_err(log_error)?);
                    if !batch.is_some_and(|seal| seal.holds(at) && seal.last <= through) {
                        return Err(invalid_evidence());
                    }
                }
                let seal = WriterSeal { genesis: segment.genesis.clone(), seal: batch };
                let evidence = CutEvidence { frame_digest: self.frame_digest(at, &record.bytes)?, seal };
                receipt_seals::record_cut(publication.store.as_ref(), &options.domain, options.database, at.0, evidence.encode()?).await?;
                next = rtdb_log::db_log::next(at)?;
            }
            if next == start { return Err(invalid_evidence()); }
            publication.keys.publish().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cut_codec_refuses_the_unversioned_shape() {
        let bytes = [0; 32];
        assert_eq!(CutEvidence::decode(&bytes, Uuid::nil(), Lsn(1)).err().unwrap().code, "rtdb.adapter/cut-evidence");
    }
}
