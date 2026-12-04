use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, Refusal, SegmentRef};
use rtdb_keys::storage::receipt_seals;
use rtdb_log::{DatabaseLog, WriterSeal, log_error};
use rtdb_types::{Anomaly, Result};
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

impl WriteView<'_> {
    /// Reads the stable digest and seal of a retained cut together.
    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        if let Some(kept) = self.kept_cut(position).await? {
            return Ok(Some(kept));
        }
        let Some((log, segment, batch)) = self.original_cut(position).await? else { return self.kept_cut(position).await };
        let at = Lsn(position);
        match log.reads.read(&segment, at, 1).await {
            Ok(page) => {
                let Some((found, frame)) = page.records.into_iter().next() else { return Err(invalid_evidence()) };
                if found != at { return Err(invalid_evidence()); }
                let digest = self.frame_digest(at, &frame.bytes)?;
                Ok(Some((digest, WriterSeal { genesis: segment.genesis, seal: Some(batch) })))
            }
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => self.kept_cut(position).await,
            Err(error) => Err(log_error(error)),
        }
    }

    pub(super) async fn kept_cut(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        let options = &self.database.options;
        receipt_seals::cut(self.database.store.as_ref(), &options.domain, options.database, position).await?
            .map(|bytes| CutEvidence::decode(&bytes, options.database, Lsn(position))
                .map(|evidence| (evidence.frame_digest, evidence.seal)))
            .transpose()
    }

    /// The seal originally stored with the append. A re-sign can change the signed commit watermark.
    pub(super) async fn original_cut_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        match self.original_cut(position).await? {
            Some((_, segment, seal)) => Ok(Some(WriterSeal { genesis: segment.genesis, seal: Some(seal) })),
            None => Ok(self.kept_cut(position).await?.map(|(_, seal)| seal)),
        }
    }

    async fn original_cut(&self, position: u64) -> Result<Option<(&DatabaseLog, SegmentRef, BatchSeal)>> {
        let at = Lsn(position);
        if at > self.database.state().head {
            return Ok(None);
        }
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let stand = seat.stand();
        let segment = match stand.newest_first().find(|segment| at >= segment.genesis.base) {
            Some(segment) => Some(segment.clone()),
            None => seat.log.segment_holding(at).await.map_err(log_error)?,
        };
        let Some(segment) = segment.filter(|segment| segment.genesis.db == seat.log.db) else { return Ok(None) };
        match seat.log.reads.seal_holding(&segment, at).await {
            Ok(seal) => Ok(Some((&seat.log, segment, seal))),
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
