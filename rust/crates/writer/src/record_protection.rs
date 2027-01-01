use rtdb_value::error::public;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_format_keys::log_record::RecordFacts;
use rtdb_storage_encoding::{coord::Lsn, schema::Schema};
use rtdb_tx::{log_entry::OpenedBody, record_codec::{OpeningPurpose, RecordProtection, ReleasedRecord, SealHeader}};
use crate::record_payload::{RecordKeys, RecordPayload};
use {rtdb_value::error::{Anomaly, Result}, rtdb_frame_evidence::frame_header::{FrameAddress, FrameOpening, RestoredRecordOpening}};

#[path = "record_protection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_protection_step;

use record_protection_step::Evidence;

/// The domain's passive factory for record protection under each database's fork family.
#[derive(Clone)]
pub struct DomainRecordKeys {
    keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
}

impl DomainRecordKeys {
    /// The record keys of the databases whose birth records `store` holds, sealed under `keyrings`.
    pub fn new(keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>, incidents: Arc<dyn rtdb_observe::IncidentSink>) -> Self {
        Self { keyrings, incidents }
    }

    fn log_record_keys(&self, db: uuid::Uuid, founder: uuid::Uuid) -> RecordKeys {
        RecordKeys::new(Arc::clone(&self.keyrings), rtdb_keys::names::LineageId(founder.into_bytes()), db)
    }

    /// The protection of `db`'s log records, under its founder `founder`'s fork family.
    pub(crate) fn protection(&self, db: uuid::Uuid, founder: uuid::Uuid) -> LogRecordProtection {
        LogRecordProtection { keys: self.log_record_keys(db, founder), incidents: Arc::clone(&self.incidents) }
    }

}

pub struct LogRecordProtection {
    pub(crate) keys: RecordKeys,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
}

pub fn invalid_opening() -> Anomaly {
    Anomaly::from_code(rtdb_frame_evidence::errors::PLAIN_COMMITMENT, "The recorded metadata disagrees with the decrypted frame")
}

impl LogRecordProtection {
    pub(crate) async fn open_payload(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], purpose: OpeningPurpose,
    ) -> Result<Option<(RecordPayload, OpenedBody, Option<RestoredRecordOpening>)>> {
        self.decode_payload(at, opening, commit, sealed, purpose).await.inspect_err(|error| {
            if error.has_detail(public::PLAIN_COMMITMENT) {
                let db = self.keys.database();
                self.incidents.record(rtdb_observe::Incident::new(
                    crate::incidents::WRITER_EQUIVOCATED_TOTAL,
                    rtdb_log::errors::WRITER_EQUIVOCATED.name,
                    format!("The committed record at {} does not open its plaintext commitment", at.0),
                ).with_database(db.to_string()));
                tracing::error!(target: "rtdb::incident", database = %db, position = at.0, code = error.code.name,
                    "A committed log record does not open its writer's plaintext commitment");
            }
        })
    }

    async fn decode_payload(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], purpose: OpeningPurpose,
    ) -> Result<Option<(RecordPayload, OpenedBody, Option<RestoredRecordOpening>)>> {
        let coordinates = opening.header.coordinates()?;
        let Some(payload) = self.keys.open(coordinates.address(at)?, &opening.header, commit, sealed).await? else { return Ok(None); };
        let (epoch, body) = rtdb_tx::log_entry::payload_body(payload.plaintext(), &opening.header, at)?;
        let checked = rtdb_tx::log_entry::agrees_with_header(
            self.keys.database(), at.0, epoch, &body, &opening.header, purpose,
            |fields| payload.restore_digest(fields),
        );
        let (payload, body) = record_protection_step::checked_opening((payload, body), checked)?.ok_or_else(invalid_opening)?;
        let restoration = match &body {
            OpenedBody::Sections(sections) => rtdb_tx::log_entry::restored_control_fields(at, coordinates, sections)?
                .map(|fields| payload.restored_opening(fields)),
            _ => None,
        };
        let restored_opening = record_protection_step::restore_result(restoration)?;
        Ok(Some((payload, body, restored_opening)))
    }

    /// What the payload of a record that claims to be a restore marker shows.
    async fn restore_evidence(&self, at: Lsn, opening: &FrameOpening, sealed: &[u8]) -> Result<Evidence<Anomaly>> {
        let commit = opening.commitment()?;
        Ok(match self.open_payload(at, opening, &commit, sealed, OpeningPurpose::Read).await {
            Ok(None) => Evidence::Gone,
            Ok(Some((_, OpenedBody::Sections(sections), _)))
                if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => Evidence::Restored,
            Ok(Some(_)) => Evidence::Other,
            Err(error) => record_protection_step::opening_failure_step(error.has_detail(public::PLAIN_COMMITMENT), error),
        })
    }

    async fn seal_payload(&self, address: FrameAddress, plain: &[u8]) -> Result<(RecordPayload, Bytes)> {
        let payload = self.keys.payload(plain)?;
        let sealed = self.keys.seal(address, &payload).await?;
        Ok((payload, sealed))
    }
}

fn malformed() -> Anomaly {
    Anomaly::from_code(rtdb_frame_evidence::errors::PLAIN_COMMITMENT, "The sealed header does not name the payload that it covers")
}

#[async_trait::async_trait]
impl RecordProtection for LogRecordProtection {

    async fn seal(
        &self, at: Lsn, address: FrameAddress, header: SealHeader<'_>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)> {
        let (payload, sealed) = self.seal_payload(address, plain).await?;
        let digest = payload.digest();
        let (header, restore_opening) = match header {
            SealHeader::Genesis { encode } => (encode(digest)?, None),
            SealHeader::Continuing(encode) => (encode(digest)?, None),
            SealHeader::Restored { fields, encode } => {
                if !record_protection_step::marker_fits(fields.marker_position.0, fields.marker_version.0, at.0, address.stream, address.version.0) {
                    return Err(malformed());
                }
                let restored = payload.restored_opening(fields)?;
                (encode(digest, restored.digest()?)?, Some(restored))
            }
        };
        let encoded = header.digest();
        let (header, restore_opening) = record_protection_step::sealed_header((header, restore_opening), encoded, digest)
            .ok_or_else(malformed)?;
        let opening = FrameOpening { header, record_leaf: payload.leaf() };
        Ok((opening, sealed, restore_opening))
    }

    async fn open(&self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], _: &dyn RecordFacts, purpose: OpeningPurpose) -> Result<Option<Bytes>> {
        Ok(self.open_payload(at, opening, commit, sealed, purpose).await?
            .map(|(payload, _, _)| Bytes::copy_from_slice(payload.plaintext())))
    }

    async fn open_restore_opening(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], _: &dyn RecordFacts,
    ) -> Result<Option<RestoredRecordOpening>> {
        Ok(self.open_payload(at, opening, commit, sealed, OpeningPurpose::Read).await?
            .and_then(|(_, _, restored)| restored))
    }

    async fn puncture(&self, released: ReleasedRecord, opening: &FrameOpening, sealed: &[u8], _: &dyn RecordFacts) -> Result<()> {
        let at = released.at();
        let address = opening.header.coordinates()?.address(at)?;
        let evidence = if opening.header.restore_digest()?.is_some() {
            self.restore_evidence(at, opening, sealed).await?
        } else {
            Evidence::NoDigest
        };
        if !record_protection_step::may_puncture(evidence)? { return Ok(()); }
        self.keys.puncture(address, sealed).await
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format_keys::log_record::AlignedRecordFacts;
    use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
    use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader};
    use rtdb_observe::recording::IncidentRecorder;
    use uuid::Uuid;

    #[tokio::test]
    async fn only_a_commitment_mismatch_reports_the_database_and_physical_position() {
        let db = Uuid::from_u128(17);
        let incidents = Arc::new(IncidentRecorder::default());
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let protection = DomainRecordKeys::new(keyrings, incidents.clone()).protection(db, Uuid::from_bytes([2; 16]));
        let at = Lsn(41);
        let coordinates = FrameCoordinates::aligned(7);
        let (payload, sealed) = protection.seal_payload(coordinates.address(at).unwrap(), b"record").await.unwrap();
        let header = FrameHeader::Continuing(ContinuingHeader {
            segment: rtdb_log::SegmentId(3), idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
            coordinates, digest: payload.digest(), commitment: None,
        });
        let mut opening = FrameOpening { header, record_leaf: payload.leaf() };
        opening.record_leaf[0] ^= 1;
        let commit = opening.commitment().unwrap();
        let facts = &AlignedRecordFacts;
        let error = protection.open(at, &opening, &commit, &[], facts, OpeningPurpose::Read).await.unwrap_err();
        assert!(!error.has_detail(public::PLAIN_COMMITMENT));
        assert!(incidents.take().is_empty());

        let error = protection.open(at, &opening, &commit, &sealed, facts, OpeningPurpose::OrderedReplay).await.unwrap_err();
        assert_eq!(error.code, rtdb_frame_evidence::errors::PLAIN_COMMITMENT);
        let reports = incidents.take();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].kind, "rtdb_writer_equivocated_total");
        assert_eq!(reports[0].code, rtdb_log::errors::WRITER_EQUIVOCATED.name);
        assert_eq!(reports[0].database, Some(db.to_string()));
        assert_eq!(reports[0].detail, "The committed record at 41 does not open its plaintext commitment");
    }
}
