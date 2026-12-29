use rtdb_value::error::public;
use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_format_keys::log_record::RecordFacts;
use rtdb_storage_encoding::{coord::Lsn, schema::Schema};
use rtdb_tx::{log_entry::OpenedBody, record_codec::{OpeningPurpose, RecordProtection, ReleasedRecord, SealHeader}};
use rtdb_unit_store::birth_records;
use rtdb_record_payload::{RecordKeys, RecordPayload};
use {rtdb_value::error::{Anomaly, Result}, rtdb_frame_evidence::frame_header::{FrameAddress, FrameHeader, FrameOpening, RestoredRecordOpening}};

#[path = "record_protection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_protection_step;

use record_protection_step::Evidence;

/// Passive: the log record keys of every database of a storage domain, each under the fork family its founder was
/// born into, read from the domain's unconfined objects.
#[derive(Clone)]
pub struct DomainRecordKeys {
    store: Arc<UnitStore>,
    keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>,
}

impl DomainRecordKeys {
    /// The record keys of the databases whose birth records `store` holds, sealed under `keyrings`.
    pub fn new(store: Arc<UnitStore>, keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>) -> Self { Self { store, keyrings } }

    fn log_record_keys(&self, db: uuid::Uuid, founder: uuid::Uuid) -> RecordKeys {
        RecordKeys::new(Arc::clone(&self.keyrings), rtdb_keys::names::LineageId(founder.into_bytes()), db)
    }

    /// The protection of `db`'s log records, under its founder `founder`'s fork family.
    pub(crate) fn protection(&self, db: uuid::Uuid, founder: uuid::Uuid) -> LogRecordProtection {
        LogRecordProtection { keys: self.log_record_keys(db, founder) }
    }

}

pub struct LogRecordProtection {
    pub(crate) keys: RecordKeys,
}

pub fn invalid_opening() -> Anomaly {
    Anomaly::from_code(rtdb_frame_evidence::errors::PLAIN_COMMITMENT, "The recorded metadata disagrees with the decrypted frame")
}

impl LogRecordProtection {
    pub(crate) async fn open_payload(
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
        let restored_opening = match &body {
            OpenedBody::Sections(sections) => rtdb_tx::log_entry::restored_control_fields(at, coordinates, sections)?
                .map(|fields| payload.restored_opening(fields)).transpose()?,
            _ => None,
        };
        Ok(Some((payload, body, restored_opening)))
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
            let commit = opening.commitment()?;
            match self.open_payload(at, opening, &commit, sealed, OpeningPurpose::Read).await {
                Ok(None) => Evidence::Gone,
                Ok(Some((_, OpenedBody::Sections(sections), _)))
                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => Evidence::Restored,
                Ok(Some(_)) => Evidence::Other,
                Err(error) => record_protection_step::opening_failure_step(error.has_detail(public::PLAIN_COMMITMENT), error),
            }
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
    use rtdb_frame_evidence::frame_header::{
        ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, HeaderCommitment, RestoredControlFields,
    };
    use rtdb_log::{RtdbLog, State};
    use rtdb_storage_encoding::{coord::{Version, WriterEpoch}, schema::Framed};
    use rtdb_tx::record_codec::RecordCodec;
    use uuid::Uuid;

    async fn protection(db: Uuid) -> Arc<LogRecordProtection> {
        let primary: Arc<dyn bijection_object_store::Bucket> = rtdb_keys::memory::memory_bucket("primary");
        let secondary: Arc<dyn bijection_object_store::Bucket> = rtdb_keys::memory::memory_bucket("secondary");
        let runtime = rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects());
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary, runtime).await.unwrap();
        let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([7; 32]), rtdb_effects::system::entropy());
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_keys::keyrings::UnitKeyrings::new(lineages));
        Arc::new(LogRecordProtection { keys: RecordKeys::new(keyrings, rtdb_keys::names::LineageId([2; 16]), db) })
    }
}
