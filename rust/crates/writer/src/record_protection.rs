use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, SegmentRef};
use rtdb_format::log_record::Record;
use rtdb_unit_store::record_payload::{RecordKeys, RecordPayload};
use rtdb_log::segment_log::commitment::RecordProtection;
use {rtdb_value::error::{Anomaly, Result}, rtdb_log::frame_header::{BirthRecord, FrameCoordinates, FrameKind, FrameOpening, RestoredControlFields, RestoredRecordOpening}};

pub(crate) struct LogRecordProtection {
    pub(crate) keys: RecordKeys,
    pub(crate) registers: Option<rtdb_store::directory::Registers>,
}

impl LogRecordProtection {
    pub(crate) async fn open_payload(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8],
    ) -> Result<Option<(RecordPayload, Record, Option<RestoredRecordOpening>)>> {
        let Some(payload) = self.keys.open(opening.header.address(at)?, &opening.header, commit, sealed).await? else { return Ok(None); };
        let record = rtdb_tx::log_entry::payload_record(payload.plaintext())?;
        if !rtdb_tx::log_entry::agrees_with_header(
            self.keys.database(), at.0, &record, &opening.header,
            |filter| payload.fork_filter_digest(filter),
            |fields| payload.restore_digest(fields),
        )? {
            return Err(Anomaly::fault("rtdb.log/plain-commitment", "The recorded metadata disagrees with the decrypted frame"));
        }
        let restored_opening = rtdb_tx::log_entry::restored_control_fields(at.0, &record)
            .map(|fields| payload.restored_opening(fields))
            .transpose()?;
        Ok(Some((payload, record, restored_opening)))
    }
}

#[async_trait::async_trait]
impl RecordProtection for LogRecordProtection {
    async fn seal(
        &self, at: Lsn, coordinates: FrameCoordinates, recorded_micros: i64, kind: FrameKind, birth: Option<BirthRecord<'_>>,
        restore: Option<RestoredControlFields>, staged_filter: Option<&[u8]>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)> {
        let address = coordinates.address(at)?;
        let (payload, sealed) = match (birth.as_ref().and_then(|birth| birth.filter()), staged_filter) {
            (Some(filter), Some(staged)) if restore.is_none() => self.keys.seal_fork_birth(address, filter, staged, plain).await?,
            (None, None) => {
                let payload = RecordPayload::new(plain)?;
                let sealed = self.keys.seal(address, &payload).await?;
                (payload, sealed)
            }
            _ => return Err(rtdb_log::seal_pack::malformed()),
        };
        let (opening, restore_opening) = payload.opening_with_restore(recorded_micros, kind, coordinates, birth, restore)?;
        Ok((opening, sealed, restore_opening))
    }

    async fn open(&self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.open_payload(at, opening, commit, sealed).await?
            .map(|(payload, _, _)| Bytes::copy_from_slice(payload.plaintext())))
    }

    async fn open_restore_opening(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8],
    ) -> Result<Option<RestoredRecordOpening>> {
        Ok(self.open_payload(at, opening, commit, sealed).await?
            .and_then(|(_, _, restored)| restored))
    }

    async fn puncture(&self, at: Lsn, opening: &FrameOpening, sealed: &[u8]) -> Result<()> {
        if opening.header.restore_digest.is_some() {
            return Ok(());
        }
        self.keys.puncture(opening.header.address(at)?, sealed).await
    }

    async fn fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal) {
        use rtdb_store::directory::{Cell, Db, registers::quarantine::{QuarantineRecord, QuarantineStatus}};
        let db = Db(rtdb_log::log_address::database(&segment.genesis.db));
        rtdb_maintenance::gc::writer_incidents::record_writer_equivocated();
        tracing::error!(target: "rtdb::incident", database = %db, position = at.0, code = rtdb_log::WRITER_EQUIVOCATED,
            "A committed log record does not open its writer's plaintext commitment");
        if let Some(registers) = &self.registers {
            let mut sent = Vec::new();
            seal.put(&mut sent);
            let record = QuarantineRecord { genesis: segment.genesis.bytes(), held: None, sent, status: QuarantineStatus::Pending };
            if let Err(error) = registers.quarantines().record(&Cell::new(segment.genesis.db.cell.as_str()), db, &record).await {
                tracing::error!(target: "rtdb::incident", database = %db, %error, "The writer's quarantine could not be recorded");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::kernel::LineageId;
    use rtdb_format::log_record::Record;
    use rtdb_log::frame_header::{FrameCoordinates, FrameKind, RestoredControlFields};
    use rtdb_value::coord::{Lsn as PosLsn, Version};
    use std::sync::Arc;
    use uuid::Uuid;

    #[tokio::test]
    async fn restore_digest_mismatch_is_a_writer_fault_and_restored_frames_are_never_punctured() {
        let primary: Arc<dyn keyhome::KeyBucket> = Arc::new(keyhome::MemoryKeyBucket::new("primary"));
        let secondary: Arc<dyn keyhome::KeyBucket> = Arc::new(keyhome::MemoryKeyBucket::new("secondary"));
        let home = keyhome::KeyHome::open("test", primary, secondary).await.unwrap();
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
        let lineages = Arc::new(keyhome::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_unit_store::keyrings::UnitKeyrings::new(lineages));
        let db = Uuid::from_u128(1);
        let protection = LogRecordProtection {
            keys: RecordKeys::new(keyrings, LineageId([2; 16]), db),
            registers: None,
        };
        let record = Record::Restored {
            cap: 200,
            position: Version(2),
            at: PosLsn(4),
            root: [7; 32],
            kept: None,
            scope_change: None,
            previous_marker: None,
            census: Vec::new(),
        };
        let encoded_record = record.encode().unwrap();
        let mut plain = Vec::with_capacity(9 + encoded_record.len());
        plain.extend_from_slice(&1_u64.to_be_bytes());
        plain.push(0);
        plain.extend_from_slice(&encoded_record);
        let fields = rtdb_tx::log_entry::restored_control_fields(5, &record).unwrap();
        let (opening, sealed, restored_opening) = protection.seal(
            Lsn(5), FrameCoordinates::default(), 500, FrameKind::Control, None, Some(fields), None, &plain,
        ).await.unwrap();
        let restored_opening = restored_opening.expect("restored opening");
        let commit = opening.commitment().unwrap();
        assert_eq!(
            protection.open_restore_opening(Lsn(5), &opening, &commit, &sealed).await.unwrap(),
            Some(restored_opening),
        );

        // Puncturing a Restored control record is a no-op so it remains readable.
        protection.puncture(Lsn(5), &opening, &sealed).await.unwrap();
        assert_eq!(
            protection.open_restore_opening(Lsn(5), &opening, &commit, &sealed).await.unwrap(),
            Some(restored_opening),
        );

        // A mismatched header.restore_digest (re-committed with wrong fields) faults the writer on open.
        let wrong_fields = RestoredControlFields { cap_position: 1, ..fields };
        let (wrong_opening, wrong_sealed, _) = protection.seal(
            Lsn(5), FrameCoordinates::default(), 500, FrameKind::Control, None, Some(wrong_fields), None, &plain,
        ).await.unwrap();
        let wrong_commit = wrong_opening.commitment().unwrap();
        assert_eq!(
            protection.open_payload(Lsn(5), &wrong_opening, &wrong_commit, &wrong_sealed).await.unwrap_err().code,
            "rtdb.log/plain-commitment",
        );
    }
}
