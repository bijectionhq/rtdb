use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, SegmentRef};
use rtdb_keys::record_payload::{RecordKeys, RecordPayload};
use rtdb_log::db_log::commitment::RecordProtection;
use rtdb_types::{Result, frame_header::{ForkBirth, FrameKind, FrameOpening}};

pub(crate) struct LogRecordProtection {
    pub(crate) keys: RecordKeys,
    pub(crate) registers: Option<rtdb_store::directory::Registers>,
}

#[async_trait::async_trait]
impl RecordProtection for LogRecordProtection {
    async fn seal(
        &self, at: Lsn, recorded_micros: i64, kind: FrameKind, birth: Option<ForkBirth>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes)> {
        let payload = RecordPayload::new(plain)?;
        let opening = payload.opening(recorded_micros, kind, birth);
        let sealed = self.keys.seal(at.0, &payload).await?;
        Ok((opening, sealed))
    }

    async fn open(&self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8]) -> Result<Option<Bytes>> {
        let Some(payload) = self.keys.open(at.0, &opening.header, commit, sealed).await? else { return Ok(None); };
        let plain = payload.plaintext();
        if !rtdb_tx::log_entry::agrees_with_header(self.keys.database(), plain, &opening.header)? {
            return Err(rtdb_types::Anomaly::fault("rtdb.log/plain-commitment", "The recorded metadata disagrees with the decrypted frame"));
        }
        Ok(Some(Bytes::copy_from_slice(plain)))
    }

    async fn puncture(&self, at: Lsn, sealed: &[u8]) -> Result<()> {
        self.keys.puncture(at.0, sealed).await
    }

    async fn fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal) {
        use rtdb_store::directory::{Cell, Db, registers::quarantine::{QuarantineRecord, QuarantineStatus}};
        let db = Db(rtdb_types::log_address::database(&segment.genesis.db));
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
