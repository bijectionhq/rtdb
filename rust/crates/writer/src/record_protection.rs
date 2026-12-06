use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, SegmentRef};
use rtdb_format::log_record::Record;
use rtdb_unit_store::record_payload::{RecordKeys, RecordPayload};
use rtdb_log::segment_log::commitment::RecordProtection;
use {rtdb_value::error::{Anomaly, Result}, rtdb_log::frame_header::{ForkBirthRecord, FrameCoordinates, FrameKind, FrameOpening}};

pub(crate) struct LogRecordProtection {
    pub(crate) keys: RecordKeys,
    pub(crate) registers: Option<rtdb_store::directory::Registers>,
}

impl LogRecordProtection {
    pub(crate) async fn open_payload(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8],
    ) -> Result<Option<(RecordPayload, Record)>> {
        let Some(payload) = self.keys.open(opening.header.address(at)?, &opening.header, commit, sealed).await? else { return Ok(None); };
        let record = rtdb_tx::log_entry::payload_record(payload.plaintext())?;
        if !rtdb_tx::log_entry::agrees_with_header(self.keys.database(), &record, &opening.header, |filter| payload.fork_filter_digest(filter))? {
            return Err(Anomaly::fault("rtdb.log/plain-commitment", "The recorded metadata disagrees with the decrypted frame"));
        }
        Ok(Some((payload, record)))
    }
}

#[async_trait::async_trait]
impl RecordProtection for LogRecordProtection {
    async fn seal(
        &self, at: Lsn, coordinates: FrameCoordinates, recorded_micros: i64, kind: FrameKind, birth: Option<ForkBirthRecord<'_>>,
        staged_filter: Option<&[u8]>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes)> {
        let address = coordinates.address(at)?;
        let (payload, sealed) = match (birth.as_ref().and_then(|birth| birth.filter), staged_filter) {
            (Some(filter), Some(staged)) => self.keys.seal_fork_birth(address, filter, staged, plain).await?,
            (None, None) => {
                let payload = RecordPayload::new(plain)?;
                let sealed = self.keys.seal(address, &payload).await?;
                (payload, sealed)
            }
            _ => return Err(rtdb_log::seal_pack::malformed()),
        };
        let opening = payload.opening(recorded_micros, kind, coordinates, birth)?;
        Ok((opening, sealed))
    }

    async fn open(&self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.open_payload(at, opening, commit, sealed).await?
            .map(|(payload, _)| Bytes::copy_from_slice(payload.plaintext())))
    }

    async fn puncture(&self, at: Lsn, opening: &FrameOpening, sealed: &[u8]) -> Result<()> {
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
