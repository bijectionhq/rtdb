use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, SegmentRef};
use rtdb_format::log_record::Record;
use rtdb_tx::log_entry::OpenedBody;
use rtdb_unit_store::record_payload::{RecordKeys, RecordPayload};
use rtdb_log::segment_log::commitment::RecordProtection;
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_log::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, HeaderInput, RestoredRecordOpening}};

pub(crate) struct LogRecordProtection {
    pub(crate) keys: RecordKeys,
    pub(crate) registers: Option<rtdb_store::directory::Registers>,
    pub(crate) incidents: std::sync::Arc<rtdb_observe::reclaim::ReclaimIncidents>,
}

impl LogRecordProtection {
    pub(crate) async fn open_payload(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8],
    ) -> Result<Option<(RecordPayload, OpenedBody, Option<RestoredRecordOpening>)>> {
        let Some(payload) = self.keys.open(opening.header.address(at)?, &opening.header, commit, sealed).await? else { return Ok(None); };
        let (epoch, body) = rtdb_tx::log_entry::payload_body(payload.plaintext(), &opening.header)?;
        if !rtdb_tx::log_entry::agrees_with_header(
            self.keys.database(), at.0, epoch, &body, &opening.header,
            || payload.fork_filter_salt(),
            |fields| payload.restore_digest(fields),
        )? {
            return Err(Anomaly::fault("rtdb.log/plain-commitment", "The recorded metadata disagrees with the decrypted frame"));
        }
        let restored_opening = match &body {
            OpenedBody::Continuing(record) => rtdb_tx::log_entry::restored_control_fields(at.0, record)
                .map(|fields| payload.restored_opening(fields)).transpose()?,
            _ => None,
        };
        Ok(Some((payload, body, restored_opening)))
    }
}

#[async_trait::async_trait]
impl RecordProtection for LogRecordProtection {
    async fn seal(
        &self, at: Lsn, coordinates: FrameCoordinates, header: HeaderInput<'_>, staged_filter: Option<&[u8]>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)> {
        let address = coordinates.address(at)?;
        let (payload, sealed) = match (header.filter(), staged_filter) {
            (Some(filter), Some(staged)) => self.keys.seal_fork_birth(address, filter, staged, plain).await?,
            (None, None) => {
                let payload = RecordPayload::new(plain)?;
                let sealed = self.keys.seal(address, &payload).await?;
                (payload, sealed)
            }
            _ => return Err(rtdb_log::seal_pack::malformed()),
        };
        let digest = payload.digest();
        let (header, restore_opening) = match header {
            HeaderInput::Genesis { birth, filter } => {
                let derived = filter.map(|filter| payload.fork_filter_digest(filter)).transpose()?.map(Into::into);
                if birth.filter_digest() != derived {
                    return Err(rtdb_log::seal_pack::malformed());
                }
                (FrameHeader::Genesis { birth, coordinates, digest }, None)
            }
            HeaderInput::Continuing(time) => (
                FrameHeader::Continuing(ContinuingHeader { time, coordinates, digest, restore_digest: None }),
                None,
            ),
            HeaderInput::Restored(fields) => {
                let restored = payload.restored_opening(fields)?;
                let header = FrameHeader::Continuing(ContinuingHeader {
                    time: ContinuingTime::Untimed, coordinates, digest, restore_digest: Some(restored.digest()?),
                });
                (header, Some(restored))
            }
        };
        let opening = FrameOpening { header, record_leaf: payload.leaf() };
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
        let address = opening.header.address(at)?;
        if opening.header.restore_digest().is_some() {
            let commit = opening.commitment()?;
            match self.open_payload(at, opening, &commit, sealed).await {
                Ok(None) => return Ok(()),
                Ok(Some((_, OpenedBody::Continuing(Record::Restored { .. }), _))) => return Ok(()),
                Ok(Some(_)) => {}
                Err(error) if error.category == AnomalyCategory::Unavailable => return Err(error),
                Err(_) => {}
            }
        }
        self.keys.puncture(address, sealed).await
    }

    async fn fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal) {
        use rtdb_store::directory::{Cell, Db, registers::quarantine::{QuarantineRecord, QuarantineStatus}};
        let db = Db(rtdb_log::log_address::database(&segment.genesis.db));
        self.incidents.record_writer_equivocated();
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
    use rtdb_log::frame_header::RestoredControlFields;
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
            incidents: Arc::default(),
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
            Lsn(5), FrameCoordinates::default(), HeaderInput::Restored(fields), None, &plain,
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
            Lsn(5), FrameCoordinates::default(), HeaderInput::Restored(wrong_fields), None, &plain,
        ).await.unwrap();
        let wrong_commit = wrong_opening.commitment().unwrap();
        assert!(matches!(
            protection.open_payload(Lsn(5), &wrong_opening, &wrong_commit, &wrong_sealed).await,
            Err(error) if error.code == "rtdb.log/plain-commitment"
        ));
    }

    #[tokio::test]
    async fn non_restored_control_frame_carrying_restore_digest_is_quarantined_and_still_punctured() {
        use logkeeper_contract::{
            BatchSeal, CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PlainBatch,
            PoolId, Predecessor, Record as KeeperRecord, SegmentGenesis, SegmentRef, Signer, Zone,
            chain_base, plain_root,
        };
        use rtdb_log::segment_log::{SegmentLog, commitment::StoredFrame};
        use rtdb_store::directory::{Cell, Db, Registers, registers::quarantine::QuarantineStatus};

        let primary: Arc<dyn keyhome::KeyBucket> = Arc::new(keyhome::MemoryKeyBucket::new("primary"));
        let secondary: Arc<dyn keyhome::KeyBucket> = Arc::new(keyhome::MemoryKeyBucket::new("secondary"));
        let home = keyhome::KeyHome::open("test", primary, secondary).await.unwrap();
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
        let lineages = Arc::new(keyhome::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_unit_store::keyrings::UnitKeyrings::new(lineages));
        let db = Uuid::from_u128(1);
        let registers = Registers::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()));
        let protection = Arc::new(LogRecordProtection {
            keys: RecordKeys::new(keyrings, LineageId([2; 16]), db),
            registers: Some(registers.clone()),
            incidents: Arc::default(),
        });

        let encoded_record = Record::Beacon.encode().unwrap();
        let mut plain = Vec::with_capacity(9 + encoded_record.len());
        plain.extend_from_slice(&1_u64.to_be_bytes());
        plain.push(0);
        plain.extend_from_slice(&encoded_record);

        let claimed = RestoredControlFields {
            marker_position: 1,
            cap_position: 0,
            cap_time_micros: None,
            previous_marker: None,
            restore_time_micros: None,
        };
        let (opening, sealed, _) = protection.seal(
            Lsn(1), FrameCoordinates::default(), HeaderInput::Restored(claimed), None, &plain,
        ).await.unwrap();
        assert!(opening.header.restore_digest().is_some());
        let commit = opening.commitment().unwrap();
        assert!(matches!(
            protection.open_payload(Lsn(1), &opening, &commit, &sealed).await,
            Err(error) if error.code == "rtdb.log/plain-commitment"
        ));

        let signer = Signer::generate();
        let db_ref = DbRef {
            cell: CellId::new("cell").unwrap(),
            pool: PoolId::new("pool").unwrap(),
            db: DbId(db.as_u128()),
        };
        let genesis = SegmentGenesis {
            format: LOG_FORMAT,
            feed_key: FeedKey::for_database(db_ref.db),
            db: db_ref,
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3).map(|id| Member {
                keeper: KeeperId(id),
                zone: Zone::new(format!("zone-{id}")).unwrap(),
            }).collect(),
            masking_base: Lsn(0),
            nonce: 1,
        };
        let commits = vec![commit];
        let root = plain_root(Lsn(1), commits.iter().copied()).unwrap();
        let seal = BatchSeal::sign_batch(
            &signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1),
        );
        let batch = PlainBatch { seal, commits };
        let segment = SegmentRef::new(genesis);
        let stored = StoredFrame { opening: opening.clone(), ciphertext: &sealed }.encode().unwrap();
        let keeper_record = KeeperRecord::plain(stored, commit);
        let log = SegmentLog::new(db).with_record_protection(Arc::clone(&protection) as Arc<dyn RecordProtection>);

        let err = log.puncture_frame(Lsn(1), &keeper_record, &segment, &batch).await.unwrap_err();
        assert_eq!(err.code, rtdb_log::WRITER_EQUIVOCATED);

        let quarantine = registers.quarantines().quarantine(&Cell::new("cell"), Db(db)).await.unwrap()
            .expect("quarantine recorded");
        assert_eq!(quarantine.status, QuarantineStatus::Pending);
        assert!(quarantine.active());

        let address = opening.header.address(Lsn(1)).unwrap();
        assert!(protection.keys.open(address, &opening.header, &commit, &sealed).await.unwrap().is_none());

        let direct_claimed = RestoredControlFields {
            marker_position: 2,
            cap_position: 0,
            cap_time_micros: None,
            previous_marker: None,
            restore_time_micros: None,
        };
        let (direct_opening, direct_sealed, _) = protection.seal(
            Lsn(2), FrameCoordinates::default(), HeaderInput::Restored(direct_claimed), None, &plain,
        ).await.unwrap();
        let direct_commit = direct_opening.commitment().unwrap();
        protection.puncture(Lsn(2), &direct_opening, &direct_sealed).await.unwrap();
        let direct_address = direct_opening.header.address(Lsn(2)).unwrap();
        assert!(protection.keys.open(direct_address, &direct_opening.header, &direct_commit, &direct_sealed).await.unwrap().is_none());
    }
}
