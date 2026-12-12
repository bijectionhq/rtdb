use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Lsn, SegmentRef};
use rtdb_value::schema::Schema;
use rtdb_tx::log_entry::OpenedBody;
use rtdb_unit_store::crypt::lineage_secrets;
use rtdb_unit_store::record_payload::{RecordKeys, RecordPayload};
use rtdb_log::segment_log::commitment::RecordProtection;
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, HeaderInput, RestoredRecordOpening}};

/// Passive: the log record keys of every database of a storage domain, each under the fork family its founder was
/// born into, read from the domain's unconfined objects.
#[derive(Clone)]
pub struct DomainRecordKeys {
    store: Arc<UnitStore>,
    keyrings: Arc<rtdb_unit_store::keyrings::UnitKeyrings>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
}

impl DomainRecordKeys {
    /// The record keys of the databases whose birth records `store` holds, sealed under `keyrings`; an opening that
    /// disagrees with its frame is counted in `incidents`.
    pub fn new(
        store: Arc<UnitStore>, keyrings: Arc<rtdb_unit_store::keyrings::UnitKeyrings>,
        incidents: Arc<dyn rtdb_observe::IncidentSink>,
    ) -> Self {
        Self { store, keyrings, incidents }
    }

    fn log_record_keys(&self, db: uuid::Uuid, founder: uuid::Uuid) -> RecordKeys {
        RecordKeys::new(Arc::clone(&self.keyrings), rtdb_keys::names::LineageId(founder.into_bytes()), db)
    }

    /// The protection of `db`'s log records, under its founder `founder`'s fork family.
    pub(crate) fn protection(&self, db: uuid::Uuid, founder: uuid::Uuid) -> LogRecordProtection {
        LogRecordProtection { keys: self.log_record_keys(db, founder), incidents: Arc::clone(&self.incidents) }
    }

    /// Stages `filter` for the fork child `database` of `parent`, born at `at`, under the parent's fork family.
    pub(crate) async fn stage_fork_filter(
        &self, database: uuid::Uuid, parent: uuid::Uuid, at: Lsn, filter: &rtdb_history::fork_filter::ForkFilter,
    ) -> Result<([u8; 32], Bytes)> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), parent).await?;
        self.log_record_keys(database, founder).stage_fork_filter(rtdb_history::frame_header::FrameAddress::birth(at), filter).await
    }

    /// The staged filter `fork` records for its filtered child `database`, checked against its digest; `None` when the
    /// fork filters no child of that id or the staged ciphertext no longer opens.
    pub async fn open_staged_fork_filter(
        &self, database: uuid::Uuid, fork: &rtdb_fold_persisted::durable_roots::ForkRoot,
    ) -> Result<Option<rtdb_history::lineage::ForkFilterOpening>> {
        let Some(image) = fork.filtered_child(fork.parent, database) else { return Ok(None); };
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), database).await?;
        let at = rtdb_log::segment_log::next(logkeeper_contract::Lsn(fork.at))?;
        let opening = self.log_record_keys(database, founder).open_staged_fork_filter(rtdb_history::frame_header::FrameAddress::birth(at), &image.sealed_filter).await?;
        let Some(opening) = opening else { return Ok(None); };
        if !opening.verifies(image.filter_digest.into())? {
            return Err(rtdb_log::seal_pack::malformed());
        }
        Ok(Some(opening))
    }

    /// The fork filter the birth record of `log`'s database carries, opened from its checked ciphertext; `None` for a
    /// database born unfiltered.
    pub async fn open_fork_filter(&self, log: &rtdb_log::DatabaseLog) -> Result<Option<rtdb_history::lineage::ForkFilterOpening>> {
        let Some((birth, ciphertext)) = log.fork_birth_ciphertext().await? else { return Ok(None); };
        let database = log.database();
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), database).await?;
        let protection = crate::record_protection::LogRecordProtection {
            keys: self.log_record_keys(database, founder),
            incidents: Arc::clone(&self.incidents),
        };
        let at = birth.witness.genesis.base;
        let frame = &birth.frame.opening;
        let Some((_, rtdb_tx::log_entry::OpenedBody::Forked { opening, .. }, _)) =
            protection.open_payload(at, frame, &frame.commitment()?, &ciphertext).await?
        else { return Ok(None); };
        Ok(opening)
    }
}

pub(crate) struct LogRecordProtection {
    pub(crate) keys: RecordKeys,
    pub(crate) incidents: Arc<dyn rtdb_observe::IncidentSink>,
}

impl LogRecordProtection {
    pub(crate) async fn open_payload(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8],
    ) -> Result<Option<(RecordPayload, OpenedBody, Option<RestoredRecordOpening>)>> {
        let Some(payload) = self.keys.open(opening.header.address(at)?, &opening.header, commit, sealed).await? else { return Ok(None); };
        let (epoch, body) = rtdb_tx::log_entry::payload_body(payload.plaintext(), &opening.header, at)?;
        if !rtdb_tx::log_entry::agrees_with_header(
            self.keys.database(), at.0, epoch, &body, &opening.header,
            || payload.fork_filter_salt(),
            |fields| payload.restore_digest(fields),
        )? {
            return Err(Anomaly::from_code(rtdb_unit_store::errors::PLAIN_COMMITMENT, "The recorded metadata disagrees with the decrypted frame"));
        }
        let restored_opening = match &body {
            OpenedBody::Sections(sections) => rtdb_tx::log_entry::restored_control_fields(at, opening.header.coordinates(), sections)?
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
            HeaderInput::Genesis { birth, filter, tenancy } => {
                let derived = filter.map(|filter| payload.fork_filter_digest(filter)).transpose()?.map(Into::into);
                if birth.filter_digest() != derived {
                    return Err(rtdb_log::seal_pack::malformed());
                }
                (FrameHeader::Genesis { tenancy, birth, coordinates, digest }, None)
            }
            HeaderInput::Continuing { time, placed, control, tenancy } => (
                FrameHeader::Continuing(ContinuingHeader {
                    tenancy,
                    time, coordinates, digest, placed, commitment: control.map(rtdb_history::frame_header::HeaderCommitment::Control),
                }),
                None,
            ),
            HeaderInput::Restored { fields, placed, tenancy } => {
                if fields.marker_position != at || coordinates.stream != rtdb_history::frame_header::FrameStream::Home
                    || fields.marker_version != coordinates.version(at)?
                {
                    return Err(rtdb_log::seal_pack::malformed());
                }
                let restored = payload.restored_opening(fields)?;
                let header = FrameHeader::Continuing(ContinuingHeader {
                    tenancy,
                    time: ContinuingTime::Untimed, coordinates, digest, placed, commitment: Some(rtdb_history::frame_header::HeaderCommitment::Restore(restored.digest()?)),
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
                Ok(Some((_, OpenedBody::Sections(sections), _)))
                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => return Ok(()),
                Ok(Some(_)) => {}
                Err(error) if error.category() == AnomalyCategory::Unavailable => return Err(error),
                Err(_) => {}
            }
        }
        self.keys.puncture(address, sealed).await
    }

    async fn fault(&self, segment: &SegmentRef, at: Lsn, _seal: BatchSeal) {
        let db = rtdb_log::log_address::database(&segment.genesis.db);
        self.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::WRITER_EQUIVOCATED_TOTAL,
            rtdb_log::errors::WRITER_EQUIVOCATED.name,
            format!("The committed record at {} does not open its plaintext commitment", at.0),
        ).with_database(db.to_string()));
        tracing::error!(target: "rtdb::incident", database = %db, position = at.0, code = rtdb_log::errors::WRITER_EQUIVOCATED.name,
            "A committed log record does not open its writer's plaintext commitment");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_keys::names::LineageId;
    use rtdb_format::log_record::Record;
    use rtdb_history::frame_header::RestoredControlFields;
    use rtdb_value::coord::{Lsn as PosLsn, Version};
    use std::sync::Arc;
    use uuid::Uuid;

    #[tokio::test]
    async fn restore_digest_mismatch_is_a_writer_fault_and_restored_frames_are_never_punctured() {
        let primary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(keyhome::MemoryKeyBucket::new("primary"));
        let secondary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(keyhome::MemoryKeyBucket::new("secondary"));
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary).await.unwrap();
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_unit_store::keyrings::UnitKeyrings::new(lineages));
        let db = Uuid::from_u128(1);
        let protection = LogRecordProtection {
            keys: RecordKeys::new(keyrings, LineageId([2; 16]), db),
            incidents: Arc::new(rtdb_observe::recording::IncidentRecorder::default()),
        };
        let sections = rtdb_history::Entry::new(vec![
            rtdb_value::schema::Framed::encode(&rtdb_history::lineage::Restored {
                cap: 200,
                position: Version(2),
                at: PosLsn(4),
                root: [7; 32],
                kept: None,
                scope_change: None,
                previous_marker: None,
            }).unwrap().into_untyped(),
        ]).unwrap();
        let encoded_record = sections.encode().unwrap();
        let mut plain = Vec::with_capacity(9 + encoded_record.len());
        plain.extend_from_slice(&1_u64.to_be_bytes());
        plain.push(0);
        plain.extend_from_slice(&encoded_record);
        let fields = rtdb_tx::log_entry::restored_control_fields(Lsn(5), FrameCoordinates::default(), &sections).unwrap().unwrap();
        let (opening, sealed, restored_opening) = protection.seal(
            Lsn(5), FrameCoordinates::default(), HeaderInput::Restored { fields: fields, placed: false, tenancy: None }, None, &plain,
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
        let wrong_fields = RestoredControlFields { cap_position: rtdb_value::coord::Version(1), ..fields };
        let (wrong_opening, wrong_sealed, _) = protection.seal(
            Lsn(5), FrameCoordinates::default(), HeaderInput::Restored { fields: wrong_fields, placed: false, tenancy: None }, None, &plain,
        ).await.unwrap();
        let wrong_commit = wrong_opening.commitment().unwrap();
        assert!(matches!(
            protection.open_payload(Lsn(5), &wrong_opening, &wrong_commit, &wrong_sealed).await,
            Err(error) if error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::PlainCommitment))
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

        let primary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(keyhome::MemoryKeyBucket::new("primary"));
        let secondary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(keyhome::MemoryKeyBucket::new("secondary"));
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary).await.unwrap();
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_unit_store::keyrings::UnitKeyrings::new(lineages));
        let db = Uuid::from_u128(1);
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let protection = Arc::new(LogRecordProtection {
            keys: RecordKeys::new(keyrings, LineageId([2; 16]), db),
            incidents: incidents.clone(),
        });

        let encoded_record = Record::Beacon.encode().unwrap();
        let mut plain = Vec::with_capacity(9 + encoded_record.len());
        plain.extend_from_slice(&1_u64.to_be_bytes());
        plain.push(0);
        plain.extend_from_slice(&encoded_record);

        let claimed = RestoredControlFields {
            marker_position: Lsn(1),
            marker_version: rtdb_value::coord::Version(1),
            cap_position: rtdb_value::coord::Version(0),
            cap_time_micros: None,
            previous_marker: None,
            restore_time_micros: None,
        };
        let (opening, sealed, _) = protection.seal(
            Lsn(1), FrameCoordinates::default(), HeaderInput::Restored { fields: claimed, placed: false, tenancy: None }, None, &plain,
        ).await.unwrap();
        assert!(opening.header.restore_digest().is_some());
        let commit = opening.commitment().unwrap();
        assert!(matches!(
            protection.open_payload(Lsn(1), &opening, &commit, &sealed).await,
            Err(error) if error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::PlainCommitment))
        ));

        let signer = Signer::generate().unwrap();
        let db_ref = DbRef {
            cell: CellId::new("cell").unwrap(),
            pool: PoolId::new("pool").unwrap(),
            db: DbId(db.as_u128()),
        };
        let genesis = SegmentGenesis {
            domain: logkeeper_contract::DomainId::new("domain").unwrap(),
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
        assert_eq!(err.code, rtdb_log::errors::WRITER_EQUIVOCATED);
        let recorded = incidents.take();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].kind, "rtdb_writer_equivocated_total");
        assert_eq!(recorded[0].code, rtdb_log::errors::WRITER_EQUIVOCATED.name);

        let address = opening.header.address(Lsn(1)).unwrap();
        assert!(protection.keys.open(address, &opening.header, &commit, &sealed).await.unwrap().is_none());

        let direct_claimed = RestoredControlFields {
            marker_position: Lsn(2),
            marker_version: rtdb_value::coord::Version(2),
            cap_position: rtdb_value::coord::Version(0),
            cap_time_micros: None,
            previous_marker: None,
            restore_time_micros: None,
        };
        let (direct_opening, direct_sealed, _) = protection.seal(
            Lsn(2), FrameCoordinates::default(), HeaderInput::Restored { fields: direct_claimed, placed: false, tenancy: None }, None, &plain,
        ).await.unwrap();
        let direct_commit = direct_opening.commitment().unwrap();
        protection.puncture(Lsn(2), &direct_opening, &direct_sealed).await.unwrap();
        let direct_address = direct_opening.header.address(Lsn(2)).unwrap();
        assert!(protection.keys.open(direct_address, &direct_opening.header, &direct_commit, &direct_sealed).await.unwrap().is_none());
    }
}
