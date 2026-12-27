use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_persisted::durable_roots::staged_selection::StagedSelection;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_format::log_record::RecordFacts;
use logkeeper_contract::{BatchSeal, Lsn, SegmentRef};
use rtdb_value::{schema::Schema};
use rtdb_tx::log_entry::OpenedBody;
use rtdb_lineage::birth_records;
use rtdb_record_payload::{RecordKeys, RecordPayload};
use rtdb_log::segment_log::commitment::{OpeningPurpose, RecordProtection, SealHeader};
use {rtdb_value::error::{Anomaly, FaultKind, Kind, Result}, rtdb_frame_evidence::frame_header::{FrameAddress, FrameHeader, FrameOpening, RestoredRecordOpening}};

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
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
}

impl DomainRecordKeys {
    /// The record keys of the databases whose birth records `store` holds, sealed under `keyrings`; an opening that
    /// disagrees with its frame is counted in `incidents`.
    pub fn new(
        store: Arc<UnitStore>, keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>,
        incidents: Arc<dyn rtdb_observe::IncidentSink>,
    ) -> Self {
        Self { store, keyrings, incidents }
    }

    fn log_record_keys(&self, db: uuid::Uuid, founder: uuid::Uuid) -> RecordKeys {
        RecordKeys::new(Arc::clone(&self.keyrings), rtdb_keys::names::LineageId(founder.into_bytes()), db)
    }

    /// The protection of `db`'s log records, under its founder `founder`'s fork family.
    pub(crate) fn protection(&self, db: uuid::Uuid, founder: uuid::Uuid) -> LogRecordProtection {
        LogRecordProtection {
            keys: self.log_record_keys(db, founder), incidents: Arc::clone(&self.incidents), store: Arc::clone(&self.store),
        }
    }

    /// Stages `filter` for the fork child `database` born on `fork`, under the parent's fork family.
    pub(crate) async fn stage_fork_filter(
        &self, database: uuid::Uuid, fork: &rtdb_fold_persisted::durable_roots::ForkRoot, filter: &rtdb_history::fork_scope::ForkScopeFilter,
    ) -> Result<([u8; 32], Bytes)> {
        let founder = birth_records::lineage_of(self.store.as_ref(), fork.parent).await?;
        self.log_record_keys(database, founder).stage_fork_filter(birth_address(fork)?, filter).await
    }

    /// The staged filter `fork` records for its filtered child `database`, checked against its digest; `None` when the
    /// fork filters no child of that id or the staged ciphertext no longer opens.
    pub async fn open_staged_fork_filter(
        &self, database: uuid::Uuid, fork: &rtdb_fold_persisted::durable_roots::ForkRoot,
    ) -> Result<Option<rtdb_history::lineage::ForkBirthProof>> {
        let Some(image) = fork.filtered_child(fork.parent, database) else { return Ok(None); };
        let founder = birth_records::lineage_of(self.store.as_ref(), database).await?;
        let opening = self.log_record_keys(database, founder).open_staged_fork_filter(birth_address(fork)?, &image.sealed_filter).await?;
        let Some(opening) = opening else { return Ok(None); };
        let checked = opening.verifies(image.filter_digest.into());
        let opening = record_protection_step::checked_opening(opening, checked)?.ok_or_else(rtdb_log::seal_pack::malformed)?;
        Ok(Some(opening))
    }

    /// Destroys the key of the birth record of `database` with the staged filter that `fork` keeps, which is sealed under the
    /// same key. The birth root keeps that ciphertext for the life of the database, so without this it could still be opened
    /// after the segment of the birth record was dropped without a keeper to read the record from.
    pub(crate) async fn puncture_staged_filter(
        &self, database: uuid::Uuid, fork: &rtdb_fold_persisted::durable_roots::ForkRoot,
    ) -> Result<()> {
        let Some(image) = fork.filtered_child(fork.parent, database) else { return Ok(()); };
        let founder = birth_records::lineage_of(self.store.as_ref(), database).await?;
        StagedSelection { keys: self.log_record_keys(database, founder), address: birth_address(fork)?, sealed: image.sealed_filter.clone() }
            .destroy().await
    }

    /// The fork filter the birth record of `log`'s database carries, opened from its checked ciphertext; `None` for a
    /// database born unfiltered.
    pub async fn open_fork_filter(&self, log: &rtdb_log::DatabaseLog) -> Result<Option<rtdb_history::lineage::ForkBirthProof>> {
        let Some((birth, ciphertext)) = log.fork_birth_ciphertext().await? else { return Ok(None); };
        let database = log.database();
        let founder = birth_records::lineage_of(self.store.as_ref(), database).await?;
        let protection = LogRecordProtection {
            keys: self.log_record_keys(database, founder),
            incidents: Arc::clone(&self.incidents),
            store: Arc::clone(&self.store),
        };
        let at = birth.witness.genesis.base;
        let frame = &birth.frame.opening;
        let Some((_, rtdb_tx::log_entry::OpenedBody::Forked { opening, .. }, _)) =
            protection.open_payload(at, frame, &frame.commitment()?, &ciphertext, OpeningPurpose::Read).await?
        else { return Ok(None); };
        Ok(opening)
    }
}

/// Where the birth record of a child born on `fork` is sealed: at the version after the root's, also where the log position
/// is another. Its filter is staged under the same unit, so the puncture of the record erases both.
fn birth_address(fork: &rtdb_fold_persisted::durable_roots::ForkRoot) -> Result<FrameAddress> {
    fork.birth_address()
}

pub struct LogRecordProtection {
    pub(crate) keys: RecordKeys,
    pub(crate) incidents: Arc<dyn rtdb_observe::IncidentSink>,
    /// Where the votes of a split history are kept.
    pub(crate) store: Arc<UnitStore>,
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
            || payload.fork_filter_salt(),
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

    /// Seals `plain` at `address`. The record of a filtered birth goes under the key that its staged filter already has.
    async fn seal_payload(&self, address: FrameAddress, header: &SealHeader<'_>, plain: &[u8]) -> Result<(RecordPayload, Bytes)> {
        let (payload, sealed) = match &header {
            SealHeader::Genesis { filter: Some((filter, staged)), .. } =>
                self.keys.seal_fork_birth(address, filter, staged, plain).await?,
            SealHeader::Genesis { filter: None, .. } | SealHeader::Continuing(_) | SealHeader::Restored { .. } => {
                let payload = self.keys.payload(plain)?;
                let sealed = self.keys.seal(address, &payload).await?;
                (payload, sealed)
            }
        };
        Ok((payload, sealed))
    }
}

/// `bytes` as lower-case hexadecimal text.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().flat_map(|byte| {
        let (high, low) = record_protection_step::hex_pair(*byte);
        [char::from(high), char::from(low)]
    }).collect()
}

/// One of the two votes of a split history, as it is kept.
fn kept_vote(vote: &logkeeper_contract::SignedPosition) -> rtdb_lineage::lineage::split_history::KeeperVote {
    let mut signed = Vec::new();
    vote.put(&mut signed);
    rtdb_lineage::lineage::split_history::KeeperVote {
        keeper: uuid::Uuid::from_u128(vote.keeper.0), store: uuid::Uuid::from_u128(vote.store.0),
        chain: hex(&vote.chain), signed: hex(&signed),
    }
}

#[async_trait::async_trait]
impl RecordProtection for LogRecordProtection {

    async fn seal(
        &self, at: Lsn, address: FrameAddress, header: SealHeader<'_>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)> {
        let (payload, sealed) = self.seal_payload(address, &header, plain).await?;
        let digest = payload.digest();
        let (header, restore_opening) = match header {
            SealHeader::Genesis { filter, encode } => {
                let derived = filter.map(|(filter, _)| payload.fork_filter_digest(filter)).transpose()?.map(Into::into);
                (encode(digest, derived)?, None)
            }
            SealHeader::Continuing(encode) => (encode(digest)?, None),
            SealHeader::Restored { fields, encode } => {
                if !record_protection_step::marker_fits(fields.marker_position.0, fields.marker_version.0, at.0, address.stream, address.version.0) {
                    return Err(rtdb_log::seal_pack::malformed());
                }
                let restored = payload.restored_opening(fields)?;
                (encode(digest, restored.digest()?)?, Some(restored))
            }
        };
        let encoded = header.digest();
        let (header, restore_opening) = record_protection_step::sealed_header((header, restore_opening), encoded, digest)
            .ok_or_else(rtdb_log::seal_pack::malformed)?;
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

    async fn puncture(&self, released: rtdb_log::ReleasedRecord, opening: &FrameOpening, sealed: &[u8], _: &dyn RecordFacts) -> Result<()> {
        let at = released.at();
        let address = opening.header.coordinates()?.address(at)?;
        let evidence = if opening.header.restore_digest()?.is_some() {
            let commit = opening.commitment()?;
            match self.open_payload(at, opening, &commit, sealed, OpeningPurpose::Read).await {
                Ok(None) => Evidence::Gone,
                Ok(Some((_, OpenedBody::Sections(sections), _)))
                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => Evidence::Restored,
                Ok(Some(_)) => Evidence::Other,
                Err(error) if error.is(&Kind::Fault(FaultKind::PlainCommitment)) => Evidence::Disagrees,
                Err(error) => Evidence::Unknown(error),
            }
        } else {
            Evidence::NoDigest
        };
        if !record_protection_step::may_puncture(evidence)? { return Ok(()); }
        self.keys.puncture(address, sealed).await
    }

    async fn fault(&self, segment: &SegmentRef, at: Lsn, _seal: BatchSeal) {
        let db = rtdb_log::log_address::database_id(segment.genesis.log_ref.log);
        self.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::WRITER_EQUIVOCATED_TOTAL,
            rtdb_log::errors::WRITER_EQUIVOCATED.name,
            format!("The committed record at {} does not open its plaintext commitment", at.0),
        ).with_database(db.to_string()));
        tracing::error!(target: "rtdb::incident", database = %db, position = at.0, code = rtdb_log::errors::WRITER_EQUIVOCATED.name,
            "A committed log record does not open its writer's plaintext commitment");
    }

    async fn split_history(&self, at: Lsn, found: &rtdb_frame_evidence::frame_header::SplitHistory) {
        use rtdb_lineage::lineage::split_history::SplitHistory;

        let db = self.keys.database();
        let record = SplitHistory {
            database: db, segment: uuid::Uuid::from_u128(found.segment.0), position: found.one.accepted.0, beacon: at.0,
            votes: [kept_vote(&found.one), kept_vote(&found.other)],
        };
        let stored = record.record(self.store.as_ref()).await;
        self.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::LOG_HISTORY_SPLIT_TOTAL, rtdb_log::errors::LOG_HISTORY_SPLIT.name, found.to_string(),
        ).with_database(db.to_string()));
        tracing::error!(target: "rtdb::incident", database = %db, beacon = at.0, code = rtdb_log::errors::LOG_HISTORY_SPLIT.name,
            segment = %record.segment, position = record.position,
            one = %record.votes[0].keeper, one_chain = %record.votes[0].chain, one_signed = %record.votes[0].signed,
            other = %record.votes[1].keeper, other_chain = %record.votes[1].chain, other_signed = %record.votes[1].signed,
            "Two signed votes name two histories of one log segment, so one of their keepers is wrong");
        if let Err(error) = stored {
            tracing::error!(target: "rtdb::incident", database = %db, code = %error.code.name,
                "The votes of a split history are not stored; this log line has both, and the next attempt stores them");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_log::segment_log::{SegmentLog, commitment::StoredFrame};
    use rtdb_keys::names::LineageId;
    use rtdb_format::log_record::{AlignedRecordFacts, ContinuingRecord as Record};
    use rtdb_frame_evidence::frame_header::{FrameCoordinates, RestoredControlFields};
    use rtdb_value::coord::{Lsn as PosLsn, Version, WriterEpoch};
    use std::sync::Arc;
    use uuid::Uuid;

    async fn restore_frame(
        log: &SegmentLog, at: Lsn, fields: RestoredControlFields, record: &[u8],
    ) -> (FrameOpening, Bytes, Option<RestoredRecordOpening>) {
        let plain = log.prepare_plain(at, WriterEpoch(1), record, false, false).unwrap();
        let address = FrameCoordinates::default().address(at).unwrap();
        let encode = |digest, restore| Ok(rtdb_frame_evidence::frame_header::FrameHeader::Continuing(
            rtdb_frame_evidence::frame_header::ContinuingHeader {
                segment: logkeeper_contract::SegmentId(1), idle_rounds: Vec::new(),
                time: rtdb_frame_evidence::frame_header::ContinuingTime::Untimed, coordinates: FrameCoordinates::default(),
                digest, commitment: Some(rtdb_frame_evidence::frame_header::HeaderCommitment::Restore(restore)),
            },
        ));
        let protection = log.protection().unwrap();
        protection.seal(at, address, SealHeader::Restored { fields, encode: &encode }, plain.bytes()).await.unwrap()
    }

    #[tokio::test]
    async fn restore_digest_mismatch_is_a_writer_fault_and_restored_frames_are_never_punctured() {
        let primary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("primary"));
        let secondary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("secondary"));
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary, keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_keys::keyrings::UnitKeyrings::new(lineages));
        let db = Uuid::from_u128(1);
        let protection = Arc::new(LogRecordProtection {
            keys: RecordKeys::new(keyrings, LineageId([2; 16]), db),
            incidents: Arc::new(rtdb_observe::recording::IncidentRecorder::default()),
            store: Arc::new(rtdb_unit_store::memory::units()),
        });
        let log = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard).with_record_protection(protection.clone());
        let sections = rtdb_history::Entry::new(vec![
            rtdb_value::schema::Framed::encode(&rtdb_history::lineage::Restored {
                cap: 200,
                marker_commit_micros: 500,
                position: Version(2),
                at: PosLsn(4),
                root: [7; 32],
                kept: None,
                scope_change: None,
                previous_marker: None,
            }).unwrap(),
        ]).unwrap();
        let encoded_record = sections.encode().unwrap();
        let fields = rtdb_tx::log_entry::restored_control_fields(Lsn(5), FrameCoordinates::default(), &sections).unwrap().unwrap();
        let (opening, sealed, restored_opening) = restore_frame(&log, Lsn(5), fields, &encoded_record).await;
        let restored_opening = restored_opening.expect("restored opening");
        let commit = opening.commitment().unwrap();
        assert_eq!(
            protection.open_restore_opening(Lsn(5), &opening, &commit, &sealed, &AlignedRecordFacts).await.unwrap(),
            Some(restored_opening),
        );

        // Puncturing a Restored control record is a no-op so it remains readable.
        protection.puncture(rtdb_log::ReleasedRecord::fixture(Lsn(5)), &opening, &sealed, &AlignedRecordFacts).await.unwrap();
        assert_eq!(
            protection.open_restore_opening(Lsn(5), &opening, &commit, &sealed, &AlignedRecordFacts).await.unwrap(),
            Some(restored_opening),
        );

        // A mismatched header.restore_digest (re-committed with wrong fields) faults the writer on open.
        let wrong_fields = RestoredControlFields { cap_position: rtdb_value::coord::Version(1), ..fields };
        let (wrong_opening, wrong_sealed, _) = restore_frame(&log, Lsn(5), wrong_fields, &encoded_record).await;
        let wrong_commit = wrong_opening.commitment().unwrap();
        assert!(matches!(
            protection.open_payload(Lsn(5), &wrong_opening, &wrong_commit, &wrong_sealed, OpeningPurpose::Read).await,
            Err(error) if error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::PlainCommitment))
        ));
    }

    #[tokio::test]
    async fn non_restored_control_frame_carrying_restore_digest_is_quarantined_and_still_punctured() {
        use logkeeper_contract::{
            AcceptedPage, BatchSeal, CommitBound, FeedKey, Key32, KeeperId, LOG_FORMAT, Member,
            NO_ROOT, NodeId, PositionState, Predecessor, Record as KeeperRecord, Replication, SealedRun, SegState,
            SegmentGenesis, SegmentRef, Signer, StateRound, Zone, chain_base, chain_step, plain_root, seal_record_payload,
        };
        let primary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("primary"));
        let secondary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("secondary"));
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary, keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_keys::keyrings::UnitKeyrings::new(lineages));
        let db = Uuid::from_u128(1);
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let protection = Arc::new(LogRecordProtection {
            keys: RecordKeys::new(keyrings, LineageId([2; 16]), db),
            incidents: incidents.clone(),
            store: Arc::new(rtdb_unit_store::memory::units()),
        });
        let log = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard).with_record_protection(protection.clone());

        let encoded_record = rtdb_tx::log_entry::encode_continuing(&Record::Beacon, &Default::default()).unwrap();

        let claimed = RestoredControlFields {
            marker_position: Lsn(1),
            marker_version: rtdb_value::coord::Version(1),
            cap_position: rtdb_value::coord::Version(0),
            cap_time_micros: None,
            previous_marker: None,
            restore_time_micros: Some(500),
        };
        let (mut opening, sealed, _) = restore_frame(&log, Lsn(1), claimed, &encoded_record).await;
        assert!(opening.header.restore_digest().unwrap().is_some());
        let commit = opening.commitment().unwrap();
        assert!(matches!(
            protection.open_payload(Lsn(1), &opening, &commit, &sealed, OpeningPurpose::Read).await,
            Err(error) if error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::PlainCommitment))
        ));

        let signer = Signer::generate().unwrap();
        let log_ref = rtdb_log::log_address::log_ref(&rtdb_log::memory::named("cell", "pool").db(db));
        let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            feed_key: FeedKey::for_log(log_ref.log),
            log_ref,
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty { opaque_root_digest: NO_ROOT },
            members: (1..=3).map(|id| Member {
                keeper: KeeperId(id),
                zone: Zone::new(format!("euw1-az{id}")).unwrap(),
                store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)),
            }).collect(),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        });
        let rtdb_frame_evidence::frame_header::FrameHeader::Continuing(next) = &mut opening.header else { unreachable!() };
        next.segment = genesis.id();
        let commit = opening.commitment().unwrap();
        let commits = vec![commit];
        let root = plain_root(Lsn(1), commits.iter().copied()).unwrap();
        let segment = SegmentRef::new(genesis);
        let stored = StoredFrame { opening: opening.clone(), ciphertext: &sealed }.encode().unwrap();
        let key = Key32::new([9; 32]);
        let mut held = KeeperRecord::new(stored, commit);
        held.bytes = seal_record_payload(&key, segment.id, Lsn(1), &held.bytes).unwrap().into();
        let base = chain_base(segment.id);
        let seal = BatchSeal::sign_batch(
            &signer, segment.id, Lsn(1), Lsn(0), base, chain_step(&base, &held), root, Lsn(1),
        );
        let rows = vec![(Lsn(1), held)];
        let run = SealedRun::check(&segment, base, &rows, vec![seal], &[]).unwrap();
        let mut requests = Vec::new();
        let mut round = StateRound::ask(&segment, Replication::Standard, &mut requests, |q, request| q.push(request)).unwrap();
        for request in requests {
            let state = SegState {
                fencing: PositionState::Open, accepted: Lsn(1), commit: Lsn(1), base: Lsn(1),
                tip: None, signed: None, stamp: None,
            };
            round.take(request.send(|_, _| Ok(state)), |_, _| true, || true).unwrap();
        }
        let cut = round.finish().unwrap();
        let page = AcceptedPage::open(&key, &run, None, rows, CommitBound::Quorum(&cut)).unwrap();
        let err = log.puncture_fixture(&page, Lsn(1), &segment).await.unwrap_err();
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
            restore_time_micros: Some(500),
        };
        let (direct_opening, direct_sealed, _) = restore_frame(&log, Lsn(2), direct_claimed, &encoded_record).await;
        let direct_commit = direct_opening.commitment().unwrap();
        protection.puncture(rtdb_log::ReleasedRecord::fixture(Lsn(2)), &direct_opening, &direct_sealed, &AlignedRecordFacts).await.unwrap();
        let direct_address = direct_opening.header.address(Lsn(2)).unwrap();
        assert!(protection.keys.open(direct_address, &direct_opening.header, &direct_commit, &direct_sealed).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn both_votes_of_a_split_history_are_kept_and_counted() {
        use logkeeper_contract::{
            ClockBounds, IdentitySignature, KeeperId, PositionState, SegmentId, SignedPosition, StoreIncarnation, ZERO_NONCE,
        };

        let primary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("primary"));
        let secondary: Arc<dyn logkeeper_proto::Bucket> = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("secondary"));
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary, keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::draw(rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_effects::system::entropy()));
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
        let db = Uuid::from_u128(1);
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let store = Arc::new(rtdb_unit_store::memory::units());
        let protection = LogRecordProtection {
            keys: RecordKeys::new(Arc::new(rtdb_keys::keyrings::UnitKeyrings::new(lineages)), LineageId([2; 16]), db),
            incidents: incidents.clone(),
            store: Arc::clone(&store),
        };
        let vote = |keeper: u128, chain: u8| SignedPosition {
            keeper: KeeperId(keeper), store: StoreIncarnation(keeper + 10), state: PositionState::Open, accepted: Lsn(5),
            chain: [chain; 32], at_us: 1, clock_bounds: ClockBounds::EXACT, nonce: ZERO_NONCE,
            signature: IdentitySignature::new(vec![vec![1]], 0x0403, vec![1]).unwrap(),
        };
        let found = rtdb_frame_evidence::frame_header::SplitHistory { segment: SegmentId(7), one: vote(1, 0xa), other: vote(2, 0xb) };
        protection.split_history(Lsn(9), &found).await;
        protection.split_history(Lsn(12), &found).await;

        let kept = rtdb_lineage::lineage::split_history::SplitHistory::of(&store, db, Uuid::from_u128(7), 5).await.unwrap().unwrap();
        assert_eq!((kept.beacon, kept.position), (9, 5), "the first evidence stays");
        assert_eq!(kept.votes.each_ref().map(|vote| (vote.keeper.as_u128(), vote.chain.clone())), [(1, "0a".repeat(32)), (2, "0b".repeat(32))]);
        let mut signed = Vec::new();
        found.other.put(&mut signed);
        assert_eq!(kept.votes[1].signed, signed.iter().map(|byte| format!("{byte:02x}")).collect::<String>());
        assert_eq!(incidents.count(crate::incidents::LOG_HISTORY_SPLIT_TOTAL), 2);
    }
}
