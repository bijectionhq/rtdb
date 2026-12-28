use rtdb_value::error::public;
use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_format_keys::log_record::RecordFacts;
use rtdb_log::physical::{BatchSeal, Lsn, SegmentRef};
use rtdb_storage_encoding::{schema::Schema};
use rtdb_tx::log_entry::OpenedBody;
use rtdb_unit_store::birth_records;
use rtdb_record_payload::{RecordKeys, RecordPayload};
use rtdb_log::segment_log::commitment::{OpeningPurpose, RecordProtection, SealHeader};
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

/// `bytes` as lower-case hexadecimal text.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().flat_map(|byte| {
        let (high, low) = record_protection_step::hex_pair(*byte);
        [char::from(high), char::from(low)]
    }).collect()
}

/// One of the two votes of a split history, as it is kept.
fn kept_vote(vote: &rtdb_log::physical::SignedPosition) -> rtdb_unit_store::lineage::split_history::KeeperVote {
    let mut signed = Vec::new();
    vote.put(&mut signed);
    rtdb_unit_store::lineage::split_history::KeeperVote {
        keeper: uuid::Uuid::from_u128(vote.keeper.0), store: uuid::Uuid::from_u128(vote.store.0),
        chain: hex(&vote.chain), signed: hex(&signed),
    }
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
                Err(error) => record_protection_step::opening_failure_step(error.has_detail(public::PLAIN_COMMITMENT), error),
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
        use rtdb_unit_store::lineage::split_history::SplitHistory;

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
    use rtdb_format_keys::log_record::{AlignedRecordFacts, ContinuingRecord as Record};
    use rtdb_frame_evidence::frame_header::{FrameCoordinates, RestoredControlFields};
    use rtdb_storage_encoding::coord::{Lsn as PosLsn, Version, WriterEpoch};
    use std::sync::Arc;
    use uuid::Uuid;

    async fn restore_frame(
        log: &SegmentLog, at: Lsn, fields: RestoredControlFields, record: &[u8],
    ) -> (FrameOpening, Bytes, Option<RestoredRecordOpening>) {
        let plain = log.prepare_plain(at, WriterEpoch(1), record, false, false).unwrap();
        let address = FrameCoordinates::default().address(at).unwrap();
        let encode = |digest, restore| Ok(rtdb_frame_evidence::frame_header::FrameHeader::Continuing(
            rtdb_frame_evidence::frame_header::ContinuingHeader {
                segment: rtdb_log::physical::SegmentId(1), idle_rounds: Vec::new(),
                time: rtdb_frame_evidence::frame_header::ContinuingTime::Untimed, coordinates: FrameCoordinates::default(),
                digest, commitment: Some(rtdb_frame_evidence::frame_header::HeaderCommitment::Restore(restore)),
            },
        ));
        let protection = log.protection().unwrap();
        protection.seal(at, address, SealHeader::Restored { fields, encode: &encode }, plain.bytes()).await.unwrap()
    }

    #[tokio::test]
    async fn restore_digest_mismatch_is_a_writer_fault_and_restored_frames_are_never_punctured() {
        let primary: Arc<dyn bijection_object_store::Bucket> = rtdb_keys::memory::memory_bucket("primary");
        let secondary: Arc<dyn bijection_object_store::Bucket> = rtdb_keys::memory::memory_bucket("secondary");
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary, rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects())).await.unwrap();
        let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([7; 32]), rtdb_effects::system::entropy());
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_keys::keyrings::UnitKeyrings::new(lineages));
        let db = Uuid::from_u128(1);
        let protection = Arc::new(LogRecordProtection {
            keys: RecordKeys::new(keyrings, LineageId([2; 16]), db),
            incidents: Arc::new(rtdb_observe::recording::IncidentRecorder::default()),
            store: Arc::new(rtdb_unit_store::memory::units()),
        });
        let log = SegmentLog::aligned(db, rtdb_log::physical::Replication::Standard).with_record_protection(protection.clone());
        let sections = rtdb_history::Entry::new(vec![
            rtdb_storage_encoding::schema::Framed::encode(&rtdb_history::lineage::Restored {
                cap: 200,
                marker_commit_micros: 500,
                position: Version(2),
                at: PosLsn(4),
                root: [7; 32],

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
        let wrong_fields = RestoredControlFields { cap_position: rtdb_storage_encoding::coord::Version(1), ..fields };
        let (wrong_opening, wrong_sealed, _) = restore_frame(&log, Lsn(5), wrong_fields, &encoded_record).await;
        let wrong_commit = wrong_opening.commitment().unwrap();
        assert!(matches!(
            protection.open_payload(Lsn(5), &wrong_opening, &wrong_commit, &wrong_sealed, OpeningPurpose::Read).await,
            Err(error) if error.has_detail(public::PLAIN_COMMITMENT)
        ));
    }

    #[tokio::test]
    async fn non_restored_control_frame_carrying_restore_digest_is_quarantined_and_still_punctured() {
        use {rtdb_log::physical::{
    AcceptedPage, CommitBound, Predecessor, SealedRun, SegState, SegmentGenesis, SegmentRef, StateRound, seal_record_payload,
}, rtdb_log::physical::{
    BatchSeal, KeeperId, LOG_FORMAT, Member, NO_ROOT, NodeId, PositionState, Record as KeeperRecord, Replication, Signer, Zone,
    chain_base, chain_step, plain_root,
}, bijection_effects::Key32};
        let primary: Arc<dyn bijection_object_store::Bucket> = rtdb_keys::memory::memory_bucket("primary");
        let secondary: Arc<dyn bijection_object_store::Bucket> = rtdb_keys::memory::memory_bucket("secondary");
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary, rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects())).await.unwrap();
        let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([7; 32]), rtdb_effects::system::entropy());
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
        let keyrings = Arc::new(rtdb_keys::keyrings::UnitKeyrings::new(lineages));
        let db = Uuid::from_u128(1);
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let protection = Arc::new(LogRecordProtection {
            keys: RecordKeys::new(keyrings, LineageId([2; 16]), db),
            incidents: incidents.clone(),
            store: Arc::new(rtdb_unit_store::memory::units()),
        });
        let log = SegmentLog::aligned(db, rtdb_log::physical::Replication::Standard).with_record_protection(protection.clone());

        let encoded_record = rtdb_tx::log_entry::encode_continuing(&Record::Beacon, &Default::default()).unwrap();

        let claimed = RestoredControlFields {
            marker_position: Lsn(1),
            marker_version: rtdb_storage_encoding::coord::Version(1),
            cap_position: rtdb_storage_encoding::coord::Version(0),
            cap_time_micros: None,
            previous_marker: None,
            restore_time_micros: Some(500),
        };
        let (mut opening, sealed, _) = restore_frame(&log, Lsn(1), claimed, &encoded_record).await;
        assert!(opening.header.restore_digest().unwrap().is_some());
        let commit = opening.commitment().unwrap();
        assert!(matches!(
            protection.open_payload(Lsn(1), &opening, &commit, &sealed, OpeningPurpose::Read).await,
            Err(error) if error.has_detail(public::PLAIN_COMMITMENT)
        ));

        let signer = Signer::draw(rtdb_effects::system::entropy().as_ref()).unwrap();
        let log_ref = rtdb_log::log_address::log_ref(&rtdb_log::memory::named("cell", "pool").db(db));
        let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref,
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty { opaque_root_digest: NO_ROOT },
            members: (1..=3).map(|id| Member {
                keeper: KeeperId(id),
                zone: Zone::new(format!("euw1-az{id}")).unwrap(),
                store: rtdb_log::physical::StoreIncarnation::volatile(KeeperId(id)),
            }).collect(),
            nonce: 1,
            last_allowed: Lsn(rtdb_log::physical::MAX_SEGMENT_RECORDS),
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
            marker_version: rtdb_storage_encoding::coord::Version(2),
            cap_position: rtdb_storage_encoding::coord::Version(0),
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
        use {rtdb_domain::lapse::ClockBounds, rtdb_log::physical::{IdentitySignature, KeeperId, PositionState, SegmentId, SignedPosition, StoreIncarnation, ZERO_NONCE}};

        let primary: Arc<dyn bijection_object_store::Bucket> = rtdb_keys::memory::memory_bucket("primary");
        let secondary: Arc<dyn bijection_object_store::Bucket> = rtdb_keys::memory::memory_bucket("secondary");
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", primary, secondary, rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects())).await.unwrap();
        let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([7; 32]), rtdb_effects::system::entropy());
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
            signature: IdentitySignature::new(rtdb_log::physical::SignerCredential::CertChain(vec![vec![1]]), 0x0403, vec![1]).unwrap(),
        };
        let found = rtdb_frame_evidence::frame_header::SplitHistory { segment: SegmentId(7), one: vote(1, 0xa), other: vote(2, 0xb) };
        protection.split_history(Lsn(9), &found).await;
        protection.split_history(Lsn(12), &found).await;

        let kept = rtdb_unit_store::lineage::split_history::SplitHistory::of(&store, db, Uuid::from_u128(7), 5).await.unwrap().unwrap();
        assert_eq!((kept.beacon, kept.position), (9, 5), "the first evidence stays");
        assert_eq!(kept.votes.each_ref().map(|vote| (vote.keeper.as_u128(), vote.chain.clone())), [(1, "0a".repeat(32)), (2, "0b".repeat(32))]);
        let mut signed = Vec::new();
        found.other.put(&mut signed);
        assert_eq!(kept.votes[1].signed, signed.iter().map(|byte| format!("{byte:02x}")).collect::<String>());
        assert_eq!(incidents.count(crate::incidents::LOG_HISTORY_SPLIT_TOTAL), 2);
    }
}
