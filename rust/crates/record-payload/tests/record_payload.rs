use rtdb_history::fork_scope::ForkScopeFilter;
use rtdb_record_payload::{RecordKeys, RecordPayload, record_object};
use rtdb_unit_store::unit::{self, UnitHeader};
use std::sync::Arc;
use logkeeper_contract::{
    BatchSeal, ClusterId, FeedKey, GroupId, KeeperId, LOG_FORMAT, LogId, LogRef, Lsn, Member, NodeId, OwnerGroup,
    PlainBatch, Predecessor, ScopeId, SegmentGenesis, Signer, chain_base, plain_root,
};
use rtdb_keys::names::LineageId;
use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameAddress, FrameCoordinates, FrameHeader, FrameOpening, RestoredControlFields, RestoredRecordOpening, record_leaf, restore_open_salt};
use rtdb_history::lineage::{Birth, ForkBirthProof, ForkOrigin, ForkPoint, ForkedBirth, fork_filter_salt};
use rtdb_value::{coord::{Cut, DatabaseId, TimedCut}, timestamp::Timestamp};

fn timed_opening(payload: &RecordPayload, time: i64, coordinates: FrameCoordinates) -> FrameOpening {
    FrameOpening {
        header: FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(Timestamp(time)), coordinates, digest: payload.digest(), commitment: None,
        }),
        record_leaf: payload.leaf(),
    }
}

fn fork_opening(payload: &RecordPayload, child: DatabaseId, cut: TimedCut, filter: &ForkScopeFilter) -> FrameOpening {
    let point = ForkPoint { cut, filter: Some(payload.fork_filter_digest(filter).unwrap().into()) };
    let birth = Birth::Forked(ForkedBirth::new(child, ForkOrigin::Branch { from: point }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap());
    FrameOpening {
        header: FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth, coordinates: FrameCoordinates::default(), digest: payload.digest() },
        record_leaf: payload.leaf(),
    }
}

const LINEAGE: LineageId = LineageId([2; 16]);

async fn salt(
    keyrings: &rtdb_keys::keyrings::UnitKeyrings, address: FrameAddress, database: uuid::Uuid, ciphertext: &[u8],
) -> [u8; 32] {
    let name = record_object(database, address).unwrap();
    let header = UnitHeader::parse(&name, ciphertext).unwrap();
    let keyring = keyrings.fresh_assignment(&name, header.seal).await.unwrap();
    unit::open(&keyring, &name, ciphertext).unwrap()[..32].try_into().unwrap()
}

#[tokio::test]
async fn record_keys_return_only_plaintext_and_punctured_ciphertext_stops_opening() {
    let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let keys = RecordKeys::new(keyrings, LineageId([2; 16]), uuid::Uuid::from_u128(1));
    let position = FrameAddress { stream: 0, version: rtdb_value::coord::Version(1), ordinal: 0 };
    let plain = b"record".as_slice();
    let payload = keys.payload(plain).unwrap();
    let opening = timed_opening(&payload, 10, FrameCoordinates::default());
    let commit = opening.commitment().unwrap();
    let ciphertext = keys.seal(position, &payload).await.unwrap();

    let opened = keys.open(position, &opening.header, &commit, &ciphertext).await.unwrap();
    assert_eq!(opened.as_ref().map(RecordPayload::plaintext), Some(plain));

    keys.puncture(position, &ciphertext).await.unwrap();
    assert!(keys.open(position, &opening.header, &commit, &ciphertext).await.unwrap().is_none());
}

#[test]
fn a_frame_unit_names_its_database_stream_version_and_ordinal_and_never_its_log_position() {
    use rtdb_value::coord::Version;
    let database = uuid::Uuid::from_u128(1);
    let name = record_object(database, FrameAddress { stream: 2, version: Version(0x41), ordinal: 1 }).unwrap();
    assert_eq!(name.as_str(), format!("log-records/{}/00000002/0000000000000041/00000001", database.simple()));
    let home = record_object(database, FrameAddress::birth(Lsn(0x41))).unwrap();
    assert_eq!(home.as_str(), format!("log-records/{}/00000000/0000000000000041/00000000", database.simple()));
}

#[tokio::test]
async fn a_payload_sealed_at_one_address_refuses_to_open_at_another_version_stream_ordinal_or_database() {
    use rtdb_value::coord::Version;
    let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let database = uuid::Uuid::from_u128(1);
    let sealed_at = FrameAddress { stream: 0, version: Version(7), ordinal: 0 };
    let keys = RecordKeys::new(keyrings.clone(), LINEAGE, database);
    let payload = keys.payload(b"record").unwrap();
    let header = timed_opening(&payload, 11, FrameCoordinates::default()).header;
    let commit = header.commitment(&payload.leaf()).unwrap();
    let bytes = keys.seal(sealed_at, &payload).await.unwrap();
    assert!(keys.open(sealed_at, &header, &commit, &bytes).await.unwrap().is_some());
    for (other_database, altered) in [
        (database, FrameAddress { version: Version(8), ..sealed_at }),
        (database, FrameAddress { stream: 1, ..sealed_at }),
        (database, FrameAddress { ordinal: 1, ..sealed_at }),
        (uuid::Uuid::from_u128(2), sealed_at),
    ] {
        let other = RecordKeys::new(keyrings.clone(), LINEAGE, other_database);
        assert!(other.open(altered, &header, &commit, &bytes).await.is_err(), "{altered:?}");
    }
}

#[tokio::test]
async fn puncturing_one_home_frame_spares_the_other_frame_in_its_keyring() {
    use rtdb_value::coord::Version;
    let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let keys = RecordKeys::new(keyrings, LineageId([2; 16]), uuid::Uuid::from_u128(1));
    let first = FrameAddress { stream: 0, version: Version(5), ordinal: 0 };
    let second = FrameAddress { version: Version(6), ..first };
    let mut sealed = Vec::new();
    for (address, plain) in [(first, b"first".as_slice()), (second, b"second")] {
        let payload = keys.payload(plain).unwrap();
        let coordinates = FrameCoordinates { ordinal: address.ordinal, ..FrameCoordinates::default() };
        let opening = timed_opening(&payload, 10, coordinates);
        let commit = opening.commitment().unwrap();
        sealed.push((address, opening, commit, keys.seal(address, &payload).await.unwrap()));
    }
    let ring = |address, ciphertext: &[u8]| {
        let name = record_object(keys.database(), address).unwrap();
        unit::UnitHeader::parse(&name, ciphertext).unwrap().seal
    };
    let first_leaf = ring(sealed[0].0, &sealed[0].3);
    let second_leaf = ring(sealed[1].0, &sealed[1].3);
    assert_eq!(first_leaf.ring(), second_leaf.ring());
    assert_ne!(first_leaf.object, second_leaf.object);
    let (second, second_opening, second_commit, second_bytes) = &sealed[1];
    keys.puncture(*second, second_bytes).await.unwrap();
    assert!(keys.open(*second, &second_opening.header, second_commit, second_bytes).await.unwrap().is_none());
    let (first, first_opening, first_commit, first_bytes) = &sealed[0];
    let opened = keys.open(*first, &first_opening.header, first_commit, first_bytes).await.unwrap();
    assert_eq!(opened.as_ref().map(RecordPayload::plaintext), Some(b"first".as_slice()));
}

/// The birth root keeps the staged filter, so its key can go although no keeper gives the birth record any more.
#[tokio::test]
async fn the_staged_filter_alone_destroys_the_key_of_the_birth_record() {
    let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let keys = RecordKeys::new(keyrings, LineageId([2; 16]), uuid::Uuid::from_u128(2));
    let filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"private account").unwrap();
    let at = FrameAddress::birth(Lsn(3));
    let (_, staged) = keys.stage_fork_filter(at, &filter).await.unwrap();
    for _ in 0..2 {
        keys.puncture(at, &staged).await.unwrap();
        assert!(keys.open_staged_fork_filter(at, &staged).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn puncturing_the_birth_record_also_erases_the_staged_filter() {
    let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let database = uuid::Uuid::from_u128(2);
    let keys = RecordKeys::new(keyrings, LineageId([2; 16]), database);
    let filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"private account").unwrap();
    let (digest, staged) = keys.stage_fork_filter(FrameAddress::birth(Lsn(3)), &filter).await.unwrap();
    let (payload, ciphertext) = keys.seal_fork_birth(FrameAddress::birth(Lsn(3)), &filter, &staged, b"birth").await.unwrap();
    let cut = TimedCut { basis: Cut::new(1_u128.to_be_bytes(), 2), system_time: Timestamp(40) };
    let frame = fork_opening(&payload, database.into(), cut, &filter);
    let signed_digest = frame.header.birth().and_then(Birth::filter_digest).unwrap();
    assert_eq!(signed_digest, digest.into());
    assert!(keys.open_staged_fork_filter(FrameAddress::birth(Lsn(3)), &staged).await.unwrap().unwrap().verifies(signed_digest).unwrap());
    keys.puncture(FrameAddress::birth(Lsn(3)), &ciphertext).await.unwrap();
    assert!(keys.open_staged_fork_filter(FrameAddress::birth(Lsn(3)), &staged).await.unwrap().is_none());
    assert!(keys.open(FrameAddress::birth(Lsn(3)), &frame.header, &frame.commitment().unwrap(), &ciphertext).await.unwrap().is_none());
}

#[tokio::test]
async fn puncturing_a_record_unmakes_its_salt_and_a_successor_preserves_survivor_commitments() {
    let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let database = uuid::Uuid::from_u128(1);
    let keys = RecordKeys::new(keyrings.clone(), LINEAGE, database);
    let successor = RecordKeys::new(keyrings.clone(), LINEAGE, database);
    let mut batch = Vec::new();
    for (ordinal, bytes) in [b"first".as_slice(), b"erased", b"last"].into_iter().enumerate() {
        let address = FrameAddress::birth(Lsn(ordinal as u64 + 1));
        let payload = keys.payload(bytes).unwrap();
        let header = timed_opening(&payload, 10 + ordinal as i64, FrameCoordinates::default()).header;
        let leaf = payload.leaf();
        let commit = header.commitment(&leaf).unwrap();
        let stored = keys.seal(address, &payload).await.unwrap();
        let original_salt = salt(&keyrings, address, database, &stored).await;
        assert!(!stored.windows(32).any(|window| window == original_salt));
        batch.push((address, original_salt, stored, header, commit, leaf));
    }

    let signer = Signer::generate().unwrap();
    let log_ref = LogRef { cluster: ClusterId::new("cell").unwrap(), owner: GroupId::new(ScopeId::new("domain").unwrap(), OwnerGroup::new("pool").unwrap()), log: LogId(1) };
    let genesis = SegmentGenesis {
        writer_binding: logkeeper_contract::IdentitySignature::new(Vec::new(), logkeeper_contract::ED25519, Vec::new()).unwrap(),
        format: LOG_FORMAT, admission: 0, quiet_ms: 0, feed_key: FeedKey::for_log(log_ref.log), log_ref, writer: [1; 32], writer_node: NodeId(1),
        segment_key: signer.public_key(), base: Lsn(1), predecessor: Predecessor::Empty { opaque_root_digest: logkeeper_contract::root_digest(b"birth root") },
        members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: logkeeper_contract::Zone::new(format!("euw1-az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) }).collect(),
        nonce: 1,
        last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
    };
    let commits = batch.iter().map(|(_, _, _, _, commit, _)| *commit).collect::<Vec<_>>();
    let root = plain_root(Lsn(1), commits.iter().copied()).unwrap();
    let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(3), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(3));
    let signed = PlainBatch::new(seal, commits).unwrap();
    keys.puncture(batch[1].0, &batch[1].2).await.unwrap();
    for (index, (address, original_salt, bytes, header, commit, leaf)) in batch.into_iter().enumerate() {
        let payload = keys.open(address, &header, &commit, &bytes).await.unwrap();
        if index == 1 {
            assert!(payload.is_none());
        } else {
            let payload = payload.unwrap();
            let stored = successor.seal(address, &payload).await.unwrap();
            let moved = successor.open(address, &header, &commit, &stored).await.unwrap().unwrap();
            assert_eq!(salt(&keyrings, address, database, &stored).await, original_salt);
            assert_eq!(moved.leaf(), leaf);
            let at = Lsn(index as u64 + 1);
            let recomputed = header.commitment(&moved.leaf()).unwrap();
            assert_eq!(recomputed, commit);
            assert!(signed.seal().verifies_plain_commitment(&genesis.header(), at, &recomputed, &signed.path(at).unwrap()));
        }
    }
}

#[tokio::test]
async fn valid_ciphertext_that_opens_a_different_commitment_is_refused() {
    let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let database = uuid::Uuid::from_u128(1);
    let keys = RecordKeys::new(keyrings.clone(), LINEAGE, database);
    let address = FrameAddress::birth(Lsn(1));
    let payload = keys.payload(b"actual").unwrap();
    let header = timed_opening(&payload, 11, FrameCoordinates::default()).header;
    let bytes = keys.seal(address, &payload).await.unwrap();
    let actual_salt = salt(&keyrings, address, database, &bytes).await;
    let wrong = header.commitment(&record_leaf(&actual_salt, b"claimed")).unwrap();
    assert_eq!(keys.open(address, &header, &wrong, &bytes).await.err().unwrap().code.name, "rtdb.log/plain-commitment");
}

#[tokio::test]
async fn restored_and_fork_openings_use_domain_separated_sub_salts_and_never_reveal_record_salt() {
    use rtdb_frame_evidence::frame_facts::RestoreCommitment;

    let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let database = uuid::Uuid::from_u128(1);
    let keys = RecordKeys::new(keyrings.clone(), LINEAGE, database);
    let plain = b"kept=secret-tenant-name;tenant_row=do-not-leak";
    let fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(7),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(200),
        previous_marker: Some(rtdb_value::coord::Version(4)),
        restore_time_micros: Some(700),
    };
    let payload = keys.payload(plain).unwrap();
    let restored = payload.restored_opening(fields).unwrap();
    let frame_opening = FrameOpening {
        header: FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::default(),
            digest: payload.digest(),
            commitment: Some(rtdb_frame_evidence::frame_header::HeaderCommitment::Restore(restored.digest().unwrap())),
        }),
        record_leaf: payload.leaf(),
    };
    let commit = frame_opening.commitment().unwrap();
    let at = Lsn(7);
    let restore_commitment = RestoreCommitment {
        at,
        version: frame_opening.header.coordinates().unwrap().version(at).unwrap(),
        digest: frame_opening.header.restore_digest().unwrap().unwrap(),
    };
    let address = FrameAddress::birth(at);
    let sealed = keys.seal(address, &payload).await.unwrap();
    let original_salt = salt(&keyrings, address, database, &sealed).await;

    let salt_r = restored.salt;
    let salt_f = payload.fork_filter_salt();
    assert_ne!(salt_r, original_salt, "restore opening never reveals record salt");
    assert_ne!(salt_f, original_salt, "fork filter opening never reveals record salt");
    assert_ne!(salt_r, salt_f, "restore and fork filter sub-salts are domain separated");
    assert_eq!(salt_r, restore_open_salt(&original_salt));
    assert_eq!(salt_f, fork_filter_salt(&original_salt));

    let encoded = restored.encode().unwrap();
    assert!(!encoded.windows(32).any(|w| w == original_salt), "encoded opening never contains record salt");
    assert!(!encoded.windows(b"secret-tenant-name".len()).any(|w| w == b"secret-tenant-name"), "opening never reveals other fields");
    assert!(restored.verifies_commitment(&restore_commitment).unwrap());

    let opened = keys.open(address, &frame_opening.header, &commit, &sealed).await.unwrap().unwrap();
    assert_eq!(opened.restored_opening(fields).unwrap(), restored);
    assert_eq!(frame_opening.header.restore_digest().unwrap(), Some(opened.restore_digest(&fields).unwrap()));

    let tampered = RestoredControlFields { previous_marker: Some(rtdb_value::coord::Version(3)), ..fields };
    assert_ne!(frame_opening.header.restore_digest().unwrap(), Some(opened.restore_digest(&tampered).unwrap()));
    assert!(!RestoredRecordOpening { fields: tampered, salt: salt_r }.verifies_commitment(&restore_commitment).unwrap());
    assert!(!RestoredRecordOpening { fields, salt: original_salt }.verifies_commitment(&restore_commitment).unwrap());
    assert!(!RestoredRecordOpening { fields, salt: salt_f }.verifies_commitment(&restore_commitment).unwrap());

    // Fresh SystemRandom per payload: non-Restored payloads never take a salt from an opening.
    let other = keys.payload(b"non-restored-tx").unwrap();
    let other_address = FrameAddress::birth(Lsn(8));
    let other_sealed = keys.seal(other_address, &other).await.unwrap();
    let other_salt = salt(&keyrings, other_address, database, &other_sealed).await;
    assert_ne!(other_salt, original_salt);
    assert_ne!(other_salt, salt_r);
    assert_ne!(other_salt, salt_f);

    // Fork filter opening carries salt_f, never record_salt, and refuses v1 digest.
    let filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
    let fork_payload = keys.payload(b"fork-birth-record").unwrap();
    let cut = TimedCut { basis: Cut::new(1_u128.to_be_bytes(), 3), system_time: Timestamp(30) };
    let fork_frame = fork_opening(&fork_payload, DatabaseId(2_u128.to_be_bytes()), cut, &filter);
    let signed_digest = fork_frame.header.birth().and_then(Birth::filter_digest).unwrap();
    let filter_opening = ForkBirthProof::new(filter.clone(), fork_payload.fork_filter_salt());
    let fork_address = FrameAddress::birth(Lsn(9));
    let fork_sealed = keys.seal(fork_address, &fork_payload).await.unwrap();
    let fork_salt = salt(&keyrings, fork_address, database, &fork_sealed).await;
    assert_ne!(*filter_opening.salt(), fork_salt, "fork opening never reveals record salt");
    assert_eq!(*filter_opening.salt(), fork_filter_salt(&fork_salt));
    assert_ne!(*filter_opening.salt(), restore_open_salt(&fork_salt));
    assert!(filter_opening.verifies(signed_digest).unwrap());
    assert!(!ForkBirthProof::new(filter, fork_salt).verifies(signed_digest).unwrap());
}
