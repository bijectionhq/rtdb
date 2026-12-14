//! The erasable inner payload of a log frame.

use bytes::Bytes;
use rtdb_keys::keyrings::Keyring;
use rtdb_value::error::{Anomaly, Result};
use rtdb_history::lineage::{ForkFilterOpening, fork_filter_digest, fork_filter_salt};
use rtdb_history::fork_filter::ForkFilter;
use rtdb_history::frame_header::{FrameAddress, FrameHeader, RestoredControlFields, RestoredRecordOpening, hiding_digest, record_leaf, restore_digest, restore_open_salt};
use rtdb_keys::names::UnitSeal;
use rtdb_seal::layout::{Chunk, ChunkOf, PageLayout};
use rtdb_blob::{error::Error, key::ObjectKey};
use zeroize::Zeroizing;

use rtdb_crypto::symmetric::fill_random;
use crate::unit::{self, SealingKeyring};

pub struct RecordPayload(Zeroizing<Vec<u8>>);

impl RecordPayload {
    pub fn new(plaintext: &[u8]) -> Result<Self> {
        let mut salt = Zeroizing::new([0; 32]);
        fill_random(&mut *salt)
            .map_err(|_| Anomaly::from_code(rtdb_keys::errors::RANDOMNESS, "System randomness unavailable"))?;
        Ok(Self::with_salt(&salt, plaintext))
    }

    fn with_salt(salt: &[u8; 32], plaintext: &[u8]) -> Self {
        let mut bytes = Zeroizing::new(Vec::with_capacity(salt.len() + plaintext.len()));
        bytes.extend_from_slice(salt);
        bytes.extend_from_slice(plaintext);
        Self(bytes)
    }

    pub fn plaintext(&self) -> &[u8] {
        &self.0[32..]
    }

    pub fn restore_open_salt(&self) -> [u8; 32] {
        restore_open_salt(self.salt())
    }

    pub fn restore_digest(&self, fields: &RestoredControlFields) -> Result<[u8; 32]> {
        restore_digest(&self.restore_open_salt(), fields)
    }

    pub fn restored_opening(&self, fields: RestoredControlFields) -> Result<RestoredRecordOpening> {
        if !fields.valid() {
            return Err(invalid_payload());
        }
        let salt = self.restore_open_salt();
        debug_assert_ne!(salt, *self.salt());
        Ok(RestoredRecordOpening { fields, salt })
    }

    pub fn fork_filter_salt(&self) -> [u8; 32] {
        fork_filter_salt(self.salt())
    }

    pub fn fork_filter_digest(&self, filter: &ForkFilter) -> Result<[u8; 32]> {
        fork_filter_digest(&fork_filter_salt(self.salt()), filter)
    }

    pub fn leaf(&self) -> [u8; 32] {
        record_leaf(self.salt(), self.plaintext())
    }

    fn salt(&self) -> &[u8; 32] {
        self.0[..32].try_into().expect("record payload contains its salt")
    }

    pub fn digest(&self) -> [u8; 32] {
        hiding_digest(self.salt(), self.plaintext())
    }

    fn seal(&self, keyring: &impl SealingKeyring, seal: UnitSeal, name: &ObjectKey) -> Result<Bytes> {
        let length = u32::try_from(self.0.len()).map_err(|_| invalid_payload())?;
        let layout = PageLayout::new(vec![vec![Chunk { length, of: ChunkOf::Page }]])?;
        unit::seal(keyring, seal, name, &layout, self.0.as_ref())?.map_err(|_| expired_lease())
    }

    fn open(
        keyring: &Keyring, name: &ObjectKey, bytes: &[u8], header: &FrameHeader, commit: &[u8; 32],
    ) -> Result<Option<Self>> {
        let bytes = match unit::open(keyring, name, bytes) {
            Ok(bytes) => bytes,
            Err(Error::KeyPunctured { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if bytes.len() < 32 { return Err(invalid_payload()); }
        let payload = Self(Zeroizing::new(bytes.to_vec()));
        if header.digest() != payload.digest() || header.commitment(&payload.leaf())? != *commit {
            return Err(Anomaly::from_code(crate::errors::PLAIN_COMMITMENT, "The decrypted record differs from its signed plaintext commitment"));
        }
        Ok(Some(payload))
    }
}

fn expired_lease() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_KEY_LEASE, "The log record key lease expired")
}

fn invalid_payload() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_PAYLOAD, "Invalid erasable log record payload")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use logkeeper_contract::{
        BatchSeal, CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Lsn, Member, NodeId,
        PlainBatch, PoolId, Predecessor, SegmentGenesis, Signer, chain_base, plain_root,
    };
    use rtdb_keys::names::LineageId;
    use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
    use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameOpening};
    use rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth};
    use rtdb_value::{coord::{Cut, DatabaseId, TimedCut}, timestamp::Timestamp};

    struct LiveKeyring<'a>(&'a Keyring);
    impl SealingKeyring for LiveKeyring<'_> {
        fn current(&self) -> Option<&Keyring> { Some(self.0) }
    }

    fn timed_opening(payload: &RecordPayload, time: i64, coordinates: FrameCoordinates) -> FrameOpening {
        FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
                time: ContinuingTime::Committed(Timestamp(time)), coordinates, digest: payload.digest(), commitment: None,
            }),
            record_leaf: payload.leaf(),
        }
    }

    fn fork_opening(payload: &RecordPayload, child: DatabaseId, cut: TimedCut, filter: &ForkFilter) -> FrameOpening {
        let point = ForkPoint { cut, filter: Some(payload.fork_filter_digest(filter).unwrap().into()) };
        let birth = Birth::Forked(ForkedBirth::new(child, ForkOrigin::Branch { from: point }).unwrap());
        FrameOpening {
            header: FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth, coordinates: FrameCoordinates::default(), digest: payload.digest() },
            record_leaf: payload.leaf(),
        }
    }

    fn coordinate(ordinal: u16) -> (UnitSeal, ObjectKey) {
        (UnitSeal { lineage: LineageId([2; 16]), keyring: [3; 16], object: ordinal },
            ObjectKey::new(format!("test-record/{ordinal}")).unwrap())
    }

    #[tokio::test]
    async fn record_keys_return_only_plaintext_and_punctured_ciphertext_stops_opening() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).await.unwrap();
        let keys = RecordKeys::new(keyrings, LineageId([2; 16]), uuid::Uuid::from_u128(1));
        let position = FrameAddress { stream: 0, version: rtdb_value::coord::Version(1), ordinal: 0 };
        let plain = b"record".as_slice();
        let payload = RecordPayload::new(plain).unwrap();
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

    #[test]
    fn a_payload_sealed_at_one_address_refuses_to_open_at_another_version_stream_ordinal_or_database() {
        use rtdb_value::coord::Version;
        let keys = Keyring::new().unwrap();
        let database = uuid::Uuid::from_u128(1);
        let sealed_at = FrameAddress { stream: 0, version: Version(7), ordinal: 0 };
        let payload = RecordPayload::new(b"record").unwrap();
        let header = timed_opening(&payload, 11, FrameCoordinates::default()).header;
        let commit = header.commitment(&payload.leaf()).unwrap();
        let (seal, _) = coordinate(0);
        let name = record_object(database, sealed_at).unwrap();
        let bytes = payload.seal(&LiveKeyring(&keys), seal, &name).unwrap();
        assert!(RecordPayload::open(&keys, &name, &bytes, &header, &commit).unwrap().is_some());
        for (other_database, altered) in [
            (database, FrameAddress { version: Version(8), ..sealed_at }),
            (database, FrameAddress { stream: 1, ..sealed_at }),
            (database, FrameAddress { ordinal: 1, ..sealed_at }),
            (uuid::Uuid::from_u128(2), sealed_at),
        ] {
            let other = record_object(other_database, altered).unwrap();
            assert!(RecordPayload::open(&keys, &other, &bytes, &header, &commit).is_err(), "{altered:?}");
        }
    }

    #[tokio::test]
    async fn puncturing_a_frame_by_its_address_spares_another_frame_at_the_same_version() {
        use rtdb_value::coord::Version;
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).await.unwrap();
        let keys = RecordKeys::new(keyrings, LineageId([2; 16]), uuid::Uuid::from_u128(1));
        let first = FrameAddress { stream: 0, version: Version(5), ordinal: 0 };
        let second = FrameAddress { ordinal: 1, ..first };
        let mut sealed = Vec::new();
        for (address, plain) in [(first, b"first".as_slice()), (second, b"second")] {
            let payload = RecordPayload::new(plain).unwrap();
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

    #[tokio::test]
    async fn puncturing_the_birth_record_also_erases_the_staged_filter() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).await.unwrap();
        let database = uuid::Uuid::from_u128(2);
        let keys = RecordKeys::new(keyrings, LineageId([2; 16]), database);
        let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"private account").unwrap();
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

    #[test]
    fn puncturing_a_record_unmakes_its_salt_and_a_successor_preserves_survivor_commitments() {
        let mut keys = Keyring::new().unwrap();
        let successor = Keyring::new().unwrap();
        let mut batch = Vec::new();
        for (ordinal, bytes) in [b"first".as_slice(), b"erased", b"last"].into_iter().enumerate() {
            let payload = RecordPayload::new(bytes).unwrap();
            let header = timed_opening(&payload, 10 + ordinal as i64, FrameCoordinates::default()).header;
            let leaf = payload.leaf();
            let commit = header.commitment(&leaf).unwrap();
            let (seal, name) = coordinate(ordinal as u16);
            let stored = payload.seal(&LiveKeyring(&keys), seal, &name).unwrap();
            assert!(!stored.windows(32).any(|window| window == payload.salt()));
            batch.push((seal, name, stored, header, commit, leaf));
        }

        let signer = Signer::generate().unwrap();
        let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_contract::PoolId::new(logkeeper_contract::DomainId::new("domain").unwrap(), logkeeper_contract::PoolName::new("pool").unwrap()), db: DbId(1) };
        let genesis = SegmentGenesis {
            format: LOG_FORMAT, feed_key: FeedKey::for_database(db.db), db, writer: [1; 32], writer_node: NodeId(1),
            segment_key: signer.public_key(), base: Lsn(1), predecessor: Predecessor::Empty,
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: logkeeper_contract::Zone::new(format!("euw1-az{id}")).unwrap() }).collect(),
            masking_base: Lsn(0), nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor: 0,
        };
        let commits = batch.iter().map(|(_, _, _, _, commit, _)| *commit).collect::<Vec<_>>();
        let root = plain_root(Lsn(1), commits.iter().copied()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(3), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(3));
        let signed = PlainBatch { seal, commits };
        keys.puncture_page(rtdb_keys::keyrings::Leaf { object: 1, page: 0 }).unwrap();
        for (seal, name, bytes, header, commit, leaf) in batch {
            let payload = RecordPayload::open(&keys, &name, &bytes, &header, &commit).unwrap();
            if seal.object == 1 {
                assert!(payload.is_none());
            } else {
                let payload = payload.unwrap();
                let stored = payload.seal(&LiveKeyring(&successor), UnitSeal { keyring: [4; 16], ..seal }, &name).unwrap();
                let moved = RecordPayload::open(&successor, &name, &stored, &header, &commit).unwrap().unwrap();
                assert_eq!(moved.salt(), payload.salt());
                assert_eq!(moved.leaf(), leaf);
                let at = Lsn(u64::from(seal.object) + 1);
                let recomputed = header.commitment(&moved.leaf()).unwrap();
                assert_eq!(recomputed, commit);
                assert!(signed.seal.verifies_plain_commitment(&genesis.header(), at, &recomputed, &signed.path(at).unwrap()));
            }
        }
    }

    #[test]
    fn valid_ciphertext_that_opens_a_different_commitment_is_refused() {
        let keys = Keyring::new().unwrap();
        let payload = RecordPayload::new(b"actual").unwrap();
        let header = timed_opening(&payload, 11, FrameCoordinates::default()).header;
        let (seal, name) = coordinate(0);
        let bytes = payload.seal(&LiveKeyring(&keys), seal, &name).unwrap();
        let wrong = header.commitment(&record_leaf(payload.salt(), b"claimed")).unwrap();
        assert_eq!(RecordPayload::open(&keys, &name, &bytes, &header, &wrong).err().unwrap().code.name, "rtdb.log/plain-commitment");
    }

    #[test]
    fn restored_and_fork_openings_use_domain_separated_sub_salts_and_never_reveal_record_salt() {
        use rtdb_history::frame_facts::RestoreCommitment;

        let keys = Keyring::new().unwrap();
        let plain = b"kept=secret-tenant-name;tenant_row=do-not-leak";
        let fields = RestoredControlFields {
            marker_position: rtdb_log::sealed_frame::Lsn(7),
            marker_version: rtdb_value::coord::Version(7),
            cap_position: rtdb_value::coord::Version(2),
            cap_time_micros: Some(200),
            previous_marker: Some(rtdb_value::coord::Version(4)),
            restore_time_micros: Some(700),
        };
        let payload = RecordPayload::new(plain).unwrap();
        let restored = payload.restored_opening(fields).unwrap();
        let frame_opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
                time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(),
                digest: payload.digest(),
                commitment: Some(rtdb_history::frame_header::HeaderCommitment::Restore(restored.digest().unwrap())),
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
        let (seal, name) = coordinate(0);
        let sealed = payload.seal(&LiveKeyring(&keys), seal, &name).unwrap();

        let salt_r = restored.salt;
        let salt_f = payload.fork_filter_salt();
        assert_ne!(salt_r, *payload.salt(), "restore opening never reveals record salt");
        assert_ne!(salt_f, *payload.salt(), "fork filter opening never reveals record salt");
        assert_ne!(salt_r, salt_f, "restore and fork filter sub-salts are domain separated");
        assert_eq!(salt_r, restore_open_salt(payload.salt()));
        assert_eq!(salt_f, fork_filter_salt(payload.salt()));

        let encoded = restored.encode().unwrap();
        assert!(!encoded.windows(32).any(|w| w == payload.salt()), "encoded opening never contains record salt");
        assert!(!encoded.windows(b"secret-tenant-name".len()).any(|w| w == b"secret-tenant-name"), "opening never reveals other fields");
        assert!(restored.verifies_commitment(&restore_commitment).unwrap());

        let opened = RecordPayload::open(&keys, &name, &sealed, &frame_opening.header, &commit).unwrap().unwrap();
        assert_eq!(opened.restored_opening(fields).unwrap(), restored);
        assert_eq!(frame_opening.header.restore_digest().unwrap(), Some(opened.restore_digest(&fields).unwrap()));

        let tampered = RestoredControlFields { previous_marker: Some(rtdb_value::coord::Version(3)), ..fields };
        assert_ne!(frame_opening.header.restore_digest().unwrap(), Some(opened.restore_digest(&tampered).unwrap()));
        assert!(!RestoredRecordOpening { fields: tampered, salt: salt_r }.verifies_commitment(&restore_commitment).unwrap());
        assert!(!RestoredRecordOpening { fields, salt: *payload.salt() }.verifies_commitment(&restore_commitment).unwrap());
        assert!(!RestoredRecordOpening { fields, salt: salt_f }.verifies_commitment(&restore_commitment).unwrap());

        // Fresh SystemRandom per payload: non-Restored payloads never take a salt from an opening.
        let other = RecordPayload::new(b"non-restored-tx").unwrap();
        assert_ne!(other.salt(), payload.salt());
        assert_ne!(*other.salt(), salt_r);
        assert_ne!(*other.salt(), salt_f);

        // Fork filter opening carries salt_f, never record_salt, and refuses v1 digest.
        let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
        let fork_payload = RecordPayload::new(b"fork-birth-record").unwrap();
        let cut = TimedCut { basis: Cut::new(1_u128.to_be_bytes(), 3), system_time: Timestamp(30) };
        let fork_frame = fork_opening(&fork_payload, DatabaseId(2_u128.to_be_bytes()), cut, &filter);
        let signed_digest = fork_frame.header.birth().and_then(Birth::filter_digest).unwrap();
        let filter_opening = ForkFilterOpening { filter: filter.clone(), salt: fork_payload.fork_filter_salt() };
        assert_ne!(filter_opening.salt, *fork_payload.salt(), "fork opening never reveals record salt");
        assert_eq!(filter_opening.salt, fork_filter_salt(fork_payload.salt()));
        assert_ne!(filter_opening.salt, restore_open_salt(fork_payload.salt()));
        assert!(filter_opening.verifies(signed_digest).unwrap());
        assert!(!ForkFilterOpening { filter, salt: *fork_payload.salt() }.verifies(signed_digest).unwrap());
    }
}

/// The keyring unit a log frame's payload is sealed as: its database, stream, version and ordinal, never its log position
/// (SHARD-v1 §3 step 4, §11 F3). The name is the unit's associated data, so a payload opens only at the coordinates it
/// was sealed at, and its puncture erases that frame alone.
pub fn record_object(database: uuid::Uuid, address: FrameAddress) -> Result<ObjectKey> {
    let FrameAddress { stream, version, ordinal } = address;
    Ok(ObjectKey::new(format!("log-records/{}/{stream:08x}/{:016x}/{ordinal:08x}", database.simple(), version.0))?)
}

struct StagedForkFilter {
    salt: [u8; 32],
    filter: ForkFilter,
}

// Keep each long-lived record writer's ordinal index bounded.
const RECORDS_PER_KEYRING: u16 = 4096;

struct RecordPublication {
    keys: std::sync::Arc<crate::keyrings::PublicationKeys>,
    assignments: u16,
}

#[derive(Clone)]
pub struct RecordKeys {
    keys: std::sync::Arc<crate::keyrings::UnitKeyrings>,
    lineage: rtdb_keys::names::LineageId,
    publication: std::sync::Arc<parking_lot::Mutex<RecordPublication>>,
    database: uuid::Uuid,
}

impl RecordKeys {
    pub fn new(keys: std::sync::Arc<crate::keyrings::UnitKeyrings>, lineage: rtdb_keys::names::LineageId, database: uuid::Uuid) -> Self {
        let publication = RecordPublication {
            keys: std::sync::Arc::new(crate::keyrings::PublicationKeys::new(keys.clone(), lineage)),
            assignments: 0,
        };
        Self { keys, lineage, publication: std::sync::Arc::new(parking_lot::Mutex::new(publication)), database }
    }

    pub fn database(&self) -> uuid::Uuid { self.database }

    pub async fn seal(&self, address: FrameAddress, payload: &RecordPayload) -> Result<Bytes> {
        let name = record_object(self.database, address)?;
        let publication = {
            let mut active = self.publication.lock();
            if active.assignments == RECORDS_PER_KEYRING {
                active.keys = std::sync::Arc::new(crate::keyrings::PublicationKeys::new(self.keys.clone(), self.lineage));
                active.assignments = 0;
            }
            active.assignments += 1;
            active.keys.clone()
        };
        let assigned = publication.assign(&name).await?;
        payload.seal(&assigned, assigned.seal, &name)
    }

    pub async fn stage_fork_filter(&self, address: FrameAddress, filter: &ForkFilter) -> Result<([u8; 32], Bytes)> {
        let payload = RecordPayload::new(&filter.split_bytes()?)?;
        Ok((payload.fork_filter_digest(filter)?, self.seal(address, &payload).await?))
    }

    pub async fn open_staged_fork_filter(&self, address: FrameAddress, sealed: &[u8]) -> Result<Option<ForkFilterOpening>> {
        let name = record_object(self.database, address)?;
        let seal = self.unit_seal(&name, sealed)?;
        let keys = self.keys.fresh(&name, seal).await?;
        Self::open_staged(&keys, &name, sealed)
    }

    /// The staged selection and committed birth share a leaf so record puncture erases both ciphertexts.
    pub async fn seal_fork_birth(
        &self, address: FrameAddress, filter: &ForkFilter, staged: &[u8], plain: &[u8],
    ) -> Result<(RecordPayload, Bytes)> {
        let name = record_object(self.database, address)?;
        let seal = self.unit_seal(&name, staged)?;
        let assigned = self.keys.fresh_assignment(&name, seal).await?;
        let keys = assigned.current().ok_or_else(expired_lease)?;
        let opening = Self::open_staged_raw(keys, &name, staged)?.ok_or_else(invalid_payload)?;
        if &opening.filter != filter { return Err(invalid_payload()); }
        let payload = RecordPayload::with_salt(&opening.salt, plain);
        let sealed = payload.seal(&assigned, seal, &name)?;
        Ok((payload, sealed))
    }

    fn open_staged_raw(keys: &Keyring, name: &ObjectKey, sealed: &[u8]) -> Result<Option<StagedForkFilter>> {
        let plain = match unit::open(keys, name, sealed) {
            Ok(plain) => plain,
            Err(Error::KeyPunctured { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let (salt, filter) = plain.split_first_chunk::<32>().ok_or_else(invalid_payload)?;
        Ok(Some(StagedForkFilter { salt: *salt, filter: ForkFilter::from_split_bytes(filter)? }))
    }

    fn open_staged(keys: &Keyring, name: &ObjectKey, sealed: &[u8]) -> Result<Option<ForkFilterOpening>> {
        let Some(staged) = Self::open_staged_raw(keys, name, sealed)? else { return Ok(None); };
        Ok(Some(ForkFilterOpening { salt: fork_filter_salt(&staged.salt), filter: staged.filter }))
    }

    /// Opens an unpunctured payload after the caller has checked the commitment against the signed batch.
    pub async fn open(&self, address: FrameAddress, header: &FrameHeader, commit: &[u8; 32], bytes: &[u8]) -> Result<Option<RecordPayload>> {
        let name = record_object(self.database, address)?;
        let seal = self.unit_seal(&name, bytes)?;
        let keys = match self.keys.fresh(&name, seal).await {
            Ok(keys) => keys,
            Err(Error::KeyPunctured { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        RecordPayload::open(&keys, &name, bytes, header, commit)
    }

    pub async fn puncture(&self, address: FrameAddress, bytes: &[u8]) -> Result<()> {
        let name = record_object(self.database, address)?;
        let seal = self.unit_seal(&name, bytes)?;
        Ok(self.keys.puncture_object(&name, seal).await?)
    }

    fn unit_seal(&self, name: &ObjectKey, bytes: &[u8]) -> Result<UnitSeal> {
        let header = unit::UnitHeader::parse(name, bytes)?;
        if header.seal.lineage != self.lineage || header.page_count() != 1 { return Err(invalid_payload()); }
        Ok(header.seal)
    }
}
