use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{CellId, Head, KeyDigest, Lsn, NodeId as LogNode, Next, Record, Refusal, RootBasis, WriteError};
use logkeeper_net::Discovery;
use logkeeper_proto::{Bucket as _, Objects as _};
use logkeeper_proto::{HintState, KeeperHint, index_hint};
use rtdb_store::register::{Pool, RegisterStore};
use rtdb_log::CellLimits;

async fn wake_as(
    log: &rtdb_log::DatabaseLog,
    expected: logkeeper_contract::HeadVersion,
) -> (logkeeper_contract::Versioned<Head>, Box<dyn logkeeper_contract::Writer>) {
    match log.heads.seal(&log.db, expected, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap() {
        logkeeper_contract::Sealed::Hot { head, writer } => (head, writer),
        logkeeper_contract::Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
    }
}

use super::*;
use logkeeper_contract::PoolId;

mod owner_feed;

const LIMITS: CellLimits = CellLimits::from_quiet_ms(1000, 1 << 30, 1 << 20);

#[cfg(feature = "shard")]
#[tokio::test(start_paused = true)]
async fn takeover_after_prepare_before_place_recovers_the_last_data_batch_time() {
    takeover_frame_time(false).await;
}

#[cfg(feature = "shard")]
#[tokio::test(start_paused = true)]
async fn owner_takeover_recovers_committed_pending_and_terminal_batch_time() {
    takeover_frame_time(true).await;
}

#[cfg(feature = "shard")]
async fn takeover_frame_time(owner_only: bool) {
    use logkeeper_contract::{Birth, DbId, DbRef, HeadReads, Heads, NoRoots, Sealed};
    use rtdb_format::log_record::{shard::{LastGrant, ShardId, ShardRecord}};
    use rtdb_history::frame_facts::{AlignedFacts, FrameFacts};
    use rtdb_history::frame_header::{ControlCommitment, ControlKind, FrameCoordinates, FrameHeader, FrameOpening, FrameStream};
    use rtdb_log::keeper::{LogTier, Placement};
    use rtdb_log::segment_log::commitment::StoredFrame;
    use rtdb_shard_proof::{PlacedCommitment, PlacedFrameFacts, PlacedFrameHeader, PlacedTime};
    use rtdb_value::timestamp::Timestamp;

    let cell = CellId::new("cell").unwrap();
    let pool = logkeeper_testkit::test_pool("pool");
    let keepers = logkeeper_testkit::MemoryKeepers::new(3, 3, LIMITS.quiet_ms()).in_cell(cell.clone()).unwrap();
    let registers = Arc::new(logkeeper::MemoryRegisters::new());
    let keys = Arc::new(logkeeper_testkit::MemorySegmentKeys::new());
    let open = |node: u8, facts: &'static dyn FrameFacts| LogTier::new(
        keepers.port([node; 32], LogNode(node.into()), cell.clone(), pool.clone()),
        registers.clone(), Placement::Static(keepers.members()), cell.clone(), pool.clone(),
        LIMITS.quiet_ms(), logkeeper::LogConfig::new(Duration::from_millis(LIMITS.quiet_ms())),
        keepers.identities(), keys.clone(), Arc::new(NoRoots),
    ).unwrap().with_root_time(|_| Ok(None)).with_frame_facts(facts);
    let original = open(1, &PlacedFrameFacts);
    let log = original.log().unwrap();
    let aligned = open(2, &AlignedFacts);
    let successor = open(3, &PlacedFrameFacts);
    let next = || Next::Hot { checkpoint: None, last_allowed: None };

    let cases: &[(u128, bool)] = if owner_only { &[(53, true), (54, true), (55, true)] } else { &[(51, false), (52, true)] };
    for &(id, install) in cases {
        let db = DbRef { cell: cell.clone(), pool: pool.clone(), db: DbId(id) };
        let born = log.birth(&db, Birth::empty(db.db, Bytes::new())).await.unwrap();
        let Sealed::Hot { head, writer } = log.seal(&db, born.version, next()).await.unwrap()
            else { panic!("expected the original Home seat") };
        let receiver = uuid::Uuid::from_u128(53);
        let prepare = rtdb_tx::log_entry::encode_continuing_with(
            &rtdb_format::log_record::ContinuingRecord::Shard(ShardRecord::Prepare { shard: ShardId(1), database: receiver, capacity: 2 }),
            &rtdb_history::Entry::default(), &rtdb_shard_proof::PlacedRecordFacts,
        ).unwrap();
        let fold = [5; 32];
        let control_time = 47;
        let mark = rtdb_tx::log_entry::encode_continuing_with(&rtdb_format::log_record::ContinuingRecord::Shard(ShardRecord::Mark {
            w: 2, lease_v: 2, lease_t: control_time, lease_r: 0, last_grant: LastGrant::Full(Vec::new()),
            issued: Vec::new(), home_epoch: head.version.0, fold, time_floor: Some(control_time), tenure_from: None,
        }), &rtdb_history::Entry::default(), &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        let record = |digest, coordinates, time, placed, commitment, body: &[u8]| {
            let header = FrameHeader::decode(&PlacedFrameHeader {
                segment: writer.segment().id, digest: [digest; 32], coordinates, time, commitment, placed,
            }.encode().unwrap()).unwrap();
            let opening = FrameOpening { header, record_leaf: [7; 32] };
            let commit = opening.commitment().unwrap();
            let stored = StoredFrame { opening, ciphertext: body }.encode().unwrap();
            Record::plain(stored, commit)
        };
        let records = vec![
            record(1, FrameCoordinates::default(), PlacedTime::Committed(Timestamp(29)), false, None, b"data batch"),
            record(2, FrameCoordinates::default(), PlacedTime::Untimed, false, None, &prepare),
            record(3, FrameCoordinates { stream: FrameStream::Control, offset: -1, ordinal: 1 },
                PlacedTime::Committed(Timestamp(control_time)), true,
                Some(PlacedCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold })), &mark),
        ];
        let (records, time, digest) = if owner_only {
            let coordinates = FrameCoordinates {
                stream: FrameStream::Shard { shard: std::num::NonZeroU32::MIN, epoch: 1, home_epoch: 2 },
                ..FrameCoordinates::default()
            };
            let mut records = vec![record(1, coordinates, PlacedTime::Committed(Timestamp(29)), true, None, b"owner data")];
            if id >= 54 {
                records.push(record(2, coordinates, PlacedTime::Pending(Timestamp(31)), true, None, b"owner pending"));
            }
            if id == 55 {
                records.push(record(3, coordinates, PlacedTime::Terminal(rtdb_value::coord::Version(2)), true, None, b"owner terminal"));
            }
            let digest = [records.len() as u8; 32];
            (records, if id == 54 || id == 55 { 31 } else { 29 }, digest)
        } else {
            (records, 29, [3; 32])
        };
        let through = Lsn(records.len() as u64);
        writer.send(Lsn(1), records).unwrap().await.unwrap();
        drop(writer);
        keepers.drop_beacons(3);

        if install {
            let Sealed::Hot { head, .. } = successor.log().unwrap().seal(&db, head.version, next()).await.unwrap()
                else { panic!("expected a new Home seat") };
            let observed = successor.scoped_heads().read(&db, None).await.unwrap();
            assert_eq!(observed.head.version, head.version);
            assert_eq!(observed.head.value.recorded(), through);
            // A Pending prefix remains untimed until its Terminal commits.
            assert_eq!(observed.cut.time_micros, Some(if id == 54 { 29 } else { time }));
            assert_eq!(observed.cut.frame_digest, Some(digest));
        } else {
            let log = aligned.log().unwrap();
            assert!(log.seal(&db, head.version, next()).await.is_err());
            assert_eq!(log.head(&db).await.unwrap().unwrap().version, head.version);
        }
    }
}

#[tokio::test]
async fn segment_key_listing_authenticates_the_wrapping_pool_across_moves() {
    use keyhome::{Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_proto::{Condition, Objects as _};
    use logkeeper_contract::{DbId, DbRef, HeadVersion, SegmentId, SegmentKeyError};

    let primary = Arc::new(MemoryKeyBucket::new("primary"));
    let secondary = Arc::new(MemoryKeyBucket::new("secondary"));
    let home = Arc::new(KeyHome::open("domain", primary.clone(), secondary.clone()).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32])));
    let keys = keyhome::SegmentKeys::new(home.clone(), kms.clone());
    let source = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("source"), db: DbId(1) };
    let target = DbRef { pool: logkeeper_testkit::test_pool("target"), ..source.clone() };
    let foreign = DbRef {
        pool: logkeeper_testkit::pool_in(logkeeper_contract::DomainId::new("other-domain").unwrap(), "source"),
        ..source.clone()
    };
    let first = SegmentId(1);
    let next = SegmentId(2);
    let source_key = Key32::new([2; 32]);
    keys.create(&source, first, HeadVersion(1), &source_key).await.unwrap();
    keys.create(&target, next, HeadVersion(3), &Key32::new([3; 32])).await.unwrap();
    let mut listed = keys.list(source.db).await.unwrap();
    listed.sort_by_key(|key| key.segment.0);
    assert_eq!(listed.into_iter().map(|key| (key.segment, key.pool, key.expected)).collect::<Vec<_>>(),
        vec![(first, source.pool.clone(), HeadVersion(1)), (next, target.pool.clone(), HeadVersion(3))]);
    assert_eq!(keys.get(&source, first).await.unwrap().key.as_bytes(), source_key.as_bytes());
    assert!(matches!(keys.get(&target, first).await, Err(SegmentKeyError::Corrupt(_))));
    assert!(matches!(keys.get(&foreign, first).await, Err(SegmentKeyError::Invalid(_))));

    let path = format!("keys/domain/db/{:032x}/seg/{:032x}", source.db.0, first.0);
    let (wrapped, _) = primary.get(&path).await.unwrap().unwrap();
    let mut legacy = wrapped.to_vec();
    assert_eq!(&legacy[..4], b"RKH1");
    assert_eq!(legacy[12], 3);
    legacy[12] = 2;
    for bucket in [primary, secondary] {
        let (_, tag) = bucket.get(&path).await.unwrap().unwrap();
        bucket.put_if(&path, Bytes::copy_from_slice(&legacy), Condition::Matches(tag)).await.unwrap();
    }
    let reopened = keyhome::SegmentKeys::new(home, kms);
    assert!(matches!(reopened.segment_key(source.pool.name.as_str(), source.db.0, first.0).await,
        Err(keyhome::Error::Unsupported(_))));
}

struct RecoveryKeyBucket {
    inner: keyhome::MemoryKeyBucket,
    refusing: std::sync::atomic::AtomicBool,
}

impl logkeeper_proto::Objects for RecoveryKeyBucket {
    fn get<'a>(&'a self, path: &'a str) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<(Bytes, logkeeper_proto::Tag)>, logkeeper_proto::RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: Bytes, condition: logkeeper_proto::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_proto::Tag, logkeeper_proto::RegisterError>> {
        if self.refusing.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async { Err(logkeeper_proto::RegisterError::Busy) });
        }
        self.inner.put_if(path, bytes, condition)
    }
}

impl logkeeper_proto::Bucket for RecoveryKeyBucket {
    fn name(&self) -> &str { self.inner.name() }

    fn versioning(&self) -> logkeeper_contract::BoxFuture<'_, std::result::Result<logkeeper_proto::Versioning, logkeeper_proto::RegisterError>> {
        self.inner.versioning()
    }

    fn list<'a>(&'a self, path: &'a str) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Vec<String>, logkeeper_proto::RegisterError>> {
        self.inner.list(path)
    }

    fn delete<'a>(&'a self, path: &'a str) -> logkeeper_contract::BoxFuture<'a, std::result::Result<(), logkeeper_proto::RegisterError>> {
        self.inner.delete(path)
    }
}

#[tokio::test]
async fn segment_key_reconciliation_waits_for_the_recovery_tombstone() {
    use keyhome::{Change, Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_contract::{DbId, HeadVersion, SegmentId};
    use std::sync::atomic::Ordering::SeqCst;

    let serving = Arc::new(MemoryKeyBucket::new("serving"));
    let recovery = Arc::new(RecoveryKeyBucket {
        inner: MemoryKeyBucket::new("recovery"), refusing: std::sync::atomic::AtomicBool::new(false),
    });
    let home = Arc::new(KeyHome::open(logkeeper_testkit::TEST_DOMAIN, serving, recovery.clone()).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32])));
    let keys = keyhome::SegmentKeys::new(home.clone(), kms);
    let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("old"), db: DbId(1) };
    let segment = SegmentId(2);
    keys.create(&db, segment, HeadVersion(1), &Key32::new([2; 32])).await.unwrap();
    let path = format!("db/{:032x}/seg/{:032x}", db.db.0, segment.0);
    let stored = format!("keys/{}/{path}", logkeeper_testkit::TEST_DOMAIN);
    let live = recovery.get(&stored).await.unwrap().unwrap().0;

    recovery.refusing.store(true, SeqCst);
    assert!(matches!(home.commit(&path, Change::Retire).await, Err(keyhome::Error::Unsettled(_))));
    assert!(matches!(home.read(&path).await, Err(keyhome::Error::Punctured)));
    let port = SegmentKeyHome(home.clone());
    assert_eq!(port.reconcile(db.db, segment).await, KeyTombstone::Pending);
    assert_eq!(recovery.get(&stored).await.unwrap().unwrap().0, live);

    recovery.refusing.store(false, SeqCst);
    assert_eq!(port.reconcile(db.db, segment).await, KeyTombstone::Retired);
    assert_ne!(recovery.get(&stored).await.unwrap().unwrap().0, live);
}

#[tokio::test]
async fn segment_key_reconciliation_requires_the_exact_tombstone_even_when_the_kek_is_punctured() {
    use keyhome::{Change, Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_contract::{DbId, HeadVersion, SegmentId, SegmentKeyError};

    let serving = Arc::new(MemoryKeyBucket::new("serving"));
    let recovery = Arc::new(MemoryKeyBucket::new("recovery"));
    let home = Arc::new(KeyHome::open(logkeeper_testkit::TEST_DOMAIN, serving, recovery).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32])));
    let keys = keyhome::SegmentKeys::new(home.clone(), kms.clone());
    let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("old"), db: DbId(1) };
    let segment = SegmentId(2);
    keys.create(&db, segment, HeadVersion(1), &Key32::new([2; 32])).await.unwrap();
    home.commit("kek/old", Change::Retire).await.unwrap();
    let reopened = keyhome::SegmentKeys::new(home.clone(), kms);
    assert!(matches!(reopened.get(&db, segment).await, Err(SegmentKeyError::Punctured)));

    let port = SegmentKeyHome(home.clone());
    assert_eq!(port.reconcile(db.db, segment).await, KeyTombstone::Pending);
    assert_eq!(port.reconcile(db.db, SegmentId(3)).await, KeyTombstone::Pending);
    assert!(home.read(&format!("db/{:032x}/seg/{:032x}", db.db.0, segment.0)).await.unwrap().is_some());
}

async fn test_key_home() -> Arc<keyhome::KeyHome> {
    Arc::new(keyhome::KeyHome::open(
        logkeeper_testkit::TEST_DOMAIN,
        Arc::new(keyhome::MemoryKeyBucket::new("serving")),
        Arc::new(keyhome::MemoryKeyBucket::new("recovery")),
    ).await.unwrap())
}

async fn certified(authority: &Arc<rtdb_identity::local::LocalAuthority>, pool: &str) -> rtdb_identity::NodeIdentity {
    let subject = rtdb_identity::NodeSubject {
        node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
        scope: rtdb_identity::PoolAddress::new("cell", pool).unwrap(),
        role: rtdb_identity::PoolRole::Member,
    };
    rtdb_identity::NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
}

/// The cell's keeper directory over `hints`, and the one discovery it teaches.
fn directory_over(hints: Arc<dyn logkeeper::Objects>, names: impl IntoIterator<Item = String>) -> Arc<logkeeper::KeeperDirectory> {
    let zones = rtdb_log::keeper::Zones::new(names).unwrap();
    Arc::new(logkeeper::KeeperDirectory::new(
        hints, CellId::new("cell").unwrap(), zones.names().to_vec(),
        rtdb_log::keeper::Scale::default().node_buckets, [],
    ).unwrap())
}

fn hint(keeper: u128, zone: &str, expires_at_ms: u64, addresses: &[&str]) -> KeeperHint {
    KeeperHint::of(
        logkeeper_contract::KeeperId(keeper),
        logkeeper_contract::Zone::new(zone).unwrap(),
        addresses.iter().copied(),
        HintState::Active,
        expires_at_ms,
        10,
    ).with_load(0, 10)
}

#[test]
fn keeper_hint_publication_requires_native_ipv6_endpoints() {
    let ipv6 = hint(1, "euw1-az1", 60_000, &["[2001:db8::1]:5448"]);
    assert_eq!(KeeperHint::decode(&ipv6.bytes().unwrap()).unwrap().addresses, ipv6.addresses);
    for address in ["10.0.0.1:5448", "[::ffff:10.0.0.1]:5448"] {
        assert!(hint(1, "euw1-az1", 60_000, &[address]).bytes().is_none());
    }
}

#[tokio::test]
async fn a_node_reads_the_keepers_of_its_cells_zones_from_their_leaves_by_gets_alone() {
    use logkeeper_proto::{HintBucket, hint_members_key};
    use logkeeper_proto::Bucket as _;
    let objects = keyhome::MemoryKeyBucket::new("logkeeper");
    let now = u64::try_from(rtdb_effects::system::wall().now().as_millis().max(0)).unwrap();
    let far = now + 60_000;
    let live = [
        hint(1, "euw1-az1", far, &["[2001:db8::1]:5448"]),
        hint(2, "euw1-az2", far, &["[2001:db8::2]:5448"]),
        hint(3, "euw1-az3", far, &["[2001:db8::3]:5448", "[2001:db8:1::3]:5448"]),
    ];
    let expired = hint(4, "euw1-az3", 1, &["[2001:db8::4]:5448"]);
    let other_zone = hint(5, "euw1-az4", far, &["[2001:db8::5]:5448"]);
    for hint in live.iter().chain([&expired, &other_zone]) {
        index_hint(&objects, "cell", hint, now, &mut 0).await.unwrap();
    }
    index_hint(&objects, "other", &hint(9, "euw1-az1", far, &["[2001:db8::9]:5448"]), now, &mut 0).await.unwrap();
    logkeeper::Objects::put_if(&objects, "hint/cell/euw1-az1/b/stray", Bytes::from_static(b"not a hint"), logkeeper::Condition::Absent).await.unwrap();

    let objects = Arc::new(objects);
    let directory = directory_over(objects.clone(), ["euw1-az1", "euw1-az2", "euw1-az3"].map(str::to_owned));
    let keepers = logkeeper_testkit::MemoryKeepers::new(3, 3, LIMITS.quiet_ms());
    let (cell, own) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
    let tier = rtdb_log::keeper::LogTier::new(
        keepers.port([1; 32], LogNode(1), cell.clone(), own.clone()), Arc::new(logkeeper::MemoryRegisters::new()), rtdb_log::keeper::Placement::Hints(Arc::clone(&directory)), cell, own,
        LIMITS.quiet_ms(), logkeeper::LogConfig::new(Duration::from_millis(LIMITS.quiet_ms())), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), Arc::new(logkeeper_contract::NoRoots),
    ).unwrap();
    assert_eq!(tier.refresh_keepers().await.unwrap(), live.len(),
        "the live hints of the cell's zones, and no expired hint, stray object, other zone or other cell");
    for hint in &live {
        assert_eq!(directory.discovery().locate(hint.keeper).await.unwrap(), hint.addresses);
    }

    objects.delete(&hint_members_key("cell", &logkeeper_contract::Zone::new("euw1-az1").unwrap(), HintBucket::ROOT)).await.unwrap();
    assert_eq!(tier.refresh_keepers().await.unwrap(), live.len() - 1, "a zone whose summary is gone reads as empty: nothing lists it");
}

async fn keeper_logs() -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    logs_for_pool(&keepers, &store, "pool").await
}

async fn logs_for_pool(
    keepers: &logkeeper_testkit::MemoryKeepers, store: &Arc<logkeeper::MemoryRegisters>, pool: &str,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    logs_for_pool_with_keys(keepers, store, pool, Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).await
}

async fn logs_for_pool_with_keys(
    keepers: &logkeeper_testkit::MemoryKeepers, store: &Arc<logkeeper::MemoryRegisters>, pool: &str, keys: Arc<dyn SegmentKeys>,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    logs_for_pool_with_port(keepers, store, pool, keys, |key, node, cell, pool| {
        keepers.port(key, node, cell, pool)
    }).await
}

async fn logs_for_pool_with_port(
    keepers: &logkeeper_testkit::MemoryKeepers,
    store: &Arc<logkeeper::MemoryRegisters>,
    pool: &str,
    keys: Arc<dyn SegmentKeys>,
    port: impl FnOnce(KeyDigest, LogNode, CellId, PoolId) -> Arc<dyn logkeeper::KeeperPort>,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::subject::logkeeper::LogkeeperSubjectCodec).unwrap();
    let identity = certified(&authority, pool).await;
    let me = identity.key().digest();
    let cell = CellId::new("cell").unwrap();
    let port = port(me, LogNode(identity.node().as_uuid().as_u128()), cell, logkeeper_testkit::test_pool(pool));
    let hints = Arc::new(logkeeper::MemoryRegisters::new());
    let now = u64::try_from(rtdb_effects::system::wall().now().as_millis().max(0)).unwrap();
    let members = keepers.members();
    for member in &members {
        let address = format!("[2001:db8::{:x}]:5448", member.keeper.0);
        let hint = hint(member.keeper.0, member.zone.as_str(), now + 60_000, &[&address]);
        index_hint(hints.as_ref(), "cell", &hint, now, &mut 0).await.unwrap();
    }
    let directory = directory_over(hints, members.iter().map(|member| member.zone.as_str().to_owned()));
    let keepers_boundary = rtdb_log::keeper::KeeperBoundary::new(port, rtdb_log::keeper::Placement::Hints(directory));
    let logs = super::LogkeeperLogs::over(&identity, &rtdb_keys::StorageDomain::new(logkeeper_testkit::TEST_DOMAIN).unwrap(), keepers_boundary, store.clone(), rtdb_cell::records::ControlRecords::on(RegisterStore::in_memory()), LIMITS,
        rtdb_log::keeper::Scale::default(), keepers.identities(), keys, test_key_home().await, None, &rtdb_history::frame_facts::AlignedFacts,
        &rtdb_effects::system::effects()).unwrap();
    assert_eq!(logs.refresh_keepers().await.unwrap(), 6);
    (logs, me)
}

#[tokio::test]
async fn a_node_writes_its_heads_on_the_in_process_keepers_under_its_certificates_key() {
    let (logs, writer_key) = keeper_logs().await;
    let log = logs.of(&Pool::new("pool")).await.unwrap();
    assert_eq!(log.limits, LIMITS);
    let log = log.database(uuid::Uuid::from_u128(7));
    let born = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, Bytes::from_static(b"empty"))).await.unwrap();
    let (won, writer) = wake_as(&log, born.version).await;
    assert!(matches!(won.value, Head::Hot { writer, .. } if writer == writer_key));
    writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"a"), [0; 32])]).unwrap().await.unwrap();
}

#[tokio::test]
async fn one_node_reads_foreign_segments_in_domain_and_refuses_foreign_birth() {
    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let keys = Arc::new(logkeeper_testkit::MemorySegmentKeys::new());
    let (writer, _) = logs_for_pool_with_keys(&keepers, &store, "pool", keys.clone()).await;
    let (reader, _) = logs_for_pool_with_keys(&keepers, &store, "other", keys).await;
    let writer = writer.of(&Pool::new("pool")).await.unwrap().database(uuid::Uuid::from_u128(1));
    let birth = writer.create(Bytes::from_static(b"empty")).await.unwrap();
    let (hot, capability) = wake_as(&writer, birth.version).await;
    capability.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"row"), [0; 32])]).unwrap().await.unwrap();

    reader.records.bind_pool_domain(&Pool::new("pool"), &rtdb_store::register::Domain::new(logkeeper_testkit::TEST_DOMAIN)).await.unwrap();
    let reader = reader.of(&Pool::new("pool")).await.unwrap();
    let foreign = reader.database(writer.database());
    let segment = hot.value.segment().unwrap();
    let page = foreign.segments.read(&segment, Lsn(1), 1).await.unwrap();
    assert_eq!(page.records[0].1.bytes, Bytes::from_static(b"row"));
    let unused = reader.database(uuid::Uuid::from_u128(2));
    assert_eq!(unused.create(Bytes::from_static(b"empty")).await, Err(WriteError::Definite(Refusal::NotInScope)));
}

#[tokio::test]
async fn the_pool_log_uses_the_shared_parent_root_cache_for_fork_adoption() {
    let (logs, _) = keeper_logs().await;
    let pool_log = logs.of(&Pool::new("pool")).await.unwrap();
    let roots = logs.lifecycle_logs().parent_roots.unwrap();
    let parent = pool_log.database(uuid::Uuid::from_u128(7));
    let child = pool_log.database(uuid::Uuid::from_u128(8));
    // The parent writes one record and parks on the checkpoint its fence certifies.
    let born = parent.heads.birth(&parent.db, logkeeper_contract::Birth::empty(parent.db.db, Bytes::from_static(b"empty"))).await.unwrap();
    let (woken, writer) = wake_as(&parent, born.version).await;
    let segment = woken.value.segment().unwrap();
    writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"a"), [0; 32])]).unwrap().await.unwrap();
    let (end, chain, _) = parent.maintenance.fence(&segment).await.unwrap().check(&segment, parent.verifier.as_ref()).unwrap();
    let root = Bytes::from_static(b"parent root");
    let parked = parent.heads.seal(&parent.db, woken.version, Next::Park { root, through: end, chain, last_masking: Lsn(0) })
        .await.unwrap().into_head();
    let checkpoint = parked.value.checkpoint().cloned().expect("a park from Hot carries a checkpoint");
    let basis = RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: checkpoint.through };
    let deadlines = rtdb_log::deadline::RowDeadlineRoots { slots: Some([73; 32]), fired: None };
    let adopt = || child.adopt_fork_with_deadlines(Bytes::from_static(b"child root"), basis.clone(), deadlines);

    assert_eq!(adopt().await.unwrap_err(), WriteError::Definite(Refusal::RootUnavailable), "the parent's root is fetched to check the basis");
    assert_eq!(child.head().await.unwrap_err(), Refusal::NotFound);
    roots.remember(parent.db.clone(), &parked.value, parent.verifier.as_ref());

    let born = adopt().await.unwrap();
    let observed = child.head().await.unwrap();
    assert_eq!(observed.version, born.version);
    assert_eq!(child.read_row_deadline_head(&observed).await.unwrap(), rtdb_log::deadline::RowDeadlineHead::Open(deadlines));
    let (woken, _writer) = wake_as(&child, born.version).await;
    assert_eq!(woken.value.segment().unwrap().genesis.base, Lsn(checkpoint.through.0 + 1));
}

#[tokio::test]
async fn pool_adoption_keeps_the_feed_key_and_advances_the_source_version() {
    use logkeeper_contract::{Birth, FeedKey};

    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let (logs, _) = logs_for_pool(&keepers, &store, "pool").await;
    let (destination, _) = logs_for_pool(&keepers, &store, "other").await;
    let database = uuid::Uuid::from_u128(7);
    let from = logs.of(&Pool::new("pool")).await.unwrap().database(database);
    let to = destination.of(&Pool::new("other")).await.unwrap().database(database);
    let feed_key = FeedKey::new(b"orders-by-region".to_vec()).unwrap();
    let birth = Birth { feed_key: feed_key.clone(), ..Birth::empty(from.db.db, Bytes::from_static(b"empty")) };
    let born = from.heads.birth(&from.db, birth).await.unwrap();
    let adopted = to.seal(born.version, Next::Move { to: to.db.pool.clone() }).await.unwrap().into_head();
    assert_eq!(adopted.version.0, born.version.0 + 1);
    assert_eq!(logkeeper::head_key(&from.db), logkeeper::head_key(&to.db));
    assert_eq!(logkeeper::head_prefix(&to.db.pool.domain), "head/domain/");
    assert_eq!(from.head().await.unwrap(), adopted);
    assert!(matches!(from.create(Bytes::new()).await, Err(logkeeper_contract::WriteError::Definite(Refusal::Exists))));
    let mut foreign_db = to.db.clone();
    foreign_db.pool.domain = logkeeper_contract::DomainId::new("other-domain").unwrap();
    assert_eq!(to.head_reads.head(&foreign_db).await, Err(Refusal::NotInScope));

    let raw = logkeeper::Objects::get(
        logs.head_objects.as_ref(), &logkeeper::head_key(&to.db),
    ).await.unwrap().unwrap().0;
    assert_eq!(rtdb_log::scoped_head::decode_head_record(&raw).unwrap().feed_key, feed_key);
}

#[tokio::test]
async fn a_node_whose_keeper_transport_names_another_key_is_refused_at_startup() {
    use logkeeper::KeeperPort;
    use logkeeper_testkit::MemoryKeepers;
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::subject::logkeeper::LogkeeperSubjectCodec).unwrap();
    let identity = certified(&authority, "pool").await;
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let cell = CellId::new("cell").unwrap();
    let port: Arc<dyn KeeperPort> = keepers.port([7; 32], LogNode(identity.node().as_uuid().as_u128()), cell, logkeeper_testkit::test_pool("pool"));
    let directory = directory_over(Arc::new(logkeeper::MemoryRegisters::new()), ["euw1-az1", "euw1-az2", "euw1-az3"].map(str::to_owned));
    let boundary = rtdb_log::keeper::KeeperBoundary::new(port, rtdb_log::keeper::Placement::Hints(directory));
    let refused = super::LogkeeperLogs::over(&identity, &rtdb_keys::StorageDomain::new(logkeeper_testkit::TEST_DOMAIN).unwrap(), boundary, Arc::new(logkeeper::MemoryRegisters::new()), rtdb_cell::records::ControlRecords::on(RegisterStore::in_memory()), LIMITS, rtdb_log::keeper::Scale::default(), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), test_key_home().await, None, &rtdb_history::frame_facts::AlignedFacts,
        &rtdb_effects::system::effects()).err().unwrap();
    assert_eq!(refused.code, crate::errors::WRITER_KEY_MISMATCH);
}

#[tokio::test]
async fn pool_feed_refuses_a_roll_with_a_different_predecessor_roster() {
    use rtdb_cell::pool_feed::{IncompleteHistory, PoolFeedVerifier};
    use logkeeper_contract::Predecessor;

    let world = logkeeper_testkit::MemoryLog::world(Duration::from_millis(100));
    let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
    let scope = logkeeper_contract::Scope { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
    let handle = Arc::new(logkeeper_testkit::MemoryLog::handle(
        &world, [1; 32], LogNode(1), scope.cell.clone(), scope.pool.clone(), Arc::new(logkeeper_contract::NoRoots),
    ));
    let log = rtdb_log::PoolLog::over(handle, world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope);
    let verifier = PoolFeedVerifier::new(log.clone());
    let db = log.database(uuid::Uuid::from_u128(1));
    let created = db.heads.birth(&db.db, logkeeper_contract::Birth::empty(db.db.db, Bytes::from_static(b"empty"))).await.unwrap();
    let (previous, _prior_writer) = wake_as(&db, created.version).await;
    let (next, _successor_writer) = wake_as(&db, previous.version).await;
    assert!(verifier.links_head(Some(previous.value.clone()), None, &next.value, false).unwrap());

    let mut genesis = next.value.segment().unwrap().genesis;
    let Predecessor::Segment { members, .. } = &mut genesis.predecessor else { unreachable!() };
    members[0].zone = logkeeper_contract::Zone::new("euw1-az9").unwrap();
    assert!(matches!(verifier.links_head(Some(previous.value), None, &Head::hot(genesis), false),
        Err(IncompleteHistory)));
}
