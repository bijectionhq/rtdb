use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{CellId, Head, KeyDigest, Lsn, NodeId as LogNode, Next, Record, Refusal, RootBasis, WriteError};
use logkeeper_net::Discovery;
use logkeeper_proto::{Bucket as _, Objects as _};
use logkeeper_proto::{Admission, HintState, KeeperHint, NamedBuckets, index_hint, provision_zone};
use rtdb_store::register::{Pool, RegisterStore};
use rtdb_log::CellLimits;

pub(super) async fn wake_as(
    log: &rtdb_log::DatabaseLog,
    expected: logkeeper_contract::HeadVersion,
) -> (logkeeper_contract::Versioned<Head>, Box<dyn logkeeper_contract::Writer>) {
    match log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, expected, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap() {
        logkeeper_contract::Sealed::Hot { head, writer } => (head, writer),
        logkeeper_contract::Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
    }
}

use super::*;
use logkeeper_contract::PoolId;

mod owner_feed;

pub(super) const LIMITS: CellLimits = CellLimits::from_quiet_ms(1000, 1 << 30, 1 << 20);




#[tokio::test]
async fn segment_key_listing_authenticates_the_wrapping_pool_across_moves() {
    use keyhome::{Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_proto::Condition;
    use logkeeper_contract::{DbId, DbRef, HeadVersion, SegmentId, SegmentKeyError};

    let primary = Arc::new(MemoryKeyBucket::new("primary"));
    let secondary = Arc::new(MemoryKeyBucket::new("secondary"));
    let home = Arc::new(KeyHome::open("domain", primary.clone(), secondary.clone(), keyhome::KeyRuntime::host()).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()));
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

    let path = logkeeper_proto::segment_key_path(source.db, first);
    let stored = home.read(&path).await.unwrap().unwrap();
    let mut legacy = stored.payload().to_vec();
    assert_eq!(legacy[0], 5);
    legacy[0] = 4;
    assert!(matches!(home.commit(&path, keyhome::Change::Replace { base: &stored, payload: &legacy }).await,
        Err(keyhome::Error::Invalid(_))));
    // Only the test's backing bucket can install the malformed envelope.
    home.commit("fixture", keyhome::Change::Create(&legacy)).await.unwrap();
    let prefix = logkeeper_proto::key_home_prefix(home.domain());
    let body = primary.get(&format!("{prefix}fixture")).await.unwrap().unwrap().0;
    let object = logkeeper_proto::segment_key_object(&source.pool.domain, source.db, first);
    let tag = primary.get(&object).await.unwrap().unwrap().1;
    primary.put_if(&object, body, Condition::Matches(tag)).await.unwrap();
    let reopened = keyhome::SegmentKeys::new(home, kms);
    assert!(matches!(reopened.segment_key(source.pool.name.as_str(), source.db, first).await,
        Err(keyhome::Error::Unsupported(_))));
}

#[tokio::test]
async fn segment_key_reconciliation_waits_for_the_recovery_tombstone() {
    use keyhome::{Change, Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_contract::{DbId, HeadVersion, SegmentId};

    let serving = Arc::new(MemoryKeyBucket::new("serving"));
    let recovery = Arc::new(RecoveryKeyBucket {
        inner: MemoryKeyBucket::new("recovery"), faults: Default::default(),
    });
    let home = Arc::new(KeyHome::open(logkeeper_testkit::TEST_DOMAIN, serving.clone(), recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()));
    let keys = keyhome::SegmentKeys::new(home.clone(), kms.clone());
    let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("old"), db: DbId(1) };
    let segment = SegmentId(2);
    keys.create(&db, segment, HeadVersion(1), &Key32::new([2; 32])).await.unwrap();
    let path = logkeeper_proto::segment_key_path(db.db, segment);
    let stored = logkeeper_proto::segment_key_object(&db.pool.domain, db.db, segment);
    let live = recovery.get(&stored).await.unwrap().unwrap().0;

    recovery.faults.lock().insert(stored.clone(), Default::default());
    assert!(matches!(home.commit(&path, Change::Retire).await, Err(keyhome::Error::Invalid(_))));
    assert!(matches!(keys.delete(&logkeeper_testkit::dead_key(&db, segment)).await,
        Err(logkeeper_contract::SegmentKeyError::Unavailable(_))));
    assert!(matches!(home.read(&path).await, Err(keyhome::Error::Punctured)));
    let inventory = keys.retirement_inventory(&db.pool.domain).unwrap().unwrap();
    let error = keys.follow_retirement(&db.pool.domain, db.db, segment).await.unwrap_err();
    assert_eq!(retirement_error(error), rtdb_log::log_error(Refusal::Busy));
    assert_eq!(inventory.unretired_page(db.db, None, 1).await.unwrap().segments, vec![segment]);
    assert_eq!(recovery.get(&stored).await.unwrap().unwrap().0, live);

    let (lose, mut lost) = tokio::sync::oneshot::channel();
    {
        let mut faults = recovery.faults.lock();
        let writes = faults.get_mut(&stored).unwrap();
        assert!(writes.busy > 0 && writes.busy == writes.polled && writes.stored == 0);
        writes.lose_reply = Some(lose);
        writes.available = true;
    }
    assert!(keys.follow_retirement(&db.pool.domain, db.db, segment).await.unwrap());
    assert!(inventory.unretired_page(db.db, None, 1).await.unwrap().segments.is_empty());
    lost.try_recv().unwrap();
    assert_eq!(recovery.faults.lock()[&stored].stored, 1);
    assert_ne!(recovery.get(&stored).await.unwrap().unwrap().0, live);

    // Lose the answer before the journal CAS. A new process has neither
    // a local puncture nor the original wrapping pool in its request.
    let restarted = Arc::new(KeyHome::open(logkeeper_testkit::TEST_DOMAIN, serving, recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap());
    let retry = keyhome::SegmentKeys::new(restarted, kms);
    recovery.faults.lock().insert(stored.clone(), Default::default());
    assert!(!retry.follow_retirement(&db.pool.domain, DbId(99), segment).await.unwrap());
    assert!(!retry.follow_retirement(&db.pool.domain, db.db, SegmentId(3)).await.unwrap());
    assert!(retry.follow_retirement(&db.pool.domain, db.db, segment).await.unwrap());
}

#[tokio::test]
async fn segment_key_reconciliation_requires_the_exact_tombstone_even_when_the_kek_is_punctured() {
    use keyhome::{Change, Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_contract::{DbId, HeadVersion, SegmentId, SegmentKeyError};

    let serving = Arc::new(MemoryKeyBucket::new("serving"));
    let recovery = Arc::new(MemoryKeyBucket::new("recovery"));
    let home = Arc::new(KeyHome::open(logkeeper_testkit::TEST_DOMAIN, serving.clone(), recovery, keyhome::KeyRuntime::host()).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()));
    let keys = keyhome::SegmentKeys::new(home.clone(), kms.clone());
    let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("old"), db: DbId(1) };
    let segment = SegmentId(2);
    keys.create(&db, segment, HeadVersion(1), &Key32::new([2; 32])).await.unwrap();
    // Inject physical loss of the pool key. Ordinary callers cannot retire a KEK.
    home.commit("fixture", Change::Retire).await.unwrap();
    let prefix = logkeeper_proto::key_home_prefix(home.domain());
    let marker = serving.get(&format!("{prefix}fixture")).await.unwrap().unwrap().0;
    let object = format!("{prefix}kek/old");
    let tag = serving.get(&object).await.unwrap().unwrap().1;
    serving.put_if(&object, marker, logkeeper_proto::Condition::Matches(tag)).await.unwrap();
    let reopened = keyhome::SegmentKeys::new(home.clone(), kms);
    assert!(matches!(reopened.get(&db, segment).await,
        Err(SegmentKeyError::Corrupt(message)) if message.contains("missing pool KEK")));

    let inventory = keys.retirement_inventory(&db.pool.domain).unwrap().unwrap();
    assert!(!reopened.follow_retirement(&db.pool.domain, db.db, segment).await.unwrap());
    assert!(!reopened.follow_retirement(&db.pool.domain, db.db, SegmentId(3)).await.unwrap());
    assert_eq!(inventory.unretired_page(db.db, None, 1).await.unwrap().segments, vec![segment]);
}

pub(super) async fn test_key_home() -> Arc<keyhome::KeyHome> {
    Arc::new(keyhome::KeyHome::open(
        logkeeper_testkit::TEST_DOMAIN,
        Arc::new(keyhome::MemoryKeyBucket::new("serving")),
        Arc::new(keyhome::MemoryKeyBucket::new("recovery")),
        keyhome::KeyRuntime::host(),
    ).await.unwrap())
}

async fn certified(authority: &Arc<rtdb_identity::local::LocalAuthority>, pool: &str) -> rtdb_identity::NodeIdentity {
    let subject = rtdb_identity::NodeSubject::member(
        rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
        rtdb_identity::PoolAddress::new("cell", pool).unwrap(),
    );
    rtdb_identity::NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
}

#[tokio::test]
async fn control_and_ingress_certificates_name_no_keeper_client() {
    let authority = rtdb_identity::local::LocalAuthority::new(
        rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper(),
    ).unwrap();
    let domain = rtdb_keys::StorageDomain::new("local").unwrap();
    for pool in [rtdb_identity::CONTROL_POOL, rtdb_identity::INGRESS_POOL] {
        let identity = certified(&authority, pool).await;
        assert!(super::placement(&identity, &domain).is_err());
        assert!(logkeeper_net::caller(identity.certificate().chain().first().unwrap()).is_err());
    }
    let member = certified(&authority, "orders").await;
    let (cell, pool) = super::placement(&member, &domain).unwrap();
    let caller = logkeeper_net::caller(member.certificate().chain().first().unwrap()).unwrap();
    assert_eq!(caller.cell, cell);
    assert_eq!(caller.role, logkeeper_contract::Role::Writer(pool));
}

/// The cell's keeper directory over `hints`, and the one discovery it teaches.
fn directory_over(hints: Arc<dyn logkeeper::Objects>, names: impl IntoIterator<Item = String>) -> Arc<logkeeper::KeeperDirectory> {
    let zones = rtdb_log::keeper::Zones::new(names).unwrap();
    Arc::new(logkeeper::KeeperDirectory::new(
        rtdb_effects::system::wall(), hints, CellId::new("cell").unwrap(), zones.names().to_vec(),
        rtdb_log::keeper::Scale::default().node_buckets, [],
    ).unwrap())
}

fn hint(keeper: u128, zone: &str, expires_at_ms: u64, addresses: &[&str]) -> KeeperHint {
    KeeperHint::of(
        logkeeper_contract::KeeperId(keeper),
        logkeeper_contract::Zone::new(zone).unwrap(),
        logkeeper_contract::StoreIncarnation::volatile(logkeeper_contract::KeeperId(keeper)),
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

/// Hints of which one object can go missing, as a damaged or restored store loses it.
struct LosingHints {
    kept: keyhome::MemoryKeyBucket,
    lost: std::sync::OnceLock<String>,
}

impl logkeeper::Objects for LosingHints {
    fn get<'a>(
        &'a self,
        path: &'a str,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<(Bytes, logkeeper_proto::Tag)>, logkeeper_proto::RegisterError>> {
        if self.lost.get().is_some_and(|lost| lost == path) {
            return Box::pin(async { Ok(None) });
        }
        self.kept.get(path)
    }

    fn put_if<'a>(
        &'a self,
        path: &'a str,
        bytes: Bytes,
        condition: logkeeper::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_proto::Tag, logkeeper_proto::RegisterError>> {
        self.kept.put_if(path, bytes, condition)
    }
}

#[tokio::test]
async fn a_node_reads_the_keepers_of_its_cells_zones_from_their_leaves_by_gets_alone() {
    use logkeeper_proto::{HintBucket, hint_members_key};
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
        provision_zone(&objects, "cell", &hint.zone).await.unwrap();
        index_hint(&objects, "cell", hint, now, &mut NamedBuckets::default()).await.unwrap();
    }
    let foreign = hint(9, "euw1-az1", far, &["[2001:db8::9]:5448"]);
    provision_zone(&objects, "other", &foreign.zone).await.unwrap();
    index_hint(&objects, "other", &foreign, now, &mut NamedBuckets::default()).await.unwrap();
    logkeeper::Objects::put_if(&objects, "hint/cell/euw1-az1/b/stray", Bytes::from_static(b"not a hint"), logkeeper::Condition::Absent).await.unwrap();

    let objects = Arc::new(LosingHints { kept: objects, lost: std::sync::OnceLock::new() });
    let directory = directory_over(objects.clone(), ["euw1-az1", "euw1-az2", "euw1-az3"].map(str::to_owned));
    let keepers = logkeeper_testkit::MemoryKeepers::new(3, 3, LIMITS.quiet_ms());
    let (cell, own) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
    let tier = rtdb_log::keeper::LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], LogNode(1), cell.clone(), own.clone()), rtdb_log::keeper::Placement::Hints(Arc::clone(&directory))),
        Arc::new(logkeeper::MemoryRegisters::new()), cell, own,
        LIMITS.quiet_ms(), logkeeper::LogConfig::new(Duration::from_millis(LIMITS.quiet_ms())), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), Arc::new(logkeeper_contract::NoRoots),
        rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap();
    assert_eq!(tier.refresh_keepers().await.unwrap(), live.len(),
        "the live hints of the cell's zones, and no expired hint, stray object, other zone or other cell");
    for hint in &live {
        assert_eq!(directory.discovery().locate(hint.keeper).await.unwrap(), hint.addresses);
    }

    let root = hint_members_key("cell", &logkeeper_contract::Zone::new("euw1-az1").unwrap(), HintBucket::ROOT);
    objects.lost.set(root).unwrap();
    assert_eq!(tier.refresh_keepers().await, Err(Refusal::Corrupted),
        "a provisioned zone root the store answers absent fails the refresh, never reads as an empty zone");
}

#[tokio::test]
async fn a_configured_zone_no_keeper_provisioned_fails_the_refresh_instead_of_reading_empty() {
    let objects = keyhome::MemoryKeyBucket::new("logkeeper");
    let now = u64::try_from(rtdb_effects::system::wall().now().as_millis().max(0)).unwrap();
    let served = hint(1, "euw1-az1", now + 60_000, &["[2001:db8::1]:5448"]);
    provision_zone(&objects, "cell", &served.zone).await.unwrap();
    index_hint(&objects, "cell", &served, now, &mut NamedBuckets::default()).await.unwrap();

    let directory = directory_over(Arc::new(objects), ["euw1-az1", "euw1-az2"].map(str::to_owned));
    let keepers = logkeeper_testkit::MemoryKeepers::new(3, 3, LIMITS.quiet_ms());
    let (cell, own) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
    let tier = rtdb_log::keeper::LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], LogNode(1), cell.clone(), own.clone()), rtdb_log::keeper::Placement::Hints(Arc::clone(&directory))),
        Arc::new(logkeeper::MemoryRegisters::new()), cell, own,
        LIMITS.quiet_ms(), logkeeper::LogConfig::new(Duration::from_millis(LIMITS.quiet_ms())), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), Arc::new(logkeeper_contract::NoRoots),
        rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap();
    assert_eq!(tier.refresh_keepers().await, Err(Refusal::Corrupted));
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
    let records = rtdb_cell_records::records::ControlRecords::on(RegisterStore::in_memory());
    logs_of_node(keepers, store, pool, keys, records, port).await
}

/// Two nodes of the pool `pool` over the same head registers, keepers, control records and key home.
pub(super) async fn two_nodes(
    keepers: &logkeeper_testkit::MemoryKeepers, home: &Arc<keyhome::KeyHome>, records: &rtdb_cell_records::records::ControlRecords,
) -> [Arc<super::LogkeeperLogs>; 2] {
    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([1; 32]), rtdb_effects::system::entropy()));
    let keys: Arc<dyn SegmentKeys> = Arc::new(keyhome::SegmentKeys::new(Arc::clone(home), kms));
    let node = || async {
        logs_of_node(keepers, &store, "pool", Arc::clone(&keys), records.clone(), |key, node, cell, pool| {
            keepers.port(key, node, cell, pool)
        }).await.0
    };
    [node().await, node().await]
}

async fn logs_of_node(
    keepers: &logkeeper_testkit::MemoryKeepers,
    store: &Arc<logkeeper::MemoryRegisters>,
    pool: &str,
    keys: Arc<dyn SegmentKeys>,
    records: rtdb_cell_records::records::ControlRecords,
    port: impl FnOnce(KeyDigest, LogNode, CellId, PoolId) -> Arc<dyn logkeeper::KeeperPort>,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
    let identity = certified(&authority, pool).await;
    let me = identity.key().digest();
    let cell = CellId::new("cell").unwrap();
    let port = port(me, LogNode(identity.node().as_uuid().as_u128()), cell, logkeeper_testkit::test_pool(pool));
    let hints = Arc::new(logkeeper::MemoryRegisters::new());
    Admission::provision(hints.as_ref(), "cell").await.unwrap();
    let now = u64::try_from(rtdb_effects::system::wall().now().as_millis().max(0)).unwrap();
    let members = keepers.members();
    for member in &members {
        let address = format!("[2001:db8::{:x}]:5448", member.keeper.0);
        let hint = hint(member.keeper.0, member.zone.as_str(), now + 60_000, &[&address]);
        provision_zone(hints.as_ref(), "cell", &hint.zone).await.unwrap();
        index_hint(hints.as_ref(), "cell", &hint, now, &mut NamedBuckets::default()).await.unwrap();
    }
    let directory = directory_over(hints, members.iter().map(|member| member.zone.as_str().to_owned()));
    let keepers_boundary = rtdb_log::keeper::KeeperBoundary::standard(port, rtdb_log::keeper::Placement::Hints(directory));
    let logs = super::LogkeeperLogs::over(&identity, &rtdb_keys::StorageDomain::new(logkeeper_testkit::TEST_DOMAIN).unwrap(), keepers_boundary, store.clone(), records, LIMITS,
        rtdb_log::keeper::Scale::default(), keepers.identities(), keys, None, None, &rtdb_history::frame_facts::AlignedFacts,
        &rtdb_effects::system::effects(), None).unwrap();
    assert_eq!(logs.refresh_keepers().await.unwrap(), 6);
    (logs, me)
}

#[tokio::test]
async fn maintenance_start_finds_primary_retirement_without_a_head_or_provisioned_cursor() {
    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let keys = Arc::new(logkeeper_testkit::MemorySegmentKeys::new());
    let db = logkeeper_contract::DbRef {
        cell: CellId::new("cell").unwrap(),
        pool: logkeeper_testkit::test_pool("pool"),
        db: logkeeper_contract::DbId(7),
    };
    let id = logkeeper_contract::SegmentId(42);
    keys.mark_unsettled_retirement(&db, id);
    let (logs, _) = logs_for_pool_with_keys(&keepers, &store, "pool", keys.clone()).await;
    tokio::task::yield_now().await;
    assert!(!keys.is_deleted(id));
    logs.start_retirements().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !keys.is_deleted(id) {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    assert_eq!(keys.deletes(), 0);
}

#[tokio::test]
async fn a_node_writes_its_heads_on_the_in_process_keepers_under_its_certificates_key() {
    let (logs, writer_key) = keeper_logs().await;
    let log = logs.of(&Pool::new("pool")).await.unwrap();
    assert_eq!(log.limits, LIMITS);
    let log = log.database(uuid::Uuid::from_u128(7));
    let born = log.heads().birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, Bytes::from_static(b"empty"))).await.unwrap();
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

    reader.records.bind_pool_domain(&Pool::new("pool"), &rtdb_identity::issuer_records::StorageBinding::in_memory(logkeeper_testkit::TEST_DOMAIN)).await.unwrap();
    let reader = reader.of(&Pool::new("pool")).await.unwrap();
    let foreign = reader.database(writer.database());
    let segment = hot.value.segment().unwrap();
    let page = foreign.segments().read(&segment, Lsn(1), 1).await.unwrap();
    assert_eq!(page.records[0].1.bytes, Bytes::from_static(b"row"));
    let unused = reader.database(uuid::Uuid::from_u128(2));
    assert_eq!(unused.create(Bytes::from_static(b"empty")).await, Err(WriteError::Definite(Refusal::NotInScope)));
}

#[tokio::test]
async fn fork_adoption_reads_the_parent_head_on_a_single_thread_runtime() {
    let (logs, _) = keeper_logs().await;
    let pool_log = logs.of(&Pool::new("pool")).await.unwrap();
    let parent = pool_log.database(uuid::Uuid::from_u128(7));
    let child = pool_log.database(uuid::Uuid::from_u128(8));
    // The parent writes one record and parks on the checkpoint its fence certifies.
    let born = parent.heads().birth(&parent.db, logkeeper_contract::Birth::empty(parent.db.db, Bytes::from_static(b"empty"))).await.unwrap();
    let (woken, writer) = wake_as(&parent, born.version).await;
    let segment = woken.value.segment().unwrap();
    writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"a"), [0; 32])]).unwrap().await.unwrap();
    let (end, chain, _) = parent.fence(&segment).await.unwrap().check(&segment, parent.verifier.now()).unwrap();
    use rtdb_fold_persisted::durable_roots::{ColdRoot, ForkCut, ForkRoot, RootRef};
    use rtdb_value::timestamp::Timestamp;
    let root = ColdRoot::Root(RootRef {
        history: Default::default(),
        root_publish: rtdb_catalog::publish::RootPublish {
            frontier: rtdb_value::coord::Version(end.0), through: rtdb_value::coord::Lsn(end.0), root: [7; 32],
            chain: [0; 32], fold: [5; 32], t_through: Timestamp(42),
            reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        },
        through: end, last_masking: Lsn(0), depth: 0, owed: Vec::new(),
    }).encode().unwrap();
    let parked = parent.seal_parked(woken.version, rtdb_log::ParkedRoot::assumed(root, end, chain, Lsn(0)), Default::default())
        .await.unwrap();
    let checkpoint = parked.value.checkpoint().cloned().expect("a park from Hot carries a checkpoint");
    let basis = RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: checkpoint.through };
    let deadlines = rtdb_log::deadline::RowDeadlineRoots { slots: Some([73; 32]), fired: None };
    let child_root = ColdRoot::Fork(ForkRoot {
        parent: parent.database(), at: checkpoint.through.0, frontier: rtdb_value::coord::Version(end.0), root: [7; 32], cut: ForkCut::Head,
        depth: 1, window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
        birth_time: rtdb_value::timestamp::Timestamp(42), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
        filtered: None, shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None,
    }).encode().unwrap();
    let wrong = RootBasis::Fork {
        parent: Box::new(logkeeper_contract::Checkpoint { root: [99; 32], ..checkpoint.clone() }),
        cap: checkpoint.through,
    };
    assert_eq!(child.adopt_fork_with_deadlines(child_root.clone(), wrong, deadlines).await.unwrap_err(),
        WriteError::Definite(Refusal::RootUnavailable), "no opener has bound a store yet, so nobody searched one");
    assert_eq!(child.head().await.unwrap_err(), Refusal::NotFound);
    let born = child.adopt_fork_with_deadlines(child_root, basis, deadlines).await.unwrap();
    let observed = child.head().await.unwrap();
    assert_eq!(observed, born, "the fork receipt includes the inherited deadline roots");
    assert_eq!(child.read_row_deadline_head(&born).await.unwrap(), rtdb_log::deadline::RowDeadlineHead::Open(deadlines));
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
    let born = from.heads().birth(&from.db, birth).await.unwrap();
    let id = uuid::Uuid::from_u128(8);
    let initial = from.observe_head().await.unwrap();
    assert_eq!(initial.head, born);
    let fenced = from.fence_parked_for_move(&initial, id, Bytes::from_static(b"move")).await.unwrap();
    assert_eq!(fenced.version.0, born.version.0 + 1);
    let source = from.observe_head().await.unwrap();
    assert_eq!(source.head, fenced);
    let adopted = to.adopt_move_at(&source, id).await.unwrap().into_head();
    assert_eq!(adopted.version.0, fenced.version.0 + 1);
    assert_eq!(logkeeper::locator::head_key(&from.db), logkeeper::locator::head_key(&to.db));
    assert_eq!(logkeeper::locator::head_prefix(&to.db.pool.domain), "head/domain/");
    assert_eq!(from.head().await.unwrap(), adopted);
    assert!(matches!(from.create(Bytes::new()).await, Err(logkeeper_contract::WriteError::Definite(Refusal::Exists))));
    let mut foreign_db = to.db.clone();
    foreign_db.pool.domain = logkeeper_contract::DomainId::new("other-domain").unwrap();
    assert_eq!(to.head_reads().head(&foreign_db).await, Err(Refusal::NotInScope));

    let raw = logkeeper::Objects::get(
        logs.head_objects.as_ref(), &logkeeper::locator::head_key(&to.db),
    ).await.unwrap().unwrap().0;
    assert_eq!(rtdb_log::scoped_head::decode_head_record(&raw).unwrap().feed_key, feed_key);
}

#[tokio::test]
async fn a_node_whose_keeper_transport_names_another_key_is_refused_at_startup() {
    use logkeeper::KeeperPort;
    use logkeeper_testkit::MemoryKeepers;
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
    let identity = certified(&authority, "pool").await;
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let cell = CellId::new("cell").unwrap();
    let port: Arc<dyn KeeperPort> = keepers.port([7; 32], LogNode(identity.node().as_uuid().as_u128()), cell, logkeeper_testkit::test_pool("pool"));
    let directory = directory_over(Arc::new(logkeeper::MemoryRegisters::new()), ["euw1-az1", "euw1-az2", "euw1-az3"].map(str::to_owned));
    let boundary = rtdb_log::keeper::KeeperBoundary::standard(port, rtdb_log::keeper::Placement::Hints(directory));
    let refused = super::LogkeeperLogs::over(&identity, &rtdb_keys::StorageDomain::new(logkeeper_testkit::TEST_DOMAIN).unwrap(), boundary, Arc::new(logkeeper::MemoryRegisters::new()), rtdb_cell_records::records::ControlRecords::on(RegisterStore::in_memory()), LIMITS, rtdb_log::keeper::Scale::default(), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), None, None, &rtdb_history::frame_facts::AlignedFacts,
        &rtdb_effects::system::effects(), None).err().unwrap();
    assert_eq!(refused.code, crate::errors::WRITER_KEY_MISMATCH);
}

#[tokio::test]
async fn pool_feed_authenticates_the_predecessor_roster_and_tip() {
    use rtdb_pool_feed::{IncompleteHistory, PoolFeedVerifier};
    use logkeeper_contract::Predecessor;

    let world = logkeeper_testkit::MemoryLog::world(Duration::from_millis(100));
    let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
    let scope = logkeeper_contract::Scope { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
    let handle = Arc::new(logkeeper_testkit::MemoryLog::handle(
        &world, [1; 32], LogNode(1), scope.cell.clone(), scope.pool.clone(), Arc::new(logkeeper_contract::NoRoots),
    ));
    let log = rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), handle, world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope);
    let verifier = PoolFeedVerifier::new(log.clone());
    let db = log.database(uuid::Uuid::from_u128(1));
    let created = db.heads().birth(&db.db, logkeeper_contract::Birth::empty(db.db.db, Bytes::from_static(b"empty"))).await.unwrap();
    let (previous, _prior_writer) = wake_as(&db, created.version).await;
    let (next, successor_writer) = wake_as(&db, previous.version).await;
    assert!(verifier.links_head(Some(previous.value.clone()), None, &next.value, false).unwrap());

    let mut genesis = next.value.segment().unwrap().genesis;
    let Predecessor::Segment { members, .. } = &mut genesis.predecessor else { unreachable!() };
    members[0].zone = logkeeper_contract::Zone::new("euw1-az9").unwrap();
    assert!(matches!(verifier.links_head(Some(previous.value), None, &Head::hot(genesis), false),
        Err(IncompleteHistory)));

    // The first observation on a detached feed may already be a roll.
    successor_writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"a"), [0; 32])]).unwrap().await.unwrap();
    let (third, _) = wake_as(&db, next.version).await;
    let mut genesis = third.value.segment().unwrap().genesis;
    assert_eq!(verifier.verify_genesis(&genesis), Ok(()));
    let Predecessor::Segment { seal: Some(tip), .. } = &mut genesis.predecessor else { unreachable!() };
    tip.signature.0[0] ^= 1;
    assert_eq!(verifier.verify_genesis(&genesis), Err(Refusal::Corrupted));
    assert_eq!(db.check_head(&Head::hot(genesis)), Err(Refusal::Corrupted));
}

#[tokio::test]
async fn deferred_frames_refill_the_seat_and_publish_client_group_totals() {
    use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameHeader, FrameOpening};
    use rtdb_log::append_capacity::AppendKind;
    use rtdb_log::segment_log::{Claim, SealedRows, SeatedLog, SegmentLog, commitment::StoredFrame};
    use rtdb_observe::{CatalogMetric, CatalogMetrics};

    let (logs, _) = keeper_logs().await;
    let pool = Pool::new("pool");
    let log = logs.of(&pool).await.unwrap().database(uuid::Uuid::from_u128(7));
    let capacity = Arc::clone(log.append_capacity().unwrap());
    let registry = crate::metrics::Registry::new(
        "node-1", rtdb_budget::memory::MemoryBudget::new(1 << 22), rtdb_effects::system::monotonic(),
    ).unwrap();
    let _registration = register_append_metrics(
        &registry, &rtdb_store::register::Cell::new("cell"), &pool, Arc::clone(&capacity),
    ).unwrap();
    let born = log.create(Bytes::from_static(b"empty")).await.unwrap();
    let (_, writer) = wake_as(&log, born.version).await;
    let bound = writer.segment().id;
    let header = FrameHeader::Continuing(ContinuingHeader {
        segment: bound, idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
        coordinates: Default::default(), digest: [3; 32], commitment: None,
    });
    let opening = FrameOpening { header, record_leaf: [7; 32] };
    let commitment = opening.commitment().unwrap();
    let stored = StoredFrame { opening, ciphertext: b"frame" }.encode().unwrap();
    let seat = rtdb_log::seat::Seat::new(writer, Vec::new(), std::time::Instant::now)
        .with_append_capacity(Some(Arc::clone(&capacity)));
    let segment = SegmentLog::aligned(log.database(), logkeeper_contract::Replication::Standard).seated(SeatedLog {
        log, writer: Arc::new(seat), epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::default(),
    });
    let count = 2 * logkeeper_contract::MAX_APPEND_RECORDS as u64 + 1;
    let records = (1..=count).map(|at| (Lsn(at), Record::plain(stored.clone(), commitment))).collect();
    let records = SealedRows::raw_for(bound, records);
    let Claim::Sent(pending) = segment.send(records, AppendKind::Submits).await.unwrap() else { panic!("idle seat") };
    assert!(pending.holds());
    assert_eq!(capacity.try_totals().unwrap().groups, 0);
    assert_eq!(pending.await.unwrap().head, Lsn(count));
    let rows = registry.metrics().unwrap();
    let counter = |suffix: &str| rows.rows().iter().find_map(|row| match row {
        CatalogMetric::Counter { name, tags, count } if name == &format!("rtdb.keeper.client.{suffix}") => {
            assert_eq!(tags["cell"], "cell");
            assert_eq!(tags["pool"], "pool");
            assert_eq!(tags["node-id"], "node-1");
            Some(*count)
        }
        _ => None,
    }).unwrap();
    assert_eq!(counter("ack_groups"), 3.0);
    assert_eq!(counter("overlapping_ack_groups"), 1.0);
    assert_eq!(counter("submit_ack_groups"), 3.0);
    assert_eq!(counter("acked_submits"), count as f64);
    assert_eq!(counter("ack_elapsed_ns"), capacity.try_totals().unwrap().elapsed.as_nanos() as f64);
}

#[tokio::test]
async fn a_node_exports_the_rival_batches_of_its_writer_key() {
    use rtdb_observe::CatalogMetrics;

    let (logs, _) = keeper_logs().await;
    let registry = crate::metrics::Registry::new(
        "node-1", rtdb_budget::memory::MemoryBudget::new(1 << 22), rtdb_effects::system::monotonic(),
    ).unwrap();
    let _registration = crate::metrics::register_writer_key(&registry, logs.client().unwrap()).unwrap();
    let rows = registry.metrics().unwrap();
    // monitoring/rtdb-alerts.yml names this series.
    assert!(rows.rows().iter().any(|row| row.name() == "rtdb_writer_key_rival_batches_total"));
}

/// A clock that a test moves.
pub(super) struct Moved {
    origin: std::time::Instant,
    pub(super) seconds: std::sync::atomic::AtomicU64,
    pub(super) timers: std::sync::atomic::AtomicU64,
}

impl Moved {
    pub(super) fn new() -> Self {
        Self { origin: std::time::Instant::now(), seconds: Default::default(), timers: Default::default() }
    }
}

impl bijection_effects::Monotonic for Moved {
    fn now(&self) -> bijection_effects::Tick {
        bijection_effects::Tick::from_std(self.origin + Duration::from_secs(self.seconds.load(std::sync::atomic::Ordering::Relaxed)))
    }
    fn sleep_until(&self, _: bijection_effects::Tick) -> bijection_effects::Pause<'_> {
        self.timers.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(std::future::pending())
    }
    fn yield_now(&self) -> bijection_effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
    fn cooperate(&self) -> bijection_effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
}

#[tokio::test]
async fn a_served_log_without_keepers_is_told_once_after_a_minute() {
    use rtdb_observe::{CatalogMetric, CatalogMetrics};

    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let (logs, _) = logs_for_pool(&keepers, &store, "pool").await;
    let revocations = Arc::clone(logs.own_claims().unwrap());
    revocations.open().await.unwrap();

    let clock = Arc::new(Moved::new());
    let pass = |seconds| clock.seconds.fetch_add(seconds, std::sync::atomic::Ordering::Relaxed);
    let watch = Arc::new(ServedLogWatch::new("node-1".into(), Arc::clone(&revocations), clock.clone()));
    let registry = crate::metrics::Registry::new(
        "node-1", rtdb_budget::memory::MemoryBudget::new(1 << 22), rtdb_effects::system::monotonic(),
    ).unwrap();
    let _registration = watch.register(&registry).unwrap();
    // monitoring/rtdb-alerts.yml names this series.
    let gauge = || registry.metrics().unwrap().rows().iter().find_map(|row| match row {
        CatalogMetric::Gauge { name, tags, value, .. } if name == "rtdb_served_log_failing_seconds" => {
            Some((*value, tags.contains_key("segment")))
        }
        _ => None,
    }).unwrap();
    pass(600);
    assert!(!watch.look().await, "a log that works is no break, however long nothing was served");
    assert_eq!(gauge(), (0.0, false));

    for member in keepers.members() { keepers.stop(member.keeper); }
    let claim = rtdb_log::served::ServedClaim { position: Lsn(2) };
    let mut serving = Box::pin(revocations.serve(uuid::Uuid::from_u128(7), logkeeper_contract::SegmentId(5), Lsn(1), claim));
    // Without a keeper it is refused or waits. Either way it is a break, and so is what a cancelled claim leaves.
    assert!(!matches!(futures::poll!(serving.as_mut()), std::task::Poll::Ready(Ok(()))));
    drop(serving);
    assert!(!watch.look().await);
    pass(59);
    assert!(!watch.look().await);
    pass(1);
    assert_eq!(clock.timers.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert!(watch.look().await);
    assert_eq!(clock.timers.load(std::sync::atomic::Ordering::Relaxed), 1, "the lookup deadline belongs to the watch clock");
    assert_eq!(gauge(), (60.0, true), "the head register still names the served segment");
    pass(60);
    assert!(!watch.look().await, "one break is told once");
    assert_eq!(gauge(), (120.0, true));

    for member in keepers.members() { keepers.restart(member.keeper); }
    revocations.open().await.unwrap();
    assert!(!watch.look().await);
    assert_eq!(gauge(), (0.0, false));
}

#[tokio::test]
async fn a_probe_that_failed_answers_for_a_minute_and_leaves_the_node_serving() {
    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let (logs, _) = logs_for_pool(&keepers, &store, "pool").await;
    let (probe, revocations) = (logs.keeper_probe().unwrap(), Arc::clone(logs.own_claims().unwrap()));
    assert!(probe.ask().await.is_err(), "a node whose own served log never worked has no word");
    revocations.open().await.unwrap();

    for member in keepers.members() { keepers.stop(member.keeper); }
    let mut asked = Box::pin(probe.ask());
    // Without a keeper the roll is refused or waits, and one that is cut off counts as failed.
    assert!(!matches!(futures::poll!(asked.as_mut()), std::task::Poll::Ready(Ok(_))));
    drop(asked);
    for member in keepers.members() { keepers.restart(member.keeper); }
    assert!(probe.ask().await.is_err(), "the failed roll answers until its minute is over");

    assert!(revocations.works() && revocations.broken().is_none());
    let claim = rtdb_log::served::ServedClaim { position: Lsn(2) };
    revocations.serve(uuid::Uuid::from_u128(7), logkeeper_contract::SegmentId(5), Lsn(1), claim).await.unwrap();
}

#[tokio::test]
async fn one_roll_answers_every_node_that_asks_within_a_minute() {
    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let (logs, _) = logs_for_pool(&keepers, &store, "pool").await;
    logs.own_claims().unwrap().open().await.unwrap();
    let probe = logs.keeper_probe().unwrap();
    let first = probe.ask().await.unwrap();
    // A second roll could not succeed now.
    for member in keepers.members() { keepers.stop(member.keeper); }
    assert!(probe.ask().await.unwrap() >= first, "the same roll answers, and it is older");
}

#[test]
fn a_node_leaves_only_with_the_word_of_another_one_and_the_pool_s_exit() {
    use super::give_up::{Act, GIVE_UP_AFTER_MILLIS, Stays, Told, begin};
    use rtdb_effects::plan::Next;

    let run = |failing, word: fn(u8) -> Told, exit: Told, looks: [Told; 2]| {
        let mut next = begin(failing);
        loop {
            next = match next {
                Next::Done(end) => return end,
                Next::Ask(act, run) => run.on(match act {
                    Act::Ask { nth } => word(nth),
                    Act::Look { won } => looks[usize::from(won)],
                    Act::Win => exit,
                    Act::Leave => Told::Left,
                }),
            };
        }
    };
    let fresh: fn(u8) -> Told = |_| Told::Took { age: 60_000, failing: 60_000 };
    let stands = [Told::Stands; 2];
    assert_eq!(run(GIVE_UP_AFTER_MILLIS, fresh, Told::Won, stands), Ok(()));
    assert_eq!(run(GIVE_UP_AFTER_MILLIS - 1, fresh, Told::Won, stands), Err(Stays::TooSoon));
    let old: fn(u8) -> Told = |_| Told::Took { age: 60_001, failing: 60_000 };
    assert_eq!(run(GIVE_UP_AFTER_MILLIS, old, Told::Won, stands), Err(Stays::NoWord));
    let third: fn(u8) -> Told = |nth| if nth == 2 { Told::Took { age: 0, failing: 60_000 } } else { Told::NoWord };
    assert_eq!(run(GIVE_UP_AFTER_MILLIS, third, Told::Won, stands), Ok(()));
    assert_eq!(run(GIVE_UP_AFTER_MILLIS, |_| Told::Nobody, Told::Won, stands), Err(Stays::NoWord));
    assert_eq!(run(GIVE_UP_AFTER_MILLIS, fresh, Told::NotWon, stands), Err(Stays::NotWon));
    assert_eq!(run(GIVE_UP_AFTER_MILLIS, fresh, Told::Won, [Told::Stands, Told::Back]), Err(Stays::Back));
}

/// A node of `logs`, as its pool names it.
pub(super) fn node_of(logs: &super::LogkeeperLogs) -> rtdb_store::register::NodeId {
    rtdb_store::register::NodeId::new(uuid::Uuid::from_u128(logs.client().unwrap().node().0).to_string())
}

#[tokio::test]
async fn the_own_logs_of_an_ended_node_end_only_without_an_open_claim() {
    use rtdb_log::ended_node::{Claims, NodeLog, Standing};

    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let records = rtdb_cell_records::records::ControlRecords::on(RegisterStore::in_memory());
    let [gone, stays] = two_nodes(&keepers, &test_key_home().await, &records).await;
    let node = node_of(&gone);
    let served = Arc::clone(gone.own_claims().unwrap());
    served.open().await.unwrap();
    // No database has this ID, so nobody can say what became of the claim.
    let claim = rtdb_log::served::ServedClaim { position: Lsn(2) };
    served.serve(uuid::Uuid::from_u128(7), logkeeper_contract::SegmentId(5), Lsn(1), claim).await.unwrap();
    assert!(stays.ended_node_logs(&node_of(&stays)).is_err(), "a node never settles its own logs this way");

    let logs = stays.ended_node_logs(&node).unwrap();
    assert_eq!(logs.standing(NodeLog::Probe).await.unwrap(), Standing::Unborn);
    for _ in 0..2 { assert!(logs.spend(NodeLog::Probe).await.unwrap(), "a repeat finds it spent"); }
    assert_eq!(logs.standing(NodeLog::Probe).await.unwrap(), Standing::Spent);
    assert!(gone.keeper_probe().unwrap().ask().await.is_err(), "a birth that comes late is refused");

    assert_eq!(logs.standing(NodeLog::Served).await.unwrap(), Standing::Open);
    let pool = rtdb_cell::PoolLogs::of(stays.as_ref(), &Pool::new("pool")).await.unwrap();
    let claims = logs.claims();
    assert_eq!(logs.settle(&claims, &pool).await.unwrap(), Claims::Undecided);
    assert!(!logs.end_served(&claims, false).await.unwrap());
    assert_eq!(logs.standing(NodeLog::Served).await.unwrap(), Standing::Open);
    let log_node = super::ended_nodes::log_node(&node).unwrap();
    let database = pool.database(uuid::Uuid::from_u128(logs.database(NodeLog::Served).db.0));
    assert!(database.ended_own_log(log_node).await.is_err(), "an open log keeps its segments");

    assert!(logs.end_served(&claims, true).await.unwrap(), "an operator gave the claim up");
    assert_eq!(logs.standing(NodeLog::Served).await.unwrap(), Standing::Ended);
    assert!(database.ended_own_log(log_node).await.is_ok());
    assert!(served.open().await.is_err(), "the ended node keeps no claim any more");
}

#[test]
fn a_node_s_row_goes_only_when_nothing_of_its_logs_is_left() {
    use super::settle_node::{Act, Stays, Told, Which, begin};
    use rtdb_effects::plan::Next;

    let run = |given_up: bool, answer: &dyn Fn(Act) -> Told| {
        let (mut next, mut asked) = (begin(given_up), Vec::new());
        loop {
            next = match next {
                Next::Done(end) => return (end, asked),
                Next::Ask(act, run) => {
                    asked.push(act);
                    run.on(answer(act))
                }
            };
        }
    };
    let works = |act: Act| match act {
        Act::Look { log: Which::Served } => Told::Open,
        Act::Look { log: Which::Probe } => Told::Unborn,
        Act::Spend { .. } => Told::Spent,
        Act::Settle => Told::Settled,
        Act::End { .. } => Told::Ended,
        Act::Release { .. } => Told::Released,
        Act::Forget => Told::Forgotten,
    };
    let (served, probe) = (Which::Served, Which::Probe);
    assert_eq!(run(false, &works), (Ok(()), vec![
        Act::Look { log: served }, Act::Settle, Act::End { log: served, given_up: false }, Act::Release { log: served },
        Act::Look { log: probe }, Act::Spend { log: probe }, Act::Forget,
    ]));
    let waits = |act: Act| if act == Act::Settle { Told::Waiting } else { works(act) };
    assert_eq!(run(false, &waits), (Err(Stays::Waiting), vec![Act::Look { log: served }, Act::Settle]));
    let unknown = |act: Act| if matches!(act, Act::Settle | Act::End { .. }) { Told::Not } else { works(act) };
    assert_eq!(run(false, &unknown).0, Err(Stays::NotDone));
    let (end, asked) = run(true, &unknown);
    assert_eq!(end, Ok(()), "an operator gave up what can't be read");
    assert!(!asked.contains(&Act::Release { log: served }), "nobody knows that the log ended");
}
