use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{CellId, Head, KeyDigest, Lsn, NodeId as LogNode, Next, Record, Refusal, RootBasis, WriteError};
use rtdb_store::register::{Pool, RegisterStore};
use rtdb_log::CellLimits;

async fn wake_as(
    log: &rtdb_log::DatabaseLog,
    expected: logkeeper_contract::HeadVersion,
) -> (logkeeper_contract::Versioned<Head>, Box<dyn logkeeper_contract::Writer>) {
    match log.heads.seal(&log.db, expected, Next::Hot { checkpoint: None }).await.unwrap() {
        logkeeper_contract::Sealed::Hot { head, writer } => (head, writer),
        logkeeper_contract::Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
    }
}

use super::*;
use logkeeper_contract::PoolId;

mod owner_feed;

#[tokio::test]
async fn logkeepers_head_registers_are_compare_and_set_on_the_nodes_store() {
    use logkeeper::{Condition, RegisterError, Objects};
    let heads = LogRegisters::new(rtdb_store::register::RegisterStore::in_memory(), rtdb_effects::system::monotonic());
    let key = "head/pool/0a/00000000000000000000000000000007";
    assert_eq!(Objects::get(&heads, key).await, Ok(None));
    let first = heads.put_if(key, Bytes::from_static(b"cold"), Condition::Absent).await.unwrap();
    assert_eq!(heads.put_if(key, Bytes::from_static(b"again"), Condition::Absent).await, Err(RegisterError::Lost), "create-only");
    let second = heads.put_if(key, Bytes::from_static(b"hot"), Condition::Matches(first.clone())).await.unwrap();
    assert_eq!(heads.put_if(key, Bytes::from_static(b"stale"), Condition::Matches(first)).await, Err(RegisterError::Lost));
    assert_eq!(Objects::get(&heads, key).await, Ok(Some((Bytes::from_static(b"hot"), second))));
}

const LIMITS: CellLimits = CellLimits::from_quiet_ms(1000, 1 << 30, 1 << 20);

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
    let source = DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new("source").unwrap(), db: DbId(1) };
    let target = DbRef { pool: PoolId::new("target").unwrap(), ..source.clone() };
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
    assert!(matches!(reopened.segment_key(source.pool.as_str(), source.db.0, first.0).await,
        Err(keyhome::Error::Unsupported(_))));
}

async fn certified(authority: &Arc<rtdb_identity::local::LocalAuthority>, pool: &str) -> rtdb_identity::NodeIdentity {
    let subject = rtdb_identity::NodeSubject {
        node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
        scope: rtdb_identity::PoolAddress::new("cell", pool).unwrap(),
        role: rtdb_identity::PoolRole::Member,
    };
    rtdb_identity::NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
}

fn zones(names: &[&str]) -> rtdb_log::keeper::Zones {
    rtdb_log::keeper::Zones::new(names.iter().map(|name| (*name).to_owned())).unwrap()
}

/// The cell's keeper directory over `hints`, and the one discovery it teaches.
fn directory_over(hints: Arc<dyn logkeeper::Objects>) -> Arc<logkeeper::KeeperDirectory> {
    let zones = zones(&["a", "b", "c"]);
    Arc::new(logkeeper::KeeperDirectory::new(
        hints, CellId::new("cell").unwrap(), zones.names().to_vec(), rtdb_log::keeper::Scale::default().node_buckets, [],
    ).unwrap())
}

fn hint(keeper: u128, zone: &str, expires_at_ms: u64) -> logkeeper_proto::KeeperHint {
    logkeeper_proto::KeeperHint {
        keeper: logkeeper_contract::KeeperId(keeper),
        zone: logkeeper_contract::Zone::new(zone).unwrap(),
        address: format!("10.0.0.{keeper}:5448"),
        formats: vec![logkeeper_contract::LOG_FORMAT],
        state: logkeeper_proto::HintState::Active,
        expires_at_ms,
        free: 10,
        load: 0,
        capacity: 10,
    }
}

#[tokio::test]
async fn a_node_reads_the_keepers_of_its_cells_zones_from_their_leaves_by_gets_alone() {
    use logkeeper_proto::{HintBucket, hint_members_key};
    let store = RegisterStore::in_memory();
    let objects = LogRegisters::new(store.clone(), rtdb_effects::system::monotonic());
    let now = u64::try_from(rtdb_effects::system::wall().now().as_millis().max(0)).unwrap();
    let far = now + 60_000;
    let live = [hint(1, "a", far), hint(2, "b", far), hint(3, "c", far)];
    for hint in live.iter().chain([&hint(4, "c", 1), &hint(5, "d", far)]) {
        logkeeper_proto::publish_hint(&objects, "cell", hint, now, &mut 0).await.unwrap();
    }
    logkeeper_proto::publish_hint(&objects, "other", &hint(9, "a", far), now, &mut 0).await.unwrap();
    store.create("hint/cell/a/b/stray", bytes::Bytes::from_static(b"not a hint")).await.unwrap();

    let directory = directory_over(Arc::new(LogRegisters::new(store.clone(), rtdb_effects::system::monotonic())));
    let keepers = logkeeper_testkit::MemoryKeepers::new(3, 3, LIMITS.quiet_ms());
    let (cell, own) = (CellId::new("cell").unwrap(), PoolId::new("pool").unwrap());
    let tier = rtdb_log::keeper::LogTier::new(
        keepers.port([1; 32], LogNode(1), cell.clone(), own.clone()), Arc::new(logkeeper::MemoryRegisters::new()), rtdb_log::keeper::Placement::Hints(Arc::clone(&directory)), cell, logkeeper_testkit::test_domain(), own,
        LIMITS.quiet_ms(), logkeeper::LogConfig::new(Duration::from_millis(LIMITS.quiet_ms())), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), Arc::new(logkeeper_contract::NoRoots),
    ).unwrap();
    assert_eq!(tier.refresh_keepers().await.unwrap(), live.len(),
        "the live hints of the cell's zones, and no expired hint, stray object, other zone or other cell");
    for hint in &live {
        assert_eq!(logkeeper_net::Discovery::locate(directory.discovery().as_ref(), hint.keeper).await.unwrap(), hint.address);
    }

    store.delete(&hint_members_key("cell", &logkeeper_contract::Zone::new("a").unwrap(), HintBucket::ROOT)).await.unwrap();
    assert_eq!(tier.refresh_keepers().await.unwrap(), live.len() - 1, "a zone whose summary is gone reads as empty: nothing lists it");
}

async fn keeper_logs() -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    let store = RegisterStore::in_memory();
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    logs_for_pool(&keepers, &store, "pool").await
}

async fn logs_for_pool(
    keepers: &logkeeper_testkit::MemoryKeepers, store: &RegisterStore, pool: &str,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    logs_for_pool_with_keys(keepers, store, pool, Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).await
}

async fn logs_for_pool_with_keys(
    keepers: &logkeeper_testkit::MemoryKeepers, store: &RegisterStore, pool: &str, keys: Arc<dyn SegmentKeys>,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    logs_for_pool_with_port(keepers, store, pool, keys, |key, node, cell, pool| {
        keepers.port(key, node, cell, pool)
    }).await
}

async fn logs_for_pool_with_port(
    keepers: &logkeeper_testkit::MemoryKeepers,
    store: &RegisterStore,
    pool: &str,
    keys: Arc<dyn SegmentKeys>,
    port: impl FnOnce(KeyDigest, LogNode, CellId, PoolId) -> Arc<dyn logkeeper::KeeperPort>,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::subject::logkeeper::LogkeeperSubjectCodec).unwrap();
    let identity = certified(&authority, pool).await;
    let store = store.space().clone();
    let me = identity.key().digest();
    let cell = CellId::new("cell").unwrap();
    let port = port(me, LogNode(identity.node().as_uuid().as_u128()), cell, PoolId::new(pool).unwrap());
    let zones = zones(&["z0", "z1", "z2"]);
    let hints = Arc::new(logkeeper::MemoryRegisters::new());
    let now = u64::try_from(rtdb_effects::system::wall().now().as_millis().max(0)).unwrap();
    for member in keepers.members() {
        logkeeper_proto::publish_hint(hints.as_ref(), "cell", &hint(member.keeper.0, member.zone.as_str(), now + 60_000), now, &mut 0).await.unwrap();
    }
    let directory = Arc::new(logkeeper::KeeperDirectory::new(
        hints, CellId::new("cell").unwrap(), zones.names().to_vec(), rtdb_log::keeper::Scale::default().node_buckets, [],
    ).unwrap());
    let keepers_boundary = rtdb_log::keeper::KeeperBoundary::new(port, rtdb_log::keeper::Placement::Hints(directory));
    let logs = super::LogkeeperLogs::over(&identity, &rtdb_keys::StorageDomain::new(logkeeper_testkit::TEST_DOMAIN).unwrap(), keepers_boundary, store, LIMITS,
        rtdb_log::keeper::Scale::default(), keepers.identities(), keys, &rtdb_effects::system::effects()).unwrap();
    assert_eq!(logs.refresh_keepers().await.unwrap(), 6);
    (logs, me)
}

#[tokio::test]
async fn a_node_writes_its_heads_on_the_in_process_keepers_under_its_certificates_key() {
    let (logs, writer_key) = keeper_logs().await;
    let log = logs.of(&Pool::new("pool")).unwrap();
    assert_eq!(log.limits, LIMITS);
    let log = log.database(uuid::Uuid::from_u128(7));
    let born = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, Bytes::from_static(b"empty"))).await.unwrap();
    let (won, writer) = wake_as(&log, born.version).await;
    assert!(matches!(won.value, Head::Hot { writer, .. } if writer == writer_key));
    writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"a"), [0; 32])]).unwrap().await.unwrap();
}

#[tokio::test]
async fn one_node_reads_foreign_segments_in_domain_and_refuses_foreign_birth() {
    let store = RegisterStore::in_memory();
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let keys = Arc::new(logkeeper_testkit::MemorySegmentKeys::new());
    let (writer, _) = logs_for_pool_with_keys(&keepers, &store, "pool", keys.clone()).await;
    let (reader, _) = logs_for_pool_with_keys(&keepers, &store, "other", keys).await;
    let writer = writer.of(&Pool::new("pool")).unwrap().database(uuid::Uuid::from_u128(1));
    let birth = writer.create(Bytes::from_static(b"empty")).await.unwrap();
    let (hot, capability) = wake_as(&writer, birth.version).await;
    capability.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"row"), [0; 32])]).unwrap().await.unwrap();

    let reader = reader.of(&Pool::new("pool")).unwrap();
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
    let pool_log = logs.of(&Pool::new("pool")).unwrap();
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
    use rtdb_log::scoped_head::RecordedCut;

    let store = RegisterStore::in_memory();
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let (logs, _) = logs_for_pool(&keepers, &store, "pool").await;
    let (destination, _) = logs_for_pool(&keepers, &store, "other").await;
    let database = uuid::Uuid::from_u128(7);
    let from = logs.of(&Pool::new("pool")).unwrap().database(database);
    let to = destination.of(&Pool::new("other")).unwrap().database(database);
    let feed_key = FeedKey::new(b"orders-by-region".to_vec()).unwrap();
    let birth = Birth { feed_key: feed_key.clone(), ..Birth::empty(from.db.db, Bytes::from_static(b"empty")) };
    let born = from.heads.birth(&from.db, birth).await.unwrap();
    from.seal(born.version, rtdb_cell::decide::moved_out((to.db.pool.clone(), to.db.db))).await.unwrap();

    let source = from.observe_head().await.unwrap();
    let image = rtdb_cell::decide::moved_in(source.head.value.clone(), rtdb_store::register::Db(database), &Pool::new("pool"), &Pool::new("other")).unwrap();
    let adopted = to.adopt_moved(image, &source, RecordedCut::default(), None, None).await.unwrap();
    assert_eq!(adopted.version.0, source.head.version.0 + 1);

    let raw = logkeeper::Objects::get(
        &LogRegisters::new(logs.hint_registers.clone(), rtdb_effects::system::monotonic()), &logkeeper::head_key(&to.db),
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
    let port: Arc<dyn KeeperPort> = keepers.port([7; 32], LogNode(identity.node().as_uuid().as_u128()), cell, PoolId::new("pool").unwrap());
    let directory = directory_over(Arc::new(logkeeper::MemoryRegisters::new()));
    let boundary = rtdb_log::keeper::KeeperBoundary::new(port, rtdb_log::keeper::Placement::Hints(directory));
    let refused = super::LogkeeperLogs::over(&identity, &rtdb_keys::StorageDomain::new(logkeeper_testkit::TEST_DOMAIN).unwrap(), boundary, RegisterStore::in_memory().space().clone(), LIMITS, rtdb_log::keeper::Scale::default(), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), &rtdb_effects::system::effects()).err().unwrap();
    assert_eq!(refused.code, crate::errors::WRITER_KEY_MISMATCH);
}

#[tokio::test]
async fn pool_feed_refuses_a_roll_with_a_different_predecessor_roster() {
    use rtdb_cell::pool_feed::{IncompleteHistory, PoolFeedVerifier};
    use logkeeper_contract::Predecessor;

    let world = logkeeper_testkit::MemoryLog::world(Duration::from_millis(100));
    let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
    let scope = logkeeper_contract::Scope { cell: CellId::new("c").unwrap(), pool: PoolId::new("pool").unwrap() };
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
    members[0].zone = logkeeper_contract::Zone::new("wrong-zone").unwrap();
    assert!(matches!(verifier.links_head(Some(previous.value), None, &Head::hot(genesis), false),
        Err(IncompleteHistory)));
}
