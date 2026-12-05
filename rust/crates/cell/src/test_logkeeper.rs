use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{CellId, Head, KeyDigest, Lsn, NodeId as LogNode, Next, Record, Refusal, RootBasis, WriteError};
use rtdb_store::directory::{Pool, RegisterObjects};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_log::{LogId, LogLimits};
use rtdb_testkit::cell::wake_as;

use crate::{PoolLogs, pool_id};

impl logkeeper_proto::Objects for crate::HeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> logkeeper_contract::BoxFuture<'a, Result<Option<(Bytes, logkeeper_proto::Tag)>, logkeeper_proto::RegisterError>> {
        logkeeper::RegisterStore::get(self, key)
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: logkeeper_proto::Condition)
        -> logkeeper_contract::BoxFuture<'a, Result<logkeeper_proto::Tag, logkeeper_proto::RegisterError>>
    {
        logkeeper::RegisterStore::put(self, key, bytes, condition)
    }
}

#[tokio::test]
async fn logkeepers_head_registers_are_compare_and_set_on_the_nodes_store() {
    use logkeeper::{Condition, RegisterError, RegisterStore};
    let heads = crate::HeadRegisters(RegisterObjects::new(Arc::new(MemoryStore::default())));
    let key = "head/pool/0a/00000000000000000000000000000007";
    assert_eq!(heads.get(key).await, Ok(None));
    let first = heads.put(key, Bytes::from_static(b"cold"), Condition::Absent).await.unwrap();
    assert_eq!(heads.put(key, Bytes::from_static(b"again"), Condition::Absent).await, Err(RegisterError::Lost), "create-only");
    let second = heads.put(key, Bytes::from_static(b"hot"), Condition::Matches(first.clone())).await.unwrap();
    assert_eq!(heads.put(key, Bytes::from_static(b"stale"), Condition::Matches(first)).await, Err(RegisterError::Lost));
    assert_eq!(heads.get(key).await, Ok(Some((Bytes::from_static(b"hot"), second))));
}

const LIMITS: LogLimits = LogLimits { quiet_ms: 1000, quota_bytes: 1 << 30, max_record_bytes: 1 << 20, db_log: LogId(9) };

async fn certified(authority: &Arc<rtdb_testkit::identity::FakeAuthority>) -> rtdb_identity::NodeIdentity {
    let subject = rtdb_identity::Subject {
        node: rtdb_identity::NodeId(uuid::Uuid::new_v4()),
        scope: rtdb_identity::Scope::new("cell", "pool").unwrap(),
    };
    rtdb_identity::NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
}

fn zones(names: &[&str]) -> crate::Zones {
    crate::keeper_zones(names.iter().map(|name| (*name).to_owned())).unwrap()
}

/// The cell's keeper directory over `hints`, and the one discovery it teaches.
fn directory_over(hints: Arc<dyn logkeeper::HintStore>) -> Arc<logkeeper::KeeperDirectory> {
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
    let store = Arc::new(MemoryStore::default());
    let objects = crate::HeadRegisters(RegisterObjects::new(store.clone()));
    let now = u64::try_from(rtdb_identity::Clock::unix_millis(&rtdb_identity::SystemClock)).unwrap();
    let far = now + 60_000;
    let live = [hint(1, "a", far), hint(2, "b", far), hint(3, "c", far)];
    for hint in live.iter().chain([&hint(4, "c", 1), &hint(5, "d", far)]) {
        logkeeper_proto::publish_hint(&objects, "cell", hint, now, &mut 0).await.unwrap();
    }
    logkeeper_proto::publish_hint(&objects, "other", &hint(9, "a", far), now, &mut 0).await.unwrap();
    RegisterObjects::new(store.clone()).put_if("hint/cell/a/b/stray", bytes::Bytes::from_static(b"not a hint"), rtdb_store::Condition::Absent).await.unwrap();

    let directory = directory_over(Arc::new(crate::HintRegisters(RegisterObjects::new(store.clone()))));
    let keepers = logkeeper_testkit::MemoryKeepers::new(3, 3, LIMITS.quiet_ms);
    let (cell, own) = (CellId::new("cell").unwrap(), pool_id(&Pool::new("pool")).unwrap());
    let tier = rtdb_log::keeper::LogTier::new(
        keepers.port([1; 32], LogNode(1), cell.clone(), own.clone()), Arc::new(logkeeper::MemoryRegisters::new()), rtdb_log::keeper::Placement::Hints(Arc::clone(&directory)), cell,
        LIMITS.quiet_ms, logkeeper::LogConfig::new(Duration::from_millis(LIMITS.quiet_ms)), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), Arc::new(logkeeper_contract::NoRoots),
    ).unwrap();
    assert_eq!(tier.refresh_keepers(&own).await.unwrap(), live.len(),
        "the live hints of the cell's zones, and no expired hint, stray object, other zone or other cell");
    for hint in &live {
        assert_eq!(logkeeper_net::Discovery::locate(directory.discovery().as_ref(), hint.keeper).await.unwrap(), hint.address);
    }

    store.delete(&hint_members_key("cell", &logkeeper_contract::Zone::new("a").unwrap(), HintBucket::ROOT)).await.unwrap();
    assert_eq!(tier.refresh_keepers(&own).await.unwrap(), live.len() - 1, "a zone whose summary is gone reads as empty: nothing lists it");
}

#[test]
fn a_node_on_keeper_hints_without_its_cells_zones_is_refused() {
    let refused = |names: &[&str]| crate::keeper_zones(names.iter().map(|name| (*name).to_owned())).unwrap_err().code;
    assert_eq!(refused(&[]), crate::NO_KEEPER_ZONES);
    assert_eq!(refused(&["a", ""]), crate::NO_KEEPER_ZONES, "an unnamed zone");
}

async fn keeper_logs() -> (Arc<crate::LogkeeperLogs>, KeyDigest) {
    use logkeeper::KeeperPort;
    use logkeeper_testkit::MemoryKeepers;
    let authority = rtdb_testkit::identity::FakeAuthority::new(Arc::new(rtdb_identity::SystemClock), Duration::from_secs(3600)).unwrap();
    let identity = certified(&authority).await;
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms);
    let store = Arc::new(MemoryStore::default());
    let me = identity.key().digest();
    let cell = CellId::new("cell").unwrap();
    let port: Arc<dyn KeeperPort> = keepers.port(me, LogNode(identity.node().0.as_u128()), cell, pool_id(&Pool::new("pool")).unwrap());
    let zones = zones(&["z0", "z1", "z2"]);
    let hints = Arc::new(logkeeper_testkit::MemoryHints::new());
    let now = u64::try_from(rtdb_identity::Clock::unix_millis(&rtdb_identity::SystemClock)).unwrap();
    for member in keepers.members() {
        hints.join("cell", &hint(member.keeper.0, member.zone.as_str(), now + 60_000), now).await.unwrap();
    }
    let directory = Arc::new(logkeeper::KeeperDirectory::new(
        hints, CellId::new("cell").unwrap(), zones.names().to_vec(), rtdb_log::keeper::Scale::default().node_buckets, [],
    ).unwrap());
    let transport = rtdb_log::keeper::connect(&identity, directory.discovery().clone()).unwrap();
    let logs = crate::LogkeeperLogs::over(&identity, transport, directory, zones, port, store, LIMITS,
        rtdb_log::keeper::Scale::default(), keepers.identities(), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
    assert_eq!(logs.refresh_keepers().await.unwrap(), 6);
    (logs, me)
}

#[tokio::test]
async fn a_node_writes_its_heads_on_the_in_process_keepers_under_its_certificates_key() {
    let (logs, writer_key) = keeper_logs().await;
    let log = logs.of(&Pool::new("pool")).unwrap();
    assert_eq!(log.limits, Some(LIMITS));
    let log = log.database(uuid::Uuid::from_u128(7));
    let born = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, Bytes::from_static(b"empty"))).await.unwrap();
    let (won, writer) = wake_as(&log, born.version).await;
    assert!(matches!(won.value, Head::Hot { writer, .. } if writer == writer_key));
    writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"a"), [0; 32])]).await.unwrap();
}

#[tokio::test]
async fn the_pool_log_uses_the_shared_parent_root_cache_for_fork_adoption() {
    let (logs, _) = keeper_logs().await;
    let pool_log = logs.of(&Pool::new("pool")).unwrap();
    let roots = logs.parent_roots();
    let parent = pool_log.database(uuid::Uuid::from_u128(7));
    let child = pool_log.database(uuid::Uuid::from_u128(8));
    // The parent writes one record and parks on the checkpoint its fence certifies.
    let born = parent.heads.birth(&parent.db, logkeeper_contract::Birth::empty(parent.db.db, Bytes::from_static(b"empty"))).await.unwrap();
    let (woken, writer) = wake_as(&parent, born.version).await;
    let segment = woken.value.segment().unwrap();
    writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"a"), [0; 32])]).await.unwrap();
    let (end, chain, _) = parent.maintenance.fence(&segment).await.unwrap().check(&segment, parent.verifier.as_ref()).unwrap();
    let root = Bytes::from_static(b"parent root");
    let parked = parent.heads.seal(&parent.db, woken.version, Next::Park { root, through: end, chain, last_masking: Lsn(0) })
        .await.unwrap().into_head();
    let checkpoint = parked.value.checkpoint().cloned().expect("a park from Hot carries a checkpoint");
    let basis = RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: checkpoint.through };
    let adopt = || child.adopt_fork(Bytes::from_static(b"child root"), basis.clone());

    assert_eq!(adopt().await.unwrap_err(), WriteError::Definite(Refusal::RootUnavailable), "the parent's root is fetched to check the basis");
    assert_eq!(child.head().await.unwrap_err(), Refusal::NotFound);
    roots.remember(parent.db.clone(), &parked.value, parent.verifier.as_ref());

    let born = adopt().await.unwrap();
    let (woken, _writer) = wake_as(&child, born.version).await;
    assert_eq!(woken.value.segment().unwrap().genesis.base, Lsn(checkpoint.through.0 + 1));
}

#[tokio::test]
async fn pool_adoption_keeps_the_feed_key_and_advances_the_source_version() {
    use logkeeper_contract::{Birth, FeedKey};
    use rtdb_log::scoped_head::RecordedCut;

    let (logs, _) = keeper_logs().await;
    let database = uuid::Uuid::from_u128(7);
    let from = logs.of(&Pool::new("pool")).unwrap().database(database);
    let to = logs.of(&Pool::new("other")).unwrap().database(database);
    let feed_key = FeedKey::new(b"orders-by-region".to_vec()).unwrap();
    let birth = Birth { feed_key: feed_key.clone(), ..Birth::empty(from.db.db, Bytes::from_static(b"empty")) };
    let born = from.heads.birth(&from.db, birth).await.unwrap();
    from.seal(born.version, crate::decide::moved_out((to.db.pool.clone(), to.db.db))).await.unwrap();

    let source = from.observe_head().await.unwrap();
    let image = crate::decide::moved_in(source.head.value.clone(), rtdb_store::directory::Db(database), &Pool::new("pool"), &Pool::new("other")).unwrap();
    let adopted = to.adopt_moved(image, &source, RecordedCut::default(), None).await.unwrap();
    assert_eq!(adopted.version.0, source.head.version.0 + 1);

    let raw = logkeeper::RegisterStore::get(
        &crate::HeadRegisters(logs.hint_registers.clone()), &logkeeper::head_key(&to.db),
    ).await.unwrap().unwrap().0;
    assert_eq!(rtdb_log::scoped_head::decode_head_record(&raw).unwrap().feed_key, feed_key);
}

#[tokio::test]
async fn a_node_whose_keeper_transport_names_another_key_is_refused_at_startup() {
    use logkeeper::KeeperPort;
    use logkeeper_testkit::MemoryKeepers;
    let authority = rtdb_testkit::identity::FakeAuthority::new(Arc::new(rtdb_identity::SystemClock), Duration::from_secs(3600)).unwrap();
    let identity = certified(&authority).await;
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms);
    let cell = CellId::new("cell").unwrap();
    let port: Arc<dyn KeeperPort> = keepers.port([7; 32], LogNode(identity.node().0.as_u128()), cell, pool_id(&Pool::new("pool")).unwrap());
    let directory = directory_over(Arc::new(logkeeper_testkit::MemoryHints::new()));
    let transport = rtdb_log::keeper::connect(&identity, directory.discovery().clone()).unwrap();
    let refused = crate::LogkeeperLogs::over(&identity, transport, directory, zones(&["a", "b", "c"]), port, Arc::new(MemoryStore::default()), LIMITS, rtdb_log::keeper::Scale::default(), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).err().unwrap();
    assert_eq!(refused.code, crate::WRITER_KEY_MISMATCH);
}

#[tokio::test]
async fn the_keepers_transport_presents_the_node_certificates_key() {
    let authority = rtdb_testkit::identity::FakeAuthority::new(Arc::new(rtdb_identity::SystemClock), Duration::from_secs(3600)).unwrap();
    let identity = certified(&authority).await;
    let logs = crate::LogkeeperLogs::connect(&identity, Arc::new(MemoryStore::default()), LIMITS, rtdb_log::keeper::Scale::default(), zones(&["a", "b", "c"]), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).await.unwrap();
    assert_eq!(logs.of(&Pool::new("pool")).unwrap().limits, Some(LIMITS));
    assert_eq!(logs.refresh_keepers().await.unwrap(), 0, "a cell whose keepers advertise nothing yet has none to place on");
    logs.renew(&identity).unwrap();
}


#[tokio::test]
async fn pool_watch_membership_reuses_a_bucket_version_until_refresh_and_filters_expired_hints() {
    use logkeeper_proto::{BucketMembers, BucketSummary, HintBucket, hint_members_key};
    use rtdb_store::directory::RegisterObjects;

    let store = RegisterObjects::new(Arc::new(MemoryStore::default()));
    let membership = crate::pool_watch::KeeperMembership::default();
    let zones = zones(&["a"]);
    let discovery = logkeeper::HintDiscovery::new([], logkeeper::MemberLookup::new(
        Arc::new(crate::HintRegisters(store.clone())), CellId::new("cell").unwrap(), zones.names().to_vec(),
    ));
    let key = hint_members_key("cell", &logkeeper_contract::Zone::new("a").unwrap(), HintBucket::ROOT);
    let initial = BucketSummary::Leaf(BucketMembers { hints: vec![hint(1, "a", 9000), hint(2, "a", 70000)] });
    let tag = store.put_if(&key, initial.bytes(), rtdb_store::Condition::Absent).await.unwrap().applied().unwrap();
    let ids = membership.live(&store, &discovery, "cell", &zones, 0).await.unwrap();
    assert_eq!(ids, vec![logkeeper_contract::KeeperId(1), logkeeper_contract::KeeperId(2)]);

    let new = BucketSummary::Leaf(BucketMembers { hints: vec![hint(3, "a", 70000)] });
    store.put_if(&key, new.bytes(), rtdb_store::Condition::Matches(tag)).await.unwrap();
    let ids = membership.live(&store, &discovery, "cell", &zones, 9000).await.unwrap();
    assert_eq!(ids, vec![logkeeper_contract::KeeperId(2)]);

    let ids = membership.live(&store, &discovery, "cell", &zones, 10000).await.unwrap();
    assert_eq!(ids, vec![logkeeper_contract::KeeperId(3)]);
}
