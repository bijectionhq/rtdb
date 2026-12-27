use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{ClusterId, GroupId, Head, KeyDigest, LogRef, Lsn, Next, NodeId as LogNode, Record, Refusal, WriteError};
use logkeeper_net::Discovery;
use logkeeper_proto::{Bucket as _, Objects as _};
use logkeeper_proto::{Admission, HintState, KeeperHint, NamedBuckets, index_hint, provision_zone};
use rtdb_store::register::{Pool, RegisterStore};
use rtdb_log::{CellLimits, memory::named};

pub(super) async fn wake_as(
    log: &rtdb_log::DatabaseLog,
    expected: logkeeper_contract::HeadVersion,
) -> (logkeeper_contract::Versioned<Head>, Box<dyn logkeeper_contract::Writer>) {
    match log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.log_ref(), expected, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap() {
        logkeeper_contract::Sealed::Hot { head, writer } => (head, writer),
        logkeeper_contract::Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
    }
}

use super::*;
use crate::recovery_key_bucket::RecoveryKeyBucket;

mod owner_feed;

pub(super) const LIMITS: CellLimits = CellLimits::from_quiet_ms(1000, 1 << 30, 1 << 20);




#[tokio::test]
async fn segment_key_listing_authenticates_the_wrapping_group_across_moves() {
    use keyhome::{Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_proto::Condition;
    use logkeeper_contract::{HeadVersion, LogId, SegmentId, SegmentKeyError};

    let primary = Arc::new(MemoryKeyBucket::new("primary"));
    let secondary = Arc::new(MemoryKeyBucket::new("secondary"));
    let home = Arc::new(KeyHome::open("domain", primary.clone(), secondary.clone(), keyhome::KeyRuntime::host()).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()));
    let keys = keyhome::SegmentKeys::new(home.clone(), kms.clone());
    let source = LogRef { cluster: ClusterId::new("cell").unwrap(), owner: logkeeper_testkit::test_group("source"), log: LogId(1) };
    let target = LogRef { owner: logkeeper_testkit::test_group("target"), ..source.clone() };
    let foreign = LogRef {
        owner: logkeeper_testkit::group_in(logkeeper_contract::ScopeId::new("other-domain").unwrap(), "source"),
        ..source.clone()
    };
    let first = SegmentId(1);
    let next = SegmentId(2);
    let source_key = Key32::new([2; 32]);
    keys.create(&source, first, HeadVersion(1), &source_key).await.unwrap();
    keys.create(&target, next, HeadVersion(3), &Key32::new([3; 32])).await.unwrap();
    let mut listed = keys.list(source.log).await.unwrap();
    listed.sort_by_key(|key| key.segment.0);
    assert_eq!(listed.into_iter().map(|key| (key.segment, key.owner, key.expected)).collect::<Vec<_>>(),
        vec![(first, source.owner.clone(), HeadVersion(1)), (next, target.owner.clone(), HeadVersion(3))]);
    assert_eq!(keys.get(&source, first).await.unwrap().key.as_bytes(), source_key.as_bytes());
    assert!(matches!(keys.get(&target, first).await, Err(SegmentKeyError::Corrupt(_))));
    assert!(matches!(keys.get(&foreign, first).await, Err(SegmentKeyError::Invalid(_))));

    let path = logkeeper_proto::segment_key_path(source.log, first);
    let stored = home.read(&path).await.unwrap().unwrap();
    let mut legacy = stored.payload().to_vec();
    assert_eq!(legacy[0], 5);
    legacy[0] = 4;
    assert!(matches!(home.commit(&path, keyhome::Change::Replace { base: &stored, payload: &legacy }).await,
        Err(keyhome::Error::Invalid(_))));
    // Only the test's backing bucket can install the malformed envelope.
    home.commit("fixture", keyhome::Change::Create(&legacy)).await.unwrap();
    let prefix = logkeeper_proto::key_home_prefix(home.scope());
    let body = primary.get(&format!("{prefix}fixture")).await.unwrap().unwrap().0;
    let object = logkeeper_proto::segment_key_object(&source.owner.scope, source.log, first);
    let tag = primary.get(&object).await.unwrap().unwrap().1;
    primary.put_if(&object, body, Condition::Matches(tag)).await.unwrap();
    let reopened = keyhome::SegmentKeys::new(home, kms);
    assert!(matches!(reopened.segment_key(source.owner.group.as_str(), source.log, first).await,
        Err(keyhome::Error::Unsupported(_))));
}

#[tokio::test]
async fn segment_key_reconciliation_waits_for_the_recovery_tombstone() {
    use keyhome::{Change, Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_contract::{HeadVersion, LogId, SegmentId};

    let serving = Arc::new(MemoryKeyBucket::new("serving"));
    let recovery = Arc::new(RecoveryKeyBucket {
        inner: MemoryKeyBucket::new("recovery"), faults: Default::default(),
    });
    let home = Arc::new(KeyHome::open(logkeeper_testkit::TEST_SCOPE, serving.clone(), recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()));
    let keys = keyhome::SegmentKeys::new(home.clone(), kms.clone());
    let log = LogRef { cluster: ClusterId::new("cell").unwrap(), owner: logkeeper_testkit::test_group("old"), log: LogId(1) };
    let segment = SegmentId(2);
    keys.create(&log, segment, HeadVersion(1), &Key32::new([2; 32])).await.unwrap();
    let path = logkeeper_proto::segment_key_path(log.log, segment);
    let stored = logkeeper_proto::segment_key_object(&log.owner.scope, log.log, segment);
    let live = recovery.get(&stored).await.unwrap().unwrap().0;

    recovery.faults.lock().insert(stored.clone(), Default::default());
    assert!(matches!(home.commit(&path, Change::Retire).await, Err(keyhome::Error::Invalid(_))));
    assert!(matches!(keys.delete(&logkeeper_testkit::dead_key(&log, segment)).await,
        Err(logkeeper_contract::SegmentKeyError::Unavailable(_))));
    assert!(matches!(home.read(&path).await, Err(keyhome::Error::Punctured)));
    let inventory = keys.retirement_inventory(&log.owner.scope).unwrap().unwrap();
    let error = keys.follow_retirement(&log.owner.scope, log.log, segment).await.unwrap_err();
    assert_eq!(retirement_error(error), rtdb_log::log_error(Refusal::Busy));
    assert_eq!(inventory.unretired_page(log.log, None, 1).await.unwrap().segments, vec![segment]);
    assert_eq!(recovery.get(&stored).await.unwrap().unwrap().0, live);

    let (lose, mut lost) = tokio::sync::oneshot::channel();
    {
        let mut faults = recovery.faults.lock();
        let writes = faults.get_mut(&stored).unwrap();
        assert!(writes.busy > 0 && writes.busy == writes.polled && writes.stored == 0);
        writes.lose_reply = Some(lose);
        writes.available = true;
    }
    assert!(keys.follow_retirement(&log.owner.scope, log.log, segment).await.unwrap());
    assert!(inventory.unretired_page(log.log, None, 1).await.unwrap().segments.is_empty());
    lost.try_recv().unwrap();
    assert_eq!(recovery.faults.lock()[&stored].stored, 1);
    assert_ne!(recovery.get(&stored).await.unwrap().unwrap().0, live);

    // Lose the answer before the journal CAS. A new process has neither
    // a local puncture nor the original wrapping group in its request.
    let restarted = Arc::new(KeyHome::open(logkeeper_testkit::TEST_SCOPE, serving, recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap());
    let retry = keyhome::SegmentKeys::new(restarted, kms);
    recovery.faults.lock().insert(stored.clone(), Default::default());
    assert!(!retry.follow_retirement(&log.owner.scope, LogId(99), segment).await.unwrap());
    assert!(!retry.follow_retirement(&log.owner.scope, log.log, SegmentId(3)).await.unwrap());
    assert!(retry.follow_retirement(&log.owner.scope, log.log, segment).await.unwrap());
}

#[tokio::test]
async fn segment_key_reconciliation_requires_the_exact_tombstone_even_when_the_kek_is_punctured() {
    use keyhome::{Change, Key32, KeyHome, MemoryKeyBucket, MemoryKms};
    use logkeeper_contract::{HeadVersion, LogId, SegmentId, SegmentKeyError};

    let serving = Arc::new(MemoryKeyBucket::new("serving"));
    let recovery = Arc::new(MemoryKeyBucket::new("recovery"));
    let home = Arc::new(KeyHome::open(logkeeper_testkit::TEST_SCOPE, serving.clone(), recovery, keyhome::KeyRuntime::host()).await.unwrap());
    let kms = Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()));
    let keys = keyhome::SegmentKeys::new(home.clone(), kms.clone());
    let log = LogRef { cluster: ClusterId::new("cell").unwrap(), owner: logkeeper_testkit::test_group("old"), log: LogId(1) };
    let segment = SegmentId(2);
    keys.create(&log, segment, HeadVersion(1), &Key32::new([2; 32])).await.unwrap();
    // Inject physical loss of the group key. Ordinary callers cannot retire a KEK.
    home.commit("fixture", Change::Retire).await.unwrap();
    let prefix = logkeeper_proto::key_home_prefix(home.scope());
    let marker = serving.get(&format!("{prefix}fixture")).await.unwrap().unwrap().0;
    let object = format!("{prefix}kek/old");
    let tag = serving.get(&object).await.unwrap().unwrap().1;
    serving.put_if(&object, marker, logkeeper_proto::Condition::Matches(tag)).await.unwrap();
    let reopened = keyhome::SegmentKeys::new(home.clone(), kms);
    assert!(matches!(reopened.get(&log, segment).await,
        Err(SegmentKeyError::Corrupt(message)) if message.contains("missing group KEK")));

    let inventory = keys.retirement_inventory(&log.owner.scope).unwrap().unwrap();
    assert!(!reopened.follow_retirement(&log.owner.scope, log.log, segment).await.unwrap());
    assert!(!reopened.follow_retirement(&log.owner.scope, log.log, SegmentId(3)).await.unwrap());
    assert_eq!(inventory.unretired_page(log.log, None, 1).await.unwrap().segments, vec![segment]);
}

pub(super) async fn test_key_home() -> Arc<keyhome::KeyHome> {
    Arc::new(keyhome::KeyHome::open(
        logkeeper_testkit::TEST_SCOPE,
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
    rtdb_identity::NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
}

#[tokio::test]
async fn control_and_ingress_certificates_name_no_keeper_client() {
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::entropy().as_ref(),
        rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper(),
    ).unwrap();
    let domain = rtdb_domain::storage_domain::StorageDomain::new("local").unwrap();
    for pool in [rtdb_identity::CONTROL_POOL, rtdb_identity::INGRESS_POOL] {
        let identity = certified(&authority, pool).await;
        assert!(super::placement(&identity, &domain).is_err());
        assert!(logkeeper_net::caller(identity.certificate().chain().first().unwrap()).is_err());
    }
    let member = certified(&authority, "orders").await;
    let (cell, pool) = super::placement(&member, &domain).unwrap();
    let caller = logkeeper_net::caller(member.certificate().chain().first().unwrap()).unwrap();
    assert_eq!(caller.cluster, log_address::cluster(&cell));
    assert_eq!(caller.role, logkeeper_contract::Role::Writer(log_address::group_id(&pool)));
}

/// The cell's keeper directory over `hints`, and the one discovery it teaches.
fn directory_over(hints: Arc<dyn logkeeper::Objects>, names: impl IntoIterator<Item = String>) -> Arc<logkeeper::KeeperDirectory> {
    let zones = rtdb_log::keeper::Zones::new(names).unwrap();
    Arc::new(logkeeper::KeeperDirectory::new(
        rtdb_effects::system::wall(), hints, ClusterId::new("cell").unwrap(), zones.names().to_vec(),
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
    let own = named("cell", "pool");
    let tier = rtdb_log::keeper::LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], LogNode(1), log_address::cluster(&own.cell), log_address::group_id(&own.pool)), rtdb_log::keeper::Placement::Hints(Arc::clone(&directory))),
        Arc::new(logkeeper::MemoryRegisters::new()), own.cell, own.pool,
        LIMITS.quiet_ms(), logkeeper::LogConfig::new(Duration::from_millis(LIMITS.quiet_ms())), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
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
    let own = named("cell", "pool");
    let tier = rtdb_log::keeper::LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], LogNode(1), log_address::cluster(&own.cell), log_address::group_id(&own.pool)), rtdb_log::keeper::Placement::Hints(Arc::clone(&directory))),
        Arc::new(logkeeper::MemoryRegisters::new()), own.cell, own.pool,
        LIMITS.quiet_ms(), logkeeper::LogConfig::new(Duration::from_millis(LIMITS.quiet_ms())), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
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
    logs_for_pool_with_port(keepers, store, pool, keys, |key, node, cluster, group| {
        keepers.port(key, node, cluster, group)
    }).await
}

async fn logs_for_pool_with_port(
    keepers: &logkeeper_testkit::MemoryKeepers,
    store: &Arc<logkeeper::MemoryRegisters>,
    pool: &str,
    keys: Arc<dyn SegmentKeys>,
    port: impl FnOnce(KeyDigest, LogNode, ClusterId, GroupId) -> Arc<dyn logkeeper::KeeperPort>,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    let records = rtdb_cell_registers::records::ControlRecords::on(RegisterStore::in_memory());
    logs_of_node(keepers, store, pool, keys, records, port).await
}

/// Two nodes of the pool `pool` over the same head registers, keepers, control records and key home.
pub(super) async fn two_nodes(
    keepers: &logkeeper_testkit::MemoryKeepers, home: &Arc<keyhome::KeyHome>, records: &rtdb_cell_registers::records::ControlRecords,
) -> [Arc<super::LogkeeperLogs>; 2] {
    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([1; 32]), rtdb_effects::system::entropy()));
    let keys: Arc<dyn SegmentKeys> = Arc::new(keyhome::SegmentKeys::new(Arc::clone(home), kms));
    let node = || async {
        logs_of_node(keepers, &store, "pool", Arc::clone(&keys), records.clone(), |key, node, cluster, group| {
            keepers.port(key, node, cluster, group)
        }).await.0
    };
    [node().await, node().await]
}

async fn logs_of_node(
    keepers: &logkeeper_testkit::MemoryKeepers,
    store: &Arc<logkeeper::MemoryRegisters>,
    pool: &str,
    keys: Arc<dyn SegmentKeys>,
    records: rtdb_cell_registers::records::ControlRecords,
    port: impl FnOnce(KeyDigest, LogNode, ClusterId, GroupId) -> Arc<dyn logkeeper::KeeperPort>,
) -> (Arc<super::LogkeeperLogs>, KeyDigest) {
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
    let identity = certified(&authority, pool).await;
    let me = identity.key().digest();
    let port = port(
        me, LogNode(identity.node().as_uuid().as_u128()), ClusterId::new("cell").unwrap(), logkeeper_testkit::test_group(pool),
    );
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
    let logs = super::LogkeeperLogs::over(&identity, &rtdb_domain::storage_domain::StorageDomain::new(logkeeper_testkit::TEST_SCOPE).unwrap(), keepers_boundary, store.clone(), records, LIMITS,
        rtdb_log::keeper::Scale::default(), keepers.identities(), keys, None, None, &rtdb_frame_evidence::frame_facts::AlignedFacts,
        &rtdb_effects::system::effects(), None).unwrap();
    assert_eq!(logs.refresh_keepers().await.unwrap(), 6);
    (logs, me)
}

#[tokio::test]
async fn maintenance_start_finds_primary_retirement_without_a_head_or_provisioned_cursor() {
    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let keys = Arc::new(logkeeper_testkit::MemorySegmentKeys::new());
    let log = LogRef {
        cluster: ClusterId::new("cell").unwrap(),
        owner: logkeeper_testkit::test_group("pool"),
        log: logkeeper_contract::LogId(7),
    };
    let id = logkeeper_contract::SegmentId(42);
    keys.mark_unsettled_retirement(&log, id);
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
    let born = log.create(Bytes::from_static(b"empty")).await.unwrap();
    let (won, writer) = wake_as(&log, born.version).await;
    assert!(matches!(won.value, Head::Open { writer, .. } if writer == writer_key));
    writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"a"), [0; 32])]).unwrap().await.unwrap();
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
    capability.send(Lsn(1), vec![Record::new(Bytes::from_static(b"row"), [0; 32])]).unwrap().await.unwrap();

    reader.records.bind_pool_domain(&Pool::new("pool"), &rtdb_identity::issuer_records::StorageBinding::in_memory(logkeeper_testkit::TEST_SCOPE)).await.unwrap();
    let reader = reader.of(&Pool::new("pool")).await.unwrap();
    let foreign = reader.database(writer.database());
    let segment = hot.value.segment().unwrap();
    let page = foreign.segments().read(&segment, Lsn(1), 1).await.unwrap();
    assert_eq!(page.records[0].1.bytes, Bytes::from_static(b"row"));
    let unused = reader.database(uuid::Uuid::from_u128(2));
    assert_eq!(unused.create(Bytes::from_static(b"empty")).await, Err(WriteError::Definite(Refusal::NotInScope)));
}

#[tokio::test]
async fn a_fork_child_is_born_with_its_deadline_roots_and_its_log_starts_at_position_one() {
    use rtdb_fold_persisted::durable_roots::{ColdRoot, ForkCut, ForkRoot};

    let (logs, _) = keeper_logs().await;
    let child = logs.of(&Pool::new("pool")).await.unwrap().database(uuid::Uuid::from_u128(8));
    let deadlines = rtdb_history::row_deadline::RowDeadlineRoots { slots: Some([73; 32]), fired: None };
    let root = ColdRoot::Fork(ForkRoot {
        parent: uuid::Uuid::from_u128(7), at: 5, frontier: rtdb_value::coord::Version(5), root: [7; 32], cut: ForkCut::Head,
        depth: 1, window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
        birth_time: rtdb_value::timestamp::Timestamp(42), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
        filtered: None, shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None,
    }).encode().unwrap();
    let born = child.create_with_deadlines(root.clone(), deadlines).await.unwrap();
    assert_eq!(child.head().await.unwrap(), born, "the receipt of the birth includes the inherited deadline roots");
    assert_eq!(child.read_row_deadline_head(&born).await.unwrap(), rtdb_log::deadline::RowDeadlineHead::Open(deadlines));
    let (woken, _writer) = wake_as(&child, born.version).await;
    let genesis = woken.value.segment().unwrap().genesis;
    assert_eq!(genesis.base, Lsn(1), "the positions of the parent stay in its own log");
    assert_eq!(genesis.predecessor, logkeeper_contract::Predecessor::Empty {
        opaque_root_digest: logkeeper_contract::root_digest(&root),
    });
}

#[tokio::test]
async fn pool_adoption_keeps_the_feed_key_and_advances_the_source_version() {
    use logkeeper_contract::FeedKey;

    let store = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let (logs, _) = logs_for_pool(&keepers, &store, "pool").await;
    let (destination, _) = logs_for_pool(&keepers, &store, "other").await;
    let database = uuid::Uuid::from_u128(7);
    let from = logs.of(&Pool::new("pool")).await.unwrap().database(database);
    let to = destination.of(&Pool::new("other")).await.unwrap().database(database);
    let feed_key = FeedKey::new(b"orders-by-region".to_vec()).unwrap();
    let born = from.create_with_feed_key(
        Bytes::from_static(b"empty"), rtdb_history::row_deadline::RowDeadlineRoots::default(), feed_key.clone(),
    ).await.unwrap();
    let id = uuid::Uuid::from_u128(8);
    let initial = from.observe_head().await.unwrap();
    assert_eq!(initial.head, born);
    let fenced = from.fence_parked_for_move(&initial, id, Bytes::from_static(b"move")).await.unwrap();
    assert_eq!(fenced.version.0, born.version.0 + 1);
    let source = from.observe_head().await.unwrap();
    assert_eq!(source.head, fenced);
    let adopted = to.adopt_move_at(&source, id).await.unwrap().into_head();
    assert_eq!(adopted.version.0, fenced.version.0 + 1);
    assert_eq!(logkeeper::locator::head_key(&from.log_ref()), logkeeper::locator::head_key(&to.log_ref()));
    assert_eq!(logkeeper::locator::head_prefix(&to.log_ref().owner.scope), "head/domain/");
    assert_eq!(from.head().await.unwrap(), adopted);
    assert!(matches!(from.create(Bytes::new()).await, Err(logkeeper_contract::WriteError::Definite(Refusal::Exists))));
    let mut foreign = to.log_ref();
    foreign.owner.scope = logkeeper_contract::ScopeId::new("other-domain").unwrap();
    assert_eq!(to.head_reads().head(&foreign).await, Err(Refusal::NotInScope));

    let raw = logkeeper::Objects::get(
        logs.head_objects.as_ref(), &logkeeper::locator::head_key(&to.log_ref()),
    ).await.unwrap().unwrap().0;
    assert_eq!(rtdb_log::scoped_head::decode_head_record(&raw).unwrap().feed_key, feed_key);
}

#[tokio::test]
async fn a_node_whose_keeper_transport_names_another_key_is_refused_at_startup() {
    use logkeeper::KeeperPort;
    use logkeeper_testkit::MemoryKeepers;
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
    let identity = certified(&authority, "pool").await;
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let port: Arc<dyn KeeperPort> = keepers.port(
        [7; 32], LogNode(identity.node().as_uuid().as_u128()), ClusterId::new("cell").unwrap(), logkeeper_testkit::test_group("pool"),
    );
    let directory = directory_over(Arc::new(logkeeper::MemoryRegisters::new()), ["euw1-az1", "euw1-az2", "euw1-az3"].map(str::to_owned));
    let boundary = rtdb_log::keeper::KeeperBoundary::standard(port, rtdb_log::keeper::Placement::Hints(directory));
    let refused = super::LogkeeperLogs::over(&identity, &rtdb_domain::storage_domain::StorageDomain::new(logkeeper_testkit::TEST_SCOPE).unwrap(), boundary, Arc::new(logkeeper::MemoryRegisters::new()), rtdb_cell_registers::records::ControlRecords::on(RegisterStore::in_memory()), LIMITS, rtdb_log::keeper::Scale::default(), keepers.identities(),
        Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), None, None, &rtdb_frame_evidence::frame_facts::AlignedFacts,
        &rtdb_effects::system::effects(), None).err().unwrap();
    assert_eq!(refused.code, rtdb_cell::errors::WRITER_KEY_MISMATCH);
}

#[tokio::test]
async fn pool_feed_authenticates_the_predecessor_roster_and_tip() {
    use rtdb_cell::pool_feed::{IncompleteHistory, PoolFeedVerifier};
    use logkeeper_contract::Predecessor;

    let world = logkeeper_testkit::MemoryLog::world(Duration::from_millis(100));
    let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
    let scope = named("c", "pool");
    let handle = Arc::new(logkeeper_testkit::MemoryLog::handle(
        &world, [1; 32], LogNode(1), log_address::cluster(&scope.cell), log_address::group_id(&scope.pool),
    ));
    let log = rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), handle, world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope);
    let verifier = PoolFeedVerifier::new(log.clone());
    let db = log.database(uuid::Uuid::from_u128(1));
    let created = db.create(Bytes::from_static(b"empty")).await.unwrap();
    let (previous, _prior_writer) = wake_as(&db, created.version).await;
    let (next, successor_writer) = wake_as(&db, previous.version).await;
    assert!(verifier.links_head(Some(previous.value.clone()), None, &next.value, false).unwrap());

    let mut genesis = next.value.segment().unwrap().genesis;
    let Predecessor::Segment { members, .. } = &mut genesis.predecessor else { unreachable!() };
    members[0].zone = logkeeper_contract::Zone::new("euw1-az9").unwrap();
    assert!(matches!(verifier.links_head(Some(previous.value), None, &Head::open(genesis), false),
        Err(IncompleteHistory)));

    // The first observation on a detached feed may already be a roll.
    successor_writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"a"), [0; 32])]).unwrap().await.unwrap();
    let (third, _) = wake_as(&db, next.version).await;
    let mut genesis = third.value.segment().unwrap().genesis;
    assert_eq!(verifier.verify_genesis(&genesis), Ok(()));
    let Predecessor::Segment { seal: Some(tip), .. } = &mut genesis.predecessor else { unreachable!() };
    tip.signature.0[0] ^= 1;
    assert_eq!(verifier.verify_genesis(&genesis), Err(Refusal::Corrupted));
    assert_eq!(db.check_head(&Head::open(genesis)), Err(Refusal::Corrupted));
}

#[derive(Default)]
struct RecordedProvider(std::sync::OnceLock<Arc<dyn rtdb_observe::CatalogMetrics>>);

impl rtdb_observe::registry::Registry for RecordedProvider {
    fn register_provider(
        &self, provider: Arc<dyn rtdb_observe::CatalogMetrics>, scope: rtdb_observe::registry::MetricScope,
    ) -> Result<rtdb_observe::registry::MetricRegistration> {
        assert_eq!(scope, rtdb_observe::registry::MetricScope::Process);
        assert!(self.0.set(provider).is_ok());
        Ok(rtdb_observe::registry::MetricRegistration::new(|| {}))
    }

    fn register_observed_counters(
        &self, series: Vec<rtdb_observe::registry::ObservedSeries>, totals: rtdb_observe::registry::ObservedTotals,
        scope: rtdb_observe::registry::MetricScope,
    ) -> Result<rtdb_observe::registry::MetricRegistration> {
        struct Totals(rtdb_observe::registry::ObservedCounters);
        impl rtdb_observe::CatalogMetrics for Totals {
            fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> {
                let totals = (self.0.totals)();
                assert_eq!(self.0.series.len(), totals.len());
                let rows = self.0.series.iter().zip(totals).map(|(series, count)| {
                    rtdb_observe::CatalogMetric::Counter {
                        name: series.name.into(), tags: series.tags.clone(), count: count as f64,
                    }
                }).collect();
                Ok(rtdb_observe::CatalogRows::new(rows, Arc::new(())))
            }
        }
        self.register_provider(Arc::new(Totals(rtdb_observe::registry::ObservedCounters { series, totals })), scope)
    }
}

impl rtdb_observe::CatalogMetrics for RecordedProvider {
    fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> {
        self.0.get().unwrap().metrics()
    }
}

#[tokio::test]
async fn deferred_frames_refill_the_seat_and_publish_client_group_totals() {
    use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameHeader, FrameOpening};
    use rtdb_log::append_capacity::AppendKind;
    use rtdb_log::segment_log::{Claim, SealedRows, SeatedLog, SegmentLog, commitment::StoredFrame};
    use rtdb_observe::{CatalogMetric, CatalogMetrics};

    let (logs, _) = keeper_logs().await;
    let pool = Pool::new("pool");
    let log = logs.of(&pool).await.unwrap().database(uuid::Uuid::from_u128(7));
    let capacity = Arc::clone(log.append_capacity().unwrap());
    let registry = RecordedProvider::default();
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
    let records = (1..=count).map(|at| (Lsn(at), Record::new(stored.clone(), commitment))).collect();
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
    let registry = RecordedProvider::default();
    let _registration = super::register_writer_key(&registry, logs.client().unwrap()).unwrap();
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

impl logkeeper_effects::Monotonic for Moved {
    fn now(&self) -> logkeeper_effects::Tick {
        logkeeper_effects::Tick::from_std(self.origin + Duration::from_secs(self.seconds.load(std::sync::atomic::Ordering::Relaxed)))
    }
    fn sleep_until(&self, _: logkeeper_effects::Tick) -> logkeeper_effects::Pause<'_> {
        self.timers.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(std::future::pending())
    }
    fn yield_now(&self) -> logkeeper_effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
    fn cooperate(&self) -> logkeeper_effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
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
    let registry = RecordedProvider::default();
    let _registration = watch.register(&registry, rtdb_budget::memory::MemoryBudget::new(1 << 22)).unwrap();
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
    let claim = rtdb_served::served::ServedClaim { position: Lsn(2) };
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
    let claim = rtdb_served::served::ServedClaim { position: Lsn(2) };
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
    let records = rtdb_cell_registers::records::ControlRecords::on(RegisterStore::in_memory());
    let [gone, stays] = two_nodes(&keepers, &test_key_home().await, &records).await;
    let node = node_of(&gone);
    let served = Arc::clone(gone.own_claims().unwrap());
    served.open().await.unwrap();
    // No database has this ID, so nobody can say what became of the claim.
    let claim = rtdb_served::served::ServedClaim { position: Lsn(2) };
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
    let database = pool.database(logs.database(NodeLog::Served).db);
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
