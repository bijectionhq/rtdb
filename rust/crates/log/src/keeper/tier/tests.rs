//! The tier's clients over in-process Logkeeper keepers.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use {logkeeper::{KeeperDirectory, LogConfig, NODE_BUCKETS}, logkeeper_testkit::MemoryRegisters, bijection_object_store::Objects};
use {logkeeper_proto::{Clock, Heads, Next, Cause, Sealed, WriteFailure}, logkeeper_contract::{EvidenceVerifier as _, HeadVersion, KeeperId, LogId, LogRef, NO_ROOT, NodeId, root_digest}};
use logkeeper_keeper::BuildStanding;
use logkeeper_net::Discovery;
use {logkeeper_proto::{Admission, BuildId, HintState, KeeperHint, KeeperPresence, NamedBuckets, Run, index_hint, provision_zone}, logkeeper_law::MAX_BUCKET_READS};
use logkeeper_testkit::{
    CountingPort, CountingRegisters, CountingSegmentKeys, MemoryKeepers, MemorySegmentKeys, TestIdentities,
};

use rtdb_domain::{names::CellName, placement::{DbRef, PoolId, Scope}};

use crate::{log_address::{cluster, group_id, group_ref, log_id, log_ref}, memory::{CutBeforeWrite, named}, refusal::{HeadRefusal, Ruling}, terminal::LogEnding};
use super::{LogTier, MAX_CALL_TIMEOUT, Placement, Scale, TierRefusal, Zones};

/// Whether RTDB itself refused, by this very ruling.
fn ruled<E: Clone + Into<HeadRefusal>>(error: &WriteFailure<E>, ruling: &Ruling) -> bool {
    matches!(error, WriteFailure::Definite(refusal) if refusal.clone().into() == HeadRefusal::Ruled(ruling.clone()))
}

fn directory(hints: Arc<dyn Objects>, zones: &Zones) -> Arc<KeeperDirectory> {
    Arc::new(KeeperDirectory::new(
        rtdb_effects::system::wall(), hints, cluster(&cell_named("cell")), zones.names().to_vec(), Scale::default().node_buckets, [],
    ).unwrap())
}

const Q: Duration = Duration::from_millis(1000);

fn cell_named(cell: &str) -> CellName { named(cell, "pool").cell }

fn pool_named(pool: &str) -> PoolId { named("cell", pool).pool }

fn log_at(cell: &CellName, pool: &PoolId, db: u128) -> LogRef {
    LogRef { cluster: cluster(cell), owner: group_id(pool), log: LogId(db) }
}

/// Waits until the keepers take the fence of a successor. A writer that this process still holds signs that fence, one that
/// was dropped does not, so its last word has to be a full quiet window old (Logkeeper `SegmentReader::relinquish`).
async fn silence() { tokio::time::sleep(2 * Q).await; }

fn tier(keepers: &MemoryKeepers, cell: &CellName, pool: &PoolId, caller_cell: &CellName) -> LogTier {
    tier_with(keepers, cell, pool, caller_cell, Placement::Static(keepers.members()))
}

fn tier_with(keepers: &MemoryKeepers, cell: &CellName, pool: &PoolId, caller_cell: &CellName, placement: Placement) -> LogTier {
    let port = keepers.port([1; 32], NodeId(1), cluster(caller_cell), group_id(pool));
    LogTier::new(
        super::KeeperBoundary::standard(port, placement),
        Arc::new(MemoryRegisters::new()),
        cell.clone(),
        pool.clone(),
        1000,
        heeding_the_operator(),
        keepers.identities(),
        Arc::new(MemorySegmentKeys::new()),
        crate::keeper::node_ports(&rtdb_effects::system::effects()),
    )
    .unwrap()
}

#[test]
fn a_tier_whose_writer_silence_is_not_the_cells_q_refuses_to_open() {
    let keepers = MemoryKeepers::new(6, 3, 1000);
    let (cell, pool) = (cell_named("cell"), pool_named("pool"));
    let open = |quiet_ms: u64, quiet| LogTier::new(
        super::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members())),
        Arc::new(MemoryRegisters::new()),
        cell.clone(), pool.clone(), quiet_ms, LogConfig::new(quiet), keepers.identities(), Arc::new(MemorySegmentKeys::new()),
        crate::keeper::node_ports(&rtdb_effects::system::effects()),
    );
    assert!(open(1000, Q).is_ok());
    assert_eq!(open(500, Q).err(), Some(TierRefusal::Quiet { quiet: Q, quiet_ms: 500 }), "another writer silence");
    assert_eq!(open(0, Q).err(), Some(TierRefusal::Quiet { quiet: Q, quiet_ms: 0 }), "a q of zero");
    let longer = Q + Duration::from_micros(999);
    assert_eq!(open(1000, longer).err(), Some(TierRefusal::Quiet { quiet: longer, quiet_ms: 1000 }));
}

#[test]
fn a_scale_sets_the_writers_pipeline_depth_only_when_it_names_one_and_the_tier_refuses_one_past_logkeepers_bound() {
    let default = LogConfig::new(Q);
    assert_eq!(Scale::default().log_config(LogConfig::new(Q)).pipeline_depth, default.pipeline_depth);
    let deep = Scale { pipeline_depth: std::num::NonZeroUsize::new(64), ..Scale::default() };
    assert_eq!(deep.log_config(LogConfig::new(Q)).pipeline_depth, 64);

    let set = Scale::default().log_config(LogConfig::new(Q));
    assert_eq!(set.validate(), Ok(()));
    assert_eq!((set.store_timeout, set.memory), (default.store_timeout, super::LOG_MEMORY));

    let keepers = MemoryKeepers::new(6, 3, 1000);
    let pool = pool_named("pool");
    let cell = cell_named("cell");
    let too_deep = Scale { pipeline_depth: std::num::NonZeroUsize::new(1025), ..Scale::default() };
    let refused = LogTier::new(
        super::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members())),
        Arc::new(MemoryRegisters::new()),
        cell,
        pool,
        Q.as_millis() as u64,
        too_deep.log_config(LogConfig::new(Q)),
        keepers.identities(),
        Arc::new(MemorySegmentKeys::new()),
        crate::keeper::node_ports(&rtdb_effects::system::effects()),
    );
    assert!(matches!(refused, Err(TierRefusal::Config(_))), "Logkeeper bounds the pipeline depth at 1024");
}

#[test]
fn a_tier_whose_keeper_call_timeout_is_over_logkeepers_bound_refuses_to_open() {
    let keepers = MemoryKeepers::new(6, 3, 1000);
    let (cell, pool) = (cell_named("cell"), pool_named("pool"));
    let open = |call_timeout: Duration| LogTier::new(
        super::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members())),
        Arc::new(MemoryRegisters::new()),
        cell.clone(), pool.clone(), 1000, LogConfig { call_timeout, ..LogConfig::new(Q) }, keepers.identities(), Arc::new(MemorySegmentKeys::new()),
        crate::keeper::node_ports(&rtdb_effects::system::effects()),
    );
    assert_eq!(MAX_CALL_TIMEOUT, Duration::from_secs(5));
    assert!(open(MAX_CALL_TIMEOUT).is_ok(), "the bound itself is accepted");
    let over = MAX_CALL_TIMEOUT + Duration::from_millis(1);
    assert_eq!(open(over).err(), Some(TierRefusal::CallTimeout { call_timeout: over }));
}

#[test]
fn a_tier_on_keepers_reuses_the_nodes_logkeeper_client() {
    let keepers = MemoryKeepers::new(6, 3, 1000);
    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = tier.log().unwrap();
    assert!(Arc::ptr_eq(&log, &tier.log().unwrap()));
}

#[tokio::test]
async fn pool_clocks_survive_reopening_and_follow_the_address_on_a_move() {
    use logkeeper_law::ClockBounds;

    let keepers = MemoryKeepers::new(6, 3, 1000);
    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let peer = pool_named("peer");
    let tier = tier(&keepers, &cell, &pool, &cell);
    let limits = crate::CellLimits::from_quiet_ms(1000, 64 << 20, 1 << 20);
    let scope = Scope { cell: cell.clone(), pool: pool.clone() };
    let fixture = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), limits, scope);
    let open = |pool| crate::PoolLog::for_node(
        &tier, limits, Scope { cell: cell.clone(), pool }, fixture.claims().clone(),
    ).unwrap();
    let id = uuid::Uuid::from_u128(51);
    let policy = ClockBounds { max_rate_ppm: 1_000, ..ClockBounds::DEFAULT };
    let signed = ClockBounds { max_rate_ppm: 3_000, ..ClockBounds::DEFAULT };
    let first = open(pool.clone()).database(id);
    let second = open(pool.clone());
    first.widen_policy_floor(policy);
    first.observe_clock_bounds(signed);
    assert_eq!(second.policy_floor(), policy);
    assert_eq!(second.fleet_clock_bounds(), signed);
    let moved = first.routed_to(peer.clone()).unwrap();
    assert_eq!(moved.policy_floor(), ClockBounds::DEFAULT);
    assert_eq!(moved.authenticated_clock_bounds(), None);
    assert_eq!(moved.wall_rate(), signed.max_rate_ppm);
    let other = ClockBounds { max_rate_ppm: 2_000, ..ClockBounds::DEFAULT };
    moved.observe_clock_bounds(other);
    assert_eq!(second.routed_to(peer.clone()).unwrap().fleet_clock_bounds(), other);
    drop(moved);
    assert_eq!(open(pool.clone()).database(id).authenticated_clock_bounds(), Some(signed));
    assert_eq!(open(peer).database(id).routed_to(pool).unwrap().policy_floor(), policy);
}

#[tokio::test]
async fn node_logs_keep_the_bound_register_and_refuse_an_unprovisioned_directory() {
    let keepers = MemoryKeepers::new(6, 3, 1000);
    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let other = tier(&keepers, &cell, &pool, &cell);
    let tier = tier(&keepers, &cell, &pool, &cell);
    let scope = Scope { cell: cell.clone(), pool: pool.clone() };
    let limits = crate::CellLimits::TEST_DEFAULT;
    let fixture = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), limits, scope.clone());
    let claims = fixture.claims().clone();
    assert!(crate::PoolLog::for_node(&tier, limits, scope.clone(), claims.clone()).is_err());
    let limits = crate::CellLimits::from_quiet_ms(1000, 64 << 20, 1 << 20);
    let open = |scope| crate::PoolLog::for_node(&tier, limits, scope, claims.clone());

    let own = open(scope.clone()).unwrap();
    let client = tier.log().unwrap();
    assert!(Arc::ptr_eq(&own.verifier, &client.shared_evidence_verifier()));
    let ended = |registers: &Arc<crate::scoped_head::ScopedHeadRegisters>| {
        crate::ended_node::EndedNodeLogs::of(client.clone(), registers, NodeId(2), limits.clock_bounds)
    };
    other.log().unwrap();
    assert!(ended(&other.scoped_heads()).is_err());
    assert!(ended(&tier.scoped_heads()).is_ok());
    let routed = open(Scope { cell: cell.clone(), pool: pool_named("peer") }).unwrap();
    let registers = tier.scoped_heads();
    let local = own.database(uuid::Uuid::from_u128(51));
    for handle in [own, routed] {
        assert!(Arc::ptr_eq(handle.scoped_heads().unwrap(), &registers));
        let db = handle.database(uuid::Uuid::from_u128(51));
        assert!(Arc::ptr_eq(db.scoped_heads().unwrap(), &registers));
        assert!(Arc::ptr_eq(db.pool().scoped_heads().unwrap(), &registers));
        assert!(db.is_on_record_here().await.is_err(), "no answer for a head that nobody made");
    }

    let foreign = PoolId::new("foreign".to_owned().try_into().unwrap(), pool.name.clone());
    assert!(matches!(local.routed_to(foreign.clone()), Err(Cause::NotInScope)));
    assert!(open(Scope { cell, pool: foreign }).is_err());
    assert!(open(Scope { cell: cell_named("other"), pool }).is_err());
}

#[tokio::test(start_paused = true)]
async fn fresh_positions_seed_a_grant_and_a_cutoff_refuses_before_install() {
    use {logkeeper_proto::{Birth, WriteFailure}, logkeeper_contract::{Lsn, Record}};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(cluster(&cell)).unwrap();
    let log = tier(&keepers, &cell, &pool, &cell).log().unwrap();
    let db = log_at(&cell, &pool, 51);
    let cold = log.birth(&db, Birth::empty(db.log, NO_ROOT)).await.unwrap();
    let Sealed::Hot { head, writer } = log.seal(logkeeper_proto::SealEnvelope::new(
        &db, cold.version, Next::Open { checkpoint: None, last_allowed: Some(Lsn(1)) },
    )).await.unwrap() else { panic!("expected a writer at birth") };

    let seed = writer.stamps().await.unwrap();
    let position = Lsn(1);
    let time = seed.latest().unwrap();
    assert!(seed.nonce.is_some_and(|nonce| nonce != [0; 32]));
    assert!(time >= seed.not_durable_before(position, logkeeper_contract::Replication::Standard, 0).unwrap());
    let record = Record::new(Bytes::from_static(b"record"), [0; 32]);
    let segment = writer.segment().clone();
    let records = vec![record.clone()];
    let expected = logkeeper_proto::AppendExpectation::for_records(segment.id, position, &records).unwrap();
    let appended = writer.send(position, records).unwrap()
        .resolve_verified(&segment, &expected, &*keepers.identities()).await.unwrap();
    assert_eq!(appended.end(), position);
    assert!(appended.stamps().stamps.iter().all(|stamp| stamp.chain == appended.chain()));
    assert!(matches!(writer.send(Lsn(2), vec![record]),
        Err(WriteFailure::Definite(Cause::PastEnd { last_allowed: Lsn(1), end: None }))));
    assert!(matches!(log.seal(logkeeper_proto::SealEnvelope::new(&db, head.version, Next::Open { checkpoint: None, last_allowed: Some(Lsn(0)) })).await,
        Err(WriteFailure::Definite(Cause::PastEnd { last_allowed: Lsn(0), end: Some(Lsn(1)) }))));
    assert_eq!(log.head(&db).await.unwrap().unwrap().version, head.version);
}

#[tokio::test(start_paused = true)]
async fn head_publication_keeps_the_fenced_predecessors_exact_cut() {
    use crate::{scoped_head::RecordedCut, segment_log::commitment::StoredFrame};
    use {logkeeper_proto::Birth, logkeeper_contract::{Lsn, Record}};
    use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening};
    use rtdb_value::timestamp::Timestamp;

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let registers = Arc::new(MemoryRegisters::new());
    let keys = Arc::new(MemorySegmentKeys::new());
    let open = |node: u8, pool: &PoolId| LogTier::new(
        super::KeeperBoundary::standard(keepers.port([node; 32], NodeId(node.into()), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members())),
        registers.clone(), cell.clone(), pool.clone(),
        1000, LogConfig::new(Q), keepers.identities(), keys.clone(),
        crate::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap().with_framed_records();
    let tier = open(1, &pool);
    let log = tier.log().unwrap();
    let served = tier.scoped_heads().served_database(&log, NodeId(1)).unwrap();
    let ledger = || rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
        log.clone(), log.clone(), served.clone(), keepers.identities(), log.monotonic().clone(), logkeeper_law::ClockBounds::DEFAULT,
    );
    let claim = uuid::Uuid::from_u128(52);
    ledger().serve(claim, logkeeper_contract::SegmentId(5), Lsn(1), rtdb_served::served::ServedClaim { position: Lsn(3) })
        .await.unwrap();
    tokio::time::advance(Q * 2).await;
    assert_eq!(ledger().open().await.unwrap(), vec![claim]);
    assert_eq!(tier.scoped_heads().read(&served, None).await.unwrap().cut, RecordedCut::default());
    let db = DbRef { cell: cell.clone(), pool, db: uuid::Uuid::from_u128(51) };
    let at = log_ref(&db);
    let created = log.birth(&at, Birth::empty(at.log, NO_ROOT)).await.unwrap();
    let Sealed::Hot { head, writer } = log.seal(logkeeper_proto::SealEnvelope::new(&at, created.version, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap()
        else { panic!("expected a writer at birth"); };
    let append = async |writer: &dyn logkeeper_proto::Writer, position, time| {
        let header = FrameHeader::Continuing(ContinuingHeader { segment: writer.segment().id, idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(Timestamp(time)), coordinates: FrameCoordinates::aligned(0),
            digest: [3; 32], commitment: None,
        });
        let cut = RecordedCut::parked(Some(time), header.digest());
        let opening = FrameOpening { header, record_leaf: [7; 32] };
        let commitment = opening.commitment().unwrap();
        let stored = StoredFrame { opening, ciphertext: b"record" }.encode().unwrap();
        writer.send(Lsn(position), vec![Record::new(stored, commitment)]).unwrap().await.unwrap();
        cut
    };
    let cut = append(writer.as_ref(), 1, 29).await;
    let Sealed::Hot { head, writer } = log.seal(logkeeper_proto::SealEnvelope::new(&at, head.version, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap()
        else { panic!("expected a successor after the roll"); };
    assert_eq!(tier.scoped_heads().read(&db, None).await.unwrap().cut, cut);
    assert_eq!(head.value.recorded(), Lsn(1));

    let cut = append(writer.as_ref(), 2, 31).await;
    let segment = head.value.segment().unwrap();
    let fenced = log.fence(&segment).await.unwrap();
    let (end, chain) = crate::fenced_end(keepers.identities().as_ref(), &segment, fenced).unwrap();
    let source = crate::PoolLog::new(log, keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope {
        cell: cell.clone(), pool: db.pool.clone(),
    }).with_scoped_heads(tier.scoped_heads()).database(db.db);
    let logkeeper_proto::Predecessor::Segment { id: rolled, .. } = &segment.genesis.predecessor else { panic!("the roll continues a segment") };
    for installed in [segment.id, *rolled] {
        assert!(source.recorded_segment(&source.log_ref(), installed).await.unwrap().is_some(), "each installed segment is on record, the rolled one included");
    }
    let move_id = uuid::Uuid::from_u128(88);
    let next = crate::ParkedRoot::assumed(Bytes::from_static(b"source checkpoint"), end, chain, Lsn(0));
    let parked = source.seal_parked_for_move(head.version, next, cut, move_id, Bytes::from_static(b"order")).await.unwrap();
    assert_eq!(parked.value.recorded(), Lsn(2));
    assert_eq!(source.observe_head().await.unwrap().cut, cut);
}

/// A process without a member certificate writes no database, its own served log included, although the keepers and the
/// head store admit its key for every one, and it reads what a member wrote.
#[tokio::test(start_paused = true)]
async fn a_boundary_without_a_member_certificate_writes_nothing() {
    use logkeeper_proto::locator::head_key;
    use {logkeeper_proto::{Birth, SealEnvelope}, logkeeper_contract::{Lsn, SegmentId}, bijection_object_store::ObjectOperation};
    use rtdb_served::served::ServedClaim;

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let registers = Arc::new(MemoryRegisters::new());
    let keys = Arc::new(MemorySegmentKeys::new());
    let open = |guarded: bool| {
        let boundary = super::KeeperBoundary::standard(
            keepers.port([1; 32], NodeId(1), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members()),
        );
        let heads: Arc<dyn Objects> = registers.clone();
        let boundary = if guarded { crate::keeper::read_only(boundary) } else { boundary };
        LogTier::new(
            boundary, heads, cell.clone(), pool.clone(), 1000, LogConfig::new(Q), keepers.identities(), keys.clone(),
            crate::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap().with_framed_records()
    };
    let reader = open(true);
    let log = reader.log().unwrap();
    let served = reader.scoped_heads().served_database(&log, NodeId(1)).unwrap();
    let ledger = rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
        log.clone(), log.clone(), served.clone(), keepers.identities(), log.monotonic().clone(), logkeeper_law::ClockBounds::DEFAULT,
    );
    assert!(ledger.serve(uuid::Uuid::from_u128(52), SegmentId(5), Lsn(1), ServedClaim { position: Lsn(3) }).await.is_err());
    assert!(registers.get(&head_key(&log_ref(&served))).await.unwrap().is_none());

    let unborn = log_at(&cell, &pool, 51);
    assert!(matches!(
        log.birth(&unborn, Birth::empty(unborn.log, NO_ROOT)).await,
        Err(WriteFailure::Definite(Cause::StorageDenied { access: logkeeper_proto::StorageAccess::Write, .. })),
    ));
    assert!(registers.get(&head_key(&unborn)).await.unwrap().is_none());

    let db = log_at(&cell, &pool, 53);
    let member = open(false).log().unwrap();
    let created = member.birth(&db, Birth::empty(db.log, NO_ROOT)).await.unwrap();
    let before = registers.get(&head_key(&db)).await.unwrap().unwrap().0;
    let next = Next::Open { checkpoint: None, last_allowed: None };
    let refused = log.seal(SealEnvelope::new(&db, created.version, next.clone())).await;
    assert!(refused.is_err(), "a reader's seal yields no writer");
    assert_eq!(registers.get(&head_key(&db)).await.unwrap().unwrap().0, before);
    let Sealed::Hot { writer, .. } = member.seal(SealEnvelope::new(&db, created.version, next)).await.unwrap()
        else { panic!("expected a writer at birth"); };
    let segment = writer.segment().id;
    let read = log.segment_keys();
    assert!(read.get(&db, segment).await.is_ok());
    assert_eq!(
        read.observe_retirement(&db.owner.scope, db.log, segment).await.unwrap(),
        logkeeper_proto::SegmentKeyRetirement::Present,
    );
    assert!(reader.keeper_inspection(&Scope { cell, pool }).is_none());
    assert!(matches!(log.dispose_log(&db).await, Err(WriteFailure::Definite(Cause::NotInScope))));
    assert!(matches!(log.probe_keys(&db, segment).await, Err(WriteFailure::Definite(Cause::NotInScope))));
    assert!(matches!(
        read.create(&db, SegmentId(91), created.version, &logkeeper_primitives::Key32::new([2; 32])).await,
        Err(logkeeper_proto::SegmentKeyError::Denied { access: logkeeper_proto::StorageAccess::Write, .. }),
    ));
    assert!(matches!(
        read.follow_retirement(&db.owner.scope, db.log, segment).await,
        Err(logkeeper_proto::SegmentKeyObservationError::Denied { access: logkeeper_proto::StorageAccess::Write, .. }),
    ));
    assert!(read.retirement_inventory(&db.owner.scope).unwrap().is_none());
    assert!(read.list(db.log).await.is_err());
    assert!(read.inspect_live(db.log, segment).await.is_err());
    assert_eq!(
        member.segment_keys().observe_retirement(&db.owner.scope, db.log, SegmentId(91)).await.unwrap(),
        logkeeper_proto::SegmentKeyRetirement::Absent,
    );
}


#[tokio::test(start_paused = true)]
async fn observation_binds_the_original_register_and_hot_database() {
    use logkeeper_contract::Lsn;
    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let open = |tier: &LogTier| crate::PoolLog::new(
        tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT,
        Scope { cell: cell.clone(), pool: pool.clone() },
    ).with_scoped_heads(tier.scoped_heads());
    let first = open(&tier(&keepers, &cell, &pool, &cell));
    let other = open(&tier(&keepers, &cell, &pool, &cell));
    let id = uuid::Uuid::from_u128(71);
    let source = first.database(id);
    let foreign = first.database(uuid::Uuid::from_u128(72));
    let parallel = other.database(id);
    let cold = source.create(Bytes::from_static(b"root")).await.unwrap();
    let _writer = source.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap();
    let observed = source.observe_head().await.unwrap();
    source.check_head(&observed.head.value).unwrap();
    assert_eq!(foreign.check_head(&observed.head.value), Err(Cause::InvalidBasis));
    assert!(matches!(foreign.segment_holding_from(&observed.head.value, Lsn(1)).await, Err(Cause::InvalidBasis)));
    for consumer in [&foreign, &parallel] {
        assert_eq!(consumer.latest_seal_from(&observed).await, Err(Cause::InvalidBasis));
        assert!(matches!(consumer.seal_holding_from(&observed, Lsn(1)).await, Err(Cause::InvalidBasis)));
        assert!(consumer.observed_frame(&observed, Lsn(1)).await.is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn keeper_resume_seats_only_its_selected_predecessor_and_keeps_standing_through_the_hot_seal() {
    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell: cell.clone(), pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(74));
    log.create(Bytes::from_static(b"root")).await.unwrap();
    let cold = log.observe_head().await.unwrap();
    let pending = Bytes::from_static(b"verified resume");
    let mut edited = log.observe_head().await.unwrap();
    for field in 0..5 {
        match field {
            0 => edited.edit_projection().writer_epoch.0 += 1,
            1 => edited.edit_projection().last_seal.0 += 1,
            2 => edited.edit_projection().cut = crate::scoped_head::RecordedCut::parked(Some(1), [1; 32]),
            3 => edited.edit_projection().head.annex = Bytes::from_static(b"edited"),
            _ => edited.edit_projection().head.version.0 += 1,
        }
        assert_eq!(log.begin_resume(&edited, pending.clone()).await, Err(WriteFailure::Definite(Cause::InvalidBasis)));
        edited = log.observe_head().await.unwrap();
        assert_eq!(edited, cold);
    }
    log.begin_resume(&cold, pending.clone()).await.unwrap();
    let selected = log.observe_head().await.unwrap();
    assert_eq!(selected.head.version.0, cold.head.version.0 + 1);
    assert_eq!(selected.head.value, cold.head.value);
    assert_eq!(log.control_annex(&selected.head).await.unwrap(), pending);
    let attempted_move = log.fence_parked_for_move(&selected, uuid::Uuid::from_u128(77), Bytes::from_static(b"move")).await;
    assert!(ruled(&attempted_move.err().unwrap(), &Ruling::Resuming));
    let wake = Next::Open { checkpoint: None, last_allowed: None };
    assert!(ruled(&log.seal(selected.head.version, wake).await.err().unwrap(), &Ruling::Resuming));
    assert_eq!(log.head().await.unwrap(), selected.head);
    assert!(log.resume_seat_at(&cold).await.is_err());
    use crate::database_scope::ResumeSeat;
    let ResumeSeat::Installed { head, writer } = log.resume_seat_at(&selected).await.unwrap()
        else { panic!("expected the selected writer"); };
    assert_eq!(head.annex, selected.head.annex);
    assert!(matches!(log.resume_seat_at(&selected).await, Ok(ResumeSeat::Replayed(original)) if original == head));
    let installed = log.observe_head().await.unwrap();
    assert!(ruled(&log.resume_seat_at(&installed).await.err().unwrap(), &Ruling::Resuming));
    assert_eq!(installed.writer_epoch.0, selected.head.version.0 + 1);
    assert_eq!(log.control_annex(&installed.head).await.unwrap(), pending);
    assert_eq!(log.complete_resume(&installed, Bytes::from_static(b"completed")).await.unwrap().version.0, installed.writer_epoch.0 + 1);
    assert_eq!(log.observe_head().await.unwrap().writer_epoch, installed.writer_epoch);
    assert!(matches!(log.resume_seat_at(&selected).await, Ok(ResumeSeat::Replayed(original)) if original == head));
    drop(writer);
}

#[tokio::test(start_paused = true)]
async fn a_private_restore_seals_and_rolls_under_its_own_turn() {
    use {logkeeper_contract::{Lsn, Record, SegmentId}, logkeeper_proto::SealEnvelope};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let registers = tier.scoped_heads();
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(registers.clone()).database(uuid::Uuid::from_u128(76));
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let cold = log.heads().set_annex(&log.db, cold.version, cold.annex.clone()).await.unwrap();
    let epoch = log.observe_head().await.unwrap().writer_epoch.0;
    let (_, _, claim) = registers.begin_restore(&log.db, cold.version, [7; 32], epoch).await.unwrap();
    let private = log.for_restore(&claim).await.unwrap();
    let given_up = crate::database_scope::HistoryGivenUp::fixture(private.database(), Lsn(0));
    let children = crate::settled_children::SettledChildren::of(private.database(), &crate::ended::fixtures::closed(b""), &[]).unwrap();
    assert!(matches!(private.dispose(&given_up, &children).await, Err(WriteFailure::Definite(Cause::InvalidBasis))), "a private view deletes no key");
    assert_eq!(private.heads().set_annex(&log.db, cold.version, cold.annex.clone()).await,
        Err(WriteFailure::Definite(Cause::InvalidBasis)));
    for captured in [private.observe_head().await.unwrap(), registers.observe_restore_basis(&log.db).await.unwrap()] {
        assert_eq!(captured.head, cold);
        assert_eq!(log.begin_resume(&captured, Bytes::from_static(b"resume")).await,
            Err(WriteFailure::Definite(Cause::Busy)));
        assert_eq!(log.fence_parked_for_move(&captured, uuid::Uuid::from_u128(78), Bytes::from_static(b"move")).await,
            Err(WriteFailure::Definite(Cause::Busy)));
    }
    assert_eq!(log.head().await, Err(Cause::Busy));
    let wake = Next::Open { checkpoint: None, last_allowed: None };
    let implicit = SealEnvelope::new(&log.log_ref(), cold.version, wake.clone());
    assert!(matches!(private.heads().seal(implicit).await, Err(WriteFailure::Definite(Cause::InvalidBasis))));
    assert_eq!(private.head().await.unwrap(), cold);

    // A restore follows its database through a pool or a sibling. The
    // sibling itself still reads its public head and may use public acts.
    let other = log.sibling(uuid::Uuid::from_u128(77));
    let root = other.create(Bytes::from_static(b"sibling")).await.unwrap();
    let sibling = private.sibling(other.database());
    assert_eq!(sibling.head().await.unwrap(), root);
    assert_eq!(sibling.observe_head().await.unwrap().head, root);
    let rebound = sibling.pool().database(log.database());
    for bound in [private.pool().database(log.database()), private.sibling(log.database()), rebound.clone()] {
        assert_eq!(bound.head().await.unwrap(), cold);
        assert_eq!(bound.observe_head().await.unwrap().head, cold);
        assert!(matches!(bound.dispose(&given_up, &children).await, Err(WriteFailure::Definite(Cause::InvalidBasis))));
    }
    let Sealed::Hot { head, writer } = rebound.seal(cold.version, wake.clone()).await.unwrap()
        else { panic!("expected a private writer"); };
    let observed = private.observe_head().await.unwrap();
    let from = writer.segment().id;
    let wrong_roll = SealEnvelope::new(&log.log_ref(), head.version, wake)
        .rolling_from(SegmentId(from.0 ^ 1));
    assert!(matches!(private.heads().seal(wrong_roll).await, Err(WriteFailure::Definite(Cause::InvalidBasis))));
    assert_eq!(private.head().await.unwrap(), head);
    let writer = writer.reseal(None).await.unwrap_or_else(|failed| panic!("the private roll was refused: {:?}", failed.error));
    let segment = writer.segment().clone();
    assert_ne!(segment.id, from);
    let rolled = private.observe_head().await.unwrap();
    assert_eq!(rebound.head().await.unwrap(), rolled.head);
    assert_eq!(rebound.head_reads().head(&log.log_ref()).await.unwrap().unwrap().version, rolled.head.version);
    assert_eq!(rolled.head.value.segment().unwrap().id, segment.id);
    assert_eq!(rolled.head.version.0, head.version.0 + 1);
    assert_eq!(rolled.writer_epoch, observed.writer_epoch);
    assert_eq!(rolled.epoch_predecessor(), observed.epoch_predecessor());
    let original = registers.observe_restore_basis(&log.db).await.unwrap();
    assert_eq!(original.head, cold);
    assert_eq!(original.epoch_predecessor(), None);
    assert_eq!(log.begin_resume(&original, Bytes::from_static(b"resume")).await,
        Err(WriteFailure::Definite(Cause::Busy)));
    writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"private"), [3; 32])]).unwrap().await.unwrap();
    assert_eq!(log.head().await, Err(Cause::Busy));
    assert_eq!(log.segments().plain_batch(&segment, Lsn(1)).await.unwrap_err(), Cause::Busy);
    assert_eq!(private.segments().seal_holding(&segment, Lsn(1)).await.unwrap().last, Lsn(1));
}

/// A pending restore whose own segment lost its keepers holds the head for good, because only a fence ends it. Evidence of
/// exactly those keepers shows it lost, and giving it up leaves the parked base.
#[tokio::test(start_paused = true)]
async fn a_restore_whose_own_keepers_are_lost_is_given_up_only_under_evidence_of_them() {
    use crate::HiddenRestore;
    use {logkeeper_proto::LossEvidence, logkeeper_contract::Record};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let registers = tier.scoped_heads();
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(registers.clone()).database(uuid::Uuid::from_u128(79));
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let epoch = log.observe_head().await.unwrap().writer_epoch.0;
    let evidence = |keepers: Vec<KeeperId>| LossEvidence { keepers, statement: Bytes::from_static(b"terminated") };
    let (_, _, claim) = registers.begin_restore(&log.db, cold.version, [9; 32], epoch).await.unwrap();
    assert!(matches!(log.hidden_restore(&evidence(Vec::new())).await.unwrap(), HiddenRestore::Settles), "it reserved no segment");
    let private = log.for_restore(&claim).await.unwrap();
    let Sealed::Hot { writer, .. } = private.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
        else { panic!("expected the private segment"); };
    let segment = writer.segment().clone();
    writer.send(segment.genesis.base, vec![Record::new(Bytes::from_static(b"private"), [3; 32])]).unwrap().await.unwrap();
    drop(writer);
    tokio::time::sleep(2 * Q).await;

    let members: Vec<KeeperId> = segment.genesis.members.iter().map(|member| member.keeper).collect();
    let lost = evidence(members[..2].to_vec());
    assert!(matches!(log.hidden_restore(&lost).await.unwrap(), HiddenRestore::Settles), "a quorum answers");
    for keeper in &members[..2] { keepers.stop(*keeper); }
    log.end_unrecorded_restore(None).await.map(drop).unwrap_err();
    let refused = log.settle_private_rewind().await.unwrap_err();
    assert!(refused.context.contains_key("cause"), "the owed erase names what it waits for");

    for wrong in [vec![members[0]], vec![members[1], members[2]], vec![KeeperId(u128::MAX), KeeperId(u128::MAX - 1)]] {
        assert!(matches!(log.hidden_restore(&evidence(wrong)).await.unwrap(), HiddenRestore::Unproven { .. }));
    }
    assert_eq!(log.head().await, Err(Cause::Busy), "a judgment releases nothing");
    let HiddenRestore::Lost(restore) = log.hidden_restore(&lost).await.unwrap() else { panic!("a lost quorum") };
    assert_eq!((restore.retry, &restore.base, restore.segment.id), ([9; 32], &cold, segment.id));
    restore.release().await.unwrap();
    assert_eq!(log.head().await.unwrap(), cold);
    assert_eq!(private.head().await, Err(Cause::Busy), "the restore can expose nothing any more");
}

/// Private rolls that no head ever installed stay on Logkeeper's record under the pool that made them, through a move of the
/// database. The pool that holds it then disposes of them, and only that ends what the old pool has on record.
#[tokio::test(start_paused = true)]
async fn abandoned_private_rolls_hold_the_pool_that_the_database_left_until_the_next_one_disposes_of_them() {
    use crate::database_scope::HistoryGivenUp;
    use logkeeper_contract::Lsn;

    let cell = cell_named("cell");
    let source = pool_named("source");
    let target = pool_named("target");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let registers = Arc::new(MemoryRegisters::new());
    let keys = Arc::new(MemorySegmentKeys::new());
    let open = |node: u8, pool: &PoolId| {
        let port = keepers.port([node; 32], NodeId(node.into()), cluster(&cell), group_id(&pool));
        let tier = LogTier::new(
            super::KeeperBoundary::standard(port, Placement::Static(keepers.members())),
            registers.clone(), cell.clone(), pool.clone(), 1000, LogConfig::new(Q), keepers.identities(),
            keys.clone(), crate::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap();
        let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT,
            Scope { cell: cell.clone(), pool: pool.clone() })
            .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(908));
        (tier.scoped_heads(), log)
    };
    let (heads, old) = open(1, &source);
    let (_, new) = open(2, &target);
    let cold = old.create(Bytes::from_static(b"root")).await.unwrap();
    let epoch = old.observe_head().await.unwrap().writer_epoch.0;
    let (_, _, claim) = heads.begin_restore(&old.db, cold.version, [7; 32], epoch).await.unwrap();
    let private = old.for_restore(&claim).await.unwrap();
    let wake = Next::Open { checkpoint: None, last_allowed: None };
    let Sealed::Hot { mut writer, .. } = private.seal(cold.version, wake).await.unwrap() else { panic!("a private writer") };
    let mut rolls = BTreeSet::from([writer.segment().id.0]);
    for _ in 0..5 {
        writer = writer.reseal(None).await.unwrap_or_else(|failed| panic!("private roll: {:?}", failed.error));
        rolls.insert(writer.segment().id.0);
    }
    let last = writer.segment().clone();
    drop(writer);
    silence().await;
    private.fence_restore(&last).await.unwrap().cancel_empty().await.unwrap();
    assert_eq!(old.head().await.unwrap(), cold);
    assert_eq!(on_record(&old).await, rolls);

    let id = uuid::Uuid::from_u128(909);
    old.fence_parked_for_move(&old.observe_head().await.unwrap(), id, Bytes::from_static(b"move")).await.unwrap();
    new.adopt_move_at(&old.observe_head().await.unwrap(), id).await.unwrap();
    let parked = new.finish_move(&new.observe_head().await.unwrap(), id, Bytes::new()).await.unwrap();
    assert!(old.is_on_record_here().await.unwrap(), "the head left and the rolls did not");
    assert!(new.is_on_record_here().await.unwrap(), "the head stands here");

    let order = serde_json::json!({ "predecessor": parked.version.0 }).to_string();
    new.seal_terminal_at(parked.version, LogEnding::Drop { through: Lsn(0) }, Lsn(0), order.into()).await.unwrap();
    assert!(old.is_on_record_here().await.unwrap());
    assert!(!new.is_on_record_here().await.unwrap(), "an ended head holds nothing, and no roll is of this pool");
    dispose(&new, &HistoryGivenUp::fixture(new.database(), Lsn(0))).await;
    assert!(!old.is_on_record_here().await.unwrap());
    for roll in rolls {
        assert!(new.segment_key_state(&new.db, logkeeper_contract::SegmentId(roll)).await.is_tombstoned());
    }
}

#[tokio::test(start_paused = true)]
async fn a_delayed_empty_fence_cannot_cancel_a_retried_private_segment_at_the_same_position() {
    use logkeeper_contract::Record;

    let (store, log) = interrupted_head_write();
    let registers = log.scoped_heads().unwrap().clone();
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let epoch = log.observe_head().await.unwrap().writer_epoch.0;
    let retry = [9; 32];
    let (_, _, claim) = registers.begin_restore(&log.db, cold.version, retry, epoch).await.unwrap();
    let private = log.for_restore(&claim).await.unwrap();
    let wake = Next::Open { checkpoint: None, last_allowed: None };

    let Sealed::Hot { head: earlier, writer } = private.seal(cold.version, wake.clone()).await.unwrap()
        else { panic!("expected the original private segment"); };
    let first = writer.segment().clone();
    drop(writer);
    let (_, _, started) = registers.restore_state(&log.db, retry, epoch).await.unwrap().unwrap();
    assert_eq!(started.cancel_unstarted().await, Err(Cause::Busy));
    assert_eq!(log.for_restore(&started).await.unwrap().head().await.unwrap(), earlier);
    assert_eq!(log.settle_private_rewind().await.unwrap(), Some(cold.value.clone()));
    silence().await;
    let fence = private.fence_restore(&first).await.unwrap();
    assert!(fence.is_empty());
    fence.cancel_empty().await.unwrap();
    assert_eq!(log.head().await.unwrap(), cold);
    assert_eq!(fence.cancel_empty().await, Err(Cause::Busy));

    assert_eq!(log.settle_private_rewind().await.unwrap(), None);

    // Reopen the same request at the original epoch and base.
    assert_eq!(private.head().await, Err(Cause::Busy));
    assert!(matches!(private.seal(cold.version, wake.clone()).await, Err(WriteFailure::Definite(Cause::Busy))));
    let (_, _, next) = registers.begin_restore(&log.db, cold.version, retry, epoch).await.unwrap();
    let reopened = log.for_restore(&next).await.unwrap();
    assert_eq!(private.head().await, Err(Cause::Busy));
    assert!(matches!(private.seal(cold.version, wake.clone()).await, Err(WriteFailure::Definite(Cause::Busy))));
    assert_eq!(reopened.head().await.unwrap(), cold);
    let Sealed::Hot { head, writer } = reopened.seal(cold.version, wake).await.unwrap()
        else { panic!("expected the replacement private segment"); };
    assert_eq!(head.version, earlier.version);
    // Cross the exposure bound with a chain of selected empty predecessors.
    let mut selected = vec![writer.segment().id];
    let mut writer = writer;
    for _ in 0..32 {
        writer = writer.reseal(None).await.unwrap_or_else(|failed| panic!("private roll: {:?}", failed.error));
        selected.push(writer.segment().id);
    }
    let head = reopened.head().await.unwrap();
    let second = writer.segment().clone();
    assert_eq!(first.genesis.base, second.genesis.base);
    assert_ne!(first.id, second.id);
    let at = second.genesis.base;
    writer.send(at, vec![Record::new(Bytes::from_static(b"private"), [3; 32])]).unwrap().await.unwrap();

    assert_eq!(fence.cancel_empty().await, Err(Cause::Busy));
    assert_eq!(log.settle_private_rewind().await.unwrap(), Some(cold.value.clone()));
    let recorded = reopened.fence_restore(&second).await.unwrap();
    assert_eq!(recorded.recovered().0, at);
    assert_eq!(recorded.cancel_empty().await, Err(Cause::Corrupted));
    assert_eq!(reopened.head().await.unwrap(), head);
    assert_eq!(log.head().await, Err(Cause::Busy));
    assert_eq!(reopened.segments().seal_holding(&second, at).await.unwrap().last, at);

    let park = crate::ParkedRoot::assumed(
        Bytes::from_static(b"private checkpoint"), at, recorded.recovered().1, logkeeper_contract::Lsn(0),
    );
    let cut = crate::scoped_head::RecordedCut::parked(None, [3; 32]);
    let parked = reopened.seal_parked(head.version, park.clone(), cut).await.unwrap();
    let key = logkeeper_proto::locator::head_key(&log.log_ref());

    // The older turn stays valid, and still cannot wake the head that it parked.
    assert!(log.seal(parked.version, Next::Open { checkpoint: None, last_allowed: None }).await.is_err());
    assert_eq!(reopened.head().await.unwrap(), parked);
    assert_eq!(log.head().await, Err(Cause::Busy));

    let partial = reopened.expose_restore(retry, &parked, cut, None).await.unwrap_err();
    assert_eq!(partial.code, crate::errors::REFUSED_BUSY);
    assert_eq!(log.head().await, Err(Cause::Busy));
    // No in-memory continuation survives. The selected Park reopens the
    // next link, leaving the other turn at the same position untouched.
    let (_, resumed, claim) = registers.restore_state(&log.db, retry, epoch).await.unwrap().unwrap();
    assert_eq!(resumed, parked);
    // Lose the final head write. The next caller finds the complete tip and
    // exposes it.
    *store.armed.lock().unwrap() = Some(key);
    let interrupted = log.for_restore(&claim).await.unwrap().expose_restore(retry, &resumed, cut, None).await.unwrap_err();
    assert_eq!(interrupted.code, crate::errors::REFUSED_UNAVAILABLE);
    *store.armed.lock().unwrap() = None;
    assert_eq!(log.head().await, Err(Cause::Busy));
    let (_, resumed, claim) = registers.restore_state(&log.db, retry, epoch).await.unwrap().unwrap();
    log.for_restore(&claim).await.unwrap().expose_restore(retry, &resumed, cut, None).await.unwrap();
    assert_eq!(log.head().await.unwrap(), parked);
    assert_eq!(on_record(&log).await, selected.iter().chain([&first.id]).map(|id| id.0).collect(),
        "every private segment is on record, the abandoned one included");
}

/// The first caller of a restore is gone. Another node ends its restore by the fence alone, whatever retry it had.
#[tokio::test(start_paused = true)]
async fn another_node_ends_a_restore_only_when_the_fence_shows_its_segment_empty() {
    use logkeeper_contract::Record;

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let registers = Arc::new(MemoryRegisters::new());
    let keys = Arc::new(MemorySegmentKeys::new());
    let open = |node: u8| {
        let tier = LogTier::new(
            super::KeeperBoundary::standard(
                keepers.port([node; 32], NodeId(node.into()), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members()),
            ),
            registers.clone(), cell.clone(), pool.clone(), 1000, LogConfig::new(Q), keepers.identities(), keys.clone(),
            crate::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap();
        let log = crate::PoolLog::new(
            tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell: cell.clone(), pool: pool.clone() },
        ).with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(79));
        (tier, log)
    };
    let ((_first_tier, first), (_later_tier, later)) = (open(1), open(2));
    let cold = first.create(Bytes::from_static(b"root")).await.unwrap();
    let epoch = first.observe_head().await.unwrap().writer_epoch.0;
    let restoring = first.scoped_heads().unwrap();
    let wake = Next::Open { checkpoint: None, last_allowed: None };
    assert!(later.end_unrecorded_restore(None).await.unwrap().is_none(), "no restore is pending");

    // A mark that names no segment names no writer to ask. The restore meets the released head at its next step.
    let (_, _, claim) = restoring.begin_restore(&first.db, cold.version, [9; 32], epoch).await.unwrap();
    let private = first.for_restore(&claim).await.unwrap();
    assert_eq!(later.head().await, Err(Cause::Busy));
    assert!(later.end_unrecorded_restore(None).await.unwrap().is_none());
    assert_eq!(later.head().await.unwrap(), cold);
    assert!(matches!(private.seal(cold.version, wake.clone()).await, Err(WriteFailure::Definite(Cause::Busy))));

    // The keepers heard the segment's writer a moment ago, so they refuse the fence and the restore goes on.
    let (_, _, claim) = restoring.begin_restore(&first.db, cold.version, [9; 32], epoch).await.unwrap();
    let private = first.for_restore(&claim).await.unwrap();
    let Sealed::Hot { writer, .. } = private.seal(cold.version, wake.clone()).await.unwrap()
        else { panic!("expected a private writer"); };
    let refused = later.end_unrecorded_restore(None).await.err().unwrap();
    assert_eq!(refused.code, crate::errors::LOG_BUSY);
    assert_eq!(later.head().await, Err(Cause::Busy));

    tokio::time::advance(Q * 2).await;
    assert!(later.end_unrecorded_restore(None).await.unwrap().is_none());
    assert_eq!(later.head().await.unwrap(), cold);
    let record = || vec![Record::new(Bytes::from_static(b"private"), [3; 32])];
    let at = writer.segment().genesis.base;
    let late = match writer.send(at, record()) {
        Ok(pending) => pending.await.is_err(),
        Err(_) => true,
    };
    assert!(late, "the fence lets no late record in");
    assert_eq!(private.head().await, Err(Cause::Busy));

    // A record in the segment decides the restore. Nobody can end it any more, only finish it.
    let (_, _, claim) = restoring.begin_restore(&first.db, cold.version, [9; 32], epoch).await.unwrap();
    let private = first.for_restore(&claim).await.unwrap();
    let Sealed::Hot { head, writer } = private.seal(cold.version, wake).await.unwrap()
        else { panic!("expected a private writer"); };
    writer.send(at, record()).unwrap().await.unwrap();
    drop(writer);
    silence().await;
    for _ in 0..2 {
        let committed = later.end_unrecorded_restore(None).await.unwrap().expect("the record is committed");
        assert_eq!((committed.retry, committed.predecessor_epoch), ([9; 32], epoch));
        assert_eq!((&committed.base, &committed.working), (&cold, &head));
        assert_eq!(later.head().await, Err(Cause::Busy));
    }
}

/// The receipt of a restore keeps the end of its segment with the fence that closed it. The head is parked from it when no keeper
/// answers any more, once, and only while the restore holds the head.
#[tokio::test(start_paused = true)]
async fn a_restore_is_parked_from_the_end_that_its_receipt_keeps() {
    use logkeeper_contract::{Lsn, Record};

    for given_up in [false, true] {
        let cell = cell_named("cell");
        let pool = pool_named("pool");
        let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
        let tier = tier(&keepers, &cell, &pool, &cell);
        let registers = tier.scoped_heads();
        let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
            .with_scoped_heads(registers.clone()).database(uuid::Uuid::from_u128(85));
        let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
        let epoch = log.observe_head().await.unwrap().writer_epoch.0;
        let (_, _, claim) = registers.begin_restore(&log.db, cold.version, [9; 32], epoch).await.unwrap();
        let private = log.for_restore(&claim).await.unwrap();
        let Sealed::Hot { head, writer } = private.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
            else { panic!("expected the private segment"); };
        let segment = writer.segment().clone();
        let at = segment.genesis.base;
        writer.send(at, vec![Record::new(Bytes::from_static(b"private"), [3; 32])]).unwrap().await.unwrap();
        drop(writer);
        silence().await;
        let fence = private.fence_restore(&segment).await.unwrap();
        let previous = Lsn(at.0 - 1);
        let (end, seal) = private.restored_end(&segment, previous, at, fence.recovered().1).await.unwrap().unwrap();
        let stored = private.keep_end(&segment, end, seal, fence.certificate().clone()).unwrap().bytes();
        for member in &segment.genesis.members { keepers.stop(member.keeper); }

        let kept = log.kept_end(&segment, previous, at, &stored).expect("the stored end is checked without a keeper");
        assert_eq!((kept.end(), kept.seal()), (end, seal));
        assert!(log.kept_end(&segment, at, at, &stored).is_none(), "it follows another position");
        assert!(log.kept_end(&segment, previous, Lsn(at.0 + 1), &stored).is_none(), "it ends at another position");
        assert!(log.kept_end(&segment, previous, at, &stored[..stored.len() - 1]).is_none());
        let mut altered = logkeeper_contract::Checkpoint::decode(&stored).unwrap();
        altered.chain[0] ^= 1;
        assert!(log.kept_end(&segment, previous, at, &altered.bytes()).is_none(), "the receipt binds the chain");
        let mut certificate = fence.certificate().clone();
        certificate.replies.retain(|reply| reply.accepted == at);
        certificate.replies.truncate(1);
        assert!(private.keep_end(&segment, end, seal, certificate.clone()).is_none(), "one reply is no quorum");

        // Two signatures select the restore packet, but the second member
        // still needs repair. Such a receipt could not finish offline.
        let holder = certificate.replies[0].keeper;
        let lagging = segment.members().iter().find(|member| member.keeper != holder).unwrap();
        let identities = keepers.identities();
        certificate.replies.push(logkeeper_contract::SignedPosition::sign(
            &identities.issue(lagging.keeper, lagging.zone.clone()), lagging.store, segment.id,
            logkeeper_contract::PositionState::Fenced, previous, logkeeper_contract::chain_base(segment.id),
            1_000, logkeeper_law::ClockBounds::DEFAULT, [0; 32],
        ).unwrap());
        let selected = logkeeper_contract::Checkpoint::sealed(
            segment.genesis.header(), at, end.chain(), NO_ROOT, certificate.clone(), Some(seal),
        );
        assert!(selected.verify_evidence(identities.as_ref()).is_ok());
        assert!(private.keep_end(&segment, end, seal, certificate).is_none());
        assert!(log.kept_end(&segment, previous, at, &selected.bytes()).is_none());

        let (_, _, standing) = registers.restore_state(&log.db, [9; 32], epoch).await.unwrap().unwrap();
        let finisher = log.for_restore(&standing).await.unwrap();
        if given_up { standing.give_up(crate::given_up::GivenUp::assumed()).await.unwrap(); }
        let park = |root: &'static [u8]| crate::ParkedRoot::assumed(Bytes::from_static(root), at, end.chain(), at);
        let cut = crate::scoped_head::RecordedCut::parked(None, [3; 32]);
        let parked = finisher.seal_parked_rewind(head.version, park(b"restored"), cut, None, &kept).await;
        if given_up {
            parked.unwrap_err();
            assert_eq!(log.head().await.unwrap(), cold, "a finisher finds nothing once the restore was given up");
            continue;
        }
        let parked = parked.unwrap();
        assert_eq!(parked.version.0, head.version.0 + 1);
        assert_eq!(parked.value.recorded(), at);
        assert_eq!(log.read_annex(&parked).await.unwrap().last_masking, at, "a rewind masks its own position");
        assert_eq!(finisher.head().await.unwrap(), parked);
        // Another finisher cut a root of its own over the same record.
        private.seal_parked_rewind(head.version, park(b"other"), cut, None, &kept).await.unwrap_err();
        assert_eq!(finisher.head().await.unwrap(), parked);
        assert_eq!(log.head().await, Err(Cause::Busy), "a park shows nothing yet");
    }
}

/// A database whose head a restore hides can be ended whatever the restore's keepers say. The End takes the whole marked
/// object, so the restore, its finisher and its release all find nothing afterwards.
#[tokio::test(start_paused = true)]
async fn a_drop_ends_the_database_over_a_committed_restore_without_its_keepers() {
    use logkeeper_contract::{Lsn, Record};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let registers = tier.scoped_heads();
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(registers.clone()).database(uuid::Uuid::from_u128(83));
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let epoch = log.observe_head().await.unwrap().writer_epoch.0;
    assert!(log.hidden_base().await.unwrap().is_none(), "no restore hides the head");

    let (_, _, claim) = registers.begin_restore(&log.db, cold.version, [9; 32], epoch).await.unwrap();
    let private = log.for_restore(&claim).await.unwrap();
    let Sealed::Hot { writer, .. } = private.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
        else { panic!("expected the private segment"); };
    let segment = writer.segment().clone();
    writer.send(segment.genesis.base, vec![Record::new(Bytes::from_static(b"private"), [3; 32])]).unwrap().await.unwrap();
    drop(writer);
    tokio::time::sleep(2 * Q).await;
    let committed = log.end_unrecorded_restore(None).await.unwrap().expect("the record is committed");
    for member in &segment.genesis.members { keepers.stop(member.keeper); }

    let hidden = log.hidden_base().await.unwrap().expect("a restore hides the head");
    assert_eq!((hidden.retry, &hidden.base.head, hidden.base.writer_epoch.0), ([9; 32], &cold, epoch));
    let end = || LogEnding::Drop { through: Lsn(0) };
    let order = Bytes::from(serde_json::json!({"predecessor": cold.version.0}).to_string());
    for refused in [&log, &private] {
        assert!(matches!(refused.seal_terminal_at(cold.version, end(), Lsn(0), order.clone()).await,
            Err(WriteFailure::Definite(Cause::Busy))), "only the ending turn passes the mark");
    }
    assert!(matches!(hidden.log.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await,
        Err(WriteFailure::Definite(Cause::Busy))), "the ending turn opens no writer");

    let ended = hidden.log.seal_terminal_at(cold.version, end(), Lsn(0), order.clone()).await.unwrap().into_head();
    assert_eq!(ended.version.0, cold.version.0 + 1);
    assert_eq!(ended.value.recorded(), Lsn(0), "the End is at the cut of the base, below the restore's record");
    assert_eq!(log.head().await.unwrap(), ended);
    assert!(log.hidden_base().await.unwrap().is_none());

    // The reply can be lost. The same log then shows the End and whose order it selected.
    let after = hidden.log.observe_head().await.unwrap();
    assert_eq!(after.head, ended);
    assert_eq!(log.terminal_evidence(&after.head).await.unwrap(), order);
    assert!(hidden.log.seal_terminal_at(cold.version, end(), Lsn(0), order).await.is_err(), "one End is written once");

    // The finisher, the restore and a late release each compare the object they read.
    assert_eq!(private.head().await, Err(Cause::Busy));
    assert!(committed.finish_giving_up().await.is_err());
    assert_eq!(claim.give_up(crate::given_up::GivenUp::assumed()).await, Err(Cause::Busy));
    assert_eq!(log.head().await.unwrap(), ended);

    // Neither the End nor the staged head that went with it names the restore's segment to a disposal. Logkeeper's record does.
    assert_eq!(on_record(&log).await, BTreeSet::from([segment.id.0]));
    for member in &segment.genesis.members { keepers.restart(member.keeper); }
    dispose(&log, &crate::database_scope::HistoryGivenUp::fixture(log.database(), Lsn(0))).await;
    assert!(on_record(&log).await.is_empty());
    assert!(log.segment_key_state(&log.db, segment.id).await.is_tombstoned());
}

#[tokio::test(start_paused = true)]
async fn a_second_drop_order_never_changes_the_end_that_the_first_one_made() {
    use crate::end_order::shown_order;
    use logkeeper_contract::Lsn;
    use rtdb_domain::end_order::EndOrder;

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(85));
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let end = || LogEnding::Drop { through: Lsn(0) };
    let order = |predecessor: logkeeper_contract::HeadVersion, released: u8| Bytes::from(serde_json::json!({
        "predecessor": predecessor.0,
        "evidence": { "Named": { "scope": "Ordinary", "record": { "basis": { "ordered": {
            "restore": null, "coverage": { "family": { "statement": vec![released; 32], "fence_version": null } },
        } } } } },
    }).to_string());

    let first = order(cold.version, 1);
    let ended = log.seal_terminal_at(cold.version, end(), Lsn(0), first.clone()).await.unwrap().into_head();
    assert_eq!(shown_order(&ended.annex, &first), Ok(Some(EndOrder::on_statement(&[1; 32], None, None))));

    for version in [cold.version, ended.version] {
        assert!(log.seal_terminal_at(version, end(), Lsn(0), order(version, 2)).await.is_err());
        assert_eq!(log.head().await.unwrap(), ended);
    }
    assert_eq!(shown_order(&ended.annex, &order(cold.version, 2)), Err(Cause::Corrupted), "the End is not that of the second order");
}

/// The ending turn names one mark of a restore. A restore that was cancelled, or cancelled and begun again since the Drop was
/// judged, leaves it nothing to end. One that only took steps in private still has that mark, so the End wins over it and the
/// restore can show nothing any more.
#[tokio::test(start_paused = true)]
async fn a_drop_ends_the_restore_that_it_was_judged_over_however_far_it_came_and_no_other() {
    use logkeeper_contract::{Lsn, Record};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let registers = tier.scoped_heads();
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(registers.clone()).database(uuid::Uuid::from_u128(84));
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let epoch = log.observe_head().await.unwrap().writer_epoch.0;
    let end = || LogEnding::Drop { through: Lsn(0) };
    let order = Bytes::from(serde_json::json!({"predecessor": cold.version.0}).to_string());

    let (_, _, claim) = registers.begin_restore(&log.db, cold.version, [9; 32], epoch).await.unwrap();
    let judged = log.hidden_base().await.unwrap().unwrap();
    claim.cancel_unstarted().await.unwrap();
    assert!(matches!(judged.log.seal_terminal_at(cold.version, end(), Lsn(0), order.clone()).await,
        Err(WriteFailure::Definite(Cause::HeadMoved { .. }))), "without the mark the ordinary End decides");
    assert_eq!(log.head().await.unwrap(), cold);

    let (_, _, claim) = registers.begin_restore(&log.db, cold.version, [9; 32], epoch).await.unwrap();
    assert!(matches!(judged.log.seal_terminal_at(cold.version, end(), Lsn(0), order.clone()).await,
        Err(WriteFailure::Definite(Cause::Busy))), "the same request over the same base is another mark");

    let judged = log.hidden_base().await.unwrap().unwrap();
    let private = log.for_restore(&claim).await.unwrap();
    let Sealed::Hot { head, writer } = private.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
        else { panic!("expected the private segment"); };
    let segment = writer.segment().clone();
    let at = segment.genesis.base;
    writer.send(at, vec![Record::new(Bytes::from_static(b"private"), [3; 32])]).unwrap().await.unwrap();
    drop(writer);
    silence().await;
    let recovered = private.fence_restore(&segment).await.unwrap();
    let park = crate::ParkedRoot::assumed(Bytes::from_static(b"restored"), at, recovered.recovered().1, Lsn(0));
    let cut = crate::scoped_head::RecordedCut::parked(None, [3; 32]);
    let parked = private.seal_parked(head.version, park, cut).await.unwrap();

    let ended = judged.log.seal_terminal_at(cold.version, end(), Lsn(0), order).await.unwrap().into_head();
    assert_eq!(ended.version.0, cold.version.0 + 1);
    assert_eq!(log.head().await.unwrap(), ended, "the steps of the restore never changed the head that the Drop judged");
    private.expose_restore([9; 32], &parked, cut, None).await.unwrap_err();
    assert_eq!(log.head().await.unwrap(), ended);
    assert_eq!(private.head().await, Err(Cause::Busy));
}

#[tokio::test(start_paused = true)]
async fn only_the_public_resume_can_install_and_replay_after_a_restore_withdraws() {
    use crate::database_scope::ResumeSeat;

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let registers = tier.scoped_heads();
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(registers.clone()).database(uuid::Uuid::from_u128(77));
    log.create(Bytes::from_static(b"root")).await.unwrap();
    let cold = log.observe_head().await.unwrap();
    let (_, _, claim) = registers.begin_restore(&log.db, cold.head.version, [9; 32], cold.writer_epoch.0).await.unwrap();
    let stale = log.for_restore(&claim).await.unwrap();
    claim.cancel_unstarted().await.unwrap();
    let cold = log.observe_head().await.unwrap();
    log.begin_resume(&cold, Bytes::from_static(b"verified resume")).await.unwrap();
    let selected = log.observe_head().await.unwrap();
    assert!(matches!(stale.resume_seat_at(&selected).await, Err(WriteFailure::Definite(Cause::Busy))));
    assert!(registers.begin_restore(&log.db, selected.head.version, [9; 32], selected.writer_epoch.0).await.is_err());
    let ResumeSeat::Installed { head, writer: _writer } = log.resume_seat_at(&selected).await.unwrap()
        else { panic!("expected the public Resume seat"); };
    assert_eq!(head.annex, selected.head.annex);
    assert_eq!(log.head().await.unwrap(), head);
    assert!(matches!(log.resume_seat_at(&selected).await, Ok(ResumeSeat::Replayed(original)) if original == head));
}

#[tokio::test(start_paused = true)]
async fn many_park_resume_cycles_retain_only_the_current_seal_preparation() {
    use crate::{database_scope::ResumeSeat, scoped_head::RecordedCut};
    use logkeeper_contract::Lsn;

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let registers = tier.scoped_heads();
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(registers.clone()).database(uuid::Uuid::from_u128(75));
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let mut hot = log.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap().into_head();

    for cycle in 0u8..32 {
        silence().await;
        let segment = hot.value.segment().unwrap();
        let fence = log.fence(&segment).await.unwrap();
        let (through, chain) = crate::fenced_end(log.verifier.as_ref(), &segment, fence).unwrap();
        let root = Bytes::from(format!("root {cycle}"));
        let park = crate::ParkedRoot::assumed(root, through, chain, Lsn(0));
        let parked = log.seal_parked(hot.version, park, RecordedCut::default()).await.unwrap();
        assert!(matches!(&parked.value, logkeeper_proto::Head::Sealed { cut, .. } if cut.through == through));
        assert_eq!(registers.preparation_counts(&log.log_ref()).await, (hot.version.0, 1));

        let cold = log.observe_head().await.unwrap();
        assert_eq!(cold.head, parked);
        log.begin_resume(&cold, Bytes::copy_from_slice(&[cycle])).await.unwrap();
        let selected = log.observe_head().await.unwrap();
        let ResumeSeat::Installed { head, writer } = log.resume_seat_at(&selected).await.unwrap()
            else { panic!("expected a new seat"); };
        assert_eq!(registers.preparation_counts(&log.log_ref()).await, (selected.head.version.0, 1));
        assert!(matches!(log.resume_seat_at(&selected).await, Ok(ResumeSeat::Replayed(original)) if original == head));
        let installed = log.observe_head().await.unwrap();
        hot = log.complete_resume(&installed, Bytes::copy_from_slice(&[cycle])).await.unwrap();
        drop(writer);
    }
}

fn deterministic<T>(future: impl std::future::Future<Output = T>) -> T {
    rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    )
    .unwrap()
    .block_on(future)
}

#[test]
fn a_keeper_witness_binds_the_cell_nonce_and_zone_quorum() {
    deterministic(async {
    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let scope = Scope { cell: cell.clone(), pool: pool.clone() };
    let log = tier(&keepers, &cell, &pool, &cell).log().unwrap();
    let verifier = keepers.identities();
    let signed = log.witness(&group_ref(&scope)).await.unwrap();
    let time = signed.check(&cluster(&cell), verifier.now()).unwrap();
    assert!(time.lo <= time.hi);
    let mut tampered = signed.clone();
    tampered.nonce[0] ^= 1;
    assert_eq!(tampered.check(&cluster(&cell), verifier.now()), Err(Cause::Corrupted));
    let other_cell = cell_named("another-cell");
    assert_eq!(signed.check(&cluster(&other_cell), verifier.now()), Err(Cause::Corrupted));
    let other = tier(&keepers, &cell, &pool, &other_cell).log().unwrap();
    assert_eq!(other.witness(&group_ref(&scope)).await, Err(Cause::NotInScope));
    assert!(keepers.all().is_empty());

    let members = keepers.members();
    for member in &members {
        assert!(keepers.wal(member.keeper).is_empty());
    }
    let remaining_zone = &members[0].zone;
    for member in members.iter().filter(|member| &member.zone != remaining_zone) {
        keepers.stop(member.keeper);
    }
    assert_eq!(log.witness(&group_ref(&scope)).await, Err(Cause::Unreachable));
    });
}

#[test]
fn a_lost_cas_is_head_moved_with_the_head_it_lost_to() {
    deterministic(async {
    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let log = tier(&keepers, &cell, &pool, &cell).log().unwrap();
    let db = log_at(&cell, &pool, 7);
    let created = log.birth(&db, logkeeper_proto::Birth::empty(db.log, root_digest(b"root"))).await.unwrap();
    let stale = HeadVersion(created.version.0 + 1);
    match log.seal(logkeeper_proto::SealEnvelope::new(&db, stale, Next::Open { checkpoint: None, last_allowed: None })).await {
        Err(WriteFailure::Definite(Cause::HeadMoved { current })) => assert_eq!(*current, created),
        other => panic!("a CAS over a stale version is HeadMoved with the current head, not {other:?}"),
    }
    });
}


/// Engine audit A9 (UNRUN; guess: a created head is sealed with its cut at log position 0): the annex records the floor's
/// version, and the raise is judged at the floor frame's log position, so a floor whose version lies above the cold cut while its
/// frame lies at or below it is raised, and one whose frame lies above the cut is refused, whatever its version.
#[test]
fn a_floor_raise_is_judged_at_its_frame_log_position_never_its_version() {
    deterministic(async {
    use crate::{PoolLog, restorable_floor::RestorableFloor};
    use logkeeper_contract::Lsn;

    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(8));
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let logkeeper_proto::Head::Sealed { cut, .. } = &cold.value else { panic!("a created head is sealed") };
    let through = cut.through;
    let floor = RestorableFloor { position: through.0 + 40, time_micros: Some(5) };
    let refused = log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, Lsn(through.0 + 1)).await;
    assert!(matches!(refused, Err(WriteFailure::Definite(Cause::InvalidBasis))), "a floor frame above the cold cut: {refused:?}");
    let raised = log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, through).await.unwrap();
    assert_eq!(RestorableFloor::from_head(&raised), Ok(floor), "the annex keeps the floor's version");
    });
}

/// Registers whose next annex write lands with its reply lost, after which no read answers until `set_dark(false)`.
#[derive(Default)]
struct LostAnnexReply {
    inner: MemoryRegisters,
    armed: std::sync::Mutex<Option<String>>,
    dark: std::sync::atomic::AtomicBool,
}

impl LostAnnexReply {
    fn set_dark(&self, dark: bool) { self.dark.store(dark, std::sync::atomic::Ordering::SeqCst); }
}

impl Objects for LostAnnexReply {
    fn get<'a>(&'a self, key: &'a str)
        -> logkeeper_proto::BoxFuture<'a, Result<Option<(Bytes, bijection_object_store::Tag)>, bijection_object_store::RegisterError>>
    {
        if self.dark.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(std::future::ready(Err(bijection_object_store::RegisterError::Failed("the register is unreadable".into()))));
        }
        Objects::get(&self.inner, key)
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: bijection_object_store::Condition)
        -> logkeeper_proto::BoxFuture<'a, Result<bijection_object_store::Tag, bijection_object_store::RegisterError>>
    {
        Box::pin(async move {
            let loses = self.armed.lock().unwrap().take_if(|armed| armed == key).is_some();
            let tag = Objects::put_if(&self.inner, key, bytes, condition).await?;
            if !loses { return Ok(tag); }
            self.set_dark(true);
            Err(bijection_object_store::RegisterError::Ambiguous)
        })
    }
}

/// Each annex raise whose send landed unseen answers `Unknown` when a later read refuses it, and its retry finds the
/// change and writes nothing. Control: the same refusal before any send is definite.
#[tokio::test(start_paused = true)]
async fn an_annex_raise_refused_after_an_unknown_send_stays_unknown() {
    use crate::{PoolLog, restorable_floor::RestorableFloor};
    use {logkeeper_contract::Lsn, logkeeper_proto::WriteResult};
    use rtdb_storage_encoding::coord::Version;

    #[derive(Clone, Copy, Debug)]
    enum Raise { Stamp, Ceiling, Floor }

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    for raise in [Raise::Stamp, Raise::Ceiling, Raise::Floor] {
        let store = Arc::new(LostAnnexReply::default());
        let tier = LogTier::new(
            super::KeeperBoundary::standard(
                keepers.port([1; 32], NodeId(1), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members()),
            ),
            store.clone(), cell.clone(), pool.clone(), 1000, LogConfig::new(Q), keepers.identities(),
            Arc::new(MemorySegmentKeys::new()),
            crate::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap();
        let log = PoolLog::new(
            tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT,
            Scope { cell: cell.clone(), pool: pool.clone() },
        ).with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(90 + raise as u128));
        let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
        let _hot = log.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap();
        let observed = log.observe_head().await.unwrap();
        let before = observed.head.version;
        let send = async |observed: crate::scoped_head::HeadObservation| -> WriteResult<()> {
            match raise {
                Raise::Stamp => log.mark_lineage_stamp(observed.writer_epoch, [7; 32]).await,
                Raise::Ceiling => log.raise_version_ceiling(Version(64)).await.map(drop),
                Raise::Floor => {
                    let floor = RestorableFloor { position: 1, time_micros: None };
                    log.raise_restorable_floor(observed, floor, Lsn(1)).await.map(drop)
                }
            }
        };

        store.set_dark(true);
        assert!(matches!(send(observed).await, Err(WriteFailure::Definite(_))), "{raise:?}: nothing was sent");
        store.set_dark(false);
        let observed = log.observe_head().await.unwrap();
        assert_eq!(observed.head.version, before);

        *store.armed.lock().unwrap() = Some(logkeeper_proto::locator::head_key(&log.log_ref()));
        assert!(matches!(send(observed).await, Err(WriteFailure::Unknown(_))), "{raise:?}: the send may have landed");
        store.set_dark(false);
        let observed = log.observe_head().await.unwrap();
        let landed = observed.head.version;
        assert_eq!(landed.0, before.0 + 1, "{raise:?}: it did");
        send(observed).await.unwrap();
        assert_eq!(log.head().await.unwrap().version, landed, "{raise:?}: the retry writes nothing");
    }
}






fn now_ms() -> u64 {
    u64::try_from(rtdb_effects::system::wall().now().as_millis()).unwrap()
}

fn addresses(keeper: u128) -> [String; 2] {
    [
        format!("[2001:db8:1::{keeper:x}]:5448"),
        format!("[2001:db8::{keeper:x}]:5448"),
    ]
}

fn hint(keeper: u128, zone: &str, expires_at_ms: u64) -> KeeperHint {
    KeeperHint::of(
        KeeperId(keeper),
        logkeeper_contract::Zone::new(zone).unwrap(),
        logkeeper_contract::StoreIncarnation::volatile(KeeperId(keeper)),
        addresses(keeper),
        HintState::Active,
        expires_at_ms,
        10,
    ).with_load(0, 10)
}

/// Indexes `hint` as its keeper's round does: the cell's admission and the zone's root are provisioned create-only,
/// then the hint is joined from the root.
async fn advertise(store: &dyn Objects, cell: &str, hint: &KeeperHint) {
    Admission::provision(store, cell).await.unwrap();
    provision_zone(store, cell, &hint.zone).await.unwrap();
    index_hint(store, cell, hint, now_ms(), &mut NamedBuckets::default()).await.unwrap();
}

fn zones(names: &[&str]) -> Zones {
    Zones::new(names.iter().map(|name| (*name).to_owned())).unwrap()
}

fn fixture_zones(keepers: &MemoryKeepers) -> Zones {
    Zones::new(keepers.members().into_iter().map(|member| member.zone.as_str().to_owned())).unwrap()
}

#[test]
fn the_cells_zones_are_named_sorted_and_listed_once() {
    assert_eq!(zones(&["euw1-az3", "euw1-az1", "euw1-az2", "euw1-az1"]).names().iter().map(logkeeper_contract::Zone::as_str).collect::<Vec<_>>(),
        ["euw1-az1", "euw1-az2", "euw1-az3"]);
    assert_eq!(Zones::new(Vec::new()), None, "no zone");
    assert_eq!(Zones::new(["euw1-az1".to_owned(), String::new()]), None, "an unnamed zone");
}

#[tokio::test]
async fn a_keeper_outside_the_nodes_leaves_is_resolved_by_gets_alone_then_cached_until_its_hint_expires() {
    let now = now_ms();
    let far = now + 60_000;
    let names = ["euw1-az1", "euw1-az2", "euw1-az3"];
    let store = MemoryRegisters::new();
    let identities = TestIdentities::new();
    let (cell, pool) = (cell_named("cell"), pool_named("pool"));
    for keeper in 1..=600u128 {
        let signer = identities.issue_keeper_node(KeeperId(keeper), cluster(&cell));
        let presence = KeeperPresence::publish(
            &store, &cluster(&cell), hint(keeper, names[(keeper % 3) as usize], far), Run::serving(keeper), 1, now, &signer, &identities,
        ).await.unwrap();
        advertise(&store, cell.as_str(), presence.hint()).await;
    }
    let unindexed = KeeperId(601);
    let signer = identities.issue_keeper_node(unindexed, cluster(&cell));
    KeeperPresence::publish(&store, &cluster(&cell), hint(unindexed.0, names[0], far), Run::serving(unindexed.0), 1, now, &signer, &identities)
        .await.unwrap();
    let counted = CountingRegisters::new(Arc::new(store));
    let hints = Arc::clone(&counted) as Arc<dyn Objects>;
    let directory = directory(hints, &zones(&names));
    let discovery = directory.discovery().clone();
    let keepers = MemoryKeepers::new(3, 3, 1000);
    tier_with(&keepers, &cell, &pool, &cell, Placement::Hints(directory)).refresh_keepers().await.unwrap();

    let mut learned = BTreeSet::new();
    let mut outside = None;
    for keeper in 1..=600u128 {
        counted.counts.take();
        let located = discovery.locate(KeeperId(keeper)).await.unwrap();
        assert_eq!(located, addresses(keeper));
        let cost = counted.counts.take();
        if cost.is_empty() {
            learned.insert(keeper);
        } else if outside.is_none() {
            assert_eq!(cost.keys().copied().collect::<Vec<_>>(), vec!["get"], "Logkeeper's member lookup only GETs: {cost:?}");
            assert!(cost["get"] <= names.len() * MAX_BUCKET_READS as usize, "at most one walk to the leaf per zone: {cost:?}");
            outside = Some(keeper);
        }
    }
    assert!(!learned.is_empty(), "the refresh taught the discovery its leaves' keepers");
    let outside = outside.expect("a zone of 200 keepers splits into leaves of at most 64");
    assert_eq!(discovery.locate(KeeperId(outside)).await.unwrap(), addresses(outside));
    assert!(counted.counts.take().is_empty(), "a resolved keeper is not read again while its hint lives");
    assert_eq!(discovery.addresses(unindexed).await.unwrap(), None, "a keeper no leaf names is not located from its presence");
    let cost = counted.counts.take();
    assert_eq!(cost.keys().copied().collect::<Vec<_>>(), vec!["get"], "{cost:?}");
    assert!(cost["get"] <= names.len() * MAX_BUCKET_READS as usize, "only the walk to its leaf in each zone: {cost:?}");
    assert!(discovery.locate(KeeperId(10_000)).await.is_err(), "a keeper with no hint is not located");
}

#[tokio::test]
async fn placement_and_both_transport_addresses_expire_at_the_injected_wall_reading() {
    use std::sync::atomic::{AtomicI64, Ordering};
    let now = Arc::new(AtomicI64::new(999_000));
    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let store = Arc::new(MemoryRegisters::new());
    Admission::provision(store.as_ref(), cell.as_str()).await.unwrap();
    for member in keepers.members() {
        let hint = hint(member.keeper.0, member.zone.as_str(), 1000);
        provision_zone(store.as_ref(), cell.as_str(), &member.zone).await.unwrap();
        index_hint(store.as_ref(), cell.as_str(), &hint, 999, &mut NamedBuckets::default()).await.unwrap();
    }
    let directory = KeeperDirectory::new(
        rtdb_effects::manual::SharedWall::over(now.clone()), store, cluster(&cell),
        fixture_zones(&keepers).names().to_vec(), Scale::default().node_buckets, [],
    ).unwrap();
    let discovery = directory.discovery().clone();
    let pool = pool_named("pool");
    let tier = tier_with(&keepers, &cell, &pool, &cell, Placement::Hints(Arc::new(directory)));
    assert_eq!(tier.refresh_keepers().await.unwrap(), 3);
    for member in keepers.members() {
        assert_eq!(discovery.locate(member.keeper).await.unwrap(), addresses(member.keeper.0));
    }
    now.store(1_000_000, Ordering::Relaxed);
    for member in keepers.members() {
        assert_eq!(discovery.addresses(member.keeper).await.unwrap(), None);
        assert_eq!(discovery.locate(member.keeper).await.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }
    assert_eq!(tier.refresh_keepers().await.unwrap(), 0);
    now.store(-1_000, Ordering::Relaxed);
    assert_eq!(tier.refresh_keepers().await.unwrap(), 0, "a pre-epoch clock cannot revive an expired hint");
    for member in keepers.members() {
        assert_eq!(discovery.addresses(member.keeper).await.unwrap(), None);
    }
}

#[tokio::test]
async fn one_directory_refreshes_the_nodes_client_over_one_discovery() {
    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let own = pool_named("pool");
    let store = MemoryRegisters::new();
    for member in keepers.members() {
        advertise(&store, "cell", &hint(member.keeper.0, member.zone.as_str(), now_ms() + 60_000)).await;
    }
    let counted = CountingRegisters::new(Arc::new(store));
    let hints = Arc::clone(&counted) as Arc<dyn Objects>;
    let directory = directory(hints, &fixture_zones(&keepers));
    let discovery = directory.discovery().clone();
    assert!(Arc::ptr_eq(directory.discovery(), &discovery), "the transport and the directory share one discovery");
    let tier = tier_with(&keepers, &cell, &own, &cell, Placement::Hints(directory));
    assert_eq!(tier.refresh_keepers().await.unwrap(), 6);
    counted.counts.take();
    tier.refresh_keepers().await.unwrap();
    let alone = counted.counts.take();

    assert!(Arc::ptr_eq(&tier.log().unwrap(), &tier.log().unwrap()));
    assert!(counted.counts.take().is_empty());
    assert_eq!(tier.refresh_keepers().await.unwrap(), 6);
    assert_eq!(counted.counts.take(), alone);
    for member in keepers.members() {
        assert_eq!(discovery.locate(member.keeper).await.unwrap(), addresses(member.keeper.0));
    }
    assert!(counted.counts.take().is_empty(), "the keepers are located from what the refresh learned");
}

#[test]
fn a_draining_keepers_refusal_excludes_it_and_the_seal_retries_on_another_keeper_of_its_zone() {
    deterministic(async {
    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let store = Arc::new(MemoryRegisters::new());
    for member in keepers.members() {
        advertise(store.as_ref(), "cell", &hint(member.keeper.0, member.zone.as_str(), now_ms() + 60_000)).await;
    }
    let mut first_of_zone = HashSet::new();
    let draining: HashSet<KeeperId> = keepers.members().into_iter()
        .filter(|member| first_of_zone.insert(member.zone.clone()))
        .map(|member| member.keeper)
        .collect();
    for keeper in &draining {
        keepers.drain(*keeper, true);
    }
    let hints = Arc::clone(&store) as Arc<dyn Objects>;
    let directory = directory(hints, &fixture_zones(&keepers));
    let tier = tier_with(&keepers, &cell, &pool, &cell, Placement::Hints(directory));
    assert_eq!(tier.refresh_keepers().await.unwrap(), 6, "the hints still say every keeper is active");
    let log = tier.log().unwrap();
    let mut writers = Vec::new();
    for n in 1..=24 {
        let db = log_at(&cell, &pool, n);
        let created = log.birth(&db, logkeeper_proto::Birth::empty(db.log, root_digest(b"root"))).await.unwrap();
        let Sealed::Hot { head, writer } = log.seal(logkeeper_proto::SealEnvelope::new(&db, created.version, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap() else {
            panic!("a wake returns the writer");
        };
        let members: HashSet<KeeperId> = head.value.segment().unwrap().genesis.members.iter().map(|member| member.keeper).collect();
        assert_eq!(members.len(), 3, "one keeper of each zone");
        assert!(members.is_disjoint(&draining), "a draining keeper refuses the genesis and another of its zone takes it");
        writers.push(writer);
    }

    for member in keepers.members().into_iter().filter(|member| draining.contains(&member.keeper)) {
        let hint = KeeperHint { state: HintState::Draining, ..hint(member.keeper.0, member.zone.as_str(), now_ms() + 60_000) };
        advertise(store.as_ref(), "cell", &hint).await;
    }
    assert_eq!(tier.refresh_keepers().await.unwrap(), 3, "a hint that says draining is not placed on");
    });
}

fn build(digit: char) -> BuildId {
    BuildId::parse(&digit.to_string().repeat(40)).unwrap()
}

/// Generation 2 removes a build, so the segment named at 1 takes no more appends. The refused batch is on no keeper,
/// and the node goes on at the same position in a segment that names 2, without another refresh.
#[test]
fn a_removed_keeper_build_ends_the_segment_and_its_successor_names_the_new_admission() {
    deterministic(async {
    use {logkeeper_proto::Birth, logkeeper_contract::{Lsn, Record}};

    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let store = Arc::new(MemoryRegisters::new());
    for member in keepers.members() {
        advertise(store.as_ref(), "cell", &hint(member.keeper.0, member.zone.as_str(), now_ms() + 60_000)).await;
    }
    let admit = |generation, builds: Vec<BuildId>| {
        let (store, keepers) = (Arc::clone(&store), &keepers);
        async move {
            Admission::new(generation, builds).unwrap().install(store.as_ref(), "cell").await.unwrap();
            for member in keepers.members() {
                keepers.admit(member.keeper, BuildStanding {
                    generation, compatible_from: generation, eligible: true, until: None,
                });
            }
        }
    };
    admit(1, vec![build('a'), build('b')]).await;
    let hints = Arc::clone(&store) as Arc<dyn Objects>;
    let tier = tier_with(&keepers, &cell, &pool, &cell, Placement::Hints(directory(hints, &fixture_zones(&keepers))));
    assert_eq!(tier.refresh_keepers().await.unwrap(), 3);
    let log = tier.log().unwrap();
    let db = log_at(&cell, &pool, 61);
    let cold = log.birth(&db, Birth::empty(db.log, NO_ROOT)).await.unwrap();
    let hot = |version| logkeeper_proto::SealEnvelope::new(&db, version, Next::Open { checkpoint: None, last_allowed: None });
    let Sealed::Hot { head, writer } = log.seal(hot(cold.version)).await.unwrap() else { panic!("a wake returns the writer") };
    assert_eq!(head.value.segment().unwrap().genesis.admission, 1);
    let record = || vec![Record::new(Bytes::from_static(b"record"), [3; 32])];
    writer.send(Lsn(1), record()).unwrap().await.unwrap();

    admit(2, vec![build('b')]).await;
    assert!(matches!(writer.send(Lsn(2), record()).unwrap().await, Err(WriteFailure::Definite(Cause::Expired))));
    let Sealed::Hot { head, writer } = log.seal(hot(head.version)).await.unwrap() else { panic!("a roll returns the writer") };
    let genesis = head.value.segment().unwrap().genesis.clone();
    assert_eq!((genesis.admission, genesis.base), (2, Lsn(2)));
    writer.send(Lsn(2), record()).unwrap().await.unwrap();
    });
}

/// Without a readable admission a node places nothing: it names neither generation 0 nor one it read before.
#[test]
fn an_unread_keeper_admission_places_no_segment() {
    deterministic(async {
    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let store = Arc::new(MemoryRegisters::new());
    for member in keepers.members() {
        provision_zone(store.as_ref(), "cell", &member.zone).await.unwrap();
        let hint = hint(member.keeper.0, member.zone.as_str(), now_ms() + 60_000);
        index_hint(store.as_ref(), "cell", &hint, now_ms(), &mut NamedBuckets::default()).await.unwrap();
    }
    let tier = tier_with(&keepers, &cell, &pool, &cell, Placement::Hints(directory(store, &fixture_zones(&keepers))));
    assert_eq!(tier.refresh_keepers().await.unwrap(), 3, "placement itself needs no admission");
    let log = tier.log().unwrap();
    let db = log_at(&cell, &pool, 62);
    let cold = log.birth(&db, logkeeper_proto::Birth::empty(db.log, NO_ROOT)).await.unwrap();
    let next = Next::Open { checkpoint: None, last_allowed: None };
    assert!(log.seal(logkeeper_proto::SealEnvelope::new(&db, cold.version, next)).await.is_err());
    assert_eq!(log.head(&db).await.unwrap().unwrap().version, cold.version, "the head did not move");
    });
}

/// The keeper, register, key-home and hint operations of one refresh and one wake of a cold database, on a cell that
/// already holds `others` awake databases.
async fn wake_cost(others: u64) -> [BTreeMap<&'static str, usize>; 4] {
    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let port = CountingPort::new(keepers.port([1; 32], NodeId(1), cluster(&cell), group_id(&pool)));
    let registers = CountingRegisters::new(Arc::new(MemoryRegisters::new()));
    let keys = CountingSegmentKeys::new(Arc::new(MemorySegmentKeys::new()));
    let store = MemoryRegisters::new();
    for member in keepers.members() {
        advertise(&store, "cell", &hint(member.keeper.0, member.zone.as_str(), now_ms() + 60_000)).await;
    }
    let hints = CountingRegisters::new(Arc::new(store));
    let shared = Arc::clone(&hints) as Arc<dyn Objects>;
    let directory = directory(shared, &fixture_zones(&keepers));
    let tier = LogTier::new(
        super::KeeperBoundary::standard(port.clone(), Placement::Hints(directory)),
        registers.clone(), cell.clone(), pool.clone(), 1000, LogConfig::new(Q), keepers.identities(),
        keys.clone(),
        crate::keeper::node_ports(&rtdb_effects::system::effects()),
    )
    .unwrap();
    tier.refresh_keepers().await.unwrap();
    let log = tier.log().unwrap();
    let wake = |db: u128| {
        let (log, db) = (Arc::clone(&log), log_at(&cell, &pool, db));
        async move {
            let created = log.birth(&db, logkeeper_proto::Birth::empty(db.log, root_digest(b"root"))).await.unwrap();
            (log, db, created.version)
        }
    };
    let mut writers = Vec::new();
    for other in 0..others {
        let (log, db, version) = wake(1_000 + u128::from(other)).await;
        match log.seal(logkeeper_proto::SealEnvelope::new(&db, version, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap() {
            Sealed::Hot { writer, .. } => writers.push(writer),
            Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
        }
    }
    let (log, db, version) = wake(7).await;
    for counts in [&port.counts, &registers.counts, &keys.counts, &hints.counts] {
        counts.take();
    }

    tier.refresh_keepers().await.unwrap();
    let Sealed::Hot { writer, .. } = log.seal(logkeeper_proto::SealEnvelope::new(&db, version, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap() else {
        panic!("a wake returns the writer");
    };
    drop((writer, writers));
    [port.counts.take(), registers.counts.take(), keys.counts.take(), hints.counts.take()]
}

#[test]
fn waking_a_cold_database_costs_the_same_operations_however_many_databases_the_cell_holds() {
    deterministic(async {
    let alone = wake_cost(1).await;
    assert!(alone.iter().all(|counts| !counts.is_empty()), "the wake reads hints and writes a head, a key and a segment: {alone:?}");
    assert_eq!(
        alone[3], BTreeMap::from([("get", NODE_BUCKETS * 3 + 1)]),
        "a refresh from the cached named splits is one GET per hash point and zone, the seal reads the build admission once, and neither lists",
    );
    assert_eq!(wake_cost(64).await, alone, "keeper, register, key-home and hint operations, in that order");
    });
}


#[derive(Default)]
struct NoListRegisters(MemoryRegisters);

impl Objects for NoListRegisters {
    fn get<'a>(&'a self, key: &'a str) -> logkeeper_proto::BoxFuture<'a,
        Result<Option<(Bytes, bijection_object_store::Tag)>, bijection_object_store::RegisterError>>
    {
        Box::pin(async move {
            use bijection_object_store::ObjectOperation;
            self.0.get(key).await?.map(Some)
                .ok_or_else(|| bijection_object_store::RegisterError::denied(ObjectOperation::Get, key))
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: bijection_object_store::Condition)
        -> logkeeper_proto::BoxFuture<'a, Result<bijection_object_store::Tag, bijection_object_store::RegisterError>>
    {
        self.0.put_if(key, bytes, condition)
    }
}

#[tokio::test]
async fn a_never_run_zone_denies_the_client_hint_read() {
    use logkeeper_proto::locator::hint_members_key;
    use bijection_object_store::ObjectOperation;
    use logkeeper_proto::HintBucket;

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let zones = zones(&["euw1-az1"]);
    let hints = directory(Arc::new(NoListRegisters::default()), &zones);
    let tier = tier_with(&keepers, &cell, &pool, &cell, Placement::Hints(hints));
    assert_eq!(tier.refresh_keepers().await, Err(Cause::StorageDenied {
        access: logkeeper_proto::StorageAccess::Read,
        object: hint_members_key(cell.as_str(), &zones.names()[0], HintBucket::ROOT),
    }));
}

#[tokio::test]
async fn birth_and_unborn_retirement_share_one_domain_slot_across_pools() {
    use crate::{feed_key::FeedKey, unborn::{RetireUnborn, RetireUnbornOutcome}};
    use logkeeper_proto::Birth;
    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let registers = Arc::new(NoListRegisters::default());
    let keys = Arc::new(MemorySegmentKeys::new());
    let open = |node: u8, pool: PoolId| {
        LogTier::new(
            super::KeeperBoundary::standard(keepers.port([node; 32], NodeId(node.into()), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members())),
            registers.clone(), cell.clone(), pool,
            1_000, LogConfig::new(Q), keepers.identities(), keys.clone(),
            crate::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap()
    };
    let source = pool_named("source");
    let target = pool_named("target");
    let from = open(1, source.clone());
    let to = open(2, target.clone());
    let db = DbRef { cell: cell.clone(), pool: source.clone(), db: uuid::Uuid::from_u128(72) };
    let peer = DbRef { pool: target.clone(), ..db.clone() };
    let (at, peer_at) = (log_ref(&db), log_ref(&peer));
    let birth = || Birth::empty(at.log, NO_ROOT);
    let initial = birth().initial_head(&at).unwrap();
    assert_eq!((initial.version, &initial.owner), (HeadVersion(1), &group_id(&source)));
    assert_eq!(from.log().unwrap().birth(&at, birth()).await.unwrap(), initial);
    assert_eq!(to.log().unwrap().birth(&peer_at, birth()).await, Err(WriteFailure::Definite(Cause::Exists)));
    let order = RetireUnborn {
        child: peer.clone(), feed_key: FeedKey::new(b"peer".to_vec()).unwrap(), reservation: [1; 32], decision: [2; 32],
    };
    assert!(matches!(to.scoped_heads().retire_unborn(order).await.unwrap(),
        RetireUnbornOutcome::Occupied(record) if record.log_ref == at));
    assert_eq!(to.scoped_heads().unborn_receipt(&peer).await.unwrap(), None);

    let child = DbRef { cell, pool: source, db: uuid::Uuid::from_u128(73) };
    let order = RetireUnborn {
        child: child.clone(), feed_key: FeedKey::new(b"child".to_vec()).unwrap(), reservation: [3; 32], decision: [4; 32],
    };
    let receipt = order.clone().receipt();
    assert_eq!(from.scoped_heads().retire_unborn(order).await.unwrap(), RetireUnbornOutcome::RetiredUnborn(receipt.clone()));
    let other = DbRef { pool: target, ..child };
    let other_at = log_ref(&other);
    assert!(to.log().unwrap().birth(&other_at, Birth::empty(other_at.log, NO_ROOT)).await.is_err());
    assert_eq!(to.scoped_heads().unborn_receipt(&other).await.unwrap(), Some(receipt));
}

/// The Standing changes after a successor read the head and before it seals, as a departing writer's late report changes
/// it. The seal may follow every other annex edit, never that one.
#[tokio::test(start_paused = true)]
async fn a_takeover_refuses_a_head_whose_standing_changed_after_it_was_read() {
    use crate::{CellLimits, PoolLog, head_annex::STANDING_TAG, version_ceiling::stride_over};
    use logkeeper_proto::Head;

    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = PoolLog::new(tier.log().unwrap(), keepers.identities(), CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(52));
    let read = log.create(Bytes::from_static(b"root")).await.unwrap();
    let standing = Bytes::from([STANDING_TAG, br#"{"Live":{"service":"s","quarantine":null}}"#].concat());
    let changed = log.compare_control_annex(read.clone(), standing.clone()).await.unwrap();
    let refused = log.seal_hot_decided(&read).await.err().unwrap();
    assert!(matches!(refused, WriteFailure::Definite(Cause::HeadMoved { current }) if *current == changed));
    assert_eq!(log.head().await.unwrap(), changed, "the refused takeover sent no seal");

    log.raise_version_ceiling(stride_over(rtdb_storage_encoding::coord::Version(1))).await.unwrap();
    assert!(log.head().await.unwrap().version > changed.version);
    let sealed = log.seal_hot_decided(&changed).await.unwrap().into_head();
    assert!(matches!(sealed.value, Head::Open { .. }));
    assert_eq!(log.control_annex(&sealed).await.unwrap(), standing);
}

/// The keeper votes that show a segment's last append held outlive its fence: a withdrawal stores the ones the seat kept,
/// and a takeover of an open segment whose writer stored none asks the keepers for them.
#[tokio::test(start_paused = true)]
async fn the_votes_of_a_quorum_are_stored_before_the_segment_is_fenced() {
    use crate::{CellLimits, PoolLog, append_capacity::AppendKind, seat::Seat};
    use logkeeper_contract::{Lsn, Record};

    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = PoolLog::new(tier.log().unwrap(), keepers.identities(), CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(54));
    let mut head = log.create(Bytes::from_static(b"root")).await.unwrap();
    let mut stored = Vec::new();
    for withdrawn in [true, false] {
        let Sealed::Hot { head: hot, writer } = log.seal_hot_decided(&head).await.unwrap() else { panic!("a hot seal") };
        let observed = log.observe_head().await.unwrap();
        let seat = Seat::leased(&log, &observed, writer, Vec::new(), std::time::Instant::now).unwrap();
        let segment = seat.segment();
        let end = segment.genesis.base;
        log.keep_open_votes(&hot.value).await;
        assert_eq!(log.kept_votes(&segment).await.unwrap(), None, "votes for the predecessor hold no batch here");
        let record = Record::new(Bytes::from_static(b"x"), [0; 32]);
        seat.send(end, vec![record], AppendKind::Other, keepers.identities()).await.unwrap().await.unwrap();
        assert_eq!(log.kept_votes(&segment).await.unwrap(), None, "an append stores nothing");
        if withdrawn { drop(seat.withdraw().await.unwrap()); } else { log.keep_open_votes(&hot.value).await; }
        let kept = log.kept_votes(&segment).await.unwrap().expect("the votes were stored");
        assert_eq!(kept.last, Lsn(end.0));
        let seal = log.segments().latest_seal(&segment).await.unwrap().unwrap();
        assert!(kept.votes.check(&segment, &seal, &[], log.verifier.as_ref()).is_some());
        stored.push((segment, seal));
        head = log.head().await.unwrap();
        drop(seat);
        silence().await;
    }
    log.seal_hot_decided(&head).await.unwrap();
    for (segment, seal) in stored {
        let kept = log.kept_votes(&segment).await.unwrap().expect("a fence takes no stored votes away");
        assert!(kept.votes.check(&segment, &seal, &[], log.verifier.as_ref()).is_some());
    }
}

/// The register refuses a roll and a takeover over a quarantined Hot head and a wake and a private restore over a parked
/// one, whoever sends them, and keeps the head for its resolution. An unreadable Standing refuses too.
#[tokio::test(start_paused = true)]
async fn no_seal_but_a_resolution_passes_a_quarantined_head() {
    use crate::{CellLimits, PoolLog, head_annex::STANDING_TAG};

    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = PoolLog::new(tier.log().unwrap(), keepers.identities(), CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(53));
    let standing = |body: &str| Bytes::from([STANDING_TAG, body.as_bytes()].concat());
    let marked = || standing(r#"{"Live":{"service":"s","quarantine":{"evidence_digest":[]}}}"#);
    let unmarked = || standing(r#"{"Live":{"service":"s","quarantine":null}}"#);
    let cold = log.compare_control_annex(log.create(Bytes::from_static(b"root")).await.unwrap(), marked()).await.unwrap();
    let refused = log.seal_hot_decided(&cold).await.err().unwrap();
    assert!(crate::refusal::refused_by_quarantine(&refused), "{refused:?}");
    let registers = log.scoped_heads().unwrap();
    let epoch = log.observe_head().await.unwrap().writer_epoch.0;
    let refused = registers.begin_restore(&log.db, cold.version, [7; 32], epoch).await.err().unwrap();
    assert!(crate::refusal::refused_by_quarantine(&refused.into()), "{:?}", log.head().await);
    assert_eq!(log.head().await.unwrap(), cold, "neither the wake nor the restore claim changed the parked head");

    let cold = log.compare_control_annex(cold, unmarked()).await.unwrap();
    let Sealed::Hot { head: hot, writer: _writer } = log.seal_hot_decided(&cold).await.unwrap() else { panic!("a hot seal") };
    let from = hot.value.segment().unwrap().id;
    assert!(!log.quarantined().await.unwrap());

    let marked = log.compare_control_annex(hot, marked()).await.unwrap();
    assert!(log.quarantined().await.unwrap());
    let refused = log.seal_roll(marked.version, from).await.err().unwrap();
    assert!(crate::refusal::refused_by_quarantine(&refused), "{refused:?}");
    let refused = log.seal_hot_decided(&marked).await.err().unwrap();
    assert!(crate::refusal::refused_by_quarantine(&refused), "{refused:?}");
    assert_eq!(log.head().await.unwrap(), marked);

    let unreadable = log.compare_control_annex(marked, Bytes::from_static(b"unknown")).await.unwrap();
    assert!(log.quarantined().await.is_err());
    assert!(log.seal_roll(unreadable.version, from).await.is_err());
    assert_eq!(log.head().await.unwrap(), unreadable);

    let cleared = log.compare_control_annex(unreadable, unmarked()).await.unwrap();
    assert!(log.seal_roll(cleared.version, from).await.unwrap().into_head().version > cleared.version);
}

#[tokio::test(start_paused = true)]
async fn a_controlled_park_selects_the_standing_at_the_epoch_ending_seal() {
    use crate::{CellLimits, PoolLog, head_annex::HeadAnnex, scoped_head::RecordedCut};
    use {logkeeper_proto::Head, logkeeper_contract::Lsn};

    let cell = cell_named("cell");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let pool = pool_named("pool");
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = PoolLog::new(tier.log().unwrap(), keepers.identities(), CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(51));
    let born = log.create(Bytes::from_static(b"root")).await.unwrap();
    let Sealed::Hot { head, writer: _writer } = log.seal(born.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
        else { panic!("expected a serving epoch"); };
    let segment = head.value.segment().unwrap();
    let fenced = log.fence(&segment).await.unwrap();
    let (end, chain) = crate::fenced_end(log.verifier.as_ref(), &segment, fenced).unwrap();
    let park = crate::ParkedRoot::assumed(Bytes::from_static(b"parked"), end, chain, Lsn(0));
    let mut newer = HeadAnnex::default();
    newer.control = crate::head_annex::Control::standing(
        [crate::head_annex::STANDING_TAG, br#"{"Live":{"service":"s","quarantine":null}}"#].concat().into(),
    );
    let newer = log.heads().set_annex(&log.db, head.version, newer.encode().unwrap()).await.unwrap();
    let standing = Bytes::from_static(b"suspended at the park seal");
    let stale = log.seal_parked_with_standing(head.version, park.clone(), RecordedCut::default(), standing.clone()).await.unwrap_err();
    assert!(matches!(stale, WriteFailure::Definite(Cause::HeadMoved { .. })));
    assert_eq!(log.head().await.unwrap(), newer);

    let parked = log.seal_parked_with_standing(newer.version, park, RecordedCut::default(), standing.clone()).await.unwrap();
    let selected = log.observe_head().await.unwrap();
    assert!(matches!(parked.value, Head::Sealed { .. }));
    assert_eq!(parked.version.0, newer.version.0 + 1);
    assert_eq!(selected.last_seal, parked.version);
    assert_eq!(selected.head, parked);
    assert_eq!(log.control_annex(&selected.head).await.unwrap(), standing);
}

/// A segment reader that, inside the seal lookup, reads the head register both on the lookup's task and on another task.
struct ConcurrentHeadRead {
    inner: Arc<dyn logkeeper_proto::SegmentReads>,
    registers: Arc<crate::scoped_head::ScopedHeadRegisters>,
    key: String,
    seen_by_lookup: parking_lot::Mutex<Option<logkeeper_proto::HeadRecord>>,
    seen_by_other_task: parking_lot::Mutex<Option<logkeeper_proto::HeadRecord>>,
}

impl logkeeper_proto::SegmentReads for ConcurrentHeadRead {
    fn query<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::Query>> {
        self.inner.query(segment)
    }
    fn read<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, from: logkeeper_contract::Lsn, max: usize) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::AcceptedPage>> {
        self.inner.read(segment, from, max)
    }
    fn read_sealed<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, sealed: &'a logkeeper_proto::NamedCheckpoint, from: logkeeper_contract::Lsn, max: usize) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::AcceptedPage>> {
        self.inner.read_sealed(segment, sealed, from, max)
    }
    fn predecessor<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<Option<logkeeper_proto::SegmentRef>>> {
        self.inner.predecessor(segment)
    }
    fn genesis<'a>(&'a self, log_ref: &'a logkeeper_contract::LogRef, segment: logkeeper_contract::SegmentId, members: &'a [logkeeper_contract::Member]) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::SegmentRef>> {
        self.inner.genesis(log_ref, segment, members)
    }
    fn latest_seal<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<Option<logkeeper_contract::BatchSeal>>> {
        self.inner.latest_seal(segment)
    }
    fn seals_after<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, after: logkeeper_contract::Lsn, through: logkeeper_contract::Lsn, max: usize) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<Vec<logkeeper_contract::BatchSeal>>> {
        self.inner.seals_after(segment, after, through, max)
    }
    fn seal_holding<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, at: logkeeper_contract::Lsn) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_contract::BatchSeal>> {
        Box::pin(async move {
            let (raw, _) = bijection_object_store::Objects::get(self.registers.as_ref(), &self.key).await.unwrap().unwrap();
            *self.seen_by_lookup.lock() = logkeeper_proto::HeadRecord::decode(&raw);
            let (registers, key) = (Arc::clone(&self.registers), self.key.clone());
            let (raw, _) = tokio::spawn(async move { bijection_object_store::Objects::get(registers.as_ref(), &key).await }).await.unwrap().unwrap().unwrap();
            *self.seen_by_other_task.lock() = logkeeper_proto::HeadRecord::decode(&raw);
            self.inner.seal_holding(segment, at).await
        })
    }
    fn plain_batch<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, at: logkeeper_contract::Lsn) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_contract::PlainBatch>> {
        self.inner.plain_batch(segment, at)
    }
    fn plain_batch_sealed<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, sealed: &'a logkeeper_proto::NamedCheckpoint, at: logkeeper_contract::Lsn) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_contract::PlainBatch>> {
        self.inner.plain_batch_sealed(segment, sealed, at)
    }
    fn recovery_bound<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, held: &'a logkeeper_contract::BatchSeal) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_contract::BatchSeal>> {
        self.inner.recovery_bound(segment, held)
    }
    fn stamp<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::Stamps>> {
        self.inner.stamp(segment)
    }
    fn open_votes<'a>(
        &'a self, segment: &'a logkeeper_proto::SegmentRef, max_links: usize,
    ) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<Option<(logkeeper_contract::Lsn, logkeeper_proto::HeldVotes)>>> {
        self.inner.open_votes(segment, max_links)
    }
    fn quorum_fence<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::QuorumFenceOutcome>> {
        self.inner.quorum_fence(segment)
    }
}

#[tokio::test(start_paused = true)]
async fn a_seal_lookup_on_a_stale_observation_leaves_other_tasks_head_register_reads_current() {
    use logkeeper_contract::{Lsn, Record};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let registers = tier.scoped_heads();
    let mut log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(registers.clone()).database(uuid::Uuid::from_u128(77));
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
    let Sealed::Hot { writer, .. } = log.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
        else { panic!("expected a writer"); };
    writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"held"), [3; 32])]).unwrap().await.unwrap();
    let stale = log.observe_head().await.unwrap();
    let current = log.heads().set_annex(&log.db, stale.head.version, stale.head.annex.clone()).await.unwrap();
    assert!(current.version > stale.head.version);

    let reads = Arc::new(ConcurrentHeadRead {
        inner: Arc::clone(log.segments()), registers: registers.clone(), key: logkeeper_proto::head_key(&log.log_ref()),
        seen_by_lookup: parking_lot::Mutex::new(None), seen_by_other_task: parking_lot::Mutex::new(None),
    });
    log.set_fixture_segments(reads.clone());
    let crate::HistoryRead::Held((_, seal)) = log.seal_holding_from(&stale, Lsn(1)).await.unwrap() else {
        panic!("expected held seal");
    };
    assert_eq!(seal.last, Lsn(1));
    assert_eq!(reads.seen_by_lookup.lock().clone().unwrap().version, stale.head.version);
    assert_eq!(reads.seen_by_other_task.lock().clone().unwrap().version, current.version);
}

/// A segment reader whose quorum-fence round answers what the test sets, and delegates everything else.
struct ScriptedFenceRound {
    inner: Arc<dyn logkeeper_proto::SegmentReads>,
    round: parking_lot::Mutex<Option<logkeeper_proto::ReadResult<logkeeper_proto::QuorumFenceOutcome>>>,
}

impl logkeeper_proto::SegmentReads for ScriptedFenceRound {
    fn query<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::Query>> {
        self.inner.query(segment)
    }
    fn read<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, from: logkeeper_contract::Lsn, max: usize) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::AcceptedPage>> {
        self.inner.read(segment, from, max)
    }
    fn read_sealed<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, sealed: &'a logkeeper_proto::NamedCheckpoint, from: logkeeper_contract::Lsn, max: usize) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::AcceptedPage>> {
        self.inner.read_sealed(segment, sealed, from, max)
    }
    fn predecessor<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<Option<logkeeper_proto::SegmentRef>>> {
        self.inner.predecessor(segment)
    }
    fn genesis<'a>(&'a self, log_ref: &'a logkeeper_contract::LogRef, segment: logkeeper_contract::SegmentId, members: &'a [logkeeper_contract::Member]) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::SegmentRef>> {
        self.inner.genesis(log_ref, segment, members)
    }
    fn latest_seal<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<Option<logkeeper_contract::BatchSeal>>> {
        self.inner.latest_seal(segment)
    }
    fn seals_after<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, after: logkeeper_contract::Lsn, through: logkeeper_contract::Lsn, max: usize) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<Vec<logkeeper_contract::BatchSeal>>> {
        self.inner.seals_after(segment, after, through, max)
    }
    fn seal_holding<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, at: logkeeper_contract::Lsn) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_contract::BatchSeal>> {
        self.inner.seal_holding(segment, at)
    }
    fn plain_batch<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, at: logkeeper_contract::Lsn) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_contract::PlainBatch>> {
        self.inner.plain_batch(segment, at)
    }
    fn plain_batch_sealed<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, sealed: &'a logkeeper_proto::NamedCheckpoint, at: logkeeper_contract::Lsn) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_contract::PlainBatch>> {
        self.inner.plain_batch_sealed(segment, sealed, at)
    }
    fn recovery_bound<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef, held: &'a logkeeper_contract::BatchSeal) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_contract::BatchSeal>> {
        self.inner.recovery_bound(segment, held)
    }
    fn stamp<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::Stamps>> {
        self.inner.stamp(segment)
    }
    fn open_votes<'a>(
        &'a self, segment: &'a logkeeper_proto::SegmentRef, max_links: usize,
    ) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<Option<(logkeeper_contract::Lsn, logkeeper_proto::HeldVotes)>>> {
        self.inner.open_votes(segment, max_links)
    }
    fn quorum_fence<'a>(&'a self, segment: &'a logkeeper_proto::SegmentRef) -> logkeeper_proto::BoxFuture<'a, logkeeper_proto::ReadResult<logkeeper_proto::QuorumFenceOutcome>> {
        let scripted = self.round.lock().take();
        Box::pin(async move {
            match scripted {
                Some(round) => round,
                None => self.inner.quorum_fence(segment).await,
            }
        })
    }
}

async fn serving_database(keepers: &MemoryKeepers, id: u128) -> (crate::DatabaseLog, logkeeper_proto::SegmentRef, Box<dyn logkeeper_proto::Writer>) {
    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let tier = tier(keepers, &cell, &pool, &cell);
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(id));
    let born = log.create(Bytes::from_static(b"root")).await.unwrap();
    let Sealed::Hot { head, writer } = log.seal(born.version, Next::Open { checkpoint: None, last_allowed: None }).await.unwrap()
        else { panic!("expected a serving epoch"); };
    (log, head.value.segment().unwrap(), writer)
}

#[tokio::test(start_paused = true)]
async fn a_quorum_fence_is_certified_at_the_fenced_end_only_once_a_quorum_fenced_and_writes_nothing() {
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell_named("cell"))).unwrap();
    let (log, segment, _writer) = serving_database(&keepers, 61).await;
    let other = log.sibling(uuid::Uuid::from_u128(62));
    assert!(matches!(other.fence(&segment).await, Err(logkeeper_proto::WriteFailure::Definite(logkeeper_proto::Cause::NotInScope))));
    let before = log.observe_head().await.unwrap().into_head();
    assert_eq!(log.quorum_fence(&segment).await, Ok(crate::QuorumFenced::Unknown), "an open segment is never certified");
    assert_eq!(log.observe_head().await.unwrap().head, before, "an unknown round fences nothing");
    let fenced = log.fence(&segment).await.unwrap();
    let (end, chain) = crate::fenced_end(log.verifier.as_ref(), &segment, fenced).unwrap();
    assert_eq!(
        log.quorum_fence(&segment).await,
        Ok(crate::QuorumFenced::Certified { segment: segment.id, end, chain }),
    );
    assert_eq!(log.observe_head().await.unwrap().head, before, "the certified round wrote nothing");
}

#[tokio::test(start_paused = true)]
async fn a_quorum_fence_acts_only_on_a_certificate_that_verifies_again_here() {
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell_named("cell"))).unwrap();
    let (mut log, segment, _writer) = serving_database(&keepers, 62).await;
    let scripted = Arc::new(ScriptedFenceRound { inner: Arc::clone(log.segments()), round: parking_lot::Mutex::new(None) });
    log.set_fixture_segments(scripted.clone());

    let forged = logkeeper_proto::QuorumFence {
        segment: segment.id,
        certificate: logkeeper_contract::FenceCertificate { replies: Vec::new() },
    };
    *scripted.round.lock() = Some(Ok(logkeeper_proto::QuorumFenceOutcome::Certified(forged)));
    assert_eq!(log.quorum_fence(&segment).await, Err(Cause::InvalidFence), "a certificate without a quorum is never acted on");

    *scripted.round.lock() = Some(Err(Cause::Corrupted));
    assert_eq!(log.quorum_fence(&segment).await, Err(Cause::Corrupted), "contradicting fenced positions stay corrupted");

    let mut foreign = segment.clone();
    foreign.genesis.log_ref.log = LogId(63);
    assert_eq!(log.quorum_fence(&foreign).await, Err(Cause::Corrupted), "another database's segment is never this one's proof");
}

/// The key with which the operator of the test cell signs that a store was destroyed.
fn operator() -> logkeeper_contract::Signer { logkeeper_contract::Signer::from_seed(&[42; 32]) }

/// A configuration that counts what [`operator`] signed.
fn heeding_the_operator() -> LogConfig {
    let mut config = LogConfig::new(Q);
    config.operator_key = Some(operator().public_key());
    config
}

/// The operator's word that the stores of `members` are destroyed.
fn destroyed(cell: &CellName, members: &[logkeeper_contract::Member]) -> Vec<logkeeper_proto::StoreDestroyed> {
    members.iter().map(|member| logkeeper_proto::StoreDestroyed::sign(cluster(cell), member.keeper, member.store, &operator())).collect()
}

/// A declared loss can give up the segment before the lost one only when no member of it answers and the operator signed for the
/// store of each. A member that still answers keeps the segment, whatever was signed, and so does one that comes back later.
#[tokio::test(start_paused = true)]
async fn a_replaced_segment_is_given_up_only_when_each_silent_store_is_signed_for_and_none_answers() {
    use crate::{RootBasis, lost_end::{GivenUp, Survivor}, unread::UndecidedOn};
    use logkeeper_contract::{Lsn, Record};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell: cell.clone(), pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(74));
    let mut head = log.create(Bytes::from_static(b"root")).await.unwrap();
    for position in 1..=2 {
        let Sealed::Hot { head: hot, writer } = log.seal_hot_decided(&head).await.unwrap() else { panic!("a hot seal") };
        writer.send(Lsn(position), vec![Record::new(Bytes::from_static(b"x"), [0; 32])]).unwrap().await.unwrap();
        head = hot;
        drop(writer);
        silence().await;
    }
    let hot = head.value.segment().unwrap().genesis;
    let end = hot.replaced_end().unwrap();
    let members = end.genesis().members.clone();
    let words = destroyed(&cell, &members);
    let waits = async |words: &[logkeeper_proto::StoreDestroyed]| {
        log.account_replaced(&hot, Lsn(1), words).await.unwrap().unwrap_err().waits
    };

    assert_eq!(waits(&words).await, UndecidedOn::Copy, "every store answers, so the words are false");
    for member in &members[..2] { keepers.stop(member.keeper); }
    assert_eq!(waits(&words).await, UndecidedOn::Copy, "the last store has the record");

    keepers.stop(members[2].keeper);
    assert_eq!(waits(&words[..2]).await, UndecidedOn::Silence, "nobody signed for the last store");
    assert_eq!(waits(&[]).await, UndecidedOn::Silence, "silence alone proves nothing");

    let given_up = log.account_replaced(&hot, Lsn(1), &words).await.unwrap().unwrap();
    let survivor = Survivor::of(&RootBasis::Empty).unwrap();
    assert!(given_up.accounts_for(&end, survivor));
    let record = serde_json::to_value(&given_up).unwrap();
    assert_eq!((record["from"].as_u64(), record["through"].as_u64()), (Some(1), Some(1)));
    assert_eq!(serde_json::from_value::<GivenUp>(record.clone()).unwrap(), given_up);
    let mut short = record;
    short["through"] = 0.into();
    assert!(!serde_json::from_value::<GivenUp>(short).unwrap().accounts_for(&end, survivor), "it stops below the end");

    keepers.restart(members[1].keeper);
    assert_eq!(waits(&words).await, UndecidedOn::Copy, "a store that answers late still counts");
}

/// An empty segment lies between the lost one and the records. Its members store nothing, and that says nothing about the
/// older segment, whose keepers still hold an acknowledged record.
#[tokio::test(start_paused = true)]
async fn giving_up_a_replaced_segment_never_reaches_the_records_of_an_older_one() {
    use logkeeper_contract::{Lsn, Record};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(77));
    let mut head = log.create(Bytes::from_static(b"root")).await.unwrap();
    for records in [1, 0, 0] {
        let Sealed::Hot { head: hot, writer } = log.seal_hot_decided(&head).await.unwrap() else { panic!("a hot seal") };
        for position in 1..=records {
            writer.send(Lsn(position), vec![Record::new(Bytes::from_static(b"x"), [0; 32])]).unwrap().await.unwrap();
        }
        head = hot;
        drop(writer);
        silence().await;
    }
    let hot = head.value.segment().unwrap().genesis;
    let end = hot.replaced_end().unwrap();
    assert_eq!((end.genesis().base, end.through), (Lsn(2), Lsn(1)), "the replaced segment is empty");
    let members = end.genesis().members.clone();
    for member in &members { keepers.stop(member.keeper); }

    // The range names nothing of the replaced segment, or reaches into the older one. Neither is a loss to give up.
    let words = destroyed(&cell, &members);
    for from in [Lsn(1), Lsn(2)] {
        assert_eq!(log.account_replaced(&hot, from, &words).await.unwrap_err().code, crate::log_error(Cause::InvalidBasis).code);
    }
}

/// A member that came back has a copy, whatever it answers and however badly, so the segment before the lost one has no proof and
/// the cell has nothing to seal. Once that member is gone again there is one, and the End gives both segments up.
#[tokio::test(start_paused = true)]
async fn a_member_that_comes_back_before_the_loss_is_sealed_leaves_no_proof_to_seal_it_with() {
    use crate::{RootBasis, lost_end::{LostSegment, Survivor}, succession::Successor, proven_root::RootedCheckpoint, unread::UndecidedOn};
    use logkeeper::{KeeperPort, PortError};
    use {logkeeper_proto::{BoxFuture, Head, LossEvidence}, logkeeper_contract::{IdentitySignature, KeyDigest, Lsn, Record, SignKind}};
    use logkeeper_proto::{SegReply, SegRequest};

    struct Probes {
        port: Arc<dyn KeeperPort>,
        malformed: std::sync::Mutex<Option<KeeperId>>,
        stalled: std::sync::Mutex<Option<KeeperId>>,
    }

    impl KeeperPort for Probes {
        fn key(&self) -> KeyDigest { self.port.key() }
        fn node(&self) -> NodeId { self.port.node() }
        fn sign(&self, kind: SignKind, bytes: &[u8]) -> std::io::Result<IdentitySignature> {
            self.port.sign(kind, bytes)
        }
        fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, Result<SegReply, PortError>> {
            if *self.malformed.lock().unwrap() == Some(keeper) && matches!(&request, SegRequest::Absence { .. }) {
                return Box::pin(async { Err(PortError::InvalidReply) });
            }
            self.port.call(keeper, request)
        }
        fn call_member<'a>(
            &'a self, member: &logkeeper_contract::Member, request: SegRequest, progress: &'a logkeeper_proto::ReplyProgress,
        ) -> BoxFuture<'a, Result<SegReply, PortError>> {
            if *self.stalled.lock().unwrap() == Some(member.keeper) && matches!(&request, SegRequest::Absence { .. }) {
                progress.mark_started();
                return Box::pin(std::future::pending());
            }
            self.call(member.keeper, request)
        }
    }

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(9, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let port = keepers.port([1; 32], NodeId(1), cluster(&cell), group_id(&pool));
    let (registers, keys) = (Arc::new(MemoryRegisters::new()), Arc::new(MemorySegmentKeys::new()));
    let probes = Arc::new(Probes {
        port: port.clone(), malformed: std::sync::Mutex::new(None), stalled: std::sync::Mutex::new(None),
    });
    let open = |placed: &[logkeeper_contract::Member]| {
        let tier = LogTier::new(
            super::KeeperBoundary::standard(port.clone(), Placement::Static(placed.to_vec())), registers.clone(), cell.clone(),
            pool.clone(), 1000, heeding_the_operator(), keepers.identities(), keys.clone(),
            crate::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap();
        let log = crate::PoolLog::new(
            tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell: cell.clone(), pool: pool.clone() },
        ).with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(75));
        (tier, log)
    };
    let all = keepers.members();
    let (_first_tier, first) = open(&all[..3]);
    let cold = first.create(Bytes::from_static(b"root")).await.unwrap();
    let Sealed::Hot { head, writer } = first.seal_hot_decided(&cold).await.unwrap() else { panic!("a hot seal") };
    writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"acknowledged"), [0; 32])]).unwrap().await.unwrap();
    drop(writer);
    tokio::time::sleep(Q * 3).await;
    let (_second_tier, second) = open(&all[3..]);
    let Sealed::Hot { head, writer } = second.seal_hot_decided(&head).await.unwrap() else { panic!("a hot seal") };
    drop(writer);
    silence().await;

    let hot = head.value.segment().unwrap().genesis;
    let end = hot.replaced_end().unwrap();
    let replaced = end.genesis().members.clone();
    assert!(replaced.iter().all(|member| !hot.members.contains(member)), "the two segments share no keeper");
    for member in replaced.iter().chain(&hot.members[..2]) { keepers.stop(member.keeper); }
    for word in destroyed(&cell, &replaced) { second.attest_store_destroyed(&word).await.unwrap(); }
    let account = async || second.account_replaced(&hot, Lsn(1), &[]).await.unwrap();
    account().await.unwrap();

    *probes.malformed.lock().unwrap() = Some(replaced[0].keeper);
    assert_eq!(account().await.unwrap_err().waits, UndecidedOn::Copy, "an answer that nobody can decode is an answer");
    *probes.malformed.lock().unwrap() = None;

    *probes.stalled.lock().unwrap() = Some(replaced[0].keeper);
    assert_eq!(account().await.unwrap_err().waits, UndecidedOn::Copy, "so is one that never ends");
    *probes.stalled.lock().unwrap() = None;

    keepers.restart(replaced[1].keeper);
    assert_eq!(account().await.unwrap_err().waits, UndecidedOn::Copy, "the store is there after all");
    assert_eq!(second.head().await.unwrap(), head, "a proof that fails writes nothing");

    keepers.stop(replaced[1].keeper);
    let given_up = account().await.unwrap();
    let order = Bytes::from(serde_json::to_vec(&serde_json::json!({
        "predecessor": head.version.0, "segment": LostSegment::of(&hot),
        "survivor": Survivor::of(&RootBasis::Empty).unwrap(), "start_version": 100, "given_up": given_up,
    })).unwrap());
    let ending = LogEnding::Lost {
        evidence: LossEvidence {
            keepers: hot.members[..2].iter().map(|member| member.keeper).collect(), statement: Bytes::from_static(b"terminated"),
        },
        durable: RootedCheckpoint::rootless(end.clone()),
        successor: Some(Successor { pool: pool.clone(), db: uuid::Uuid::from_u128(76) }),
    };
    second.seal_terminal_at(head.version, ending, end.through, order).await.unwrap();
    let ended = second.head().await.unwrap().value;
    assert_eq!(ended.unrooted_segment(), Some(end.genesis()));
    assert!(matches!(&ended, Head::Ended { cut, .. } if cut.through == end.through));
}

/// The segments that Logkeeper has on record for `log`.
async fn on_record(log: &crate::DatabaseLog) -> BTreeSet<u128> {
    log.scoped_heads().unwrap().segments_on_record(&log.log_ref()).await.unwrap().entries().iter().map(|entry| entry.segment.0).collect()
}

/// Disposes of the ended `log`, which has no successor, until nothing of it is owed.
async fn dispose(log: &crate::DatabaseLog, given_up: &crate::database_scope::HistoryGivenUp) {
    let children = crate::settled_children::SettledChildren::of(log.database(), &log.head().await.unwrap(), &[]).unwrap();
    for _ in 0..8 {
        if log.dispose(given_up, &children).await.unwrap().retirement.is_complete() { return; }
        silence().await;
    }
    panic!("the keepers never settled the disposal");
}

fn interrupted_head_write() -> (Arc<CutBeforeWrite>, crate::DatabaseLog) {
    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let store = Arc::new(CutBeforeWrite::default());
    let tier = LogTier::new(
        super::KeeperBoundary::standard(
            keepers.port([1; 32], NodeId(1), cluster(&cell), group_id(&pool)), Placement::Static(keepers.members()),
        ),
        store.clone(), cell.clone(), pool.clone(), 1000, LogConfig::new(Q), keepers.identities(),
        Arc::new(MemorySegmentKeys::new()),
        crate::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap();
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(71));
    (store, log)
}

#[tokio::test(start_paused = true)]
async fn a_resume_whose_wake_was_lost_wakes_again_on_another_segment() {
    use crate::database_scope::ResumeSeat;

    let (store, log) = interrupted_head_write();
    log.create(Bytes::from_static(b"root")).await.unwrap();
    let cold = log.observe_head().await.unwrap();
    let pending = Bytes::from_static(b"verified resume");
    log.begin_resume(&cold, pending.clone()).await.unwrap();
    let selected = log.observe_head().await.unwrap();
    *store.armed.lock().unwrap() = Some(logkeeper_proto::locator::head_key(&log.log_ref()));
    assert!(log.resume_seat_at(&selected).await.is_err());
    *store.armed.lock().unwrap() = None;

    let kept = log.withdraw_unmarked_restores().await.unwrap_err();
    assert_eq!(HeadRefusal::from(kept), Ruling::Resuming.into());
    let lost = on_record(&log).await;
    assert_eq!(lost.len(), 1, "the record came before the swap that was lost");
    assert_eq!(log.head().await.unwrap(), selected.head);
    assert_eq!(log.control_annex(&selected.head).await.unwrap(), pending);
    let ResumeSeat::Installed { head, .. } = log.resume_seat_at(&selected).await.unwrap()
        else { panic!("the same Resume still selects its wake"); };
    let installed = head.value.segment().unwrap().id.0;
    assert!(!lost.contains(&installed));
    assert_eq!(on_record(&log).await, lost.into_iter().chain([installed]).collect());
}

/// A process that ends between the record of a segment and the head swap leaves the head as it was and a segment on record that
/// no head installed. The next seal goes on, and the disposal of the ended log takes both.
#[tokio::test(start_paused = true)]
async fn a_crash_between_the_record_and_the_swap_leaves_no_installed_segment_off_the_record() {
    use logkeeper_contract::Lsn;

    let (store, log) = interrupted_head_write();
    let cold = log.create(Bytes::from_static(b"root")).await.unwrap();

    *store.armed.lock().unwrap() = Some(logkeeper_proto::locator::head_key(&log.log_ref()));
    assert!(log.seal_hot_decided(&cold).await.is_err());
    assert_eq!(log.head().await.unwrap(), cold, "the swap never landed");
    let lost = on_record(&log).await;
    assert_eq!(lost.len(), 1, "the record came first");
    *store.armed.lock().unwrap() = None;

    let Sealed::Hot { head, writer } = log.seal_hot_decided(&cold).await.unwrap() else { panic!("a hot seal") };
    drop(writer);
    let recorded: BTreeSet<u128> = lost.into_iter().chain([head.value.segment().unwrap().id.0]).collect();
    assert_eq!(on_record(&log).await, recorded);

    silence().await;
    let order = serde_json::json!({ "predecessor": head.version.0 }).to_string();
    log.seal_terminal_at(head.version, LogEnding::Drop { through: Lsn(0) }, Lsn(0), order.into()).await.unwrap();
    dispose(&log, &crate::database_scope::HistoryGivenUp::fixture(log.database(), Lsn(0))).await;
    for segment in recorded {
        assert!(log.segment_key_state(&log.db, logkeeper_contract::SegmentId(segment)).await.is_tombstoned());
    }
}

/// A log of three segments ends, and then no keeper answers. The disposal finds all three on Logkeeper's record, retires each key
/// and owes each segment's stores. It is done once they answer.
#[tokio::test(start_paused = true)]
async fn an_ended_log_loses_every_key_while_no_keeper_answers_and_owes_the_stores() {
    use crate::{database_scope::HistoryGivenUp, settled_children::SettledChildren};
    use logkeeper_contract::{Lsn, Record};

    let cell = cell_named("cell");
    let pool = pool_named("pool");
    let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster(&cell)).unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool })
        .with_scoped_heads(tier.scoped_heads()).database(uuid::Uuid::from_u128(72));
    let mut head = log.create(Bytes::from_static(b"root")).await.unwrap();
    let mut installed = Vec::new();
    for position in 1..=3 {
        let Sealed::Hot { head: hot, writer } = log.seal_hot_decided(&head).await.unwrap() else { panic!("a hot seal") };
        installed.push(writer.segment().id.0);
        writer.send(Lsn(position), vec![Record::new(Bytes::from_static(b"x"), [0; 32])]).unwrap().await.unwrap();
        head = hot;
        drop(writer);
        silence().await;
    }
    let end = Lsn(3);
    let evidence = serde_json::json!({ "predecessor": head.version.0 }).to_string();
    log.seal_terminal_at(head.version, LogEnding::Drop { through: end }, Lsn(0), evidence.into())
        .await.unwrap();
    for member in keepers.members() { keepers.stop(member.keeper); }

    let ended = log.head().await.unwrap();
    let given_up = HistoryGivenUp::fixture(log.database(), end);
    let mut other_head = ended.clone();
    other_head.version.0 += 1;
    for foreign in [
        SettledChildren::of(uuid::Uuid::from_u128(73), &ended, &[]).unwrap(), SettledChildren::of(log.database(), &other_head, &[]).unwrap(),
    ] {
        assert!(matches!(log.dispose(&given_up, &foreign).await, Err(WriteFailure::Definite(Cause::InvalidBasis))), "judged on another end");
    }
    let children = SettledChildren::of(log.database(), &ended, &[]).unwrap();
    let owed = log.dispose(&given_up, &children).await.unwrap().retirement;
    assert!(!owed.is_complete());
    for segment in installed.iter().copied().map(logkeeper_contract::SegmentId) {
        assert!(owed.owes(segment), "no store said that it dropped the segment");
        assert!(log.segment_key_state(&log.db, segment).await.is_tombstoned());
    }
    assert_eq!(on_record(&log).await, installed.into_iter().collect());

    for member in keepers.members() { keepers.restart(member.keeper); }
    dispose(&log, &given_up).await;
    assert!(on_record(&log).await.is_empty());
}
