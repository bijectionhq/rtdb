//! The tier's clients over in-process Logkeeper keepers.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use logkeeper::{HintStore, LogConfig, MemoryHints, MemoryRegisters};
use logkeeper_contract::{
    CellId, Clock, DbId, DbRef, HeadVersion, Heads, KeeperId, LOG_FORMAT, Next, NoRoots, NodeId, PoolId, Refusal, Scope,
    Sealed, WriteError,
};
use logkeeper_net::Discovery;
use logkeeper_proto::{HintState, KeeperHint};
use logkeeper_testkit::{
    CountingHints, CountingPort, CountingRegisters, CountingSegmentKeys, MemoryKeepers, MemorySegmentKeys,
};

use super::{HintDiscovery, LogTier};

const Q: Duration = Duration::from_millis(1000);

fn tier(keepers: &MemoryKeepers, cell: &CellId, pool: &PoolId, caller_cell: &CellId) -> LogTier {
    let port = keepers.port([1; 32], NodeId(1), caller_cell.clone(), pool.clone());
    LogTier::new(
        port,
        Arc::new(MemoryRegisters::new()),
        keepers.members(),
        cell.clone(),
        1000,
        LogConfig::new(Q),
        keepers.identities(),
        Arc::new(MemorySegmentKeys::new()),
        Arc::new(NoRoots),
    )
    .unwrap()
}

#[test]
fn a_tier_whose_writer_silence_is_not_the_cells_q_refuses_to_open() {
    let keepers = MemoryKeepers::new(6, 3, 1000);
    let (cell, pool) = (CellId::new("cell").unwrap(), PoolId::new("pool").unwrap());
    let open = |quiet_ms: u64| LogTier::new(
        keepers.port([1; 32], NodeId(1), cell.clone(), pool.clone()), Arc::new(MemoryRegisters::new()), keepers.members(),
        cell.clone(), quiet_ms, LogConfig::new(Q), keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
    );
    assert!(open(1000).is_ok());
    assert!(open(500).is_err(), "another writer silence");
    assert!(open(0).is_err(), "a q of zero");
}

#[test]
fn a_tier_on_keepers_hands_out_one_logkeeper_client_per_pool() {
    let keepers = MemoryKeepers::new(6, 3, 1000);
    let cell = CellId::new("cell").unwrap();
    let pool = PoolId::new("pool").unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = tier.log(&pool).unwrap();
    assert!(Arc::ptr_eq(&log, &tier.log(&pool).unwrap()));
}

#[tokio::test(start_paused = true)]
async fn a_keeper_witness_binds_the_cell_nonce_and_zone_quorum() {
    let cell = CellId::new("cell").unwrap();
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cell(cell.clone()).unwrap();
    let pool = PoolId::new("pool").unwrap();
    let scope = Scope { cell: cell.clone(), pool: pool.clone() };
    let log = tier(&keepers, &cell, &pool, &cell).log(&pool).unwrap();
    let verifier = keepers.identities();
    let nonce = [11; 32];
    let signed = log.witness(&scope, nonce).await.unwrap();
    let time = signed.check(&cell, &nonce, verifier.as_ref()).unwrap();
    assert!(time.lo <= time.hi);
    assert_eq!(signed.check(&cell, &[12; 32], verifier.as_ref()), Err(Refusal::Corrupted));
    let other_cell = CellId::new("another-cell").unwrap();
    assert_eq!(signed.check(&other_cell, &nonce, verifier.as_ref()), Err(Refusal::Corrupted));
    let other = tier(&keepers, &cell, &pool, &other_cell).log(&pool).unwrap();
    assert_eq!(other.witness(&scope, nonce).await, Err(Refusal::NotInScope));
    assert!(keepers.all().is_empty());

    let members = keepers.members();
    for member in &members {
        assert!(keepers.wal(member.keeper).is_empty());
    }
    let remaining_zone = &members[0].zone;
    for member in members.iter().filter(|member| &member.zone != remaining_zone) {
        keepers.stop(member.keeper);
    }
    assert_eq!(log.witness(&scope, [13; 32]).await, Err(Refusal::Unreachable));
}

#[tokio::test(start_paused = true)]
async fn a_lost_cas_is_head_moved_with_the_head_it_lost_to() {
    let cell = CellId::new("cell").unwrap();
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cell(cell.clone()).unwrap();
    let pool = PoolId::new("pool").unwrap();
    let log = tier(&keepers, &cell, &pool, &cell).log(&pool).unwrap();
    let db = DbRef { cell, pool, db: DbId(7) };
    let created = log.create(&db, Bytes::from_static(b"root")).await.unwrap();
    let stale = HeadVersion(created.version.0 + 1);
    match log.seal(&db, stale, Next::Hot { checkpoint: None }).await {
        Err(WriteError::Definite(Refusal::HeadMoved { current })) => assert_eq!(*current, created),
        other => panic!("a CAS over a stale version is HeadMoved with the current head, not {other:?}"),
    }
}

fn now_ms() -> u64 {
    u64::try_from(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()).unwrap()
}

fn hint(keeper: u128, zone: &str, expires_at_ms: u64) -> KeeperHint {
    KeeperHint {
        keeper: KeeperId(keeper),
        zone: zone.into(),
        address: format!("10.0.0.{keeper}:5448"),
        formats: vec![LOG_FORMAT],
        state: HintState::Serving,
        expires_at_ms,
        free: 10,
        load: 0,
        capacity: 10,
    }
}

#[tokio::test]
async fn a_keeper_outside_the_nodes_buckets_is_located_by_one_read_of_its_own_hint_per_zone() {
    let far = now_ms() + 60_000;
    let (zones, buckets) = (["a", "b", "c"], 16);
    let store = MemoryHints::new();
    for keeper in 1..=96u128 {
        store.publish_in("cell", &hint(keeper, zones[(keeper % 3) as usize], far), buckets, 0).await.unwrap();
    }
    let counted = CountingHints::new(Arc::new(store));
    let discovery = HintDiscovery::new(Arc::clone(&counted) as Arc<dyn HintStore>, "cell", buckets);
    let read: BTreeSet<u128> = discovery.read(NodeId(1), 1, now_ms()).await.unwrap().iter().map(|ranked| ranked.hint.keeper.0).collect();
    let outside = (1..=96).find(|keeper| !read.contains(keeper)).expect("one bucket a zone holds fewer than every keeper");
    counted.counts.take();

    assert_eq!(discovery.locate(KeeperId(outside)).await.unwrap(), format!("10.0.0.{outside}:5448"));
    let cost = counted.counts.take();
    assert!(cost.get("get").copied().unwrap_or(0) <= zones.len(), "at most one read of its hint per zone: {cost:?}");
    assert_eq!(cost.keys().copied().collect::<Vec<_>>(), vec!["get"], "and no listing: {cost:?}");

    assert_eq!(discovery.locate(KeeperId(outside)).await.unwrap(), format!("10.0.0.{outside}:5448"));
    assert!(counted.counts.take().is_empty(), "a located keeper is not read again");
    assert!(discovery.locate(KeeperId(1_000)).await.is_err(), "a keeper with no hint is not located");
}

/// The keeper, register, key-home and hint operations of one refresh and one wake of a cold database, on a cell that
/// already holds `others` awake databases.
async fn wake_cost(others: u64) -> [BTreeMap<&'static str, usize>; 4] {
    let cell = CellId::new("cell").unwrap();
    let keepers = MemoryKeepers::new(6, 3, 1000).in_cell(cell.clone()).unwrap();
    let pool = PoolId::new("pool").unwrap();
    let port = CountingPort::new(keepers.port([1; 32], NodeId(1), cell.clone(), pool.clone()));
    let registers = CountingRegisters::new(Arc::new(MemoryRegisters::new()));
    let keys = CountingSegmentKeys::new(Arc::new(MemorySegmentKeys::new()));
    let store = MemoryHints::new();
    for member in keepers.members() {
        store.publish_in("cell", &hint(member.keeper.0, &member.zone, now_ms() + 60_000), 1, 0).await.unwrap();
    }
    let hints = CountingHints::new(Arc::new(store));
    let discovery = HintDiscovery::new(Arc::clone(&hints) as Arc<dyn HintStore>, "cell", 1);
    let tier = LogTier::new(
        Arc::clone(&port), Arc::clone(&registers), Vec::new(), cell.clone(), 1000, LogConfig::new(Q), keepers.identities(),
        Arc::clone(&keys), Arc::new(NoRoots),
    )
    .unwrap();
    tier.refresh_keepers(&discovery, now_ms()).await.unwrap();
    let log = tier.log(&pool).unwrap();
    let wake = |db: u128| {
        let (log, db) = (Arc::clone(&log), DbRef { cell: cell.clone(), pool: pool.clone(), db: DbId(db) });
        async move {
            let created = log.create(&db, Bytes::from_static(b"root")).await.unwrap();
            (log, db, created.version)
        }
    };
    let mut writers = Vec::new();
    for other in 0..others {
        let (log, db, version) = wake(1_000 + u128::from(other)).await;
        match log.seal(&db, version, Next::Hot { checkpoint: None }).await.unwrap() {
            Sealed::Hot { writer, .. } => writers.push(writer),
            Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
        }
    }
    let (log, db, version) = wake(7).await;
    for counts in [&port.counts, &registers.counts, &keys.counts, &hints.counts] {
        counts.take();
    }

    tier.refresh_keepers(&discovery, now_ms()).await.unwrap();
    let Sealed::Hot { writer, .. } = log.seal(&db, version, Next::Hot { checkpoint: None }).await.unwrap() else {
        panic!("a wake returns the writer");
    };
    drop((writer, writers));
    [port.counts.take(), registers.counts.take(), keys.counts.take(), hints.counts.take()]
}

#[tokio::test(start_paused = true)]
async fn waking_a_cold_database_costs_the_same_operations_however_many_databases_the_cell_holds() {
    let alone = wake_cost(1).await;
    assert!(alone.iter().all(|counts| !counts.is_empty()), "the wake reads hints and writes a head, a key and a segment: {alone:?}");
    assert_eq!(wake_cost(64).await, alone, "keeper, register, key-home and hint operations, in that order");
}
