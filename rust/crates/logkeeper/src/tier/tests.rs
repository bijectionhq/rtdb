//! The tier's clients over in-process Logkeeper keepers.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use logkeeper::{LogConfig, MemoryRegisters};
use logkeeper_contract::{
    CellId, Clock, DbId, DbRef, HeadVersion, Heads, Next, NoRoots, NodeId, PoolId, Refusal, Scope, WriteError,
};
use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

use super::LogTier;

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
