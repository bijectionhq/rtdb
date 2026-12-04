//! The adapter's surface over in-process Logkeeper keepers.

use std::{sync::Arc, time::Duration};

use logkeeper_contract::next::log as contract;
use signed_logkeeper::stream::log::{memory::MemoryKeepers, register::MemoryRegisters};

use super::{LogConfig, LogTier};
use bytes::Bytes;

use crate::log::{CellId, DbId, HeadVersion, Log, LogError, LogLimits, Lsn, Next, NodeId, PoolId, WriterKey};

const Q: Duration = Duration::from_millis(1000);

const LIMITS: LogLimits = LogLimits {
    quiet_ms: 1000, quota_bytes: 64 << 20, max_record_bytes: 1 << 20, db_log: crate::LogId(1),
};

#[test]
fn a_trimmed_or_punctured_read_is_a_dropped_segments() {
    assert_eq!(super::error(contract::LogError::Trimmed { base: Lsn(4) }), LogError::Trimmed { base: Lsn(4) });
    assert_eq!(super::error(contract::LogError::Punctured), LogError::Punctured);
    for refusal in [contract::LogError::ForkParent, contract::LogError::RootUnavailable, contract::LogError::InvalidBasis] {
        assert_ne!(super::error(refusal), LogError::Unavailable, "a basis refusal stays definite");
    }
}

fn tier(keepers: &MemoryKeepers, cell: &CellId, pool: &PoolId, caller_cell: &CellId) -> LogTier {
    tier_with(keepers, cell, pool, caller_cell, LogConfig::new(Q))
}

fn tier_with(keepers: &MemoryKeepers, cell: &CellId, pool: &PoolId, caller_cell: &CellId, config: LogConfig) -> LogTier {
    let port = keepers.port([1; 32], NodeId(1), caller_cell.clone(), pool.clone());
    LogTier::new(
        port,
        Arc::new(MemoryRegisters::new()),
        keepers.members(),
        cell.clone(),
        LIMITS,
        config,
        keepers.identities(),
        Arc::new(super::super::MemorySegmentKeys::new()),
    )
    .unwrap()
}

#[test]
fn a_tier_on_keepers_hands_out_one_logkeeper_client_per_pool() {
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms);
    let cell = CellId::new("cell").unwrap();
    let pool = PoolId::new("pool").unwrap();
    let tier = tier(&keepers, &cell, &pool, &cell);
    let log = tier.log(&pool).unwrap();
    assert!(Arc::ptr_eq(&log, &tier.log(&pool).unwrap()));
}

#[tokio::test(start_paused = true)]
async fn a_keeper_witness_binds_the_cell_nonce_and_zone_quorum() {
    let cell = CellId::new("cell").unwrap();
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms).in_cell(cell.clone()).unwrap();
    let pool = PoolId::new("pool").unwrap();
    let log = tier(&keepers, &cell, &pool, &cell).log(&pool).unwrap();
    let nonce = [11; 32];
    let signed = log.witness(nonce).await.unwrap();
    let time = signed.check(&cell, &nonce, log.verifier()).unwrap();
    assert!(time.lo <= time.hi);
    assert_eq!(
        signed.check(&cell, &[12; 32], log.verifier()),
        Err(contract::LogError::Corrupted)
    );
    let other_cell = CellId::new("another-cell").unwrap();
    assert_eq!(signed.check(&other_cell, &nonce, log.verifier()), Err(contract::LogError::Corrupted));
    let other = tier(&keepers, &cell, &pool, &other_cell).log(&pool).unwrap();
    assert_eq!(other.witness(nonce).await, Err(LogError::NotInScope));
    assert!(keepers.all().is_empty());

    let members = keepers.members();
    for member in &members {
        assert!(keepers.wal(member.keeper).is_empty());
    }
    let remaining_zone = &members[0].zone;
    for member in members.iter().filter(|member| &member.zone != remaining_zone) {
        keepers.stop(member.keeper);
    }
    assert_eq!(log.witness([13; 32]).await, Err(LogError::Unavailable));
}

#[tokio::test(start_paused = true)]
async fn a_lost_cas_is_moved_with_the_head_it_lost_to() {
    let cell = CellId::new("cell").unwrap();
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms).in_cell(cell.clone()).unwrap();
    let pool = PoolId::new("pool").unwrap();
    let log = tier(&keepers, &cell, &pool, &cell).log(&pool).unwrap();
    let db = DbId(uuid::Uuid::from_u128(7));
    let created = log.create(db, Bytes::from_static(b"root")).await.unwrap();
    let stale = HeadVersion(created.version.0 + 1);
    let next = Next::Hot { writer: WriterKey([1; 32]), checkpoint: None };
    match log.seal(db, stale, next).await {
        Err(LogError::Moved { current }) => assert_eq!(*current, created),
        other => panic!("a CAS over a stale version is Moved with the current head, not {other:?}"),
    }
}

#[tokio::test]
async fn a_writer_rolls_within_the_roll_lead_of_its_segments_lifetime() {
    let cell = CellId::new("cell").unwrap();
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms).in_cell(cell.clone()).unwrap();
    let pool = PoolId::new("pool").unwrap();
    let mut config = LogConfig::new(Q);
    config.segment_lifetime = Duration::from_millis(800);
    let log = tier_with(&keepers, &cell, &pool, &cell, config).log(&pool).unwrap();
    let db = DbId(uuid::Uuid::from_u128(7));
    let created = log.create(db, Bytes::from_static(b"root")).await.unwrap();
    let woken = log.seal(db, created.version, Next::Hot { writer: WriterKey([1; 32]), checkpoint: None }).await.unwrap();
    let segment = woken.head.segment().unwrap();
    assert!(!log.needs_reseal(segment.id), "a fresh segment");
    tokio::time::sleep(Duration::from_millis(610)).await;
    assert!(log.needs_reseal(segment.id), "within the 200 ms roll lead of its 800 ms lifetime");
}
