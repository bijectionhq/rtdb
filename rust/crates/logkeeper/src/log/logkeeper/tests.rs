//! The adapter's own surface: the keepers list, the refusal mapping, and the tier's refusal while Logkeeper's §0 log
//! client has not landed. The lifecycle scenarios run against [`crate::log::memory::MemoryLog`].

use std::{sync::Arc, time::Duration};

use logkeeper_contract::next::log as contract;
use signed_logkeeper::stream::log::{memory::MemoryKeepers, register::MemoryRegisters};

use super::{LogConfig, LogTier};
use crate::log::{CellId, LogError, LogLimits, Lsn, NodeId, PoolId};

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

#[test]
fn a_tier_on_keepers_hands_out_one_logkeeper_client_per_pool() {
    let keepers = MemoryKeepers::new(6, 3, u64::try_from(Q.as_millis()).unwrap());
    let cell = CellId::new("cell").unwrap();
    let pool = PoolId::new("pool").unwrap();
    let port = keepers.port([1; 32], NodeId(1), cell.clone(), pool.clone());
    let tier = LogTier::new(port, Arc::new(MemoryRegisters::new()), keepers.members(), cell, LIMITS, LogConfig::new(Q),
        keepers.identities(), Arc::new(super::super::MemorySegmentKeys::new())).unwrap();
    let log = tier.log(&pool).unwrap();
    assert!(Arc::ptr_eq(&log, &tier.log(&pool).unwrap()));
}
