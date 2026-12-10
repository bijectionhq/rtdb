//! The physical erasure time bounds shared by all data planes.

use std::time::Duration;

use crate::timestamp::Timestamp;

/// The legal deadline bound from an erase's admission to physical unreadability (30 days).
pub const LEGAL_ERASURE_BOUND: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// Computes an erase's legal physical-unreadability deadline from its committed system time.
pub fn legal_erase_by(system_time: Timestamp) -> Timestamp {
    Timestamp(
        system_time
            .0
            .saturating_add(i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX)),
    )
}

/// The operational target from an erase's admission to its physical purge, past which the store alerts (24 hours).
pub const PURGE_TARGET: Duration = Duration::from_secs(24 * 60 * 60);

/// Computes an erase's operational purge target from its committed system time.
pub fn purge_target(system_time: Timestamp) -> Timestamp {
    Timestamp(system_time.0.saturating_add(i64::try_from(PURGE_TARGET.as_micros()).unwrap_or(i64::MAX)))
}
