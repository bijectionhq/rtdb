//! The physical erasure time bounds shared by all data planes.

use std::time::Duration;

use rtdb_value::timestamp::Timestamp;

/// The legal deadline bound from an erase's admission to physical unreadability (30 days).
pub const LEGAL_ERASURE_BOUND: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// Computes an erase's legal physical-unreadability deadline from its committed system time under the deployment's `bound`
/// (`domainStorage.legalErasureBound`, SHARD-v2 §5.1 K11): the deadline the erase's receipt states and its ledger entry holds.
pub fn legal_erase_by_bound(system_time: Timestamp, bound: Duration) -> Timestamp {
    Timestamp(system_time.0.saturating_add(i64::try_from(bound.as_micros()).unwrap_or(i64::MAX)))
}

/// Computes an erase's deadline under the default bound [`LEGAL_ERASURE_BOUND`]: for an engine with no deployment to state
/// one (the in-memory engine) and for state recorded before a bound was stamped. A deployment's database stamps
/// [`legal_erase_by_bound`] with its configured bound instead.
pub fn legal_erase_by(system_time: Timestamp) -> Timestamp { legal_erase_by_bound(system_time, LEGAL_ERASURE_BOUND) }

/// The operational target from an erase's admission to its physical purge, past which the store alerts (24 hours).
pub const PURGE_TARGET: Duration = Duration::from_secs(24 * 60 * 60);

/// Computes an erase's operational purge target from its committed system time.
pub fn purge_target(system_time: Timestamp) -> Timestamp {
    Timestamp(system_time.0.saturating_add(i64::try_from(PURGE_TARGET.as_micros()).unwrap_or(i64::MAX)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn erasure_bounds_are_relative_to_admission_and_saturate() {
        let admitted = Timestamp(17);
        assert_eq!(purge_target(admitted), Timestamp(17 + 86_400_000_000));
        assert_eq!(legal_erase_by(admitted), Timestamp(17 + 2_592_000_000_000));
        assert_eq!(purge_target(Timestamp(i64::MAX - 1)), Timestamp(i64::MAX));
        assert_eq!(legal_erase_by(Timestamp(i64::MAX - 1)), Timestamp(i64::MAX));
        assert_eq!(legal_erase_by_bound(admitted, Duration::from_secs(60)), Timestamp(17 + 60_000_000));
        assert_eq!(legal_erase_by_bound(Timestamp(i64::MAX - 1), Duration::from_secs(60)), Timestamp(i64::MAX));
    }
}
