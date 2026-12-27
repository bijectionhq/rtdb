//! The physical erasure time bounds shared by all data planes.

use std::time::Duration;

use rtdb_value::timestamp::Timestamp;

/// The legal deadline bound from an erase's admission to physical unreadability (30 days).
pub const LEGAL_ERASURE_BOUND: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// Computes an erase's legal physical-unreadability deadline from its committed system time under the deployment's `bound`
/// (`domainStorage.legalErasureBound`, SHARD-v2 §5.1 K11): the deadline the erase's receipt states and its ledger entry holds.
/// It is the one arming rule ([`rtdb_domain::lapse::arm`], Logkeeper `arm_deadline`; an erase's time is its `Stamp`, so this
/// is `Stamp.arm`): never early, `bound` rounded up to whole microseconds. `None` past the timestamp range: the obligation
/// is refused, never saturated, and the erase that would owe it is not admitted (`rtdb_tx::time_window::erase_by`).
pub fn legal_erase_by_bound(system_time: Timestamp, bound: Duration) -> Option<Timestamp> {
    rtdb_domain::lapse::arm(system_time, bound)
}

/// Computes an erase's deadline under the default bound [`LEGAL_ERASURE_BOUND`]: for an engine with no deployment to state
/// one (the in-memory engine) and for state recorded before a bound was stamped. A deployment's database stamps
/// [`legal_erase_by_bound`] with its configured bound instead.
pub fn legal_erase_by(system_time: Timestamp) -> Option<Timestamp> { legal_erase_by_bound(system_time, LEGAL_ERASURE_BOUND) }

/// The operational target from an erase's admission to its physical purge, past which the store alerts (24 hours).
pub const PURGE_TARGET: Duration = Duration::from_secs(24 * 60 * 60);

/// Computes an erase's operational purge target from its committed system time, through the one arming rule
/// ([`rtdb_domain::lapse::arm`]). `None` past the timestamp range: there is no target earlier than the legal deadline, and
/// the store alerts on that alone (liveness only).
pub fn purge_target(system_time: Timestamp) -> Option<Timestamp> {
    rtdb_domain::lapse::arm(system_time, PURGE_TARGET)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn erasure_bounds_are_armed_on_admission_and_refused_past_the_range() {
        let admitted = Timestamp(17);
        assert_eq!(purge_target(admitted), Some(Timestamp(17 + 86_400_000_000)));
        assert_eq!(legal_erase_by(admitted), Some(Timestamp(17 + 2_592_000_000_000)));
        assert_eq!(purge_target(Timestamp(i64::MAX - 1)), None);
        assert_eq!(legal_erase_by(Timestamp(i64::MAX - 1)), None);
        assert_eq!(legal_erase_by_bound(admitted, Duration::from_secs(60)), Some(Timestamp(17 + 60_000_000)));
        assert_eq!(legal_erase_by_bound(Timestamp(i64::MAX - 60_000_000), Duration::from_secs(60)), Some(Timestamp(i64::MAX)));
        assert_eq!(legal_erase_by_bound(Timestamp(i64::MAX - 1), Duration::from_secs(60)), None);
        assert_eq!(legal_erase_by_bound(admitted, Duration::from_nanos(1)), Some(Timestamp(18)), "never early: rounds up");
    }
}
