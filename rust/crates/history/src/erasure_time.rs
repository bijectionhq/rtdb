//! The physical erasure time bounds shared by all data planes.

use std::time::Duration;

use rtdb_value::timestamp::Timestamp;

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
    }
}
