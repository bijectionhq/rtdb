//! The one lapse law of a leased claim (`spec/reclamation.allium` `ClaimEnd`).
//!
//! A claim stops protecting only on a durable end record, on a declared-loss succession, or on this lapse: a
//! keeper-witnessed lower bound on now at or past the claim's deadline. Silence never ends a claim, so with no witness
//! the claim holds, and a node's clock or a batch's system time is never a witness. History pins and cursor holds (in
//! both the persisted and the embedded host) and adapter receipts and publication keys lapse here.
//! `rtdb_reclaim::kernel_step::retention_hold_step` states the same law for a dropped database's hold over plain
//! integers, because its proof mount imports nothing; the two must agree (PROOF-TASKS "One lapse law").

use crate::timestamp::Timestamp;

/// Whether the lease ending at `deadline` has lapsed under `witnessed_lo`, the greatest keeper-witnessed lower bound on
/// now the caller holds.
pub fn lapsed(deadline: Timestamp, witnessed_lo: Option<Timestamp>) -> bool {
    witnessed_lo.is_some_and(|lo| lo >= deadline)
}

/// The deadline of a lease taken at `start` for `duration`, saturating at the end of time.
pub fn deadline(start: Timestamp, duration: std::time::Duration) -> Timestamp {
    let micros = i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
    Timestamp(start.0.saturating_add(micros))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_witnessed_lower_bound_at_or_past_the_deadline_lapses_a_claim() {
        assert!(!lapsed(Timestamp(10), None), "silence never lapses a claim");
        assert!(!lapsed(Timestamp(10), Some(Timestamp(9))));
        assert!(lapsed(Timestamp(10), Some(Timestamp(10))));
        assert!(lapsed(Timestamp(10), Some(Timestamp(11))));
    }

    #[test]
    fn a_lease_deadline_saturates_at_the_end_of_time() {
        assert_eq!(deadline(Timestamp(5), std::time::Duration::from_micros(3)), Timestamp(8));
        assert_eq!(deadline(Timestamp(i64::MAX - 1), std::time::Duration::from_secs(1)), Timestamp(i64::MAX));
        assert_eq!(deadline(Timestamp(0), std::time::Duration::MAX), Timestamp(i64::MAX));
    }
}
