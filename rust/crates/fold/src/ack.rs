#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at > 0 && at <= durable_through && at <= applied_through && readback_matches),
))]
pub fn may_acknowledge(
    at: u64,
    durable_through: u64,
    applied_through: u64,
    readback_matches: bool,
) -> bool {
    at > 0 && at <= durable_through && at <= applied_through && readback_matches
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::may_acknowledge;

    #[test]
    fn ack_requires_a_durable_applied_record_matching_the_readback() {
        assert!(!may_acknowledge(0, 0, 0, true));
        assert!(!may_acknowledge(2, 1, 2, true));
        assert!(!may_acknowledge(2, 2, 1, true));
        assert!(!may_acknowledge(2, 2, 2, false));
        assert!(may_acknowledge(2, 3, 2, true));
        assert!(may_acknowledge(u64::MAX, u64::MAX, u64::MAX, true));
    }
}
