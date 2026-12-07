#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Acknowledgement is of a record, so every coordinate is a log position: `at` is the record's, `durable_through` the
/// log's durable Lsn and `applied_through` the applied one.
pub open spec fn acknowledges(at: u64, durable_through: u64, applied_through: u64, readback_matches: bool) -> bool {
    0 < at && at <= durable_through && at <= applied_through && readback_matches
}

/// The aligned stream map's record of a version: `stream.lsn(v) = v - offset`, and none below the offset.
pub open spec fn aligned_lsn(version: u64, offset: u64) -> Option<u64> {
    if offset <= version { Some((version - offset) as u64) } else { None }
}

/// The version form a receipt reads, `may_acknowledge(stream.lsn(v)?, ..)`: a version with no record is refused.
pub open spec fn acknowledges_version(
    version: u64, offset: u64, durable_through: u64, applied_through: u64, readback_matches: bool,
) -> bool {
    match aligned_lsn(version, offset) {
        Some(at) => acknowledges(at, durable_through, applied_through, readback_matches),
        None => false,
    }
}
}

/// `at`, `durable_through` and `applied_through` are log positions; a receipt holding a version passes its record,
/// `stream.lsn(v)`, and refuses a version with none (`acknowledges_version`).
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
