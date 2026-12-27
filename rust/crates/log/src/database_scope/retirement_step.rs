//! When history of a log may leave Logkeeper, and from when nobody can use its keys.
//!
//! `verification/verus/log_retirement` mounts this file.
//! The `trim_release` link connects its postconditions to `RTDB.System.Compose.TrimRelease`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A restore reads the head through a staged one, which can be given up again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !restoring))]
// lean-link: trim_release = RTDB.System.Compose.TrimRelease.publicHead
pub(super) fn head_is_public(restoring: bool) -> bool { !restoring }

/// `covered` says that a stored root replaces the records for a recovery, and `accounted` that the archive answers whoever else
/// still asks for one. Either alone loses something.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (covered && accounted)))]
// lean-link: trim_release = RTDB.System.Compose.TrimRelease.mayTrim
pub(super) fn may_trim(covered: bool, accounted: bool) -> bool { covered && accounted }

/// A head that ended needs its pool no more. One that did not can wake there again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (holds_pool && !ended)))]
// lean-link: trim_release = RTDB.System.Compose.TrimRelease.holdsHead
pub(super) fn stands_here(holds_pool: bool, ended: bool) -> bool { holds_pool && !ended }

/// What the head says of an ending that is on record.
// lean-link: trim_release
pub(super) enum Ending {
    Same,
    /// The head has not ended.
    NotYet,
    /// It ended elsewhere, or a successor was judged on another head.
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match end {
        None => Ending::NotYet,
        Some(at) => if settled && at == recorded { Ending::Same } else { Ending::Other },
    },
))]
// lean-link: trim_release = RTDB.System.Compose.TrimRelease.disposal
pub(super) fn ended_as(end: Option<u64>, recorded: u64, settled: bool) -> Ending {
    match end {
        None => Ending::NotYet,
        Some(end) => if end == recorded && settled { Ending::Same } else { Ending::Other },
    }
}

/// Whether a segment that ends at `end` goes with the cut at `through`, after an earlier one at `above`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (above < end <= through)))]
// lean-link: trim_release = RTDB.System.Compose.TrimRelease.inCut
pub(super) fn in_cut(end: u64, above: u64, through: u64) -> bool { above < end && end <= through }

/// The Unix time in microseconds at which a key that was retired at `at_ms` can no longer be in use. `None` past the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let deadline = at_ms as int * 1000 + lease_us as int;
        if deadline <= i64::MAX { Some(deadline as i64) } else { None }
    },
))]
// lean-link: trim_release = RTDB.System.Compose.TrimRelease.attestedDeadline
pub(super) fn lease_end(at_ms: u64, lease_us: u64) -> Option<i64> {
    let at = at_ms as u128 * 1000 + lease_us as u128;
    if at > i64::MAX as u128 { None } else { Some(at as i64) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trim_needs_both_the_stored_root_and_the_archive() {
        assert!(may_trim(true, true));
        assert!(!may_trim(true, false) && !may_trim(false, true));
    }

    #[test]
    fn an_ended_log_goes_only_at_the_recorded_end_with_its_successors_settled() {
        assert!(matches!(ended_as(None, 7, true), Ending::NotYet));
        assert!(matches!(ended_as(Some(7), 7, true), Ending::Same));
        assert!(matches!(ended_as(Some(8), 7, true), Ending::Other));
        assert!(matches!(ended_as(Some(7), 7, false), Ending::Other));
    }

    #[test]
    fn a_key_is_in_use_until_a_full_lease_after_the_attested_time() {
        assert_eq!(lease_end(2, 30), Some(2_030));
        assert_eq!(lease_end(u64::MAX, 0), None);
    }
}
