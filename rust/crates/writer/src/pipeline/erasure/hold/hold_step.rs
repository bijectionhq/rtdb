//! Family hold admission and stream settlement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: hold_capture = RTDB.Writer.HoldCapture.restoreFailure
pub(super) open spec fn restore_failure_spec<E>(contended: bool, refusal: E) -> Option<E> {
    if contended { None } else { Some(refusal) }
}
}

/// Only contention may keep the restore waiting in the family queue.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == restore_failure_spec(contended, refusal)))]
pub(super) fn restore_failure<E>(contended: bool, refusal: E) -> Option<E> {
    if !contended { Some(refusal) } else { None }
}

/// Whether a stream sends nothing more that did not see the hold: its log `rests`, or the lease of its writer is `covered` at
/// the end of the log. The takeover timer never provides evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rests || covered)))]
pub(super) fn stream_settles(rests: bool, covered: bool) -> bool { rests || covered }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (observed == expected)))]
pub(super) fn same_family(observed: u128, expected: u128) -> bool {
    observed == expected
}

/// A deadline can trigger a wake, never settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (deadline_reached && live)))]
pub(super) fn takeover_due(deadline_reached: bool, live: bool) -> bool {
    deadline_reached && live
}

#[cfg(test)]
#[test]
fn takeover_requires_both_a_live_lease_and_the_deadline() {
    assert!(!takeover_due(false, true));
    assert!(!takeover_due(true, false));
    assert!(takeover_due(true, true));
}

#[cfg(test)]
#[test]
fn only_contention_keeps_a_restore_in_the_queue() {
    assert_eq!(restore_failure(false, 37), Some(37));
    assert_eq!(restore_failure(true, 37), None);
}
