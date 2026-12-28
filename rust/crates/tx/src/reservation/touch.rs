//! Conservative admission of row and posting evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A failed preparation or row check cannot establish a definite miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> touched == Some(false)))]
pub(super) fn row_conflict(touched: Option<bool>) -> bool {
    !matches!(touched, Some(false))
}

/// Only a known expiry at or before the guard instant excludes a posting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> match (at, expires) {
        (Some(t), Some(end)) => end <= t,
        _ => false,
    },
))]
pub(super) fn posting_read(at: Option<i64>, expires: Option<i64>) -> bool {
    match (at, expires) {
        (Some(t), Some(end)) => t < end,
        _ => true,
    }
}

#[test]
fn unknown_evidence_cannot_clear_a_guard() {
    assert!(row_conflict(None));
    assert!(row_conflict(Some(true)));
    assert!(!row_conflict(Some(false)));
    assert!(posting_read(None, Some(1)));
    assert!(posting_read(Some(1), None));
    assert!(!posting_read(Some(1), Some(1)));
    assert!(posting_read(Some(1), Some(2)));
}
