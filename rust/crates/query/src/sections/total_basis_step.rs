//! The clock of a signed total, and whether it has anything to measure or to show.
//!
//! `verification/verus/w25_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a total has a group or a sum, so that its carry is more than a count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (groups > 0 || sums > 0)))]
pub(crate) fn is_measured(groups: usize, sums: usize) -> bool {
    groups > 0 || sums > 0
}

/// The clock of a followed total: that of its frame, and that of the cut where it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    frame matches Some(at) ==> out == at,
    frame is None ==> out == cut,
))]
pub(crate) fn clock_of(frame: Option<i64>, cut: i64) -> i64 {
    match frame {
        Some(at) => at,
        None => cut,
    }
}

/// Whether a window of valid time shows anything.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> width > 0))]
pub(crate) fn is_open(width: i128) -> bool {
    width > 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_total_without_a_frame_reads_at_its_cut() {
    assert_eq!((clock_of(Some(3), 9), clock_of(None, 9)), (3, 9));
    assert!(is_measured(1, 0) && is_measured(0, 1) && !is_measured(0, 0));
    assert!(is_open(1) && !is_open(0) && !is_open(-1));
}
