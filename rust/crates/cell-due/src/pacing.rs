//! The millisecond a microsecond deadline is paced at: the one rule every due timer is armed by.
//!
//! The due queue fires in milliseconds while Store deadlines are microseconds. A timer is armed at the earliest
//! millisecond at or after its deadline, so no timer fires before the deadline it stands for; a deadline at or before
//! the epoch is paced at zero. Lean `RTDB.System.Units.ceilMillis` is the rule and `ceilMillis_spec` its law (the
//! earliest covering millisecond); `floor_pacing_fires_early` is the control for the floor that `due.rs` once used.
//! `summary_due` is when a shard's summary has work come due: its next due time, or the earliest invitation it is
//! still publishing, is at or before now. `verification/verus/due_pacing` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// Lean `RTDB.System.Units.ceilMillis` of the deadline clamped at the epoch, case for case.
    pub open spec fn pacing_of(at_micros: int) -> int {
        if at_micros <= 0 {
            0
        } else if at_micros % 1000 > 0 {
            at_micros / 1000 + 1
        } else {
            at_micros / 1000
        }
    }
}

/// The earliest millisecond at or after the microsecond deadline `at_micros`, and zero for a deadline at or before
/// the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == pacing_of(at_micros as int)))]
pub fn pacing_millis(at_micros: i64) -> i64 {
    if at_micros <= 0 {
        return 0;
    }
    let at = at_micros as u64;
    let whole = at / 1_000;
    (if at % 1_000 > 0 { whole + 1 } else { whole }) as i64
}

/// Whether a shard summary has work due at `now`: its next due time `next_due`, or the time of the earliest invitation
/// it still publishes, `first_published`, has come.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((next_due.is_some() && next_due.unwrap() <= now)
        || (first_published.is_some() && first_published.unwrap() <= now)),
))]
pub fn summary_due(next_due: Option<i64>, first_published: Option<i64>, now: i64) -> bool {
    let next = match next_due {
        Some(at) => at <= now,
        None => false,
    };
    next || match first_published {
        Some(at) => at <= now,
        None => false,
    }
}

#[test]
fn a_summary_is_due_once_its_next_time_or_its_earliest_invitation_has_come() {
    assert!(summary_due(Some(5), None, 5) && summary_due(None, Some(4), 5) && summary_due(Some(9), Some(5), 5));
    assert!(!summary_due(Some(6), Some(6), 5) && !summary_due(None, None, 5));
}

#[test]
fn a_deadline_is_paced_at_the_earliest_millisecond_at_or_after_it() {
    for (micros, millis) in [(i64::MIN, 0), (-1, 0), (0, 0), (1, 1), (999, 1), (1_000, 1), (1_001, 2), (i64::MAX, i64::MAX / 1_000 + 1)] {
        assert_eq!(pacing_millis(micros), millis);
    }
}
