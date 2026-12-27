//! Admission, publication and reply boundaries of a WAL turn.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Publication {
    Installed,
    Declined,
    Failed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn fits(sealed: usize, stamp: usize, limit: usize) -> bool {
    sealed as int + stamp as int <= limit as int
}

pub(super) open spec fn outcome(declined: bool, failed: bool) -> Publication {
    if !failed { Publication::Installed }
    else if declined { Publication::Declined }
    else { Publication::Failed }
}

pub(super) open spec fn idle(copying: bool, committed: bool) -> bool {
    committed && !copying
}

pub(super) open spec fn offsets(start: u64, before: u64, required: u64) -> (int, int) {
    (before as int - start as int, required as int - start as int)
}

}

/// A removal-only request or an applied erasure may use the full checkpoint limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removes || erased),
))]
pub(super) fn keeps_root(removes: bool, erased: bool) -> bool {
    removes || erased
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(sealed, stamp, limit),
))]
pub(super) fn record_fits(sealed: usize, stamp: usize, limit: usize) -> bool {
    if stamp > limit { false } else { sealed <= limit - stamp }
}

/// Only a capacity error from admission precedes publication and leaves the clock to flush.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires declined ==> failed,
    ensures out == outcome(declined, failed),
))]
pub(super) fn publication(declined: bool, failed: bool) -> Publication {
    if declined { Publication::Declined }
    else if failed { Publication::Failed }
    else { Publication::Installed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == idle(copying, committed),
))]
pub(super) fn session_idle(copying: bool, committed: bool) -> bool {
    !copying && committed
}

/// The group opens before the turn and the required prefix is sampled at deferral.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= before, before <= required,
    ensures
        (out.0 as int, out.1 as int) == offsets(start, before, required),
        out.0 <= out.1,
        out.1 as int - out.0 as int == required as int - before as int,
))]
pub(super) fn turn_offsets(start: u64, before: u64, required: u64) -> (u64, u64) {
    (before - start, required - start)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_record_must_fit_with_its_stamp_even_at_the_machine_limit() {
        assert!(record_fits(usize::MAX - 1, 1, usize::MAX));
        assert!(!record_fits(usize::MAX, 1, usize::MAX));
        assert!(!record_fits(0, 1, 0));
    }

    #[test]
    fn a_stationary_turn_has_no_share_of_the_preceding_decisions() {
        assert_eq!(turn_offsets(7, 7, 10), (0, 3));
        assert_eq!(turn_offsets(7, 10, 10), (3, 3));
        assert_eq!(turn_offsets(7, 10, 11), (3, 4));
    }
}
