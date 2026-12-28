//! Which position a recovery owes the log, and which frame may extend the projection that it rebuilds.
//!
//! `verification/verus/projection_replay` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The position that the log must hold once a claim is settled: an admitted claim raises it to its own end, and an excluded
/// one leaves it, since nothing of it is in the log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if admitted && owed < claimed { claimed } else { owed }),
))]
pub(super) fn owed_tip(owed: u64, admitted: bool, claimed: u64) -> u64 {
    if admitted && claimed > owed { claimed } else { owed }
}

/// Whether the frame read at `at` extends a projection that holds every position up to `through`. It is the very next one and
/// not past the sampled tip, it is of the same database, and its version does not go back. A control leaves the version as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_database && held <= version && at == through + 1 && at <= tip),
))]
pub(super) fn extends(same_database: bool, held: u64, version: u64, through: u64, at: u64, tip: u64) -> bool {
    same_database && held <= version && through < tip && at == through + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_counts_controls_and_refuses_gaps_cross_database_or_regressing_frames() {
        assert!(extends(true, 9, 9, 20, 21, 30));
        assert!(extends(true, 9, 10, 20, 21, 21));
        assert!(!extends(true, 9, 9, 20, 22, 30));
        assert!(!extends(true, 9, 9, 20, 20, 30));
        assert!(!extends(false, 9, 9, 20, 21, 30));
        assert!(!extends(true, 9, 8, 20, 21, 30));
        assert!(!extends(true, 9, 9, u64::MAX, 0, u64::MAX));
    }

    #[test]
    fn a_frame_past_the_sampled_tip_is_not_replayed() {
        assert!(!extends(true, 9, 9, 20, 21, 20));
    }

    #[test]
    fn only_an_admitted_claim_raises_what_the_log_owes() {
        assert_eq!(owed_tip(20, true, 24), 24);
        assert_eq!(owed_tip(20, false, 24), 20);
        assert_eq!(owed_tip(20, true, 19), 20);
    }
}
