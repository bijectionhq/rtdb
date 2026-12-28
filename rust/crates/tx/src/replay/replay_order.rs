#![allow(unexpected_cfgs)]

//! In which order a replay takes the records of its log: the position after a head, where it goes on, which record it
//! admits, which image it may open, and what a trim below its next position leaves it. The Lean references are
//! `RTDB.Log.ReplayOrder` and `RTDB.Recovery`, bound by the `fold` Link area.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if head < u64::MAX { Some((head as int + 1) as u64) } else { None },
))]
// lean-link: fold = RTDB.Log.ReplayOrder.following
pub(super) fn following(head: u64) -> Option<u64> {
    head.checked_add(1)
}

pub(super) enum Resume {
    Regressed,
    Current,
    Verify,
    Advance(u64),
}

/// A retained record must still be compared at the target. An installed
/// checkpoint without that record already answers its own cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if target < applied {
        Resume::Regressed
    } else if recorded {
        Resume::Verify
    } else if applied == target {
        Resume::Current
    } else {
        Resume::Advance((applied + 1) as u64)
    },
))]
// lean-link: fold = RTDB.Recovery.Tail.resume
pub(super) fn resume(applied: u64, target: u64, recorded: bool) -> Resume {
    if applied > target {
        return Resume::Regressed;
    }
    if recorded {
        return Resume::Verify;
    }
    if applied == target {
        Resume::Current
    } else {
        Resume::Advance(applied + 1)
    }
}

/// After selection at the requested head, the image must reach the last removed position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (predecessor <= through),
))]
// lean-link: fold = RTDB.Recovery.Cover.admitsCheckpoint
pub(super) fn admits_checkpoint(predecessor: u64, through: u64) -> bool {
    predecessor <= through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (position == next && current_epoch <= entry_epoch),
))]
// lean-link: fold = RTDB.Log.ReplayOrder.admits
pub(super) fn admits_entry(next: u64, position: u64, current_epoch: u64, entry_epoch: u64) -> bool {
    position == next && current_epoch <= entry_epoch
}

/// A state returned with an unsupported frame stops exactly at the frame's predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (applied + 1 == at && at <= target),
))]
pub(super) fn resumable(applied: u64, at: u64, target: u64) -> bool {
    at <= target && following(applied) == Some(at)
}

pub(super) enum TrimProgress {
    RetainPrefix,
    Restart,
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if verify == Some(requested_from) && requested_from <= target && floor == requested_from + 1 {
            TrimProgress::RetainPrefix
        } else if requested_from < floor && floor - 1 <= target {
            TrimProgress::Restart
        } else {
            TrimProgress::Unavailable
        },
))]
// lean-link: fold = RTDB.Log.ReplayOrder.afterTrim
pub(super) fn after_trim(requested_from: u64, verify: Option<u64>, target: u64, floor: u64) -> TrimProgress {
    if requested_from >= floor {
        return TrimProgress::Unavailable;
    }
    let checkpoint = floor - 1;
    if checkpoint > target {
        TrimProgress::Unavailable
    } else if requested_from == checkpoint && verify == Some(checkpoint) {
        TrimProgress::RetainPrefix
    } else {
        TrimProgress::Restart
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const LOG: [u64; 4] = [1, 2, 4, 8];

    #[test]
    fn only_the_next_position_under_no_older_epoch_is_admitted() {
        assert_eq!(following(4), Some(5));
        assert_eq!(following(u64::MAX), None);
        assert!(admits_entry(5, 5, 2, 2) && admits_entry(5, 5, 2, 3));
        assert!(!admits_entry(5, 4, 2, 2) && !admits_entry(5, 6, 2, 2) && !admits_entry(5, 5, 2, 1));
    }

    #[test]
    fn a_held_record_is_compared_at_the_target_before_the_replay_is_current() {
        assert!(matches!(resume(5, 4, true), Resume::Regressed));
        assert!(matches!(resume(4, 4, true), Resume::Verify));
        assert!(matches!(resume(4, 4, false), Resume::Current));
        assert!(matches!(resume(4, 6, false), Resume::Advance(5)));
    }

    #[test]
    fn a_checkpoint_can_meet_the_trim_exactly_but_cannot_leave_one_missing_record() {
        assert!(admits_checkpoint(24, 24));
        assert!(admits_checkpoint(24, 30));
        assert!(!admits_checkpoint(25, 24));
        assert!(admits_checkpoint(u64::MAX, u64::MAX));
    }

    #[test]
    fn only_a_verified_checkpoint_survives_a_trim_without_reopening() {
        let checkpoint = u64::MAX - 1;
        assert!(matches!(after_trim(checkpoint, Some(checkpoint), checkpoint, u64::MAX), TrimProgress::RetainPrefix));
        for verify in [None, Some(checkpoint - 1)] {
            assert!(matches!(after_trim(checkpoint, verify, checkpoint, u64::MAX), TrimProgress::Restart));
        }
        assert!(matches!(after_trim(0, Some(0), 0, 0), TrimProgress::Unavailable));
        assert!(matches!(after_trim(u64::MAX, Some(u64::MAX), u64::MAX, u64::MAX), TrimProgress::Unavailable));
    }

    /// The oracle of `Logkeeper.Fold.Fold.afterTrim_reads`: once a trim cleaned the reader's next position, the reader
    /// is served exactly the reads the cleaned log serves (`clean_reads`: from the checkpoint at `floor - 1` on), and a
    /// read exactly at the checkpoint, which the decision once refused, restarts.
    #[test]
    fn a_trim_serves_exactly_the_cleaned_reads() {
        let n = LOG.len() as u64;
        for floor in 1..=n + 1 {
            for target in 0..=n {
                for requested in 0..floor {
                    for verify in [None, Some(requested)] {
                        let served = !matches!(after_trim(requested, verify, target, floor), TrimProgress::Unavailable);
                        assert_eq!(served, floor - 1 <= target, "floor {floor}, target {target}, from {requested}");
                    }
                }
            }
        }
        assert!(matches!(after_trim(3, None, 5, 6), TrimProgress::Restart));
    }
}
