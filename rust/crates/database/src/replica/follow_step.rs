//! How a followed replica goes on: what a pushed notice makes it read, what the end of a turn means, and how long it
//! waits for a missing mask or before it looks at a quiet log again. A push only wakes the replica. What it applies comes from the log. Verus area `replica_turn`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a notice of a committed batch asks of a replica.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Notice {
    /// Nothing: the notice is of another database.
    Ignored,
    /// Nothing: the replica applied the batch.
    Applied,
    /// To read the log through the batch.
    Fetch,
}

/// `ours`: the notice names the database that the replica follows. A log has one line of positions, whoever wrote them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ignored <==> !ours,
    out is Applied <==> ours && lsn <= applied,
    out is Fetch <==> ours && applied < lsn,
))]
pub(super) fn notice(ours: bool, lsn: u64, applied: u64) -> Notice {
    if !ours {
        Notice::Ignored
    } else if lsn <= applied {
        Notice::Applied
    } else {
        Notice::Fetch
    }
}

/// How the replica goes on after a read of the log.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TurnEnd {
    Follows,
    /// It follows no further, because nobody writes the log.
    Ends,
    /// It found its log regressed, and keeps that fault.
    Faulted,
    /// It reads again after a pause.
    ReadsAgain,
}

/// `written`: the log did not say that it has no writer. `failed`: the read failed. `regressed`: the replica latched a fault
/// of its log. A replica of a log that nobody writes never follows on, also if it is faulted: its holder then opens the
/// database afresh.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ends <==> !written,
    out is Follows <==> written && !failed,
    out is Faulted <==> written && failed && regressed,
    out is ReadsAgain <==> written && failed && !regressed,
))]
pub(super) fn turn_end(written: bool, failed: bool, regressed: bool) -> TurnEnd {
    if !written {
        TurnEnd::Ends
    } else if !failed {
        TurnEnd::Follows
    } else if regressed {
        TurnEnd::Faulted
    } else {
        TurnEnd::ReadsAgain
    }
}

/// Only an uninterrupted quiet tail carries its previous pause into the next look.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if grew { None } else { tail }),
))]
pub(super) fn quiet_pause(tail: Option<u64>, grew: bool) -> Option<u64> {
    if grew { None } else { tail }
}

/// A failed query gives no evidence that the writer has gone away.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> observed == Some(false),
))]
pub(super) fn writer_may_remain(observed: Option<bool>) -> bool {
    match observed {
        Some(writing) => writing,
        None => true,
    }
}

/// The pause in milliseconds before the next look for what was not there at the last one, after a pause of `before`. It doubles
/// from `first` up to `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < first <= most,
    ensures
        0 < out <= most,
        before is None ==> out == first,
        before matches Some(previous) ==> out == (if previous == 0 || 2 * previous > most {
            most as int
        } else {
            2 * previous
        }),
))]
pub(super) fn next_pause(before: Option<u64>, first: u64, most: u64) -> u64 {
    match before {
        None => first,
        Some(0) => most,
        Some(before) => if before > most / 2 { most } else { 2 * before },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_notice_asks_for_a_read_only_past_the_applied_position() {
        assert_eq!(notice(true, 6, 5), Notice::Fetch);
        assert_eq!(notice(true, 5, 5), Notice::Applied);
        assert_eq!(notice(false, 6, 5), Notice::Ignored);
    }

    #[test]
    fn only_a_log_that_nobody_writes_ends_a_replica() {
        for (failed, regressed) in [(false, false), (true, false), (true, true)] {
            assert_eq!(turn_end(false, failed, regressed), TurnEnd::Ends);
        }
        assert_eq!(turn_end(true, true, true), TurnEnd::Faulted);
        assert_eq!(turn_end(true, true, false), TurnEnd::ReadsAgain);
        assert_eq!(turn_end(true, false, false), TurnEnd::Follows);
    }

    #[test]
    fn only_a_quiet_tail_reuses_its_pause() {
        assert_eq!(quiet_pause(None, false), None);
        assert_eq!(quiet_pause(Some(50), true), None);
        assert_eq!(quiet_pause(Some(50), false), Some(50));
        assert_eq!(next_pause(Some(0), 1, 7), 7);
        assert_eq!(next_pause(Some(3), 1, 7), 6);
        assert_eq!(next_pause(Some(4), 1, 7), 7);
    }

    #[test]
    fn a_failed_query_does_not_end_the_replica() {
        assert!(writer_may_remain(None));
        assert!(writer_may_remain(Some(true)));
        assert!(!writer_may_remain(Some(false)));
    }

    #[test]
    fn the_pause_doubles_up_to_its_limit() {
        let mut pauses = vec![next_pause(None, 50, 5000)];
        for _ in 0..8 { pauses.push(next_pause(pauses.last().copied(), 50, 5000)); }
        assert_eq!(pauses, [50, 100, 200, 400, 800, 1600, 3200, 5000, 5000]);
    }
}
