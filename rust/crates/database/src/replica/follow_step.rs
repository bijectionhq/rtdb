//! How a followed replica goes on: what a pushed notice makes it read, what the end of a turn means, and how long it
//! waits for a missing mask. A push only wakes the replica. What it applies comes from the log. Verus area `replica_turn`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a notice of a committed batch asks of a replica.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Notice {
    /// Nothing: the notice is of another database, or no quorum stands behind it.
    Ignored,
    /// Nothing: the replica applied the batch.
    Applied,
    /// To read the log's head: the batch is in another segment, so the replica's own may be fenced.
    Moved,
    /// To read its segment through the batch.
    Fetch,
}

/// `trusted`: the notice names this database and a quorum. `same_segment`: whether its segment is the one that the replica
/// follows, or none if it follows no segment. Positions of two segments do not compare, so only a notice of the replica's own
/// segment can be applied already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ignored <==> !trusted,
    out is Moved <==> trusted && same_segment == Some(false),
    out is Applied ==> lsn <= applied && same_segment != Some(false),
    out is Fetch ==> trusted && applied < lsn && same_segment != Some(false),
))]
pub(super) fn notice(trusted: bool, same_segment: Option<bool>, lsn: u64, applied: u64) -> Notice {
    if !trusted {
        return Notice::Ignored;
    }
    match same_segment {
        Some(false) => Notice::Moved,
        Some(true) | None => if lsn <= applied { Notice::Applied } else { Notice::Fetch },
    }
}

/// How a read of the log failed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReadFailure {
    /// A successor writer fenced the segment.
    Fenced,
    Other,
}

/// How the replica goes on after a read of the log.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TurnEnd {
    Follows,
    /// It follows no further, because the writer commits elsewhere now.
    Ends,
    /// It found its log regressed, and keeps that fault.
    Faulted,
    /// It reads again after a pause.
    ReadsAgain,
}

/// `regressed`: the replica latched a fault of its log. A replica whose segment was fenced never follows on, also if it is
/// faulted: its holder then opens the database afresh.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Follows <==> failed is None,
    out is Ends <==> failed == Some(ReadFailure::Fenced),
    out is Faulted <==> failed == Some(ReadFailure::Other) && regressed,
))]
pub(super) fn turn_end(failed: Option<ReadFailure>, regressed: bool) -> TurnEnd {
    match failed {
        None => TurnEnd::Follows,
        Some(ReadFailure::Fenced) => TurnEnd::Ends,
        Some(ReadFailure::Other) => if regressed { TurnEnd::Faulted } else { TurnEnd::ReadsAgain },
    }
}

/// The pause in milliseconds before the next look for a mask that is still missing, after a pause of `before`. It doubles
/// from `first` up to `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < first <= most,
    ensures
        0 < out <= most,
        before is None ==> out == first,
        before matches Some(before) ==> out == most || out == 2 * before,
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
    fn a_notice_of_another_segment_is_never_applied_already() {
        assert_eq!(notice(true, Some(true), 6, 5), Notice::Fetch);
        assert_eq!(notice(true, Some(true), 5, 5), Notice::Applied);
        assert_eq!(notice(true, Some(false), 1, 5), Notice::Moved);
        assert_eq!(notice(false, Some(false), 6, 5), Notice::Ignored);
    }

    #[test]
    fn a_fenced_replica_ends_and_any_other_failure_does_not_end_it() {
        assert_eq!(turn_end(Some(ReadFailure::Fenced), true), TurnEnd::Ends);
        assert_eq!(turn_end(Some(ReadFailure::Other), true), TurnEnd::Faulted);
        assert_eq!(turn_end(Some(ReadFailure::Other), false), TurnEnd::ReadsAgain);
        assert_eq!(turn_end(None, false), TurnEnd::Follows);
    }

    #[test]
    fn the_pause_doubles_up_to_its_limit() {
        let mut pauses = vec![next_pause(None, 50, 5000)];
        for _ in 0..8 { pauses.push(next_pause(pauses.last().copied(), 50, 5000)); }
        assert_eq!(pauses, [50, 100, 200, 400, 800, 1600, 3200, 5000, 5000]);
    }
}
