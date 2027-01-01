//! A parked read must meet the requested version and still match the same database, log and standing after replay.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (minimum <= version && !seated && !loss && serving),
))]
pub(super) fn may_replay(version: u64, minimum: u64, seated: bool, loss: bool, serving: bool) -> bool {
    version >= minimum && serving && !seated && !loss
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Replay {
    Changed,
    Damaged,
    Confirmed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Replay::Changed) <==> (revision != current || !same_log),
        (out == Replay::Damaged) <==> (revision == current && same_log && (applied != parked || !same_db)),
        (out == Replay::Confirmed) <==> (revision == current && same_log && applied == parked && same_db),
))]
pub(super) fn replay_result(
    revision: u64, current: u64, same_log: bool, applied: u64, parked: u64, same_db: bool,
) -> Replay {
    if revision != current || !same_log {
        Replay::Changed
    } else if applied != parked || !same_db {
        Replay::Damaged
    } else {
        Replay::Confirmed
    }
}

/// Through which version the view was replayed. A view that replayed nothing stands at its `basis`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match replayed { Some(version) => version, None => basis },
))]
pub(super) fn replayed_through(replayed: Option<u64>, basis: u64) -> u64 {
    match replayed {
        Some(version) => version,
        None => basis,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum ParkedAnswer {
    Serve,
    /// This view does not answer the read, and another path may.
    Elsewhere,
    Damaged,
}

/// Only a confirmed replay whose own cut reaches the requested version answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Serve <==> (replay is Confirmed && minimum <= basis),
        out is Damaged <==> replay is Damaged,
))]
pub(super) fn parked_answer(replay: Replay, basis: u64, minimum: u64) -> ParkedAnswer {
    match replay {
        Replay::Changed => ParkedAnswer::Elsewhere,
        Replay::Damaged => ParkedAnswer::Damaged,
        Replay::Confirmed => if basis < minimum { ParkedAnswer::Elsewhere } else { ParkedAnswer::Serve },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_confirmed_replay_answers_only_from_the_requested_version() {
        assert!(matches!(parked_answer(Replay::Confirmed, 5, 5), ParkedAnswer::Serve));
        assert!(matches!(parked_answer(Replay::Confirmed, 4, 5), ParkedAnswer::Elsewhere));
        assert!(matches!(parked_answer(Replay::Changed, 9, 5), ParkedAnswer::Elsewhere));
        assert!(matches!(parked_answer(Replay::Damaged, 4, 5), ParkedAnswer::Damaged));
        assert_eq!(replayed_through(Some(7), 5), 7);
        assert_eq!(replayed_through(None, 5), 5);
    }
}
