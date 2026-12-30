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
