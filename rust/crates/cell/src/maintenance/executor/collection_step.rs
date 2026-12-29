//! Scheduling collection, retirement and archive follow-up.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{FireOutcome, Stage};

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> stage is Cold,
))]
pub(super) fn parked_head(stage: Stage) -> bool {
    match stage { Stage::Cold => true, Stage::Hot | Stage::End => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> waited < threshold,
))]
pub(super) fn drop_wait_elapsed(waited: i64, threshold: i64) -> bool {
    waited >= threshold
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> pending == 0,
))]
pub(super) fn needs_collection(pending: usize) -> bool {
    pending > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !reviewed || windows,
))]
pub(super) fn check_frontier(reviewed: bool, windows: bool) -> bool {
    reviewed && !windows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (match through { Some(last) => last >= position, None => false }),
))]
pub(super) fn frontier_below(through: Option<u64>, position: u64) -> bool {
    match through { Some(last) => last < position, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !covered || !judged,
))]
pub(super) fn ready_for_recovery_check(covered: bool, judged: bool) -> bool {
    covered && judged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    pending > 0 ==> out is NotYet,
    pending == 0 ==> match revisit {
        None => out is Done,
        Some(at) => if at <= now { out is NotYet } else { out == FireOutcome::Later { at } },
    },
))]
pub(super) fn after_collection(pending: usize, revisit: Option<i64>, now: i64) -> FireOutcome {
    if needs_collection(pending) { return FireOutcome::NotYet; }
    match revisit {
        None => FireOutcome::Done,
        Some(at) if at <= now => FireOutcome::NotYet,
        Some(at) => FireOutcome::Later { at },
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WriterEvidence<A> {
    Live,
    Absent(A),
    Unknown,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Awake<A> {
    Ask,
    Wake(A),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match evidence {
        WriterEvidence::Live => out == Some(Awake::Ask),
        WriterEvidence::Absent(proof_of_absence) => out == Some(Awake::Wake(proof_of_absence)),
        WriterEvidence::Unknown => out == None,
    },
))]
pub(super) fn awake_action<A>(evidence: WriterEvidence<A>) -> Option<Awake<A>> {
    match evidence {
        WriterEvidence::Unknown => return None,
        WriterEvidence::Live => Some(Awake::Ask),
        WriterEvidence::Absent(absence) => Some(Awake::Wake(absence)),
    }
}
