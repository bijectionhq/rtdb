//! Decisions about the evidence carried by an embedded cut.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: memory_evidence
pub(super) enum Admission {
    Unavailable,
    Regressed,
    Conflict,
    Ready,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.admission
pub(super) open spec fn admission_spec(live: bool, matches_log: bool, occupied: bool) -> Admission {
    if !live { Admission::Unavailable }
    else if !matches_log { Admission::Regressed }
    else if occupied { Admission::Conflict }
    else { Admission::Ready }
}

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.sameLog
pub(super) open spec fn same_log_spec(local_request: bool, requested_head: bool) -> bool {
    local_request && requested_head
}

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.successor
pub(super) open spec fn successor_spec(head: u64, through: u64) -> bool {
    through as int == head as int + 1
}

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.canInstall
pub(super) open spec fn can_install_spec(adjacent: bool, later: bool, predecessor: bool) -> bool {
    adjacent && later && predecessor
}

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.commitEffects
pub(super) open spec fn commit_effects_spec(time: Option<i64>, erases: bool, withheld: bool) -> Option<(bool, Option<i64>)> {
    match time {
        None => None,
        Some(stamp) => Some((withheld, if erases { Some(stamp) } else { None })),
    }
}

}

/// A receipt collision matters only for a live member and its own decision log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admission_spec(live, matches_log, occupied)))]
pub(super) fn admission(live: bool, matches_log: bool, occupied: bool) -> Admission {
    if !live { return Admission::Unavailable; }
    if !matches_log { return Admission::Regressed; }
    if occupied { return Admission::Conflict; }
    Admission::Ready
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == same_log_spec(local_request, requested_head)))]
pub(super) fn same_log(local_request: bool, requested_head: bool) -> bool {
    requested_head && local_request
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == successor_spec(head, through)))]
pub(super) fn successor(head: u64, through: u64) -> bool {
    through > head && through - head == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == can_install_spec(adjacent, later, predecessor)))]
pub(super) fn can_install(adjacent: bool, later: bool, predecessor: bool) -> bool {
    predecessor && adjacent && later
}

/// A timed decision publishes a receipt and settles its own erases even when the receipt is redacted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == commit_effects_spec(time, erases, withheld)))]
pub(super) fn commit_effects(time: Option<i64>, erases: bool, withheld: bool) -> Option<(bool, Option<i64>)> {
    let Some(stamp) = time else { return None; };
    let settle_at = if erases { Some(stamp) } else { None };
    Some((withheld, settle_at))
}
