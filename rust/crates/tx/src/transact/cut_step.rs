//! Where the time of a basis comes from, for a claim or a read that names one.
//!
//! `verification/verus/claim_cut` mounts this file; the link area `claim_cut` proves `source`, `claimed` and `recorded` equal
//! to Lean `RTDB.Multi.ClaimCut.source`, `claim` and `recordedTime`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What gives a basis its time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: claim_cut
pub enum CutSource {
    /// The basis is no applied cut of this history.
    Unknown,
    /// The basis is the head's own.
    Head,
    /// The basis lies at or past the last batch: its history is opened there.
    Trailing,
    /// The basis lies below the last batch: the batch index records its time.
    Recorded,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What answers a named basis: the restore that undid it, or else the source of its time.
// lean-link: claim_cut
pub enum Claim {
    Undone,
    At(CutSource),
}

/// `head` is the version of the last batch and `applied` the last applied version. `below_root` marks a fork that has
/// written nothing yet and reads less of its parent's root than its own version says.
// lean-link: claim_cut = RTDB.Multi.ClaimCut.source
pub open spec fn source(same_database: bool, version: u64, head: u64, applied: u64, below_root: bool) -> CutSource {
    if !same_database || applied < version {
        CutSource::Unknown
    } else if version == head && !below_root {
        CutSource::Head
    } else if head <= version {
        CutSource::Trailing
    } else {
        CutSource::Recorded
    }
}

/// `undone` says that a restore undid `version` in the history of the head. Another database's version is none of it.
// lean-link: claim_cut = RTDB.Multi.ClaimCut.claim
pub open spec fn claimed(same_database: bool, undone: bool, version: u64, head: u64, applied: u64, below_root: bool) -> Claim {
    if same_database && undone {
        Claim::Undone
    } else {
        Claim::At(source(same_database, version, head, applied, below_root))
    }
}

/// The time the batch index gives a position: the one it found, the least time before the first batch, else none.
// lean-link: claim_cut = RTDB.Multi.ClaimCut.recordedTime
pub open spec fn recorded(found: Option<i64>, position: u64) -> Option<int> {
    match found {
        Some(time) => Some(time as int),
        None => if position == 0 { Some(i64::MIN as int) } else { None },
    }
}

} // verus!

/// What gives the basis at `version` its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == source(same_database, version, head, applied, below_root),
))]
fn cut_source(same_database: bool, version: u64, head: u64, applied: u64, below_root: bool) -> CutSource {
    if !same_database || version > applied {
        CutSource::Unknown
    } else if version == head && !below_root {
        CutSource::Head
    } else if version >= head {
        CutSource::Trailing
    } else {
        CutSource::Recorded
    }
}

/// What gives the basis at `version` its time, where no restore undid it. `undone` is the refusal of the restore that did.
/// It comes before every other answer, also where the version is the head's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Ok(given) => claimed(same_database, undone is Some, version, head, applied, below_root) == Claim::At(given),
            Err(refusal) => {
                &&& claimed(same_database, undone is Some, version, head, applied, below_root) is Undone
                &&& undone == Some(refusal)
            },
        },
))]
pub fn claim_source<E>(
    same_database: bool, undone: Option<E>, version: u64, head: u64, applied: u64, below_root: bool,
) -> Result<CutSource, E> {
    match (same_database, undone) {
        (true, Some(refusal)) => Err(refusal),
        _ => Ok(cut_source(same_database, version, head, applied, below_root)),
    }
}

/// The time of the cut at `position`, `found` being the newest batch time at or below it. `None` refuses the basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> recorded(found, position) is None,
        out matches Some(time) ==> recorded(found, position) == Some(time as int),
))]
pub fn recorded_time(found: Option<i64>, position: u64) -> Option<i64> {
    match found {
        Some(time) => Some(time),
        None => if position == 0 { Some(i64::MIN) } else { None },
    }
}
