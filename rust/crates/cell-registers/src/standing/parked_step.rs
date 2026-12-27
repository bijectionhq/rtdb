//! What an erase and a resume decide over the parked head of a suspended database.
//!
//! Each names the head that it saw. An erase moves the parked head to its successor, retires the epoch that wrote it, and
//! extends the verified prefix only while no record past the fence did more than erase. A resume starts from that prefix
//! and seats an epoch above every retired one. The Verus area `parked_step` proves both rules, and the link area of the
//! same name binds them to the suspended arms of Lean `RTDB.Cell.Standing.liveStep`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A head's position and version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: parked_step
pub struct ParkedHead {
    pub position: u64,
    pub version: u64,
}

/// What a suspension records of the writers that erased under it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: parked_step
pub struct Erasures {
    /// Every record from the fence to this position only erases.
    pub verified: u64,
    /// The first record past the fence that did more.
    pub non_erase: Option<u64>,
    /// The highest epoch that may write no more.
    pub retired: u64,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: parked_step
pub enum EraseStep {
    /// The erase did not see the parked head.
    Moved,
    /// The new cut does not follow the parked one.
    NotNext,
    Next(Erasures),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: parked_step
pub enum ResumeStep {
    /// The record at this position did more than erase.
    NonErase(u64),
    /// The resume did not select the parked cut, or the cut is not verified.
    Moved,
    /// The successor is not above this retired epoch.
    Retired(u64),
    /// The successor may be seated, and every epoch through this one is retired.
    After(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: parked_step
pub open spec fn later(a: u64, b: u64) -> u64 { if a < b { b } else { a } }

/// The earlier of two records that did more than erase.
// lean-link: parked_step
pub open spec fn merged(held: Option<u64>, found: Option<u64>) -> Option<u64> {
    match held {
        Some(a) => match found {
            Some(b) => Some(if a <= b { a } else { b }),
            None => Some(a),
        },
        None => found,
    }
}

// lean-link: parked_step = RTDB.Cell.Standing.liveStep
pub open spec fn erasing(
    parked: ParkedHead, held: Erasures, expected: ParkedHead, next: ParkedHead, epoch: u64, found: Option<u64>,
) -> EraseStep {
    if expected.position != parked.position || expected.version != parked.version {
        EraseStep::Moved
    } else if next.position < parked.position || next.version <= parked.version {
        EraseStep::NotNext
    } else {
        EraseStep::Next(Erasures {
            verified: match merged(held.non_erase, found) {
                None => later(held.verified, next.position),
                Some(_) => held.verified,
            },
            non_erase: merged(held.non_erase, found),
            retired: later(held.retired, epoch),
        })
    }
}

/// `selects` says whether the selection names the fence, the observed head and the verified prefix. `through` is what the
/// resume retires, and `suspended` the epoch that the suspension ended.
// lean-link: parked_step = RTDB.Cell.Standing.liveStep
pub open spec fn resuming(
    parked: ParkedHead, held: Erasures, expected: ParkedHead, selects: bool, through: u64, suspended: u64, successor: u64,
) -> ResumeStep {
    match held.non_erase {
        Some(position) => ResumeStep::NonErase(position),
        None => if expected.position != parked.position || expected.version < parked.version
            || held.verified < expected.position || !selects {
            ResumeStep::Moved
        } else if successor <= later(later(held.retired, through), suspended) {
            ResumeStep::Retired(later(later(held.retired, through), suspended))
        } else {
            ResumeStep::After(later(later(held.retired, through), suspended))
        },
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(a, b)))]
fn latest(a: u64, b: u64) -> u64 {
    if a >= b { a } else { b }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == merged(held, found)))]
fn first_non_erase(held: Option<u64>, found: Option<u64>) -> Option<u64> {
    match (held, found) {
        (Some(a), Some(b)) => if b < a { Some(b) } else { Some(a) },
        (Some(a), None) => Some(a),
        (None, found) => found,
    }
}

/// What an erase makes of the parked head `parked`: it saw `expected`, wrote `next` under `epoch`, and `found` is the first
/// record it knows of that did more than erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == erasing(parked, held, expected, next, epoch, found)))]
pub fn erase_step(
    parked: ParkedHead, held: Erasures, expected: ParkedHead, next: ParkedHead, epoch: u64, found: Option<u64>,
) -> EraseStep {
    if expected.position != parked.position || expected.version != parked.version { return EraseStep::Moved; }
    if next.position < parked.position || next.version <= parked.version { return EraseStep::NotNext; }
    let non_erase = first_non_erase(held.non_erase, found);
    let verified = if non_erase.is_none() { latest(held.verified, next.position) } else { held.verified };
    EraseStep::Next(Erasures { verified, non_erase, retired: latest(held.retired, epoch) })
}

/// Whether a resume may seat `successor` over the parked head `parked`. `expected` is the head that it saw, `selects` whether its
/// selection names the fence, that head and the verified prefix, `through` what it retires, and `suspended` the epoch
/// that the suspension ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == resuming(parked, held, expected, selects, through, suspended, successor),
))]
pub fn resume_step(
    parked: ParkedHead, held: Erasures, expected: ParkedHead, selects: bool, through: u64, suspended: u64, successor: u64,
) -> ResumeStep {
    if let Some(position) = held.non_erase { return ResumeStep::NonErase(position); }
    // Floor and annex revisions can advance the head's version without changing the parked cut.
    if expected.position != parked.position || expected.version < parked.version { return ResumeStep::Moved; }
    if expected.position > held.verified || !selects { return ResumeStep::Moved; }
    let retired = latest(latest(held.retired, through), suspended);
    if successor <= retired { ResumeStep::Retired(retired) } else { ResumeStep::After(retired) }
}
