//! What one order about the end of a database establishes, and why a local head refuses it.
//!
//! `verification/verus/w29_c04_steps` mounts this file and `rust/crates/history` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one order can establish. The caller must still check the concrete
/// identity, fence, ownership, statement and scope required by that operation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Evidence {
    TargetOnly,
    Read,
    Release,
    ParentEnd,
    Suspension { by_owner: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Operation {
    Restore,
    Drop,
    Loss,
}

/// A visible single-process head. No quarantine, hidden restore or declared loss can stand here.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LocalRefusal {
    Custody,
    Restore,
    Fence,
    Parent,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn speaks_for_region(evidence: Evidence) -> bool {
    evidence is Read || evidence is Release
}

pub open spec fn speaks_for_member(evidence: Evidence) -> bool {
    evidence is ParentEnd || speaks_for_region(evidence)
}

pub open spec fn admitted(standalone: bool, operation: Operation, evidence: Evidence) -> bool {
    match evidence {
        Evidence::TargetOnly => standalone,
        Evidence::Suspension { by_owner } => operation is Restore && (standalone || by_owner),
        Evidence::Read => !(operation is Restore),
        Evidence::Release => !(operation is Restore) || standalone,
        Evidence::ParentEnd => operation is Drop,
    }
}

/// The read of a target, where there was one, reached the fence.
pub open spec fn reaches(read: Option<u64>, at: u64) -> bool {
    match read {
        Some(read) => at <= read,
        None => true,
    }
}

pub open spec fn stands_at(at: u64, head: Option<u64>) -> bool {
    head == Some(at)
}

pub open spec fn answers(told: Option<u64>, read: Option<u64>, head: Option<u64>) -> bool {
    match told {
        Some(at) => stands_at(at, head) && reaches(read, at),
        None => false,
    }
}

} // verus!

/// Only an actual register reading or release can speak for a region, including its other families.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == speaks_for_region(evidence)))]
pub(crate) fn covers_region(evidence: Evidence) -> bool {
    match evidence {
        Evidence::Read | Evidence::Release => true,
        Evidence::TargetOnly | Evidence::ParentEnd | Evidence::Suspension { .. } => false,
    }
}

/// A parent end settles one fork, and nothing else of its region.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == speaks_for_member(evidence)))]
pub(crate) fn covers_member(evidence: Evidence) -> bool {
    match evidence {
        Evidence::ParentEnd => true,
        other => covers_region(other),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (operation is Restore)))]
pub(crate) fn is_restore(operation: Operation) -> bool {
    match operation {
        Operation::Restore => true,
        Operation::Drop | Operation::Loss => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (operation is Drop)))]
pub(crate) fn is_drop(operation: Operation) -> bool {
    match operation {
        Operation::Drop => true,
        Operation::Restore | Operation::Loss => false,
    }
}

/// A release to dispose of data cannot authorize a managed rewind. A target exemption
/// says nothing about a relative or an unreadable range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(standalone, operation, evidence)))]
pub(crate) fn admits(standalone: bool, operation: Operation, evidence: Evidence) -> bool {
    match evidence {
        Evidence::TargetOnly => standalone,
        Evidence::Suspension { by_owner } => is_restore(operation) && (standalone || by_owner),
        Evidence::Read => !is_restore(operation),
        Evidence::Release => !is_restore(operation) || standalone,
        Evidence::ParentEnd => is_drop(operation),
    }
}

/// Only a read of the target is comparable with its fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if of_target { Some(position) } else { None },
))]
pub(crate) fn target_read(of_target: bool, position: u64) -> Option<u64> {
    if of_target { Some(position) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaches(read, at)))]
pub(crate) fn read_reaches(read: Option<u64>, at: u64) -> bool {
    match read {
        Some(read) => at <= read,
        None => true,
    }
}

/// The fence that an order tells is the one at which the head stands now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands_at(at, head)))]
pub(crate) fn is_current_fence(at: u64, head: Option<u64>) -> bool {
    match head {
        Some(stands) => stands == at,
        None => false,
    }
}

/// An order that needs a fence names the current one, from a read that reached it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answers(told, read, head)))]
pub(crate) fn answers_fence(told: Option<u64>, read: Option<u64>, head: Option<u64>) -> bool {
    match told {
        Some(at) => is_current_fence(at, head) && read_reaches(read, at),
        None => false,
    }
}

/// `same` says whether the parent that an order requires is the fork's origin. Without one nothing is required.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same != Some(false))))]
pub(crate) fn has_required_parent(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => true,
    }
}

/// The first reason that a fresh order meets at a local head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> admitted && !restored && fenced && parented,
        out == Some(LocalRefusal::Custody) <==> !admitted,
        out == Some(LocalRefusal::Restore) <==> admitted && restored,
        out == Some(LocalRefusal::Fence) <==> admitted && !restored && !fenced,
        out == Some(LocalRefusal::Parent) <==> admitted && !restored && fenced && !parented,
))]
pub(crate) fn local_refusal(admitted: bool, restored: bool, fenced: bool, parented: bool) -> Option<LocalRefusal> {
    if !admitted {
        Some(LocalRefusal::Custody)
    } else if restored {
        Some(LocalRefusal::Restore)
    } else if !fenced {
        Some(LocalRefusal::Fence)
    } else if !parented {
        Some(LocalRefusal::Parent)
    } else {
        None
    }
}
