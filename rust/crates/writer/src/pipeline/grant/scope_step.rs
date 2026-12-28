//! Whether a call that names a writer epoch may run under the seat's admission.
//!
//! `verification/verus/scope_verdict` mounts this file. The link area `scope_verdict` proves `judged` equal to Lean
//! `RTDB.Writer.Suspension.scopeDecision` at the epoch in force, `clears` to `RTDB.Writer.SuspensionKind.admits`, and
//! `covered` to the refusal of `RTDB.Writer.SuspensionKind.grantedKind`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The answer to one call, in the order the checks are made.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: scope_verdict
pub enum ScopeVerdict {
    Admitted,
    /// A resume retired the epoch, so no seat serves it again.
    Retired,
    /// The epoch is not the one in force.
    Stale,
    Suspended,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: scope_verdict = RTDB.Writer.Suspension.PoolAllowed
pub open spec fn pool_applies(named_pool: Option<bool>) -> bool {
    match named_pool { Some(same) => same, None => true }
}

// lean-link: scope_verdict = RTDB.Writer.Suspension.LiveSeat
pub open spec fn unfenced(owned_fence: Option<bool>) -> bool {
    match owned_fence { Some(fenced) => !fenced, None => false }
}

// lean-link: scope_verdict = RTDB.Writer.Suspension.requestedEpoch
pub open spec fn requested_epoch(named: Option<u64>, current: u64) -> u64 {
    match named { Some(epoch) => epoch, None => current }
}

/// A suspension never blocks the right to erasure and blocks everything else.
// lean-link: scope_verdict = RTDB.Writer.SuspensionKind.admits
pub open spec fn clears(suspended: bool, erasure: bool) -> bool { erasure || !suspended }

// lean-link: scope_verdict = RTDB.Writer.SuspensionKind.transactKind
pub open spec fn sole_submit(typed: bool, otherwise_empty: bool) -> bool { typed && otherwise_empty }

/// A grant covers a transaction that can erase in some branch only if it carries erase rights.
// lean-link: scope_verdict = RTDB.Writer.SuspensionKind.grantedKind
pub open spec fn covered(uses_erasure: bool, erases: bool) -> bool { !uses_erasure || erases }

/// `named` is the epoch the call names, `current` the one in force, and `retired` the highest a resume retired, zero
/// before the first.
// lean-link: scope_verdict = RTDB.Writer.Suspension.scopeDecision
pub open spec fn judged(named: u64, current: u64, retired: u64, suspended: bool, erasure: bool) -> ScopeVerdict {
    if retired != 0 && named <= retired {
        ScopeVerdict::Retired
    } else if named != current || current == 0 {
        ScopeVerdict::Stale
    } else if clears(suspended, erasure) {
        ScopeVerdict::Admitted
    } else {
        ScopeVerdict::Suspended
    }
}

} // verus!

/// An unnamed pool imposes no restriction. A named one has to match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pool_applies(named_pool)))]
pub fn pool_allowed(named_pool: Option<bool>) -> bool {
    !matches!(named_pool, Some(false))
}

/// Only an owner can supply a fence observation. A missing observation never admits the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unfenced(owned_fence)))]
pub fn seat_live(owned_fence: Option<bool>) -> bool {
    matches!(owned_fence, Some(false))
}

/// A speculative read defaults to the current epoch only when the caller supplied none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == requested_epoch(named, current)))]
pub fn snapshot_epoch(named: Option<u64>, current: u64) -> u64 {
    match named {
        Some(epoch) => epoch,
        None => current,
    }
}

/// Whether a request may run under the admission, `erasure` when it only erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clears(suspended, erasure)))]
pub fn admits(suspended: bool, erasure: bool) -> bool {
    erasure || !suspended
}

/// Only a typed submit with no alternative can establish erasure admission from its operations alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == sole_submit(submit.is_some(), otherwise_empty),
    out is Some ==> out == submit,
))]
pub fn erasure_candidate<T>(submit: Option<T>, otherwise_empty: bool) -> Option<T> {
    if otherwise_empty { submit } else { None }
}

/// Whether a grant covers a transaction, `uses_erasure` when one of its branches erases and `erases` when the grant may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covered(uses_erasure, erases)))]
pub fn grant_covers(uses_erasure: bool, erases: bool) -> bool {
    !uses_erasure || erases
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judged(named, current, retired, suspended, erasure)))]
pub fn scope_verdict(named: u64, current: u64, retired: u64, suspended: bool, erasure: bool) -> ScopeVerdict {
    if retired != 0 && named <= retired { return ScopeVerdict::Retired; }
    if named != current || current == 0 { return ScopeVerdict::Stale; }
    if admits(suspended, erasure) { ScopeVerdict::Admitted } else { ScopeVerdict::Suspended }
}
