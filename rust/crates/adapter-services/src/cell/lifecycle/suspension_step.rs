//! What a caller that names a writer epoch is told of the suspension of its database.
//!
//! A caller acts on the answer: it resumes, restores or drops under the receipt, or it goes on as if nothing stood. So a
//! receipt is only ever given to the epoch that it is for, and a stopped database never answers that it runs. An answer that
//! names another epoch leads the caller to where the database stands.
//!
//! `verification/verus/suspension_scope` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_cell::lifecycle::fork_list_step::ForkGrowth;

/// How a database stands that has not ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stands {
    Serving,
    /// A suspension of `epoch` began and is not sealed.
    Suspending { epoch: u64 },
    /// A suspension of `epoch` stands, or its resume is under way.
    Held { epoch: u64 },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ScopeAnswer {
    /// A resume or a restore retired the epoch. `in_force` is a later one, and its answer names no further epoch.
    Retired { in_force: u64 },
    /// The suspension of another epoch stands.
    AnotherSuspension,
    /// The suspension of the epoch stands.
    Receipt,
    /// There is no sealed receipt yet.
    NotYet,
    /// Nothing suspends the database.
    Running,
    /// Nothing suspends the database, and the epoch of its head is retired itself: a writer that a resume seated was
    /// quarantined. No epoch is in force until another writer is seated.
    NoWriter,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The epoch of the suspension that stands or begins.
pub(super) open spec fn suspended_epoch(stands: Stands) -> Option<u64> {
    match stands {
        Stands::Serving => None,
        Stands::Suspending { epoch } => Some(epoch),
        Stands::Held { epoch } => Some(epoch),
    }
}

/// The epoch that says how the database stands: the suspended one, else the `current` one of the head.
pub(super) open spec fn standing_epoch(current: u64, stands: Stands) -> u64 {
    match suspended_epoch(stands) {
        Some(epoch) => epoch,
        None => current,
    }
}

} // verus!

/// The answer for the epoch `asked`, where `current` is the epoch of the head. A resume, a restore and an erase under a
/// suspension each raise `retired_through`. A suspension begins only at an epoch above it (`suspend_writer_step`), so a later
/// epoch that is retired while the suspension stands was an erase's own, or is one that the resume under way retires.
/// Neither ended the suspension, so the answer is the suspension.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Retired == (asked <= retired_through && asked < standing_epoch(current, stands)),
        out matches ScopeAnswer::Retired { in_force } ==> in_force == standing_epoch(current, stands),
        out is Receipt == (stands is Held && suspended_epoch(stands) == Some(asked)),
        out is Running == (stands is Serving && asked > retired_through),
        out is AnotherSuspension == (stands is Held && suspended_epoch(stands) != Some(asked) && !(out is Retired)),
        out is NoWriter == (stands is Serving && current <= asked <= retired_through),
))]
pub(super) fn scope_answer(asked: u64, current: u64, retired_through: u64, stands: Stands) -> ScopeAnswer {
    let retired = asked <= retired_through;
    match stands {
        Stands::Serving => {
            if !retired {
                ScopeAnswer::Running
            } else if asked < current {
                ScopeAnswer::Retired { in_force: current }
            } else {
                ScopeAnswer::NoWriter
            }
        }
        Stands::Suspending { epoch } => {
            if retired && asked < epoch { ScopeAnswer::Retired { in_force: epoch } } else { ScopeAnswer::NotYet }
        }
        Stands::Held { epoch } => {
            if epoch == asked {
                ScopeAnswer::Receipt
            } else if retired && asked < epoch {
                ScopeAnswer::Retired { in_force: epoch }
            } else {
                ScopeAnswer::AnotherSuspension
            }
        }
    }
}

/// What a page of forks says of forks that it does not name.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MoreForks {
    Never,
    /// None while the suspension of the receipt stands.
    WhileSuspended,
    Open,
}

/// `receipt` is whether the page has the receipt of the suspension that it was asked for. Without one the caller could not
/// tell which suspension keeps the list complete, so the page says that a fork can begin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Never == (growth is Never),
        out is WhileSuspended == (growth is Paused && receipt),
))]
pub(super) fn more_forks(growth: ForkGrowth, receipt: bool) -> MoreForks {
    match growth {
        ForkGrowth::Never => MoreForks::Never,
        ForkGrowth::Paused => if receipt { MoreForks::WhileSuspended } else { MoreForks::Open },
        ForkGrowth::Open => MoreForks::Open,
    }
}
