//! What a caller that names a writer epoch is told of the suspension of its database.
//!
//! A caller acts on the answer: it resumes, restores or drops under the receipt, or it goes on as if nothing stood. So a
//! receipt is only ever given to the epoch that it is for, and a stopped database never answers that it runs.
//!
//! `verification/verus/suspension_scope` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_cell::lifecycle::fork_list_step::ForkGrowth;

/// How a database stands that has not ended.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Stands {
    Serving,
    /// A suspension of `epoch` began and is not sealed.
    Suspending { epoch: u64 },
    /// A suspension of `epoch` stands, or its resume is under way.
    Held { epoch: u64 },
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum ScopeAnswer {
    /// A resume or a restore retired the epoch.
    Retired,
    /// The suspension of another epoch stands.
    AnotherSuspension,
    /// The suspension of the epoch stands.
    Receipt,
    /// There is no sealed receipt yet.
    NotYet,
    /// Nothing suspends the database.
    Running,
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

} // verus!

/// The answer for the epoch `asked`. `retired_through` is the highest epoch that a resume or a restore retired. The epoch of a
/// suspension that stands is answered for the suspension even when it is retired already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Retired == (asked <= retired_through && suspended_epoch(stands) != Some(asked)),
        out is Receipt == (stands is Held && suspended_epoch(stands) == Some(asked)),
        out is Running == (stands is Serving && asked > retired_through),
        out is AnotherSuspension == (stands is Held && suspended_epoch(stands) != Some(asked) && asked > retired_through),
))]
pub(super) fn scope_answer(asked: u64, retired_through: u64, stands: Stands) -> ScopeAnswer {
    let retired = asked <= retired_through;
    match stands {
        Stands::Serving => if retired { ScopeAnswer::Retired } else { ScopeAnswer::Running },
        Stands::Suspending { epoch } => if retired && epoch != asked { ScopeAnswer::Retired } else { ScopeAnswer::NotYet },
        Stands::Held { epoch } => {
            if epoch == asked {
                ScopeAnswer::Receipt
            } else if retired {
                ScopeAnswer::Retired
            } else {
                ScopeAnswer::AnotherSuspension
            }
        }
    }
}

/// What a page of forks says of forks that it does not name.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
