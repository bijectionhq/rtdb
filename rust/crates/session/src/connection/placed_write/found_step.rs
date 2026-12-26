//! What a session's own resolution of its writes came to, before anything is sent.
//!
//! `verification/verus/found_writes` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::basis::{Found, JudgedAt, judged_at, opens_confirmed};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::basis::judged;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use crate::txn::basis::judged;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::txn::basis::{Found, JudgedAt, judged_at, opens_confirmed};

/// How a session write opens its resolution read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum WriteReadMode {
    /// Resolve against the local seated writer's committed head.
    /// An empty effect or a retryable failure needs a confirmed read before it can be exposed.
    Optimistic,
    /// Confirm the head with a quorum linearizable read before resolving.
    Linearizable,
}

/// Only a write without an existing resolution needs a check for draws.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(super) enum Start {
    Staged,
    New { draws: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.freshMode
pub(super) open spec fn mode_of(start: Start) -> WriteReadMode {
    match start {
        Start::New { draws: false } => WriteReadMode::Optimistic,
        _ => WriteReadMode::Linearizable,
    }
}

}

/// A fresh read after staging is already a retry, even if the staged result was discarded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == mode_of(start),
    out is Optimistic <==> start == (Start::New { draws: false }),
))]
pub(super) fn first_mode(start: Start) -> WriteReadMode {
    match start {
        Start::Staged => WriteReadMode::Linearizable,
        Start::New { draws } => if opens_confirmed(false, draws) {
            WriteReadMode::Linearizable
        } else {
            WriteReadMode::Optimistic
        },
    }
}

/// Consume the attempt before opening its read, including when opening fails or is cancelled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == *old(next),
    *final(next) is Linearizable,
))]
pub(super) fn take_mode(next: &mut WriteReadMode) -> WriteReadMode {
    let current = *next;
    *next = WriteReadMode::Linearizable;
    current
}

/// How the resolution ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(super) enum Came {
    Resolved { empty: bool },
    Failed { stopped: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.stagedStop
pub(super) open spec fn staged_stop(cancelled: bool, detached: bool, request_cancelled: bool) -> bool {
    cancelled || detached || request_cancelled
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.resolutionOf
pub(super) open spec fn resolution_of(came: Came) -> Found {
    match came {
        Came::Resolved { empty: true } => Found::Nothing,
        Came::Resolved { empty: false } => Found::Writes,
        Came::Failed { stopped: true } => Found::Stopped,
        Came::Failed { stopped: false } => Found::Failed,
    }
}

}

/// A new read cannot restore a lost attachment or revive a cancelled request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (Came::Failed { stopped: staged_stop(cancelled, detached, request_cancelled) }),
    out == (Came::Failed { stopped: cancelled || detached || request_cancelled }),
))]
pub(super) fn staged_failure(cancelled: bool, detached: bool, request_cancelled: bool) -> Came {
    Came::Failed { stopped: detached || request_cancelled || cancelled }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == resolution_of(came),
    came == (Came::Resolved { empty: true }) ==> out is Nothing,
    came == (Came::Resolved { empty: false }) ==> out is Writes,
    came == (Came::Failed { stopped: true }) ==> out is Stopped,
    came == (Came::Failed { stopped: false }) ==> out is Failed,
))]
pub(super) fn found(came: Came) -> Found {
    match came {
        Came::Resolved { empty } => if empty { Found::Nothing } else { Found::Writes },
        Came::Failed { stopped } => if stopped { Found::Stopped } else { Found::Failed },
    }
}

/// Recheck an unsettled basis only for an empty write or a failure a fresh read might cure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == judged(settled, resolution_of(came)),
    out is Fresh <==> !settled && (
        came == (Came::Resolved { empty: true }) || came == (Came::Failed { stopped: false })
    ),
))]
pub(super) fn resolution_basis(settled: bool, came: Came) -> JudgedAt {
    judged_at(settled, found(came))
}

#[cfg(test)]
#[test]
fn an_empty_resolution_is_never_taken_for_writes() {
    assert_eq!(found(Came::Resolved { empty: true }), Found::Nothing);
    assert_eq!(found(Came::Resolved { empty: false }), Found::Writes);
    assert_eq!(found(Came::Failed { stopped: true }), Found::Stopped);
    assert_eq!(found(Came::Failed { stopped: false }), Found::Failed);
}

#[cfg(test)]
#[test]
fn only_an_unsettled_failure_without_a_stop_reopens() {
    for settled in [false, true] {
        for cancelled in [false, true] {
            for detached in [false, true] {
                for request_cancelled in [false, true] {
                    let came = staged_failure(cancelled, detached, request_cancelled);
                    assert_eq!(
                        resolution_basis(settled, came) == JudgedAt::Fresh,
                        !settled && !cancelled && !detached && !request_cancelled,
                    );
                }
            }
        }
    }
}
