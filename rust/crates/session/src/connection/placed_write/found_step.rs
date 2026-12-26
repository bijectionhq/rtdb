//! What a session's own resolution of its writes came to, before anything is sent.
//!
//! `verification/verus/found_writes` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::basis::{Found, JudgedAt, judged_at};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::txn::basis::{Found, JudgedAt, judged_at};

/// How the resolution ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Came {
    Resolved { empty: bool },
    Failed { stopped: bool },
}

/// A new read cannot restore a lost attachment or revive a cancelled request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (Came::Failed { stopped: cancelled || detached || request_cancelled }),
))]
pub(super) fn staged_failure(cancelled: bool, detached: bool, request_cancelled: bool) -> Came {
    Came::Failed { stopped: detached || request_cancelled || cancelled }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
