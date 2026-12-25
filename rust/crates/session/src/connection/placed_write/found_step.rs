//! What a session's own resolution of its writes came to, before anything is sent.
//!
//! `verification/verus/found_writes` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use {vstd::prelude::*, crate::basis::Found};
#[cfg(not(verus_keep_ghost))]
use crate::txn::basis::Found;

/// How the resolution ended.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Came {
    Resolved { empty: bool },
    Failed,
}

/// `stopped` says that a failure has a reason which another basis does not cure, such as a cancelled request. It says nothing of a
/// resolution that ended well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    came == (Came::Resolved { empty: true }) ==> out is Nothing,
    came == (Came::Resolved { empty: false }) ==> out is Writes,
    came is Failed && stopped ==> out is Stopped,
    came is Failed && !stopped ==> out is Failed,
))]
pub(super) fn found(came: Came, stopped: bool) -> Found {
    match came {
        Came::Resolved { empty } => if empty { Found::Nothing } else { Found::Writes },
        Came::Failed => if stopped { Found::Stopped } else { Found::Failed },
    }
}

#[cfg(test)]
#[test]
fn an_empty_resolution_is_never_taken_for_writes() {
    for stopped in [false, true] {
        assert_eq!(found(Came::Resolved { empty: true }, stopped), Found::Nothing);
        assert_eq!(found(Came::Resolved { empty: false }, stopped), Found::Writes);
    }
    assert_eq!((found(Came::Failed, true), found(Came::Failed, false)), (Found::Stopped, Found::Failed));
}
