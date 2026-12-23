//! What is left to do of a Resume that the head has recorded.
//!
//! A Resume writes the head three times: it selects, seats and completes, at three versions in a row. Whoever finds a
//! selected one goes on from the head that stands, so a lost reply or a caller that left ends in the same successor.
//! `verification/verus/pending_resume` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Left {
    /// The selection stands over the parked head, and no successor is seated.
    Seat,
    /// The selected successor is seated.
    Complete,
    /// The head is neither. Nothing is written over it.
    Unsettled,
}

/// The next write of a Resume that selected `successor_epoch` in the head of version `selected_at`. The head stands at
/// `version` with the writer epoch `writer_epoch`, and `hot` says that a writer is seated there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Seat <==> version == selected_at,
    out is Complete <==> version != selected_at && version == successor_epoch && writer_epoch == successor_epoch && hot,
))]
pub(super) fn left(selected_at: u64, successor_epoch: u64, version: u64, writer_epoch: u64, hot: bool) -> Left {
    if version == selected_at {
        Left::Seat
    } else if version == successor_epoch && writer_epoch == successor_epoch && hot {
        Left::Complete
    } else {
        Left::Unsettled
    }
}
