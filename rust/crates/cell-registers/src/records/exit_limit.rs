//! How often a node of a pool may end itself because its served log is lost.
//!
//! One row per pool holds the last such exit. A node wins one by writing that row over exactly what it read, so of two nodes
//! at most one wins. `verification/verus/served_exit` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The time between two exits in one pool.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const EXIT_EVERY_MILLIS: i64 = 600_000;

/// The row, as one node sees it.
#[derive(Clone, Copy)]
pub struct LastExit {
    /// The row names the node that asks. No other process ever has its ID.
    pub own: bool,
    pub at: i64,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Exit {
    /// Write the row. The exit is won once the write landed.
    Claim,
    /// This node won it before.
    Won,
    /// Another node left too short a time ago, or its time is ahead of this clock.
    TooSoon,
}

/// Whether a node may leave at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match last {
        None => Exit::Claim,
        Some(row) => if row.own { Exit::Won } else if 0 <= row.at <= now && now - row.at >= EXIT_EVERY_MILLIS { Exit::Claim } else { Exit::TooSoon },
    },
))]
pub fn exit(last: Option<LastExit>, now: i64) -> Exit {
    match last {
        None => Exit::Claim,
        Some(LastExit { own: true, .. }) => Exit::Won,
        Some(LastExit { own: false, at }) => {
            if 0 <= at && at <= now && now - at >= EXIT_EVERY_MILLIS { Exit::Claim } else { Exit::TooSoon }
        }
    }
}
