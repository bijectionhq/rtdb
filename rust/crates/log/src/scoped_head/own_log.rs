//! Which heads the register takes for the two logs that a node keeps for itself.
//!
//! The served log holds the claims that the node served. The probe log only shows that the keepers take a new segment, so no
//! keeper may ever take a record of it: each of its segments ends before its first position, and the header that its keepers
//! enforce says so. Neither log imports a parked image, a restore or an annex.
//!
//! Another node of the pool ends both logs once the node has ended. Until then neither has an end, and after that neither has
//! a birth.
//! `verification/verus/own_log` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum OwnLog {
    Served,
    Probe,
}

/// What the next head opens.
#[derive(Clone, Copy)]
pub enum Opens {
    /// The empty image of a birth.
    Empty,
    /// A segment whose first position is `base` and whose keepers take no record past `last_allowed`.
    Segment { base: u64, last_allowed: u64 },
    /// A terminal end without a memo.
    End,
    /// A parked image or another end.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The segment is empty for good, and the one after it starts at the same position.
pub open spec fn takes_nothing(base: u64, last_allowed: u64) -> bool { base == 1 && last_allowed == 0 }

pub open spec fn admitted(log: OwnLog, gone: bool, bare: bool, held: Option<bool>, opens: Opens) -> bool {
    bare && match (opens, held) {
        (Opens::Empty, None) => !gone,
        (Opens::Segment { base, last_allowed }, Some(own)) => own && (log is Probe ==> takes_nothing(base, last_allowed)),
        (Opens::End, Some(own)) => own && gone,
        _ => false,
    }
}

}

/// Whether the register takes a head of a node's own `log`. `gone`: the node has ended and another one settles its logs.
/// `bare`: the write brings no input and no annex. `held`: a head stands, and it is of the same database and keeps no cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(log, gone, bare, held, opens)))]
pub fn admits(log: OwnLog, gone: bool, bare: bool, held: Option<bool>, opens: Opens) -> bool {
    if !bare {
        return false;
    }
    match (opens, held) {
        (Opens::Empty, None) => !gone,
        (Opens::Segment { base, last_allowed }, Some(own)) => own && match log {
            OwnLog::Served => true,
            OwnLog::Probe => base == 1 && last_allowed == 0,
        },
        (Opens::End, Some(own)) => own && gone,
        _ => false,
    }
}

/// Which log of this node a database is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(OwnLog::Served) <==> served,
        out == Some(OwnLog::Probe) <==> probe && !served,
))]
pub fn here(served: bool, probe: bool) -> Option<OwnLog> {
    if served {
        Some(OwnLog::Served)
    } else if probe {
        Some(OwnLog::Probe)
    } else {
        None
    }
}

/// The log of a node that a database is, and whether that node has ended. `here`: a log of this node, which runs. `ended`: a
/// log of a node that this one settles.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (here, ended) {
        (Some(log), _) => out == Some((log, false)),
        (None, Some(log)) => out == Some((log, true)),
        (None, None) => out is None,
    },
))]
pub fn whose(here: Option<OwnLog>, ended: Option<OwnLog>) -> Option<(OwnLog, bool)> {
    match (here, ended) {
        (Some(log), _) => Some((log, false)),
        (None, Some(log)) => Some((log, true)),
        (None, None) => None,
    }
}
