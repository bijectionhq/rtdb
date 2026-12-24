//! Which heads the register takes for the two logs that a node keeps for itself.
//!
//! The served log holds the claims that the node served. The probe log only shows that the keepers take a new segment, so no
//! keeper may ever take a record of it: each of its segments ends before its first position, and the header that its keepers
//! enforce says so. Neither log imports a parked image, a restore or an annex.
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
    /// A parked image or an end.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The segment is empty for good, and the one after it starts at the same position.
pub open spec fn takes_nothing(base: u64, last_allowed: u64) -> bool { base == 1 && last_allowed == 0 }

pub open spec fn admitted(log: OwnLog, bare: bool, held: Option<bool>, opens: Opens) -> bool {
    bare && match (opens, held) {
        (Opens::Empty, None) => true,
        (Opens::Segment { base, last_allowed }, Some(own)) => own && (log is Probe ==> takes_nothing(base, last_allowed)),
        _ => false,
    }
}

}

/// Whether the register takes a head of the node's own `log`. `bare`: the write brings no input and no annex. `held`: a head
/// stands, and it is of the same database and keeps no cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(log, bare, held, opens)))]
pub fn admits(log: OwnLog, bare: bool, held: Option<bool>, opens: Opens) -> bool {
    if !bare {
        return false;
    }
    match (opens, held) {
        (Opens::Empty, None) => true,
        (Opens::Segment { base, last_allowed }, Some(own)) => own && match log {
            OwnLog::Served => true,
            OwnLog::Probe => base == 1 && last_allowed == 0,
        },
        _ => false,
    }
}
