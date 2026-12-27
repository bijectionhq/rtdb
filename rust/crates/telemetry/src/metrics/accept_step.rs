//! The totals of an accept loop, in the one order in which their names and their values are listed.
//!
//! `verification/verus/w27_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an accept loop counts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Total {
    Accepted,
    RefusedPermits,
    Errors,
    HandshakeFailures,
    AlpnMismatches,
    Silent,
    Unread,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn place_of(total: Total) -> int {
    match total {
        Total::Accepted => 0,
        Total::RefusedPermits => 1,
        Total::Errors => 2,
        Total::HandshakeFailures => 3,
        Total::AlpnMismatches => 4,
        Total::Silent => 5,
        Total::Unread => 6,
    }
}

}

/// The total at a place of the list, which ends behind the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> place_of(total) == place,
    out is None ==> place >= 7,
))]
pub(super) fn total_at(place: usize) -> Option<Total> {
    match place {
        0 => Some(Total::Accepted),
        1 => Some(Total::RefusedPermits),
        2 => Some(Total::Errors),
        3 => Some(Total::HandshakeFailures),
        4 => Some(Total::AlpnMismatches),
        5 => Some(Total::Silent),
        6 => Some(Total::Unread),
        _ => None,
    }
}
