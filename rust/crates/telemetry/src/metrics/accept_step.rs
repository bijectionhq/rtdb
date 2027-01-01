//! The totals of an accept loop, in the one order in which their names and their values are listed.
//!
//! `verification/verus/w27_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an accept loop counts.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// Select the reader before taking any atomic loads.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match total {
        Total::Accepted => out == readers.0,
        Total::RefusedPermits => out == readers.1,
        Total::Errors => out == readers.2,
        Total::HandshakeFailures => out == readers.3,
        Total::AlpnMismatches => out == readers.4,
        Total::Silent => out == readers.5,
        Total::Unread => out == readers.6,
    },
))]
pub(super) fn reader<T>(total: Total, readers: (T, T, T, T, T, T, T)) -> T {
    match total {
        Total::Accepted => readers.0,
        Total::RefusedPermits => readers.1,
        Total::Errors => readers.2,
        Total::HandshakeFailures => readers.3,
        Total::AlpnMismatches => readers.4,
        Total::Silent => readers.5,
        Total::Unread => readers.6,
    }
}
