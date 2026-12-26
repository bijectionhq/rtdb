//! Where a fork cuts the history of its parent, on each of the two axes of time.
//!
//! `verification/verus/w28_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a fork cuts its parent's history: at its head, as of a system time, through a committed position,
/// or at a bitemporal `(valid_time, system_time)` coordinate.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkFrom {
    Head,
    AsOf(Timestamp),
    Position(u64),
    Exact { position: u64, time: Timestamp },
    /// A bitemporal fork cutting both the system-time axis (optional `system_time` or `position`, defaulting to Head)
    /// and the valid-time axis (inclusive upper bound `valid_time`).
    /// When both are supplied, the system time must match the recorded time at that position.
    Bitemporal { system_time: Option<Timestamp>, position: Option<u64>, valid_time: Timestamp },
}

#[cfg(verus_keep_ghost)]
verus! {

/// The last valid time that a fork keeps. Only a bitemporal one cuts that axis.
pub open spec fn valid_bound(from: ForkFrom) -> Option<Timestamp> {
    match from {
        ForkFrom::Bitemporal { system_time: _, position: _, valid_time } => Some(valid_time),
        _ => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkFrom {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == valid_bound(self)))]
    pub const fn valid_time(self) -> Option<Timestamp> {
        match self {
            Self::Bitemporal { valid_time, .. } => Some(valid_time),
            Self::Head | Self::AsOf(_) | Self::Position(_) | Self::Exact { .. } => None,
        }
    }
}
