//! Resolve fork and restore cuts from retained batch times and history floors.

use crate::snapshot::ReadBasis;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

/// Where a fork cuts its parent's history: at its head, as of a system time, through a committed position,
/// or at a bitemporal `(valid_time, system_time)` coordinate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

impl ForkFrom {
    pub const fn valid_time(self) -> Option<Timestamp> {
        match self {
            Self::Bitemporal { valid_time, .. } => Some(valid_time),
            Self::Head | Self::AsOf(_) | Self::Position(_) | Self::Exact { .. } => None,
        }
    }
}

/// The system times a database can be forked or restored at, `from` its history floor `through` its head.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RestorableRange {
    pub from: Timestamp,
    pub through: Timestamp,
}

pub fn basis_retired() -> Anomaly {
    Anomaly::from_code(crate::errors::BASIS_RETIRED, "No retained root covers the requested position")
}

/// The retained history runs from the catalog's read floor through the head's system time.
pub fn restorable_range(head: &impl ReadBasis, read_floor: Timestamp) -> RestorableRange {
    RestorableRange { from: read_floor, through: head.cut().system_time }
}
