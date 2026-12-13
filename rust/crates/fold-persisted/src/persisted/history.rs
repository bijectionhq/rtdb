//! Resolve fork and restore cuts from retained batch times and history floors.

use crate::snapshot::ReadBasis;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

/// Where a fork cuts its parent's history: at its head, as of a system time, or through a committed position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkFrom {
    Head,
    AsOf(Timestamp),
    Position(u64),
    Exact { position: u64, time: Timestamp },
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

/// A fork or restore cut below `floor`, the oldest system time the database's files still hold every version from.
pub fn before_history(floor: Timestamp) -> Anomaly {
    Anomaly::from_code(crate::errors::RTDB_HISTORY_WINDOW,
        format!("The cut is before the database's retained history; the earliest system time it can be cut at is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}

/// The retained history runs from the catalog's read floor through the head's system time.
pub fn restorable_range(head: &impl ReadBasis, read_floor: Timestamp) -> RestorableRange {
    RestorableRange { from: read_floor, through: head.cut().system_time }
}
