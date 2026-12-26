//! Resolve fork and restore cuts from retained batch times and history floors.

use crate::snapshot::ReadBasis;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

#[path = "history_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_step;
pub use history_step::ForkFrom;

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
