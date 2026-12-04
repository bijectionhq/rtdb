use rtdb_types::{Anomaly, Timestamp, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

/// An applied transaction cut: the position a request reads or writes at, and its system time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cut {
    pub basis: Basis,
    pub system_time: Timestamp,
}

pub fn history_window(floor: Timestamp) -> Anomaly {
    Anomaly::incorrect(rtdb_types::HISTORY_WINDOW,
        format!("The read's system time is before the database's retained history; the earliest readable system time is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}
