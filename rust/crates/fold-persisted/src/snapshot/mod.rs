mod basis;
mod drops;
mod hold;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod read_caps;
mod snapshot;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod snapshot_step;

pub(crate) use drops::TableDrops;
pub use drops::ShownRows;
pub use hold::SnapshotMemos;
pub use snapshot::{LeftRows, Snapshot, TableIdentity};
pub(crate) use snapshot::SnapshotMasks;
pub use basis::ReadBasis;

use rtdb_value::{error::Anomaly, timestamp::Timestamp};

pub(crate) fn history_window(floor: Timestamp) -> Anomaly {
    Anomaly::from_code(crate::errors::RTDB_HISTORY_WINDOW,
        format!("The read's system time is before the database's retained history; the earliest readable system time is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}
