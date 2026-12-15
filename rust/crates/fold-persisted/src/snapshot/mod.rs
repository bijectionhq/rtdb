mod basis;
mod hold;
mod snapshot;

pub use hold::{ReadHolds, SnapshotMemos};
pub use snapshot::Snapshot;
pub use basis::ReadBasis;

use rtdb_value::{error::Anomaly, position::{ReplicaPosition, StorageEpoch, StorageVersion}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

/// The installed replica prefix captured with a physical catalog.
/// The log epoch is explicit because its empty prefix is encoded as epoch base minus one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogCut {
    pub storage_version: StorageVersion,
    pub storage_epoch: StorageEpoch,
    pub replica_epoch: StorageEpoch,
    pub through: ReplicaPosition,
}

/// The published root used to reconstruct an admitted catalog cut.
#[derive(Clone, Copy, Debug)]
pub struct CatalogCheckpoint {
    pub boundary: ReplicaPosition,
    pub root: [u8; 32],
}

#[derive(Clone, Copy, Debug)]
pub struct CatalogPublication {
    pub cut: CatalogCut,
    pub checkpoint: CatalogCheckpoint,
}

pub(crate) fn history_window(floor: Timestamp) -> Anomaly {
    Anomaly::from_code(crate::errors::RTDB_HISTORY_WINDOW,
        format!("The read's system time is before the database's retained history; the earliest readable system time is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}
