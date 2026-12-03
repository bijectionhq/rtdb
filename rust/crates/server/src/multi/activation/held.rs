use rtdb_stream_journal::Lsn;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The restored checkpoint a custody hold keeps: its position, the position it
/// covers through, and the digest of its exact record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointRef {
    pub at: Lsn,
    pub through: Lsn,
    pub record_sha256: [u8; 32],
}

/// The custody `Hold` an installer wrote for the recovery operation and the
/// checkpoint it keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldRef {
    pub id: Uuid,
    pub checkpoint: CheckpointRef,
}

impl HoldRef {
    /// Whether a newer base has replaced the held checkpoint on a journal whose
    /// retained floor is `floor`. The trim rule (T2) lets no trim reach a held
    /// position, so a floor above the held checkpoint means the hold was
    /// released first, and the `Unhold` need not itself still be retained.
    pub fn released(&self, floor: Lsn) -> bool {
        floor > self.checkpoint.at
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedDelta {
    pub records: u64,
    pub bytes: u64,
    pub objects: u64,
}

impl PreparedDelta {
    pub fn covers(self, usage: Self) -> bool {
        usage.records <= self.records && usage.bytes <= self.bytes && usage.objects <= self.objects
    }
}
