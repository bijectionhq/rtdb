use rtdb_storage_encoding::time::RowVersion;
use serde::{Deserialize, Serialize};

/// One row version: the entity it belongs to and the event that wrote it, its system time, transaction version and within-commit ordinal.
/// An erase names the versions it erases this way, so every entry and retraction carrying one is hidden by it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct VersionId {
    pub iid: [u8; 16],
    pub system_from: i64,
    pub version: u64,
    pub ordinal: u64,
}

impl From<RowVersion> for VersionId {
    fn from(row: RowVersion) -> Self {
        Self { iid: row.iid.0, system_from: row.system_from.0, version: row.transaction_version().0, ordinal: row.ordinal() }
    }
}

impl VersionId {
    /// Revision of the identity in persisted source maps.
    pub const ENCODING_REVISION: u32 = 2;

    /// The fixed-width encoding a section stores: the iid, then the system time, version and ordinal in big-endian order.
    pub const ENCODED: usize = 40;

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_bytes());
    }

    pub fn to_bytes(self) -> [u8; Self::ENCODED] {
        let mut bytes = [0; Self::ENCODED];
        bytes[..16].copy_from_slice(&self.iid);
        bytes[16..24].copy_from_slice(&self.system_from.to_be_bytes());
        bytes[24..32].copy_from_slice(&self.version.to_be_bytes());
        bytes[32..].copy_from_slice(&self.ordinal.to_be_bytes());
        bytes
    }

    pub fn decode(bytes: &[u8; Self::ENCODED]) -> Self {
        let mut iid = [0; 16];
        let [mut system_from, mut version, mut ordinal] = [[0; 8]; 3];
        iid.copy_from_slice(&bytes[..16]);
        system_from.copy_from_slice(&bytes[16..24]);
        version.copy_from_slice(&bytes[24..32]);
        ordinal.copy_from_slice(&bytes[32..]);
        Self {
            iid, system_from: i64::from_be_bytes(system_from), version: u64::from_be_bytes(version), ordinal: u64::from_be_bytes(ordinal),
        }
    }
}
