use crate::id::EntityId;
use sha2::{Digest, Sha256};

/// The domain-separated SHA-256 of an erased unit: what the marker row, the erase's global record and every shard's
/// ledger name a closed unit by, so no store keeps a plaintext unit once the erase is purged. One shape for every
/// carrier of an erased-unit list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnitDigest(pub [u8; 32]);

impl UnitDigest {
    /// The digest of `unit`.
    pub fn of(unit: &[u8]) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.erased-unit.v1\0");
        digest.update(unit);
        Self(digest.finalize().into())
    }

    /// The digest a marker row id names, `None` for an id that is no digest.
    pub fn of_marker_id(id: &EntityId) -> Option<Self> {
        match id {
            EntityId::Binary(bytes) => <[u8; 32]>::try_from(bytes.as_slice()).ok().map(Self),
            _ => None,
        }
    }
}
