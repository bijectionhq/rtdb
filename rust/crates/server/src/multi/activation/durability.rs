use rtdb_stream_journal::JournalTrustAnchor;
use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::conflict;

/// Pins the media that keep a hosted application recoverable across serving placements.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedDurability {
    journal_anchor_sha256: [u8; 32],
    object_namespace: Uuid,
    key_namespace: [u8; 32],
}

impl HostedDurability {
    pub fn new(anchor: &JournalTrustAnchor, object_namespace: Uuid, key_namespace: [u8; 32]) -> Result<Self> {
        let durability = Self {
            journal_anchor_sha256: anchor_digest(anchor)?,
            object_namespace,
            key_namespace,
        };
        if !durability.valid() { return Err(conflict()); }
        Ok(durability)
    }

    pub(super) fn valid(self) -> bool {
        self.journal_anchor_sha256 != [0; 32] && !self.object_namespace.is_nil() && self.key_namespace != [0; 32]
    }

    pub(super) fn require_anchor(self, anchor: &JournalTrustAnchor) -> Result<()> {
        if self.journal_anchor_sha256 != anchor_digest(anchor)? { return Err(conflict()); }
        Ok(())
    }

    pub(super) fn require_namespaces(self, objects: Uuid, keys: [u8; 32]) -> Result<()> {
        if self.object_namespace != objects || self.key_namespace != keys { return Err(conflict()); }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn fixture(anchor: &JournalTrustAnchor) -> Self {
        Self::new(anchor, Uuid::from_u128(1), [1; 32]).unwrap()
    }
}

fn anchor_digest(anchor: &JournalTrustAnchor) -> Result<[u8; 32]> {
    let mut encoded = Vec::new();
    anchor.write_to(&mut encoded).map_err(|_| conflict())?;
    Ok(Sha256::digest(encoded).into())
}
