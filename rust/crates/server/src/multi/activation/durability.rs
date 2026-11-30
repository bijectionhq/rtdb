use rtdb_stream_journal::JournalTrustAnchor;
use rtdb_types::{Anomaly, Result};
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

    pub fn vault_namespace(vault: Uuid) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.multi/application-key-vault/v1\0");
        hash.update(vault.as_bytes());
        hash.finalize().into()
    }

    pub(super) fn distinct_custody(self, other: Self) -> bool {
        self.journal_anchor_sha256 != other.journal_anchor_sha256
            && self.object_namespace != other.object_namespace && self.key_namespace != other.key_namespace
    }

    pub(super) fn append_identity(self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.journal_anchor_sha256);
        bytes.extend_from_slice(self.object_namespace.as_bytes());
        bytes.extend_from_slice(&self.key_namespace);
    }

    #[cfg(test)]
    pub(super) fn fixture(anchor: &JournalTrustAnchor) -> Self {
        Self::new(anchor, Uuid::from_u128(1), [1; 32]).unwrap()
    }
}

pub async fn read_storage_namespace(store: &dyn rtdb_storage::ObjectStore) -> Result<Option<Uuid>> {
    let marker = rtdb_storage::ObjectKey::new(rtdb_storage::CELL_STORAGE_NAMESPACE_MARKER)?;
    match store.get_fresh(&marker).await {
        Ok(bytes) => Ok(Some(namespace_id(&bytes)?)),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub async fn commission_storage_namespace(store: &dyn rtdb_storage::ObjectStore) -> Result<Uuid> {
    if let Some(namespace) = read_storage_namespace(store).await? { return Ok(namespace); }
    let marker = rtdb_storage::ObjectKey::new(rtdb_storage::CELL_STORAGE_NAMESPACE_MARKER)?;
    let namespace = Uuid::new_v4();
    match store.put(&marker, bytes::Bytes::copy_from_slice(namespace.as_bytes())).await {
        Ok(()) => Ok(namespace),
        Err(rtdb_storage::Error::ConflictingObject(_)) => namespace_id(&store.get_fresh(&marker).await?),
        Err(error) => Err(error.into()),
    }
}

fn namespace_id(bytes: &[u8]) -> Result<Uuid> {
    Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil())
        .ok_or_else(|| Anomaly::fault("rtdb.multi/storage-namespace", "The cell storage has an invalid namespace marker"))
}

fn anchor_digest(anchor: &JournalTrustAnchor) -> Result<[u8; 32]> {
    let mut encoded = Vec::new();
    anchor.write_to(&mut encoded).map_err(|_| conflict())?;
    Ok(Sha256::digest(encoded).into())
}
