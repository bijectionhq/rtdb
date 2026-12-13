use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_blob::{ObjectKey, error::{Error, Result}};
use rtdb_log::recovery_history::RecoveryHistory;
use rtdb_store::sha256;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::UnitStore;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Part {
    pub(super) key: String,
    pub(super) digest: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Closure {
    issuer: Uuid,
    position: u64,
    parts: Vec<Part>,
}

fn prefix(issuer: Uuid) -> Result<ObjectKey> {
    ObjectKey::new(format!("closures/v1/{}", issuer.simple()))
}

fn marker(issuer: Uuid, position: u64) -> Result<ObjectKey> {
    prefix(issuer)?.join(&ObjectKey::new(format!("{position:016x}"))?)
}

impl UnitStore {
    pub(super) async fn publish_recovery_closure(
        &self, history: &RecoveryHistory, issuer: Uuid, position: u64, parts: Vec<Part>,
    ) -> Result<()> {
        let bytes = serde_json::to_vec(&Closure { issuer, position, parts })
            .map_err(|error| Error::Task(format!("Recovery closure does not encode: {error}")))?;
        // The recoverable prefix can enumerate only manifests whose key-home marker settled.
        self.keys.settle_recovery_closure(issuer.into_bytes(), position, sha256(&bytes)).await?;
        history.ship(&marker(issuer, position)?, Bytes::from(bytes)).await
    }

    /// Closure positions acknowledged by the recovery region, in ledger order.
    pub async fn recovery_closures_after(&self, issuer: Uuid, after: Option<u64>) -> Result<Vec<u64>> {
        let Some(history) = &self.recovery_history else { return Ok(Vec::new()) };
        let prefix = prefix(issuer)?;
        let stem = format!("{prefix}/");
        let mut positions = BTreeSet::new();
        for path in history.list(&prefix).await? {
            let at = path.strip_prefix(&stem)
                .and_then(|tail| u64::from_str_radix(tail, 16).ok().filter(|at| format!("{at:016x}") == tail))
                .filter(|&at| at > 0)
                .ok_or_else(|| Error::InvalidKey(path.clone()))?;
            if Some(at) > after {
                positions.insert(at);
            }
        }
        Ok(positions.into_iter().collect())
    }

    /// Restores the exact sealed objects of a settled erase before its mark can be applied.
    /// The caller addresses one issuer, its entry and the directory of its pages.
    pub async fn restore_recovery_closure(
        &self, issuer: Uuid, position: u64, entry: &ObjectKey, pages: &ObjectKey,
    ) -> Result<()> {
        let history = self.recovery_history.as_ref()
            .ok_or_else(|| Error::Unsupported("The unit store has no recovery history source".into()))?;
        let key = marker(issuer, position)?;
        let archived = history.read(&key).await?.ok_or_else(|| Error::MissingObject(key.to_string()))?;
        let closure: Closure = serde_json::from_slice(&archived)
            .map_err(|error| Error::CorruptUnit { key: key.to_string(), reason: error.to_string() })?;
        let invalid = || Error::CorruptUnit { key: key.to_string(), reason: "The closure names objects outside its ledger position".into() };
        let page_stem = format!("{pages}/");
        if closure.issuer != issuer || closure.position != position
            || !closure.parts.windows(2).all(|part| part[0].key < part[1].key)
            || closure.parts.iter().filter(|part| part.key == entry.as_str()).count() != 1
            || closure.parts.iter().any(|part| part.key != entry.as_str() && !part.key.starts_with(&page_stem))
        {
            return Err(invalid());
        }
        // Verify the exact manifest against its immutable key-home marker before restoring bytes.
        self.keys.require_recovery_closure(issuer.into_bytes(), position, sha256(&archived)).await?;
        for part in closure.parts.iter().filter(|part| part.key != entry.as_str())
            .chain(closure.parts.iter().filter(|part| part.key == entry.as_str()))
        {
            let object = ObjectKey::new(part.key.as_str())?;
            let bytes = history.read(&object).await?.ok_or_else(|| Error::MissingObject(object.to_string()))?;
            if sha256(&bytes) != part.digest {
                return Err(Error::CorruptUnit { key: object.to_string(), reason: "Recovery closure object digest does not match".into() });
            }
            self.open_sealed(&object, &bytes).await?;
            self.inner.units.publish(&object, bytes).await?;
        }
        Ok(())
    }
}
