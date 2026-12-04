//! Owed custody key destroys: `collection/custody-due/<lineage>/<origin>/<group>`, one create-only record per key the
//! fork family `lineage` owes to destroy, keyed by the key and not by any database.
//!
//! The record is written before the revocation that owes it is acknowledged, and before any revocation record names the
//! group, so no move, drop, loss or disposal of a database can discard it.
//! Collection executes it: it destroys the key in the key home, then deletes the record.

use bytes::Bytes;
use rtdb_storage::Error as StorageError;
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result, Timestamp};
use uuid::Uuid;

use super::{tags::hex, versioned::{delete_missing_ok, framed, unframed}};

const DUE: &str = "collection/custody-due";
const FORMAT: u8 = 1;

/// One owed destroy: the key of `group`, created by `origin`, in the fork family `lineage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct OwedDestroy {
    pub(crate) lineage: Uuid,
    pub(crate) origin: Uuid,
    pub(crate) group: [u8; 16],
}

impl OwedDestroy {
    fn key(&self) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("{DUE}/{}/{}/{}", self.lineage.simple(), self.origin.simple(), hex(&self.group)))?)
    }

    fn parse(lineage: Uuid, key: &ObjectKey) -> Result<Self> {
        let malformed = || Anomaly::fault("rtdb/custody-due", format!("{key} is not an owed custody destroy"));
        let mut parts = key.as_str().strip_prefix(&format!("{DUE}/{}/", lineage.simple())).ok_or_else(malformed)?.split('/');
        let origin = parts.next().and_then(|origin| Uuid::try_parse(origin).ok()).ok_or_else(malformed)?;
        let group = parts.next().and_then(|group| u128::from_str_radix(group, 16).ok().filter(|_| group.len() == 32))
            .ok_or_else(malformed)?.to_be_bytes();
        if parts.next().is_some() { return Err(malformed()); }
        Ok(Self { lineage, origin, group })
    }
}

fn lineage_prefix(lineage: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{DUE}/{}", lineage.simple()))?)
}

/// Records that `owed` is owed by `deadline`, the legal bound of the revocation that owes it. A repeat keeps the first.
pub(crate) async fn owe(store: &dyn ObjectStore, owed: OwedDestroy, deadline: Timestamp) -> Result<()> {
    match store.put(&owed.key()?, framed(FORMAT, &deadline.0.to_be_bytes())).await {
        Ok(()) | Err(StorageError::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Every destroy the fork family `lineage` owes, with its deadline.
pub(crate) async fn owed(store: &dyn ObjectStore, lineage: Uuid) -> Result<Vec<(OwedDestroy, Timestamp)>> {
    let mut owed = Vec::new();
    for object in store.list(Some(&lineage_prefix(lineage)?)).await? {
        let destroy = OwedDestroy::parse(lineage, &object.key)?;
        let bytes = match store.get_fresh(&object.key).await {
            Ok(bytes) => bytes,
            // Executed between the list and the read.
            Err(StorageError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        owed.push((destroy, deadline(&bytes)?));
    }
    Ok(owed)
}

fn deadline(bytes: &Bytes) -> Result<Timestamp> {
    let body = unframed(bytes, FORMAT, "rtdb/custody-due-format", "An owed custody destroy")?;
    let micros: [u8; 8] = body.try_into().map_err(|_| Anomaly::fault("rtdb/custody-due", "An owed custody destroy's deadline is malformed"))?;
    Ok(Timestamp(i64::from_be_bytes(micros)))
}

/// Deletes the record of `owed` once its key is destroyed.
pub(crate) async fn discharged(store: &dyn ObjectStore, owed: OwedDestroy) -> Result<()> {
    delete_missing_ok(store, &owed.key()?).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_store::MemoryStore;

    use super::*;

    const LINEAGE: Uuid = Uuid::from_u128(1);
    const ORIGIN: Uuid = Uuid::from_u128(2);

    #[tokio::test]
    async fn an_owed_destroy_is_listed_by_its_family_until_it_is_discharged_and_a_repeat_keeps_the_first_deadline() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let owed = OwedDestroy { lineage: LINEAGE, origin: ORIGIN, group: [5; 16] };
        let other = OwedDestroy { lineage: Uuid::from_u128(9), ..owed };
        super::owe(store.as_ref(), owed, Timestamp(100)).await.unwrap();
        super::owe(store.as_ref(), owed, Timestamp(200)).await.unwrap();
        super::owe(store.as_ref(), other, Timestamp(300)).await.unwrap();

        assert_eq!(super::owed(store.as_ref(), LINEAGE).await.unwrap(), [(owed, Timestamp(100))]);
        discharged(store.as_ref(), owed).await.unwrap();
        discharged(store.as_ref(), owed).await.unwrap();
        assert!(super::owed(store.as_ref(), LINEAGE).await.unwrap().is_empty());
        assert_eq!(super::owed(store.as_ref(), other.lineage).await.unwrap(), [(other, Timestamp(300))], "another family's stays");
    }
}
