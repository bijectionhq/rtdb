//! A replaceable value over a store whose puts are create-only: each revision is its own object under `base`, and
//! creating the next revision is the compare-and-swap.

use bytes::Bytes;
use rtdb_storage::Error as StorageError;
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result};

pub(crate) struct Versioned {
    base: String,
}

/// One read of a versioned value; only it can be replaced.
pub(crate) struct Observed {
    pub(crate) revision: u64,
    pub(crate) bytes: Option<Bytes>,
}

impl Versioned {
    pub(crate) fn new(base: impl Into<String>) -> Self {
        Self { base: base.into() }
    }

    fn key(&self, revision: u64) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("{}/{revision:016x}", self.base))?)
    }

    async fn revisions(&self, store: &dyn ObjectStore) -> Result<Vec<u64>> {
        let mut revisions: Vec<u64> = store.list(Some(&ObjectKey::new(self.base.clone())?)).await?.iter()
            .filter_map(|object| object.key.as_str().rsplit('/').next().and_then(|name| u64::from_str_radix(name, 16).ok()))
            .collect();
        revisions.sort_unstable();
        Ok(revisions)
    }

    pub(crate) async fn read(&self, store: &dyn ObjectStore) -> Result<Observed> {
        // A newer revision can replace the newest listed one, and pruning can delete it, between the list and the
        // read; the next newest is then read instead, and its swap conflicts.
        for revision in self.revisions(store).await?.into_iter().rev() {
            match store.get_fresh(&self.key(revision)?).await {
                Ok(bytes) => return Ok(Observed { revision, bytes: Some(bytes) }),
                Err(StorageError::MissingObject(_)) => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(Observed { revision: 0, bytes: None })
    }

    /// Replaces `observed` with `bytes`; false if another writer replaced it first.
    pub(crate) async fn swap(&self, store: &dyn ObjectStore, observed: &Observed, bytes: Bytes) -> Result<bool> {
        let revision = observed.revision.checked_add(1)
            .ok_or_else(|| Anomaly::fault("rtdb/versioned-object", "A versioned object exhausted its revisions"))?;
        match store.put(&self.key(revision)?, bytes).await {
            Ok(()) => {}
            Err(StorageError::ConflictingObject(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        }
        for old in self.revisions(store).await?.into_iter().take_while(|old| *old < observed.revision) {
            delete_missing_ok(store, &self.key(old)?).await?;
        }
        Ok(true)
    }

    pub(crate) async fn remove(&self, store: &dyn ObjectStore) -> Result<()> {
        for revision in self.revisions(store).await? {
            delete_missing_ok(store, &self.key(revision)?).await?;
        }
        Ok(())
    }
}

pub(crate) async fn delete_missing_ok(store: &dyn ObjectStore, key: &ObjectKey) -> Result<()> {
    match store.delete(key).await {
        Ok(()) | Err(StorageError::MissingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
