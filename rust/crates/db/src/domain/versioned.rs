//! A replaceable value over a store whose puts are create-only: each revision is its own object under `base`, and
//! creating the next revision is the compare-and-swap.

use bytes::Bytes;
use rtdb_storage::{Error as StorageError, sealing::{Passthrough, Register}};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result};

pub(crate) struct Versioned {
    register: Register,
    name: String,
}

/// One read of a versioned value; only it can be replaced.
pub(crate) struct Observed {
    pub(crate) revision: u64,
    pub(crate) bytes: Option<Bytes>,
}

impl Versioned {
    /// The value `name` of `register`, its revisions under `<register>/<name>/`.
    pub(crate) fn new(register: Register, name: impl Into<String>) -> Self {
        Self { register, name: name.into() }
    }

    fn revision(&self, revision: u64) -> Result<Passthrough> {
        Ok(Passthrough::register_revision(self.register, &format!("{}/{revision:016x}", self.name))?)
    }

    fn key(&self, revision: u64) -> Result<ObjectKey> {
        Ok(self.revision(revision)?.key().clone())
    }

    async fn revisions(&self, store: &dyn ObjectStore) -> Result<Vec<u64>> {
        let mut revisions: Vec<u64> = store.list(Some(&ObjectKey::new(format!("{}/{}", self.register.root(), self.name))?)).await?.iter()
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
        match self.revision(revision)?.write(store, bytes).await {
            Ok(_) => {}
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

/// `body` behind the leading byte that names its record format (L8).
pub(crate) fn framed(format: u8, body: &[u8]) -> Bytes {
    let mut bytes = Vec::with_capacity(body.len() + 1);
    bytes.push(format);
    bytes.extend_from_slice(body);
    Bytes::from(bytes)
}

/// The body of a record `what` framed at `format`, refusing a record of any other format before reading its body.
pub(crate) fn unframed<'a>(bytes: &'a [u8], format: u8, code: &'static str, what: &str) -> Result<&'a [u8]> {
    match bytes.split_first() {
        Some((found, body)) if *found == format => Ok(body),
        Some((found, _)) => Err(Anomaly::unsupported(code, format!("{what} format {found} is not known to this node"))),
        None => Err(Anomaly::fault(code, format!("{what} is empty"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_framed_record_reads_back_only_at_its_own_format() {
        let bytes = framed(1, b"body");
        assert_eq!(unframed(&bytes, 1, "rtdb/test-format", "A test record").unwrap(), b"body");
        let refused = unframed(&bytes, 2, "rtdb/test-format", "A test record").unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (rtdb_types::AnomalyCategory::Unsupported, "rtdb/test-format"));
        assert!(unframed(&[], 1, "rtdb/test-format", "A test record").is_err());
    }
}
