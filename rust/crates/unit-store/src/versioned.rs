//! A replaceable value over a store whose puts are create-only: each revision is its own object under `base`, and
//! creating the next revision is the compare-and-swap.

use bytes::Bytes;
use rtdb_store::ObjectRead;
use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use crate::{ObjectStore, passthrough::{Passthrough, Register}};
use rtdb_value::error::{Anomaly, Result};

pub struct Versioned {
    register: Register,
    name: String,
}

/// One read of a versioned value; only it can be replaced.
pub struct Observed {
    revision: u64,
    pub bytes: Option<Bytes>,
}

impl Versioned {
    /// The value `name` of `register`, its revisions under `<register>/<name>/`.
    pub fn new(register: Register, name: impl Into<String>) -> Self {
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

    pub async fn read(&self, store: &dyn ObjectStore) -> Result<Observed> {
        loop {
            let Some(revision) = self.revisions(store).await?.last().copied() else {
                return Ok(Observed { revision: 0, bytes: None });
            };
            match store.read_object(&self.key(revision)?, ObjectRead::Fresh).await {
                Ok(bytes) => return Ok(Observed { revision, bytes: Some(bytes) }),
                // Pruning may overtake the read of the revision the listing found.
                Err(StorageError::MissingObject(_)) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Confirms the new revision is current before the caller acts on its contents.
    pub(crate) async fn swap_current(&self, store: &dyn ObjectStore, observed: &Observed, bytes: Bytes) -> Result<bool> {
        if !self.swap(store, observed, bytes).await? { return Ok(false); }
        // A suspended writer can fill a slot that has already been pruned.
        Ok(Some(self.latest(store).await?) == observed.revision.checked_add(1))
    }

    pub(crate) async fn is_current(&self, store: &dyn ObjectStore, observed: &Observed) -> Result<bool> {
        Ok(self.latest(store).await? == observed.revision)
    }

    async fn latest(&self, store: &dyn ObjectStore) -> Result<u64> {
        Ok(self.revisions(store).await?.last().copied().unwrap_or(0))
    }

    /// Replaces `observed` with `bytes`; false if another writer replaced it first with other bytes.
    /// A writer that replaced it with the same bytes wrote the same value, so it sees true, as a retry of its own write
    /// does: a caller that acts on true as a claim only one writer may hold puts its own identity in `bytes`.
    pub async fn swap(&self, store: &dyn ObjectStore, observed: &Observed, bytes: Bytes) -> Result<bool> {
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

    pub async fn remove(&self, store: &dyn ObjectStore) -> Result<()> {
        for revision in self.revisions(store).await? {
            delete_missing_ok(store, &self.key(revision)?).await?;
        }
        Ok(())
    }
}

pub async fn delete_missing_ok(store: &dyn ObjectStore, key: &ObjectKey) -> Result<()> {
    match store.delete(key).await {
        Ok(()) | Err(StorageError::MissingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// `body` behind the leading byte that names its record format (L8).
pub fn framed(format: u8, body: &[u8]) -> Bytes {
    let mut bytes = Vec::with_capacity(body.len() + 1);
    bytes.push(format);
    bytes.extend_from_slice(body);
    Bytes::from(bytes)
}

/// The body of a record `what` framed at `format`, refusing a record of any other format before reading its body.
pub fn unframed<'a>(bytes: &'a [u8], format: u8, code: &'static str, what: &str) -> Result<&'a [u8]> {
    match bytes.split_first() {
        Some((found, body)) if *found == format => Ok(body),
        Some((found, _)) => Err(Anomaly::unsupported(code, format!("{what} format {found} is not known to this node"))),
        None => Err(Anomaly::fault(code, format!("{what} is empty"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_store::MemoryStore;
    use uuid::Uuid;

    fn register() -> Versioned { Versioned::new(Register::Lineage, "0000000000000000000000000000000a") }

    #[tokio::test]
    async fn a_swap_whose_revision_already_holds_its_bytes_succeeds() {
        let store = MemoryStore::default();
        let register = register();
        let observed = register.read(&store).await.unwrap();
        assert!(register.swap(&store, &observed, Bytes::from_static(b"one")).await.unwrap());
        assert!(register.swap(&store, &observed, Bytes::from_static(b"one")).await.unwrap(), "a retry of the winning write");
        assert_eq!(register.read(&store).await.unwrap().bytes.as_deref(), Some(&b"one"[..]));
    }

    #[tokio::test]
    async fn of_writers_racing_different_bytes_from_one_read_exactly_one_wins() {
        let store = MemoryStore::default();
        let register = register();
        let observed = register.read(&store).await.unwrap();
        let mut won = Vec::new();
        for bytes in [&b"one"[..], b"two", b"three"] {
            won.push(register.swap(&store, &observed, Bytes::copy_from_slice(bytes)).await.unwrap());
        }
        assert_eq!(won, [true, false, false]);
        assert_eq!(register.read(&store).await.unwrap().bytes.as_deref(), Some(&b"one"[..]));
    }

    #[tokio::test]
    async fn two_claimants_naming_themselves_never_both_win_and_the_winner_sees_its_own_retry() {
        let store = MemoryStore::default();
        let register = register();
        let claim = |claimant: Uuid| framed(1, claimant.as_bytes());
        let (first, second) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let observed = register.read(&store).await.unwrap();
        assert!(register.swap(&store, &observed, claim(first)).await.unwrap());
        assert!(!register.swap(&store, &observed, claim(second)).await.unwrap(), "the second claimant loses");
        assert!(register.swap(&store, &observed, claim(first)).await.unwrap(), "the winner's retry");
        assert!(!register.swap(&store, &observed, claim(second)).await.unwrap(), "the loser's retry");
        assert_eq!(register.read(&store).await.unwrap().bytes, Some(claim(first)));
    }

    #[tokio::test]
    async fn a_write_to_a_pruned_slot_cannot_supply_a_current_revision() {
        let store = MemoryStore::default();
        let register = register();
        let stale = register.read(&store).await.unwrap();
        for value in [b'a', b'b', b'c'] {
            let observed = register.read(&store).await.unwrap();
            assert!(register.swap(&store, &observed, Bytes::from(vec![value])).await.unwrap());
        }
        assert!(!register.swap_current(&store, &stale, Bytes::from_static(b"stale")).await.unwrap());
        assert_eq!(register.read(&store).await.unwrap().bytes, Some(Bytes::from_static(b"c")));
    }

    #[test]
    fn a_framed_record_reads_back_only_at_its_own_format() {
        let bytes = framed(1, b"body");
        assert_eq!(unframed(&bytes, 1, "rtdb/test-format", "A test record").unwrap(), b"body");
        let refused = unframed(&bytes, 2, "rtdb/test-format", "A test record").unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (rtdb_value::error::AnomalyCategory::Unsupported, "rtdb/test-format"));
        assert!(unframed(&[], 1, "rtdb/test-format", "A test record").is_err());
    }
}
