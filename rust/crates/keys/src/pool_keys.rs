//! Immutable key generations of one pool for one purpose, each wrapped under the storage domain's KMS key and kept in the
//! domain's key home before it is used.
//!
//! The key home alone writes below `keys/<domain>/`. The primary bucket decides which key a generation has. The replica only
//! follows it, and is owed a new key while its region does not answer. A primary that lost a key that the replica has is told
//! apart from one that never had it. The replica answers a read only while the primary cannot be reached.

#[path = "pool_keys_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_keys_step;

use std::sync::Arc;

use futures::lock::Mutex;
use {keyhome::{Change, Error, Held, KeyRuntime, Kms, Result}, logkeeper_primitives::Key32, bijection_object_store::Bucket};
use rtdb_domain::names::{CellName, DomainName, PoolName};
use crate::keyrings::PublicationKeyHome;
use pool_keys_step::{Prepare, Resolution, Slot};

fn slot(held: Held<'_>) -> Slot<keyhome::StoredKey<'_>> {
    match held {
        Held::Live(stored) => Slot::Live(stored),
        Held::Retired => Slot::Retired,
        Held::Absent => Slot::Absent,
    }
}

/// What a pool key is for: its path segment under the domain's keys, its envelope format and its wrapping context.
pub struct PoolKeyPurpose {
    pub(crate) name: &'static str,
    pub(crate) format: &'static [u8],
    pub(crate) context: &'static [u8],
}

impl PoolKeyPurpose {
    /// The directory of a pool's generations, relative to the domain's keys. An access policy gives its own patterns for the
    /// cell and the pool.
    pub fn directory(&self, cell: &str, pool: &str) -> String { format!("{}/v1/{cell}/{pool}", self.name) }

    /// How each wrapping context of this purpose begins. A KMS grant that names it covers no other purpose.
    pub const fn context_start(&self) -> &'static [u8] { self.context }
}

/// The key generations of one pool for one [`PoolKeyPurpose`].
pub(crate) struct PoolKeys {
    purpose: &'static PoolKeyPurpose,
    domain: String,
    /// The directory of the generations, relative to the domain's keys.
    directory: String,
    primary: Arc<dyn Bucket>,
    replica: Arc<dyn Bucket>,
    kms: Arc<dyn Kms>,
    runtime: KeyRuntime,
    /// Opened at the first use, because opening asks the buckets whether they keep versions.
    home: Mutex<Option<Arc<PublicationKeyHome>>>,
}

impl PoolKeys {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        purpose: &'static PoolKeyPurpose, domain: &DomainName, cell: &CellName, pool: &PoolName,
        primary: Arc<dyn Bucket>, replica: Arc<dyn Bucket>, kms: Arc<dyn Kms>, runtime: KeyRuntime,
    ) -> Self {
        Self {
            purpose, domain: domain.to_string(), directory: purpose.directory(cell.as_str(), pool.as_str()),
            primary, replica, kms, runtime, home: Mutex::new(None),
        }
    }

    /// The path of generation `version` in the key home.
    pub(crate) fn path(&self, version: u64) -> String { format!("{}/{version}", self.directory) }

    /// The wrapping context names the whole object path, which the KMS grants of a node are bound to.
    pub(crate) fn context(&self, path: &str) -> Vec<u8> {
        let path = format!("keys/{}/{path}", self.domain);
        [self.purpose.context, path.as_bytes()].concat()
    }

    async fn home(&self) -> Result<Arc<PublicationKeyHome>> {
        let mut opened = self.home.lock().await;
        if let Some(home) = opened.as_ref() { return Ok(Arc::clone(home)); }
        let home = PublicationKeyHome::open(
            &self.domain, Arc::clone(&self.primary), Arc::clone(&self.replica), self.runtime.clone(),
        ).await?;
        Ok(Arc::clone(opened.insert(Arc::new(home))))
    }

    /// Stages generation `version`, generating it if the primary never held it: every caller gets the one key. The replica has it,
    /// or is owed it.
    pub(crate) async fn stage(&self, version: u64) -> Result<Key32> {
        let (home, path) = (self.home().await?, self.path(version));
        match pool_keys_step::prepare(slot(home.standing(&path).await?)) {
            Prepare::Open(stored) => return self.unwrap(&path, stored.payload()).await,
            Prepare::Punctured => return Err(Error::Punctured),
            Prepare::Draw => {}
        }
        let key = self.runtime.entropy.as_ref().draw_key().map_err(|_| keyhome::Error::Unavailable("key entropy unavailable".into()))?;
        let ciphertext = self.kms.wrap(&self.context(&path), &key).await?;
        let wrapped = pool_keys_step::envelope(self.purpose.format, &ciphertext);
        let settled = home.storage().commit(&path, Change::Create(&wrapped)).await?;
        match pool_keys_step::resolve(settled.won, key, slot(settled.held)) {
            Resolution::Drawn(key) => Ok(key),
            Resolution::Open(stored) => self.unwrap(&path, stored.payload()).await,
            Resolution::Punctured => Err(Error::Punctured),
            Resolution::Missing => Err(self.missing()),
        }
    }

    /// Opens staged generation `version`. It writes nothing.
    pub(crate) async fn open(&self, version: u64) -> Result<Key32> {
        let (home, path) = (self.home().await?, self.path(version));
        let stored = home.storage().read(&path).await?.ok_or_else(|| self.missing())?;
        self.unwrap(&path, stored.payload()).await
    }

    async fn unwrap(&self, path: &str, wrapped: &[u8]) -> Result<Key32> {
        let ciphertext = pool_keys_step::key_start(wrapped, self.purpose.format).and_then(|start| wrapped.get(start..))
            .ok_or_else(|| Error::Corrupt(format!("The pool's {} key has an invalid envelope", self.purpose.name)))?;
        self.kms.unwrap(&self.context(path), ciphertext).await
    }

    fn missing(&self) -> Error { Error::Unavailable(format!("The pool's {} key is missing", self.purpose.name)) }
}

#[cfg(test)]
pub(crate) mod test_support {
    use keyhome::{MemoryKeyBucket, MemoryKms};

    use super::*;

    /// The two buckets and the KMS of one domain, and the pool in it whose keys a test asks for.
    pub(crate) struct TestCustody {
        pub(crate) primary: Arc<MemoryKeyBucket>,
        pub(crate) replica: Arc<MemoryKeyBucket>,
        pub(crate) kms: Arc<MemoryKms>,
        pub(crate) domain: DomainName,
        pub(crate) cell: CellName,
        pub(crate) pool: PoolName,
    }

    impl TestCustody {
        pub(crate) fn new() -> Self {
            Self {
                primary: Arc::new(MemoryKeyBucket::new("primary")), replica: Arc::new(MemoryKeyBucket::new("replica")),
                kms: Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy())),
                domain: DomainName::try_from("domain".to_owned()).unwrap(),
                cell: CellName::try_from("cell".to_owned()).unwrap(),
                pool: PoolName::try_from("pool".to_owned()).unwrap(),
            }
        }

        pub(crate) async fn home(&self) -> PublicationKeyHome {
            PublicationKeyHome::open("domain", self.primary.clone(), self.replica.clone(), runtime()).await.unwrap()
        }
    }

    #[tokio::test]
    async fn concurrent_openers_share_one_key_home() {
        let at = TestCustody::new();
        let keys = PoolKeys::new(
            &crate::session_state::SESSION_STATE, &at.domain, &at.cell, &at.pool,
            at.primary, at.replica, at.kms, runtime(),
        );
        let (left, right) = tokio::join!(keys.home(), keys.home());
        let first = left.unwrap();
        assert!(Arc::ptr_eq(&first, &right.unwrap()));
        assert!(Arc::ptr_eq(&first, &keys.home().await.unwrap()));
    }

    pub(crate) fn runtime() -> KeyRuntime { crate::keyrings::key_runtime(&rtdb_effects::system::effects()) }
}
