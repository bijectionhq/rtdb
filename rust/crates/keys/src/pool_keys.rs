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
use pool_keys_step::{Lookup, Prepare, Resolution, Slot};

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
    pub fn directory(&self, cell: &str, pool: &str) -> String {
        pool_keys_step::pool_directory(self.name, cell, pool)
    }

    /// How each wrapping context of this purpose begins. A KMS grant that names it covers no other purpose.
    pub const fn context_start(&self) -> &'static [u8] { self.context }
}

/// Where a pool's grant signing keys lie, and how each is wrapped.
pub static POOL_SIGNER: PoolKeyPurpose = PoolKeyPurpose {
    name: "due-signing",
    format: b"RDS1",
    context: b"rtdb/keyhome/due-signing/v1\0",
};

/// The key generations of one pool for one [`PoolKeyPurpose`].
pub struct PoolKeys {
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
    pub fn new(
        purpose: &'static PoolKeyPurpose, domain: &DomainName, cell: &CellName, pool: &PoolName,
        primary: Arc<dyn Bucket>, replica: Arc<dyn Bucket>, kms: Arc<dyn Kms>, runtime: KeyRuntime,
    ) -> Self {
        Self {
            purpose, domain: domain.to_string(), directory: purpose.directory(cell.as_str(), pool.as_str()),
            primary, replica, kms, runtime, home: Mutex::new(None),
        }
    }

    /// The path of generation `version` in the key home.
    pub(crate) fn path(&self, version: u64) -> String {
        pool_keys_step::generation_path(&self.directory, &version.to_string())
    }

    /// The wrapping context names the whole object path, which the KMS grants of a node are bound to.
    pub(crate) fn context(&self, path: &str) -> Vec<u8> {
        pool_keys_step::wrapping_context(self.purpose.context, self.domain.as_bytes(), path.as_bytes())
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
    pub async fn stage(&self, version: u64) -> Result<Key32> {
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
    pub async fn open(&self, version: u64) -> Result<Key32> {
        let (home, path) = (self.home().await?, self.path(version));
        match pool_keys_step::lookup(home.storage().read(&path).await) {
            Lookup::Open(stored) => self.unwrap(&path, stored.payload()).await,
            Lookup::Missing => Err(self.missing()),
            Lookup::Failed(error) => Err(error),
        }
    }

    async fn unwrap(&self, path: &str, wrapped: &[u8]) -> Result<Key32> {
        let ciphertext = pool_keys_step::ciphertext(wrapped, self.purpose.format)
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

#[cfg(test)]
mod signer_tests {
    use {keyhome::{Change, Error}, bijection_object_store::Objects as _};

    use super::*;
    use crate::pool_keys::test_support::{TestCustody, runtime};

    fn keys(at: &TestCustody) -> PoolKeys {
        PoolKeys::new(&POOL_SIGNER, &at.domain, &at.cell, &at.pool, at.primary.clone(), at.replica.clone(), at.kms.clone(), runtime())
    }

    #[test]
    fn pool_paths_keep_the_granted_directory_and_the_full_decimal_generation() {
        let keys = keys(&TestCustody::new());
        assert_eq!(POOL_SIGNER.directory("*", "pool"), "due-signing/v1/*/pool");
        assert_eq!(keys.path(0), "due-signing/v1/cell/pool/0");
        assert_eq!(keys.path(u64::MAX), "due-signing/v1/cell/pool/18446744073709551615");
    }

    #[tokio::test]
    async fn concurrent_pool_signer_key_staging_keeps_one_wrapped_generation_in_both_buckets() {
        let at = TestCustody::new();
        let (first, second) = (keys(&at), keys(&at));
        let (a, b) = tokio::join!(first.stage(1), second.stage(1));
        let key = a.unwrap();
        assert_eq!(b.unwrap().as_bytes(), key.as_bytes());
        assert_eq!(keys(&at).open(1).await.unwrap().as_bytes(), key.as_bytes());
        assert_ne!(keys(&at).stage(2).await.unwrap().as_bytes(), key.as_bytes());
        let path = "keys/domain/due-signing/v1/cell/pool/1";
        let stored = at.primary.get(path).await.unwrap().unwrap().0;
        assert_eq!(at.replica.get(path).await.unwrap().unwrap().0, stored);
        let home = at.home().await;
        let relative = first.path(1);
        let held = home.storage().read(&relative).await.unwrap().unwrap();
        let ciphertext = held.payload().strip_prefix(POOL_SIGNER.format).unwrap();
        assert!(at.kms.unwrap(&first.context(&relative), ciphertext).await.is_ok());
        assert!(at.kms.unwrap(&first.context(&first.path(2)), ciphertext).await.is_err());
    }

    #[tokio::test]
    async fn pool_signer_key_refuses_unframed_ciphertext() {
        let at = TestCustody::new();
        let keys = keys(&at);
        let path = keys.path(1);
        let unframed = at.kms.wrap(&keys.context(&path), &Key32::new([5; 32])).await.unwrap();
        at.home().await.storage().commit(&path, Change::Create(&unframed)).await.unwrap();
        assert!(matches!(keys.open(1).await, Err(Error::Corrupt(_))));
        assert!(matches!(keys.stage(1).await, Err(Error::Corrupt(_))));
    }

    #[tokio::test]
    async fn a_retired_pool_signer_key_is_never_drawn_again() {
        let at = TestCustody::new();
        let keys = keys(&at);
        keys.stage(1).await.unwrap();
        at.home().await.storage().commit(&keys.path(1), Change::Retire).await.unwrap();
        assert!(matches!(keys.stage(1).await, Err(Error::Punctured)));
        assert!(matches!(keys.open(1).await, Err(Error::Punctured)));
    }
}
