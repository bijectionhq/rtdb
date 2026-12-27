//! The due-signing key generations of one pool. The host makes the signer of a generation from its key.

use std::sync::Arc;

use {logkeeper_primitives::Key32, bijection_object_store::Bucket, keyhome::{KeyRuntime, Kms, Result}};
use rtdb_domain::names::{CellName, DomainName, PoolName};

use crate::pool_keys::{PoolKeyPurpose, PoolKeys};

/// Where a pool's due signing keys lie, and how each is wrapped.
pub static DUE_SIGNING: PoolKeyPurpose = PoolKeyPurpose {
    name: "due-signing",
    format: b"RDS1",
    context: b"rtdb/keyhome/due-signing/v1\0",
};

/// The immutable signing-key generations of one pool, wrapped under the domain KMS key.
pub struct DueSigningKeys {
    keys: PoolKeys,
}

impl DueSigningKeys {
    pub fn new(
        domain: &DomainName, cell: &CellName, pool: &PoolName,
        primary: Arc<dyn Bucket>, replica: Arc<dyn Bucket>, kms: Arc<dyn Kms>, runtime: KeyRuntime,
    ) -> Self {
        Self { keys: PoolKeys::new(&DUE_SIGNING, domain, cell, pool, primary, replica, kms, runtime) }
    }

    /// Stages a key in the key home before its public key can be published.
    pub async fn stage(&self, version: u64) -> Result<Key32> {
        self.keys.stage(version).await
    }

    pub async fn open(&self, version: u64) -> Result<Key32> {
        self.keys.open(version).await
    }
}

#[cfg(test)]
mod tests {
    use {keyhome::{Change, Error}, bijection_object_store::Objects as _};

    use super::*;
    use crate::pool_keys::test_support::{TestCustody, runtime};

    fn keys(at: &TestCustody) -> DueSigningKeys {
        DueSigningKeys::new(&at.domain, &at.cell, &at.pool, at.primary.clone(), at.replica.clone(), at.kms.clone(), runtime())
    }

    #[tokio::test]
    async fn concurrent_due_signing_key_staging_keeps_one_wrapped_generation_in_both_buckets() {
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
        let relative = first.keys.path(1);
        let held = home.storage().read(&relative).await.unwrap().unwrap();
        let ciphertext = held.payload().strip_prefix(DUE_SIGNING.format).unwrap();
        assert!(at.kms.unwrap(&first.keys.context(&relative), ciphertext).await.is_ok());
        assert!(at.kms.unwrap(&first.keys.context(&first.keys.path(2)), ciphertext).await.is_err());
    }

    #[tokio::test]
    async fn due_signing_key_refuses_unframed_ciphertext() {
        let at = TestCustody::new();
        let keys = keys(&at);
        let path = keys.keys.path(1);
        let unframed = at.kms.wrap(&keys.keys.context(&path), &Key32::new([5; 32])).await.unwrap();
        at.home().await.storage().commit(&path, Change::Create(&unframed)).await.unwrap();
        assert!(matches!(keys.open(1).await, Err(Error::Corrupt(_))));
        assert!(matches!(keys.stage(1).await, Err(Error::Corrupt(_))));
    }

    #[tokio::test]
    async fn a_retired_due_signing_key_is_never_drawn_again() {
        let at = TestCustody::new();
        let keys = keys(&at);
        keys.stage(1).await.unwrap();
        at.home().await.storage().commit(&keys.keys.path(1), Change::Retire).await.unwrap();
        assert!(matches!(keys.stage(1).await, Err(Error::Punctured)));
        assert!(matches!(keys.open(1).await, Err(Error::Punctured)));
    }
}
