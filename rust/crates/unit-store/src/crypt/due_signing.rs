use std::sync::Arc;

use keyhome::{KeyBucket, Kms, Result};
use rtdb_trust::capability::{PoolSigner, SignerCustody};
use rtdb_value::{error::{Anomaly, AnomalyCategory}, names::{CellName, DomainName, PoolName}};

use super::pool_keys::{PoolKeyPurpose, PoolKeys};

static DUE_SIGNING: PoolKeyPurpose = PoolKeyPurpose {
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
        primary: Arc<dyn KeyBucket>, replica: Arc<dyn KeyBucket>, kms: Arc<dyn Kms>,
    ) -> Self {
        Self { keys: PoolKeys::new(&DUE_SIGNING, domain, cell, pool, primary, replica, kms) }
    }

    /// Stages a key in both buckets before its public key can be published.
    pub async fn stage(&self, version: u64) -> Result<PoolSigner> {
        let key = self.keys.stage(version).await?;
        Ok(PoolSigner::new(version, key.as_bytes()))
    }

    pub async fn open(&self, version: u64) -> Result<PoolSigner> {
        let key = self.keys.open(version).await?;
        Ok(PoolSigner::new(version, key.as_bytes()))
    }
}

impl SignerCustody for DueSigningKeys {
    async fn stage(&self, version: u64) -> rtdb_value::error::Result<PoolSigner> {
        Self::stage(self, version).await.map_err(unavailable)
    }

    async fn open(&self, version: u64) -> rtdb_value::error::Result<PoolSigner> {
        Self::open(self, version).await.map_err(unavailable)
    }
}

fn unavailable(_: keyhome::Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
}

#[cfg(test)]
mod tests {
    use super::*;
    use keyhome::{Error, Key32, MemoryKeyBucket, MemoryKms, Precondition};

    #[tokio::test]
    async fn concurrent_due_signing_key_staging_keeps_one_wrapped_generation_in_both_buckets() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let replica = Arc::new(MemoryKeyBucket::new("replica"));
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32])));
        let domain = DomainName::try_from("domain".to_owned()).unwrap();
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let home = || DueSigningKeys::new(&domain, &cell, &pool, primary.clone(), replica.clone(), kms.clone());
        let first = home();
        let second = home();
        let (a, b) = tokio::join!(first.stage(1), second.stage(1));
        let slot = a.unwrap().slot();
        assert_eq!(b.unwrap().slot(), slot);
        assert_eq!(home().open(1).await.unwrap().slot(), slot);
        assert_ne!(home().stage(2).await.unwrap().slot().key(), slot.key());
        let path = first.keys.path(1);
        let stored = primary.get(&path).await.unwrap().unwrap().0;
        assert_eq!(replica.get(&path).await.unwrap().unwrap().0, stored);
        assert!(kms.unwrap(&first.keys.context(&first.keys.path(2)), &stored[DUE_SIGNING.format.len()..]).await.is_err());
    }

    #[tokio::test]
    async fn due_signing_key_refuses_unframed_ciphertext() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32])));
        let home = DueSigningKeys::new(
            &DomainName::try_from("domain".to_owned()).unwrap(),
            &CellName::try_from("cell".to_owned()).unwrap(),
            &PoolName::try_from("pool".to_owned()).unwrap(),
            primary.clone(),
            Arc::new(MemoryKeyBucket::new("replica")), kms.clone(),
        );
        let path = home.keys.path(1);
        let unframed = kms.wrap(&home.keys.context(&path), &Key32::new([5; 32])).await.unwrap();
        primary.put(&path, unframed.into(), Some(Precondition::Absent)).await.unwrap();
        assert!(matches!(home.open(1).await, Err(Error::Corrupt(_))));
    }
}
