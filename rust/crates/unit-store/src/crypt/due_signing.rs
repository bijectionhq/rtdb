use std::sync::Arc;

use bytes::Bytes;
use keyhome::{Error, Key32, KeyBucket, Kms, Precondition, Result};
use rtdb_trust::capability::{PoolSigner, SignerCustody};
use rtdb_value::{error::{Anomaly, AnomalyCategory}, names::{CellName, DomainName, PoolName}};

const FORMAT: &[u8] = b"RDS1";
const CONTEXT: &[u8] = b"rtdb/keyhome/due-signing/v1\0";

/// The immutable signing-key generations of one pool, wrapped under the domain KMS key.
pub struct DueSigningKeys {
    prefix: String,
    primary: Arc<dyn KeyBucket>,
    replica: Arc<dyn KeyBucket>,
    kms: Arc<dyn Kms>,
}

impl DueSigningKeys {
    pub fn new(
        domain: &DomainName, cell: &CellName, pool: &PoolName,
        primary: Arc<dyn KeyBucket>, replica: Arc<dyn KeyBucket>, kms: Arc<dyn Kms>,
    ) -> Self {
        Self { prefix: format!("keys/{domain}/due-signing/v1/{cell}/{pool}"), primary, replica, kms }
    }

    fn path(&self, version: u64) -> String { format!("{}/{version}", self.prefix) }

    /// Stages a key in both buckets before its public key can be published.
    pub async fn stage(&self, version: u64) -> Result<PoolSigner> {
        let path = self.path(version);
        let (wrapped, generated) = match self.primary.get(&path).await? {
            Some((wrapped, _)) => (wrapped, None),
            None => {
                let key = Key32::random()?;
                let ciphertext = self.kms.wrap(&context(&path), &key).await?;
                let wrapped = Bytes::from([FORMAT, &ciphertext].concat());
                match self.primary.put(&path, wrapped.clone(), Some(Precondition::Absent)).await {
                    Ok(_) => (wrapped, Some(key)),
                    Err(Error::Conflict) => (self.primary.get(&path).await?.ok_or_else(missing)?.0, None),
                    Err(error) => return Err(error),
                }
            }
        };
        let key = match generated {
            Some(key) => key,
            None => self.unwrap(&path, &wrapped).await?,
        };
        self.mirror(&path, wrapped).await?;
        Ok(PoolSigner::new(version, key.as_bytes()))
    }

    pub async fn open(&self, version: u64) -> Result<PoolSigner> {
        let path = self.path(version);
        let held = match self.primary.get(&path).await {
            Err(Error::Unavailable(_)) => self.replica.get(&path).await?,
            reply => reply?,
        };
        let (wrapped, _) = held.ok_or_else(missing)?;
        let key = self.unwrap(&path, &wrapped).await?;
        Ok(PoolSigner::new(version, key.as_bytes()))
    }

    async fn unwrap(&self, path: &str, wrapped: &[u8]) -> Result<Key32> {
        let ciphertext = wrapped.strip_prefix(FORMAT).filter(|bytes| !bytes.is_empty())
            .ok_or_else(|| Error::Corrupt("The due signing key has an invalid envelope".into()))?;
        self.kms.unwrap(&context(path), ciphertext).await
    }

    async fn mirror(&self, path: &str, wrapped: Bytes) -> Result<()> {
        match self.replica.put(path, wrapped.clone(), Some(Precondition::Absent)).await {
            Ok(_) => Ok(()),
            Err(Error::Conflict) => match self.replica.get(path).await? {
                Some((existing, _)) if existing == wrapped => Ok(()),
                _ => Err(Error::Corrupt("The due signing key replicas disagree".into())),
            },
            Err(error) => Err(error),
        }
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

fn unavailable(_: Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
}

fn context(path: &str) -> Vec<u8> { [CONTEXT, path.as_bytes()].concat() }

fn missing() -> Error { Error::Unavailable("The pool's due signing key is missing".into()) }

#[cfg(test)]
mod tests {
    use super::*;
    use keyhome::{MemoryKeyBucket, MemoryKms};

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
        let root = a.unwrap().root();
        assert_eq!(b.unwrap().root(), root);
        assert_eq!(home().open(1).await.unwrap().root(), root);
        assert_ne!(home().stage(2).await.unwrap().root().definition, root.definition);
        let path = first.path(1);
        let stored = primary.get(&path).await.unwrap().unwrap().0;
        assert_eq!(replica.get(&path).await.unwrap().unwrap().0, stored);
        assert!(kms.unwrap(&context(&first.path(2)), &stored[FORMAT.len()..]).await.is_err());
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
        let path = home.path(1);
        let unframed = kms.wrap(&context(&path), &Key32::new([5; 32])).await.unwrap();
        primary.put(&path, unframed.into(), Some(Precondition::Absent)).await.unwrap();
        assert!(matches!(home.open(1).await, Err(Error::Corrupt(_))));
    }
}
