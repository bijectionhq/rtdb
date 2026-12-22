//! Immutable key generations of one pool for one purpose, each wrapped under the storage domain's KMS key and kept in
//! both key buckets before it is used (Pass M: pool keys are durable in both replicas).

use std::sync::Arc;

use bytes::Bytes;
use keyhome::{Error, Key32, Kms, Result};
use logkeeper_contract::effects::Entropy;
use logkeeper_proto::{Bucket, Condition};
use rtdb_domain::names::{CellName, DomainName, PoolName};

/// What a pool key is for: its path segment under the domain's keys, its envelope format and its wrapping context.
pub(crate) struct PoolKeyPurpose {
    pub(crate) name: &'static str,
    pub(crate) format: &'static [u8],
    pub(crate) context: &'static [u8],
}

/// The key generations of one pool for one [`PoolKeyPurpose`].
pub(crate) struct PoolKeys {
    purpose: &'static PoolKeyPurpose,
    prefix: String,
    primary: Arc<dyn Bucket>,
    replica: Arc<dyn Bucket>,
    kms: Arc<dyn Kms>,
    entropy: Arc<dyn Entropy>,
}

impl PoolKeys {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        purpose: &'static PoolKeyPurpose, domain: &DomainName, cell: &CellName, pool: &PoolName,
        primary: Arc<dyn Bucket>, replica: Arc<dyn Bucket>, kms: Arc<dyn Kms>, entropy: Arc<dyn Entropy>,
    ) -> Self {
        Self { purpose, prefix: format!("keys/{domain}/{}/v1/{cell}/{pool}", purpose.name), primary, replica, kms, entropy }
    }

    pub(crate) fn path(&self, version: u64) -> String { format!("{}/{version}", self.prefix) }

    pub(crate) fn context(&self, path: &str) -> Vec<u8> { [self.purpose.context, path.as_bytes()].concat() }

    /// Stages generation `version` in both buckets, generating it if no node has: every caller gets the one key.
    pub(crate) async fn stage(&self, version: u64) -> Result<Key32> {
        let path = self.path(version);
        let (wrapped, generated) = match self.primary.get(&path).await? {
            Some((wrapped, _)) => (wrapped, None),
            None => {
                let key = Key32::draw(self.entropy.as_ref())?;
                let ciphertext = self.kms.wrap(&self.context(&path), &key).await?;
                let wrapped = Bytes::from([self.purpose.format, &ciphertext].concat());
                match self.primary.put_if(&path, wrapped.clone(), Condition::Absent).await.map_err(Error::from) {
                    Ok(_) => (wrapped, Some(key)),
                    Err(Error::Conflict) => (self.primary.get(&path).await?.ok_or_else(|| self.missing())?.0, None),
                    Err(error) => return Err(error),
                }
            }
        };
        let key = match generated {
            Some(key) => key,
            None => self.unwrap(&path, &wrapped).await?,
        };
        self.mirror(&path, wrapped).await?;
        Ok(key)
    }

    /// Opens staged generation `version`, from the replica bucket while the primary is unavailable.
    pub(crate) async fn open(&self, version: u64) -> Result<Key32> {
        let path = self.path(version);
        let held = match self.primary.get(&path).await.map_err(Error::from) {
            Err(Error::Unavailable(_)) => self.replica.get(&path).await?,
            reply => reply?,
        };
        let (wrapped, _) = held.ok_or_else(|| self.missing())?;
        self.unwrap(&path, &wrapped).await
    }

    async fn unwrap(&self, path: &str, wrapped: &[u8]) -> Result<Key32> {
        let ciphertext = wrapped.strip_prefix(self.purpose.format).filter(|bytes| !bytes.is_empty())
            .ok_or_else(|| Error::Corrupt(format!("The pool's {} key has an invalid envelope", self.purpose.name)))?;
        self.kms.unwrap(&self.context(path), ciphertext).await
    }

    async fn mirror(&self, path: &str, wrapped: Bytes) -> Result<()> {
        match self.replica.put_if(path, wrapped.clone(), Condition::Absent).await.map_err(Error::from) {
            Ok(_) => Ok(()),
            Err(Error::Conflict) => match self.replica.get(path).await? {
                Some((existing, _)) if existing == wrapped => Ok(()),
                _ => Err(Error::Corrupt(format!("The pool's {} key replicas disagree", self.purpose.name))),
            },
            Err(error) => Err(error),
        }
    }

    fn missing(&self) -> Error { Error::Unavailable(format!("The pool's {} key is missing", self.purpose.name)) }
}
