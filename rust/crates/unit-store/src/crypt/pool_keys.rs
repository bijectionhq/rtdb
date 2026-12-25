//! Immutable key generations of one pool for one purpose, each wrapped under the storage domain's KMS key and kept in
//! both key buckets before it is used (Pass M: pool keys are durable in both replicas).

use std::{convert::Infallible, sync::Arc};

use bytes::Bytes;
use keyhome::{Error, Key32, Kms, Result};
use logkeeper_contract::effects::Entropy;
use logkeeper_proto::{Bucket, Condition};
use rtdb_domain::names::{CellName, DomainName, PoolName};
use rtdb_effects::plan::{drive, lent};

use super::pool_key_run::{self, Ask, Refusal, Told};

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

    /// Stages generation `version` in both buckets, generating it if neither holds it: every caller gets the one key.
    pub(crate) async fn stage(&self, version: u64) -> Result<Key32> { self.key(version, true).await }

    /// Opens staged generation `version`, from the replica bucket where the primary does not answer or lost it.
    pub(crate) async fn open(&self, version: u64) -> Result<Key32> { self.key(version, false).await }

    async fn key(&self, version: u64, uses: bool) -> Result<Key32> {
        let path = &self.path(version);
        let port = |(ask, mut drawn): (Ask<Bytes>, Option<(Bytes, Key32)>)| async move {
            let told = self.act(path, ask, &mut drawn).await;
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), drawn))
        };
        let Ok((end, drawn)) = drive(lent(pool_key_run::begin(uses), None), port).await;
        let wrapped = end.map_err(|refusal| match refusal {
            Refusal::Missing | Refusal::Stray => self.missing(),
            Refusal::Disagree => Error::Corrupt(format!("The pool's {} key replicas disagree", self.purpose.name)),
            Refusal::Failed(error) => error,
        })?;
        match drawn {
            Some((own, key)) if own == wrapped => Ok(key),
            _ => self.unwrap(path, &wrapped).await,
        }
    }

    /// Carries out one act for the key at `path`. `drawn` keeps the key that this call made, with its wrapped bytes.
    async fn act(&self, path: &str, ask: Ask<Bytes>, drawn: &mut Option<(Bytes, Key32)>) -> Result<Told<Bytes, Error>> {
        Ok(match ask {
            Ask::Primary | Ask::PrimaryAgain => Self::read(self.primary.as_ref(), path).await,
            Ask::Replica => Self::read(self.replica.as_ref(), path).await,
            Ask::Draw => {
                let key = Key32::draw(self.entropy.as_ref())?;
                let ciphertext = self.kms.wrap(&self.context(path), &key).await?;
                let wrapped = Bytes::from([self.purpose.format, &ciphertext].concat());
                *drawn = Some((wrapped.clone(), key));
                Told::Held(wrapped)
            }
            Ask::Keep(wrapped) => match self.primary.put_if(path, wrapped.clone(), Condition::Absent).await.map_err(Error::from) {
                Ok(_) => Told::Held(wrapped),
                Err(Error::Conflict) => Told::Taken,
                Err(error) => Told::Failed(error),
            },
            Ask::Mirror(wrapped) => match self.replica.put_if(path, wrapped.clone(), Condition::Absent).await.map_err(Error::from) {
                Ok(_) => Told::Held(wrapped),
                Err(Error::Conflict) => match self.replica.get(path).await? {
                    Some((existing, _)) if existing == wrapped => Told::Held(wrapped),
                    _ => Told::Other,
                },
                Err(error) => Told::Failed(error),
            },
        })
    }

    async fn read(bucket: &dyn Bucket, path: &str) -> Told<Bytes, Error> {
        match bucket.get(path).await.map_err(Error::from) {
            Ok(Some((wrapped, _))) => Told::Held(wrapped),
            Ok(None) => Told::Nothing,
            Err(error @ Error::Unavailable(_)) => Told::Silent(error),
            Err(error) => Told::Failed(error),
        }
    }

    async fn unwrap(&self, path: &str, wrapped: &[u8]) -> Result<Key32> {
        let ciphertext = wrapped.strip_prefix(self.purpose.format).filter(|bytes| !bytes.is_empty())
            .ok_or_else(|| Error::Corrupt(format!("The pool's {} key has an invalid envelope", self.purpose.name)))?;
        self.kms.unwrap(&self.context(path), ciphertext).await
    }

    fn missing(&self) -> Error { Error::Unavailable(format!("The pool's {} key is missing", self.purpose.name)) }
}
