//! Immutable key generations of one pool for one purpose, each wrapped under the storage domain's KMS key and kept in
//! both key buckets before it is used (Pass M: pool keys are durable in both replicas).

#[path = "pool_keys_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_keys_step;

use std::{convert::Infallible, sync::Arc};

use bytes::Bytes;
use keyhome::{Error, Key32, Kms, Result};
use bijection_effects::Entropy;
use logkeeper_proto::{Bucket, Condition};
use rtdb_domain::names::{CellName, DomainName, PoolName};
use rtdb_effects::plan::{drive, lent};

use super::pool_key_run::{self, Ask, Refusal, Told};
use pool_keys_step::{Purpose, ReadAnswer, WriteAnswer};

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
    pub(crate) async fn stage(&self, version: u64) -> Result<Key32> { self.key(version, Purpose::Seal).await }

    /// Opens staged generation `version`, from the replica bucket where the primary does not answer or lost it.
    pub(crate) async fn open(&self, version: u64) -> Result<Key32> { self.key(version, Purpose::Open).await }

    async fn key(&self, version: u64, purpose: Purpose) -> Result<Key32> {
        let path = &self.path(version);
        let port = |(ask, mut drawn): (Ask<Bytes>, Option<(Bytes, Key32)>)| async move {
            let told = self.act(path, ask, &mut drawn).await;
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), drawn))
        };
        let Ok((end, drawn)) = drive(lent(pool_key_run::begin(pool_keys_step::stages(purpose)), None), port).await;
        let wrapped = end.map_err(|refusal| self.refused(refusal))?;
        match pool_keys_step::own_key(drawn.map(|(own, key)| (pool_keys_step::same_key(&own, &wrapped), key))) {
            Some(key) => Ok(key),
            None => self.unwrap(path, &wrapped).await,
        }
    }

    fn refused(&self, refusal: Refusal<Error>) -> Error {
        match refusal {
            Refusal::Missing | Refusal::Stray => self.missing(),
            Refusal::Disagree => Error::Corrupt(format!("The pool's {} key replicas disagree", self.purpose.name)),
            Refusal::Failed(error) => error,
        }
    }

    /// Carries out one act for the key at `path`. `drawn` keeps the key that this call made, with its wrapped bytes.
    async fn act(&self, path: &str, ask: Ask<Bytes>, drawn: &mut Option<(Bytes, Key32)>) -> Result<Told<Bytes, Error>> {
        Ok(match ask {
            Ask::Primary | Ask::PrimaryAgain => Self::read(self.primary.as_ref(), path).await,
            Ask::Replica => Self::read(self.replica.as_ref(), path).await,
            Ask::Draw => {
                let (wrapped, key) = self.draw(path).await?;
                *drawn = Some((wrapped.clone(), key));
                Told::Held(wrapped)
            }
            Ask::Keep(wrapped) => match Self::write(self.primary.as_ref(), path, &wrapped).await {
                WriteAnswer::Stored => Told::Held(wrapped),
                WriteAnswer::Taken => Told::Taken,
                WriteAnswer::Failed(error) => Told::Failed(error),
            },
            Ask::Mirror(wrapped) => self.mirror(path, wrapped).await?,
        })
    }

    /// A new key and its envelope, which no bucket holds yet.
    async fn draw(&self, path: &str) -> Result<(Bytes, Key32)> {
        let key = Key32::draw(self.entropy.as_ref())?;
        let ciphertext = self.kms.wrap(&self.context(path), &key).await?;
        Ok((Bytes::from(pool_keys_step::envelope(self.purpose.format, &ciphertext)), key))
    }

    async fn mirror(&self, path: &str, wrapped: Bytes) -> Result<Told<Bytes, Error>> {
        Ok(match Self::write(self.replica.as_ref(), path, &wrapped).await {
            WriteAnswer::Stored => Told::Held(wrapped),
            WriteAnswer::Taken => match self.replica.get(path).await? {
                Some((existing, _)) if existing == wrapped => Told::Held(wrapped),
                _ => Told::Other,
            },
            WriteAnswer::Failed(error) => Told::Failed(error),
        })
    }

    /// Stores the key at `path` where the bucket holds none.
    async fn write(bucket: &dyn Bucket, path: &str, wrapped: &Bytes) -> WriteAnswer<Error> {
        let write = bucket.put_if(path, wrapped.clone(), Condition::Absent).await.map_err(Error::from);
        let conflict = matches!(write, Err(Error::Conflict));
        pool_keys_step::write_answer(write, conflict)
    }

    async fn read(bucket: &dyn Bucket, path: &str) -> Told<Bytes, Error> {
        let read = bucket.get(path).await.map(|held| held.map(|(wrapped, _)| wrapped)).map_err(Error::from);
        let unavailable = matches!(read, Err(Error::Unavailable(_)));
        match pool_keys_step::read_answer(read, unavailable) {
            ReadAnswer::Held(wrapped) => Told::Held(wrapped),
            ReadAnswer::Nothing => Told::Nothing,
            ReadAnswer::Silent(error) => Told::Silent(error),
            ReadAnswer::Failed(error) => Told::Failed(error),
        }
    }

    async fn unwrap(&self, path: &str, wrapped: &[u8]) -> Result<Key32> {
        let ciphertext = pool_keys_step::key_start(wrapped, self.purpose.format).and_then(|start| wrapped.get(start..))
            .ok_or_else(|| Error::Corrupt(format!("The pool's {} key has an invalid envelope", self.purpose.name)))?;
        self.kms.unwrap(&self.context(path), ciphertext).await
    }

    fn missing(&self) -> Error { Error::Unavailable(format!("The pool's {} key is missing", self.purpose.name)) }
}
