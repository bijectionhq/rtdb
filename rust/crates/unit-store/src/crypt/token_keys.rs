use rtdb_store::ObservedRead;
use rtdb_store::ObjectRead;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use async_trait::async_trait;
use crate::crypt::{database_keys::DatabaseKeys, tokens::TokenKey};
use rtdb_keys::tokens::TokenKeyRing;
use bytes::Bytes;
use rtdb_store::{ObjectObservation, ObjectVersionHold};
use rtdb_blob::{error::Error, key::ObjectKey};
use crate::{ObjectStore, passthrough::Passthrough};
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::PhysicalObjectVersion}, rtdb_budget::kernel::{DatabaseId, KeyName}};

pub struct StoredTokenKeys {
    store: Arc<dyn ObjectStore>,
    database: String,
    domain: DatabaseId,
    hint: AtomicU64,
}

impl StoredTokenKeys {
    /// Token key `n` of `database` is wrapped under generation `n` of `domain`, so destroying a data generation retires
    /// its tokens.
    pub fn new(store: Arc<dyn ObjectStore>, database: String, domain: DatabaseId, initial_generation: u64) -> Self {
        Self { store, database, domain, hint: AtomicU64::new(initial_generation) }
    }

    fn write(&self, number: u64) -> Result<Passthrough> {
        Passthrough::wrapped_token_key(&format!("{}/keys/{number:016x}", self.database)).map_err(Into::into)
    }

    fn path(&self, number: u64) -> Result<ObjectKey> {
        Ok(self.write(number)?.key().clone())
    }

    /// Authenticates the token key envelope version returned by the key store.
    /// When `hold` is supplied, verifies the hold on that version.
    pub(crate) async fn read_object_version(
        &self, number: u64, keys: &DatabaseKeys, hold: Option<&dyn ObjectVersionHold>,
    ) -> Result<PhysicalObjectVersion> {
        let (bytes, version) = read_versioned_bytes(self.store.as_ref(), &self.path(number)?, TokenKey::MAX_ENCODED_BYTES, hold).await?;
        self.decode(number, &bytes)?.verify_wrapping(keys.service().as_ref()).await?;
        Ok(version)
    }

    fn decode(&self, number: u64, bytes: &[u8]) -> Result<TokenKey> {
        let key = TokenKey::decode(bytes)?;
        if key.generation() != (KeyName { domain: self.domain, generation: number }) {
            return Err(invalid_metadata());
        }
        Ok(key)
    }

    pub async fn install(&self, keys: &DatabaseKeys, number: u64) -> Result<TokenKey> {
        if let Some(key) = self.get(number).await? {
            return Ok(key);
        }
        if keys.domain() != self.domain {
            return Err(invalid_metadata());
        }
        let proposed = TokenKey::create(keys.service().as_ref(), keys.name(number)).await?;
        let written = self.write(number)?.write(self.store.as_ref(), proposed.encode().into()).await;
        if let Some(installed) = self.get(number).await? {
            return Ok(installed);
        }
        written?;
        Err(unavailable())
    }
}

#[async_trait]
impl TokenKeyRing<TokenKey> for StoredTokenKeys {
    async fn current(&self) -> Result<TokenKey> {
        let mut number = self.hint.load(Ordering::Relaxed);
        let mut key = self.get(number).await?.ok_or_else(unavailable)?;
        while let Some(next) = number.checked_add(1) {
            let Some(found) = self.get(next).await? else {
                break;
            };
            number = next;
            key = found;
        }
        self.hint.fetch_max(number, Ordering::Relaxed);
        Ok(key)
    }

    async fn get(&self, number: u64) -> Result<Option<TokenKey>> {
        match self.store.read_object(&self.path(number)?, ObjectRead::Fresh).await {
            Ok(bytes) => self.decode(number, &bytes).map(Some),
            Err(Error::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

async fn read_versioned_bytes(
    store: &dyn ObjectStore, key: &ObjectKey, limit: usize, hold: Option<&dyn ObjectVersionHold>,
) -> Result<(Bytes, PhysicalObjectVersion)> {
    let size = usize::try_from(store.head_fresh(key).await?.size).ok().filter(|size| *size <= limit)
        .ok_or_else(|| Anomaly::unsupported("rtdb.store/file-size", "The encrypted object exceeds the read budget"))?;
    let ObjectObservation { value, version } = store.observe_object(key, ObservedRead::Exact(size)).await?;
    let version = version.ok_or_else(|| Anomaly::unsupported(
        "rtdb.store/backup-object-version", "The provider did not identify an immutable version of the backup object",
    ))?;
    if let Some(hold) = hold {
        hold.require_held(key, &version).await?;
    }
    Ok((value, version))
}

fn unavailable() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/token-authority-unavailable",
        "The database token authority is unavailable",
    )
}

fn invalid_metadata() -> Anomaly {
    Anomaly::fault(
        "rtdb/token-authority-metadata",
        "Invalid database token authority metadata",
    )
}
