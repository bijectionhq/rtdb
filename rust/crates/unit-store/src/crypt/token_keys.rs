use crate::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use async_trait::async_trait;
use {rtdb_keys::database_keys::DatabaseKeys, crate::crypt::tokens::{TokenKey, WrappedTokenKeys}};
use rtdb_blob::{error::Error, key::ObjectKey};
use crate::passthrough::Passthrough;
use {rtdb_value::{error::{Anomaly, Result}}, rtdb_value::coord::SpaceId, rtdb_keys::names::KeyName};

pub struct StoredTokenKeys {
    store: Arc<UnitStore>,
    database: String,
    domain: SpaceId,
    hint: AtomicU64,
}

impl StoredTokenKeys {
    /// Token key `n` of `database` is wrapped under generation `n` of `domain`, so destroying a data generation retires
    /// its tokens.
    pub fn new(store: Arc<UnitStore>, database: String, domain: SpaceId, initial_generation: u64) -> Self {
        Self { store, database, domain, hint: AtomicU64::new(initial_generation) }
    }

    fn write(&self, number: u64) -> Result<Passthrough> {
        Passthrough::wrapped_token_key(&format!("{}/keys/{number:016x}", self.database)).map_err(Into::into)
    }

    fn path(&self, number: u64) -> Result<ObjectKey> {
        Ok(self.write(number)?.key().clone())
    }

    fn decode(&self, number: u64, bytes: &[u8]) -> Result<TokenKey> {
        let key = TokenKey::decode(bytes)?;
        if key.generation() != (KeyName { space: self.domain, generation: number }) {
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
impl WrappedTokenKeys for StoredTokenKeys {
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

fn unavailable() -> Anomaly {
    Anomaly::from_code(
        crate::errors::TOKEN_AUTHORITY_UNAVAILABLE,
        "The database token authority is unavailable",
    )
}

fn invalid_metadata() -> Anomaly {
    Anomaly::from_code(
        crate::errors::TOKEN_AUTHORITY_METADATA,
        "Invalid database token authority metadata",
    )
}
