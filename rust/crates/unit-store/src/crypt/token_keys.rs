use crate::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock, atomic::{AtomicU64, Ordering}};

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
    /// Immutable create-only wrapped token keys cached by generation number (never caches absence).
    cached: RwLock<BTreeMap<u64, TokenKey>>,
}

impl StoredTokenKeys {
    /// Token key `n` of `database` is wrapped under generation `n` of `domain`, so destroying a data generation retires
    /// its tokens.
    pub fn new(store: Arc<UnitStore>, database: String, domain: SpaceId, initial_generation: u64) -> Self {
        Self {
            store,
            database,
            domain,
            hint: AtomicU64::new(initial_generation),
            cached: RwLock::new(BTreeMap::new()),
        }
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
        keys.create(number).await?;
        let proposed = TokenKey::wrapped(keys.service().as_ref(), keys.name(number)).await?;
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
        if let Some(key) = self.cached.read().unwrap_or_else(std::sync::PoisonError::into_inner).get(&number).cloned() {
            return Ok(Some(key));
        }
        match self.store.read_object(&self.path(number)?, ObjectRead::Fresh).await {
            Ok(bytes) => {
                let key = self.decode(number, &bytes)?;
                self.cached.write().unwrap_or_else(std::sync::PoisonError::into_inner).insert(number, key.clone());
                Ok(Some(key))
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stored_token_keys_caches_present_generations_and_observes_new_installs() {
        let store = crate::memory::writer();
        let domain = SpaceId([9; 32]);
        let kms = Arc::new(
            rtdb_keys::BucketKeyService::memory(rtdb_keys::StorageDomain::new("token-keys-cache").unwrap(), &rtdb_effects::system::effects())
                .await
                .unwrap(),
        );
        let db_keys = DatabaseKeys::new(kms, uuid::Uuid::from_u128(1), domain);
        let keys = StoredTokenKeys::new(Arc::clone(&store), "db-cache".into(), domain, 1);

        let gen1 = keys.install(&db_keys, 1).await.unwrap();
        assert_eq!(keys.current().await.unwrap().generation(), gen1.generation());
        assert_eq!(keys.get(1).await.unwrap().unwrap().generation(), gen1.generation());
        assert!(keys.get(2).await.unwrap().is_none());

        let gen2 = keys.install(&db_keys, 2).await.unwrap();
        assert_eq!(keys.current().await.unwrap().generation(), gen2.generation());
        assert_eq!(keys.get(1).await.unwrap().unwrap().generation(), gen1.generation());
        assert_eq!(keys.get(2).await.unwrap().unwrap().generation(), gen2.generation());
    }
}
