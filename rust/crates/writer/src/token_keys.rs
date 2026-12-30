//! The token keys of a database as wrapped objects of its unit store, behind the [`WrappedTokenKeys`] port of the token issuer.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock, atomic::{AtomicU64, Ordering}};

use async_trait::async_trait;
use {rtdb_keys::database_keys::DatabaseKeys, rtdb_token_issuer::{TokenKey, WrappedTokenKeys}};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::passthrough::Passthrough;
use {rtdb_value::{error::{Anomaly, Result}}, rtdb_storage_encoding::coord::SpaceId, rtdb_keys::names::KeyName};

#[path = "token_keys_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod token_keys_step;
use token_keys_step::{self as step, Start};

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
        if key.generation() != KeyName::token(self.domain, number) {
            return Err(invalid_metadata());
        }
        Ok(key)
    }

    pub async fn install(&self, keys: &DatabaseKeys, number: u64) -> Result<TokenKey> {
        match step::start(self.get(number).await?, keys.domain() == self.domain) {
            Start::Held(key) => return Ok(key),
            Start::Foreign => return Err(invalid_metadata()),
            Start::Create => {}
        }
        keys.create(number).await?;
        let proposed = TokenKey::wrapped(keys.service().as_ref(), keys.name(number)).await?;
        let written = self.write(number)?.write(self.store.as_ref(), proposed.encode().into()).await;
        step::settled(self.get(number).await?, written).map_err(|error| error.map_or_else(unavailable, Anomaly::from))
    }
}

#[async_trait]
impl WrappedTokenKeys for StoredTokenKeys {
    async fn current(&self) -> Result<TokenKey> {
        let first = self.hint.load(Ordering::Relaxed);
        let mut walk = step::begun(first, self.get(first).await?).ok_or_else(unavailable)?;
        while let Some(next) = step::next_number(&walk) {
            let found = self.get(next).await?;
            walk = step::walked(walk, next, found);
        }
        if step::went_on(first, walk.number) { self.hint.fetch_max(walk.number, Ordering::Relaxed); }
        Ok(walk.key)
    }

    async fn get(&self, number: u64) -> Result<Option<TokenKey>> {
        if let Some(key) = self.cached.read().unwrap_or_else(std::sync::PoisonError::into_inner).get(&number).cloned() {
            return Ok(Some(key));
        }
        let read = self.store.read_object(&self.path(number)?, ObjectRead::Fresh).await;
        let bytes = match read {
            Ok(bytes) => bytes,
            Err(rtdb_unit_contract::error::Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let key = self.decode(number, &bytes)?;
        self.cached.write().unwrap_or_else(std::sync::PoisonError::into_inner).insert(number, key.clone());
        Ok(Some(key))
    }
}

fn unavailable() -> Anomaly {
    Anomaly::from_code(
        rtdb_token_issuer::errors::TOKEN_AUTHORITY_UNAVAILABLE,
        "The database token authority is unavailable",
    )
}

fn invalid_metadata() -> Anomaly {
    Anomaly::from_code(
        rtdb_token_issuer::errors::TOKEN_AUTHORITY_METADATA,
        "Invalid database token authority metadata",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stored_token_keys_caches_present_generations_and_observes_new_installs() {
        let store = rtdb_unit_store::memory::writer();
        let domain = SpaceId([9; 32]);
        let kms = Arc::new(
            rtdb_keys::BucketKeyService::memory(rtdb_domain::storage_domain::StorageDomain::new("token-keys-cache").unwrap(), &rtdb_effects::system::effects())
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
