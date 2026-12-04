use std::sync::Arc;

use bytes::Bytes;
use rtdb_crypt::{
    KeyService, LocalKeyService,
    tokens::{TokenAuthority, TokenKeys},
};
use rtdb_format::database::proto::{DatabaseConfig, database_config};
use rtdb_storage::{Error, ObjectKey, ObjectStore, reclaim::names::legacy_database_id};
use rtdb_store::{DatabaseKeys, StoredTokenKeys};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
use uuid::Uuid;

/// The data generation a native database seals checkpoints under; its token key is wrapped under the same generation,
/// so destroying the generation also retires the tokens it signed.
pub(crate) const DATA_GENERATION: u64 = 1;

enum Custody {
    Configured(Arc<dyn KeyService>),
    Volatile,
    Missing,
}

/// Whether `config` keeps nothing past the node: no storage, or in-memory storage.
pub(crate) fn volatile(config: &DatabaseConfig) -> bool {
    matches!(&config.storage, None | Some(database_config::Storage::InMemoryStorage(_)))
}

pub(crate) struct DatabaseTokens {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    read_only: bool,
    custody: Custody,
    driver_database_id: Option<Uuid>,
    database_id: OnceCell<Uuid>,
    authority: OnceCell<TokenAuthority>,
}

impl DatabaseTokens {
    pub(crate) fn supported(&self) -> bool {
        !matches!(self.custody, Custody::Missing)
    }

    pub(super) fn supports_persistent_custody(&self) -> bool {
        matches!(self.custody, Custody::Configured(_))
    }

    pub(super) fn new(
        name: &str,
        config: &DatabaseConfig,
        read_only: bool,
        store: Arc<dyn ObjectStore>,
        keys: Option<Arc<dyn KeyService>>,
        driver_database_id: Option<Uuid>,
    ) -> Self {
        let volatile = volatile(config);
        let custody = match keys {
            Some(keys) => Custody::Configured(keys),
            None if volatile => Custody::Volatile,
            None => Custody::Missing,
        };
        Self {
            store,
            prefix: format!("~rtdb-v1/{:x}", Sha256::digest(name)),
            read_only: read_only && !volatile,
            custody,
            driver_database_id,
            database_id: OnceCell::new(),
            authority: OnceCell::new(),
        }
    }

    pub(super) async fn database_id(&self) -> Result<Uuid> {
        if let Some(database_id) = self.driver_database_id {
            return Ok(database_id);
        }
        self.database_id
            .get_or_try_init(|| async {
                let marker = ObjectKey::new(format!("{}/database_id", self.prefix))?;
                let bytes = match self.store.get_fresh_exact(&marker, 16).await {
                    Ok(bytes) => bytes,
                    Err(Error::MissingObject(_)) if self.read_only => return Err(unavailable()),
                    Err(Error::MissingObject(_)) => {
                        let candidate = Uuid::new_v4();
                        let publication = self
                            .store
                            .put(&marker, Bytes::copy_from_slice(candidate.as_bytes()))
                            .await;
                        match self.store.get_fresh_exact(&marker, 16).await {
                            Ok(bytes) => bytes,
                            Err(error) => {
                                publication?;
                                return Err(error.into());
                            }
                        }
                    }
                    Err(error) => return Err(error.into()),
                };
                Uuid::from_slice(&bytes).map_err(|_| invalid_metadata())
            })
            .await
            .copied()
    }

    pub(crate) async fn authority(&self) -> Result<TokenAuthority> {
        self.authority
            .get_or_try_init(|| async {
                let service: Arc<dyn KeyService> = match &self.custody {
                    Custody::Configured(keys) => Arc::clone(keys),
                    Custody::Volatile => Arc::new(LocalKeyService::default()),
                    Custody::Missing => return Err(unavailable()),
                };
                let database_id = self.database_id().await?;
                let keys = DatabaseKeys::new(Arc::clone(&service), database_id, legacy_database_id(database_id));
                let tokens = Arc::new(StoredTokenKeys::new(
                    Arc::clone(&self.store), self.prefix.clone(), keys.domain(), DATA_GENERATION,
                ));
                if self.read_only {
                    tokens.get(DATA_GENERATION).await?.ok_or_else(unavailable)?;
                } else {
                    tokens.install(&keys, DATA_GENERATION).await?;
                }
                Ok(TokenAuthority::new(database_id, service, keys.domain(), tokens))
            })
            .await
            .cloned()
    }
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
