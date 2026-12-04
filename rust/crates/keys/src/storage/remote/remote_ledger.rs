use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use object_store::{
    Error as ProviderError, ObjectStore as ProviderStore, ObjectStoreExt, PutMode, PutOptions,
    UpdateVersion, path::Path,
};
use rtdb_types::store::ObjectKey;
use rtdb_types::Result;

use crate::storage::ledger::{RemoteLedgerExchange, RemoteLedgerVersion};

pub(super) struct ObjectLedgerExchange {
    client: Arc<dyn ProviderStore>,
    path: Path,
    key: ObjectKey,
}

impl ObjectLedgerExchange {
    pub(super) fn new(client: Arc<dyn ProviderStore>, path: Path, key: ObjectKey) -> Self {
        Self { client, path, key }
    }
}

#[async_trait]
impl RemoteLedgerExchange for ObjectLedgerExchange {
    async fn read(&self) -> Result<Option<(Bytes, RemoteLedgerVersion)>> {
        let response = match self.client.get(&self.path).await {
            Err(ProviderError::NotFound { .. }) => return Ok(None),
            result => result.map_err(|error| super::provider_error(&self.key, error))?,
        };
        let version = RemoteLedgerVersion::new(response.meta.e_tag.clone(), response.meta.version.clone())?;
        let bytes = response.bytes().await.map_err(|error| super::provider_error(&self.key, error))?;
        Ok(Some((bytes, version)))
    }

    async fn replace(&self, expected: Option<RemoteLedgerVersion>, replacement: Bytes) -> Result<bool> {
        let mode = match expected {
            None => PutMode::Create,
            Some(version) => {
                let (e_tag, version) = version.into_parts();
                PutMode::Update(UpdateVersion { e_tag, version })
            }
        };
        let options = PutOptions { mode, ..Default::default() };
        match self.client.put_opts(&self.path, replacement.into(), options).await {
            Ok(_) => Ok(true),
            Err(ProviderError::Precondition { .. } | ProviderError::AlreadyExists { .. }) => Ok(false),
            Err(error) => Err(super::provider_error(&self.key, error).into()),
        }
    }
}
