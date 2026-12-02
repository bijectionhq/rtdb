use object_store::{
    Error as ProviderError, ObjectStore as ProviderStore, ObjectStoreExt, PutMode, PutOptions,
    UpdateVersion, path::Path,
};

use super::*;
use crate::ObjectKey;

#[derive(Clone)]
struct RemoteLedger {
    client: Arc<dyn ProviderStore>,
    path: Path,
    key: ObjectKey,
    io: Arc<IoRegion>,
}

impl Ledger {
    pub(crate) fn remote(
        client: Arc<dyn ProviderStore>,
        path: Path,
        io: Arc<IoRegion>,
    ) -> Result<Self> {
        Ok(Self(Arc::new(RemoteLedger {
            client,
            path,
            key: ObjectKey::new(LEDGER_KEY)?,
            io,
        })))
    }
}

impl RemoteLedger {
    async fn read_entry(&self) -> Result<(Option<Entry>, PutMode)> {
        let response = match self.client.get(&self.path).await {
            Err(ProviderError::NotFound { .. }) => return Ok((None, PutMode::Create)),
            result => result.map_err(|error| self.error(error))?,
        };
        let version = UpdateVersion {
            e_tag: response.meta.e_tag.clone(),
            version: response.meta.version.clone(),
        };
        if version.e_tag.as_deref().is_none_or(str::is_empty)
            && version.version.as_deref().is_none_or(str::is_empty)
        {
            return Err(ledger_error(
                "The remote reclamation ledger has no conditional update identity",
            ));
        }
        let bytes = response.bytes().await.map_err(|error| self.error(error))?;
        Ok((Some(Entry::decode(bytes)?), PutMode::Update(version)))
    }

    fn error(&self, error: ProviderError) -> Error {
        crate::remote::provider_error(&self.key, error)
    }

    async fn replace(&self, expected: u64, replacement: Entry) -> Result<bool> {
        let (entry, mode) = self.read_entry().await?;
        if revision(entry.as_ref()) != expected {
            return Ok(false);
        }
        let options = PutOptions {
            mode,
            ..Default::default()
        };
        match self
            .client
            .put_opts(&self.path, replacement.encode().into(), options)
            .await
        {
            Ok(_) => Ok(true),
            Err(ProviderError::Precondition { .. } | ProviderError::AlreadyExists { .. }) => {
                Ok(false)
            }
            Err(error) => Err(self.error(error).into()),
        }
    }
}

#[async_trait]
impl Backend for RemoteLedger {
    async fn read(&self) -> Result<Option<Entry>> {
        let ledger = self.clone();
        self.io
            .run_async(async move { Ok(ledger.read_entry().await.map(|(entry, _)| entry)) })
            .await?
    }

    async fn cas(
        &self,
        expected: u64,
        replacement: Entry,
        context: Option<CasObservation>,
    ) -> Result<bool> {
        let ledger = self.clone();
        self.io
            .run_async(async move {
                let next = replacement.revision;
                let result = ledger.replace(expected, replacement).await;
                observe_cas(context.as_ref(), expected, next, &result);
                Ok(result)
            })
            .await?
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;
    use crate::remote::RemoteStore;

    #[tokio::test]
    async fn remote_ledger_rejects_stale_snapshots_across_opens() {
        let client: Arc<dyn ProviderStore> = Arc::new(InMemory::new());
        let root = ObjectKey::new("part").unwrap();
        let first = RemoteStore::new(client.clone(), Some(root.clone()))
            .reclamation_ledger()
            .unwrap();
        let second = RemoteStore::new(client.clone(), Some(root))
            .reclamation_ledger()
            .unwrap();
        super::super::tests::competing_ledger_snapshots(&first, &second).await;

        let other_root = ObjectKey::new("other-part").unwrap();
        let other = RemoteStore::new(client, Some(other_root))
            .reclamation_ledger()
            .unwrap();
        assert_eq!(other.read().await.unwrap().revision(), 0);
    }
}
