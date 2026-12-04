use object_store::{
    Error as ProviderError, ObjectStore as ProviderStore, ObjectStoreExt, PutMode, PutOptions,
    UpdateVersion, path::Path,
};

use super::*;
use rtdb_store::ObjectKey;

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
    async fn read_entry(&self) -> Result<Option<ObservedEntry>> {
        let response = match self.client.get(&self.path).await {
            Err(ProviderError::NotFound { .. }) => return Ok(None),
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
        Ok(Some(ObservedEntry {
            entry: Entry::decode(bytes)?,
            version: BackingVersion::Remote(version),
        }))
    }

    fn error(&self, error: ProviderError) -> Error {
        crate::remote::provider_error(&self.key, error)
    }

    async fn replace(&self, expected: Option<ObservedEntry>, replacement: Entry) -> Result<bool> {
        let mode = match expected {
            None => PutMode::Create,
            Some(ObservedEntry {
                version: BackingVersion::Remote(version),
                ..
            }) => PutMode::Update(version),
            Some(_) => return Err(ledger_error("The remote CAS lost its provider version")),
        };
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
    async fn read(&self) -> Result<Option<ObservedEntry>> {
        let ledger = self.clone();
        self.io
            .run_async(async move { Ok(ledger.read_entry().await) })
            .await?
    }

    async fn cas(
        &self,
        expected: Option<ObservedEntry>,
        replacement: Entry,
        observer: Option<Box<dyn CasObserver>>,
    ) -> Result<bool> {
        let ledger = self.clone();
        self.io
            .run_async(async move {
                let next = replacement.revision;
                let expected_revision = revision(expected.as_ref());
                let result = ledger.replace(expected, replacement).await;
                observe_cas(observer.as_deref(), expected_revision, next, &result);
                Ok(result)
            })
            .await?
    }
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use object_store::memory::InMemory;

    use super::*;
    use crate::remote::RemoteStore;

    #[tokio::test]
    async fn remote_ledger_compares_the_provider_version_captured_with_the_bytes() {
        let client: Arc<dyn ProviderStore> = Arc::new(InMemory::new());
        let root = ObjectKey::new("part").unwrap();
        let ledger = RemoteStore::new(client.clone(), Some(root))
            .reclamation_ledger()
            .unwrap();
        assert_eq!(
            ledger
                .read()
                .await
                .unwrap()
                .cas(Bytes::from_static(b"first"))
                .await
                .unwrap(),
            CasOutcome::Committed { revision: 1 }
        );
        let snapshot = ledger.read().await.unwrap();
        let path = Path::from(format!("part/.tmp/{LEDGER_KEY}"));
        let body = client.get(&path).await.unwrap().bytes().await.unwrap();
        client.put(&path, body.into()).await.unwrap();

        assert_eq!(
            snapshot
                .cas(Bytes::from_static(b"wrong writer"))
                .await
                .unwrap(),
            CasOutcome::Conflict
        );
        let fresh = ledger.read().await.unwrap();
        assert_eq!(fresh.revision(), 1);
        assert_eq!(fresh.bytes(), Some(&Bytes::from_static(b"first")));
        assert_eq!(
            fresh.cas(Bytes::from_static(b"second")).await.unwrap(),
            CasOutcome::Committed { revision: 2 }
        );
    }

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
