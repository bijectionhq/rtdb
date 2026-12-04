use super::*;

/// The provider's conditional update identity returned by the same read as the bytes.
pub struct RemoteLedgerVersion {
    entity_tag: Option<String>,
    version: Option<String>,
}

impl RemoteLedgerVersion {
    pub fn new(entity_tag: Option<String>, version: Option<String>) -> Result<Self> {
        if entity_tag.as_deref().is_none_or(str::is_empty)
            && version.as_deref().is_none_or(str::is_empty)
        {
            return Err(ledger_error("The remote reclamation ledger has no conditional update identity"));
        }
        Ok(Self { entity_tag, version })
    }

    pub fn into_parts(self) -> (Option<String>, Option<String>) {
        (self.entity_tag, self.version)
    }
}

/// Reads and conditionally replaces the provider's raw reclamation ledger bytes.
#[async_trait]
pub trait RemoteLedgerExchange: Send + Sync {
    async fn read(&self) -> Result<Option<(Bytes, RemoteLedgerVersion)>>;
    async fn replace(&self, expected: Option<RemoteLedgerVersion>, replacement: Bytes) -> Result<bool>;
}

#[derive(Clone)]
struct RemoteLedger {
    exchange: Arc<dyn RemoteLedgerExchange>,
    io: Arc<IoRegion>,
}

impl Ledger {
    pub fn remote(exchange: Arc<dyn RemoteLedgerExchange>, io: Arc<IoRegion>) -> Self {
        Self(Arc::new(RemoteLedger { exchange, io }))
    }
}

impl RemoteLedger {
    async fn read_entry(&self) -> Result<Option<ObservedEntry>> {
        let Some((bytes, version)) = self.exchange.read().await? else { return Ok(None); };
        Ok(Some(ObservedEntry { entry: Entry::decode(bytes)?, version: BackingVersion::Remote(version) }))
    }

    fn expected_version(expected: Option<ObservedEntry>) -> Result<Option<RemoteLedgerVersion>> {
        match expected {
            None => Ok(None),
            Some(ObservedEntry { version: BackingVersion::Remote(version), .. }) => Ok(Some(version)),
            Some(_) => Err(ledger_error("The remote CAS lost its provider version")),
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
                let result = match RemoteLedger::expected_version(expected) {
                    Ok(version) => ledger.exchange.replace(version, replacement.encode()).await,
                    Err(error) => Err(error),
                };
                observe_cas(observer.as_deref(), expected_revision, next, &result);
                Ok(result)
            })
            .await?
    }
}

#[cfg(test)]
mod tests {
    use object_store::{ObjectStore as ProviderStore, ObjectStoreExt, memory::InMemory, path::Path};
    use rtdb_store::ObjectKey;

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
