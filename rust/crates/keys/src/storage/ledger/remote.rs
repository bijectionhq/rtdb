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
