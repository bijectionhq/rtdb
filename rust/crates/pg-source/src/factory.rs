use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use prost_types::Any;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::source::{SourceBinding, SourceCursor};
use rtdb_unit_store::crypt::source_credentials::{SourceCredentials, SourceSecret};
use rtdb_tx::external_source::SourceFactory;
use crate::{CONFIG_TYPE, PgIndexer, Remote, SourceConfig, SourceDriver, SourceMetricsFactory, DIRECT_MIRROR_TYPE};
use rtdb_value::error::{Anomaly, Result};

pub trait PostgresIndexerFactory: Send + Sync {
    fn validate(&self, configuration: &Any) -> Result<()>;
    fn open(&self, configuration: &Any) -> Result<Arc<dyn PgIndexer>>;
}

/// A PostgreSQL source's credential, as its key-home entry holds it: the upstream's connection, password included.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PostgresCredential {
    pub hostname: String,
    #[serde(default = "default_port")]
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
}

fn default_port() -> u16 { 5432 }

impl std::fmt::Debug for PostgresCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PostgresCredential").field("hostname", &self.hostname).field("port", &self.port)
            .field("database", &self.database).field("username", &self.username).finish_non_exhaustive()
    }
}

impl PostgresCredential {
    /// The credential as its key-home entry holds it.
    pub fn secret(&self) -> Result<SourceSecret> {
        serde_json::to_vec(self).map(SourceSecret::new).map_err(|cause| invalid_credential(cause.to_string()))
    }

    fn of(secret: &SourceSecret) -> Result<Remote> {
        let credential: Self = serde_json::from_slice(secret.expose()).map_err(|cause| invalid_credential(cause.to_string()))?;
        let mut remote = Remote::new(credential.hostname, credential.database, credential.username, credential.password);
        remote.port = credential.port;
        remote.validate()?;
        Ok(remote)
    }
}

/// Passive: the PostgreSQL source kind, with the domain's source credentials and the node's native indexer factories.
pub struct PostgresSourceFactory {
    credentials: Arc<dyn SourceCredentials>,
    indexers: BTreeMap<String, Arc<dyn PostgresIndexerFactory>>,
    memory: Arc<MemoryBudget>,
    metrics: Option<Arc<dyn SourceMetricsFactory>>,
}
impl PostgresSourceFactory {
    /// A binding's connection and credentials are its key-home credential, dereferenced through `credentials` when the
    /// binding opens or is polled; durable source messages name the credential only.
    pub fn new(credentials: Arc<dyn SourceCredentials>, memory: Arc<MemoryBudget>) -> Self {
        Self { credentials, indexers: BTreeMap::new(), memory, metrics: None }
    }
    pub fn with_metrics(mut self, metrics: Arc<dyn SourceMetricsFactory>) -> Self { self.metrics = Some(metrics); self }
    pub fn with_indexer(mut self, protobuf_type_url: String, factory: Arc<dyn PostgresIndexerFactory>) -> Result<Self> {
        if protobuf_type_url == DIRECT_MIRROR_TYPE || self.indexers.contains_key(&protobuf_type_url) { return Err(invalid("PostgreSQL indexer configuration type is already registered")); }
        self.indexers.insert(protobuf_type_url, factory);
        Ok(self)
    }
    fn configuration(&self, configuration: &Any) -> Result<SourceConfig> {
        let source = SourceConfig::decode(configuration)?;
        let indexer = &source.indexer;
        if indexer.type_url != DIRECT_MIRROR_TYPE {
            self.indexers.get(&indexer.type_url).ok_or_else(|| invalid(format!("No native PostgreSQL indexer registered for '{}'", indexer.type_url)))?.validate(indexer)?;
        }
        Ok(source)
    }
    /// `binding`'s settings and the upstream connection its credential holds.
    async fn connection(&self, binding: &SourceBinding) -> Result<(SourceConfig, Remote)> {
        let source = self.configuration(&configuration_of(&binding.settings))?;
        let remote = PostgresCredential::of(&self.credentials.dereference(binding.credential.key_home_name()).await?)?;
        Ok((source, remote))
    }
}

/// The settings of a binding of this kind, as its configuration.
fn configuration_of(settings: &[u8]) -> Any {
    Any { type_url: CONFIG_TYPE.into(), value: settings.to_vec() }
}

#[async_trait]
impl SourceFactory for PostgresSourceFactory {
    fn validate(&self, settings: &[u8]) -> Result<()> { self.configuration(&configuration_of(settings)).map(|_| ()) }

    /// Opens a driver for `binding`, with the connection and credentials its key-home credential holds.
    async fn open(&self, binding: &SourceBinding) -> Result<Box<dyn rtdb_tx::external_source::SourceDriver>> {
        let (source, remote) = self.connection(binding).await?;
        let indexer = Some(&source.indexer).filter(|indexer| indexer.type_url != DIRECT_MIRROR_TYPE).map(|indexer| {
            self.indexers.get(&indexer.type_url).ok_or_else(|| invalid("PostgreSQL indexer is absent"))?.open(indexer)
        }).transpose()?;
        let database = uuid::Uuid::from_bytes(binding.owner).to_string();
        let metrics = self.metrics.as_ref().map(|metrics| metrics.register_source(&database, &source.slot_name)).transpose()?;
        let driver = SourceDriver::new(remote, source, Arc::clone(&self.memory), indexer)?;
        Ok(Box::new(match metrics { Some(metrics) => driver.with_metrics(metrics), None => driver }))
    }

    fn watch_key(&self, binding: &SourceBinding) -> Result<String> {
        Ok(self.configuration(&configuration_of(&binding.settings))?.publication_name)
    }

    fn watch_cursor(&self, cursor: Option<&SourceCursor>) -> Result<u64> {
        use rtdb_format::source::PgPosition;
        match cursor {
            Some(SourceCursor::Pg(PgPosition::Stream { lsn })) => Ok(*lsn),
            Some(SourceCursor::Pg(PgPosition::Snapshot { lsn, .. })) => Ok(lsn.saturating_sub(1)),
            None => Ok(0),
            _ => Err(invalid("A PostgreSQL wake cursor must name an LSN")),
        }
    }

    async fn watch(&self, binding: &SourceBinding, group: &str) -> Result<Box<dyn rtdb_tx::external_source::SourceWatch>> {
        let (config, remote) = self.connection(binding).await?;
        let watcher = crate::stream::OffsetWatch::open(&remote, group, &config, Arc::clone(&self.memory)).await?;
        Ok(Box::new(watcher))
    }

    /// A PostgreSQL position names its own phase, so a binding records no high-water mark.
    async fn snapshot_until(&self, _: &SourceBinding) -> Result<Option<SourceCursor>> { Ok(None) }
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("xtdb.postgres/invalid-config", message) }
fn invalid_credential(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("rtdb/source-credential", message) }
