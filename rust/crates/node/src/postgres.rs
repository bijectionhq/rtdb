use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use prost_types::Any;
use rtdb_columnar::MemoryBudget;
use rtdb_db::{SourceBinding, SourceCursor, SourceFactory};
use rtdb_pg_source::{CONFIG_TYPE, PgIndexer, Remote, SourceConfig, SourceDriver, SourceMetricsFactory, DIRECT_MIRROR_TYPE, upstream_past};
use rtdb_types::{Anomaly, Result};

pub trait PostgresIndexerFactory: Send + Sync {
    fn validate(&self, configuration: &Any) -> Result<()>;
    fn open(&self, configuration: &Any) -> Result<Arc<dyn PgIndexer>>;
}

/// A node-local remote as seen by the PostgreSQL source factory.
pub enum PostgresSourceRemote {
    Postgres(Remote),
    /// The remote type name reported to clients. Its provider owns the connection settings.
    Other(&'static str),
}

pub struct PostgresSourceFactory {
    remotes: BTreeMap<String, PostgresSourceRemote>,
    indexers: BTreeMap<String, Arc<dyn PostgresIndexerFactory>>,
    memory: Arc<MemoryBudget>,
    metrics: Option<Arc<dyn SourceMetricsFactory>>,
}
impl PostgresSourceFactory {
    /// Remote credentials remain in this node-local registry; durable source messages contain aliases only.
    pub fn new(remotes: BTreeMap<String, Remote>, memory: Arc<MemoryBudget>) -> Result<Self> {
        let remotes = remotes.into_iter().map(|(alias, remote)| (alias, PostgresSourceRemote::Postgres(remote))).collect();
        Self::from_remote_registry(remotes, memory)
    }

    /// Accepts all configured aliases and validates PostgreSQL connection settings without opening connections.
    pub fn from_remote_registry(remotes: BTreeMap<String, PostgresSourceRemote>, memory: Arc<MemoryBudget>) -> Result<Self> {
        for remote in remotes.values() {
            if let PostgresSourceRemote::Postgres(remote) = remote {
                remote.validate()?;
            }
        }
        Ok(Self { remotes, indexers: BTreeMap::new(), memory, metrics: None })
    }
    pub fn with_metrics(mut self, metrics: Arc<dyn SourceMetricsFactory>) -> Self { self.metrics = Some(metrics); self }
    pub fn with_indexer(mut self, protobuf_type_url: String, factory: Arc<dyn PostgresIndexerFactory>) -> Result<Self> {
        if protobuf_type_url == DIRECT_MIRROR_TYPE || self.indexers.contains_key(&protobuf_type_url) { return Err(invalid("PostgreSQL indexer configuration type is already registered")); }
        self.indexers.insert(protobuf_type_url, factory);
        Ok(self)
    }
    fn configuration(&self, configuration: &Any) -> Result<(SourceConfig, &Remote)> {
        let source = SourceConfig::decode(configuration)?;
        let alias = source.remote.as_str();
        let remote = match self.remotes.get(alias) {
            Some(PostgresSourceRemote::Postgres(remote)) => remote,
            Some(&PostgresSourceRemote::Other(actual_type)) => return Err(Anomaly::incorrect(
                "xtdb.postgres/wrong-remote-type",
                format!("remote '{alias}' is a {actual_type}, expected a !Postgres remote"),
            ).with_context("alias", alias.into()).with_context("actualType", actual_type.into())),
            None => return Err(Anomaly::incorrect(
                "xtdb.postgres/missing-remote",
                format!("no remote configured with alias '{alias}' — add a '!Postgres' entry under 'remotes:' in node config"),
            ).with_context("alias", alias.into())),
        };
        let indexer = &source.indexer;
        if indexer.type_url != DIRECT_MIRROR_TYPE {
            self.indexers.get(&indexer.type_url).ok_or_else(|| invalid(format!("No native PostgreSQL indexer registered for '{}'", indexer.type_url)))?.validate(indexer)?;
        }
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

    /// Opens a driver for `binding`, with the connection settings and credentials of the node-local remote its
    /// settings name.
    async fn open(&self, binding: &SourceBinding) -> Result<Box<dyn rtdb_db::SourceDriver>> {
        let (source, remote) = self.configuration(&configuration_of(&binding.settings))?;
        let indexer = Some(&source.indexer).filter(|indexer| indexer.type_url != DIRECT_MIRROR_TYPE).map(|indexer| {
            self.indexers.get(&indexer.type_url).ok_or_else(|| invalid("PostgreSQL indexer is absent"))?.open(indexer)
        }).transpose()?;
        let database = uuid::Uuid::from_bytes(binding.owner).to_string();
        let metrics = self.metrics.as_ref().map(|metrics| metrics.register_source(&database, &source.slot_name)).transpose()?;
        let driver = SourceDriver::new(remote.clone(), source, Arc::clone(&self.memory), indexer)?;
        Ok(Box::new(match metrics { Some(metrics) => driver.with_metrics(metrics), None => driver }))
    }

    async fn upstream_past(&self, binding: &SourceBinding, cursor: Option<&SourceCursor>) -> Result<bool> {
        let (source, remote) = self.configuration(&configuration_of(&binding.settings))?;
        upstream_past(remote, &source, Arc::clone(&self.memory), cursor).await
    }

    /// A PostgreSQL position names its own phase, so a binding records no high-water mark.
    async fn snapshot_until(&self, _: &SourceBinding) -> Result<Option<SourceCursor>> { Ok(None) }
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("xtdb.postgres/invalid-config", message) }
