use std::{collections::BTreeMap, sync::Arc};
use async_trait::async_trait;
use prost::Message;
use prost_types::Any;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_db::{IngestPort, SourceBinding, SourceCursor, SourceFactory, SourceStart};
use rtdb_kafka::KafkaClusterConfig;
use rtdb_kafka_connect::{DateEnvironment, DocsIndexer, PluginRegistry, RecordIndexer, SourceConfig, SourceDriver, SourceObserver, SourceOptions, DOCS_TYPE, SOURCE_TYPE, proto, resume_offset, watermarks};
use rtdb_types::{Anomaly, Result, TableRef};
use tokio_util::sync::CancellationToken;
use crate::Clock;

pub trait KafkaIndexerFactory: Send + Sync {
    fn validate(&self, configuration: &Any) -> Result<()>;
    fn open(&self, configuration: &Any) -> Result<Box<dyn RecordIndexer>>;
}
pub struct KafkaConnectSourceFactory {
    remotes: BTreeMap<String, KafkaClusterConfig>,
    indexers: BTreeMap<String, Arc<dyn KafkaIndexerFactory>>,
    plugins: PluginRegistry,
    options: SourceOptions,
    memory: Arc<MemoryBudget>,
    observer: Option<Arc<dyn SourceObserver>>,
    clock: Arc<dyn Clock>,
    initialized_at: i64,
}
impl KafkaConnectSourceFactory {
    /// `clock` supplies provider initialization and the retained formatter clock capability, independently of SQL sessions.
    pub fn new(remotes: BTreeMap<String, KafkaClusterConfig>, memory: Arc<MemoryBudget>, clock: Arc<dyn Clock>) -> Self {
        let initialized_at = clock.now().0.div_euclid(1000);
        Self { remotes, indexers: BTreeMap::new(), plugins: PluginRegistry::default(), options: SourceOptions::default(), memory, observer: None, clock, initialized_at }
    }
    pub fn with_observer(mut self, observer: Arc<dyn SourceObserver>) -> Self { self.observer = Some(observer); self }
    pub fn with_plugins(mut self, plugins: PluginRegistry) -> Self { self.plugins = plugins; self }
    pub fn with_options(mut self, options: SourceOptions) -> Result<Self> { options.validate()?; self.options = options; Ok(self) }
    pub fn with_indexer(mut self, type_url: String, indexer: Arc<dyn KafkaIndexerFactory>) -> Result<Self> {
        if type_url == DOCS_TYPE || self.indexers.contains_key(&type_url) { return Err(invalid("Indexer protobuf type is already registered")); }
        self.indexers.insert(type_url, indexer); Ok(self)
    }
    fn configuration(&self, settings: &[u8]) -> Result<(SourceConfig, &KafkaClusterConfig)> {
        let source = SourceConfig::decode(&Any { type_url: SOURCE_TYPE.into(), value: settings.to_vec() })?;
        source.validate()?;
        let remote = self.remotes.get(&source.remote).ok_or_else(|| Anomaly::incorrect("xtdb.kafka-connect-source/missing-remote", format!("No Kafka remote configured with alias '{}'", source.remote)))?;
        if source.indexer.type_url == DOCS_TYPE { docs_table(&source.indexer)?; }
        else { self.indexers.get(&source.indexer.type_url).ok_or_else(|| invalid("Kafka Connect indexer type is not registered"))?.validate(&source.indexer)?; }
        Ok((source, remote))
    }
    fn remote_bound(&self, remote: &KafkaClusterConfig) -> Result<usize> {
        remote.properties_map.iter().try_fold(remote.bootstrap_servers.len().checked_add(4096).ok_or_else(allocation_overflow)?, |bytes, (key, value)|
            bytes.checked_add(key.len()).and_then(|bytes| bytes.checked_add(value.len())).and_then(|bytes| bytes.checked_add(512)).ok_or_else(allocation_overflow))?
            .checked_add(remote.properties_file.as_ref().map_or(0, |path| path.as_os_str().len())).and_then(|bytes| bytes.checked_add(remote.schema_registry_url.as_ref().map_or(0, String::len)))
            .and_then(|bytes| bytes.checked_add(self.plugins.clone_allocation_bound().ok()?)).ok_or_else(allocation_overflow)
    }
    async fn watermarks(&self, binding: &SourceBinding) -> Result<(i64, i64)> {
        let (source, remote) = self.configuration(&binding.settings)?;
        watermarks(remote, &source, &self.options, &self.memory).await
    }
}
#[async_trait]
impl SourceFactory for KafkaConnectSourceFactory {
    fn validate(&self, settings: &[u8]) -> Result<()> { self.configuration(settings).map(|_| ()) }

    /// Opens a driver for `binding`, with the connection settings and credentials of the node-local remote its settings
    /// name, and a date environment captured for it.
    async fn open(&self, binding: &SourceBinding) -> Result<Box<dyn rtdb_db::SourceDriver>> {
        let (source, remote) = self.configuration(&binding.settings)?;
        let indexer = if source.indexer.type_url == DOCS_TYPE { Box::new(DocsIndexer::new(docs_table(&source.indexer)?)) as Box<dyn RecordIndexer> }
        else { self.indexers.get(&source.indexer.type_url).ok_or_else(|| invalid("Kafka Connect indexer type is not registered"))?.open(&source.indexer)? };
        let bound = binding.settings.len().checked_mul(512).and_then(|bytes| bytes.checked_add(self.remote_bound(remote).ok()?)).ok_or_else(allocation_overflow)?;
        let reservation = self.memory.reserve(bound)?;
        let remote = remote.clone();
        let clock = Arc::new(ConnectDateClock(Arc::clone(&self.clock)));
        let (memory, initialized_at) = (Arc::clone(&self.memory), self.initialized_at);
        let environment = tokio::task::spawn_blocking(move || DateEnvironment::capture_process(&memory, initialized_at, clock))
            .await.map_err(|cause| Anomaly::fault("xtdb.kafka-connect-source/date-environment", cause.to_string()))??;
        let driver = SourceDriver::new(remote, source, self.options.clone(), self.plugins.clone(), indexer, Arc::clone(&self.memory), environment)?;
        let database = uuid::Uuid::from_bytes(binding.owner).to_string();
        let driver = match &self.observer { Some(observer) => driver.with_observer(database, Arc::clone(observer)), None => driver };
        Ok(Box::new(KafkaConnectDriver { driver, _reservation: reservation }))
    }

    async fn upstream_past(&self, binding: &SourceBinding, cursor: Option<&SourceCursor>) -> Result<bool> {
        let (low, high) = self.watermarks(binding).await?;
        Ok(high > resume_offset(cursor, self.options.partition, low)?)
    }

    /// The partition's high watermark when the binding is made: the records its snapshot reads.
    async fn snapshot_until(&self, binding: &SourceBinding) -> Result<Option<SourceCursor>> {
        let (_, high) = self.watermarks(binding).await?;
        Ok(Some(SourceCursor::Partitions(BTreeMap::from([(self.options.partition, high)]))))
    }
}
struct ConnectDateClock(Arc<dyn Clock>);
impl rtdb_kafka_connect::DateClock for ConnectDateClock { fn now_millis(&self) -> i64 { self.0.now().0.div_euclid(1000) } }
struct KafkaConnectDriver { driver: SourceDriver, _reservation: Arc<MemoryReservation> }
#[async_trait]
impl rtdb_db::SourceDriver for KafkaConnectDriver {
    async fn run(self: Box<Self>, start: SourceStart, port: Arc<dyn IngestPort>, cancellation: CancellationToken) -> Result<()> {
        let Self { driver, _reservation } = *self;
        Box::new(driver).run(start, port, cancellation).await
    }
}
fn docs_table(configuration: &Any) -> Result<TableRef> {
    let config = proto::DocsIndexerConfig::decode(configuration.value.as_slice()).map_err(|cause| invalid(cause.to_string()))?;
    TableRef::parse(&config.table.unwrap_or_default())
}
fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("xtdb.kafka-connect-source/invalid-config", message) }
fn allocation_overflow() -> Anomaly { invalid("Source allocation exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use rtdb_db::{CredentialRef, SourceWrite};
    use rtdb_kafka_connect::SinkRecord;
    struct Indexer;
    impl RecordIndexer for Indexer {
        fn index(&self, _record: &mut SinkRecord) -> Result<Vec<SourceWrite>> { Ok(Vec::new()) }
    }
    struct Factory { opens: Arc<AtomicUsize> }
    impl KafkaIndexerFactory for Factory {
        fn validate(&self, configuration: &Any) -> Result<()> {
            if configuration.value.is_empty() { Ok(()) } else { Err(invalid("The fixture indexer takes no configuration")) }
        }
        fn open(&self, _configuration: &Any) -> Result<Box<dyn RecordIndexer>> { self.opens.fetch_add(1, Ordering::SeqCst); Ok(Box::new(Indexer)) }
    }
    fn settings(remote: &str, indexer: Any) -> Vec<u8> {
        SourceConfig { remote: remote.into(), topic: "topic".into(), indexer,
            connect_config: BTreeMap::from([("key.converter".into(), "org.apache.kafka.connect.storage.StringConverter".into()), ("value.converter".into(), "org.apache.kafka.connect.storage.StringConverter".into())]) }
            .encode().value
    }
    fn factory(memory: &Arc<MemoryBudget>, opens: &Arc<AtomicUsize>) -> KafkaConnectSourceFactory {
        KafkaConnectSourceFactory::new(BTreeMap::from([("remote".into(), KafkaClusterConfig::new("unused.invalid"))]), Arc::clone(memory), Arc::new(crate::SystemClock))
            .with_indexer("fixture".into(), Arc::new(Factory { opens: Arc::clone(opens) })).unwrap()
    }
    #[test]
    fn a_binding_names_a_configured_remote_and_a_registered_indexer() {
        let factory = factory(&MemoryBudget::new(64 << 20), &Arc::new(AtomicUsize::new(0)));
        let fixture = Any { type_url: "fixture".into(), value: Vec::new() };
        factory.validate(&settings("remote", fixture.clone())).unwrap();
        assert_eq!(factory.validate(&settings("absent", fixture)).unwrap_err().code, "xtdb.kafka-connect-source/missing-remote");
        let unregistered = Any { type_url: "unregistered".into(), value: Vec::new() };
        assert_eq!(factory.validate(&settings("remote", unregistered)).unwrap_err().code, "xtdb.kafka-connect-source/invalid-config");
        let docs = Any { type_url: DOCS_TYPE.into(), value: proto::DocsIndexerConfig { table: Some("docs".into()) }.encode_to_vec() };
        factory.validate(&settings("remote", docs)).unwrap();
    }
    #[tokio::test]
    async fn an_opened_driver_holds_its_charge_until_it_is_dropped() {
        let memory = MemoryBudget::new(64 << 20);
        let opens = Arc::new(AtomicUsize::new(0));
        let binding = SourceBinding {
            owner: [1; 16], kind: "xtdb.kafka.connectsrc.proto.KafkaConnectSourceConfig".into(),
            settings: settings("remote", Any { type_url: "fixture".into(), value: Vec::new() }), credential: CredentialRef::new("kafka").unwrap(),
            rewound: false, bound_at: 1, snapshot_until: None,
        };
        let driver = factory(&memory, &opens).open(&binding).await.unwrap();
        assert_eq!(opens.load(Ordering::SeqCst), 1);
        assert!(memory.used_bytes() > 0);
        drop(driver);
        assert_eq!(memory.used_bytes(), 0);
    }
}
