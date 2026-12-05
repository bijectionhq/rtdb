use std::{collections::BTreeMap, sync::Arc};
use async_trait::async_trait;
use prost::Message;
use prost_types::Any;
use rtdb_types::{MemoryBudget, MemoryReservation};
use rtdb_types::source::{SourceBinding, SourceCursor};
use rtdb_unit_store::crypt::source_credentials::{SourceCredentials, SourceSecret};
use rtdb_tx::external_source::{IngestPort, SourceFactory, SourceStart};
use rtdb_types::source::KafkaClusterConfig;
use crate::transport::BrokerTransport;
use crate::{DateClock, DateEnvironment, DocsIndexer, PluginRegistry, RecordIndexer, SourceConfig, SourceDriver, SourceObserver, SourceOptions, DOCS_TYPE, SOURCE_TYPE, proto, resume_offset, watermarks};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use tokio_util::sync::CancellationToken;
use rtdb_java_date::DatePlatform;

pub trait KafkaIndexerFactory: Send + Sync {
    fn validate(&self, configuration: &Any) -> Result<()>;
    fn open(&self, configuration: &Any) -> Result<Box<dyn RecordIndexer>>;
}
/// A Kafka Connect source's credential, as its key-home entry holds it: the cluster's connection, its client properties
/// (SASL secrets included) and its schema registry.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KafkaCredential {
    pub bootstrap_servers: String,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub schema_registry_url: Option<String>,
}

impl std::fmt::Debug for KafkaCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("KafkaCredential").field("bootstrap_servers", &self.bootstrap_servers)
            .field("property_names", &self.properties.keys().collect::<Vec<_>>()).finish_non_exhaustive()
    }
}

impl KafkaCredential {
    /// The credential as its key-home entry holds it.
    pub fn secret(&self) -> Result<SourceSecret> {
        serde_json::to_vec(self).map(SourceSecret::new).map_err(|cause| invalid_credential(cause.to_string()))
    }

    fn of(secret: &SourceSecret) -> Result<KafkaClusterConfig> {
        let credential: Self = serde_json::from_slice(secret.expose()).map_err(|cause| invalid_credential(cause.to_string()))?;
        if credential.bootstrap_servers.is_empty() { return Err(invalid_credential("A Kafka credential names its bootstrap servers")); }
        Ok(KafkaClusterConfig {
            bootstrap_servers: credential.bootstrap_servers, properties_map: credential.properties, properties_file: None,
            schema_registry_url: credential.schema_registry_url,
        })
    }
}

/// Passive: the Kafka Connect source kind, with the domain's source credentials and the node's plugins and indexers.
pub struct KafkaConnectSourceFactory {
    credentials: Arc<dyn SourceCredentials>,
    indexers: BTreeMap<String, Arc<dyn KafkaIndexerFactory>>,
    plugins: PluginRegistry,
    broker: BrokerTransport,
    options: SourceOptions,
    memory: Arc<MemoryBudget>,
    observer: Option<Arc<dyn SourceObserver>>,
    clock: Arc<dyn DateClock>,
    platform: &'static dyn DatePlatform,
    initialized_at: i64,
}
impl KafkaConnectSourceFactory {
    /// `clock` supplies provider initialization and the retained formatter clock capability, independently of SQL sessions.
    /// A binding's cluster connection and credentials are its key-home credential, dereferenced through `credentials`
    /// when the binding opens or is polled.
    pub fn new(credentials: Arc<dyn SourceCredentials>, memory: Arc<MemoryBudget>, clock: Arc<dyn DateClock>, platform: &'static dyn DatePlatform, broker: BrokerTransport) -> Self {
        let initialized_at = clock.now_millis();
        Self { credentials, indexers: BTreeMap::new(), plugins: PluginRegistry::default(), broker, options: SourceOptions::default(), memory, observer: None, clock, platform, initialized_at }
    }
    pub fn with_observer(mut self, observer: Arc<dyn SourceObserver>) -> Self { self.observer = Some(observer); self }
    pub fn with_plugins(mut self, plugins: PluginRegistry) -> Self { self.plugins = plugins; self }
    pub fn with_options(mut self, options: SourceOptions) -> Result<Self> { options.validate()?; self.options = options; Ok(self) }
    pub fn with_indexer(mut self, type_url: String, indexer: Arc<dyn KafkaIndexerFactory>) -> Result<Self> {
        if type_url == DOCS_TYPE || self.indexers.contains_key(&type_url) { return Err(invalid("Indexer protobuf type is already registered")); }
        self.indexers.insert(type_url, indexer); Ok(self)
    }
    fn configuration(&self, settings: &[u8]) -> Result<SourceConfig> {
        let source = SourceConfig::decode(&Any { type_url: SOURCE_TYPE.into(), value: settings.to_vec() })?;
        source.validate()?;
        if source.indexer.type_url == DOCS_TYPE { docs_table(&source.indexer)?; }
        else { self.indexers.get(&source.indexer.type_url).ok_or_else(|| invalid("Kafka Connect indexer type is not registered"))?.validate(&source.indexer)?; }
        Ok(source)
    }
    /// `binding`'s settings and the cluster connection its credential holds.
    async fn connection(&self, binding: &SourceBinding) -> Result<(SourceConfig, KafkaClusterConfig)> {
        let source = self.configuration(&binding.settings)?;
        let remote = KafkaCredential::of(&self.credentials.dereference(&binding.credential).await?)?;
        Ok((source, remote))
    }
    fn remote_bound(&self, remote: &KafkaClusterConfig) -> Result<usize> {
        remote.properties_map.iter().try_fold(remote.bootstrap_servers.len().checked_add(4096).ok_or_else(allocation_overflow)?, |bytes, (key, value)|
            bytes.checked_add(key.len()).and_then(|bytes| bytes.checked_add(value.len())).and_then(|bytes| bytes.checked_add(512)).ok_or_else(allocation_overflow))?
            .checked_add(remote.properties_file.as_ref().map_or(0, |path| path.as_os_str().len())).and_then(|bytes| bytes.checked_add(remote.schema_registry_url.as_ref().map_or(0, String::len)))
            .and_then(|bytes| bytes.checked_add(self.plugins.clone_allocation_bound().ok()?)).ok_or_else(allocation_overflow)
    }
    async fn watermarks(&self, binding: &SourceBinding) -> Result<(i64, i64)> {
        let (source, remote) = self.connection(binding).await?;
        watermarks(self.broker, &remote, &source, &self.options, &self.memory).await
    }
}
#[async_trait]
impl SourceFactory for KafkaConnectSourceFactory {
    fn validate(&self, settings: &[u8]) -> Result<()> { self.configuration(settings).map(drop) }

    /// Opens a driver for `binding`, with the cluster connection and credentials its key-home credential holds, and a
    /// date environment captured for it.
    async fn open(&self, binding: &SourceBinding) -> Result<Box<dyn rtdb_tx::external_source::SourceDriver>> {
        let (source, remote) = self.connection(binding).await?;
        let indexer = if source.indexer.type_url == DOCS_TYPE { Box::new(DocsIndexer::new(docs_table(&source.indexer)?)) as Box<dyn RecordIndexer> }
        else { self.indexers.get(&source.indexer.type_url).ok_or_else(|| invalid("Kafka Connect indexer type is not registered"))?.open(&source.indexer)? };
        let bound = binding.settings.len().checked_mul(512).and_then(|bytes| bytes.checked_add(self.remote_bound(&remote).ok()?)).ok_or_else(allocation_overflow)?;
        let reservation = self.memory.reserve(bound)?;
        let clock = Arc::clone(&self.clock);
        let (memory, initialized_at, platform) = (Arc::clone(&self.memory), self.initialized_at, self.platform);
        let environment = tokio::task::spawn_blocking(move || DateEnvironment::capture(platform, &memory, initialized_at, clock))
            .await.map_err(|cause| Anomaly::fault("xtdb.kafka-connect-source/date-environment", cause.to_string()))??;
        let driver = SourceDriver::new(remote, source, self.options.clone(), self.plugins.clone().with_broker(self.broker), indexer, Arc::clone(&self.memory), environment)?;
        let database = uuid::Uuid::from_bytes(binding.owner).to_string();
        let driver = match &self.observer { Some(observer) => driver.with_observer(database, Arc::clone(observer)), None => driver };
        Ok(Box::new(KafkaConnectDriver { driver, _reservation: reservation }))
    }

    fn watch_key(&self, binding: &SourceBinding) -> Result<String> {
        let source = self.configuration(&binding.settings)?;
        Ok(format!("{}/{}", source.topic, self.options.partition))
    }

    fn watch_cursor(&self, cursor: Option<&SourceCursor>) -> Result<u64> {
        u64::try_from(resume_offset(cursor, self.options.partition, 0)?)
            .map_err(|_| invalid("A Kafka wake cursor must be nonnegative"))
    }

    async fn watch(&self, binding: &SourceBinding, group: &str) -> Result<Box<dyn rtdb_tx::external_source::SourceWatch>> {
        let (source, cluster) = self.connection(binding).await?;
        let (broker, options, memory, group) = (self.broker, self.options.clone(), Arc::clone(&self.memory), group.to_owned());
        let observer = tokio::task::spawn_blocking(move || crate::driver::OffsetWatch::open(broker, cluster, source.topic, options, memory, group))
            .await.map_err(|cause| Anomaly::fault("xtdb.kafka-connect-source/consumer", cause.to_string()))??;
        Ok(Box::new(observer))
    }

    /// The partition's high watermark when the binding is made: the records its snapshot reads.
    async fn snapshot_until(&self, binding: &SourceBinding) -> Result<Option<SourceCursor>> {
        let (_, high) = self.watermarks(binding).await?;
        Ok(Some(SourceCursor::Partitions(BTreeMap::from([(self.options.partition, high)]))))
    }
}
struct KafkaConnectDriver { driver: SourceDriver, _reservation: Arc<MemoryReservation> }
#[async_trait]
impl rtdb_tx::external_source::SourceDriver for KafkaConnectDriver {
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
fn invalid_credential(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("rtdb/source-credential", message) }

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use rtdb_types::source::CredentialRef;
    use rtdb_tx::external_source::SourceWrite;
    use crate::{DateEnvironmentInput, SinkRecord};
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
    /// The key home's credentials, as a map from name to entry.
    struct Credentials(BTreeMap<String, Vec<u8>>);
    #[async_trait]
    impl SourceCredentials for Credentials {
        async fn dereference(&self, credential: &CredentialRef) -> Result<SourceSecret> {
            self.0.get(credential.key_home_name()).map(|secret| SourceSecret::new(secret.clone()))
                .ok_or_else(|| Anomaly::incorrect("rtdb/source-credential", "The credential names no key-home entry"))
        }
    }
    fn settings(indexer: Any) -> Vec<u8> {
        SourceConfig { topic: "topic".into(), indexer,
            connect_config: BTreeMap::from([("key.converter".into(), "org.apache.kafka.connect.storage.StringConverter".into()), ("value.converter".into(), "org.apache.kafka.connect.storage.StringConverter".into())]) }
            .encode().value
    }
    struct FixtureDate;
    impl DateClock for FixtureDate {
        fn now_millis(&self) -> i64 { 1_600_000_000_000 }
    }
    impl DatePlatform for FixtureDate {
        fn inputs(&self, initialized_at: i64, observed_at: i64) -> Result<DateEnvironmentInput> {
            Ok(DateEnvironmentInput {
                language: "en".into(), script: String::new(), region: "US".into(), variant: String::new(),
                unicode: BTreeMap::new(), timezone: self.timezone(observed_at)?,
                initialized_at, observed_at, constructed_at: observed_at,
            })
        }
        fn timezone(&self, _: i64) -> Result<String> { Ok("UTC".into()) }
    }
    fn factory(memory: &Arc<MemoryBudget>, opens: &Arc<AtomicUsize>) -> KafkaConnectSourceFactory {
        let cluster = KafkaCredential { bootstrap_servers: "unused.invalid".into(), properties: BTreeMap::new(), schema_registry_url: None };
        let credentials = Credentials(BTreeMap::from([("kafka".into(), cluster.secret().unwrap().expose().to_vec())]));
        KafkaConnectSourceFactory::new(Arc::new(credentials), Arc::clone(memory), Arc::new(FixtureDate), &FixtureDate, crate::transport::test_broker())
            .with_indexer("fixture".into(), Arc::new(Factory { opens: Arc::clone(opens) })).unwrap()
    }
    fn binding(credential: &str) -> SourceBinding {
        SourceBinding {
            owner: [1; 16], kind: "xtdb.kafka.connectsrc.proto.KafkaConnectSourceConfig".into(),
            settings: settings(Any { type_url: "fixture".into(), value: Vec::new() }), credential: CredentialRef::new(credential).unwrap(),
            rewound: false, bound_at: 1, snapshot_until: None,
        }
    }
    #[test]
    fn a_binding_names_a_registered_indexer_and_no_remote() {
        let factory = factory(&MemoryBudget::new(64 << 20), &Arc::new(AtomicUsize::new(0)));
        factory.validate(&settings(Any { type_url: "fixture".into(), value: Vec::new() })).unwrap();
        let unregistered = Any { type_url: "unregistered".into(), value: Vec::new() };
        assert_eq!(factory.validate(&settings(unregistered)).unwrap_err().code, "xtdb.kafka-connect-source/invalid-config");
        let docs = Any { type_url: DOCS_TYPE.into(), value: proto::DocsIndexerConfig { table: Some("docs".into()) }.encode_to_vec() };
        factory.validate(&settings(docs)).unwrap();
        let mut aliased = proto::KafkaConnectSourceConfig::decode(settings(Any { type_url: "fixture".into(), value: Vec::new() }).as_slice()).unwrap();
        aliased.remote = Some("kafka".into());
        assert_eq!(factory.validate(&aliased.encode_to_vec()).unwrap_err().code, "xtdb.kafka-connect-source/invalid-config");
    }
    #[tokio::test]
    async fn an_opened_driver_holds_its_charge_until_it_is_dropped() {
        let memory = MemoryBudget::new(64 << 20);
        let opens = Arc::new(AtomicUsize::new(0));
        let driver = factory(&memory, &opens).open(&binding("kafka")).await.unwrap();
        assert_eq!(opens.load(Ordering::SeqCst), 1);
        assert!(memory.used_bytes() > 0);
        drop(driver);
        assert_eq!(memory.used_bytes(), 0);
    }
    #[tokio::test]
    async fn a_binding_whose_credential_names_no_key_home_entry_does_not_open() {
        let memory = MemoryBudget::new(64 << 20);
        let opens = Arc::new(AtomicUsize::new(0));
        let refused = factory(&memory, &opens).open(&binding("absent")).await.err().expect("an absent credential opens nothing");
        assert_eq!(refused.code, "rtdb/source-credential");
        assert_eq!(opens.load(Ordering::SeqCst), 0);
        assert_eq!(memory.used_bytes(), 0);
    }
}
