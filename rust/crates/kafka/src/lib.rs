mod barrier;
pub mod config;
pub mod client;
mod driver;
mod erasure;
pub mod http_client;
mod sealed;
mod log_configuration;
mod tail;
pub mod tls;
mod topic_config;
mod trim;
mod warning_metrics;

pub use config::{KafkaClusterConfig, KafkaLogConfig, KafkaLogOptions, native_properties, parse_properties, producer_properties};
pub use driver::KafkaLogDriver;
pub use warning_metrics::KafkaWarningMetrics;
pub use sealed::KafkaGenerationAuthority;
pub use rtdb_storage::log::PrefixTrimResult;

use std::collections::BTreeMap;
use std::sync::{Arc, atomic::{AtomicBool, AtomicI64, Ordering}};
use async_trait::async_trait;
use bytes::Bytes;
use rtdb_columnar::MemoryBudget;
use rdkafka::{ClientConfig, Message, admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication}, client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer}, error::{KafkaError, RDKafkaErrorCode}, message::BorrowedMessage,
    metadata::{Metadata, MetadataPartition}};
use rtdb_storage::{Error, IoRegion, Result as StorageResult, log::{AppendReceipt, Log, LogMetadata, LogOffset, LogRecord, LogReplayTail, LogTail}, sealing::{ClassicKeyVault, KafkaFrameKeys, KAFKA_LOG_SEAL_OVERHEAD}};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use tokio::sync::{Semaphore, mpsc, oneshot};
use log_configuration::{ConfiguredLogClient, LogConfiguration, PreparedLogClient, Role};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KafkaWarning {
    AcknowledgementsOverridden { configured: String },
    IdempotenceDisabled,
    InsufficientReplicas { topic: String, replicas: usize, minimum_in_sync: i32 },
    UncleanElection { topic: String },
    ConfigurationUnavailable { topic: String },
}

pub trait KafkaObserver: Send + Sync { fn warning(&self, warning: KafkaWarning); }

struct Progress { observed_tip: AtomicI64, closed: AtomicBool }
impl Progress {
    fn new(tip: i64) -> Self { Self { observed_tip: AtomicI64::new(tip), closed: AtomicBool::new(false) } }
    fn check(&self) -> StorageResult<()> { if self.closed.load(Ordering::Acquire) { Err(Error::Closed("Kafka driver ended".into())) } else { Ok(()) } }
    fn advance(&self, offset: i64) { self.observed_tip.fetch_max(offset, Ordering::AcqRel); }
}

#[derive(Clone, Copy)]
enum AppendPurpose {
    Record,
    Barrier,
}

#[derive(Clone, Copy)]
enum ProducerRights {
    Writable,
    BarriersOnly,
}

impl ProducerRights {
    fn permits(self, purpose: AppendPurpose) -> bool {
        matches!(self, Self::Writable) || matches!(purpose, AppendPurpose::Barrier)
    }
}

enum Access {
    ReadOnly,
    Producer {
        queue: mpsc::Sender<driver::Queued>,
        bytes: Arc<Semaphore>,
        records: Arc<Semaphore>,
        rights: ProducerRights,
    },
}

#[derive(Clone, Copy)]
enum RecordKind {
    Source,
    OrderedSource,
    OrderedReplica,
    #[cfg(test)]
    MockReplica,
}

impl RecordKind {
    fn has_replica_references(self) -> bool {
        match self {
            Self::OrderedReplica => true,
            #[cfg(test)]
            Self::MockReplica => true,
            _ => false,
        }
    }

    fn requires_durable_topic(self) -> bool {
        matches!(self, Self::OrderedSource | Self::OrderedReplica)
    }

    fn producer_rights(self, read_only: bool) -> Option<ProducerRights> {
        if read_only {
            self.has_replica_references().then_some(ProducerRights::BarriersOnly)
        } else {
            Some(ProducerRights::Writable)
        }
    }
}

pub struct KafkaLog { configuration: LogConfiguration, options: KafkaLogOptions, progress: Arc<Progress>, access: Access, keys: Option<Arc<KafkaFrameKeys>>, generation: Option<Arc<sealed::GenerationSeal>>, topic_id: Option<[u8; 16]>, replica_references: bool, default_erasure: bool, memory: Arc<MemoryBudget> }
pub struct OpenedKafkaLog { pub log: Arc<KafkaLog>, pub driver: Option<KafkaLogDriver> }

enum LogSeal {
    Classic(ClassicKeyVault),
    Generation(KafkaGenerationAuthority),
}

struct ErasureTopic {
    owner: [u8; 16],
    expected: Option<[u8; 16]>,
}

impl KafkaLog {
    fn seal_overhead(&self) -> usize {
        self.generation.as_ref().map_or_else(
            || if self.keys.is_some() { KAFKA_LOG_SEAL_OVERHEAD } else { 0 },
            |generation| generation.overhead(),
        )
    }

    /// The owner must run the returned driver, then cancel and join it before releasing a writable log.
    /// TLS material is admitted against `memory` and remains charged until the last derived native client is destroyed.
    pub async fn open(cluster: &KafkaClusterConfig, options: KafkaLogOptions, observer: Arc<dyn KafkaObserver>, memory: Arc<MemoryBudget>) -> Result<OpenedKafkaLog> {
        Self::open_log(cluster, options, observer, memory, None, RecordKind::Source, None).await
    }

    pub async fn open_classic(cluster: &KafkaClusterConfig, options: KafkaLogOptions, observer: Arc<dyn KafkaObserver>, memory: Arc<MemoryBudget>, vault: ClassicKeyVault) -> Result<OpenedKafkaLog> {
        Self::open_ordered_source(cluster, options, observer, memory, vault).await
    }

    pub async fn open_classic_replica(cluster: &KafkaClusterConfig, options: KafkaLogOptions, observer: Arc<dyn KafkaObserver>, memory: Arc<MemoryBudget>, vault: ClassicKeyVault) -> Result<OpenedKafkaLog> {
        Self::open_ordered_replica(cluster, options, observer, memory, vault).await
    }

    /// Opens a chained replica log whose read-only handle can linearize through a barrier.
    /// A read-only replica runs the returned driver with barrier-only producer rights.
    pub async fn open_classic_replica_with_barriers(
        cluster: &KafkaClusterConfig,
        options: KafkaLogOptions,
        observer: Arc<dyn KafkaObserver>,
        memory: Arc<MemoryBudget>,
        vault: ClassicKeyVault,
    ) -> Result<OpenedKafkaLog> {
        Self::open_ordered_replica(cluster, options, observer, memory, vault).await
    }

    pub async fn open_ordered_source(
        cluster: &KafkaClusterConfig,
        options: KafkaLogOptions,
        observer: Arc<dyn KafkaObserver>,
        memory: Arc<MemoryBudget>,
        vault: ClassicKeyVault,
    ) -> Result<OpenedKafkaLog> {
        Self::open_log(
            cluster,
            options,
            observer,
            memory,
            Some(LogSeal::Classic(vault)),
            RecordKind::OrderedSource,
            None,
        )
        .await
    }

    pub async fn open_ordered_replica(
        cluster: &KafkaClusterConfig,
        options: KafkaLogOptions,
        observer: Arc<dyn KafkaObserver>,
        memory: Arc<MemoryBudget>,
        vault: ClassicKeyVault,
    ) -> Result<OpenedKafkaLog> {
        Self::open_log(
            cluster,
            options,
            observer,
            memory,
            Some(LogSeal::Classic(vault)),
            RecordKind::OrderedReplica,
            None,
        )
        .await
    }

    pub async fn open_generation_source(
        cluster: &KafkaClusterConfig, options: KafkaLogOptions, observer: Arc<dyn KafkaObserver>,
        memory: Arc<MemoryBudget>, authority: KafkaGenerationAuthority,
    ) -> Result<OpenedKafkaLog> {
        Self::open_log(cluster, options, observer, memory, Some(LogSeal::Generation(authority)), RecordKind::OrderedSource, None).await
    }

    pub async fn open_generation_replica(
        cluster: &KafkaClusterConfig, options: KafkaLogOptions, observer: Arc<dyn KafkaObserver>,
        memory: Arc<MemoryBudget>, authority: KafkaGenerationAuthority,
    ) -> Result<OpenedKafkaLog> {
        Self::open_log(cluster, options, observer, memory, Some(LogSeal::Generation(authority)), RecordKind::OrderedReplica, None).await
    }

    pub async fn open_classic_erasure(cluster: &KafkaClusterConfig, options: KafkaLogOptions, observer: Arc<dyn KafkaObserver>, memory: Arc<MemoryBudget>, vault: ClassicKeyVault, replica: bool, owner: [u8; 16], expected: Option<[u8; 16]>) -> Result<OpenedKafkaLog> {
        let kind = if replica { RecordKind::OrderedReplica } else { RecordKind::OrderedSource };
        Self::open_log(cluster, options, observer, memory, Some(LogSeal::Classic(vault)), kind, Some(ErasureTopic { owner, expected })).await
    }

    async fn open_log(
        cluster: &KafkaClusterConfig,
        mut options: KafkaLogOptions,
        observer: Arc<dyn KafkaObserver>,
        memory: Arc<MemoryBudget>,
        sealing: Option<LogSeal>,
        kind: RecordKind,
        erasure: Option<ErasureTopic>,
    ) -> Result<OpenedKafkaLog> {
        options.validate()?;
        if let Some(erasure) = &erasure {
            if options.read_only { return Err(erasure::incomplete_history()); }
            if erasure.expected.is_some() { options.auto_create_topic = false; }
        }
        if let Some(sealing) = &sealing {
            let overhead = match sealing {
                LogSeal::Classic(_) => KAFKA_LOG_SEAL_OVERHEAD,
                LogSeal::Generation(authority) => sealed::GenerationSeal::overhead_for(authority.keys.as_ref())?,
            };
            options.maximum_message_bytes = options.maximum_message_bytes.checked_add(overhead)
                .ok_or_else(|| Anomaly::incorrect("xtdb.kafka/invalid-config", "Sealed Kafka frame limit overflows"))?;
            options.validate()?;
            if options.read_only || matches!(sealing, LogSeal::Generation(_)) {
                options.auto_create_topic = false;
            }
        }
        let configuration = LogConfiguration::from_cluster(cluster, Arc::clone(&memory))?;
        let durable_topic = kind.requires_durable_topic();
        let producer_rights = kind.producer_rights(options.read_only);
        let validated_producer = if durable_topic && producer_rights.is_some() {
            let prepared = configuration.prepare(Role::Producer)?;
            topic_config::check_acknowledgements(
                &prepared.configuration,
                configuration.overridden_acks(),
            )?;
            Some(prepared)
        } else {
            None
        };
        let admin_config = configuration.prepare(Role::Admin)?;
        if admin_config.configuration.get("transactional.id").is_some() { return Err(Anomaly::incorrect("xtdb.kafka/invalid-config", "XTDB logs do not open Kafka producer transactions")); }
        let identity = ensure_topic(
            admin_config,
            &options,
            observer.as_ref(),
            sealing.is_some(),
            durable_topic,
        )
        .await?;
        let consumer = consumer(&configuration, &options).map_err(Anomaly::from)?;
        let (start, end) = consumer.fetch_watermarks(&options.topic, 0, options.request_timeout).map_err(|error| Anomaly::from(transport_error(&options.topic, error)))?;
        let topic_id = identity.map(|(topic, _)| topic);
        let replica_references = kind.has_replica_references();
        let (keys, generation) = match (sealing, identity) {
            (Some(LogSeal::Classic(vault)), Some((topic, created))) => {
                let enroll = created && start == 0 && end == 0;
                let keys = if let Some(erasure) = &erasure {
                    if erasure.expected.is_some_and(|expected| expected != topic) { return Err(erasure::incomplete_history()); }
                    vault.kafka_erasure_keys(topic, enroll, IoRegion::new(), erasure.owner, replica_references)?
                } else {
                    vault.kafka_log_keys(topic, enroll, IoRegion::new())?
                };
                (Some(keys), None)
            }
            (Some(LogSeal::Generation(authority)), Some((topic, _))) if authority.original_topic == topic => {
                let generation = sealed::GenerationSeal::new(authority, replica_references, Arc::clone(&memory))?;
                (None, Some(Arc::new(generation)))
            }
            (None, None) => (None, None),
            _ => return Err(Anomaly::fault("xtdb.kafka/topic-identity", "The broker did not bind the original log topic")),
        };
        let progress = Arc::new(Progress::new(end - 1));
        let (access, driver) = if let Some(rights) = producer_rights {
            if let Some(configured) = configuration.overridden_acks() { observer.warning(KafkaWarning::AcknowledgementsOverridden { configured: configured.into() }); }
            let prepared = match validated_producer {
                Some(prepared) => prepared,
                None => configuration.prepare(Role::Producer)?,
            };
            let producer = prepared.open(|configuration| {
                producer_config(&configuration, &options, observer.as_ref(), keys.is_some() || generation.is_some()).create_with_context(driver::DeliveryContext {
                    progress: Arc::clone(&progress), topic: options.topic.clone(), keys: keys.clone(),
                })
            })
                .map_err(|error| Anomaly::from(transport_error(&options.topic, error)))?;
            let (queue, receiver) = mpsc::channel(options.queue_capacity);
            let bytes = Arc::new(Semaphore::new(options.queued_bytes));
            let records = Arc::new(Semaphore::new(options.queue_capacity));
            let access = Access::Producer { queue, bytes: Arc::clone(&bytes), records: Arc::clone(&records), rights };
            (access, Some(KafkaLogDriver::new(producer, receiver, Arc::clone(&progress), options.clone(), bytes, records)))
        } else {
            (Access::ReadOnly, None)
        };
        let log = Arc::new(Self { configuration, options, progress, access, keys, generation, topic_id, replica_references, default_erasure: erasure.is_some(), memory });
        if log.default_erasure {
            let topic = topic_id.ok_or_else(erasure::incomplete_history)?;
            log.verified_watermarks(topic).await?;
        }
        Ok(OpenedKafkaLog { log, driver })
    }

    pub async fn settle_classic_prefix(&self) -> Result<bool> {
        if self.default_erasure { return Err(erasure::incomplete_history()); }
        let (Some(keys), Some(expected)) = (&self.keys, self.topic_id) else { return Ok(true); };
        let (low, _) = self.verified_watermarks(expected).await?;
        Ok(keys.retire_kafka_before(low).await?)
    }

    async fn verified_watermarks(&self, expected: [u8; 16]) -> Result<(i64, i64)> {
        let admin = self.configuration.prepare(Role::Admin)?.open(|configuration|
            configuration.create::<AdminClient<DefaultClientContext>>()
        ).map_err(|error| transport_error(&self.options.topic, error))?;
        let options = AdminOptions::new().request_timeout(Some(self.options.request_timeout));
        let topic = &self.options.topic;
        let before = admin.topic_id(topic, &options).await.map_err(|error| transport_error(topic, error))?;
        if before != expected {
            return Err(Anomaly::incorrect("xtdb.kafka/topic-identity", "The opened Kafka topic ownership changed"));
        }
        let consumer = consumer(&self.configuration, &self.options)?;
        let watermarks = consumer.fetch_watermarks(topic, 0, self.options.request_timeout).map_err(|error| transport_error(topic, error))?;
        let after = admin.topic_id(topic, &options).await.map_err(|error| transport_error(topic, error))?;
        if after != expected {
            return Err(Anomaly::incorrect("xtdb.kafka/topic-identity", "The Kafka floor belongs to another topic"));
        }
        if self.default_erasure && (watermarks.0 < 0 || watermarks.0 > watermarks.1
            || watermarks.1 - 1 < self.progress.observed_tip.load(Ordering::Acquire))
        {
            return Err(erasure::incomplete_history());
        }
        Ok(watermarks)
    }

    pub fn topic_id(&self) -> Option<[u8; 16]> {
        self.topic_id
    }
}

pub fn client_config(properties: &BTreeMap<String, String>) -> ClientConfig {
    let mut config = ClientConfig::new();
    for (key, value) in properties { config.set(key, value); }
    config
}

fn producer_config(configuration: &ClientConfig, options: &KafkaLogOptions, observer: &dyn KafkaObserver, sealed: bool) -> ClientConfig {
    if let Some(value) = configuration.get("acks").filter(|value| *value != "all" && *value != "-1") {
        observer.warning(KafkaWarning::AcknowledgementsOverridden { configured: value.into() });
    }
    let properties = configuration.config_map().iter().map(|(name, value)| (name.clone(), value.clone())).collect();
    let mut properties = producer_properties(&properties, options.pipelined);
    if sealed {
        properties.insert("enable.idempotence".into(), "true".into());
    }
    if properties.get("enable.idempotence").is_some_and(|value| value == "false") { observer.warning(KafkaWarning::IdempotenceDisabled); }
    properties.insert("queue.buffering.max.messages".into(), options.queue_capacity.to_string());
    properties.insert("queue.buffering.max.kbytes".into(), options.queued_bytes.div_ceil(1024).to_string());
    properties.entry("message.max.bytes".into()).or_insert_with(|| options.maximum_message_bytes.saturating_add(1024).to_string());
    let mut result = configuration.clone();
    result.extend(properties);
    result
}

fn consumer(configuration: &LogConfiguration, options: &KafkaLogOptions) -> StorageResult<ConfiguredLogClient<Arc<BaseConsumer>>> {
    let prepared = configuration.prepare(Role::Consumer).map_err(|error| Error::Remote { key: options.topic.clone(), message: error.to_string() })?;
    prepared.open(|mut config| {
        config.set("group.id", "rtdb-explicit-assignment").set("enable.auto.commit", "false").set("enable.auto.offset.store", "false")
            .set("allow.auto.create.topics", "false")
            .set("isolation.level", "read_committed").set("auto.offset.reset", "error").set("enable.partition.eof", "true")
            .set("queued.max.messages.kbytes", options.maximum_poll_bytes.div_ceil(1024).to_string())
            .set("fetch.message.max.bytes", options.maximum_message_bytes.saturating_add(1024).to_string())
            .set("receive.message.max.bytes", options.maximum_poll_bytes.saturating_add(1024 * 1024).to_string());
        config.create::<BaseConsumer>().map(Arc::new)
    }).map_err(|error| transport_error(&options.topic, error))
}

fn transport_error(topic: &str, error: KafkaError) -> Error {
    let message = match error {
        KafkaError::ClientConfig(_, _, key, _) => format!("Invalid or unsupported Kafka property '{key}'"),
        error => error.to_string(),
    };
    Error::Remote { key: topic.into(), message }
}

fn metadata(message: &BorrowedMessage<'_>, topic: &str) -> StorageResult<LogMetadata> {
    if message.partition() != 0 || message.offset() < 0 { return Err(Error::Remote { key: topic.into(), message: "Kafka record has an invalid partition or offset".into() }); }
    let millis = message.timestamp().to_millis().ok_or_else(|| Error::Remote { key: topic.into(), message: "Kafka record has no timestamp".into() })?;
    Ok(LogMetadata { offset: LogOffset(message.offset()), timestamp: Timestamp(millis.checked_mul(1000).ok_or_else(|| Error::Remote { key: topic.into(), message: "Kafka timestamp exceeds microsecond range".into() })?) })
}

async fn ensure_topic(
    configuration: PreparedLogClient,
    options: &KafkaLogOptions,
    observer: &dyn KafkaObserver,
    require_identity: bool,
    durable_topic: bool,
) -> Result<Option<([u8; 16], bool)>> {
    let admin = configuration.open(|mut config| {
        config.set("allow.auto.create.topics", "false");
        config.create::<AdminClient<DefaultClientContext>>()
    }).map_err(|error| Anomaly::from(transport_error(&options.topic, error)))?;
    let mut metadata = admin.inner().fetch_metadata(Some(&options.topic), options.request_timeout).map_err(|error| Anomaly::from(transport_error(&options.topic, error)))?;
    let missing = metadata.topics().iter().find(|topic| topic.name() == options.topic).is_none_or(|topic| topic.error().is_some_and(|error| RDKafkaErrorCode::from(error) == RDKafkaErrorCode::UnknownTopicOrPartition));
    let admin_options = AdminOptions::new().request_timeout(Some(options.request_timeout)).operation_timeout(Some(options.request_timeout));
    let mut created = false;
    if missing {
        if !options.auto_create_topic { return Err(Anomaly::incorrect("xtdb.kafka/missing-topic", format!("Kafka topic '{}' does not exist", options.topic))); }
        let topic = if durable_topic {
            topic_config::new_topic(&options.topic)
        } else {
            NewTopic::new(&options.topic, 1, TopicReplication::Fixed(1))
                .set("message.timestamp.type", "LogAppendTime")
        };
        let results = admin.create_topics([&topic], &admin_options).await.map_err(|error| Anomaly::from(transport_error(&options.topic, error)))?;
        for result in results {
            match result { Ok(_) => created = true, Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => (), Err((_, error)) => return Err(Anomaly::fault("xtdb.kafka/create-topic", error.to_string())) }
        }
        metadata = admin.inner().fetch_metadata(Some(&options.topic), options.request_timeout).map_err(|error| Anomaly::from(transport_error(&options.topic, error)))?;
    }
    let replicas = single_partition(&metadata, &options.topic)?.replicas().len();
    let identity = if require_identity {
        let request = AdminOptions::new().request_timeout(Some(options.request_timeout));
        let id = admin.topic_id(&options.topic, &request).await
            .map_err(|error| Anomaly::from(transport_error(&options.topic, error)))?;
        Some((id, created))
    } else {
        None
    };
    if durable_topic {
        let metadata = admin
            .inner()
            .fetch_metadata(Some(&options.topic), options.request_timeout)
            .map_err(|error| transport_error(&options.topic, error))?;
        let partition = single_partition(&metadata, &options.topic)?;
        topic_config::admit(
            &admin,
            &admin_options,
            &options.topic,
            partition.replicas(),
            partition.isr(),
        )
        .await?;
        let observed = admin
            .topic_id(&options.topic, &admin_options)
            .await
            .map_err(|error| transport_error(&options.topic, error))?;
        if identity.is_none_or(|(opened, _)| opened != observed) {
            return Err(Anomaly::incorrect(
                "xtdb.kafka/topic-identity",
                "The Kafka topic changed during durability validation",
            ));
        }
        return Ok(identity);
    }
    if replicas < 2 { return Ok(identity); }
    match admin.describe_configs([&ResourceSpecifier::Topic(&options.topic)], &admin_options).await {
        Ok(resources) => {
            for resource in resources {
                match resource {
                    Ok(resource) => {
                        if let Some(minimum) = resource.get("min.insync.replicas").and_then(|entry| entry.value.as_deref()).and_then(|value| value.parse::<i32>().ok()).filter(|minimum| *minimum < 2) {
                            observer.warning(KafkaWarning::InsufficientReplicas { topic: options.topic.clone(), replicas, minimum_in_sync: minimum });
                        }
                        if resource.get("unclean.leader.election.enable").and_then(|entry| entry.value.as_deref()) == Some("true") { observer.warning(KafkaWarning::UncleanElection { topic: options.topic.clone() }); }
                    }
                    Err(_) => observer.warning(KafkaWarning::ConfigurationUnavailable { topic: options.topic.clone() }),
                }
            }
        }
        Err(_) => observer.warning(KafkaWarning::ConfigurationUnavailable { topic: options.topic.clone() }),
    }
    Ok(identity)
}

fn single_partition<'a>(metadata: &'a Metadata, expected: &str) -> Result<&'a MetadataPartition> {
    let topic = metadata
        .topics()
        .iter()
        .find(|topic| topic.name() == expected)
        .ok_or_else(|| Anomaly::fault("xtdb.kafka/missing-topic", "Kafka topic is absent after creation"))?;
    if let Some(error) = topic.error() {
        return Err(Anomaly::fault(
            "xtdb.kafka/topic-metadata",
            format!("Kafka metadata error: {error:?}"),
        ));
    }
    match topic.partitions() {
        [partition] if partition.id() == 0 => Ok(partition),
        _ => Err(Anomaly::incorrect(
            "xtdb.kafka/invalid-topic",
            "An XTDB Kafka log requires exactly one partition",
        )),
    }
}

impl KafkaLog {
    async fn append_record(&self, payload: Bytes) -> StorageResult<AppendReceipt> {
        let (receipt, ()) = self.append_inspecting(AppendPurpose::Record, payload, |_| ()).await?;
        Ok(receipt)
    }

    async fn append_inspecting<R: Send>(
        &self,
        purpose: AppendPurpose,
        payload: Bytes,
        inspect: fn(&[u8]) -> R,
    ) -> StorageResult<(AppendReceipt, R)> {
        self.progress.check()?;
        let Access::Producer { queue, bytes, records, rights } = &self.access else {
            return Err(Error::ReadOnlyLog(self.options.topic.clone().into()));
        };
        if !rights.permits(purpose) {
            return Err(Error::ReadOnlyLog(self.options.topic.clone().into()));
        }
        let overhead = self.seal_overhead();
        let maximum = self.options.maximum_message_bytes - overhead;
        if payload.len() > maximum {
            return Err(Error::MessageTooLarge { size: payload.len(), maximum });
        }
        let count = (payload.len() + overhead).max(1).checked_mul(2)
            .and_then(|count| u32::try_from(count).ok())
            .ok_or_else(|| Error::MessageTooLarge { size: payload.len(), maximum })?;
        let byte_permit = Arc::clone(bytes).acquire_many_owned(count).await.map_err(|_| Error::Closed("Kafka allocation budget ended".into()))?;
        let record_permit = Arc::clone(records).acquire_owned().await.map_err(|_| Error::Closed("Kafka append capacity ended".into()))?;
        self.progress.check()?;
        let allocation = Arc::new((byte_permit, record_permit));
        let reference = self.replica_references.then(|| KafkaFrameKeys::replica_reference(&payload)).flatten();
        let payload = match (&self.keys, &self.generation) {
            (Some(keys), _) => IoRegion::retaining(allocation.clone(), keys.seal_kafka_record(payload)).await?,
            (_, Some(generation)) => IoRegion::retaining(allocation.clone(), generation.seal(payload, matches!(purpose, AppendPurpose::Barrier)))
                .await.map_err(|error| sealed_error(&self.options.topic, error))?,
            (None, None) => payload,
        };
        let evidence = inspect(&payload);
        self.progress.check()?;
        let (reply, durable) = oneshot::channel();
        let (accepted, acceptance) = oneshot::channel();
        queue.send(driver::Queued { payload, accepted, completion: Box::new(driver::Delivery { reply, reference, _allocation: allocation }) }).await.map_err(|_| Error::Closed("Kafka append driver ended".into()))?;
        acceptance.await.map_err(|_| Error::Closed("Kafka driver ended before fixing append order".into()))??;
        Ok((AppendReceipt::new(durable), evidence))
    }

    fn open_tail(&self, after: LogOffset) -> StorageResult<tail::KafkaTail> {
        tail::KafkaTail::new(consumer(&self.configuration, &self.options)?, self.options.clone(), Arc::clone(&self.progress), after, self.keys.clone(), self.generation.clone(), self.replica_references)
    }
}

fn sealed_error(topic: &str, error: Anomaly) -> Error {
    if error.code == "rtdb/erased-under-view" {
        return Error::ErasedUnderView;
    }
    match error.category {
        AnomalyCategory::Unavailable | AnomalyCategory::Busy | AnomalyCategory::Interrupted => Error::Remote { key: topic.into(), message: error.to_string() },
        _ => Error::Task(error.to_string()),
    }
}

#[async_trait]
impl rtdb_storage::log::SharedLog for KafkaLog {
    async fn append(&self, payload: Bytes, _: Timestamp) -> StorageResult<AppendReceipt> {
        self.append_record(payload).await
    }

    async fn enqueue_stored(&self, payload: Bytes, _: Timestamp) -> StorageResult<rtdb_storage::log::StoredAppendReceipt> {
        let (receipt, digest) = self.append_inspecting(
            AppendPurpose::Record,
            payload,
            rtdb_storage::log::stored_frame_digest,
        ).await?;
        Ok(rtdb_storage::log::StoredAppendReceipt::new(async move {
            let metadata = receipt.durable().await?;
            Ok(rtdb_storage::log::StoredAppend { metadata, digest })
        }))
    }

    async fn append_stored(&self, payload: Bytes, timestamp: Timestamp) -> Result<rtdb_storage::log::StoredAppend> {
        Ok(self.enqueue_stored(payload, timestamp).await?.durable().await?)
    }

    fn latest(&self) -> StorageResult<LogOffset> {
        self.progress.check()?;
        let consumer = consumer(&self.configuration, &self.options)?;
        let (_, end) = consumer.fetch_watermarks(&self.options.topic, 0, self.options.request_timeout).map_err(|error| transport_error(&self.options.topic, error))?;
        if end - 1 < self.progress.observed_tip.load(Ordering::Acquire) { return Err(Error::Remote { key: self.options.topic.clone(), message: "Kafka withdrew an observed log position".into() }); }
        self.progress.advance(end - 1);
        Ok(LogOffset(end - 1))
    }

    async fn read_after(&self, after: LogOffset) -> StorageResult<Box<dyn LogReplayTail>> {
        Ok(Box::new(self.open_tail(after)?))
    }

    async fn trim(
        &self,
        ledger: &rtdb_storage::reclaim::ledger::ReclamationLedger,
        writer: &rtdb_storage::reclaim::ledger::InstalledEpoch,
        through: rtdb_storage::log::CommittedLogTrim<'_>,
    ) -> Result<PrefixTrimResult> {
        use rtdb_storage::log::CommittedLogTrim;

        match through {
            CommittedLogTrim::Replica { original_log, floor } => {
                self.trim_replica_prefix(ledger, writer, original_log, floor).await
            }
            CommittedLogTrim::Source { original_log, source_epoch, floor } => {
                self.trim_source_prefix(ledger, writer, original_log, source_epoch, floor).await
            }
        }
    }

    async fn read_back_barrier(&self, barrier: rtdb_format::envelope::barrier::Barrier) -> Result<LogMetadata> {
        self.read_back_barrier_record(barrier).await
    }
}

#[async_trait]
impl Log for KafkaLog {
    fn checkpoint_key_retirement(&self) -> Option<&dyn rtdb_storage::log::CheckpointKeyRetirement> {
        self.native_prefix_custody().ok().map(|_| self as &dyn rtdb_storage::log::CheckpointKeyRetirement)
    }
    fn shared(&self) -> Option<&dyn rtdb_storage::log::SharedLog> { Some(self) }
    async fn range(&self, from: LogOffset, to: LogOffset) -> StorageResult<Box<dyn rtdb_storage::log::LogRange>> {
        if from.0 < 0 || to < from { return Err(Error::UnavailableLogRange { requested: from.0, first_retained: 0 }); }
        let mut options = self.options.clone();
        options.maximum_poll_records = 1;
        let consumer = consumer(&self.configuration, &options)?;
        let (low, high) = consumer.fetch_watermarks(&options.topic, 0, options.request_timeout).map_err(|error| transport_error(&options.topic, error))?;
        if from.0 < low { return Err(Error::UnavailableLogRange { requested: from.0, first_retained: low }); }
        let tail = tail::KafkaTail::new(consumer, options, Arc::clone(&self.progress), LogOffset(from.0.min(high) - 1), self.keys.clone(), self.generation.clone(), self.replica_references)?;
        let end = high.min(to.0);
        Ok(Box::new(tail::KafkaRange::new(tail, end, self.options.maximum_message_bytes, self.options.request_timeout)))
    }
    async fn enqueue(&self, payload: Bytes, _: Timestamp) -> StorageResult<AppendReceipt> {
        self.append_record(payload).await
    }

    fn latest(&self) -> StorageResult<LogOffset> { rtdb_storage::log::SharedLog::latest(self) }

    async fn retained_floor(&self) -> StorageResult<Option<LogOffset>> {
        self.progress.check()?;
        let consumer = consumer(&self.configuration, &self.options)?;
        let (low, _) = consumer.fetch_watermarks(&self.options.topic, 0, self.options.request_timeout)
            .map_err(|error| transport_error(&self.options.topic, error))?;
        let key_floor = self.keys.as_ref().map_or(Ok(0), |keys| keys.kafka_erasure_floor())?;
        Ok(Some(LogOffset(low.max(key_floor))))
    }

    async fn recovery_tail(&self, after: LogOffset) -> StorageResult<Option<Box<dyn LogTail>>> {
        self.tail(after).await.map(Some)
    }

    async fn tail(&self, after: LogOffset) -> StorageResult<Box<dyn LogTail>> {
        Ok(Box::new(self.open_tail(after)?))
    }

    async fn read_range(&self, from: LogOffset, to: LogOffset) -> StorageResult<Vec<LogRecord>> {
        if from.0 < 0 || to < from { return Err(Error::UnavailableLogRange { requested: from.0, first_retained: 0 }); }
        let after = LogOffset(from.0 - 1);
        let mut tail = self.open_tail(after)?;
        let end = tail.end()?.min(to.0);
        let mut result = Vec::new();
        let mut bytes = 0usize;
        while tail.next_offset() < end {
            let records = tail.poll(self.options.request_timeout).await?;
            if records.is_empty() { return Err(Error::Remote { key: self.options.topic.clone(), message: "Kafka range ended before its captured tip".into() }); }
            for record in records {
                if record.metadata.offset.0 >= end { return Ok(result); }
                bytes = bytes.checked_add(record.payload.len()).ok_or_else(|| Error::LogReadLimit { maximum_records: self.options.maximum_poll_records, maximum_payload_bytes: self.options.maximum_poll_bytes })?;
                if result.len() == self.options.maximum_poll_records || bytes > self.options.maximum_poll_bytes { return Err(Error::LogReadLimit { maximum_records: self.options.maximum_poll_records, maximum_payload_bytes: self.options.maximum_poll_bytes }); }
                result.push(record);
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod producer_rights_tests {
    use rdkafka::mocking::MockCluster;
    use rtdb_format::envelope::barrier::Barrier;
    use rtdb_storage::log::{Log, SharedLog};
    use rtdb_types::Term;
    use tokio_util::sync::CancellationToken;

    use super::*;

    struct Observer;

    impl KafkaObserver for Observer {
        fn warning(&self, _: KafkaWarning) {}
    }

    #[test]
    fn topic_config_ordered_source_and_replica_require_a_durable_topic() {
        assert!(RecordKind::OrderedSource.requires_durable_topic());
        assert!(RecordKind::OrderedReplica.requires_durable_topic());
        assert!(RecordKind::OrderedSource.producer_rights(true).is_none());
        assert!(matches!(
            RecordKind::OrderedReplica.producer_rights(true),
            Some(ProducerRights::BarriersOnly)
        ));
    }

    #[tokio::test]
    async fn topic_config_ordered_producers_refuse_weak_acks_before_opening_a_topic() {
        let mut cluster = KafkaClusterConfig::new("127.0.0.1:1");
        cluster.properties_map.insert("acks".into(), "1".into());
        for (kind, read_only) in [(RecordKind::OrderedSource, false), (RecordKind::OrderedReplica, true)] {
            let mut options = KafkaLogOptions::new("durability-check");
            options.read_only = read_only;
            options.request_timeout = std::time::Duration::from_millis(10);
            let opened = KafkaLog::open_log(
                &cluster,
                options,
                Arc::new(Observer),
                MemoryBudget::new(1 << 22),
                None,
                kind,
                None,
            )
            .await;
            assert_invalid_acks(opened);
        }
    }

    #[tokio::test]
    async fn topic_config_default_openers_refuse_weak_acks() {
        use std::{fs::Permissions, os::unix::fs::PermissionsExt};

        let mut cluster = KafkaClusterConfig::new("127.0.0.1:1");
        cluster.properties_map.insert("acks".into(), "1".into());
        let directory = tempfile::Builder::new().permissions(Permissions::from_mode(0o700))
            .tempdir().unwrap();
        let vault = ClassicKeyVault::open(directory.path()).unwrap();
        let mut options = KafkaLogOptions::new("durability-check");
        options.request_timeout = std::time::Duration::from_millis(10);
        let observer: Arc<dyn KafkaObserver> = Arc::new(Observer);
        let memory = MemoryBudget::new(1 << 22);
        let source = KafkaLog::open_classic(
            &cluster, options.clone(), Arc::clone(&observer), Arc::clone(&memory), vault.clone(),
        ).await;
        let mut replica_options = options.clone();
        replica_options.read_only = true;
        let barriers = KafkaLog::open_classic_replica_with_barriers(
            &cluster, replica_options.clone(), Arc::clone(&observer), Arc::clone(&memory), vault.clone(),
        ).await;
        let replica = KafkaLog::open_classic_replica(
            &cluster, replica_options, Arc::clone(&observer), Arc::clone(&memory), vault.clone(),
        ).await;
        for is_replica in [false, true] {
            let erasure = KafkaLog::open_classic_erasure(
                &cluster, options.clone(), Arc::clone(&observer), Arc::clone(&memory), vault.clone(),
                is_replica, [0x12; 16], None,
            ).await;
            assert_invalid_acks(erasure);
        }
        assert_invalid_acks(source);
        assert_invalid_acks(replica);
        assert_invalid_acks(barriers);
    }

    #[tokio::test]
    async fn topic_config_generation_openers_refuse_weak_acks() {
        let mut cluster = KafkaClusterConfig::new("127.0.0.1:1");
        cluster.properties_map.insert("acks".into(), "1".into());
        let mut options = KafkaLogOptions::new("durability-check");
        options.request_timeout = std::time::Duration::from_millis(10);
        let authority = || KafkaGenerationAuthority {
            keys: Arc::new(rtdb_crypt::LocalKeyService::default()),
            generation: rtdb_crypt::ServiceGeneration { domain: rtdb_types::kernel::DatabaseId([1; 32]), generation: 0 },
            original_topic: [2; 16],
        };
        let observer: Arc<dyn KafkaObserver> = Arc::new(Observer);
        let memory = MemoryBudget::new(1 << 22);
        let source = KafkaLog::open_generation_source(&cluster, options.clone(), Arc::clone(&observer), Arc::clone(&memory), authority()).await;
        options.read_only = true;
        let replica = KafkaLog::open_generation_replica(&cluster, options, observer, memory, authority()).await;
        assert_invalid_acks(source);
        assert_invalid_acks(replica);
    }

    fn assert_invalid_acks(opened: Result<OpenedKafkaLog>) {
        let error = opened.err().expect("weak producer acknowledgements must refuse opening");
        assert_eq!(error.code, "xtdb.kafka/invalid-config");
        assert_eq!(error.message.as_deref(), Some("RTDB requires Kafka producer acks=all"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn kafka_barrier_refuses_a_source_log_before_append() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("barrier-source", 1, 1).unwrap();
        let configuration = KafkaClusterConfig::new(cluster.bootstrap_servers());
        let mut options = KafkaLogOptions::new("barrier-source");
        options.auto_create_topic = false;
        let opened = KafkaLog::open(
            &configuration,
            options,
            Arc::new(Observer),
            MemoryBudget::new(64 << 20),
        )
        .await
        .unwrap();
        let cancellation = CancellationToken::new();
        let driver = tokio::spawn(opened.driver.unwrap().run(cancellation.clone()));
        let barrier = Barrier::new(Term(0), [3; 16]).unwrap();
        let error = opened.log.read_back_barrier(barrier).await.unwrap_err();
        assert_eq!(error.code, "rtdb.kafka/barrier-log-role");
        assert_eq!(SharedLog::latest(opened.log.as_ref()).unwrap(), LogOffset(-1));
        cancellation.cancel();
        driver.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn kafka_barrier_producer_refuses_ordinary_appends_on_a_read_only_replica() {
        assert!(RecordKind::Source.producer_rights(true).is_none());
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("barrier-follower", 1, 1).unwrap();
        let configuration = KafkaClusterConfig::new(cluster.bootstrap_servers());
        let mut options = KafkaLogOptions::new("barrier-follower");
        options.auto_create_topic = false;
        options.read_only = true;
        let opened = KafkaLog::open_log(
            &configuration,
            options,
            Arc::new(Observer),
            MemoryBudget::new(64 << 20),
            None,
            RecordKind::MockReplica,
            None,
        ).await.unwrap();
        assert!(matches!(
            opened.log.enqueue(Bytes::from_static(b"ordinary"), Timestamp(0)).await,
            Err(Error::ReadOnlyLog(_)),
        ));
        let cancellation = CancellationToken::new();
        let driver = tokio::spawn(opened.driver.unwrap().run(cancellation.clone()));
        let barrier = Barrier::new(Term(0), [3; 16]).unwrap();
        let read = opened.log.read_back_barrier(barrier).await.unwrap();
        assert_eq!(read.offset, LogOffset(0));
        cancellation.cancel();
        driver.await.unwrap().unwrap();
    }
}
