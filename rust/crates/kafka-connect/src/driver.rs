use std::{collections::BTreeMap, fmt, ops::Deref, sync::Arc, time::Duration};
use rdkafka::{Message, Offset, TopicPartitionList, client::ClientContext, consumer::{BaseConsumer, Consumer, ConsumerContext}, error::KafkaError, message::{Headers, Timestamp as KafkaTimestamp}, statistics::Statistics};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::source::{SourceCursor, SourcePosition};
use rtdb_tx::external_source::{IngestBatch, IngestPort, IngestRow, Ingested, SourceStart};
use {rtdb_budget::allocation::AllocationScope, rtdb_value::error::{Anomaly, Result}};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use super::{ConnectConfig, ConversionContext, Converter, DateEnvironment, PluginRegistry, RecordIndexer, SinkRecord, SourceConfig, error};
use rtdb_java_date::jvm_number::signed_integer;
use crate::cluster::KafkaClusterConfig;
use crate::transport::BrokerTransport;
mod native_account;

struct ConsumerConfiguration {
    client: rdkafka::ClientConfig,
    _providers: Option<AllocationScope>,
}

impl Deref for ConsumerConfiguration {
    type Target = rdkafka::ClientConfig;

    fn deref(&self) -> &Self::Target { &self.client }
}

impl fmt::Debug for ConsumerConfiguration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ConsumerConfiguration").finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct SourceOptions {
    pub partition: i32,
    pub maximum_record_bytes: usize,
    pub maximum_batch_bytes: usize,
    pub maximum_batch_records: usize,
    pub maximum_decoded_bytes: usize,
    pub poll_interval: Duration,
    pub request_timeout: Duration,
}
impl Default for SourceOptions {
    fn default() -> Self { Self { partition: 0, maximum_record_bytes: 1024 * 1024, maximum_batch_bytes: 8 * 1024 * 1024, maximum_batch_records: 500,
        maximum_decoded_bytes: 128 * 1024 * 1024, poll_interval: Duration::from_millis(10), request_timeout: Duration::from_secs(30) } }
}
impl SourceOptions {
    pub fn validate(&self) -> Result<()> {
        if self.partition < 0 || self.maximum_record_bytes == 0 || self.maximum_batch_bytes < self.maximum_record_bytes || self.maximum_batch_records == 0
            || self.maximum_decoded_bytes == 0 || self.poll_interval.is_zero() || self.request_timeout.is_zero() {
            return Err(error("invalid-config", "Kafka Connect source limits must be positive and fit a record"));
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct SourceStatus {
    pub connected: bool,
    pub records: u64,
    pub current_offset: Option<i64>,
    pub last_event_epoch_seconds: Option<i64>,
    pub last_commit_lag_seconds: Option<f64>,
    pub records_lag: Option<i64>,
}
impl Default for SourceStatus {
    fn default() -> Self { Self { connected: false, records: 0, current_offset: None, last_event_epoch_seconds: None, last_commit_lag_seconds: None, records_lag: None } }
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceIdentity { pub database: String, pub topic: String, pub partition: i32 }
pub trait SourceRegistration: Send {
    /// Records the retained batch's row count after successful indexing, including rows without timestamps.
    fn recorded(&self, count: u64);
    /// Records a retained record's timestamp lag after its indexer call succeeds.
    /// The value is a signed millisecond timestamp difference divided by 1000; callbacks must not panic or retain record payloads.
    fn committed(&self, lag_seconds: f64);
}
pub trait SourceObserver: Send + Sync {
    /// Registers a caller-readable status monitor; dropping the returned guard removes the registration.
    /// Registration must not spawn tasks that outlive the guard.
    fn register(&self, identity: &SourceIdentity, status: watch::Receiver<SourceStatus>) -> Result<Box<dyn SourceRegistration>>;
}
struct SourceProgress(watch::Sender<SourceStatus>);
struct SourceContext { progress: Arc<SourceProgress>, topic: String, partition: i32 }
impl ClientContext for SourceContext {
    fn stats(&self, statistics: Statistics) {
        let lag = statistics.topics.get(&self.topic).and_then(|topic| topic.partitions.get(&self.partition))
            .filter(|partition| partition.app_offset >= 0 && partition.hi_offset >= partition.app_offset).map(|partition| partition.hi_offset - partition.app_offset);
        self.progress.0.send_modify(|state| state.records_lag = lag);
    }
}
impl ConsumerContext for SourceContext {}
struct ConnectionGuard(Arc<SourceProgress>);
impl Drop for ConnectionGuard { fn drop(&mut self) { self.0.0.send_modify(|state| state.connected = false); } }
pub struct SourceDriver {
    cluster: KafkaClusterConfig,
    source: SourceConfig,
    config: ConnectConfig,
    options: SourceOptions,
    plugins: PluginRegistry,
    indexer: Box<dyn RecordIndexer>,
    memory: Arc<MemoryBudget>,
    environment: Arc<DateEnvironment>,
    progress: Arc<SourceProgress>,
    metrics: Option<(SourceIdentity, Arc<dyn SourceObserver>)>,
}
impl SourceDriver {
    /// The assignment owner must await `run`; all converter, consumer, and transform state ends with that future.
    pub fn new(cluster: KafkaClusterConfig, source: SourceConfig, options: SourceOptions, plugins: PluginRegistry, indexer: Box<dyn RecordIndexer>, memory: Arc<MemoryBudget>, environment: Arc<DateEnvironment>) -> Result<Self> {
        options.validate()?;
        let config = source.validate()?;
        Ok(Self { cluster, source, config, options, plugins, indexer, memory, environment, progress: Arc::new(SourceProgress(watch::channel(SourceStatus::default()).0)), metrics: None })
    }
    pub fn with_observer(mut self, database: String, observer: Arc<dyn SourceObserver>) -> Self {
        self.metrics = Some((SourceIdentity { database, topic: self.source.topic.clone(), partition: self.options.partition }, observer)); self
    }
    pub fn subscribe(&self) -> watch::Receiver<SourceStatus> { self.progress.0.subscribe() }
    pub(crate) struct OffsetWatch {
    consumer: Arc<BaseConsumer>,
    _configuration: ConsumerConfiguration,
    topic: String,
    partition: i32,
    timeout: Duration,
}

impl OffsetWatch {
    pub(crate) fn open(
        broker: BrokerTransport, cluster: KafkaClusterConfig, topic: String, mut options: SourceOptions,
        memory: Arc<MemoryBudget>, group: String,
    ) -> Result<Self> {
        let mut configuration = consumer_configuration(broker, &cluster, &memory, &mut options)?;
        configuration.client.set("group.id", group).set("auto.offset.reset", "latest");
        let consumer: BaseConsumer = configuration.create().map_err(transport)?;
        consumer.subscribe(&[&topic]).map_err(transport)?;
        Ok(Self { consumer: Arc::new(consumer), _configuration: configuration,
            topic, partition: options.partition, timeout: options.request_timeout })
    }
}

#[async_trait::async_trait]
impl rtdb_tx::external_source::SourceWatch for OffsetWatch {
    async fn sample(&mut self, _: u64) -> Result<u64> {
        let (consumer, topic, partition, timeout) = (Arc::clone(&self.consumer), self.topic.clone(), self.partition, self.timeout);
        tokio::task::spawn_blocking(move || {
            let _event = consumer.poll(Duration::ZERO);
            let (low, high) = consumer.fetch_watermarks(&topic, partition, timeout).map_err(transport)?;
            Ok(if high > low { u64::try_from(high).map_err(|cause| error("watermarks", cause))? } else { 0 })
        }).await.map_err(|cause| Anomaly::fault("xtdb.kafka-connect-source/watermarks", cause.to_string()))?
    }
}

fn consumer_configuration(&mut self) -> Result<ConsumerConfiguration> {
        consumer_configuration(self.plugins.broker()?, &self.cluster, &self.memory, &mut self.options)
    }
    /// Reads the partition from `start`, a batch at a time, and hands each batch to `port` before reading the next, so
    /// the batches commit in offset order.
    async fn ingest(&mut self, start: SourceStart, port: &dyn IngestPort, converters: &mut Converters, plugin_charge: &Arc<MemoryReservation>) -> Result<()> {
        let registration = self.metrics.as_ref().map(|(identity, observer)| observer.register(identity, self.subscribe())).transpose()?;
        let configuration = self.consumer_configuration()?;
        let consumer: BaseConsumer<SourceContext> = configuration.create_with_context(SourceContext { progress: Arc::clone(&self.progress), topic: self.source.topic.clone(), partition: self.options.partition }).map_err(transport)?;
        let (low, high) = consumer.fetch_watermarks(&self.source.topic, self.options.partition, self.options.request_timeout).map_err(transport)?;
        let next = resume_offset(start.cursor.as_ref(), self.options.partition, low)?;
        if next < low || next > high { return Err(error("offset-out-of-range", format!("Resume offset {next} is outside retained range [{low}, {high}]"))); }
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition_offset(&self.source.topic, self.options.partition, Offset::Offset(next)).map_err(transport)?;
        consumer.assign(&assignment).map_err(transport)?;
        let mut chain = self.plugins.chain_with_environment(&self.config, Arc::clone(&self.environment))?;
        self.progress.0.send_modify(|state| state.connected = true);
        let _connected = ConnectionGuard(Arc::clone(&self.progress));
        let raw_bound = self.options.maximum_batch_bytes.checked_add(self.options.maximum_batch_records.checked_mul(1024).ok_or_else(overflow)?).ok_or_else(overflow)?;
        loop {
            let raw_charge = self.memory.reserve(raw_bound)?;
            let mut raw = Vec::new(); let mut bytes = 0usize;
            while raw.len() < self.options.maximum_batch_records && bytes.saturating_add(self.options.maximum_record_bytes) <= self.options.maximum_batch_bytes {
                match consumer.poll(Duration::ZERO) {
                    Some(Ok(message)) => {
                        if message.topic() != self.source.topic || message.partition() != self.options.partition { return Err(error("wrong-partition", "Consumer returned an unassigned partition")); }
                        let headers = message.headers();
                        let size = message.key().map_or(0, <[u8]>::len).saturating_add(message.payload().map_or(0, <[u8]>::len))
                            .saturating_add(headers.map_or(0, |headers| headers.iter().map(|header| header.key.len().saturating_add(header.value.map_or(0, <[u8]>::len)).saturating_add(128)).sum::<usize>()));
                        if size > self.options.maximum_record_bytes { return Err(error("record-too-large", "Kafka Connect record exceeds its allocation limit")); }
                        bytes += size;
                        raw.push(RawRecord { offset: message.offset(), timestamp: kafka_timestamp(message.timestamp()),
                            key: message.key().map(<[u8]>::to_vec), value: message.payload().map(<[u8]>::to_vec), headers: headers.map_or(Vec::new(), |headers| headers.iter().map(|header| (header.key.into(), header.value.map(<[u8]>::to_vec))).collect()) });
                    }
                    Some(Err(KafkaError::PartitionEOF(_))) | None => break,
                    Some(Err(cause)) => return Err(transport(cause)),
                }
            }
            let Some(last_offset) = raw.last().map(|record| record.offset) else {
                drop(raw_charge); tokio::time::sleep(self.options.poll_interval).await; continue;
            };
            let decoded_bound = bytes.checked_mul(512).and_then(|bytes| bytes.checked_add(raw.len().checked_mul(65_536)?)).ok_or_else(overflow)?;
            if decoded_bound > self.options.maximum_decoded_bytes { return Err(error("batch-too-large", "Decoded Kafka Connect batch exceeds its allocation limit")); }
            let end = last_offset.checked_add(1).ok_or_else(|| error("offset-exhausted", "Kafka offset exhausted"))?;
            let mut records = Vec::new();
            for raw in raw {
                let offset = raw.offset;
                let mut context = ConversionContext::with_limit(Arc::clone(&self.memory), self.options.maximum_decoded_bytes);
                context.retain(Arc::clone(plugin_charge))?;
                let mut record = SinkRecord::new(self.source.topic.clone(), self.options.partition, raw.offset,
                    converters.key.decode(&self.source.topic, raw.key.as_deref(), &mut context).await?, converters.value.decode(&self.source.topic, raw.value.as_deref(), &mut context).await?);
                record.timestamp_millis = raw.timestamp;
                record.headers = raw.headers.into_iter().map(|(name, bytes)| {
                    context.reserve(bytes.as_ref().map_or(0, Vec::len).checked_mul(512).and_then(|size| size.checked_add(4096)).ok_or_else(overflow)?)?;
                    Ok((name, super::header::decode_with_environment(bytes.as_deref(), &self.environment)?))
                }).collect::<Result<_>>()?;
                record.reservations = context.into_charges();
                if let Some(record) = chain.apply(record)? { records.push((offset, record)); }
            }
            let retained = records.iter().try_fold(0usize, |size, (_, record)| size.checked_add(record.retained_bytes()?).ok_or_else(overflow))?;
            if retained > self.options.maximum_decoded_bytes { return Err(error("batch-too-large", "Converted records exceed their retained allocation limit")); }
            drop(raw_charge);
            let count = records.len() as u64;
            let last_timestamp = records.last().and_then(|(_, record)| record.timestamp_millis).filter(|timestamp| *timestamp > 0);
            let timestamp_charge = self.memory.reserve(records.len().checked_mul(std::mem::size_of::<i64>()).and_then(|bytes| bytes.checked_add(64)).ok_or_else(overflow)?)?;
            let mut timestamps = Vec::with_capacity(records.len());
            timestamps.extend(records.iter().filter_map(|(_, record)| record.timestamp_millis).filter(|timestamp| *timestamp > 0));
            let mut rows = Vec::new();
            for (offset, record) in &mut records {
                let position = SourcePosition::Offset { partition: self.options.partition, offset: *offset };
                rows.extend(self.indexer.index(record)?.into_iter().map(|write| IngestRow { position, write }));
            }
            let end = SourceCursor::Partitions(BTreeMap::from([(self.options.partition, end)]));
            let ingested = port.ingest(IngestBatch { bound_at: start.bound_at, rows, end }).await?;
            drop(records);
            let now_ms = chrono::Utc::now().timestamp_millis();
            if let (Some(registration), Ingested::Committed { .. }) = (&registration, &ingested) {
                registration.recorded(count);
                for timestamp in &timestamps { registration.committed(now_ms.wrapping_sub(*timestamp) as f64 / 1000.0); }
            }
            self.progress.0.send_modify(|state| {
                state.records = state.records.saturating_add(count); state.current_offset = Some(last_offset);
                if let Some(timestamp) = last_timestamp { state.last_event_epoch_seconds = Some(timestamp / 1000); state.last_commit_lag_seconds = Some(now_ms.wrapping_sub(timestamp) as f64 / 1000.0); }
            });
            drop(timestamp_charge);
        }
    }
}
#[async_trait::async_trait]
impl rtdb_tx::external_source::SourceDriver for SourceDriver {
    /// Reads the partition from `start` until `cancellation` fires, handing each batch to `port`; offsets are never
    /// committed to Kafka, since the cursor the writer folds is where a binding resumes.
    async fn run(self: Box<Self>, start: SourceStart, port: Arc<dyn IngestPort>, cancellation: CancellationToken) -> Result<()> {
        let mut this = *self;
        if cancellation.is_cancelled() { return Ok(()); }
        let configuration_bytes = this.source.connect_config.iter().try_fold(0usize, |size, (key, value)| size.checked_add(key.len()).and_then(|size| size.checked_add(value.len())).ok_or_else(overflow))?;
        let plugin_charge = this.memory.reserve(configuration_bytes.checked_mul(512).and_then(|size| size.checked_add(65_536)).ok_or_else(overflow)?)?;
        let mut converters = Converters::open(&this.plugins, &this.config).await?;
        let result = {
            let work = this.ingest(start, port.as_ref(), &mut converters, &plugin_charge);
            tokio::pin!(work);
            tokio::select! { result = &mut work => result, _ = cancellation.cancelled() => Ok(()) }
        };
        after_close(result, converters.close().await)
    }
}

/// The offset a binding reads the partition from: its cursor's, or the low watermark when the cursor holds none.
pub fn resume_offset(cursor: Option<&SourceCursor>, partition: i32, low: i64) -> Result<i64> {
    match cursor {
        None => Ok(low),
        Some(SourceCursor::Partitions(next)) => Ok(next.get(&partition).copied().unwrap_or(low)),
        Some(_) => Err(error("invalid-cursor", "A Kafka Connect source resumes from partition offsets")),
    }
}

/// The source partition's low and high watermarks, read from the broker's offsets alone.
pub async fn watermarks(broker: BrokerTransport, cluster: &KafkaClusterConfig, source: &SourceConfig, options: &SourceOptions, memory: &Arc<MemoryBudget>) -> Result<(i64, i64)> {
    let (cluster, topic, mut options, memory) = (cluster.clone(), source.topic.clone(), options.clone(), Arc::clone(memory));
    tokio::task::spawn_blocking(move || {
        let configuration = consumer_configuration(broker, &cluster, &memory, &mut options)?;
        let consumer: BaseConsumer = configuration.create().map_err(transport)?;
        consumer.fetch_watermarks(&topic, options.partition, options.request_timeout).map_err(transport)
    }).await.map_err(|cause| Anomaly::fault("xtdb.kafka-connect-source/watermarks", cause.to_string()))?
}

fn consumer_configuration(broker: BrokerTransport, cluster: &KafkaClusterConfig, memory: &Arc<MemoryBudget>, options: &mut SourceOptions) -> Result<ConsumerConfiguration> {
    let (mut properties, allocation) = (broker.source_properties)(&cluster.bootstrap_servers, &cluster.properties_map, cluster.properties_file.as_deref(), memory)?;
    if let Some(maximum) = properties.remove("max.poll.records") {
        let maximum = signed_integer(&maximum).and_then(|value| i32::try_from(value).ok()).filter(|value| *value > 0)
            .ok_or_else(|| error("invalid-config", "max.poll.records must be a positive signed integer"))?;
        options.maximum_batch_records = (maximum as usize).min(options.maximum_batch_records);
    }
    let reset = properties.entry("auto.offset.reset".into()).or_insert_with(|| "error".into());
    if reset == "none" { *reset = "error".into(); }
    properties.insert("enable.auto.commit".into(), "false".into());
    properties.insert("enable.auto.offset.store".into(), "false".into());
    properties.insert("enable.partition.eof".into(), "true".into());
    properties.entry("statistics.interval.ms".into()).or_insert_with(|| "1000".into());
    properties.entry("group.id".into()).or_insert_with(|| "rtdb-kafka-connect-explicit-assignment".into());
    properties.insert("queued.max.messages.kbytes".into(), options.maximum_batch_bytes.div_ceil(1024).to_string());
    properties.insert("fetch.message.max.bytes".into(), options.maximum_record_bytes.to_string());
    if let Some(scope) = allocation.as_ref() {
        let bound = properties.iter().try_fold(4096usize, |bytes, (name, value)| {
            bytes.checked_add(name.len())?.checked_add(value.len())?.checked_add(256)
        }).and_then(|bytes| bytes.checked_mul(8)).ok_or_else(overflow)?;
        scope.reserve(bound)?;
    }
    let mut client = (broker.consumer)(&properties, memory)?;
    native_account::install(&mut client, memory)?;
    Ok(ConsumerConfiguration { client, _providers: allocation })
}

struct Converters { key: Box<dyn Converter>, value: Box<dyn Converter> }
impl Converters {
    async fn open(plugins: &PluginRegistry, config: &ConnectConfig) -> Result<Self> {
        let mut key = plugins.converter(&config.key, true)?;
        match plugins.converter(&config.value, false) {
            Ok(value) => Ok(Self { key, value }),
            Err(error) => after_close(Err(error), key.close().await),
        }
    }
    async fn close(mut self) -> Result<()> {
        let value = self.value.close().await;
        after_close(value, self.key.close().await)
    }
}
fn after_close<T>(result: Result<T>, close: Result<()>) -> Result<T> {
    match (result, close) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(error), Err(close)) => Err(error.with_context("converter-close-error", close.to_string().into())),
    }
}
struct RawRecord { offset: i64, timestamp: Option<i64>, key: Option<Vec<u8>>, value: Option<Vec<u8>>, headers: Vec<(String, Option<Vec<u8>>)> }
fn kafka_timestamp(timestamp: KafkaTimestamp) -> Option<i64> {
    match timestamp { KafkaTimestamp::NotAvailable => None, KafkaTimestamp::CreateTime(value) | KafkaTimestamp::LogAppendTime(value) => Some(value) }
}
fn transport(cause: impl std::fmt::Display) -> Anomaly { Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "xtdb.kafka-connect-source/kafka", cause.to_string()) }
fn overflow() -> Anomaly { error("allocation-overflow", "Kafka Connect allocation size overflow") }

#[cfg(test)]
mod client_tests;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn an_unavailable_kafka_timestamp_leaves_the_record_without_one() {
        assert_eq!(kafka_timestamp(KafkaTimestamp::NotAvailable), None);
        assert_eq!(kafka_timestamp(KafkaTimestamp::CreateTime(123)), Some(123));
        assert_eq!(kafka_timestamp(KafkaTimestamp::LogAppendTime(456)), Some(456));
    }

    #[test]
    fn a_source_resumes_at_its_partition_cursor_and_otherwise_at_the_low_watermark() {
        assert_eq!(resume_offset(None, 0, 4).unwrap(), 4);
        let cursor = SourceCursor::Partitions(BTreeMap::from([(0, 9)]));
        assert_eq!(resume_offset(Some(&cursor), 0, 4).unwrap(), 9);
        assert_eq!(resume_offset(Some(&cursor), 1, 4).unwrap(), 4);
        let pg = SourceCursor::Pg(rtdb_format::source::PgPosition::Stream { lsn: 1 });
        assert!(resume_offset(Some(&pg), 0, 4).unwrap_err().code.ends_with("invalid-cursor"));
    }
}

#[cfg(test)]
mod converter_lifetime_tests {
    use super::*;
    use std::{collections::BTreeMap, sync::Mutex};
    use super::super::{ConnectData, ConverterFactory};

    struct Factory { events: Arc<Mutex<Vec<String>>>, fail_value_open: bool, fail_value_close: bool }
    struct Opened { events: Arc<Mutex<Vec<String>>>, role: &'static str, fail_close: bool }
    impl ConverterFactory for Factory {
        fn open(&self, _: &BTreeMap<String, String>, is_key: bool) -> Result<Box<dyn Converter>> {
            if !is_key && self.fail_value_open { return Err(error("value-open", "value open failed")); }
            Ok(Box::new(Opened { events: Arc::clone(&self.events), role: if is_key { "key" } else { "value" }, fail_close: !is_key && self.fail_value_close }))
        }
    }
    #[async_trait::async_trait]
    impl Converter for Opened {
        async fn decode(&mut self, _: &str, _: Option<&[u8]>, _: &mut ConversionContext) -> Result<ConnectData> { Ok(ConnectData::null()) }
        async fn close(&mut self) -> Result<()> {
            tokio::task::yield_now().await;
            self.events.lock().unwrap().push(self.role.into());
            if self.fail_close { Err(error("value-close", "value close failed")) } else { Ok(()) }
        }
    }
    fn config() -> ConnectConfig {
        ConnectConfig::parse(&BTreeMap::from([("key.converter".into(), "owned".into()), ("value.converter".into(), "owned".into())])).unwrap()
    }
    #[tokio::test]
    async fn failed_value_open_awaits_the_already_opened_key_close() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let plugins = PluginRegistry::default().with_converter("owned".into(), Arc::new(Factory { events: Arc::clone(&events), fail_value_open: true, fail_value_close: false })).unwrap();
        let result = Converters::open(&plugins, &config()).await;
        assert!(matches!(result, Err(error) if error.code.ends_with("value-open")));
        assert_eq!(*events.lock().unwrap(), ["key"]);
    }
    #[tokio::test]
    async fn both_converters_close_after_an_error_and_the_decode_error_remains_primary() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let plugins = PluginRegistry::default().with_converter("owned".into(), Arc::new(Factory { events: Arc::clone(&events), fail_value_open: false, fail_value_close: true })).unwrap();
        let converters = Converters::open(&plugins, &config()).await.unwrap();
        let result: Result<()> = after_close(Err(error("decode", "decode failed")), converters.close().await);
        assert!(result.unwrap_err().code.ends_with("decode"));
        assert_eq!(*events.lock().unwrap(), ["value", "key"]);
    }
}
