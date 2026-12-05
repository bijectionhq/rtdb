use std::{collections::BTreeMap, sync::{Arc, Mutex}, time::Duration};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList, consumer::{BaseConsumer, Consumer}, message::Headers, mocking::MockCluster,
    producer::{FutureProducer, FutureRecord}};
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::source::{SourceCursor, SourcePosition};
use rtdb_tx::external_source::{IngestBatch, IngestPort, Ingested, SourceDriver as _, SourceStart, SourceWrite};
use rtdb_kafka_connect::cluster::KafkaClusterConfig;
use rtdb_kafka_connect::{DateEnvironment, DateEnvironmentInput, DocsIndexer, SourceConfig, SourceDriver, SourceOptions, watermarks};
use rtdb_value::id::{EntityId, TableRef};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct RecordingPort { batches: Mutex<Vec<IngestBatch>> }

#[async_trait::async_trait]
impl IngestPort for RecordingPort {
    async fn ingest(&self, batch: IngestBatch) -> rtdb_value::error::Result<Ingested> {
        let cursor = batch.end.clone();
        self.batches.lock().unwrap().push(batch);
        Ok(Ingested::AlreadyIngested { cursor })
    }

    async fn restart(&self, _: u64, _: Option<SourceCursor>) -> rtdb_value::error::Result<SourceStart> {
        panic!("a Kafka source does not restart its binding")
    }
}

impl RecordingPort {
    fn written(&self) -> Vec<(SourcePosition, EntityId)> {
        self.batches.lock().unwrap().iter().flat_map(|batch| batch.rows.iter().map(|row| match &row.write {
            SourceWrite::Put { id, .. } | SourceWrite::Delete { id, .. } => (row.position, id.clone()),
        })).collect()
    }

    fn end(&self) -> Option<SourceCursor> { self.batches.lock().unwrap().last().map(|batch| batch.end.clone()) }
}

fn partition(offset: i64) -> SourceCursor { SourceCursor::Partitions(BTreeMap::from([(0, offset)])) }

const SCHEMA: &str = r#"{"type":"record","name":"Event","fields":[{"name":"name","type":"string"}]}"#;
const GOOD_ID: u8 = 7;
const GUARDED_ID: u8 = 8;

async fn schema_registry() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") { let mut byte = [0]; stream.read_exact(&mut byte).await.unwrap(); header.push(byte[0]); }
            let header = String::from_utf8(header).unwrap();
            let length = header.lines().find_map(|line| line.to_ascii_lowercase().strip_prefix("content-length:").map(|value| value.trim().parse::<usize>().unwrap())).unwrap_or(0);
            let mut payload = vec![0; length]; stream.read_exact(&mut payload).await.unwrap();
            let guarded = json!({"domainRules":[{"name":"guard","type":"missing","onFailure":"DLQ"}]});
            let body = if header.starts_with(&format!("GET /schemas/ids/{GOOD_ID} ")) { json!({"schema":SCHEMA}) }
                else if header.starts_with(&format!("GET /schemas/ids/{GUARDED_ID} ")) { json!({"schema":SCHEMA,"ruleSet":guarded}) }
                else if header.starts_with("POST /subjects/") && String::from_utf8_lossy(&payload).contains("guard") { json!({"id":GUARDED_ID,"version":2}) }
                else if header.starts_with("POST /subjects/") { json!({"id":GOOD_ID,"version":1}) }
                else { panic!("unexpected registry request {header}") }.to_string();
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    format!("http://{address}")
}

fn avro(schema: u8, name: &str) -> Vec<u8> {
    let mut frame = vec![0, 0, 0, 0, schema, (name.len() as u8) << 1];
    frame.extend_from_slice(name.as_bytes());
    frame
}

async fn wait_for(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async { while !predicate() { tokio::time::sleep(Duration::from_millis(10)).await; } }).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_avro_records_become_documents_and_a_rule_failure_reaches_the_dlq() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    cluster.create_topic("failures", 1, 1).unwrap();
    let producer: FutureProducer = ClientConfig::new().set("bootstrap.servers", cluster.bootstrap_servers()).create().unwrap();
    for (key, name) in [("doc-1", "alpha"), ("doc-2", "beta")] {
        producer.send(FutureRecord::to("events").partition(0).key(key).payload(&avro(GOOD_ID, name)), Duration::from_secs(5)).await.unwrap();
    }

    let memory = MemoryBudget::new(1 << 30);
    let registry = schema_registry().await;
    let source = SourceConfig { topic: "events".into(), indexer: prost_types::Any { type_url: "test/docs".into(), value: vec![] },
        connect_config: BTreeMap::from([
            ("key.converter".into(), "org.apache.kafka.connect.storage.StringConverter".into()),
            ("value.converter".into(), "io.confluent.connect.avro.AvroConverter".into()),
            ("value.converter.schema.registry.url".into(), registry),
            ("value.converter.bootstrap.servers".into(), cluster.bootstrap_servers()),
            ("value.converter.dlq.topic".into(), "failures".into()),
            ("value.converter.buffer.memory".into(), (1 << 20).to_string()),
        ]) };
    let environment = DateEnvironment::from_inputs(DateEnvironmentInput {
        language: "en".into(), script: String::new(), region: "US".into(), variant: String::new(), unicode: BTreeMap::new(), timezone: "UTC".into(),
        initialized_at: 1_600_000_000_000, observed_at: 1_600_000_000_000, constructed_at: 1_600_000_000_000,
    }, &memory).unwrap();
    let table = TableRef::new("public", "events");
    let source = SourceDriver::new(KafkaClusterConfig::new(cluster.bootstrap_servers()), source, SourceOptions::default(), rtdb_testkit::kafka_connect::plugins(),
        Box::new(DocsIndexer::new(table.clone())), Arc::clone(&memory), environment).unwrap();
    let cancellation = CancellationToken::new();
    let port = Arc::new(RecordingPort::default());
    let source_job = tokio::spawn(Box::new(source).run(SourceStart { bound_at: 3, cursor: None }, port.clone(), cancellation.clone()));

    wait_for(|| port.end() == Some(partition(2))).await;
    assert_eq!(port.written(), [
        (SourcePosition::Offset { partition: 0, offset: 0 }, EntityId::String("doc-1".into())),
        (SourcePosition::Offset { partition: 0, offset: 1 }, EntityId::String("doc-2".into())),
    ]);
    assert!(port.batches.lock().unwrap().iter().all(|batch| batch.bound_at == 3));

    let rejected = avro(GUARDED_ID, "gamma");
    producer.send(FutureRecord::to("events").partition(0).key("doc-3").payload(&rejected), Duration::from_secs(5)).await.unwrap();
    let failure = tokio::time::timeout(Duration::from_secs(20), source_job).await.unwrap().unwrap().unwrap_err();
    assert!(failure.to_string().contains("Rule failed: guard"), "{failure}");
    assert_eq!(port.end(), Some(partition(2)), "the failed record's batch is not ingested");

    let consumer: BaseConsumer = ClientConfig::new().set("bootstrap.servers", cluster.bootstrap_servers()).set("group.id", "dlq-observation").set("enable.auto.commit", "false").create().unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset("failures", 0, Offset::Beginning).unwrap();
    consumer.assign(&assignment).unwrap();
    let message = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(message) = consumer.poll(Duration::ZERO) { break message.unwrap().detach(); }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(message.payload(), Some(rejected.as_slice()));
    let headers = message.headers().unwrap();
    assert_eq!(headers.get(0).key, "__rule.name");
    assert_eq!(headers.get(0).value, Some(b"guard".as_slice()));
    assert_eq!(headers.get(3).value, Some(b"events".as_slice()));

    cancellation.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_resumes_after_its_cursor_and_reads_its_watermarks_from_the_broker() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let producer: FutureProducer = ClientConfig::new().set("bootstrap.servers", cluster.bootstrap_servers()).create().unwrap();
    for key in ["doc-1", "doc-2", "doc-3"] {
        producer.send(FutureRecord::to("events").partition(0).key(key).payload("{}"), Duration::from_secs(5)).await.unwrap();
    }
    let memory = MemoryBudget::new(1 << 30);
    let kafka = KafkaClusterConfig::new(cluster.bootstrap_servers());
    let source = SourceConfig { topic: "events".into(), indexer: prost_types::Any { type_url: "test/docs".into(), value: vec![] },
        connect_config: BTreeMap::from([
            ("key.converter".into(), "org.apache.kafka.connect.storage.StringConverter".into()),
            ("value.converter".into(), "org.apache.kafka.connect.json.JsonConverter".into()),
            ("value.converter.schemas.enable".into(), "false".into()),
        ]) };
    assert_eq!(watermarks(rtdb_testkit::kafka_connect::broker(), &kafka, &source, &SourceOptions::default(), &memory).await.unwrap(), (0, 3));
    let environment = DateEnvironment::from_inputs(DateEnvironmentInput {
        language: "en".into(), script: String::new(), region: "US".into(), variant: String::new(), unicode: BTreeMap::new(), timezone: "UTC".into(),
        initialized_at: 1_600_000_000_000, observed_at: 1_600_000_000_000, constructed_at: 1_600_000_000_000,
    }, &memory).unwrap();
    let driver = SourceDriver::new(kafka, source, SourceOptions::default(), rtdb_testkit::kafka_connect::plugins(),
        Box::new(DocsIndexer::new(TableRef::new("public", "events"))), Arc::clone(&memory), environment).unwrap();
    let cancellation = CancellationToken::new();
    let port = Arc::new(RecordingPort::default());
    let job = tokio::spawn(Box::new(driver).run(SourceStart { bound_at: 1, cursor: Some(partition(1)) }, port.clone(), cancellation.clone()));
    wait_for(|| port.end() == Some(partition(3))).await;
    assert_eq!(port.written(), [
        (SourcePosition::Offset { partition: 0, offset: 1 }, EntityId::String("doc-2".into())),
        (SourcePosition::Offset { partition: 0, offset: 2 }, EntityId::String("doc-3".into())),
    ]);
    cancellation.cancel();
    job.await.unwrap().unwrap();
}
