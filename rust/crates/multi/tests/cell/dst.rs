use std::{collections::BTreeMap, io, ops::Range};

use bytes::Bytes;
use rtdb_format::journal::{ObjectId, ObjectKind};
use rtdb_storage::{ObjectKey, ObjectStore, Result as StorageResult, object_store::StoredObject};
use tokio::task::JoinSet;

use super::*;

#[path = "broker.rs"]
mod broker;
#[path = "checkpoint_oracle.rs"]
mod checkpoint_oracle;
#[path = "hosted_corpus.rs"]
mod hosted_corpus;
#[path = "warm_replica_dst.rs"]
mod warm_replica_dst;
use broker::{Broker, Decision, Point, Ticket};
use checkpoint_oracle::{CheckpointCheck, require};

pub(super) const JOURNAL_CLOCK: &str = "journal-clock-micros";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CompletionOrder { ObjectFirst, JournalFirst }

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Schedule {
    schema_version: u32,
    pub seed: u64,
    pub keeper_slot: usize,
    pub order: CompletionOrder,
    #[serde(default = "journal_advance")]
    journal_advance_micros: i64,
    #[serde(default)]
    lose_directory_reply: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    lose_manifest_reply: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    lose_store_reply: bool,
    #[serde(default, skip_serializing_if = "CheckpointCheck::is_off")]
    checkpoint_check: CheckpointCheck,
    #[serde(default, skip_serializing_if = "is_false")]
    minority_outage: bool,
}

fn is_false(value: &bool) -> bool { !value }

fn journal_advance() -> i64 {
    use rtdb_server::multi::activation::{HOSTED_WRITER_DRIFT_MICROS, HOSTED_WRITER_LEASE_MICROS};
    HOSTED_WRITER_LEASE_MICROS + 4 * HOSTED_WRITER_DRIFT_MICROS
}

impl Schedule {
    pub fn from_seed(seed: u64) -> Self {
        let keeper_slot = (seed % 3) as usize;
        let order = if seed / 3 % 2 == 0 { CompletionOrder::ObjectFirst } else { CompletionOrder::JournalFirst };
        let lose_store_reply = seed / 24 % 2 == 1;
        Self {
            schema_version: 1, seed, keeper_slot, order, journal_advance_micros: journal_advance(),
            lose_directory_reply: seed / 6 % 2 == 1,
            lose_manifest_reply: seed / 12 % 2 == 1 && !(lose_store_reply && order == CompletionOrder::JournalFirst),
            lose_store_reply,
            checkpoint_check: CheckpointCheck::Off,
            minority_outage: false,
        }
    }

    pub fn read(path: &Path) -> Self {
        let schedule: Self = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        schedule.validate();
        schedule
    }

    fn validate(&self) {
        assert_eq!(self.schema_version, 1);
        assert!(self.keeper_slot < 3);
        assert!((journal_advance()..=10_000_000).contains(&self.journal_advance_micros));
        assert!(self.has_valid_replies(), "a journal-first Store reply loss abandons the pending manifest reply");
    }

    fn has_valid_replies(&self) -> bool {
        !(self.abandons_manifest() && self.lose_manifest_reply)
    }

    fn abandons_manifest(&self) -> bool {
        self.lose_store_reply && self.order == CompletionOrder::JournalFirst
    }
}

pub(super) struct Runtime {
    pub address: SocketAddr,
    broker: Arc<Broker>,
    commands: BTreeMap<Point, Ticket>,
    task: tokio::task::JoinHandle<()>,
}

impl Runtime {
    pub async fn start(stop: CancellationToken) -> Self {
        let broker = Arc::new(Broker::default());
        let commands = ["fixture-0", "fixture-1"].into_iter().flat_map(|owner| [
            Point::StopRenewing(owner.into()),
            Point::Heartbeat { owner: owner.into(), sequence: 0 },
            Point::Heartbeat { owner: owner.into(), sequence: 1 },
        ]).map(|point| {
            let ticket = broker.arm(point.clone());
            (point, ticket)
        }).collect();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(broker.clone().serve(listener, stop));
        Self { address, broker, commands, task }
    }

    pub fn proxy(&self, listener: TcpListener, backend: SocketAddr, stop: CancellationToken) -> tokio::task::JoinHandle<()> {
        tokio::spawn(directory_proxy(listener, backend, self.broker.clone(), stop))
    }

    async fn issue(&mut self, command: Point) {
        let ready = self.commands.remove(&command).unwrap();
        assert!(ready.reached().await.complete(Decision::Deliver).await, "{command:?} was not consumed");
    }

    pub async fn join(self) { self.task.await.unwrap(); }
}

struct ManifestGate {
    store: Arc<dyn ObjectStore>,
    broker: SocketAddr,
    owner: String,
}

#[async_trait::async_trait]
impl ObjectStore for ManifestGate {
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> StorageResult<()> {
        self.store.put(key, bytes).await?;
        if key.as_str().parse::<ObjectId>().is_ok_and(|id| id.kind == ObjectKind::Manifest) {
            let decision = broker::report(self.broker, Point::Manifest(self.owner.clone()), json!(key.as_str())).await
                .map_err(|error| rtdb_storage::Error::Task(error.to_string()))?;
            if decision == Decision::Drop {
                self.store.head(key).await?;
                return Err(rtdb_storage::Error::Task("the scheduled manifest reply was lost".into()));
            }
        }
        Ok(())
    }

    async fn head(&self, key: &ObjectKey) -> StorageResult<StoredObject> { self.store.head(key).await }
    async fn get(&self, key: &ObjectKey) -> StorageResult<Bytes> { self.store.get(key).await }
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> StorageResult<Bytes> { self.store.get_range(key, range).await }
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> StorageResult<()> { self.store.put_file(key, source).await }
    async fn list(&self, directory: Option<&ObjectKey>) -> StorageResult<Vec<StoredObject>> { self.store.list(directory).await }
    async fn delete(&self, key: &ObjectKey) -> StorageResult<()> { self.store.delete(key).await }
}

async fn directory_proxy(listener: TcpListener, backend: SocketAddr, broker: Arc<Broker>, stop: CancellationToken) {
    let mut connections = JoinSet::<io::Result<()>>::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            Some(ended) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = ended.unwrap() {
                    assert!(matches!(error.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe), "{error}");
                }
            }
            accepted = listener.accept() => {
                let (client, _) = accepted.unwrap();
                let broker = broker.clone();
                connections.spawn(async move { proxy_connection(client, backend, broker).await });
            }
        }
    }
}

fn directory_completion(response: &serde_json::Value) -> Option<(Point, &serde_json::Value)> {
    if let Some(record) = response.pointer("/result/Ok/deployment_replace/Applied") {
        let deployment = record["id"].as_str()?.to_owned();
        let holder = record["holder"].as_str()?.to_owned();
        return Some((Point::DirectoryClaim { deployment, holder }, record));
    }
    let record = response.pointer("/result/Ok/member_cas/Applied")?;
    let member = record["id"].as_str()?.to_owned();
    let expires_at_ms = record["lease_expires_at_ms"].as_i64()?;
    Some((Point::DirectoryRenewal { member, expires_at_ms }, record))
}

async fn proxy_connection(client: TcpStream, backend: SocketAddr, broker: Arc<Broker>) -> io::Result<()> {
    let provider = TcpStream::connect(backend).await?;
    client.set_nodelay(true)?;
    provider.set_nodelay(true)?;
    let (mut requests, mut output) = client.into_split();
    let (responses, mut input) = provider.into_split();
    let mut responses = BufReader::new(responses).lines();
    let send = async {
        tokio::io::copy(&mut requests, &mut input).await?;
        input.shutdown().await
    };
    let receive = async {
        while let Some(line) = responses.next_line().await? {
            let response: serde_json::Value = serde_json::from_str(&line)?;
            if let Some((point, record)) = directory_completion(&response)
                && broker.release_provider(point, record.clone()).await == Decision::Drop
            {
                return Err(io::Error::new(io::ErrorKind::ConnectionReset, "the scheduled directory reply was lost"));
            }
            output.write_all(line.as_bytes()).await?;
            output.write_all(b"\n").await?;
        }
        output.shutdown().await
    };
    tokio::try_join!(send, receive)?;
    Ok(())
}

pub(super) async fn run_node(
    directory: Arc<dyn Directory>, settings: NodeSettings, clock: PlacementClock,
    address: SocketAddr, journal_offset: Option<PathBuf>,
) {
    rtdb_types::dst_trace::enable();
    let owner = settings.availability_zone.clone();
    let store_reply = Point::StoreReply(owner.clone());
    assert!(rtdb_types::dst_trace::set_store_reply_hook(Box::new(move |fields| {
        let point = store_reply.clone();
        Box::pin(async move {
            use rtdb_types::dst_trace::StoreReplyDecision;
            match broker::report(address, point, fields).await.unwrap() {
                Decision::Deliver => StoreReplyDecision::Deliver,
                Decision::Drop => StoreReplyDecision::Lose,
            }
        })
    })));
    let capture = Point::CheckpointCapture(owner.clone());
    assert!(rtdb_types::dst_trace::set_checkpoint_capture_hook(Box::new(move |through| {
        let point = capture.clone();
        Box::pin(async move { assert_eq!(broker::report(address, point, json!(through)).await.unwrap(), Decision::Deliver); })
    })));
    let checkpoint_owner = owner.clone();
    let decorate = Arc::new(move |store| -> Arc<dyn ObjectStore> {
        Arc::new(ManifestGate { store, broker: address, owner: checkpoint_owner.clone() })
    });
    let paced_heartbeat = journal_offset.is_none();
    let journal_clock = Arc::new(move || {
        use rtdb_node::{Clock, SystemClock};
        let offset: i64 = journal_offset.as_ref()
            .and_then(|path| std::fs::read_to_string(path).ok())
            .and_then(|raw| raw.trim().parse().ok())
            .unwrap_or(0);
        rtdb_types::Timestamp(SystemClock.now().0 + offset)
    });
    let lease_owner = owner.clone();
    let renew_interval = settings.lease.heartbeat;
    let sequence = std::sync::atomic::AtomicU64::new(0);
    let heartbeat = Arc::new(move || -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        let point = Point::Heartbeat {
            owner: lease_owner.clone(), sequence: sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        };
        Box::pin(async move {
            if paced_heartbeat {
                tokio::time::sleep(renew_interval).await;
            }
            broker::report(address, point, serde_json::Value::Null).await.unwrap();
        })
    });
    let simulation = rtdb_multi::process::HostedSimulation { wrap_objects: decorate, journal_clock, heartbeat };
    let node = rtdb_multi::process::start_simulated_node(directory, settings, clock, simulation).await.unwrap();
    broker::report(address, Point::StopRenewing(owner.clone()), serde_json::Value::Null).await.unwrap();
    node.stop_renewing();
    broker::report(address, Point::RenewalsStopped(owner), serde_json::Value::Null).await.unwrap();
    std::future::pending::<()>().await;
}

use rtdb_flight_sql::{LINKED_STORE_RELEASE, rtdb::store::v1 as store};
use rtdb_stream_journal::{Epoch, Lsn, StreamId};

pub(super) struct HostedCell<'a> {
    pub root: &'a Path,
    pub runtime: &'a mut Runtime,
    pub directory: &'a dyn Directory,
    pub cluster: &'a mut Cluster,
    pub source: &'a rtdb_directory::MemberRecord,
    pub successor: &'a rtdb_directory::MemberRecord,
    pub placed: &'a DeploymentRecord,
    pub control: &'a ControlKey,
    pub flight: SocketAddr,
    pub installation: Uuid,
    pub incarnation: Uuid,
    pub client: &'a Client,
    pub checkpointed: v1::Receipt,
}

async fn append_store(
    client: &mut FlightServiceClient<tonic::transport::Channel>,
    bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
    append: store::AppendRequest,
) -> Result<store::AppendReply, tonic::Status> {
    let mut request = tonic::Request::new(Action { r#type: "rtdb.store.v1.Append".into(), body: append.encode_to_vec().into() });
    request.set_timeout(Duration::from_secs(30));
    request.metadata_mut().insert("authorization", bearer.clone());
    let mut response = client.do_action(request).await?.into_inner();
    let reply = store::AppendReply::decode(response.message().await?.unwrap().body).unwrap();
    assert!(response.message().await?.is_none());
    Ok(reply)
}

async fn store_session(address: SocketAddr, installation: Uuid)
    -> (FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>)
{
    let channel = tonic::transport::Channel::from_shared(format!("http://{address}"))
        .unwrap().connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel);
    let bearer = open_flight_session_with_release(&mut client, DATABASE, installation, Some(LINKED_STORE_RELEASE)).await.unwrap();
    (client, bearer)
}

struct Observations<'a> {
    path: &'a Path,
    schedule: &'a Schedule,
    events: Vec<serde_json::Value>,
}

impl Observations<'_> {
    fn record(&mut self, event: serde_json::Value) {
        self.events.push(event);
        let recorded = json!({"schema_version": 1, "schedule": self.schedule, "events": self.events});
        std::fs::write(self.path, serde_json::to_vec_pretty(&recorded).unwrap()).unwrap();
    }
}

impl HostedCell<'_> {
    async fn recover_once(&self) -> Result<v1::Receipt, tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{}", self.flight))
            .unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let bearer = open_flight_session(&mut client, DATABASE, self.installation).await?;
        let request = v1::TxStatusRequest { key: self.checkpointed.key.clone() };
        request_receipt(&mut client, &bearer, "rtdb.v1.TxStatus", request).await
    }

    pub async fn run(mut self, schedule: &Schedule, trace: &Path) {
        let mut observations = Observations { path: trace, schedule, events: Vec::new() };
        let owner = self.source.availability_zone.clone();
        let broker = self.runtime.broker.clone();
        let observer = StreamJournal::for_cluster(self.cluster, PRINCIPAL).unwrap();
        let manifest = broker.arm(Point::Manifest(owner.clone()));
        let endpoint = self.source.control_address.clone().unwrap();
        let control = self.control.clone();
        let checkpoint = tokio::spawn(async move {
            control::call(&endpoint, &Request::MaintainApplication { name: DATABASE.into(), parked: None },
                Duration::from_secs(30), &control).await
        });
        let manifest = manifest.reached().await;
        assert_eq!(manifest.payload.as_str().unwrap().parse::<ObjectId>().unwrap().kind, ObjectKind::Manifest);
        observations.record(json!("manifest_persisted_reply_held"));

        let mut key = b"\x00\x01p/replay/".to_vec();
        key.extend_from_slice(&schedule.seed.to_be_bytes());
        let suffix = store::AppendRequest {
            incarnation: self.incarnation.as_bytes().to_vec(), key: Uuid::from_u128(42).into_bytes().into(),
            writes: vec![store::Write { key, value: Some(b"chosen".to_vec()), ..Default::default() }],
            window: Some(store::Window { before: Some(rtdb_directory::now_ms() * 1_000 + 60_000_000), not_before: None }),
            ..Default::default()
        };
        let (mut client, bearer) = store_session(self.flight, self.installation).await;
        let journal = broker.arm(Point::StoreReply(owner.clone()));
        let original = suffix.clone();
        let mut append = tokio::spawn(async move { append_store(&mut client, &bearer, original).await });
        let journal = tokio::select! {
            result = &mut append => panic!("the Store request bypassed the journal gate: {result:?}"),
            chosen = journal.reached() => chosen,
        };
        let chosen = &journal.payload;
        let stream = StreamId(u128::from_str_radix(chosen["stream_id"].as_str().unwrap(), 16).unwrap());
        let at = Lsn(chosen["position"].as_u64().unwrap());
        let old_epoch = Epoch(chosen["epoch"].as_u64().unwrap());
        let proof = observer.inclusion(stream, at, at).await.unwrap().verify(observer.anchor()).unwrap();
        assert_eq!(proof.writer_epoch, old_epoch);
        assert_eq!(rtdb_types::dst_trace::hex(&proof.payload_sha256), chosen["payload_sha256"].as_str().unwrap());
        assert!(!append.is_finished());
        observations.record(json!("signed_suffix_chosen_reply_held"));

        let keeper = self.cluster.keepers()[schedule.keeper_slot];
        self.cluster.stop(keeper).await.unwrap();
        let stopped = broker.arm(Point::RenewalsStopped(owner.clone()));
        self.runtime.issue(Point::StopRenewing(owner)).await;
        assert!(stopped.reached().await.complete(Decision::Deliver).await);
        let expires = self.directory.member(&self.source.id).await.unwrap().unwrap().lease_expires_at_ms;
        set_placement_time(&self.root.join(JOURNAL_CLOCK), schedule.journal_advance_micros);
        observations.record(json!({"signed_writer_clock_advanced_micros": schedule.journal_advance_micros}));
        let survivor_expiry = expires + rtdb_multi::lease::LeaseOptions::default().lease.as_millis() as i64;
        let renewed = broker.arm(Point::DirectoryRenewal { member: self.successor.id.to_string(), expires_at_ms: survivor_expiry });
        set_placement_time(&self.root.join("placement-time"), expires);
        self.runtime.issue(Point::Heartbeat { owner: self.successor.availability_zone.clone(), sequence: 0 }).await;
        let renewed = renewed.reached().await;
        assert!(self.directory.member(&self.successor.id).await.unwrap().unwrap().is_live(expires));
        assert!(renewed.complete(Decision::Deliver).await);
        assert_eq!(admin::reap_members_at(self.directory, expires, Duration::ZERO).await.unwrap(), 1);
        observations.record(json!("source_lease_reaped_with_keeper_down"));

        let placement = broker.arm(Point::DirectoryClaim { deployment: self.placed.id.clone(), holder: self.successor.id.to_string() });
        let request = Request::Activate { name: DATABASE.into() };
        let address = self.successor.control_address.as_ref().unwrap();
        let mut activation = Box::pin(control::call(address, &request, Duration::from_secs(20), self.control));
        let placement = tokio::select! {
            paused = placement.reached() => paused,
            result = &mut activation => panic!("the successor bypassed the directory reply gate: {result:?}"),
        };
        let placed = self.directory.deployment(&self.placed.id).await.unwrap().unwrap();
        assert_eq!(placed.holder.as_ref(), Some(&self.successor.id));
        assert!(placed.epoch > self.placed.epoch);
        observations.record(json!("directory_claim_applied_reply_held"));
        if schedule.lose_directory_reply {
            assert!(placement.complete(Decision::Drop).await);
            let readback = activation.await;
            assert!(matches!(readback, Ok(Response::Held { epoch, .. }) if epoch == placed.epoch), "{readback:?}");
            let persisted = self.directory.deployment(&self.placed.id).await.unwrap().unwrap();
            assert_eq!((persisted.holder, persisted.epoch), (placed.holder, placed.epoch));
            observations.record(json!("directory_reply_lost_commit_reobserved"));
            observations.record(json!("successor_gateway_retry_started"));
        } else {
            assert!(placement.complete(Decision::Deliver).await);
            let reply = activation.await;
            assert!(matches!(reply, Ok(Response::Held { .. })), "{reply:?}");
        }
        let recovered = self.recover_once().await.unwrap();
        assert_eq!(recovered.basis, self.checkpointed.basis);
        assert_eq!(recovered.system_time_micros, self.checkpointed.system_time_micros);
        assert!(observer.verified_writer_epoch(stream).await.unwrap() > old_epoch);
        let prefix = observer.retained_prefix(stream).await.unwrap();
        observations.record(json!("successor_sealed_replayed_captured_receipt"));

        let manifest_reply = if schedule.abandons_manifest() {
            (manifest, None, "old_manifest_reply_abandoned")
        } else if schedule.lose_manifest_reply {
            (manifest, Some(Decision::Drop), "old_manifest_reply_lost")
        } else {
            (manifest, Some(Decision::Deliver), "old_manifest_reply_released")
        };
        let journal_reply = if schedule.lose_store_reply {
            (journal, Some(Decision::Drop), "old_journal_reply_lost")
        } else {
            (journal, Some(Decision::Deliver), "old_journal_reply_released")
        };
        for (paused, decision, event) in match schedule.order {
            CompletionOrder::ObjectFirst => [manifest_reply, journal_reply],
            CompletionOrder::JournalFirst => [journal_reply, manifest_reply],
        } {
            if let Some(decision) = decision {
                assert!(paused.complete(decision).await, "{event} did not reach its provider");
            } else {
                paused.expect_abandoned().await;
            }
            observations.record(json!(event));
        }
        let late_manifest = checkpoint.await.unwrap();
        assert!(!matches!(late_manifest, Ok(Response::ApplicationMaintained { manifest: Some(_) })), "{late_manifest:?}");
        let late_append = append.await.unwrap();
        if schedule.lose_store_reply {
            let interrupted = late_append.as_ref().unwrap_err();
            assert_eq!(interrupted.code(), tonic::Code::Cancelled, "{interrupted}");
            observations.record(json!("old_store_caller_interrupted"));
        }
        let after = observer.retained_prefix(stream).await.unwrap();
        require("stale_checkpoint_preserves_the_signed_prefix", (after.floor, after.checkpoint) == (prefix.floor, prefix.checkpoint));
        assert!(at >= after.floor && at <= after.head);
        let retained = observer.inclusion(stream, at, at).await.unwrap().verify(observer.anchor()).unwrap();
        assert_eq!(retained, proof);
        observations.record(json!("stale_completion_preserves_the_signed_prefix"));

        self.cluster.restart(keeper).await.unwrap();
        let (mut client, bearer) = store_session(self.flight, self.installation).await;
        let replayed = append_store(&mut client, &bearer, suffix).await.unwrap();
        let Some(store::append_reply::Outcome::Committed(stamp)) = &replayed.outcome else { panic!("{replayed:?}") };
        assert_eq!(stamp.version, at.0);
        if let Ok(late) = late_append { assert_eq!(late.outcome, replayed.outcome); }
        observations.record(json!("chosen_store_write_replayed"));
        let receipt = write_item(self.flight, self.installation, 2, "healed").await;
        let retry = v1::TxStatusRequest { key: receipt.key.clone() };
        assert_eq!(flight_receipt(self.flight, self.installation, "rtdb.v1.TxStatus", retry).await.basis, receipt.basis);
        let rows = query_labels(self.client, "SELECT label FROM items ORDER BY _id").await;
        assert_eq!(rows, ["checkpoint", "healed"]);
        observations.record(json!({"durable_write_after_healing": rows}));
        if !schedule.checkpoint_check.is_off() {
            self.check_successor_checkpoint(&observer, stream, schedule.checkpoint_check, &mut observations).await;
        }
        if schedule.minority_outage {
            self.check_minority_outage(&observer, stream, schedule, &mut observations).await;
        }
    }

    async fn check_minority_outage(
        &mut self, observer: &StreamJournal, stream: StreamId, schedule: &Schedule, observations: &mut Observations<'_>,
    ) {
        let first = self.cluster.keepers()[schedule.keeper_slot];
        let second = self.cluster.keepers()[(schedule.keeper_slot + 1) % 3];
        self.cluster.stop(first).await.unwrap();
        self.cluster.stop(second).await.unwrap();
        let minority = store::AppendRequest {
            incarnation: self.incarnation.as_bytes().to_vec(),
            key: Uuid::from_u128(44).into_bytes().into(),
            writes: vec![store::Write { key: b"\x00\x01p/minority-probe".to_vec(), value: Some(b"after-minority".to_vec()), ..Default::default() }],
            window: Some(store::Window { before: Some(rtdb_directory::now_ms() * 1_000 + 60_000_000), not_before: None }),
            ..Default::default()
        };
        let (mut client, bearer) = store_session(self.flight, self.installation).await;
        let attempt = tokio::time::timeout(Duration::from_millis(600), append_store(&mut client, &bearer, minority.clone())).await;
        assert!(!matches!(attempt, Ok(Ok(ref reply)) if matches!(reply.outcome, Some(store::append_reply::Outcome::Committed(_)))),
            "one reachable keeper acknowledged a Store write: {attempt:?}");
        observations.record(json!("minority_quorum_withheld_write"));

        self.cluster.restart(second).await.unwrap();
        let healed = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let (mut client, bearer) = store_session(self.flight, self.installation).await;
                if let Ok(reply) = append_store(&mut client, &bearer, minority.clone()).await
                    && matches!(reply.outcome, Some(store::append_reply::Outcome::Committed(_)))
                {
                    break reply;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("healed 2-of-3 quorum did not commit the retried Store write");
        let Some(store::append_reply::Outcome::Committed(stamp)) = &healed.outcome else { panic!("{healed:?}") };
        let position = Lsn(stamp.version);
        let proof = observer.inclusion(stream, position, position).await.unwrap().verify(observer.anchor()).unwrap();
        let retained = observer.retained_prefix(stream).await.unwrap();
        require("minority_heal_retains_committed_write", position >= retained.floor && position <= retained.head);
        let (mut client, bearer) = store_session(self.flight, self.installation).await;
        assert_eq!(append_store(&mut client, &bearer, minority).await.unwrap().outcome, healed.outcome);
        assert_eq!(observer.inclusion(stream, position, position).await.unwrap().verify(observer.anchor()).unwrap(), proof);

        self.cluster.restart(first).await.unwrap();
        let receipt = write_item(self.flight, self.installation, 4, "after-minority").await;
        let retry = v1::TxStatusRequest { key: receipt.key };
        assert_eq!(flight_receipt(self.flight, self.installation, "rtdb.v1.TxStatus", retry).await.basis, receipt.basis);
        let rows = query_labels(self.client, "SELECT label FROM items ORDER BY _id").await;
        assert_eq!(rows.last().map(String::as_str), Some("after-minority"));
        observations.record(json!("minority_quorum_healed_and_committed"));
    }
}

const SCHEDULE_TEST: &str = "dst::scheduled_hosted_handoff_replays_across_processes";
const CHILD_TRACE: &str = "RTDB_DST_SCHEDULED_CELL_TRACE";

async fn execute_child(schedule: &Schedule, trace: &Path) -> std::process::Output {
    let input = trace.with_extension("schedule.json");
    std::fs::write(&input, serde_json::to_vec_pretty(schedule).unwrap()).unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([SCHEDULE_TEST, "--exact", "--nocapture"])
        .env("RTDB_DST_SCHEDULE", input).env(CHILD_TRACE, trace)
        .kill_on_drop(true).output();
    tokio::time::timeout(Duration::from_secs(90), child).await
        .unwrap_or_else(|_| panic!("hosted schedule stalled: {schedule:?}")).unwrap()
}

async fn run_child(schedule: &Schedule, trace: &Path) -> String {
    let outcome = execute_child(schedule, trace).await;
    if !outcome.status.success() {
        if let Some(directory) = std::env::var_os("RTDB_DST_ARTIFACTS") {
            let root = PathBuf::from(directory);
            let name = format!("rtdb-scheduled-cell-{}-failure", schedule.seed);
            checkpoint_oracle::archive(trace, &root, &name);
            if matches!(std::env::var("RTDB_DST_REDUCE").as_deref(), Ok("1"))
                && let Some(law) = checkpoint_oracle::recorded_law(&outcome)
            {
                let reduced_trace = trace.with_extension("reduced.json");
                let reduced = checkpoint_oracle::reduce(schedule.clone(), law, trace.parent().unwrap()).await;
                let replay = execute_child(&reduced, &reduced_trace).await;
                assert_eq!(checkpoint_oracle::recorded_law(&replay), Some(law), "reduced hosted failure did not replay");
                checkpoint_oracle::archive(&reduced_trace, &root, &format!("{name}.reduced"));
            }
        }
        panic!("{schedule:?}:\n{}\n{}", String::from_utf8_lossy(&outcome.stdout), String::from_utf8_lossy(&outcome.stderr));
    }
    std::fs::read_to_string(trace).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduled_hosted_handoff_replays_across_processes() {
    let schedule = std::env::var_os("RTDB_DST_SCHEDULE").map_or_else(
        || Schedule::from_seed(std::env::var("RTDB_DST_SEED").map_or(0, |seed| seed.parse().unwrap())),
        |path| Schedule::read(Path::new(&path)),
    );
    if let Some(trace) = std::env::var_os(CHILD_TRACE) {
        signed_regional_holding(Handoff::Scheduled { schedule, trace: trace.into() }).await;
        return;
    }
    let files = tempfile::tempdir().unwrap();
    let trace = run_child(&schedule, &files.path().join("run.json")).await;
    let replayed = run_child(&schedule, &files.path().join("replay.json")).await;
    assert_eq!(trace, replayed, "hosted observations diverged on {schedule:?}");
    if let Some(expected) = std::env::var_os("RTDB_DST_EXPECT_TRACE") {
        assert_eq!(trace, std::fs::read_to_string(expected).unwrap());
    }
    if let Some(artifacts) = std::env::var_os("RTDB_DST_ARTIFACTS") {
        let artifacts = PathBuf::from(artifacts);
        std::fs::create_dir_all(&artifacts).unwrap();
        std::fs::write(artifacts.join(format!("rtdb-scheduled-cell-{}.json", schedule.seed)), trace).unwrap();
        std::fs::copy(files.path().join("run.schedule.json"), artifacts.join(format!("rtdb-scheduled-cell-{}.schedule.json", schedule.seed))).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn minority_outage_replays_across_processes() {
    let mut schedule = Schedule::from_seed(0);
    schedule.checkpoint_check = CheckpointCheck::Verify;
    schedule.minority_outage = true;
    let files = tempfile::tempdir().unwrap();
    let first = run_child(&schedule, &files.path().join("minority-run.json")).await;
    let second = run_child(&schedule, &files.path().join("minority-replay.json")).await;
    assert_eq!(first, second, "hosted minority-outage observations diverged");
    assert!(first.contains("minority_quorum_withheld_write") && first.contains("minority_quorum_healed_and_committed"));
}
