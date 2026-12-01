use std::{collections::BTreeSet, io, ops::Range};

use bytes::Bytes;
use rtdb_format::journal::{ObjectId, ObjectKind};
use rtdb_storage::{ObjectKey, ObjectStore, Result as StorageResult, object_store::StoredObject};
use tokio::task::JoinSet;

use super::*;

pub(super) const JOURNAL_CLOCK: &str = "journal-clock-micros";

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
}

fn journal_advance() -> i64 {
    use rtdb_server::multi::activation::{HOSTED_WRITER_DRIFT_MICROS, HOSTED_WRITER_LEASE_MICROS};
    HOSTED_WRITER_LEASE_MICROS + 4 * HOSTED_WRITER_DRIFT_MICROS
}

impl Schedule {
    pub fn from_seed(seed: u64) -> Self {
        let keeper_slot = (seed % 3) as usize;
        let order = if seed / 3 % 2 == 0 { CompletionOrder::ObjectFirst } else { CompletionOrder::JournalFirst };
        Self { schema_version: 1, seed, keeper_slot, order, journal_advance_micros: journal_advance(), lose_directory_reply: seed / 6 % 2 == 1 }
    }

    pub fn read(path: &Path) -> Self {
        let schedule: Self = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(schedule.schema_version, 1);
        assert!(schedule.keeper_slot < 3);
        assert!((journal_advance()..=10_000_000).contains(&schedule.journal_advance_micros));
        schedule
    }
}

#[derive(Clone)]
pub(super) struct Gate { armed: PathBuf, reached: PathBuf }

impl Gate {
    pub fn new(path: &Path, name: &str) -> Self {
        Self { armed: path.join(format!("{name}.armed")), reached: path.join(format!("{name}.reached")) }
    }

    pub fn arm(&self, value: &str) { std::fs::write(&self.armed, value).unwrap(); }

    pub fn release(&self) { std::fs::remove_file(&self.armed).unwrap(); }

    fn lose_reply(&self) {
        std::fs::write(self.armed.with_extension("lost"), []).unwrap();
        self.release();
    }

    pub async fn reached(&self) -> String {
        until(|| std::fs::read_to_string(&self.reached).ok().filter(|value| !value.is_empty()), "completion gate").await
    }

    async fn pause(&self, value: &str) -> io::Result<()> {
        if !self.armed.exists() { return Ok(()); }
        let reached = self.reached.with_extension("ready");
        std::fs::write(&reached, value)?;
        std::fs::rename(reached, &self.reached)?;
        while self.armed.exists() { tokio::time::sleep(Duration::from_millis(5)).await; }
        std::fs::write(self.reached.with_extension("delivered"), [])?;
        Ok(())
    }
}

pub(super) async fn until<T>(mut read: impl FnMut() -> Option<T>, description: &str) -> T {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(value) = read() { return value; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await.unwrap_or_else(|_| panic!("timed out waiting for {description}"))
}

pub(super) struct ManifestGate {
    pub store: Arc<dyn ObjectStore>,
    pub gate: Gate,
}

#[async_trait::async_trait]
impl ObjectStore for ManifestGate {
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> StorageResult<()> {
        self.store.put(key, bytes).await?;
        if key.as_str().parse::<ObjectId>().is_ok_and(|id| id.kind == ObjectKind::Manifest) {
            self.gate.pause(key.as_str()).await.map_err(|error| rtdb_storage::Error::Task(error.to_string()))?;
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

pub(super) async fn directory_proxy(listener: TcpListener, backend: SocketAddr, gate: Gate, stop: CancellationToken) {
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
                let gate = gate.clone();
                connections.spawn(async move { proxy_connection(client, backend, gate).await });
            }
        }
    }
}

async fn proxy_connection(client: TcpStream, backend: SocketAddr, gate: Gate) -> io::Result<()> {
    let provider = TcpStream::connect(backend).await?;
    client.set_nodelay(true)?;
    provider.set_nodelay(true)?;
    let (requests, mut output) = client.into_split();
    let (responses, mut input) = provider.into_split();
    let mut requests = BufReader::new(requests).lines();
    let mut responses = BufReader::new(responses).lines();
    let selected = parking_lot::Mutex::new(BTreeSet::new());
    let send = async {
        while let Some(line) = requests.next_line().await? {
            if let Ok(target) = std::fs::read_to_string(&gate.armed) {
                let request: serde_json::Value = serde_json::from_str(&line)?;
                if request.pointer("/op/replace_deployment/record/holder").and_then(serde_json::Value::as_str) == Some(target.as_str())
                    && let Some(id) = request["id"].as_u64()
                {
                    selected.lock().insert(id);
                }
            }
            input.write_all(line.as_bytes()).await?;
            input.write_all(b"\n").await?;
        }
        input.shutdown().await
    };
    let receive = async {
        while let Some(line) = responses.next_line().await? {
            let response: serde_json::Value = serde_json::from_str(&line)?;
            let matched = response["id"].as_u64().is_some_and(|id| selected.lock().remove(&id));
            if matched && response.pointer("/result/Ok/deployment_replace/Applied").is_some() {
                gate.pause("applied").await?;
                if gate.armed.with_extension("lost").exists() {
                    std::fs::write(gate.armed.with_extension("discarded"), [])?;
                    return Err(io::Error::new(io::ErrorKind::ConnectionReset, "the scheduled directory reply was lost"));
                }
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
    directory: Arc<dyn Directory>, settings: NodeSettings, clock: PlacementClock, gates: PathBuf,
) {
    rtdb_types::dst_trace::enable();
    assert!(rtdb_types::dst_trace::set_dev_store_gate(gates.join("journal.armed")));
    let manifest = Gate::new(&gates, "manifest");
    let decorate = Arc::new(move |store| -> Arc<dyn ObjectStore> {
        Arc::new(ManifestGate { store, gate: manifest.clone() })
    });
    let journal_offset = gates.parent().unwrap().join(JOURNAL_CLOCK);
    let journal_clock = Arc::new(move || {
        use rtdb_node::{Clock, SystemClock};
        let offset: i64 = std::fs::read_to_string(&journal_offset).unwrap().parse().unwrap();
        rtdb_types::Timestamp(SystemClock.now().0 + offset)
    });
    let simulation = rtdb_multi::process::HostedSimulation { wrap_objects: decorate, journal_clock };
    let node = rtdb_multi::process::start_simulated_node(directory, settings, clock, simulation).await.unwrap();
    while !gates.join("stop-renewing").exists() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    node.stop_renewing();
    std::fs::write(gates.join("renewals-stopped"), []).unwrap();
    std::future::pending::<()>().await;
}

use rtdb_flight_sql::{LINKED_STORE_RELEASE, rtdb::store::v1 as store};
use rtdb_stream_journal::{Epoch, Lsn, StreamId};

pub(super) struct HostedCell<'a> {
    pub root: &'a Path,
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

fn find_observation(path: &Path, event: &str) -> Option<serde_json::Value> {
    let log = std::fs::read_to_string(path).ok()?;
    log.lines().filter_map(|line| line.strip_prefix("RTDB_DST "))
        .filter_map(|record| serde_json::from_str::<serde_json::Value>(record).ok())
        .find(|record| record["event"] == event)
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

    async fn recover(&self) -> v1::Receipt {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(receipt) = self.recover_once().await { return receipt; }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("successor did not return the checkpointed receipt")
    }

    pub async fn run(self, schedule: &Schedule, trace: &Path) {
        let mut observations = Observations { path: trace, schedule, events: Vec::new() };
        let source_root = self.root.join(&self.source.availability_zone);
        let manifest = Gate::new(&source_root, "manifest");
        let journal = Gate::new(&source_root, "journal");
        let placement = Gate::new(self.root, "directory");
        let observer = StreamJournal::for_cluster(self.cluster, PRINCIPAL).unwrap();
        manifest.arm("hold");
        let endpoint = self.source.control_address.clone().unwrap();
        let control = self.control.clone();
        let checkpoint = tokio::spawn(async move {
            control::call(&endpoint, &Request::MaintainApplication { name: DATABASE.into(), parked: None },
                Duration::from_secs(30), &control).await
        });
        let key = manifest.reached().await;
        assert_eq!(key.parse::<ObjectId>().unwrap().kind, ObjectKind::Manifest);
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
        journal.arm("after_choice");
        let original = suffix.clone();
        let mut append = tokio::spawn(async move { append_store(&mut client, &bearer, original).await });
        let node_log = source_root.join("node.log");
        let chosen = tokio::select! {
            result = &mut append => panic!("the Store request bypassed the journal gate: {result:?}"),
            chosen = until(|| find_observation(&node_log, "store_gate_held"), "signed append reply") => chosen,
        };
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
        std::fs::write(source_root.join("stop-renewing"), []).unwrap();
        until(|| source_root.join("renewals-stopped").exists().then_some(()), "source to stop renewing").await;
        let expires = self.directory.member(&self.source.id).await.unwrap().unwrap().lease_expires_at_ms;
        set_placement_time(&self.root.join(JOURNAL_CLOCK), schedule.journal_advance_micros);
        observations.record(json!({"signed_writer_clock_advanced_micros": schedule.journal_advance_micros}));
        set_placement_time(&self.root.join("placement-time"), expires);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.directory.member(&self.successor.id).await.unwrap().unwrap().is_live(expires) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("surviving holder did not renew");
        assert_eq!(admin::reap_members_at(self.directory, expires, Duration::ZERO).await.unwrap(), 1);
        observations.record(json!("source_lease_reaped_with_keeper_down"));

        placement.arm(self.successor.id.as_str());
        let request = Request::Activate { name: DATABASE.into() };
        let address = self.successor.control_address.as_ref().unwrap();
        let mut activation = Box::pin(control::call(address, &request, Duration::from_secs(20), self.control));
        tokio::select! {
            _ = placement.reached() => {},
            result = &mut activation => panic!("the successor bypassed the directory reply gate: {result:?}"),
        }
        let placed = self.directory.deployment(&self.placed.id).await.unwrap().unwrap();
        assert_eq!(placed.holder.as_ref(), Some(&self.successor.id));
        assert!(placed.epoch > self.placed.epoch);
        observations.record(json!("directory_claim_applied_reply_held"));
        if schedule.lose_directory_reply {
            placement.lose_reply();
            until(|| placement.armed.with_extension("discarded").exists().then_some(()), "directory reply discard").await;
            let readback = activation.await;
            assert!(matches!(readback, Ok(Response::Held { epoch, .. }) if epoch == placed.epoch), "{readback:?}");
            let persisted = self.directory.deployment(&self.placed.id).await.unwrap().unwrap();
            assert_eq!((persisted.holder, persisted.epoch), (placed.holder, placed.epoch));
            observations.record(json!("directory_reply_lost_commit_reobserved"));
            observations.record(json!("successor_gateway_retry_started"));
        } else {
            placement.release();
            let reply = activation.await;
            assert!(matches!(reply, Ok(Response::Held { .. })), "{reply:?}");
        }
        let recovered = self.recover().await;
        assert_eq!(recovered.basis, self.checkpointed.basis);
        assert_eq!(recovered.system_time_micros, self.checkpointed.system_time_micros);
        assert!(observer.verified_writer_epoch(stream).await.unwrap() > old_epoch);
        let prefix = observer.retained_prefix(stream).await.unwrap();
        observations.record(json!("successor_sealed_replayed_captured_receipt"));

        for object in match schedule.order {
            CompletionOrder::ObjectFirst => [true, false],
            CompletionOrder::JournalFirst => [false, true],
        } {
            if object {
                manifest.release();
                until(|| (manifest.reached.with_extension("delivered").exists() || checkpoint.is_finished()).then_some(()),
                    "old manifest reply to settle").await;
                observations.record(json!("old_manifest_reply_released"));
            } else {
                journal.release();
                until(|| (find_observation(&node_log, "store_gate_released").is_some() || append.is_finished()).then_some(()),
                    "old journal reply to settle").await;
                observations.record(json!("old_journal_reply_released"));
            }
        }
        let late_manifest = checkpoint.await.unwrap();
        assert!(!matches!(late_manifest, Ok(Response::ApplicationMaintained { manifest: Some(_) })), "{late_manifest:?}");
        let late_append = append.await.unwrap();
        let after = observer.retained_prefix(stream).await.unwrap();
        assert_eq!((after.floor, after.checkpoint), (prefix.floor, prefix.checkpoint));
        assert!(at >= after.floor && at <= after.head);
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
        }
}

const SCHEDULE_TEST: &str = "dst::scheduled_hosted_handoff_replays_across_processes";
const CHILD_TRACE: &str = "RTDB_DST_SCHEDULED_CELL_TRACE";

async fn run_child(schedule: &Schedule, trace: &Path) -> String {
    let input = trace.with_extension("schedule.json");
    std::fs::write(&input, serde_json::to_vec_pretty(schedule).unwrap()).unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([SCHEDULE_TEST, "--exact", "--nocapture"])
        .env("RTDB_DST_SCHEDULE", input).env(CHILD_TRACE, trace)
        .kill_on_drop(true).output();
    let outcome = tokio::time::timeout(Duration::from_secs(90), child).await
        .unwrap_or_else(|_| panic!("hosted schedule stalled: {schedule:?}")).unwrap();
    if !outcome.status.success() {
        if let Some(directory) = std::env::var_os("RTDB_DST_ARTIFACTS") {
            let root = PathBuf::from(directory);
            std::fs::create_dir_all(&root).unwrap();
            let name = format!("rtdb-scheduled-cell-{}-failure", schedule.seed);
            std::fs::write(root.join(format!("{name}.schedule.json")), serde_json::to_vec_pretty(schedule).unwrap()).unwrap();
            if trace.exists() { std::fs::copy(trace, root.join(format!("{name}.json"))).unwrap(); }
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
