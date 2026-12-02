//! Exercises the signed hosted cell through its node, installer, and Pgwire entry points.

use std::{io::Write, net::SocketAddr, num::NonZeroU64, path::{Path, PathBuf}, process::Stdio, sync::Arc, time::Duration};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_flight::{Action, HandshakeRequest, flight_service_client::FlightServiceClient};
use base64::Engine as _;
use openssl::{
    asn1::Asn1Time, hash::MessageDigest, pkcs12::Pkcs12, pkey::PKey, rsa::Rsa,
    x509::{X509, X509NameBuilder, extension::SubjectAlternativeName},
};
use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, MemberRole, MemberState, MemoryDirectory, RegionalPlacement, WriterAdmission, WriterAssignment};
use prost::Message as _;
use rtdb_flight_sql::rtdb::v1;
use rtdb_multi::{
    admin, agent::AgentOptions, capability::CellSecret, control::{self, ControlKey, Request, Response},
    deployment::CellStorage, flight_gateway, gateway, lease::PlacementClock, process::{NodeSettings, start_node_with_placement_clock},
};
use rtdb_server::config::NodeConfiguration;
use rtdb_server::multi::activation::ActivationAuthority;
use rtdb_stream_journal::{
    Genesis, Journal, StreamJournal,
    testing::{Cluster, Options, genesis},
    text::{genesis_to_text, stream_to_text},
};
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};
use tokio_rustls::{TlsConnector, rustls::{ClientConfig, RootCertStore, pki_types::{CertificateDer, ServerName}}};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[cfg(feature = "dst")]
#[path = "cell/dst.rs"]
mod dst;

const PRINCIPAL: &str = "urn:logkeeper:client:hosted-cell-test";
const KEYSTORE_PASSWORD: &str = "native-cell-test";
const DATABASE: &str = "shop";

async fn binding(cluster: &Cluster, path: &Path, root: Genesis) {
    cluster.credentials(PRINCIPAL).unwrap();
    let journal = StreamJournal::for_cluster(cluster, PRINCIPAL).unwrap();
    assert_eq!(journal.create(root.clone()).await.unwrap(), root.stream_id());
    std::fs::write(path, json!({
        "url": cluster.url(),
        "anchor": cluster.anchor_file(),
        "tls_dir": cluster.credentials_dir(PRINCIPAL),
        "root": stream_to_text(root.stream_id()),
        "root_genesis": genesis_to_text(&root),
    }).to_string()).unwrap();
}

fn tls_identity(path: &Path) -> CertificateDer<'static> {
    let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "localhost").unwrap();
    let name = name.build();
    let mut certificate = X509::builder().unwrap();
    certificate.set_version(2).unwrap();
    let serial = openssl::bn::BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap();
    certificate.set_serial_number(&serial).unwrap();
    certificate.set_subject_name(&name).unwrap();
    certificate.set_issuer_name(&name).unwrap();
    certificate.set_pubkey(&key).unwrap();
    certificate.set_not_before(&Asn1Time::days_from_now(0).unwrap()).unwrap();
    certificate.set_not_after(&Asn1Time::days_from_now(1).unwrap()).unwrap();
    let dns = SubjectAlternativeName::new().dns("localhost")
        .build(&certificate.x509v3_context(None, None)).unwrap();
    certificate.append_extension(dns).unwrap();
    certificate.sign(&key, MessageDigest::sha256()).unwrap();
    let certificate = certificate.build();
    let identity = Pkcs12::builder().name("localhost").pkey(&key).cert(&certificate)
        .build2(KEYSTORE_PASSWORD).unwrap();
    std::fs::write(path, identity.to_der().unwrap()).unwrap();
    CertificateDer::from(certificate.to_der().unwrap())
}

struct Environment {
    directory: String,
    objects: PathBuf,
    vault: PathBuf,
    control_binding: PathBuf,
    cell_secret: PathBuf,
    authority: String,
    cell: String,
}

impl Environment {
    fn process(&self, role: &str, config: &Path) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
        command.kill_on_drop(true).stdout(Stdio::null())
            .arg(role)
            .arg("--config").arg(config)
            .arg("--directory").arg(&self.directory)
            .arg("--storage-root").arg(&self.objects)
            .arg("--cell-secret").arg(&self.cell_secret);
        self.configure_cell(&mut command);
        command
    }

    fn configure_cell(&self, command: &mut Command) {
        command.env("RTDB_ACTIVATION_JOURNAL", &self.control_binding)
            .env("RTDB_ACTIVATION_AUTHORITY_ID", &self.authority)
            .env("RTDB_ACTIVATION_CELL_ID", &self.cell)
            .env("RTDB_V1_CHECKPOINT_KEY_VAULT", &self.vault);
    }
}

async fn installer_request(
    address: std::net::SocketAddr, certificate: CertificateDer<'static>, request: serde_json::Value,
) -> serde_json::Value {
    let mut trust = RootCertStore::empty();
    trust.add(certificate).unwrap();
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let tls = TlsConnector::from(Arc::new(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(trust).with_no_client_auth()));
    let socket = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(socket) = TcpStream::connect(address).await { break socket; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let mut socket = BufReader::new(tls.connect(ServerName::try_from("localhost").unwrap(), socket).await.unwrap());
    let mut request = request.to_string();
    request.push('\n');
    socket.get_mut().write_all(request.as_bytes()).await.unwrap();
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(20), socket.read_line(&mut reply)).await.unwrap().unwrap();
    serde_json::from_str(&reply).unwrap()
}

fn nodes(environment: &Environment, node_config: &Path, root: &Path, owner: Option<[u8; 32]>, resident_idle: bool) -> Vec<Child> {
    (0..2).map(|index| {
        let zone = format!("fixture-{index}");
        let mut node = environment.process("node", node_config);
        node.arg("--cache").arg(root.join(format!("cache-{index}"))).arg("--zone").arg(&zone);
        if resident_idle { node.args(["--resident-idle-after", "2"]); }
        if let Some(control_connection_sha256) = owner {
            let assignment = WriterAssignment {
                authority: environment.authority.parse().unwrap(), control_connection_sha256,
                cell: environment.cell.parse().unwrap(), service_arn: "arn:aws:ecs:eu-north-1:123456789012:service/cell/rtdb-node".into(),
                owner_configuration: [5; 32], slot: Uuid::new_v4(), attempt: Uuid::new_v4(),
                task_arn: format!("arn:aws:ecs:eu-north-1:123456789012:task/cell/{index:032x}"), zone,
            };
            let mut input = tempfile::NamedTempFile::new_in(root).unwrap();
            input.write_all(&serde_json::to_vec(&assignment).unwrap()).unwrap();
            let (_, path) = input.keep().unwrap();
            node.arg("--writer-assignment").arg(path);
        }
        node.spawn().unwrap()
    }).collect()
}

const NODE_TEST: &str = "seeded_cell_node";
const NODE_SETTINGS: &str = "RTDB_DST_NODE_SETTINGS";

#[derive(serde::Serialize, serde::Deserialize)]
struct SeededNode {
    directory: String,
    config: PathBuf,
    secret: PathBuf,
    storage: PathBuf,
    cache: PathBuf,
    clock: Option<PathBuf>,
    zone: String,
    broker: Option<SocketAddr>,
    #[serde(default)]
    placement_capacity: Option<rtdb_directory::PlacementResources>,
    #[serde(default)]
    warm_replica_bytes: Option<usize>,
}

fn file_placement_clock(path: PathBuf) -> PlacementClock {
    PlacementClock::from_millis(move || std::fs::read_to_string(&path).unwrap().parse().unwrap())
}

fn set_placement_time(path: &Path, now: i64) {
    let next = path.with_extension("next");
    std::fs::write(&next, now.to_string()).unwrap();
    std::fs::rename(next, path).unwrap();
}

fn seeded_nodes(environment: &Environment, node_config: &Path, root: &Path, clock: &Path, broker: Option<SocketAddr>) -> Vec<Child> {
    (0..2).map(|index| {
        let settings = SeededNode {
            directory: environment.directory.clone(), config: node_config.into(), secret: environment.cell_secret.clone(),
            storage: environment.objects.clone(), cache: root.join(format!("cache-{index}")), clock: Some(clock.into()),
            zone: format!("fixture-{index}"),
            broker,
            placement_capacity: None,
            warm_replica_bytes: None,
        };
        let mut node = Command::new(std::env::current_exe().unwrap());
        node.args([NODE_TEST, "--exact", "--ignored", "--nocapture"])
            .env(NODE_SETTINGS, serde_json::to_string(&settings).unwrap())
            .stdout(Stdio::null()).kill_on_drop(true);
        environment.configure_cell(&mut node);
        if broker.is_some() {
            let logs = root.join(&settings.zone);
            std::fs::create_dir_all(&logs).unwrap();
            node.stderr(Stdio::from(std::fs::File::create(logs.join("node.log")).unwrap()));
        }
        node.spawn().unwrap()
    }).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by the hosted cell replay"]
async fn seeded_cell_node() {
    let settings = std::env::var(NODE_SETTINGS).unwrap();
    let settings: SeededNode = serde_json::from_str(&settings).unwrap();
    let directory = rtdb_directory::RemoteDirectory::connect(&settings.directory).await.unwrap();
    let configuration = NodeConfiguration::from_hosted_yaml(&std::fs::read_to_string(settings.config).unwrap()).unwrap();
    #[cfg(feature = "dst")]
    let journal_offset = settings.clock.as_ref().map(|clock| clock.with_file_name(dst::JOURNAL_CLOCK));
    let clock = settings.clock.map_or_else(PlacementClock::default, file_placement_clock);
    let mut agent = AgentOptions::new(CellStorage::parse(settings.storage.to_str().unwrap()).unwrap());
    agent.placement_capacity = settings.placement_capacity;
    agent.warm_replica_bytes = settings.warm_replica_bytes.and_then(std::num::NonZeroUsize::new);
    let capabilities = Arc::new(CellSecret::from_file(&settings.secret).unwrap());
    let settings = (settings.broker, NodeSettings {
        writer_assignment: None,
        configuration,
        allocation_limit_bytes: 1 << 30,
        control: "127.0.0.1:0".parse().unwrap(),
        advertise_host: None,
        availability_zone: settings.zone,
        engine_version: None,
        agent,
        lease: Default::default(),
        pool: Default::default(),
        cache_dir: settings.cache,
        local_compaction: true,
        capabilities,
    });
    #[cfg(feature = "dst")]
    if let Some(address) = settings.0 {
        return dst::run_node(directory, settings.1, clock, address, journal_offset).await;
    }
    let _node = start_node_with_placement_clock(directory, settings.1, clock).await.unwrap();
    std::future::pending::<()>().await;
}

fn scalar(array: ArrayRef) -> v1::Cell {
    let batch = RecordBatch::try_from_iter([("value", array)]).unwrap();
    let bytes = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap();
    v1::Cell { value: Some(v1::cell::Value::ArrowIpc(bytes)) }
}

async fn flight_session(
    address: std::net::SocketAddr, installation: Uuid,
) -> (FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>) {
    flight_session_for(address, DATABASE, installation).await
}

async fn flight_session_for(
    address: SocketAddr, name: &str, installation: Uuid,
) -> (FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>) {
    let channel = tonic::transport::Channel::from_shared(format!("http://{address}"))
        .unwrap().connect().await.unwrap();
    let mut flight = FlightServiceClient::new(channel);
    let bearer = open_flight_session(&mut flight, name, installation).await.unwrap();
    (flight, bearer)
}

async fn open_flight_session(
    flight: &mut FlightServiceClient<tonic::transport::Channel>, name: &str, installation: Uuid,
) -> Result<tonic::metadata::MetadataValue<tonic::metadata::Ascii>, tonic::Status> {
    open_flight_session_with_release(flight, name, installation, None).await
}

async fn open_flight_session_with_release(
    flight: &mut FlightServiceClient<tonic::transport::Channel>, name: &str, installation: Uuid, release: Option<&'static str>,
) -> Result<tonic::metadata::MetadataValue<tonic::metadata::Ascii>, tonic::Status> {
    let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
    let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
    handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
    handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
    if let Some(release) = release {
        handshake.metadata_mut().insert(rtdb_flight_sql::STORE_RELEASE_HEADER, tonic::metadata::MetadataValue::from_static(release));
    }
    handshake.set_timeout(Duration::from_secs(10));
    let accepted = flight.handshake(handshake).await?;
    let bearer = accepted.metadata().get("authorization").unwrap().clone();
    let mut greeting = accepted.into_inner();
    while greeting.message().await?.is_some() {}
    Ok(bearer)
}

async fn request_receipt(
    flight: &mut FlightServiceClient<tonic::transport::Channel>,
    bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
    action: &str, body: impl prost::Message,
) -> Result<v1::Receipt, tonic::Status> {
    let mut request = tonic::Request::new(Action { r#type: action.into(), body: body.encode_to_vec().into() });
    request.set_timeout(Duration::from_secs(10));
    request.metadata_mut().insert("authorization", bearer.clone());
    let mut response = flight.do_action(request).await?.into_inner();
    let receipt = v1::Receipt::decode(response.message().await?.expect("Flight receipt").body).unwrap();
    assert!(matches!(receipt.outcome, Some(v1::receipt::Outcome::Then(_))), "{receipt:?}");
    assert!(response.message().await?.is_none());
    Ok(receipt)
}

fn is_transaction_pending(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::ResourceExhausted
        && status
            .metadata()
            .get_bin("rtdb-error-bin")
            .and_then(|detail| detail.to_bytes().ok())
            .and_then(|bytes| v1::Error::decode(bytes).ok())
            .is_some_and(|error| error.code == "rtdb/transaction-pending")
}

async fn flight_receipt(
    address: std::net::SocketAddr, installation: Uuid, action: &str, body: impl prost::Message,
) -> v1::Receipt {
    let (mut flight, bearer) = flight_session(address, installation).await;
    request_receipt(&mut flight, &bearer, action, body).await.unwrap()
}

fn item_transaction(id: i64, label: &str) -> v1::TransactRequest {
    let row = v1::Row { cells: [
        ("_id".into(), scalar(Arc::new(Int64Array::from(vec![id])))),
        ("label".into(), scalar(Arc::new(StringArray::from(vec![label])))),
    ].into(), ..Default::default() };
    v1::TransactRequest {
        key: Uuid::new_v4().as_bytes().to_vec(),
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            branch: "main".into(), table: "items".into(), rows: vec![row], ..Default::default()
        })) }],
        ..Default::default()
    }
}

async fn write_item(address: std::net::SocketAddr, installation: Uuid, id: i64, label: &str) -> v1::Receipt {
    flight_receipt(address, installation, "rtdb.v1.Transact", item_transaction(id, label)).await
}

async fn write_scan_rows(address: SocketAddr, installation: Uuid) {
    let (mut client, bearer) = flight_session(address, installation).await;
    for first in (0..4096i64).step_by(256) {
        let rows = (first..first + 256).map(|id| {
            let mut cells = std::collections::HashMap::from([
                ("_id".into(), scalar(Arc::new(Int64Array::from(vec![id])))),
                ("n".into(), scalar(Arc::new(Int64Array::from(vec![id])))),
            ]);
            if id % 4 != 0 {
                let mut payload = String::new();
                for block in 0..8u8 {
                    use std::fmt::Write as _;
                    let mut key = id.to_le_bytes().to_vec();
                    key.push(block);
                    for byte in ring::digest::digest(&ring::digest::SHA512, &key).as_ref() {
                        write!(payload, "{byte:02x}").unwrap();
                    }
                }
                cells.insert("payload".into(), scalar(Arc::new(StringArray::from(vec![payload]))));
            }
            v1::Row { cells, ..Default::default() }
        }).collect();
        let request = v1::TransactRequest {
            key: Uuid::new_v4().as_bytes().to_vec(),
            ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
                branch: "main".into(), table: "scan_rows".into(), rows, ..Default::default()
            })) }],
            ..Default::default()
        };
        request_receipt(&mut client, &bearer, "rtdb.v1.Transact", request).await.unwrap();
    }
}

async fn query_labels(client: &Client, sql: &str) -> Vec<String> {
    client.simple_query(sql).await.unwrap_or_else(|error| panic!("{sql}: {error:?}")).into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap().to_owned()),
            _ => None,
        }).collect()
}

async fn lag_receiver_clock(listener: TcpListener, directory: SocketAddr, stop: CancellationToken) {
    let mut connections = tokio::task::JoinSet::<std::io::Result<()>>::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result.unwrap() {
                    assert!(matches!(error.kind(), std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe), "{error}");
                }
            }
            accepted = listener.accept() => {
                let (client, _) = accepted.unwrap();
                connections.spawn(async move {
                    let server = TcpStream::connect(directory).await?;
                    client.set_nodelay(true)?;
                    server.set_nodelay(true)?;
                    let (requests, mut replies) = client.into_split();
                    let (mut responses, mut server) = server.into_split();
                    let forward = async {
                        let mut requests = BufReader::new(requests).lines();
                        while let Some(line) = requests.next_line().await? {
                            let mut request: serde_json::Value = serde_json::from_str(&line)?;
                            if let Some(clock) = request.pointer_mut("/op/publish_receiver_clock/observation") {
                                *clock = json!(clock.as_i64().unwrap() - 1_000_000);
                            }
                            server.write_all(format!("{request}\n").as_bytes()).await?;
                        }
                        server.shutdown().await
                    };
                    tokio::try_join!(forward, tokio::io::copy(&mut responses, &mut replies))?;
                    Ok::<_, std::io::Error>(())
                });
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_regional_route_serves_and_survives_native_writer_handoff() {
    signed_regional_holding(Handoff::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_owned_holding_handoff_checks_the_retained_cut_and_successor() {
    signed_regional_holding(Handoff::Owned).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owned_writer_close_preserves_its_original_census_while_holding_moves() {
    signed_regional_holding(Handoff::ClosedWriter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owned_writer_close_handoffs_the_exact_resident_idle_placement() {
    signed_regional_holding(Handoff::ClosedIdleWriter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_regional_park_and_wake_survives_loss_of_source_workers() {
    signed_regional_holding(Handoff::RegionalPark).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_regional_move_replaces_a_full_destination_before_fencing_the_source() {
    signed_regional_holding(Handoff::RegionalMove).await;
}

const CRASH_REPLAY_TEST: &str = "signed_cell_crash_replay_is_stable";
const CRASH_TRACE: &str = "RTDB_DST_CELL_CHILD_TRACE";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_cell_crash_replay_is_stable() {
    let seed = std::env::var("RTDB_DST_SEED").map_or(0, |seed| seed.parse::<u64>().unwrap());
    if let Some(trace) = std::env::var_os(CRASH_TRACE) {
        signed_regional_holding(Handoff::Crash { seed, trace: trace.into() }).await;
        return;
    }

    let output = tempfile::tempdir().unwrap();
    let mut traces = Vec::new();
    for name in ["run", "replay"] {
        let trace = output.path().join(name);
        let child = Command::new(std::env::current_exe().unwrap())
            .args([CRASH_REPLAY_TEST, "--exact", "--nocapture"])
            .env(CRASH_TRACE, &trace)
            .env("RTDB_DST_SEED", seed.to_string())
            .kill_on_drop(true).output();
        let child = tokio::time::timeout(Duration::from_secs(90), child).await
            .unwrap_or_else(|_| panic!("hosted cell {name} stalled on seed {seed}")).unwrap();
        assert!(child.status.success(), "hosted cell {name} on seed {seed}:\n{}\n{}",
            String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
        traces.push(std::fs::read_to_string(trace).unwrap());
    }
    assert_eq!(traces[0], traces[1], "hosted cell observations diverged on seed {seed}");
    if let Some(expected) = std::env::var_os("RTDB_DST_EXPECT_TRACE") {
        assert_eq!(std::fs::read_to_string(expected).unwrap(), traces[0]);
    }
    if let Some(directory) = std::env::var_os("RTDB_DST_ARTIFACTS") {
        let directory = PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(format!("rtdb-hosted-cell-{seed}.json")), &traces[0]).unwrap();
    }
}

enum Handoff {
    Local, Owned, ClosedWriter, ClosedIdleWriter, RegionalPark, RegionalMove,
    Crash { seed: u64, trace: PathBuf },
    #[cfg(feature = "dst")]
    Scheduled { schedule: dst::Schedule, trace: PathBuf },
}

impl Handoff {
    fn virtual_seed(&self) -> Option<u64> {
        match self {
            Self::Crash { seed, .. } => Some(*seed),
            #[cfg(feature = "dst")]
            Self::Scheduled { schedule, .. } => Some(schedule.seed),
            _ => None,
        }
    }

    fn scheduled(&self) -> bool {
        match self {
            #[cfg(feature = "dst")]
            Self::Scheduled { .. } => true,
            _ => false,
        }
    }
}

async fn signed_regional_holding(handoff: Handoff) {
    let delayed_clock = matches!(handoff, Handoff::Local);
    let close_writer = matches!(handoff, Handoff::ClosedWriter | Handoff::ClosedIdleWriter);
    let owned = close_writer || matches!(handoff, Handoff::Owned);
    let resident_idle = matches!(handoff, Handoff::ClosedIdleWriter);
    let root = tempfile::tempdir().unwrap();
    let directory = MemoryDirectory::new();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(listener, directory.clone(), stop.clone()));
    let (directory_address, clock_proxy) = if delayed_clock {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        (address, Some(tokio::spawn(lag_receiver_clock(listener, directory_address, stop.clone()))))
    } else {
        (directory_address, None)
    };

    #[cfg(feature = "dst")]
    let mut runtime = if handoff.scheduled() { Some(dst::Runtime::start(stop.clone()).await) } else { None };
    #[cfg(feature = "dst")]
    let broker = runtime.as_ref().map(|runtime| runtime.address);
    #[cfg(not(feature = "dst"))]
    let broker = None;
    #[cfg(feature = "dst")]
    let (directory_address, scheduled_proxy) = if let Some(runtime) = &runtime {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        (address, Some(runtime.proxy(listener, directory_address, stop.clone())))
    } else {
        (directory_address, None)
    };
    let mut options = Options::new([PRINCIPAL]).timed();
    if let Some(seed) = handoff.virtual_seed() { options = options.seed(seed); }
    #[cfg(feature = "dst")]
    let mut application = if handoff.scheduled() {
        let path = root.path().join(dst::JOURNAL_CLOCK);
        set_placement_time(&path, 0);
        Cluster::start_with_clock_offset_file(options, path).await.unwrap()
    } else {
        Cluster::start(options).await.unwrap()
    };
    #[cfg(not(feature = "dst"))]
    let mut application = Cluster::start(options).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let application_binding = root.path().join("application.json");
    let control_binding = root.path().join("control.json");
    binding(&application, &application_binding, genesis(&application, 23)).await;
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap()
        .namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("activation-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [7; 32]).unwrap();
    let cell_capabilities = Arc::new(rtdb_multi::capability::CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(cell_capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: std::env::var_os("RTDB_TEST_CELL_STORAGE_ROOT").map(PathBuf::from)
            .unwrap_or_else(|| root.path().join("objects")),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let application_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{application_config}server:\n  port: 0\n")).unwrap();
    let owner = owned.then(|| digest.as_ref().try_into().unwrap());
    let placement_time = root.path().join("placement-time");
    let mut nodes = if handoff.virtual_seed().is_some() {
        set_placement_time(&placement_time, 1_000);
        seeded_nodes(&environment, &node_config, root.path(), &placement_time, broker)
    } else {
        nodes(&environment, &node_config, root.path(), owner, resident_idle)
    };
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: Vec<_> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.role == MemberRole::Node).collect();
            if members.len() == 2 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{application_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n",
        keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "ab".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "1"])
        .spawn().unwrap();
    let authority = Uuid::new_v4();
    let route = json!({
        "operation": "active_binding", "token": token, "name": DATABASE, "authority": authority, "incarnation": 1,
        "org": "acme", "activation_authority": environment.authority, "control_connection_sha256": control_connection,
    });
    assert_eq!(installer_request(install_address, certificate.clone(), route.clone()).await, json!({
        "outcome": "inactive", "name": DATABASE, "authority": authority, "org": "acme",
    }));
    let mut admission = route.clone();
    admission["operation"] = json!("admit_install");
    admission["cell"] = json!(environment.cell);
    admission["attempt"] = json!(1);
    assert_eq!(installer_request(install_address, certificate.clone(), admission).await, json!({
        "outcome": "admitted", "name": DATABASE, "authority": authority, "org": "acme",
        "incarnation": 1, "cell": environment.cell, "attempt": 1,
    }));
    let selected = installer_request(install_address, certificate.clone(), route.clone()).await;
    let active_incarnation: Uuid = serde_json::from_value(selected["active_incarnation"].clone()).unwrap();
    assert!(!active_incarnation.is_nil());
    assert_ne!(active_incarnation, authority);
    let expected_route = json!({
        "outcome": "active_binding", "name": DATABASE, "authority": authority, "org": "acme",
        "active_incarnation": active_incarnation, "cell": environment.cell, "revision": 1,
    });
    assert_eq!(selected, expected_route);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pgwire = listener.local_addr().unwrap();
    let mut options = gateway::GatewayOptions::new(cell_capabilities);
    if handoff.virtual_seed().is_some() {
        options.placement_clock = file_placement_clock(placement_time.clone());
    }
    let flight_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight = flight_listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(flight_listener, directory.clone(), options.clone(), stop.clone()));
    let gateway_task = tokio::spawn(gateway::serve(listener, directory.clone(), options, stop.clone()));
    let (client, connection) = tokio_postgres::connect(&format!(
        "host={} port={} user=xtdb password=cell-test dbname={DATABASE}@{}", pgwire.ip(), pgwire.port(), authority.simple(),
    ), NoTls).await.unwrap();
    let connection = tokio::spawn(connection);
    client.simple_query("SELECT 1").await.unwrap();
    let checkpointed = write_item(flight, authority, 1, "checkpoint").await;
    if delayed_clock { write_scan_rows(flight, authority).await; }

    let placed = directory.deployment_by_name(DATABASE).await.unwrap().unwrap();
    assert_eq!(placed.id, authority.to_string());
    let source = placed.holder.clone().unwrap();
    let source_control = members.iter().find(|member| member.id == source).unwrap().control_address.as_ref().unwrap();
    #[cfg(feature = "dst")]
    if let Handoff::Scheduled { schedule, trace } = handoff {
        let source_member = members.iter().find(|member| member.id == source).unwrap();
        let successor = members.iter().find(|member| member.id != source).unwrap();
        let scenario = dst::HostedCell {
            root: root.path(), runtime: runtime.as_mut().unwrap(), directory: directory.as_ref(), cluster: &mut application, source: source_member,
            successor, placed: &placed, control: &control_key, flight, installation: authority,
            incarnation: active_incarnation, client: &client, checkpointed,
        };
        use futures::FutureExt;
        if let Err(failure) = std::panic::AssertUnwindSafe(scenario.run(&schedule, &trace)).catch_unwind().await {
            for member in [source_member, successor] {
                let log = std::fs::read_to_string(root.path().join(&member.availability_zone).join("node.log")).unwrap_or_default();
                for line in log.lines().rev().take(24) { eprintln!("{}: {line}", member.availability_zone); }
            }
            std::panic::resume_unwind(failure);
        }
        drop(client);
        connection.await.unwrap().unwrap();
        installer.kill().await.unwrap();
        for node in &mut nodes { node.kill().await.unwrap(); }
        stop.cancel();
        scheduled_proxy.unwrap().await.unwrap();
        runtime.take().unwrap().join().await;
        flight_task.await.unwrap().unwrap();
        gateway_task.await.unwrap().unwrap();
        directory_task.await.unwrap().unwrap();
        application.shutdown().await.unwrap();
        activation.shutdown().await.unwrap();
        return;
    }
    let response = control::call(source_control, &Request::MaintainApplication {
        name: DATABASE.into(), parked: None,
    }, Duration::from_secs(30), &control_key).await.unwrap();
    assert!(matches!(response, Response::ApplicationMaintained { manifest: Some(_) }), "{response:?}");
    assert_eq!(query_labels(&client, "SELECT label FROM items WHERE _id = 1").await, ["checkpoint"]);

    let suffix = write_item(flight, authority, 2, "suffix").await;
    assert_eq!(query_labels(&client, "SELECT label FROM items ORDER BY _id").await, ["checkpoint", "suffix"]);
    if matches!(handoff, Handoff::RegionalPark | Handoff::RegionalMove) {
        drop(client);
        connection.await.unwrap().unwrap();
        let warm = matches!(handoff, Handoff::RegionalMove);
        if !warm {
            for node in &mut nodes { node.kill().await.unwrap(); }
        }
        wake_in_another_cell(
            &environment, &directory, &node_config, &gateway_config, &token_file, install_address, &certificate,
            route, active_incarnation, flight, [checkpointed, suffix], &stop, warm,
        ).await;
        if warm {
            for node in &mut nodes { node.kill().await.unwrap(); }
        }
        installer.kill().await.unwrap();
        stop.cancel();
        flight_task.await.unwrap().unwrap();
        gateway_task.await.unwrap().unwrap();
        directory_task.await.unwrap().unwrap();
        application.shutdown().await.unwrap();
        activation.shutdown().await.unwrap();
        return;
    }
    let destination = &members.iter().find(|member| member.id != source).unwrap().id;
    if let Handoff::Crash { seed, trace } = handoff {
        drop(client);
        connection.await.unwrap().unwrap();
        let slot = (seed % 3) as usize;
        let keeper = application.keepers()[slot];
        application.stop(keeper).await.unwrap();
        let holder = directory.member(&source).await.unwrap().unwrap();
        let index = holder.availability_zone.strip_prefix("fixture-").unwrap().parse::<usize>().unwrap();
        nodes.swap_remove(index).kill().await.unwrap();
        let expired = directory.member(&source).await.unwrap().unwrap().lease_expires_at_ms;
        assert!(expired > 1_000);
        set_placement_time(&placement_time, expired);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !directory.member(destination).await.unwrap().unwrap().is_live(expired) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("successor did not renew against the advanced clock");
        assert_eq!(admin::reap_members_at(directory.as_ref(), expired, Duration::ZERO).await.unwrap(), 1);
        assert_eq!(directory.member(&source).await.unwrap().unwrap().state, MemberState::Dead);

        for receipt in [checkpointed, suffix] {
            let readback = flight_receipt(flight, authority, "rtdb.v1.TxStatus", v1::TxStatusRequest { key: receipt.key.clone() }).await;
            assert_eq!(readback.key, receipt.key);
            assert_eq!(readback.basis, receipt.basis);
            assert_eq!(readback.system_time_micros, receipt.system_time_micros);
        }

        let (client, connection) = tokio_postgres::connect(&format!(
            "host={} port={} user=xtdb password=cell-test dbname={DATABASE}@{}", pgwire.ip(), pgwire.port(), authority.simple(),
        ), NoTls).await.unwrap();
        let connection = tokio::spawn(connection);
        let after_crash = query_labels(&client, "SELECT label FROM items ORDER BY _id").await;
        assert_eq!(after_crash, ["checkpoint", "suffix"]);
        let recovered = directory.deployment_by_name(DATABASE).await.unwrap().unwrap();
        assert_eq!(recovered.holder.as_ref(), Some(destination));
        assert!(recovered.epoch > placed.epoch);

        application.restart(keeper).await.unwrap();
        let label = format!("healed-{seed}");
        let request = item_transaction(3, &label);
        let receipt = flight_receipt(flight, authority, "rtdb.v1.Transact", request.clone()).await;
        let replayed = flight_receipt(flight, authority, "rtdb.v1.Transact", request).await;
        assert_eq!(receipt.key, replayed.key);
        assert_eq!(receipt.basis, replayed.basis);
        assert_eq!(receipt.system_time_micros, replayed.system_time_micros);
        let after_heal = query_labels(&client, "SELECT label FROM items ORDER BY _id").await;
        assert_eq!(after_heal, ["checkpoint", "suffix", label.as_str()]);
        std::fs::write(trace, serde_json::to_vec_pretty(&json!({
            "schema_version": 1,
            "seed": seed,
            "keeper_stopped": slot,
            "observations": [
                json!("checkpoint_published"),
                json!("suffix_acknowledged"),
                json!("source_process_killed"),
                json!({"placement_time_advanced_to_expiry": expired}),
                json!("source_lease_reaped"),
                json!({"successor_reopened_with_one_keeper_down": after_crash}),
                json!("original_receipts_replayed"),
                json!("keeper_restarted"),
                json!({"new_write_retried_and_visible": after_heal}),
            ],
        })).unwrap()).unwrap();

        drop(client);
        connection.await.unwrap().unwrap();
        installer.kill().await.unwrap();
        for node in &mut nodes { node.kill().await.unwrap(); }
        stop.cancel();
        flight_task.await.unwrap().unwrap();
        gateway_task.await.unwrap().unwrap();
        directory_task.await.unwrap().unwrap();
        application.shutdown().await.unwrap();
        activation.shutdown().await.unwrap();
        return;
    }
    let mut overlapping_writes = Vec::new();
    if owned {
        if resident_idle {
            tokio::time::timeout(Duration::from_secs(8), async {
                loop {
                    let held = directory.deployment(&authority.to_string()).await.unwrap().unwrap();
                    assert_eq!(held.holder.as_ref(), Some(&source));
                    if held.is_resident_idle() {
                        assert!(held.epoch > placed.epoch);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }).await.unwrap();
        }
        let operation = Uuid::new_v4();
        let mut original = admin::observe_holder(directory.as_ref(), authority, 1).await.unwrap();
        let mut saved_census = None;
        if close_writer {
            use rtdb_multi::writer_quiescence::{OwnedWriterClose, quiesce_owned_writer};
            let mut member = directory.member(&source).await.unwrap().unwrap();
            let writer = member.assigned_writer.as_mut().unwrap();
            assert_eq!(writer.admission, WriterAdmission::Used);
            let close = OwnedWriterClose {
                assignment: writer.assignment.clone(), operation, reservation: Uuid::new_v4(),
                membership_revision: 3, successor: destination.clone(),
            };
            writer.admission = WriterAdmission::Closing { operation, reservation: close.reservation, membership_revision: close.membership_revision };
            member.state = MemberState::Draining;
            let revision = member.version;
            assert!(directory.replace_member(member, revision).await.unwrap().applied().is_some());
            let census = quiesce_owned_writer(directory.as_ref(), &close, &control_key).await.unwrap();
            assert_eq!(census.holdings.len(), 1);
            assert_eq!(census.holdings[0].authority, authority);
            assert_eq!(census.holdings[0].epoch, original.epoch);
            assert_eq!(census.holdings[0].holder, source);
            if resident_idle {
                let unchanged = directory.deployment(&authority.to_string()).await.unwrap().unwrap();
                assert!(unchanged.is_resident_idle());
                assert_eq!(unchanged.epoch, census.holdings[0].epoch);
            }
            for call in [Request::Activate { name: DATABASE.into() }, Request::Park { name: DATABASE.into() }] {
                let reply = control::call(source_control, &call, Duration::from_secs(5), &control_key).await.unwrap();
                assert!(matches!(reply, Response::Refused { code, .. } if code == "rtdb.multi/owned-writer-closing"));
            }
            if !resident_idle {
                let reply = tokio::time::timeout(Duration::from_secs(5), client.simple_query("SELECT 1")).await.unwrap();
                assert!(reply.is_err(), "an existing client session kept serving after its writer closed");
            }
            original = census.holdings[0].clone();
            saved_census = Some(census);
        }
        let mut request = rtdb_multi::holder_handoff_evidence::HoldingHandoffRequest {
            original, operation, target: destination.clone(),
        };
        let settled = admin::move_owned_holding(directory.as_ref(), &request, &control_key).await.unwrap();
        let reader = StreamJournal::for_cluster(&application, PRINCIPAL).unwrap();
        let certified = reader.cut(settled.release.cut.stream, settled.release.cut.through).await.unwrap();
        assert_eq!(certified.root(), settled.release.cut.root);
        assert_eq!(&settled.successor.holder, destination);
        assert_eq!(settled.successor.epoch, request.original.epoch + 2);
        let pinned = directory.deployment(&authority.to_string()).await.unwrap().unwrap();
        assert!(pinned.has_current_writer_handoff_pin());
        let pin = pinned.writer_handoff_pin.unwrap();
        assert_eq!(pin.operation, operation);
        assert_eq!(pin.hold, settled.release.hold);
        assert_eq!(pin.target_epoch, settled.successor.epoch);
        assert_eq!(&pin.target, destination);
        let target_control = members.iter().find(|member| &member.id == destination).unwrap().control_address.as_ref().unwrap();
        let park = control::call(target_control, &Request::Park { name: DATABASE.into() }, Duration::from_secs(5), &control_key).await.unwrap();
        assert!(matches!(park, Response::Refused { code, .. } if code == "rtdb.multi/holding-handoff-pinned"));
        if !close_writer {
            assert_eq!(admin::move_deployment(directory.as_ref(), DATABASE, &source, &control_key).await.unwrap_err().code,
                       "rtdb.multi/holding-handoff-pinned");
        }
        let unrelated = serde_json::from_value(json!({
            "moved": {"record": [1], "inclusion": [2]}, "completed": {"record": [3], "inclusion": [4]},
        })).unwrap();
        assert!(admin::settle_owned_holding(directory.as_ref(), authority, &unrelated, &control_key).await.is_err());
        assert!(directory.deployment(&authority.to_string()).await.unwrap().unwrap().has_current_writer_handoff_pin());
        let replayed = admin::move_owned_holding(directory.as_ref(), &request, &control_key).await.unwrap();
        assert_eq!(replayed.release, settled.release);
        assert_eq!(replayed.successor.epoch, settled.successor.epoch);
        if let Some(census) = saved_census {
            let reopened = rtdb_multi::writer_quiescence::quiesce_owned_writer(directory.as_ref(), &census.request, &control_key).await.unwrap();
            assert_eq!(census, reopened);
        }
        request.operation = Uuid::new_v4();
        assert!(admin::move_owned_holding(directory.as_ref(), &request, &control_key).await.is_err());
    } else {
        let original = admin::observe_holder(directory.as_ref(), authority, 1).await.unwrap();
        let (mut former_flight, former_bearer) = flight_session(flight, authority).await;
        let stale_directory = MemoryDirectory::new();
        let mut stale_member = directory.member(&source).await.unwrap().unwrap();
        stale_member.lease_expires_at_ms = i64::MAX;
        stale_directory.register_member(stale_member).await.unwrap();
        stale_directory.create_deployment(placed.clone()).await.unwrap();
        let stale_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stale_address = stale_listener.local_addr().unwrap();
        let stale_stop = stop.child_token();
        let stale_options = gateway::GatewayOptions::new(control_key.0.clone());
        let stale_gateway = tokio::spawn(flight_gateway::serve(stale_listener, stale_directory, stale_options, stale_stop.clone()));
        let finished = CancellationToken::new();
        let (acknowledged, moved) = tokio::join!(
            async {
                let mut acknowledged = Vec::new();
                for id in 10.. {
                    let label = format!("during-move-{id}");
                    match request_receipt(&mut former_flight, &former_bearer, "rtdb.v1.Transact", item_transaction(id, &label)).await {
                        Ok(receipt) => acknowledged.push((id, label, receipt)),
                        Err(status) if status.code() == tonic::Code::Unavailable => break,
                        Err(status) => panic!("Flight write during handoff: {status}"),
                    }
                    if finished.is_cancelled() { break; }
                }
                acknowledged
            },
            async {
                let moved = admin::move_observed_holder(directory.as_ref(), &original, destination, &control_key).await;
                finished.cancel();
                moved
            },
        );
        let moved = moved.unwrap();
        assert_eq!(&moved.holder, destination);
        assert!(moved.epoch > original.epoch);
        let stale = request_receipt(&mut former_flight, &former_bearer, "rtdb.v1.Transact", item_transaction(4, "stale")).await.unwrap_err();
        assert_eq!(stale.code(), tonic::Code::Unavailable);
        assert_eq!(stale.message(), "The Flight SQL placement changed. Establish a new session.");
        let channel = tonic::transport::Channel::from_shared(format!("http://{stale_address}"))
            .unwrap().connect().await.unwrap();
        let refused = request_receipt(&mut FlightServiceClient::new(channel), &former_bearer,
                                      "rtdb.v1.Transact", item_transaction(5, "stale-directory")).await.unwrap_err();
        assert!(matches!(refused.code(), tonic::Code::Unauthenticated | tonic::Code::Unavailable), "{refused}");
        assert_ne!(refused.message(), stale.message());
        assert!(matches!(control::call(source_control, &Request::Ping, Duration::from_secs(5), &control_key).await.unwrap(), Response::Done));
        stale_stop.cancel();
        stale_gateway.await.unwrap().unwrap();
        overlapping_writes = acknowledged;
    }
    let moved = directory.deployment_by_name(DATABASE).await.unwrap().unwrap();
    assert_eq!(moved.holder.as_ref(), Some(destination));
    assert!(moved.epoch > placed.epoch);
    assert_eq!(query_labels(&client, "SELECT label FROM items WHERE _id = 2").await, ["suffix"]);
    assert_eq!(query_labels(&client, "SELECT label FROM items WHERE _id = 1").await, ["checkpoint"]);
    let successor = write_item(flight, authority, 3, "successor").await;
    assert_eq!(query_labels(&client, "SELECT label FROM items WHERE _id = 3").await, ["successor"]);
    let mut labels = vec!["checkpoint".to_owned(), "suffix".to_owned(), "successor".to_owned()];
    labels.extend(overlapping_writes.iter().map(|(_, label, _)| label.clone()));
    assert_eq!(query_labels(&client, "SELECT label FROM items WHERE _id < 10 ORDER BY _id").await, labels[..3]);
    if delayed_clock {
        let domain = moved.storage_namespaces.unwrap().objects;
        let receiver = directory.receiver_clock(domain).await.unwrap().unwrap();
        assert!(receiver.instant.0 < successor.system_time_micros);
        let clock_sql = "SELECT CAST(CURRENT_TIMESTAMP AS VARCHAR)";
        let clock_micros = |clock: &str| {
            rtdb_types::parse_sql_timestamp_instant(clock, "UTC").unwrap().as_micros().unwrap().0
        };
        client.batch_execute("BEGIN READ ONLY").await.unwrap();
        let pinned = query_labels(&client, clock_sql).await;
        assert_eq!(clock_micros(&pinned[0]), successor.system_time_micros);
        let historical = &pinned[0];
        let update = write_item(flight, authority, 3, "updated").await;
        assert!(update.system_time_micros > successor.system_time_micros);
        assert_eq!(query_labels(&client, "SELECT label FROM items WHERE _id = 3").await, ["successor"]);
        assert_eq!(query_labels(&client, clock_sql).await, pinned);
        client.batch_execute("COMMIT").await.unwrap();
        assert_eq!(query_labels(&client, "SELECT label FROM items WHERE _id = 3").await, ["updated"]);
        client.batch_execute(&format!("BEGIN READ ONLY WITH (SNAPSHOT_TIME = TIMESTAMP WITH TIME ZONE '{historical}', CLOCK_TIME = TIMESTAMP WITH TIME ZONE '2000-01-01T00:00:00Z')")).await.unwrap();
        assert_eq!(query_labels(&client, "SELECT label FROM items FOR ALL VALID_TIME WHERE _id = 3").await, ["successor"]);
        assert_eq!(clock_micros(&query_labels(&client, clock_sql).await[0]), 946_684_800_000_000);
        client.batch_execute("COMMIT").await.unwrap();
        assert_eq!(query_labels(&client, "SELECT CAST(n AS VARCHAR) FROM scan_rows WHERE _id = 1").await, ["1"]);
        let full = query_labels(&client, "SELECT payload FROM scan_rows WHERE _id = 1").await;
        assert_eq!(full.len(), 1);
        assert_eq!(full[0].len(), 1024);
        assert_eq!(query_labels(&client, "SELECT count(payload) * 10000 + sum(n) FROM scan_rows WHERE n < 16").await, ["120120"]);
        assert_eq!(query_labels(&client, "SELECT count(DISTINCT payload) FROM scan_rows WHERE n < 16").await, ["12"]);
        assert_eq!(query_labels(&client, "SELECT CAST(length(payload) AS VARCHAR) FROM scan_rows WHERE n = 1").await, ["1024"]);
        let replacement = v1::Row { cells: [
            ("_id".into(), scalar(Arc::new(Int64Array::from(vec![1])))),
            ("n".into(), scalar(Arc::new(Int64Array::from(vec![4096])))),
        ].into(), ..Default::default() };
        let request = v1::TransactRequest {
            key: Uuid::new_v4().as_bytes().to_vec(),
            ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
                branch: "main".into(), table: "scan_rows".into(), rows: vec![replacement], ..Default::default()
            })) }],
            ..Default::default()
        };
        flight_receipt(flight, authority, "rtdb.v1.Transact", request).await;
        assert_eq!(query_labels(&client, "SELECT count(payload) * 10000 + sum(n) FROM scan_rows WHERE n < 16").await, ["110119"]);
        assert!(query_labels(&client, "SELECT payload FROM scan_rows WHERE n = 1").await.is_empty());
        let mut new_table = item_transaction(1, "full recovery");
        let Some(v1::op::Op::Put(put)) = &mut new_table.ops[0].op else { unreachable!(); };
        put.table = "recovery_probe".into();
        flight_receipt(flight, authority, "rtdb.v1.Transact", new_table).await;
        assert_eq!(query_labels(&client, "SELECT label FROM recovery_probe WHERE _id = 1").await, ["full recovery"]);
        assert_eq!(query_labels(&client, "SELECT count(DISTINCT payload) FROM scan_rows WHERE n < 16").await, ["11"]);
    }
    let acknowledged_ids = overlapping_writes.iter().map(|(id, _, _)| id.to_string()).collect::<Vec<_>>();
    if !acknowledged_ids.is_empty() {
        let sql = format!("SELECT label FROM items WHERE _id IN ({}) ORDER BY _id", acknowledged_ids.join(","));
        assert_eq!(query_labels(&client, &sql).await, labels[3..]);
    }
    for committed in [checkpointed, suffix, successor].into_iter().chain(overlapping_writes.into_iter().map(|(_, _, receipt)| receipt)) {
        let retry = v1::TxStatusRequest { key: committed.key.clone() };
        let replayed = flight_receipt(flight, authority, "rtdb.v1.TxStatus", retry).await;
        assert_eq!(replayed.key, committed.key);
        assert_eq!(replayed.basis, committed.basis);
        assert_eq!(replayed.system_time_micros, committed.system_time_micros);
    }
    assert_eq!(installer_request(install_address, certificate, route).await, expected_route);

    drop(client);
    connection.await.unwrap().unwrap();
    installer.kill().await.unwrap();
    for node in &mut nodes { node.kill().await.unwrap(); }
    stop.cancel();
    if let Some(clock_proxy) = clock_proxy { clock_proxy.await.unwrap(); }
    flight_task.await.unwrap().unwrap();
    gateway_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    application.shutdown().await.unwrap();
    activation.shutdown().await.unwrap();
}

async fn wake_in_another_cell(
    source: &Environment, source_directory: &MemoryDirectory, node_config: &Path, gateway_config: &Path,
    token_file: &Path, source_installer: std::net::SocketAddr, certificate: &CertificateDer<'static>,
    route: serde_json::Value, incarnation: Uuid, source_flight: std::net::SocketAddr,
    receipts: [v1::Receipt; 2], stop: &CancellationToken, warm: bool,
) {
    let installation = serde_json::from_value(route["authority"].clone()).unwrap();
    let mut receipts = Vec::from(receipts);
    let target_files = tempfile::tempdir().unwrap();
    let directory = MemoryDirectory::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = Environment {
        directory: listener.local_addr().unwrap().to_string(),
        objects: source.objects.clone(), vault: source.vault.clone(), control_binding: source.control_binding.clone(),
        cell_secret: source.cell_secret.clone(), authority: source.authority.clone(), cell: Uuid::new_v4().to_string(),
    };
    let target_stop = stop.child_token();
    let directory_task = tokio::spawn(rtdb_directory::serve(listener, directory.clone(), target_stop.clone()));
    let mut nodes = nodes(&target, node_config, target_files.path(), None, false);
    let target_installer = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let mut installer = target.process("gateway", gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &target_installer.to_string()])
        .arg("--install-token-file").arg(token_file)
        .args(["--install-org", "acme", "--install-capacity", "1"])
        .spawn().unwrap();

    let park = json!({"operation_id": Uuid::new_v4(), "binding": {"incarnation": incarnation, "revision": 1},
        "cell": source.cell, "serving_epoch": 0});
    let mut park_request = route.clone();
    park_request["operation"] = json!("park_regional");
    park_request["cell"] = json!(target.cell);
    park_request["park"] = park.clone();
    let wake = json!({"operation_id": Uuid::new_v4(), "attempt": if warm { 2 } else { 1 }, "park": park, "cell": target.cell});
    let mut request = route.clone();
    request["operation"] = json!(if warm { "move_regional" } else { "wake_regional" });
    request["cell"] = json!(target.cell);
    request["wake"] = wake.clone();
    let expected = json!({"outcome": "regional_awake", "order": wake, "serving_epoch": 1});
    if warm {
        let blocked_directory = MemoryDirectory::new();
        blocked_directory.admit_deployment(DeploymentRecord::new("busy", "acme", 0), 1).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let blocked = Environment {
            directory: listener.local_addr().unwrap().to_string(),
            objects: source.objects.clone(), vault: source.vault.clone(), control_binding: source.control_binding.clone(),
            cell_secret: source.cell_secret.clone(), authority: source.authority.clone(), cell: Uuid::new_v4().to_string(),
        };
        let blocked_stop = stop.child_token();
        let blocked_directory_task = tokio::spawn(rtdb_directory::serve(listener, blocked_directory.clone(), blocked_stop.clone()));
        let blocked_installer = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let mut blocked_gateway = blocked.process("gateway", gateway_config)
            .args(["--listen", "127.0.0.1:0", "--install-listen", &blocked_installer.to_string()])
            .arg("--install-token-file").arg(token_file)
            .args(["--install-org", "acme", "--install-capacity", "1"])
            .spawn().unwrap();
        let previous_operation = Uuid::new_v4();
        let previous = json!({"operation_id": previous_operation, "attempt": 1, "park": park, "cell": blocked.cell});
        let mut blocked_move = request.clone();
        blocked_move["cell"] = json!(blocked.cell);
        blocked_move["wake"] = previous.clone();
        assert_eq!(installer_request(blocked_installer, certificate.clone(), blocked_move.clone()).await["outcome"], "deferred");
        let still_serving = installer_request(source_installer, certificate.clone(), route.clone()).await;
        assert_eq!(still_serving["cell"], json!(source.cell));
        assert_eq!(still_serving["active_incarnation"], json!(incarnation));
        let mut read_park = route.clone();
        read_park["operation"] = json!("park_state");
        assert_eq!(installer_request(source_installer, certificate.clone(), read_park).await, json!({
            "outcome": "regional_park_state", "order": park, "closing": false, "selected_wake": previous,
        }));
        let replacement = json!({"previous": previous, "next": wake});
        let mut replace = route.clone();
        replace["operation"] = json!("replace_regional_wake");
        replace["cell"] = json!(target.cell);
        replace["replacement"] = replacement.clone();
        assert_eq!(installer_request(target_installer, certificate.clone(), replace).await,
            json!({"outcome": "regional_wake_replaced", "replacement": replacement}));
        let mut release = blocked_move.clone();
        release["operation"] = json!("release_regional_wake");
        let released = json!({"outcome": "regional_wake_released", "order": previous});
        assert_eq!(installer_request(blocked_installer, certificate.clone(), release.clone()).await, released);
        assert_eq!(installer_request(blocked_installer, certificate.clone(), release).await, released);
        let vacant = blocked_directory.deployment_by_name(DATABASE).await.unwrap().unwrap();
        assert_eq!(vacant.lifecycle, Lifecycle::Vacant);
        assert_eq!(vacant.regional_placement, Some(RegionalPlacement {
            epoch: NonZeroU64::MIN, operation: previous_operation,
        }));
        assert_eq!(installer_request(blocked_installer, certificate.clone(), blocked_move).await["outcome"], "refused");
        assert_eq!(blocked_directory.deployment_by_name(DATABASE).await.unwrap().unwrap(), vacant);
        assert_eq!(blocked_directory.deployment_occupancy().await.unwrap(), 1);
        assert_eq!(installer_request(source_installer, certificate.clone(), route.clone()).await, still_serving);
        receipts.push(write_item(source_flight, installation, 4, "during staging").await);
        blocked_gateway.kill().await.unwrap();
        blocked_stop.cancel();
        blocked_directory_task.await.unwrap().unwrap();
    } else {
        let parked = installer_request(target_installer, certificate.clone(), park_request.clone()).await;
        assert_eq!(parked["outcome"], "regional_parked", "{parked:?}");
        assert_eq!(parked["order"], park);
        assert_eq!(installer_request(target_installer, certificate.clone(), route.clone()).await["outcome"], "inactive");
        let mut read_park = route.clone();
        read_park["operation"] = json!("park_state");
        assert_eq!(installer_request(target_installer, certificate.clone(), read_park).await, json!({
            "outcome": "regional_park_state", "order": park, "closing": true, "through": parked["through"],
        }));
    }
    assert_eq!(installer_request(target_installer, certificate.clone(), request.clone()).await, expected);
    assert_eq!(installer_request(target_installer, certificate.clone(), request).await, expected);
    park_request["cell"] = json!(source.cell);
    assert_eq!(installer_request(source_installer, certificate.clone(), park_request).await["outcome"], "regional_parked");
    assert_eq!(source_directory.deployment_occupancy().await.unwrap(), 0);
    assert_eq!(source_directory.deployment_by_name(DATABASE).await.unwrap().unwrap().lifecycle, Lifecycle::Vacant);
    if !warm {
        let operation = Uuid::new_v4();
        let mut interrupted = source_directory.deployment_by_name(DATABASE).await.unwrap().unwrap();
        interrupted.lifecycle = Lifecycle::Restoring;
        interrupted.regional_placement = Some(RegionalPlacement { epoch: NonZeroU64::MIN, operation });
        let version = interrupted.version;
        source_directory.admit_replacement(interrupted, version, 1).await.applied().unwrap();
        let mut losing = route.clone();
        losing["operation"] = json!("wake_regional");
        losing["cell"] = json!(source.cell);
        losing["wake"] = json!({"operation_id": operation, "attempt": 1, "park": wake["park"], "cell": source.cell});
        assert_eq!(installer_request(source_installer, certificate.clone(), losing).await["outcome"], "refused");
        assert_eq!(source_directory.deployment_occupancy().await.unwrap(), 0);
    }
    assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
    let active = installer_request(source_installer, certificate.clone(), route.clone()).await;
    assert_eq!(active["serving_epoch"], 1);
    assert_eq!(active["serving_operation"], wake["operation_id"]);
    assert_eq!(active["active_incarnation"], json!(incarnation));
    assert_eq!(active["cell"], json!(target.cell));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight = listener.local_addr().unwrap();
    let capabilities = Arc::new(rtdb_multi::capability::CellSecret::from_file(&target.cell_secret).unwrap());
    let options = gateway::GatewayOptions::new(capabilities);
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), options, target_stop.clone()));
    write_item(flight, installation, 3, "target").await;
    for receipt in receipts {
        let replayed = flight_receipt(flight, installation, "rtdb.v1.TxStatus", v1::TxStatusRequest { key: receipt.key.clone() }).await;
        assert_eq!(replayed.basis, receipt.basis);
        assert_eq!(replayed.system_time_micros, receipt.system_time_micros);
    }
    for node in &mut nodes { node.kill().await.unwrap(); }
    installer.kill().await.unwrap();
    target_stop.cancel();
    flight_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
}

#[test]
fn guarded_cell_requires_placement_plan_path() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .args(["node", "--placement-capacity-plan"]).output().unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--placement-capacity-plan is required"), "{stderr}");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn guarded_cell_keeps_acknowledged_writes_through_loss_of_a_zone() {
    guarded_cell_zone_loss(false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn dynamic_protected_placement_scales_drains_and_recovers_active_writers() {
    guarded_cell_zone_loss(true).await;
}

#[cfg(unix)]
async fn guarded_cell_zone_loss(dynamic: bool) {
    use std::{collections::BTreeMap, os::unix::fs::PermissionsExt, time::Instant};

    let root = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(listener, directory.clone(), stop.clone()));

    let mut application = Cluster::start(Options::new([PRINCIPAL]).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 29)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("activation-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [13; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..5).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["fixture-a", "fixture-a", "fixture-b", "fixture-c", "fixture-b"];
    let backups = [2, 3, 0, 1];
    let installations: Vec<_> = (0..8).map(|index| (format!("shop-{index}"), Uuid::new_v4(), index / 2)).collect();
    let workers: BTreeMap<_, _> = addresses.iter().zip(zones).map(|(address, zone)| (address, json!({
        "zone": zone, "pool": "general", "engine_version": env!("CARGO_PKG_VERSION"),
        "capacity": { "memory_bytes": 4 * (8 << 20), "cpu_millis_per_second": 400, "replay_bytes": 4 * (8 << 20) },
    }))).collect();
    let assignments: BTreeMap<_, _> = installations.iter().map(|(_, installation, primary)| (installation, json!({
        "incarnation": 1, "primary": addresses[*primary], "backup": addresses[backups[*primary]],
        "demand": { "memory_bytes": 8 << 20, "cpu_millis_per_second": 100, "replay_bytes": 8 << 20 },
    }))).collect();
    let plan = root.path().join("placement.json");
    std::fs::write(&plan, json!({ "workers": workers, "installations": assignments }).to_string()).unwrap();
    std::fs::set_permissions(&plan, std::fs::Permissions::from_mode(0o600)).unwrap();
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    let installation_memory_bytes = 32 << 20;
    let warm_replica_bytes = (installations.len() * installation_memory_bytes).to_string();
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 6 * installation_memory_bytes, "cpu_millis_per_second": 600, "replay_bytes": 6 * (8 << 20) })),
        (&demand, json!({ "memory_bytes": installation_memory_bytes, "cpu_millis_per_second": 100, "replay_bytes": 8 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let start_controller = || {
        let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
        controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
            .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret);
        if dynamic { controller.arg("--protected-placement").arg(&demand); }
        controller.spawn().unwrap()
    };
    let mut controller = dynamic.then(start_controller);
    drop(sockets);
    let spawn_worker = |index: usize| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]]);
        if dynamic { command.arg("--placement-capacity").arg(&budgets).args(["--warm-replica-bytes", &warm_replica_bytes]); }
        else { command.arg("--placement-capacity-plan").arg(&plan); }
        command.spawn().unwrap()
    };
    let mut nodes: Vec<_> = (0..4).map(spawn_worker).collect();
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 4 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "ab".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "8"])
        .spawn().unwrap();
    for (name, authority, _) in &installations {
        let response = installer_request(install_address, certificate.clone(), json!({
            "operation": "admit_install", "token": token, "name": name, "authority": authority,
            "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
            "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": 1,
        })).await;
        assert_eq!(response["outcome"], "admitted", "{response}");
    }

    if dynamic {
        tokio::time::timeout(Duration::from_secs(30), async {
            while directory.capacity_state().await.unwrap().routes.len() != 8 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("the controller did not assign initial protected routes");
    }
    if dynamic {
        let sockets: Vec<_> = (0..2).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
        let endpoints: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap()).collect();
        drop(sockets);
        let mut gateways: Vec<_> = endpoints.iter().map(|endpoint| environment.process("gateway", &gateway_config)
            .args(["--listen", "127.0.0.1:0", "--flight-listen", &endpoint.to_string()]).spawn().unwrap()).collect();
        let connect = |endpoint| {
            let certificate = certificate.clone();
            async move {
                let certificate = tonic::transport::Certificate::from_pem(X509::from_der(&certificate).unwrap().to_pem().unwrap());
                let tls = tonic::transport::ClientTlsConfig::new().domain_name("localhost").ca_certificate(certificate);
                let endpoint = tonic::transport::Endpoint::from_shared(format!("https://{endpoint}")).unwrap().tls_config(tls).unwrap();
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        if let Ok(channel) = endpoint.connect().await { break FlightServiceClient::new(channel); }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }).await.unwrap()
            }
        };
        let mut second = connect(endpoints[1]).await;
        drop(connect(endpoints[0]).await);
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = proxy.local_addr().unwrap();
        let primary = endpoints[0];
        let cut_return_path = CancellationToken::new();
        let cut = cut_return_path.clone();
        let (paused, observer) = tokio::sync::oneshot::channel();
        let relay = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
            let (mut client, _) = proxy.accept().await.unwrap();
            let mut gateway = TcpStream::connect(primary).await.unwrap();
            let (mut from_client, mut to_client) = client.split();
            let (mut from_gateway, mut to_gateway) = gateway.split();
            tokio::select! {
                _ = tokio::io::copy(&mut from_client, &mut to_gateway) => {},
                _ = async {
                    tokio::select! {
                        biased;
                        _ = cut.cancelled() => {},
                        _ = tokio::io::copy(&mut from_gateway, &mut to_client) => return,
                    }
                    paused.send(()).unwrap();
                    std::future::pending::<()>().await;
                } => {}
            }
        }));
        let mut first = connect(proxy_address).await;
        let (name, installation, _) = &installations[0];
        let bearer = open_flight_session(&mut first, name, *installation).await.unwrap();
        let transaction = item_transaction(50_000, "gateway-death");
        let held = directory.deployment_by_name(name).await.unwrap().unwrap();
        cut_return_path.cancel();
        observer.await.unwrap();
        let submitted = transaction.clone();
        let token = bearer.clone();
        let pending = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
            request_receipt(&mut first, &token, "rtdb.v1.Transact", submitted).await
        }));
        let witness = v1::TxStatusRequest { key: transaction.key.clone() };
        let original = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                match request_receipt(&mut second, &bearer, "rtdb.v1.TxStatus", witness.clone()).await {
                    Ok(receipt) => break receipt,
                    Err(error)
                        if matches!(error.code(), tonic::Code::NotFound | tonic::Code::Unavailable)
                            || is_transaction_pending(&error) => (),
                    Err(error) => panic!("Could not witness the gateway write: {error}"),
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("The write did not commit while its response path was cut");
        assert!(!pending.is_finished());
        gateways[0].start_kill().unwrap();
        assert!(!gateways[0].wait().await.unwrap().success());
        drop(relay);
        assert!(pending.await.unwrap().is_err());
        let retried = request_receipt(&mut second, &bearer, "rtdb.v1.Transact", transaction).await.unwrap();
        assert_eq!(retried, original);
        let current = directory.deployment_by_name(name).await.unwrap().unwrap();
        assert_eq!((held.holder, held.epoch), (current.holder, current.epoch));
        gateways[1].kill().await.unwrap();
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));
    let mut sessions = Vec::new();
    let mut before = BTreeMap::new();
    let mut tail_positions = BTreeMap::new();
    for (name, installation, primary) in &installations {
        let (mut flight, bearer) = flight_session_for(flight_address, name, *installation).await;
        let checkpointed = request_receipt(&mut flight, &bearer, "rtdb.v1.Transact", item_transaction(1, "checkpoint")).await.unwrap();
        let held = directory.deployment_by_name(name).await.unwrap().unwrap();
        if dynamic {
            let state = directory.capacity_state().await.unwrap();
            assert_eq!(held.holder.as_ref(), Some(&state.routes[&held.id].primary));
        } else {
            assert_eq!(held.holder.as_ref().unwrap(), &members[&addresses[*primary]]);
        }
        if !dynamic && *primary < 2 {
            let response = control::call(&addresses[*primary], &Request::MaintainApplication {
                name: name.clone(), parked: None,
            }, Duration::from_secs(20), &control_key).await.unwrap();
            assert!(matches!(response, Response::ApplicationMaintained { manifest: Some(_) }), "{response:?}");
        }
        let suffix = request_receipt(&mut flight, &bearer, "rtdb.v1.Transact", item_transaction(2, "tail")).await.unwrap();
        let basis = rtdb_types::rtdb_v1::Basis::from_bytes(&suffix.basis.as_ref().unwrap().value).unwrap();
        tail_positions.insert(name.clone(), basis.position());
        before.insert(name.clone(), held);
        sessions.push((name.clone(), *installation, flight, bearer, vec![checkpointed, suffix]));
    }

    let name = &installations[0].0;
    if !dynamic {
        let refused = admin::move_deployment(directory.as_ref(), name, &members[&addresses[2]], &control_key).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.multi/not-claimable");
        let still_held = directory.deployment_by_name(name).await.unwrap().unwrap();
        assert_eq!(still_held.holder, before[name].holder);
        assert_eq!(still_held.epoch, before[name].epoch);
        assert!(still_held.placement_move.is_none());
    }
    let mut controller = controller.take().unwrap_or_else(start_controller);
    type FailedRoutes = Arc<BTreeMap<String, rtdb_directory::MemberId>>;
    let (fault, _) = tokio::sync::watch::channel(None::<(Instant, FailedRoutes)>);
    let (ready, mut ready_rx) = tokio::sync::mpsc::channel(8);
    let writes_complete = Arc::new(tokio::sync::Barrier::new(sessions.len()));
    let receipt_reads = Arc::new(tokio::sync::Semaphore::new(2));
    let mut writers = tokio::task::JoinSet::new();
    for (name, installation, mut flight, bearer, mut receipts) in sessions {
        let fault = fault.subscribe();
        let ready = ready.clone();
        let directory = directory.clone();
        let control_key = control_key.clone();
        let writes_complete = writes_complete.clone();
        let receipt_reads = receipt_reads.clone();
        writers.spawn(async move {
            let mut bearer = Some(bearer);
            let mut first_after_kill = None;
            let mut recovered_request_latencies = Vec::new();
            let mut retries = 0;
            let mut id = 3;
            while recovered_request_latencies.len() < 12 {
                let started = Instant::now();
                let after_kill = fault.borrow().as_ref().map(|(killed_at, _)| *killed_at);
                let transaction = item_transaction(id, "active");
                let receipt = loop {
                    let result = async {
                        if bearer.is_none() {
                            bearer = Some(open_flight_session(&mut flight, &name, installation).await?);
                        }
                        request_receipt(&mut flight, bearer.as_ref().unwrap(), "rtdb.v1.Transact", transaction.clone()).await
                    }.await;
                    match result {
                        Ok(receipt) => break receipt,
                        Err(error) => {
                            bearer = None;
                            retries += 1;
                            if started.elapsed() >= Duration::from_secs(25) {
                                let record = directory.deployment_by_name(&name).await.unwrap().unwrap();
                                let state = directory.capacity_state().await.unwrap();
                                let failed_route = fault.borrow().as_ref().and_then(|(_, routes)| routes.get(&name)).cloned();
                                let candidate = failed_route.or_else(|| state.routes.get(&record.id).map(|pair| pair.primary.clone()));
                                if let Some(candidate) = candidate
                                    && let Some(worker) = directory.member(&candidate).await.unwrap()
                                    && let Some(address) = worker.control_address
                                {
                                    let response = control::call(&address, &Request::Activate { name: name.clone() }, Duration::from_secs(3), &control_key).await;
                                    eprintln!("writer {name} candidate {candidate} in {:?}, holder {:?}, epoch {}: {response:?}", worker.state, record.holder, record.epoch);
                                }
                                panic!("writer {name} did not recover: {error}");
                            }
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                    }
                };
                if let Some(killed_at) = after_kill {
                    first_after_kill.get_or_insert(killed_at.elapsed().as_millis());
                }
                if after_kill.is_some() || dynamic && fault.borrow().is_some() {
                    recovered_request_latencies.push(started.elapsed().as_millis());
                }
                receipts.push(receipt);
                if id == 5 { ready.send(()).await.unwrap(); }
                id += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let affected = fault.borrow().as_ref().unwrap().1.contains_key(&name);
            writes_complete.wait().await;
            let mut receipt_retries = 0;
            if dynamic || affected {
                let _reader = receipt_reads.acquire().await.unwrap();
                for original in &receipts {
                    let started = Instant::now();
                    let recovery = v1::TxStatusRequest { key: original.key.clone() };
                    let recovered = loop {
                        let result = async {
                            if bearer.is_none() {
                                bearer = Some(open_flight_session(&mut flight, &name, installation).await?);
                            }
                            request_receipt(&mut flight, bearer.as_ref().unwrap(), "rtdb.v1.TxStatus", recovery.clone()).await
                        }.await;
                        match result {
                            Ok(recovered) => break recovered,
                            Err(error) if matches!(error.code(), tonic::Code::Unavailable | tonic::Code::Cancelled | tonic::Code::DeadlineExceeded)
                                && started.elapsed() < Duration::from_secs(30) =>
                            {
                                bearer = None;
                                receipt_retries += 1;
                                tokio::time::sleep(Duration::from_millis(25)).await;
                            }
                            Err(error) => panic!("could not read an acknowledged receipt for {name}: {error}"),
                        }
                    };
                    assert_eq!((&recovered.key, &recovered.basis, recovered.system_time_micros, &recovered.outcome),
                               (&original.key, &original.basis, original.system_time_micros, &original.outcome));
                }
            }
            (name, first_after_kill.unwrap(), recovered_request_latencies, retries, receipts.len(), receipt_retries)
        });
    }
    tokio::time::timeout(Duration::from_secs(25), async {
        for _ in 0..8 { ready_rx.recv().await.unwrap(); }
    }).await.unwrap();
    let mut lost = vec![0, 1];
    let mut drained = None;
    let mut scale_out_ms = None;
    let mut drain_ms = None;
    let mut checkpoints_under_load = 0;
    let active_since = Instant::now();
    let checkpoint_writer = || async {
        let checkpoint = directory.deployment_by_name(name).await.unwrap().unwrap();
        let worker = directory.member(checkpoint.holder.as_ref().unwrap()).await.unwrap().unwrap();
        let response = control::call(worker.control_address.as_ref().unwrap(), &Request::MaintainApplication {
            name: name.clone(), parked: None,
        }, Duration::from_secs(20), &control_key).await.unwrap();
        assert!(matches!(response, Response::ApplicationMaintained { manifest: Some(_) }), "{response:?}");
    };
    let failed_routes = if dynamic {
        checkpoint_writer().await;
        checkpoints_under_load += 1;

        let scale_out_started = Instant::now();
        nodes.push(spawn_worker(4));
        let added = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let state = directory.capacity_state().await.unwrap();
                if let Some(worker) = directory.members().await.unwrap().into_iter()
                    .find(|member| member.control_address.as_ref() == Some(&addresses[4]))
                    && state.pending.is_none() && state.routes.values().any(|pair| pair.primary == worker.id)
                    && !directory.deployments_held_by(&worker.id).await.unwrap().is_empty()
                {
                    break worker.id;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("the new worker did not acquire an active protected primary");
        assert!(!directory.deployments_held_by(&added).await.unwrap().is_empty());
        scale_out_ms = Some(scale_out_started.elapsed().as_millis());

        let state = directory.capacity_state().await.unwrap();
        let victim_index = (0..2).find(|index| state.routes.values().any(|pair| pair.primary == members[&addresses[*index]]))
            .expect("one worker in the scale-in zone has a protected primary");
        let victim = &members[&addresses[victim_index]];
        let drain_started = std::time::Instant::now();
        admin::drain(directory.as_ref(), victim).await.unwrap();
        tokio::time::timeout(Duration::from_secs(35), async {
            loop {
                if directory.member(victim).await.unwrap().unwrap().state == MemberState::Draining {
                    let state = directory.capacity_state().await.unwrap();
                    assert!(!state.uses(victim));
                    assert!(directory.deployments_held_by(victim).await.unwrap().is_empty());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("the protected drain did not finish");
        drain_ms = Some(drain_started.elapsed().as_millis());
        nodes[victim_index].kill().await.unwrap();
        drained = Some(victim_index);

        let state = tokio::time::timeout(Duration::from_secs(15), async {
            let mut last_revision = None;
            let mut last_change = Instant::now();
            loop {
                let state = directory.capacity_state().await.unwrap();
                if last_revision != Some(state.revision) || state.pending.is_some() {
                    last_revision = Some(state.revision);
                    last_change = Instant::now();
                }
                if last_change.elapsed() >= Duration::from_secs(2) { break state; }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        let soak = std::env::var("RTDB_PROTECTED_PLACEMENT_SOAK_SECS").ok().map_or(0, |seconds| seconds.parse().unwrap());
        let until = Instant::now() + Duration::from_secs(soak);
        while let Some(remaining) = until.checked_duration_since(Instant::now()) {
            tokio::time::sleep(remaining.min(Duration::from_secs(10))).await;
            checkpoint_writer().await;
            checkpoints_under_load += 1;
        }
        let records = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let current = directory.capacity_state().await.unwrap();
                assert_eq!(current.revision, state.revision);
                let records = directory.deployments().await.unwrap();
                if records.iter().all(|record| {
                    record.holder.as_ref() == Some(&current.routes[&record.id].primary)
                }) {
                    break records;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("at least one writer became unavailable before the deliberate zone kill");
        lost = vec![2, 4];
        let failed_members = [&members[&addresses[2]], &added];
        before.clear();
        let mut failures = BTreeMap::new();
        for record in records {
            let name = &record.name;
            let pair = &state.routes[&record.id];
            if failed_members.contains(&&pair.primary) {
                failures.insert(name.clone(), pair.backup.clone());
            }
            before.insert(name.clone(), record);
        }
        assert!(!failures.is_empty() && failures.len() < installations.len());
        failures
    } else {
        installations.iter().filter(|(_, _, primary)| *primary < 2)
            .map(|(name, _, primary)| (name.clone(), members[&addresses[backups[*primary]]].clone())).collect()
    };
    let mut warm_before = BTreeMap::new();
    if dynamic {
        for (name, backup) in &failed_routes {
            let address = directory.member(backup).await.unwrap().unwrap().control_address.unwrap();
            let request = Request::WarmReplicaStatus { name: name.clone() };
            let (instance, through) = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                        control::call(&address, &request, Duration::from_secs(2), &control_key).await
                        && replica.through >= tail_positions[name]
                    {
                        break (replica.instance, replica.through);
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }).await.unwrap_or_else(|_| panic!("No verified warm replica of {name} on {backup}"));
            warm_before.insert(name.clone(), (instance, through, address));
        }
    }
    let failed_routes = Arc::new(failed_routes);
    let killed_at = Instant::now();
    let pre_fault_active_ms = killed_at.duration_since(active_since).as_millis();
    for &index in &lost { nodes[index].start_kill().unwrap(); }
    for &index in &lost { assert!(!nodes[index].wait().await.unwrap().success()); }
    fault.send(Some((killed_at, failed_routes.clone()))).unwrap();

    let mut report = BTreeMap::new();
    let mut recovered_latencies = Vec::new();
    let mut surviving_latencies = Vec::new();
    let mut receipt_checks = 0;
    let mut unaffected_epoch_changes = 0;
    while let Some(outcome) = tokio::time::timeout(Duration::from_secs(120), writers.join_next()).await.unwrap() {
        let (name, first, latencies, retries, receipts, receipt_retries) = outcome.unwrap();
        let record = directory.deployment_by_name(&name).await.unwrap().unwrap();
        if let Some(backup) = failed_routes.get(&name) {
            assert_eq!(record.holder.as_ref(), Some(backup));
            assert!(record.epoch > before[&name].epoch);
            if let Some((instance, _, address)) = warm_before.get(&name) {
                let census = record.serving_residences.as_ref().unwrap();
                let registrations: Vec<_> = census.iter().filter(|registered| &registered.control_address == address)
                    .map(|registered| registered.instance).collect();
                assert_eq!(registrations, [*instance], "{name} did not promote the warmed residence");
                assert!(matches!(control::call(address, &Request::WarmReplicaStatus { name: name.clone() },
                    Duration::from_secs(2), &control_key).await.unwrap(), Response::WarmReplicaStatus { replica: None }));
            }
            recovered_latencies.extend(&latencies);
        } else {
            assert_eq!(record.holder, before[&name].holder, "{name}");
            assert!(record.epoch >= before[&name].epoch, "{name}");
            if dynamic {
                unaffected_epoch_changes += usize::from(record.epoch != before[&name].epoch);
            } else {
                assert_eq!(record.epoch, before[&name].epoch, "{name}");
            }
            surviving_latencies.extend(&latencies);
        }
        if dynamic || failed_routes.contains_key(&name) { receipt_checks += receipts; }
        report.insert(name, json!({ "first_ack_ms_since_zone_kill": first, "retries": retries, "receipts": receipts, "receipt_read_retries": receipt_retries }));
    }
    let p99 = |mut samples: Vec<u128>| {
        samples.sort_unstable();
        samples[(samples.len() * 99).div_ceil(100) - 1]
    };

    if !dynamic {
        nodes[0] = spawn_worker(0);
        let restarted = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some(member) = directory.members().await.unwrap().into_iter().find(|member| {
                    member.control_address.as_ref() == Some(&addresses[0]) && member.id != members[&addresses[0]]
                        && member.may_receive_placements(rtdb_directory::now_ms())
                }) {
                    break member.id;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        admin::move_deployment(directory.as_ref(), name, &restarted, &control_key).await.unwrap();
        let record = directory.deployment_by_name(name).await.unwrap().unwrap();
        assert_eq!(record.holder.as_ref(), Some(&restarted));
        let (mut flight, bearer) = flight_session_for(flight_address, name, installations[0].1).await;
        request_receipt(&mut flight, &bearer, "rtdb.v1.Transact", item_transaction(99_999, "failback")).await.unwrap();
    }
    eprintln!("zone-loss evidence {}", json!({
        "active_writers": 8, "affected_writers": failed_routes.len(), "lost_workers": lost.len(), "loss_zone": zones[lost[0]],
        "receipts_verified": receipt_checks, "recovered_writers_p99_ms": p99(recovered_latencies),
        "surviving_writers_p99_ms": p99(surviving_latencies), "writers": report,
        "failure_mode": "SIGKILL", "move_refused_with_live_primary": !dynamic, "failback_verified": !dynamic,
        "gateway_sigkill_exact_retry": dynamic, "warm_replicas_promoted": warm_before.len(),
        "warm_journal_positions": warm_before.iter().map(|(name, (_, through, _))| (name, through)).collect::<BTreeMap<_, _>>(),
        "dynamic_scale_out": dynamic, "dynamic_drain": drained.is_some(),
        "checkpoints_under_load": checkpoints_under_load, "pre_fault_active_ms": pre_fault_active_ms,
        "unaffected_epoch_changes": unaffected_epoch_changes, "scale_out_ms": scale_out_ms, "drain_ms": drain_ms,
    }));

    for (index, node) in nodes.iter_mut().enumerate() {
        if (!dynamic && index == 0) || (!lost.contains(&index) && drained != Some(index)) {
            node.kill().await.unwrap();
        }
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

#[cfg(unix)]
async fn run_exact_read_warm_replica_cell(directory: Arc<dyn Directory>, directory_arg: String, stop: CancellationToken) {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;

    let root = tempfile::tempdir().unwrap();
    let mut application = Cluster::start(Options::new([PRINCIPAL]).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 31)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("activation-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [13u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_arg,
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["fixture-a", "fixture-b", "fixture-c"];
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 4 * (32 << 20), "cpu_millis_per_second": 400, "replay_bytes": 4 * (8 << 20) })),
        (&demand, json!({ "memory_bytes": 32 << 20, "cpu_millis_per_second": 100, "replay_bytes": 8 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();
    drop(sockets);

    let mut nodes: Vec<_> = (0..3).map(|index| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]])
            .arg("--placement-capacity").arg(&budgets).args(["--warm-replica-bytes", "134217728"]);
        command.spawn().unwrap()
    }).collect();
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 3 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "ab".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "4"])
        .spawn().unwrap();
    let name = "shop-0";
    let installation = Uuid::new_v4();
    let response = installer_request(install_address, certificate, json!({
        "operation": "admit_install", "token": token, "name": name, "authority": installation,
        "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
        "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": 1,
    })).await;
    assert_eq!(response["outcome"], "admitted", "{response}");

    let route = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let state = directory.capacity_state().await.unwrap();
            if let Some(pair) = state.routes.get(&installation.to_string()) { break pair.clone(); }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));

    let (mut writer, writer_bearer) = flight_session_for(flight_address, name, installation).await;
    let first = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(1, "first")).await.unwrap();
    let first_basis = first.basis.clone().unwrap();
    let first_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&first_basis.value).unwrap().position();

    let backup_control = directory.member(&route.backup).await.unwrap().unwrap().control_address.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(&backup_control, &Request::WarmReplicaStatus { name: name.into() }, Duration::from_secs(2), &control_key).await
                && replica.through >= first_pos && replica.flight_endpoint.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("warm backup replica did not become ready");

    async fn open_exact_session(
        address: SocketAddr, name: &str, installation: Uuid,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, String), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
        handshake.set_timeout(Duration::from_secs(10));
        let accepted = client.handshake(handshake).await?;
        assert_eq!(accepted.metadata().get("x-rtdb-exact-read").and_then(|v| v.to_str().ok()), Some("1"));
        let source = accepted.metadata().get("x-rtdb-exact-read-source").unwrap().to_str().unwrap().to_owned();
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source))
    }

    async fn run_exact_query(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        selection: v1::at::Selection,
        page: Option<v1::Page>,
    ) -> Result<(Vec<(i64, String)>, v1::QueryTrailer), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(selection) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: "SELECT _id, label FROM items ORDER BY _id".into(),
            page,
            ..Default::default()
        };
        let command = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut get = tonic::Request::new(Ticket { ticket: command.encode_to_vec().into() });
        get.metadata_mut().insert("authorization", bearer.clone());
        get.set_timeout(Duration::from_secs(10));
        let mut frames: Vec<FlightData> = client.do_get(get).await?.into_inner().try_collect().await?;
        let last = frames.pop().expect("query trailer");
        let trailer = v1::QueryTrailer::decode(last.app_metadata).unwrap();
        let stream = futures::stream::iter(frames.into_iter().map(Ok));
        let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream).try_collect().await.unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let labels = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..batch.num_rows() {
                out.push((ids.value(row), labels.value(row).to_owned()));
            }
        }
        Ok((out, trailer))
    }

    async fn exact_query(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        basis: v1::Basis,
    ) -> Result<(Vec<(i64, String)>, v1::Basis), tonic::Status> {
        let (rows, trailer) = run_exact_query(client, bearer, v1::at::Selection::Exactly(basis), None).await?;
        Ok((rows, trailer.basis.unwrap()))
    }

    let (mut exact, exact_bearer, source) = open_exact_session(flight_address, name, installation).await.unwrap();
    assert_eq!(source, "replica");
    let mut capabilities_request = tonic::Request::new(Action {
        r#type: "rtdb.v1.Capabilities".into(),
        body: v1::CapabilitiesRequest {}.encode_to_vec().into(),
    });
    capabilities_request.metadata_mut().insert("authorization", exact_bearer.clone());
    let capabilities_frames: Vec<arrow_flight::Result> = exact.do_action(capabilities_request).await.unwrap().into_inner().try_collect().await.unwrap();
    let capabilities = v1::CapabilitiesResponse::decode(capabilities_frames[0].body.as_ref()).unwrap();
    assert_eq!(capabilities.features, vec!["query", "query.page"]);

    let (rows, basis) = exact_query(&mut exact, &exact_bearer, first_basis.clone()).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into())]);
    assert_eq!(basis.value, first_basis.value);

    let second = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(2, "second")).await.unwrap();
    let second_basis = second.basis.clone().unwrap();
    let (rows, trailer) = run_exact_query(&mut exact, &exact_bearer, v1::at::Selection::AtLeast(first_basis.clone()), None).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into()), (2, "second".into())]);
    assert_eq!(trailer.basis.unwrap().value, second_basis.value);
    let (rows, basis) = exact_query(&mut exact, &exact_bearer, second_basis.clone()).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into()), (2, "second".into())]);
    assert_eq!(basis.value, second_basis.value);
    let (rows, basis) = exact_query(&mut exact, &exact_bearer, first_basis.clone()).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into())]);
    assert_eq!(basis.value, first_basis.value);

    let (rows, page_one) = run_exact_query(
        &mut exact, &exact_bearer, v1::at::Selection::AtLeast(first_basis.clone()),
        Some(v1::Page { limit: 1, after: Vec::new() }),
    ).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into())]);
    assert_eq!(page_one.basis.as_ref().unwrap().value, second_basis.value);
    let survivor_next = page_one.next.clone().expect("warm replica continuation token");

    assert_eq!(
        request_receipt(&mut exact, &exact_bearer, "rtdb.v1.Transact", item_transaction(99, "refused")).await.unwrap_err().code(),
        tonic::Code::PermissionDenied,
    );
    assert_eq!(
        request_receipt(&mut exact, &exact_bearer, "rtdb.v1.TxStatus", v1::TxStatusRequest { key: first.key.clone() }).await.unwrap_err().code(),
        tonic::Code::PermissionDenied,
    );
    let linearizable = v1::QueryRequest {
        source: Some(v1::Source {
            branch: "main".into(),
            at: Some(v1::At { selection: Some(v1::at::Selection::Linearizable(())) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id FROM items".into(),
        ..Default::default()
    };
    let command = Any { type_url: v1::QueryRequest::type_url(), value: linearizable.encode_to_vec().into() };
    let mut bad_get = tonic::Request::new(Ticket { ticket: command.encode_to_vec().into() });
    bad_get.metadata_mut().insert("authorization", exact_bearer.clone());
    assert_eq!(exact.do_get(bad_get).await.unwrap_err().code(), tonic::Code::Unimplemented);

    let primary_index = (0..3).find(|index| members[&addresses[*index]] == route.primary).unwrap();
    nodes[primary_index].start_kill().unwrap();
    assert!(!nodes[primary_index].wait().await.unwrap().success());
    let (rows, page_two) = run_exact_query(
        &mut exact, &exact_bearer, v1::at::Selection::AtLeast(first_basis.clone()),
        Some(v1::Page { limit: 1, after: survivor_next }),
    ).await.unwrap();
    assert_eq!(rows, vec![(2, "second".into())]);
    assert_eq!(page_two.basis.as_ref().unwrap().value, second_basis.value);
    assert!(page_two.next.is_none());

    let (mut fresh_exact, fresh_bearer, fresh_source) = open_exact_session(flight_address, name, installation).await.unwrap();
    assert_eq!(fresh_source, "replica");
    let (rows, handoff_page_one) = run_exact_query(
        &mut fresh_exact, &fresh_bearer, v1::at::Selection::AtLeast(first_basis.clone()),
        Some(v1::Page { limit: 1, after: Vec::new() }),
    ).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into())]);
    assert_eq!(handoff_page_one.basis.as_ref().unwrap().value, second_basis.value);
    let handoff_next = handoff_page_one.next.expect("handoff continuation token");

    let third = tokio::time::timeout(Duration::from_secs(25), async {
        let mut bearer = None;
        loop {
            let attempt = async {
                if bearer.is_none() {
                    bearer = Some(open_flight_session(&mut writer, name, installation).await?);
                }
                request_receipt(&mut writer, bearer.as_ref().unwrap(), "rtdb.v1.Transact", item_transaction(3, "after-kill")).await
            }.await;
            match attempt {
                Ok(receipt) => break receipt,
                Err(_) => {
                    bearer = None;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }).await.expect("writer failover did not complete");
    let third_basis = third.basis.clone().unwrap();
    assert_eq!(directory.deployment_by_name(name).await.unwrap().unwrap().holder.as_ref(), Some(&route.backup));
    assert_eq!(
        run_exact_query(
            &mut fresh_exact, &fresh_bearer, v1::at::Selection::AtLeast(first_basis.clone()),
            Some(v1::Page { limit: 1, after: handoff_next.clone() }),
        ).await.unwrap_err().code(),
        tonic::Code::Unavailable,
    );

    let (mut reconnected, reconnected_bearer, reconnected_source) = open_exact_session(flight_address, name, installation).await.unwrap();
    assert!(matches!(reconnected_source.as_str(), "replica" | "holder"), "{reconnected_source}");
    let (rows, resumed_page_two) = run_exact_query(
        &mut reconnected, &reconnected_bearer, v1::at::Selection::AtLeast(first_basis.clone()),
        Some(v1::Page { limit: 1, after: handoff_next }),
    ).await.unwrap();
    assert_eq!(rows, vec![(2, "second".into())]);
    assert_eq!(resumed_page_two.basis.as_ref().unwrap().value, second_basis.value);
    assert!(resumed_page_two.next.is_none());
    let (rows, trailer) = run_exact_query(
        &mut reconnected, &reconnected_bearer, v1::at::Selection::AtLeast(third_basis.clone()), None,
    ).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into()), (2, "second".into()), (3, "after-kill".into())]);
    assert_eq!(trailer.basis.unwrap().value, third_basis.value);

    for (index, node) in nodes.iter_mut().enumerate() {
        if index != primary_index { node.kill().await.unwrap(); }
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn independently_routed_exact_reads_use_warm_replicas_and_survive_writer_loss() {
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));
    run_exact_read_warm_replica_cell(directory, directory_address.to_string(), stop.clone()).await;
    directory_task.await.unwrap().unwrap();
}

#[cfg(all(unix, feature = "dynamodb"))]
#[tokio::test]
async fn dynamodb_backed_cell_serves_warm_replica_exact_reads_and_recovers_writer_loss() {
    let Ok(endpoint) = std::env::var("RTDB_DYNAMODB_ENDPOINT") else { return; };
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let prefix = format!("rtdb-cell-{}", Uuid::new_v4().simple());
    let directory = rtdb_directory::DynamoDirectory::local(&endpoint, rtdb_directory::DynamoTables::with_prefix(&prefix));
    directory.create_tables().await.unwrap();
    let directory = Arc::new(directory.follow_admission_slots().await.unwrap());
    run_exact_read_warm_replica_cell(directory, format!("dynamodb:{prefix}"), stop).await;
}

#[cfg(unix)]
#[tokio::test]
async fn warm_replica_drain_and_memory_pressure_eviction_fall_back_exact_reads_cleanly() {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;

    let root = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));

    let mut application = Cluster::start(Options::new([PRINCIPAL]).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 33)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("activation-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [15u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["drain-a", "drain-b", "drain-c"];
    // 24 MiB execution memory per worker (48 MiB --memory-limit): 20 MiB active capacity (5 slots) + 4 MiB warm pool (80% pressure at 19.2 MiB).
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 20 << 20, "cpu_millis_per_second": 500, "replay_bytes": 40 << 20 })),
        (&demand, json!({ "memory_bytes": 4 << 20, "cpu_millis_per_second": 100, "replay_bytes": 8 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();
    drop(sockets);

    let mut nodes: Vec<_> = (0..3).map(|index| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]])
            .arg("--placement-capacity").arg(&budgets)
            .args(["--memory-limit", &(48 << 20).to_string(), "--warm-replica-bytes", &(4 << 20).to_string(), "--min-residency", "60"]);
        command.spawn().unwrap()
    }).collect();
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 3 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    assert_eq!(members.len(), 3);

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "cd".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "16"])
        .spawn().unwrap();

    let admit = |name: String, installation: Uuid, attempt: u64| {
        let certificate = certificate.clone();
        let token = token.clone();
        let authority = environment.authority.clone();
        let control_connection = control_connection.clone();
        let cell = environment.cell.clone();
        async move {
            let response = installer_request(install_address, certificate, json!({
                "operation": "admit_install", "token": token, "name": name, "authority": installation,
                "incarnation": 1, "org": "acme", "activation_authority": authority,
                "control_connection_sha256": control_connection, "cell": cell, "attempt": attempt,
            })).await;
            assert_eq!(response["outcome"], "admitted", "{response}");
        }
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));

    async fn open_exact_session(
        address: SocketAddr, name: &str, installation: Uuid,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, String), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
        handshake.set_timeout(Duration::from_secs(10));
        let accepted = client.handshake(handshake).await?;
        let source = accepted.metadata().get("x-rtdb-exact-read-source").unwrap().to_str().unwrap().to_owned();
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source))
    }

    async fn run_paged_at_least(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        basis: v1::Basis,
        after: Vec<u8>,
    ) -> Result<(Vec<(i64, String)>, v1::QueryTrailer), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(basis)) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: "SELECT _id, label FROM items ORDER BY _id".into(),
            page: Some(v1::Page { limit: 1, after }),
            ..Default::default()
        };
        let command = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut get = tonic::Request::new(Ticket { ticket: command.encode_to_vec().into() });
        get.metadata_mut().insert("authorization", bearer.clone());
        get.set_timeout(Duration::from_secs(10));
        let mut frames: Vec<FlightData> = client.do_get(get).await?.into_inner().try_collect().await?;
        let last = frames.pop().expect("query trailer");
        let trailer = v1::QueryTrailer::decode(last.app_metadata).unwrap();
        let stream = futures::stream::iter(frames.into_iter().map(Ok));
        let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream).try_collect().await.unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let labels = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..batch.num_rows() {
                out.push((ids.value(row), labels.value(row).to_owned()));
            }
        }
        Ok((out, trailer))
    }

    // Part A: drain the backup worker while an exact-read pagination session is active on it.
    let shop0_id = Uuid::new_v4();
    admit("shop-0".into(), shop0_id, 1).await;
    let route0 = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&shop0_id.to_string()) {
                break pair.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let (mut writer0, writer0_bearer) = flight_session_for(flight_address, "shop-0", shop0_id).await;
    let r1 = request_receipt(&mut writer0, &writer0_bearer, "rtdb.v1.Transact", item_transaction(1, "one")).await.unwrap();
    let r2 = request_receipt(&mut writer0, &writer0_bearer, "rtdb.v1.Transact", item_transaction(2, "two")).await.unwrap();
    let b1 = r1.basis.unwrap();
    let b2 = r2.basis.unwrap();
    let b2_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&b2.value).unwrap().position();

    let backup0_control = directory.member(&route0.backup).await.unwrap().unwrap().control_address.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(&backup0_control, &Request::WarmReplicaStatus { name: "shop-0".into() }, Duration::from_secs(2), &control_key).await
                && replica.through >= b2_pos && replica.flight_endpoint.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("initial warm backup did not become ready");

    let (mut exact_before_drain, drain_bearer, source) = open_exact_session(flight_address, "shop-0", shop0_id).await.unwrap();
    assert_eq!(source, "replica");
    let (rows, page_one) = run_paged_at_least(&mut exact_before_drain, &drain_bearer, b1.clone(), Vec::new()).await.unwrap();
    assert_eq!(rows, vec![(1, "one".into())]);
    assert_eq!(page_one.basis.as_ref().unwrap().value, b2.value);
    let drain_token = page_one.next.expect("drain continuation token");

    let drain_status = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .args(["drain", "--directory", &environment.directory, "--member", route0.backup.as_str()])
        .status().await.unwrap();
    assert!(drain_status.success());

    let new_route0 = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let state = directory.capacity_state().await.unwrap();
            let drained = directory.member(&route0.backup).await.unwrap().unwrap();
            if let Some(pair) = state.routes.get(&shop0_id.to_string())
                && pair.backup != route0.backup
                && drained.state == rtdb_directory::MemberState::Draining
            {
                break pair.clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("backup drain did not move backup and enter Draining");
    assert_eq!(new_route0.primary, route0.primary);

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: None }) =
                control::call(&backup0_control, &Request::WarmReplicaStatus { name: "shop-0".into() }, Duration::from_secs(2), &control_key).await
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("draining worker did not release its warm replica promptly");

    assert_eq!(
        run_paged_at_least(&mut exact_before_drain, &drain_bearer, b1.clone(), drain_token.clone()).await.unwrap_err().code(),
        tonic::Code::Unavailable,
    );
    let new_backup_control = directory.member(&new_route0.backup).await.unwrap().unwrap().control_address.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(&new_backup_control, &Request::WarmReplicaStatus { name: "shop-0".into() }, Duration::from_secs(2), &control_key).await
                && replica.through >= b2_pos && replica.flight_endpoint.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("replacement warm backup did not warm up");

    let (mut exact_after_drain, after_drain_bearer, source) = open_exact_session(flight_address, "shop-0", shop0_id).await.unwrap();
    assert_eq!(source, "replica");
    let (rows, page_two) = run_paged_at_least(&mut exact_after_drain, &after_drain_bearer, b1.clone(), drain_token).await.unwrap();
    assert_eq!(rows, vec![(2, "two".into())]);
    assert_eq!(page_two.basis.as_ref().unwrap().value, b2.value);
    assert!(page_two.next.is_none());

    let drained_zone = directory.member(&route0.backup).await.unwrap().unwrap().availability_zone;
    let mut agent_options = AgentOptions::new(CellStorage::Local { root: environment.objects.clone() });
    agent_options.placement_capacity = Some(rtdb_directory::PlacementResources {
        memory_bytes: 20 << 20, cpu_millis_per_second: 500, replay_bytes: 40 << 20,
    });
    agent_options.warm_replica_bytes = std::num::NonZeroUsize::new(4 << 20);
    agent_options.min_residency = Duration::from_secs(60);
    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let pressured_node = {
        let _guard = ENV_LOCK.lock().await;
        // SAFETY: serialized by ENV_LOCK while configuration and node startup read cell env vars.
        unsafe {
            std::env::set_var("RTDB_ACTIVATION_JOURNAL", &environment.control_binding);
            std::env::set_var("RTDB_ACTIVATION_AUTHORITY_ID", &environment.authority);
            std::env::set_var("RTDB_ACTIVATION_CELL_ID", &environment.cell);
            std::env::set_var("RTDB_V1_CHECKPOINT_KEY_VAULT", &environment.vault);
        }
        let configuration = NodeConfiguration::from_hosted_yaml(&std::fs::read_to_string(&node_config).unwrap()).unwrap();
        let pressured_settings = NodeSettings {
            writer_assignment: None,
            configuration,
            allocation_limit_bytes: 48 << 20,
            control: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            availability_zone: drained_zone,
            engine_version: None,
            agent: agent_options,
            lease: Default::default(),
            pool: Default::default(),
            cache_dir: root.path().join("cache-pressured"),
            local_compaction: true,
            capabilities: Arc::new(CellSecret::from_file(&environment.cell_secret).unwrap()),
        };
        let started = start_node_with_placement_clock(directory.clone(), pressured_settings, PlacementClock::default()).await.unwrap();
        unsafe {
            std::env::remove_var("RTDB_ACTIVATION_JOURNAL");
            std::env::remove_var("RTDB_ACTIVATION_AUTHORITY_ID");
            std::env::remove_var("RTDB_ACTIVATION_CELL_ID");
            std::env::remove_var("RTDB_V1_CHECKPOINT_KEY_VAULT");
        }
        started
    };
    let pressured_worker = pressured_node.lease.id();
    let pressured_control = pressured_node.control_address.to_string();

    let mut shops = vec![("shop-0".to_owned(), shop0_id)];
    let mut routes = directory.capacity_state().await.unwrap().routes;
    for idx in 1..=10usize {
        if shops.iter().any(|(_, id)| routes.get(&id.to_string()).is_some_and(|r| r.primary == pressured_worker))
            && shops.iter().any(|(_, id)| routes.get(&id.to_string()).is_some_and(|r| r.backup == pressured_worker))
        {
            break;
        }
        let name = format!("shop-{idx}");
        let id = Uuid::new_v4();
        admit(name.clone(), id, (idx + 1) as u64).await;
        shops.push((name, id));
        routes = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let state = directory.capacity_state().await.unwrap();
                if state.routes.contains_key(&id.to_string()) {
                    break state.routes;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();
    }

    let (active_name, active_id) = shops.iter()
        .find(|(_, id)| routes[&id.to_string()].primary == pressured_worker)
        .cloned().expect("pressured worker should hold a primary writer");
    let (warm_name, warm_id) = shops.iter()
        .find(|(_, id)| routes[&id.to_string()].backup == pressured_worker)
        .cloned().expect("pressured worker should hold a backup route");

    let (mut active_writer, active_writer_bearer) = flight_session_for(flight_address, &active_name, active_id).await;
    request_receipt(&mut active_writer, &active_writer_bearer, "rtdb.v1.Transact", item_transaction(1, "active")).await.unwrap();
    let warm_b2 = if warm_name == "shop-0" {
        b2.clone()
    } else {
        let (mut w, wb) = flight_session_for(flight_address, &warm_name, warm_id).await;
        request_receipt(&mut w, &wb, "rtdb.v1.Transact", item_transaction(1, "one")).await.unwrap();
        request_receipt(&mut w, &wb, "rtdb.v1.Transact", item_transaction(2, "two")).await.unwrap().basis.unwrap()
    };
    let warm_b2_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&warm_b2.value).unwrap().position();
    let initial_warm_instance = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(&pressured_control, &Request::WarmReplicaStatus { name: warm_name.clone() }, Duration::from_secs(2), &control_key).await
                && replica.through >= warm_b2_pos && replica.flight_endpoint.is_some()
            {
                break replica.instance;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("pressured worker did not warm its backup replica");

    let (mut exact_on_pressured, pressured_bearer, src) = open_exact_session(flight_address, &warm_name, warm_id).await.unwrap();
    assert_eq!(src, "replica");
    let (rows, p1) = run_paged_at_least(&mut exact_on_pressured, &pressured_bearer, warm_b2.clone(), Vec::new()).await.unwrap();
    assert_eq!(rows, vec![(1, "one".into())]);
    assert_eq!(p1.basis.as_ref().unwrap().value, warm_b2.value);
    let pressured_token = p1.next.expect("eviction continuation token");

    let budget = pressured_node.server.node().memory();
    let pressure_bytes = budget.limit_bytes() * 82 / 100 - budget.used_bytes();
    let pressure = budget.reserve(pressure_bytes).unwrap();

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: None }) =
                control::call(&pressured_control, &Request::WarmReplicaStatus { name: warm_name.clone() }, Duration::from_secs(2), &control_key).await
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("memory pressure did not evict warm replica");

    assert_eq!(directory.deployment_by_name(&active_name).await.unwrap().unwrap().holder.as_ref(), Some(&pressured_worker));
    request_receipt(&mut active_writer, &active_writer_bearer, "rtdb.v1.Transact", item_transaction(999, "still-active")).await.unwrap();

    assert_eq!(
        run_paged_at_least(&mut exact_on_pressured, &pressured_bearer, warm_b2.clone(), pressured_token.clone()).await.unwrap_err().code(),
        tonic::Code::Unavailable,
    );
    let (mut fallback, fallback_bearer, fallback_source) = open_exact_session(flight_address, &warm_name, warm_id).await.unwrap();
    assert_eq!(fallback_source, "holder");
    let (rows, resumed) = run_paged_at_least(&mut fallback, &fallback_bearer, warm_b2.clone(), pressured_token).await.unwrap();
    assert_eq!(rows, vec![(2, "two".into())]);
    assert_eq!(resumed.basis.unwrap().value, warm_b2.value);
    assert!(resumed.next.is_none());

    drop(pressure);
    let rewarmed_instance = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(&pressured_control, &Request::WarmReplicaStatus { name: warm_name.clone() }, Duration::from_secs(2), &control_key).await
                && replica.flight_endpoint.is_some()
            {
                break replica.instance;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("worker did not re-warm replica after memory pressure cleared");
    assert_ne!(rewarmed_instance, initial_warm_instance);

    let _ = pressured_node.kill().await;
    for node in &mut nodes { node.kill().await.unwrap(); }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn az_blackout_preserves_writes_and_exact_reads_across_six_workers() {
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;
    use std::collections::{BTreeMap, BTreeSet};
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let root = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));

    let mut application = Cluster::start(Options::new([PRINCIPAL]).seed(62).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL]).seed(61)).await.unwrap();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 620)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("activation-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [16u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..6).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["az-a", "az-a", "az-b", "az-b", "az-c", "az-c"];
    let worker_budget_bytes: u64 = 256 << 20;
    let demand_bytes: u64 = 32 << 20;
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": worker_budget_bytes, "cpu_millis_per_second": 8000, "replay_bytes": 128 << 20 })),
        (&demand, json!({ "memory_bytes": demand_bytes, "cpu_millis_per_second": 1000, "replay_bytes": 16 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();
    drop(sockets);

    let mut nodes: Vec<_> = (0..6).map(|index| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]])
            .arg("--placement-capacity").arg(&budgets)
            .args(["--memory-limit", &(768 << 20).to_string(), "--warm-replica-bytes", &(128 << 20).to_string(), "--min-residency", "2"]);
        command.spawn().unwrap()
    }).collect();
    let members = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), (member.id, member.availability_zone))).collect();
            if members.len() == 6 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    assert_eq!(members.len(), 6);
    let member_zone: BTreeMap<_, _> = members.values().map(|(id, zone)| (id.clone(), zone.clone())).collect();
    let member_control: BTreeMap<_, _> = members.iter().map(|(addr, (id, _))| (id.clone(), addr.clone())).collect();
    let killed_ids: BTreeSet<_> = (0..2).map(|i| members[&addresses[i]].0.clone()).collect();
    let surviving_ids: BTreeSet<_> = (2..6).map(|i| members[&addresses[i]].0.clone()).collect();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "fe".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "16"])
        .spawn().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));

    let mut deployments = Vec::new();
    for idx in 0..6usize {
        let name = format!("az-{idx}");
        let id = Uuid::new_v4();
        let response = installer_request(install_address, certificate.clone(), json!({
            "operation": "admit_install", "token": token, "name": name, "authority": id,
            "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
            "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": (idx + 1) as u64,
        })).await;
        assert_eq!(response["outcome"], "admitted", "{response}");
        deployments.push((name, id));
    }

    let initial_routes = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let state = directory.capacity_state().await.unwrap();
            if deployments.iter().all(|(_, id)| state.routes.contains_key(&id.to_string())) {
                break state.routes;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    for (_, id) in &deployments {
        let pair = &initial_routes[&id.to_string()];
        assert_ne!(member_zone[&pair.primary], member_zone[&pair.backup]);
    }
    assert!(deployments.iter().any(|(_, id)| killed_ids.contains(&initial_routes[&id.to_string()].primary)));
    assert!(deployments.iter().any(|(_, id)| killed_ids.contains(&initial_routes[&id.to_string()].backup)));

    async fn try_writer_session(
        address: SocketAddr, name: &str, installation: Uuid,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap()
            .connect().await.map_err(|err| tonic::Status::unavailable(err.to_string()))?;
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        handshake.set_timeout(Duration::from_secs(5));
        let accepted = client.handshake(handshake).await?;
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer))
    }

    async fn try_exact_session(
        address: SocketAddr, name: &str, installation: Uuid,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, String), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap()
            .connect().await.map_err(|err| tonic::Status::unavailable(err.to_string()))?;
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
        handshake.set_timeout(Duration::from_secs(5));
        let accepted = client.handshake(handshake).await?;
        let source = accepted.metadata().get("x-rtdb-exact-read-source").unwrap().to_str().unwrap().to_owned();
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source))
    }

    async fn read_at_least_page(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        basis: v1::Basis,
        page: Option<v1::Page>,
    ) -> Result<(Vec<(i64, String)>, v1::QueryTrailer), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(basis)) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: "SELECT _id, label FROM items ORDER BY _id".into(),
            page,
            ..Default::default()
        };
        let command = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut get = tonic::Request::new(Ticket { ticket: command.encode_to_vec().into() });
        get.metadata_mut().insert("authorization", bearer.clone());
        get.set_timeout(Duration::from_secs(5));
        let mut frames: Vec<FlightData> = client.do_get(get).await?.into_inner().try_collect().await?;
        let last = frames.pop().expect("query trailer");
        let trailer = v1::QueryTrailer::decode(last.app_metadata).unwrap();
        let stream = futures::stream::iter(frames.into_iter().map(Ok));
        let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream).try_collect().await.unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let labels = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..batch.num_rows() {
                out.push((ids.value(row), labels.value(row).to_owned()));
            }
        }
        Ok((out, trailer))
    }

    let mut seeded = Vec::new();
    for (name, id) in &deployments {
        let (mut w, wb) = flight_session_for(flight_address, name, *id).await;
        let r1 = request_receipt(&mut w, &wb, "rtdb.v1.Transact", item_transaction(1, &format!("{name}-1"))).await.unwrap();
        let r2 = request_receipt(&mut w, &wb, "rtdb.v1.Transact", item_transaction(2, &format!("{name}-2"))).await.unwrap();
        let b2 = r2.basis.unwrap();
        let b2_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&b2.value).unwrap().position();
        let backup_control = &member_control[&initial_routes[&id.to_string()].backup];
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                    control::call(backup_control, &Request::WarmReplicaStatus { name: name.clone() }, Duration::from_secs(2), &control_key).await
                    && replica.through >= b2_pos && replica.flight_endpoint.is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        let _ = r1;
        seeded.push((name.clone(), *id, b2));
    }

    let load_stop = CancellationToken::new();
    let blackout_phase = Arc::new(AtomicUsize::new(0));
    let mut acked_per_db = Vec::new();
    let mut blackout_writes = Vec::new();
    let mut replica_read_counts = Vec::new();
    let mut blackout_reads = Vec::new();
    let mut last_read_errors = Vec::new();
    let mut tasks = Vec::new();

    for (name, id, seed_basis) in &seeded {
        let acked = Arc::new(tokio::sync::Mutex::new(vec![
            (1i64, format!("{name}-1")),
            (2i64, format!("{name}-2")),
        ]));
        let latest_basis = Arc::new(tokio::sync::Mutex::new(seed_basis.clone()));
        let post_writes = Arc::new(AtomicUsize::new(0));
        let replica_reads = Arc::new(AtomicUsize::new(0));
        let post_reads = Arc::new(AtomicUsize::new(0));
        let last_err = Arc::new(tokio::sync::Mutex::new(None::<String>));
        acked_per_db.push((name.clone(), *id, Arc::clone(&acked), Arc::clone(&latest_basis)));
        blackout_writes.push(Arc::clone(&post_writes));
        replica_read_counts.push(Arc::clone(&replica_reads));
        blackout_reads.push(Arc::clone(&post_reads));
        last_read_errors.push(Arc::clone(&last_err));

        let w_name = name.clone();
        let w_id = *id;
        let w_stop = load_stop.clone();
        let w_phase = Arc::clone(&blackout_phase);
        let w_acked = Arc::clone(&acked);
        let w_latest = Arc::clone(&latest_basis);
        let w_post = Arc::clone(&post_writes);
        tasks.push(tokio::spawn(async move {
            let mut next_id = 3i64;
            let mut session = None;
            let mut pending: Option<(i64, String, v1::TransactRequest)> = None;
            while !w_stop.is_cancelled() {
                if session.is_none() {
                    match try_writer_session(flight_address, &w_name, w_id).await {
                        Ok(opened) => session = Some(opened),
                        Err(_) => {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    }
                }
                let (row_id, label, req) = pending.get_or_insert_with(|| {
                    let id = next_id;
                    next_id += 1;
                    let label = format!("{w_name}-{id}");
                    let req = item_transaction(id, &label);
                    (id, label, req)
                }).clone();
                let (client, bearer) = session.as_mut().unwrap();
                match request_receipt(client, bearer, "rtdb.v1.Transact", req).await {
                    Ok(receipt) => {
                        pending = None;
                        let basis = receipt.basis.unwrap();
                        w_acked.lock().await.push((row_id, label));
                        *w_latest.lock().await = basis;
                        if w_phase.load(Ordering::SeqCst) >= 2 {
                            w_post.fetch_add(1, Ordering::SeqCst);
                        }
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    Err(_) => {
                        session = None;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }));

        let r_name = name.clone();
        let r_id = *id;
        let r_stop = load_stop.clone();
        let r_phase = Arc::clone(&blackout_phase);
        let r_latest = Arc::clone(&latest_basis);
        let r_replica = Arc::clone(&replica_reads);
        let r_post = Arc::clone(&post_reads);
        let r_err = Arc::clone(&last_err);
        tasks.push(tokio::spawn(async move {
            let mut session: Option<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, String)> = None;
            let mut max_seen_pos = 0u64;
            while !r_stop.is_cancelled() {
                if session.is_none() {
                    match try_exact_session(flight_address, &r_name, r_id).await {
                        Ok(opened) => session = Some(opened),
                        Err(err) => {
                            *r_err.lock().await = Some(format!("handshake: {}", err));
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    }
                }
                let target_basis = r_latest.lock().await.clone();
                let target_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&target_basis.value).unwrap().position();
                let (client, bearer, source) = session.as_mut().unwrap();
                let mut after = Vec::new();
                let mut rows = Vec::new();
                let mut ok = true;
                let mut seen_basis_pos = 0u64;
                for _ in 0..3 {
                    match read_at_least_page(client, bearer, target_basis.clone(), Some(v1::Page { limit: 2, after })).await {
                        Ok((page_rows, trailer)) => {
                            seen_basis_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&trailer.basis.unwrap().value).unwrap().position();
                            rows.extend(page_rows);
                            match trailer.next {
                                Some(next) => after = next,
                                None => break,
                            }
                        }
                        Err(err) => {
                            *r_err.lock().await = Some(format!("query({source}): {}", err));
                            ok = false;
                            break;
                        }
                    }
                }
                if ok {
                    assert!(seen_basis_pos >= target_pos, "{r_name}: observed basis {seen_basis_pos} < target {target_pos}");
                    assert!(seen_basis_pos >= max_seen_pos, "{r_name}: basis regressed {seen_basis_pos} < {max_seen_pos}");
                    max_seen_pos = seen_basis_pos;
                    for (row_id, label) in &rows {
                        assert_eq!(label, &format!("{r_name}-{row_id}"));
                    }
                    if source == "replica" {
                        r_replica.fetch_add(1, Ordering::SeqCst);
                    }
                    if r_phase.load(Ordering::SeqCst) >= 2 {
                        r_post.fetch_add(1, Ordering::SeqCst);
                    }
                    tokio::time::sleep(Duration::from_millis(80)).await;
                } else {
                    session = None;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }));
    }

    tokio::time::sleep(Duration::from_millis(1000)).await;

    let killed_first = members[&addresses[0]].0.clone();
    nodes[0].start_kill().unwrap();
    assert!(!nodes[0].wait().await.unwrap().success());
    blackout_phase.store(1, Ordering::SeqCst);

    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let state = directory.capacity_state().await.unwrap();
            let cleared = deployments.iter().all(|(_, id)| {
                state.routes.get(&id.to_string()).is_some_and(|pair| {
                    pair.primary != killed_first && pair.backup != killed_first
                        && member_zone[&pair.primary] != member_zone[&pair.backup]
                })
            });
            if cleared { break; }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.expect("partial az-a worker loss did not re-protect onto surviving az-a worker");

    nodes[1].start_kill().unwrap();
    assert!(!nodes[1].wait().await.unwrap().success());
    blackout_phase.store(2, Ordering::SeqCst);

    if tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let all_progressed = blackout_writes.iter().all(|c| c.load(Ordering::SeqCst) >= 3)
                && blackout_reads.iter().all(|c| c.load(Ordering::SeqCst) >= 3);
            if all_progressed { break; }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.is_err() {
        let writes: Vec<_> = blackout_writes.iter().map(|c| c.load(Ordering::SeqCst)).collect();
        let reads: Vec<_> = blackout_reads.iter().map(|c| c.load(Ordering::SeqCst)).collect();
        let mut errs = Vec::new();
        for e in &last_read_errors { errs.push(e.lock().await.clone()); }
        panic!("full az-a blackout stalled writes/reads; writes={writes:?}; reads={reads:?}; read_errs={errs:?}");
    }

    let replacement_sockets: Vec<_> = (0..2).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let replacement_addresses: Vec<_> = replacement_sockets.iter().map(|s| s.local_addr().unwrap().to_string()).collect();
    drop(replacement_sockets);
    for idx in 0..2usize {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-az-a-replacement-{idx}")))
            .args(["--control", &replacement_addresses[idx], "--zone", "az-a"])
            .arg("--placement-capacity").arg(&budgets)
            .args(["--memory-limit", &(768 << 20).to_string(), "--warm-replica-bytes", &(128 << 20).to_string(), "--min-residency", "2"]);
        nodes.push(command.spawn().unwrap());
    }
    let (live_ids, live_zones, live_controls) = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let now = rtdb_directory::now_ms();
            let live: Vec<_> = directory.members().await.unwrap().into_iter()
                .filter(|m| m.may_receive_placements(now) && !killed_ids.contains(&m.id))
                .collect();
            if live.len() == 6 {
                let ids: BTreeSet<_> = live.iter().map(|m| m.id.clone()).collect();
                let zones: BTreeMap<_, _> = live.iter().map(|m| (m.id.clone(), m.availability_zone.clone())).collect();
                let controls: BTreeMap<_, _> = live.iter().map(|m| (m.id.clone(), m.control_address.clone().unwrap())).collect();
                break (ids, zones, controls);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("replacement az-a workers did not enroll");
    assert!(surviving_ids.is_subset(&live_ids));

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let state = directory.capacity_state().await.unwrap();
            let all_reprotected = deployments.iter().all(|(_, id)| {
                state.routes.get(&id.to_string()).is_some_and(|pair| {
                    live_ids.contains(&pair.primary)
                        && live_ids.contains(&pair.backup)
                        && live_zones[&pair.primary] != live_zones[&pair.backup]
                })
            });
            if all_reprotected { break; }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.expect("cell did not re-protect routes after az-a recovery");

    load_stop.cancel();
    for task in tasks {
        task.await.unwrap();
    }

    let final_state = directory.capacity_state().await.unwrap();
    let mut primary_load = BTreeMap::<rtdb_directory::MemberId, u64>::new();
    let mut backup_load = BTreeMap::<rtdb_directory::MemberId, u64>::new();
    for (_, id) in &deployments {
        let pair = &final_state.routes[&id.to_string()];
        assert!(!killed_ids.contains(&pair.primary));
        assert!(!killed_ids.contains(&pair.backup));
        assert_ne!(live_zones[&pair.primary], live_zones[&pair.backup]);
        *primary_load.entry(pair.primary.clone()).or_default() += demand_bytes;
        *backup_load.entry(pair.backup.clone()).or_default() += demand_bytes;
    }
    for member in &live_ids {
        let cap = final_state.workers[member].memory_bytes;
        assert!(primary_load.get(member).copied().unwrap_or(0) <= cap);
        assert!(primary_load.get(member).copied().unwrap_or(0) + backup_load.get(member).copied().unwrap_or(0) <= cap);
    }

    for (idx, (name, id, acked, latest_basis)) in acked_per_db.iter().enumerate() {
        assert!(replica_read_counts[idx].load(Ordering::SeqCst) > 0, "{name} never served an exact read from a warm replica");
        let expected_rows: BTreeMap<i64, String> = acked.lock().await.iter().cloned().collect();
        assert!(expected_rows.len() >= 5, "{name} expected >= 5 acked rows, got {}", expected_rows.len());
        let final_basis = latest_basis.lock().await.clone();
        let final_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&final_basis.value).unwrap().position();
        let backup = &final_state.routes[&id.to_string()].backup;
        let backup_control = &live_controls[backup];
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                    control::call(backup_control, &Request::WarmReplicaStatus { name: name.clone() }, Duration::from_secs(2), &control_key).await
                    && replica.through >= final_pos && replica.flight_endpoint.is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("new warm backup did not catch up to final basis after az recovery");

        let (mut exact, exact_bearer, source) = try_exact_session(flight_address, name, *id).await.unwrap();
        assert_eq!(source, "replica");
        let (rows, trailer) = read_at_least_page(&mut exact, &exact_bearer, final_basis, None).await
            .unwrap_or_else(|err| panic!(
                "{name}: final exact read failed (expected_rows={}, final_pos={}, backup={backup:?}, primary={:?}, replica_reads={}): {err}",
                expected_rows.len(), final_pos, final_state.routes[&id.to_string()].primary, replica_read_counts[idx].load(Ordering::SeqCst),
            ));
        let observed: BTreeMap<i64, String> = rows.into_iter().collect();
        let observed_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&trailer.basis.unwrap().value).unwrap().position();
        assert!(observed_pos >= final_pos);
        for (row_id, label) in &expected_rows {
            assert_eq!(observed.get(row_id), Some(label), "{name}: missing acknowledged row {row_id}");
        }
    }

    for node in nodes.iter_mut().skip(2) { node.kill().await.unwrap(); }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_replica_exact_reads_survive_logkeeper_and_writer_faults() {
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt as _;

    let root = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));

    let mut application = Cluster::start(Options::new([PRINCIPAL]).seed(72).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL]).seed(71)).await.unwrap();
    let keepers = application.keepers();
    assert_eq!(keepers.len(), 3);
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 720)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("activation-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [17u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["lk-a", "lk-b", "lk-c"];
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 64 << 20, "cpu_millis_per_second": 4000, "replay_bytes": 64 << 20 })),
        (&demand, json!({ "memory_bytes": 16 << 20, "cpu_millis_per_second": 1000, "replay_bytes": 16 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();
    drop(sockets);

    let mut nodes: Vec<_> = (0..3).map(|index| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]])
            .arg("--placement-capacity").arg(&budgets)
            .args(["--memory-limit", &(256 << 20).to_string(), "--warm-replica-bytes", &(32 << 20).to_string(), "--min-residency", "2"]);
        command.spawn().unwrap()
    }).collect();
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 3 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let control_for: BTreeMap<_, _> = members.iter().map(|(addr, id)| (id.clone(), addr.clone())).collect();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "aa".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "8"])
        .spawn().unwrap();

    let installation = Uuid::new_v4();
    let response = installer_request(install_address, certificate, json!({
        "operation": "admit_install", "token": token, "name": DATABASE, "authority": installation,
        "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
        "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": 1,
    })).await;
    assert_eq!(response["outcome"], "admitted", "{response}");

    let route = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()) {
                break pair.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));

    async fn open_exact(
        address: SocketAddr, installation: Uuid,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, String), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{DATABASE}@{}", installation.simple()).parse().unwrap());
        handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
        handshake.set_timeout(Duration::from_secs(8));
        let accepted = client.handshake(handshake).await?;
        let source = accepted.metadata().get("x-rtdb-exact-read-source").unwrap().to_str().unwrap().to_owned();
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source))
    }

    async fn query_items(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        selection: v1::at::Selection,
        page: Option<v1::Page>,
        timeout: Duration,
    ) -> Result<(Vec<(i64, String)>, v1::QueryTrailer), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(selection) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: "SELECT _id, label FROM items ORDER BY _id".into(),
            page,
            ..Default::default()
        };
        let command = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut get = tonic::Request::new(Ticket { ticket: command.encode_to_vec().into() });
        get.metadata_mut().insert("authorization", bearer.clone());
        get.set_timeout(timeout);
        let mut frames: Vec<FlightData> = client.do_get(get).await?.into_inner().try_collect().await?;
        let last = frames.pop().expect("query trailer");
        let trailer = v1::QueryTrailer::decode(last.app_metadata).unwrap();
        let stream = futures::stream::iter(frames.into_iter().map(Ok));
        let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream).try_collect().await.unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let labels = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..batch.num_rows() {
                out.push((ids.value(row), labels.value(row).to_owned()));
            }
        }
        Ok((out, trailer))
    }

    let (mut writer, writer_bearer) = flight_session(flight_address, installation).await;
    let b1 = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(1, "one")).await.unwrap().basis.unwrap();
    let b2 = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(2, "two")).await.unwrap().basis.unwrap();
    let b2_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&b2.value).unwrap().position();

    let backup_control = &control_for[&route.backup];
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(backup_control, &Request::WarmReplicaStatus { name: DATABASE.into() }, Duration::from_secs(2), &control_key).await
                && replica.through >= b2_pos && replica.flight_endpoint.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("initial warm backup did not catch up");

    let (mut exact, exact_bearer, source) = open_exact(flight_address, installation).await.unwrap();
    assert_eq!(source, "replica");
    let (rows, p1) = query_items(
        &mut exact, &exact_bearer, v1::at::Selection::AtLeast(b1.clone()),
        Some(v1::Page { limit: 1, after: Vec::new() }), Duration::from_secs(10),
    ).await.unwrap();
    assert_eq!(rows, vec![(1, "one".into())]);
    assert_eq!(p1.basis.as_ref().unwrap().value, b2.value);
    let page1_token = p1.next.expect("continuation token");

    application.stop(keepers[0]).await.unwrap();

    let b3 = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(3, "three")).await.unwrap().basis.unwrap();
    let (rows, catchup) = query_items(
        &mut exact, &exact_bearer, v1::at::Selection::AtLeast(b3.clone()), None, Duration::from_secs(10),
    ).await.unwrap();
    assert_eq!(rows, vec![(1, "one".into()), (2, "two".into()), (3, "three".into())]);
    assert_eq!(catchup.basis.unwrap().value, b3.value);

    let primary_idx = (0..3).find(|i| members[&addresses[*i]] == route.primary).unwrap();
    nodes[primary_idx].start_kill().unwrap();
    assert!(!nodes[primary_idx].wait().await.unwrap().success());

    let (rows, p2) = query_items(
        &mut exact, &exact_bearer, v1::at::Selection::AtLeast(b1.clone()),
        Some(v1::Page { limit: 1, after: page1_token }), Duration::from_secs(10),
    ).await.unwrap();
    assert_eq!(rows, vec![(2, "two".into())]);
    assert_eq!(p2.basis.as_ref().unwrap().value, b2.value);
    assert!(p2.next.is_none());

    let (mut promoted_writer, promoted_bearer) = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let channel = tonic::transport::Channel::from_shared(format!("http://{flight_address}")).unwrap().connect().await.unwrap();
            let mut client = FlightServiceClient::new(channel);
            let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
            let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
            handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
            handshake.metadata_mut().insert("x-xtdb-database", format!("{DATABASE}@{}", installation.simple()).parse().unwrap());
            handshake.set_timeout(Duration::from_secs(5));
            if let Ok(accepted) = client.handshake(handshake).await {
                let bearer = accepted.metadata().get("authorization").unwrap().clone();
                let mut greeting = accepted.into_inner();
                while let Ok(Some(_)) = greeting.message().await {}
                break (client, bearer);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.expect("warm replica did not promote under 2/3 Logkeeper quorum");
    assert_eq!(directory.deployment_by_name(DATABASE).await.unwrap().unwrap().holder.as_ref(), Some(&route.backup));
    let b4 = request_receipt(&mut promoted_writer, &promoted_bearer, "rtdb.v1.Transact", item_transaction(4, "four")).await.unwrap().basis.unwrap();
    let b4_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&b4.value).unwrap().position();

    let (mut post_promo_exact, post_promo_bearer, post_promo_source) = open_exact(flight_address, installation).await.unwrap();
    assert_eq!(post_promo_source, "holder");
    let (rows, trailer) = query_items(
        &mut post_promo_exact, &post_promo_bearer, v1::at::Selection::Exactly(b4.clone()), None, Duration::from_secs(10),
    ).await.unwrap();
    assert_eq!(rows, vec![(1, "one".into()), (2, "two".into()), (3, "three".into()), (4, "four".into())]);
    assert_eq!(rtdb_types::rtdb_v1::Basis::from_bytes(&trailer.basis.unwrap().value).unwrap().position(), b4_pos);

    application.stop(keepers[1]).await.unwrap();

    let mut blocked_write = tonic::Request::new(Action {
        r#type: "rtdb.v1.Transact".into(),
        body: item_transaction(5, "quorum-lost").encode_to_vec().into(),
    });
    blocked_write.metadata_mut().insert("authorization", promoted_bearer.clone());
    blocked_write.set_timeout(Duration::from_secs(4));
    assert!(promoted_writer.do_action(blocked_write).await.is_err());

    let quorum_lost_read = query_items(
        &mut post_promo_exact, &post_promo_bearer, v1::at::Selection::Exactly(b4.clone()), None, Duration::from_secs(4),
    ).await;
    assert!(quorum_lost_read.is_err());

    application.restart(keepers[1]).await.unwrap();

    let mut last_err = String::new();
    let b5 = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let (mut w, wb) = {
                let channel = tonic::transport::Channel::from_shared(format!("http://{flight_address}")).unwrap().connect().await.unwrap();
                let mut client = FlightServiceClient::new(channel);
                let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
                let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
                handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
                handshake.metadata_mut().insert("x-xtdb-database", format!("{DATABASE}@{}", installation.simple()).parse().unwrap());
                handshake.set_timeout(Duration::from_secs(10));
                match client.handshake(handshake).await {
                    Ok(accepted) => {
                        let bearer = accepted.metadata().get("authorization").unwrap().clone();
                        let mut greeting = accepted.into_inner();
                        while let Ok(Some(_)) = greeting.message().await {}
                        (client, bearer)
                    }
                    Err(e) => {
                        last_err = format!("handshake: {e}");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            };
            match request_receipt(&mut w, &wb, "rtdb.v1.Transact", item_transaction(5, "recovered")).await {
                Ok(receipt) => break receipt.basis.unwrap(),
                Err(e) => {
                    last_err = format!("transact: {e}");
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }).await.unwrap_or_else(|e| {
        panic!("writes did not recover after restoring 2/3 Logkeeper quorum: {e}; last_err={last_err}");
    });

    let (mut recovered_exact, recovered_bearer, _) = open_exact(flight_address, installation).await.unwrap();
    let (rows, trailer) = query_items(
        &mut recovered_exact, &recovered_bearer, v1::at::Selection::AtLeast(b5.clone()), None, Duration::from_secs(10),
    ).await.unwrap();
    assert_eq!(rows, vec![
        (1, "one".into()), (2, "two".into()), (3, "three".into()), (4, "four".into()), (5, "recovered".into()),
    ]);
    assert_eq!(trailer.basis.unwrap().value, b5.value);

    for (idx, node) in nodes.iter_mut().enumerate() {
        if idx != primary_idx {
            node.kill().await.unwrap();
        }
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

async fn run_exact_read_offload_bench(
    directory: Arc<dyn Directory>,
    directory_arg: String,
    tag: &str,
    stop: CancellationToken,
) {
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    use std::time::Instant;

    fn batch_item_transaction(ids: std::ops::Range<i64>, prefix: &str) -> v1::TransactRequest {
        let rows = ids.map(|id| v1::Row {
            cells: [
                ("_id".into(), scalar(Arc::new(Int64Array::from(vec![id])))),
                ("label".into(), scalar(Arc::new(StringArray::from(vec![format!("{prefix}-{id}")])))),
            ].into(),
            ..Default::default()
        }).collect();
        v1::TransactRequest {
            key: Uuid::new_v4().as_bytes().to_vec(),
            ops: vec![v1::Op {
                op: Some(v1::op::Op::Put(v1::Put {
                    branch: "main".into(),
                    table: "items".into(),
                    rows,
                    ..Default::default()
                })),
            }],
            ..Default::default()
        }
    }

    fn summarize_latencies(mut samples_us: Vec<u64>, elapsed: Duration) -> serde_json::Value {
        samples_us.sort_unstable();
        let n = samples_us.len();
        let pct = |p: f64| -> f64 {
            if n == 0 {
                return 0.0;
            }
            let idx = ((p / 100.0) * (n as f64)).ceil() as usize;
            let idx = idx.saturating_sub(1).min(n - 1);
            samples_us[idx] as f64 / 1000.0
        };
        let qps = if elapsed.as_secs_f64() > 0.0 { n as f64 / elapsed.as_secs_f64() } else { 0.0 };
        json!({
            "count": n,
            "elapsed_s": (elapsed.as_secs_f64() * 1000.0).round() / 1000.0,
            "ops_per_s": (qps * 100.0).round() / 100.0,
            "p50_ms": (pct(50.0) * 1000.0).round() / 1000.0,
            "p95_ms": (pct(95.0) * 1000.0).round() / 1000.0,
            "p99_ms": (pct(99.0) * 1000.0).round() / 1000.0,
            "max_ms": (pct(100.0) * 1000.0).round() / 1000.0,
        })
    }

    async fn open_bench_session_ex(
        address: SocketAddr, name: &str, installation: Uuid, exact_read: bool, exact_failover: bool,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, Option<String>, Option<String>), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        if exact_read {
            handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
        }
        if exact_failover {
            handshake.metadata_mut().insert("x-rtdb-exact-read-failover", "1".parse().unwrap());
        }
        handshake.set_timeout(Duration::from_secs(10));
        let accepted = client.handshake(handshake).await?;
        assert!(accepted.metadata().get("x-rtdb-flight-exact-principal").is_none());
        let source = accepted.metadata().get("x-rtdb-exact-read-source").map(|v| v.to_str().unwrap().to_owned());
        let failover = accepted.metadata().get("x-rtdb-exact-read-failover").map(|v| v.to_str().unwrap().to_owned());
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source, failover))
    }

    async fn open_bench_session(
        address: SocketAddr, name: &str, installation: Uuid, exact_read: bool,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, Option<String>), tonic::Status> {
        let (client, bearer, source, _) = open_bench_session_ex(address, name, installation, exact_read, false).await?;
        Ok((client, bearer, source))
    }

    async fn run_agg_query(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        selection: v1::at::Selection,
    ) -> Result<(i64, i64, u64), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(selection) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: "SELECT COUNT(*), MAX(_id) FROM items WHERE _id > 0".into(),
            ..Default::default()
        };
        let command = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut get = tonic::Request::new(Ticket { ticket: command.encode_to_vec().into() });
        get.metadata_mut().insert("authorization", bearer.clone());
        get.set_timeout(Duration::from_secs(10));
        let mut frames: Vec<FlightData> = client.do_get(get).await?.into_inner().try_collect().await?;
        let last = frames.pop().expect("query trailer");
        let trailer = v1::QueryTrailer::decode(last.app_metadata).unwrap();
        let basis_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&trailer.basis.unwrap().value).unwrap().position();
        let stream = futures::stream::iter(frames.into_iter().map(Ok));
        let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream).try_collect().await.unwrap();
        let batch = batches.first().expect("aggregate row");
        let count = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        let sum = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        Ok((count, sum, basis_pos))
    }

    let root = tempfile::tempdir().unwrap();
    let _stop = stop.clone().drop_guard();

    let mut application = Cluster::start(Options::new([PRINCIPAL]).seed(76).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL]).seed(75)).await.unwrap();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 760)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("activation-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [19u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_arg,
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["bench-a", "bench-b", "bench-c"];
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 512 << 20, "cpu_millis_per_second": 4000, "replay_bytes": 64 << 20 })),
        (&demand, json!({ "memory_bytes": 128 << 20, "cpu_millis_per_second": 1000, "replay_bytes": 32 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();
    drop(sockets);

    let nodes: Vec<_> = (0..3).map(|index| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]])
            .arg("--placement-capacity").arg(&budgets)
            .args(["--memory-limit", &(2u64 << 30).to_string(), "--warm-replica-bytes", &(256 << 20).to_string(), "--min-residency", "2"]);
        command.spawn().unwrap()
    }).collect();
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 3 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let control_for: BTreeMap<_, _> = members.iter().map(|(addr, id)| (id.clone(), addr.clone())).collect();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "aa".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "8"])
        .spawn().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));

    let admit_and_seed = |name: &'static str| {
        let directory = directory.clone();
        let control_for = control_for.clone();
        let control_key = control_key.clone();
        let token = token.clone();
        let authority = environment.authority.clone();
        let control_connection = control_connection.clone();
        let cell = environment.cell.clone();
        let certificate = certificate.clone();
        async move {
            let installation = Uuid::new_v4();
            let response = installer_request(install_address, certificate, json!({
                "operation": "admit_install", "token": token, "name": name, "authority": installation,
                "incarnation": 1, "org": "acme", "activation_authority": authority,
                "control_connection_sha256": control_connection, "cell": cell, "attempt": 1,
            })).await;
            assert_eq!(response["outcome"], "admitted", "{response}");
            let route = tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()) {
                        break pair.clone();
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }).await.unwrap();
            let (mut seeder, seeder_bearer, _) = open_bench_session(flight_address, name, installation, false).await.unwrap();
            let mut seed_basis = None;
            for chunk in 0..10 {
                let start = chunk * 20 + 1;
                let receipt = request_receipt(
                    &mut seeder, &seeder_bearer, "rtdb.v1.Transact", batch_item_transaction(start..(start + 20), "seed"),
                ).await.unwrap();
                seed_basis = receipt.basis;
            }
            let seed_basis = seed_basis.unwrap();
            let seed_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&seed_basis.value).unwrap().position();
            let backup_control = &control_for[&route.backup];
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                        control::call(backup_control, &Request::WarmReplicaStatus { name: name.into() }, Duration::from_secs(2), &control_key).await
                        && replica.through >= seed_pos && replica.flight_endpoint.is_some()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }).await.expect("warm backup did not catch up after seed");
            (installation, route, seed_basis)
        }
    };

    let (holder_id, _holder_route, holder_seed) = admit_and_seed("bench-holder").await;
    let (replica_id, replica_route, replica_seed) = admit_and_seed("bench-replica").await;

    let arm_duration = Duration::from_secs(5);
    let reader_concurrency = 4usize;

    async fn run_arm(
        flight_address: SocketAddr,
        name: &str,
        installation: Uuid,
        exact_read: bool,
        pinned_basis: Option<v1::Basis>,
        initial_basis: v1::Basis,
        next_id: Arc<AtomicI64>,
        duration: Duration,
        readers: usize,
        write_interval: Option<Duration>,
    ) -> serde_json::Value {
        let done = Arc::new(AtomicBool::new(false));
        let (basis_tx, basis_rx) = tokio::sync::watch::channel(initial_basis);

        let mut reader_sessions = Vec::with_capacity(readers);
        for _ in 0..readers {
            let (client, bearer, source) = open_bench_session(flight_address, name, installation, exact_read).await.unwrap();
            if exact_read {
                assert_eq!(source.as_deref(), Some("replica"), "expected warm replica session");
            }
            reader_sessions.push((client, bearer));
        }
        let (mut writer_client, writer_bearer, _) = open_bench_session(flight_address, name, installation, false).await.unwrap();

        let started = Instant::now();
        let writer_done = done.clone();
        let writer_id = next_id.clone();
        let writer_task = tokio::spawn(async move {
            let mut latencies = Vec::new();
            while !writer_done.load(Ordering::Relaxed) {
                let id = writer_id.fetch_add(1, Ordering::Relaxed);
                let t0 = Instant::now();
                let receipt = request_receipt(
                    &mut writer_client, &writer_bearer, "rtdb.v1.Transact", item_transaction(id, "bench"),
                ).await.unwrap();
                let elapsed = t0.elapsed();
                latencies.push(elapsed.as_micros() as u64);
                let _ = basis_tx.send(receipt.basis.unwrap());
                if let Some(interval) = write_interval
                    && let Some(rest) = interval.checked_sub(elapsed)
                {
                    tokio::time::sleep(rest).await;
                }
            }
            latencies
        });

        let mut reader_tasks = Vec::with_capacity(readers);
        for (mut client, bearer) in reader_sessions {
            let reader_done = done.clone();
            let reader_rx = basis_rx.clone();
            let pinned = pinned_basis.clone();
            reader_tasks.push(tokio::spawn(async move {
                let mut latencies = Vec::new();
                while !reader_done.load(Ordering::Relaxed) {
                    let (selection, min_pos) = match &pinned {
                        Some(basis) => {
                            let pos = rtdb_types::rtdb_v1::Basis::from_bytes(&basis.value).unwrap().position();
                            (v1::at::Selection::Exactly(basis.clone()), pos)
                        }
                        None => {
                            let basis = reader_rx.borrow().clone();
                            let pos = rtdb_types::rtdb_v1::Basis::from_bytes(&basis.value).unwrap().position();
                            (v1::at::Selection::AtLeast(basis), pos)
                        }
                    };
                    let t0 = Instant::now();
                    let (count, max_id, returned_pos) = run_agg_query(&mut client, &bearer, selection).await.unwrap_or_else(|e| {
                        panic!("reader failed (exact_read={exact_read}, pinned={}, done_reads={}): {e}", pinned.is_some(), latencies.len());
                    });
                    latencies.push(t0.elapsed().as_micros() as u64);
                    assert!(count >= 200 && max_id >= 200);
                    if pinned.is_some() {
                        assert_eq!(returned_pos, min_pos);
                    } else {
                        assert!(returned_pos >= min_pos);
                    }
                }
                latencies
            }));
        }

        tokio::time::sleep(duration).await;
        done.store(true, Ordering::Relaxed);
        let writer_latencies = writer_task.await.unwrap();
        let mut reader_latencies = Vec::new();
        for task in reader_tasks {
            reader_latencies.extend(task.await.unwrap());
        }
        let elapsed = started.elapsed();
        json!({
            "writes": summarize_latencies(writer_latencies, elapsed),
            "reads": summarize_latencies(reader_latencies, elapsed),
            "latest_basis_pos": rtdb_types::rtdb_v1::Basis::from_bytes(&basis_rx.borrow().value).unwrap().position(),
            "latest_basis": basis_rx.borrow().value,
        })
    }

    let holder_next_id = Arc::new(AtomicI64::new(201));
    let replica_next_id = Arc::new(AtomicI64::new(201));

    let arm_a_at_least = run_arm(
        flight_address, "bench-holder", holder_id, false, None, holder_seed.clone(),
        holder_next_id.clone(), arm_duration, reader_concurrency, Some(Duration::from_millis(25)),
    ).await;
    let latest_after_a = v1::Basis {
        value: serde_json::from_value::<Vec<u8>>(arm_a_at_least["latest_basis"].clone()).unwrap(),
    };

    let arm_b_at_least = run_arm(
        flight_address, "bench-replica", replica_id, true, None, replica_seed.clone(),
        replica_next_id.clone(), arm_duration, reader_concurrency, Some(Duration::from_millis(25)),
    ).await;
    let latest_after_b = v1::Basis {
        value: serde_json::from_value::<Vec<u8>>(arm_b_at_least["latest_basis"].clone()).unwrap(),
    };

    let arm_a_exact = run_arm(
        flight_address, "bench-holder", holder_id, false, Some(holder_seed.clone()), latest_after_a,
        holder_next_id.clone(), arm_duration, reader_concurrency, None,
    ).await;

    let arm_b_exact = run_arm(
        flight_address, "bench-replica", replica_id, true, Some(replica_seed.clone()), latest_after_b,
        replica_next_id.clone(), arm_duration, reader_concurrency, None,
    ).await;

    let (mut handoff_exact, handoff_exact_bearer, handoff_source) = open_bench_session(flight_address, "bench-replica", replica_id, true).await.unwrap();
    assert_eq!(handoff_source.as_deref(), Some("replica"));
    let (mut failover_exact, failover_exact_bearer, failover_source, failover_ack) =
        open_bench_session_ex(flight_address, "bench-replica", replica_id, true, true).await.unwrap();
    assert_eq!(failover_source.as_deref(), Some("replica"));
    assert_eq!(failover_ack.as_deref(), Some("1"));
    let handoff_started = Instant::now();
    let drain_status = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .args(["drain", "--directory", &environment.directory, "--member", replica_route.primary.as_str()])
        .status().await.unwrap();
    assert!(drain_status.success());
    let promoted_holder = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(holder) = directory.deployment_by_name("bench-replica").await.unwrap().and_then(|d| d.holder)
                && holder != replica_route.primary
            {
                break holder;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("planned primary drain did not hand off to backup");
    let handoff_ms = handoff_started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(promoted_holder, replica_route.backup);

    let write_recover_start = Instant::now();
    let post_id = replica_next_id.fetch_add(1, Ordering::Relaxed);
    let post_basis = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok((mut w, wb, _)) = open_bench_session(flight_address, "bench-replica", replica_id, false).await
                && let Ok(receipt) = request_receipt(&mut w, &wb, "rtdb.v1.Transact", item_transaction(post_id, "post-handoff")).await
            {
                break receipt.basis.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.unwrap();
    let writer_recover_ms = write_recover_start.elapsed().as_secs_f64() * 1000.0;

    let failover_start = Instant::now();
    let (failover_count, failover_max_id, failover_pos) = run_agg_query(
        &mut failover_exact, &failover_exact_bearer, v1::at::Selection::AtLeast(post_basis.clone()),
    ).await.expect("failover-enabled exact-read session should survive planned promotion");
    let failover_second = run_agg_query(
        &mut failover_exact, &failover_exact_bearer, v1::at::Selection::Exactly(replica_seed.clone()),
    ).await.expect("subsequent call on original bearer should reuse failover alias");
    let failover_recover_ms = failover_start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(failover_count, post_id);
    assert_eq!(failover_max_id, post_id);
    assert_eq!(failover_second.0, 200);

    let exact_recover_start = Instant::now();
    let existing_session_survived = run_agg_query(
        &mut handoff_exact, &handoff_exact_bearer, v1::at::Selection::AtLeast(post_basis.clone()),
    ).await.is_ok();
    let (mut recovered_exact, recovered_bearer, recovered_source) = open_bench_session(flight_address, "bench-replica", replica_id, true).await.unwrap();
    let (final_count, final_max_id, final_pos) = run_agg_query(
        &mut recovered_exact, &recovered_bearer, v1::at::Selection::AtLeast(post_basis.clone()),
    ).await.unwrap();
    let exact_recover_ms = exact_recover_start.elapsed().as_secs_f64() * 1000.0;
    let post_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&post_basis.value).unwrap().position();
    assert_eq!(final_count, post_id);
    assert_eq!(final_max_id, post_id);
    assert!(final_pos >= post_pos);
    assert!(failover_pos >= post_pos);

    let strip = |mut v: serde_json::Value| {
        v.as_object_mut().unwrap().remove("latest_basis");
        v
    };
    let report = json!({
        "config": {
            "readers": reader_concurrency,
            "arm_seconds": arm_duration.as_secs(),
            "seed_rows": 200,
            "at_least_write_interval_ms": 25,
            "exact_pinned_write_mode": "unthrottled",
            "demand_memory_mib": 128,
            "demand_cpu_millis_per_second": 1000,
        },
        "arm_a_holder_at_least": strip(arm_a_at_least),
        "arm_b_replica_at_least": strip(arm_b_at_least),
        "arm_a_holder_exact_pinned": strip(arm_a_exact),
        "arm_b_replica_exact_pinned": strip(arm_b_exact),
        "arm_c_planned_handoff": {
            "handoff_ms": (handoff_ms * 100.0).round() / 100.0,
            "writer_recover_ms": (writer_recover_ms * 100.0).round() / 100.0,
            "exact_recover_ms": (exact_recover_ms * 100.0).round() / 100.0,
            "failover_exact_recover_ms": (failover_recover_ms * 100.0).round() / 100.0,
            "existing_exact_session_survived_promotion": existing_session_survived,
            "failover_exact_session_survived_promotion": true,
            "post_handoff_exact_source": recovered_source,
            "verified_total_rows": final_count,
        }
    });
    println!("{tag}={}", serde_json::to_string_pretty(&report).unwrap());

    for mut node in nodes {
        node.kill().await.unwrap();
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "local release-mode exact-read benchmark"]
async fn bench_warm_replica_exact_read_offload_under_write_load() {
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));
    run_exact_read_offload_bench(directory, directory_address.to_string(), "PROOF6_BENCH_JSON", stop.clone()).await;
    directory_task.await.unwrap().unwrap();
}

#[cfg(all(unix, feature = "dynamodb"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "local release-mode DynamoDB exact-read benchmark"]
async fn bench_dynamodb_warm_replica_exact_read_offload_and_failover() {
    let Ok(endpoint) = std::env::var("RTDB_DYNAMODB_ENDPOINT") else {
        panic!("RTDB_DYNAMODB_ENDPOINT must be set for bench_dynamodb_warm_replica_exact_read_offload_and_failover");
    };
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let prefix = format!("rtdb-bench-{}", Uuid::new_v4().simple());
    let directory = rtdb_directory::DynamoDirectory::local(&endpoint, rtdb_directory::DynamoTables::with_prefix(&prefix));
    directory.create_tables().await.unwrap();
    let directory = Arc::new(directory.follow_admission_slots().await.unwrap());
    run_exact_read_offload_bench(directory, format!("dynamodb:{prefix}"), "PROOF8_DYNAMODB_BENCH_JSON", stop).await;
}

#[tokio::test]
async fn exact_read_failover_session_survives_drain_promotion_and_pagination() {
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt as _;

    async fn open_exact(
        address: SocketAddr, name: &str, installation: Uuid, failover: bool,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, String, Option<String>), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
        if failover {
            handshake.metadata_mut().insert("x-rtdb-exact-read-failover", "1".parse().unwrap());
        }
        handshake.set_timeout(Duration::from_secs(10));
        let accepted = client.handshake(handshake).await?;
        assert!(accepted.metadata().get("x-rtdb-flight-exact-principal").is_none());
        let source = accepted.metadata().get("x-rtdb-exact-read-source").unwrap().to_str().unwrap().to_owned();
        let failover_ack = accepted.metadata().get("x-rtdb-exact-read-failover").map(|v| v.to_str().unwrap().to_owned());
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source, failover_ack))
    }

    async fn run_paged(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        selection: v1::at::Selection,
        after: Vec<u8>,
    ) -> Result<(Vec<(i64, String)>, v1::QueryTrailer), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(selection) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: "SELECT _id, label FROM items ORDER BY _id".into(),
            page: Some(v1::Page { limit: 1, after }),
            ..Default::default()
        };
        let ticket = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut call = tonic::Request::new(Ticket { ticket: ticket.encode_to_vec().into() });
        call.metadata_mut().insert("authorization", bearer.clone());
        call.set_timeout(Duration::from_secs(10));
        let mut stream = client.do_get(call).await?.into_inner();
        let mut frames = Vec::new();
        let mut trailer = None;
        while let Some(frame) = stream.message().await? {
            if frame.data_header.is_empty() && frame.data_body.is_empty() && !frame.app_metadata.is_empty() {
                trailer = Some(v1::QueryTrailer::decode(frame.app_metadata.as_ref()).unwrap());
            } else {
                frames.push(Ok::<FlightData, arrow_flight::error::FlightError>(frame));
            }
        }
        let batches: Vec<_> = FlightRecordBatchStream::new_from_flight_data(futures::stream::iter(frames)).try_collect().await.unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let labels = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..batch.num_rows() {
                rows.push((ids.value(row), labels.value(row).to_owned()));
            }
        }
        Ok((rows, trailer.expect("query trailer")))
    }

    let root = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));

    let mut application = Cluster::start(Options::new([PRINCIPAL]).seed(86).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL]).seed(85)).await.unwrap();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 860)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("control-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [31u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["fo-a", "fo-b", "fo-c"];
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 64 << 20, "cpu_millis_per_second": 500, "replay_bytes": 64 << 20 })),
        (&demand, json!({ "memory_bytes": 16 << 20, "cpu_millis_per_second": 100, "replay_bytes": 16 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();
    drop(sockets);

    let nodes: Vec<_> = (0..3).map(|index| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]])
            .arg("--placement-capacity").arg(&budgets)
            .args(["--memory-limit", &(192 << 20).to_string(), "--warm-replica-bytes", &(24 << 20).to_string(), "--min-residency", "60"]);
        command.spawn().unwrap()
    }).collect();
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 3 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let control_for: BTreeMap<_, _> = members.iter().map(|(addr, id)| (id.clone(), addr.clone())).collect();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "ef".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "8"])
        .spawn().unwrap();

    let installation = Uuid::new_v4();
    let admitted = installer_request(install_address, certificate, json!({
        "operation": "admit_install", "token": token, "name": "failover-db", "authority": installation,
        "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
        "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": 1,
    })).await;
    assert_eq!(admitted["outcome"], "admitted", "{admitted}");
    let route = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()) {
                break pair.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));

    let (mut writer, writer_bearer) = flight_session_for(flight_address, "failover-db", installation).await;
    let r1 = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(1, "one")).await.unwrap();
    let r2 = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(2, "two")).await.unwrap();
    let b1 = r1.basis.unwrap();
    let b2 = r2.basis.unwrap();
    let b2_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&b2.value).unwrap().position();

    let backup_control = &control_for[&route.backup];
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(backup_control, &Request::WarmReplicaStatus { name: "failover-db".into() }, Duration::from_secs(2), &control_key).await
                && replica.through >= b2_pos && replica.flight_endpoint.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("warm backup did not warm up");

    let (mut default_exact, default_bearer, default_source, default_failover) =
        open_exact(flight_address, "failover-db", installation, false).await.unwrap();
    assert_eq!(default_source, "replica");
    assert_eq!(default_failover, None);

    let (mut failover_exact, failover_bearer, failover_source, failover_ack) =
        open_exact(flight_address, "failover-db", installation, true).await.unwrap();
    assert_eq!(failover_source, "replica");
    assert_eq!(failover_ack.as_deref(), Some("1"));

    let (page1_rows, page1_trailer) = run_paged(
        &mut failover_exact, &failover_bearer, v1::at::Selection::AtLeast(b1.clone()), Vec::new(),
    ).await.unwrap();
    assert_eq!(page1_rows, vec![(1, "one".into())]);
    assert_eq!(page1_trailer.basis.as_ref().unwrap().value, b2.value);
    let page_token = page1_trailer.next.expect("page 1 continuation token");

    let drain_status = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .args(["drain", "--directory", &environment.directory, "--member", route.primary.as_str()])
        .status().await.unwrap();
    assert!(drain_status.success());
    let promoted = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(holder) = directory.deployment_by_name("failover-db").await.unwrap().and_then(|d| d.holder)
                && holder != route.primary
            {
                break holder;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("primary drain did not promote backup");
    assert_eq!(promoted, route.backup);

    assert_eq!(
        run_paged(&mut default_exact, &default_bearer, v1::at::Selection::AtLeast(b1.clone()), Vec::new()).await.unwrap_err().code(),
        tonic::Code::Unavailable,
    );

    let (page2_rows, page2_trailer) = run_paged(
        &mut failover_exact, &failover_bearer, v1::at::Selection::AtLeast(b1.clone()), page_token,
    ).await.expect("failover exact session must resume pagination transparently across promotion");
    assert_eq!(page2_rows, vec![(2, "two".into())]);
    assert_eq!(page2_trailer.basis.as_ref().unwrap().value, b2.value);
    assert!(page2_trailer.next.is_none());

    let (alias_rows, _) = run_paged(
        &mut failover_exact, &failover_bearer, v1::at::Selection::Exactly(b1.clone()), Vec::new(),
    ).await.expect("subsequent call on original bearer should stick to failover alias");
    assert_eq!(alias_rows, vec![(1, "one".into())]);

    let bogus_basis = v1::Basis { value: rtdb_types::rtdb_v1::Basis::new([99u8; 16], 1).to_bytes().to_vec() };
    let err = run_paged(
        &mut failover_exact, &failover_bearer, v1::at::Selection::Exactly(bogus_basis), Vec::new(),
    ).await.unwrap_err();
    assert_ne!(err.code(), tonic::Code::Unavailable);

    for mut node in nodes {
        node.kill().await.unwrap();
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

#[tokio::test]
async fn proof7_exact_read_failover_chaos_drain_sigkill_fail_closed_and_quorum() {
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    async fn open_exact(
        address: SocketAddr, name: &str, installation: Uuid,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, String), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
        handshake.metadata_mut().insert("x-rtdb-exact-read-failover", "1".parse().unwrap());
        handshake.set_timeout(Duration::from_secs(10));
        let accepted = client.handshake(handshake).await?;
        let source = accepted.metadata().get("x-rtdb-exact-read-source").unwrap().to_str().unwrap().to_owned();
        assert_eq!(accepted.metadata().get("x-rtdb-exact-read-failover").and_then(|v| v.to_str().ok()), Some("1"));
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source))
    }

    async fn query_items(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        selection: v1::at::Selection,
        page: Option<v1::Page>,
        timeout: Duration,
    ) -> Result<(Vec<(i64, String)>, v1::QueryTrailer, Option<String>), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(selection) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: "SELECT _id, label FROM items ORDER BY _id".into(),
            page,
            ..Default::default()
        };
        let ticket = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut call = tonic::Request::new(Ticket { ticket: ticket.encode_to_vec().into() });
        call.metadata_mut().insert("authorization", bearer.clone());
        call.set_timeout(timeout);
        let response = client.do_get(call).await?;
        let source = response.metadata().get("x-rtdb-exact-read-source").and_then(|v| v.to_str().ok()).map(str::to_owned);
        let mut stream = response.into_inner();
        let mut frames = Vec::new();
        let mut trailer = None;
        while let Some(frame) = stream.message().await? {
            if frame.data_header.is_empty() && frame.data_body.is_empty() && !frame.app_metadata.is_empty() {
                trailer = Some(v1::QueryTrailer::decode(frame.app_metadata.as_ref()).unwrap());
            } else {
                frames.push(Ok::<FlightData, arrow_flight::error::FlightError>(frame));
            }
        }
        let batches: Vec<_> = FlightRecordBatchStream::new_from_flight_data(futures::stream::iter(frames)).try_collect().await.unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let labels = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..batch.num_rows() {
                rows.push((ids.value(row), labels.value(row).to_owned()));
            }
        }
        Ok((rows, trailer.expect("query trailer"), source))
    }

    async fn open_writer(
        address: SocketAddr, name: &str, installation: Uuid,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        handshake.set_timeout(Duration::from_secs(10));
        let accepted = client.handshake(handshake).await?;
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer))
    }

    const DB: &str = "proof7-chaos";
    let root = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));

    let mut application = Cluster::start(Options::new([PRINCIPAL]).seed(96).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL]).seed(95)).await.unwrap();
    let keepers = application.keepers();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 960)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("control-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [37u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..4).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["p7-a", "p7-b", "p7-c", "p7-d"];
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 64 << 20, "cpu_millis_per_second": 500, "replay_bytes": 64 << 20 })),
        (&demand, json!({ "memory_bytes": 16 << 20, "cpu_millis_per_second": 100, "replay_bytes": 16 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();
    drop(sockets);

    let mut nodes: Vec<_> = (0..4).map(|index| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]])
            .arg("--placement-capacity").arg(&budgets)
            .args(["--memory-limit", &(192 << 20).to_string(), "--warm-replica-bytes", &(24 << 20).to_string(), "--min-residency", "60"]);
        command.spawn().unwrap()
    }).collect();
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 4 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let control_for: BTreeMap<_, _> = members.iter().map(|(addr, id)| (id.clone(), addr.clone())).collect();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "d7".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "8"])
        .spawn().unwrap();

    let installation = Uuid::new_v4();
    let admitted = installer_request(install_address, certificate, json!({
        "operation": "admit_install", "token": token, "name": DB, "authority": installation,
        "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
        "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": 1,
    })).await;
    assert_eq!(admitted["outcome"], "admitted", "{admitted}");
    let route = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()) {
                break pair.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));

    let (mut writer, writer_bearer) = open_writer(flight_address, DB, installation).await.unwrap();
    let mut bases = Vec::new();
    for i in 1..=6i64 {
        let receipt = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(i, &format!("seed-{i}"))).await.unwrap();
        bases.push(receipt.basis.unwrap());
    }
    let b1 = bases[0].clone();
    let b6 = bases[5].clone();
    let b6_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&b6.value).unwrap().position();

    tokio::time::timeout(Duration::from_secs(15), async {
        let backup_control = &control_for[&route.backup];
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(backup_control, &Request::WarmReplicaStatus { name: DB.into() }, Duration::from_secs(2), &control_key).await
                && replica.through >= b6_pos && replica.flight_endpoint.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("initial warm backup did not catch up");

    let (mut s1, s1_bearer, s1_source) = open_exact(flight_address, DB, installation).await.unwrap();
    assert_eq!(s1_source, "replica");
    let (mut s2, s2_bearer, s2_source) = open_exact(flight_address, DB, installation).await.unwrap();
    assert_eq!(s2_source, "replica");

    let (p1_rows, p1_trailer, p1_source) = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::AtLeast(b1.clone()),
        Some(v1::Page { limit: 2, after: Vec::new() }), Duration::from_secs(10),
    ).await.unwrap();
    assert_eq!(p1_rows, vec![(1, "seed-1".into()), (2, "seed-2".into())]);
    assert_eq!(p1_source.as_deref(), Some("replica"));
    assert_eq!(p1_trailer.basis.as_ref().unwrap().value, b6.value);
    let page1_token = p1_trailer.next.expect("page 1 continuation token");

    let reader_stop = Arc::new(AtomicBool::new(false));
    let drain_reader_ok = Arc::new(AtomicU64::new(0));
    let drain_reader_err = Arc::new(AtomicU64::new(0));
    let reader_task = {
        let reader_stop = reader_stop.clone();
        let ok_count = drain_reader_ok.clone();
        let err_count = drain_reader_err.clone();
        let b1 = b1.clone();
        tokio::spawn(async move {
            while !reader_stop.load(Ordering::Relaxed) {
                match query_items(&mut s2, &s2_bearer, v1::at::Selection::AtLeast(b1.clone()), None, Duration::from_secs(10)).await {
                    Ok((rows, _, _)) if rows.len() >= 6 => { ok_count.fetch_add(1, Ordering::Relaxed); }
                    _ => { err_count.fetch_add(1, Ordering::Relaxed); }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            (s2, s2_bearer)
        })
    };

    let drain_started = std::time::Instant::now();
    let drain_status = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .args(["drain", "--directory", &environment.directory, "--member", route.primary.as_str()])
        .status().await.unwrap();
    assert!(drain_status.success());
    let promoted = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(holder) = directory.deployment_by_name(DB).await.unwrap().and_then(|d| d.holder)
                && holder != route.primary
            {
                break holder;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("primary drain did not promote backup");
    let drain_handoff_ms = drain_started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(promoted, route.backup);

    let (p2_rows, p2_trailer, _) = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::AtLeast(b1.clone()),
        Some(v1::Page { limit: 2, after: page1_token }), Duration::from_secs(10),
    ).await.expect("page 2 must survive drain promotion");
    assert_eq!(p2_rows, vec![(3, "seed-3".into()), (4, "seed-4".into())]);
    assert_eq!(p2_trailer.basis.as_ref().unwrap().value, b6.value);
    let page2_token = p2_trailer.next.expect("page 2 continuation token");
    let (p3_rows, p3_trailer, _) = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::AtLeast(b1.clone()),
        Some(v1::Page { limit: 2, after: page2_token }), Duration::from_secs(10),
    ).await.expect("page 3 must survive drain promotion");
    assert_eq!(p3_rows, vec![(5, "seed-5".into()), (6, "seed-6".into())]);
    assert!(p3_trailer.next.is_none());

    reader_stop.store(true, Ordering::Relaxed);
    let (mut s2, s2_bearer) = reader_task.await.unwrap();
    assert_eq!(drain_reader_err.load(Ordering::Relaxed), 0, "failover reader hit errors during drain");
    assert!(drain_reader_ok.load(Ordering::Relaxed) > 0);

    let (mut writer, writer_bearer, b7) = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok((mut w, wb)) = open_writer(flight_address, DB, installation).await
                && let Ok(receipt) = request_receipt(&mut w, &wb, "rtdb.v1.Transact", item_transaction(7, "post-drain")).await
            {
                break (w, wb, receipt.basis.unwrap());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("post-drain write did not succeed");
    let b7_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&b7.value).unwrap().position();

    let route2 = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()).cloned()
                && pair.primary == promoted && pair.backup != route.primary && pair.backup != promoted
            {
                let backup_control = &control_for[&pair.backup];
                if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                    control::call(backup_control, &Request::WarmReplicaStatus { name: DB.into() }, Duration::from_secs(2), &control_key).await
                    && replica.through >= b7_pos && replica.flight_endpoint.is_some()
                {
                    break pair;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("replacement warm replica did not warm up");

    let rebalanced_back_to_replica = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (rows, _, source) = query_items(
                &mut s1, &s1_bearer, v1::at::Selection::AtLeast(b7.clone()), None, Duration::from_secs(10),
            ).await.unwrap();
            assert_eq!(rows.len(), 7);
            if source.as_deref() == Some("replica") {
                break true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.expect("failover session did not auto-rebalance back onto replacement warm replica");
    assert!(rebalanced_back_to_replica);

    let kill_stop = Arc::new(AtomicBool::new(false));
    let sigkill_reader_ok = Arc::new(AtomicU64::new(0));
    let sigkill_reader_err = Arc::new(AtomicU64::new(0));
    let kill_reader = {
        let kill_stop = kill_stop.clone();
        let ok_count = sigkill_reader_ok.clone();
        let err_count = sigkill_reader_err.clone();
        let b7 = b7.clone();
        tokio::spawn(async move {
            while !kill_stop.load(Ordering::Relaxed) {
                match query_items(&mut s2, &s2_bearer, v1::at::Selection::AtLeast(b7.clone()), None, Duration::from_secs(10)).await {
                    Ok((rows, _, _)) if rows.len() >= 7 => { ok_count.fetch_add(1, Ordering::Relaxed); }
                    _ => { err_count.fetch_add(1, Ordering::Relaxed); }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            (s2, s2_bearer)
        })
    };
    tokio::time::sleep(Duration::from_millis(150)).await;
    let backup_idx = (0..4).find(|i| members[&addresses[*i]] == route2.backup).unwrap();
    nodes[backup_idx].start_kill().unwrap();
    assert!(!nodes[backup_idx].wait().await.unwrap().success());
    let b8 = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(8, "post-sigkill")).await.unwrap().basis.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    kill_stop.store(true, Ordering::Relaxed);
    let (mut s2, s2_bearer) = kill_reader.await.unwrap();
    assert_eq!(sigkill_reader_err.load(Ordering::Relaxed), 0, "failover reader hit errors during warm replica SIGKILL");
    assert!(sigkill_reader_ok.load(Ordering::Relaxed) > 0);
    let (rows_after_kill, _, _) = query_items(&mut s2, &s2_bearer, v1::at::Selection::AtLeast(b8.clone()), None, Duration::from_secs(10)).await.unwrap();
    assert_eq!(rows_after_kill.len(), 8);

    let delete_tx = v1::TransactRequest {
        key: Uuid::new_v4().as_bytes().to_vec(),
        ops: vec![v1::Op {
            op: Some(v1::op::Op::Delete(v1::Delete {
                branch: "main".into(),
                table: "items".into(),
                ids: vec![scalar(Arc::new(Int64Array::from(vec![1])))],
                valid: None,
            })),
        }],
        ..Default::default()
    };
    let b_deleted = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", delete_tx).await.unwrap().basis.unwrap();
    let (historical_rows, _, _) = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::Exactly(b1.clone()), None, Duration::from_secs(10),
    ).await.unwrap();
    assert_eq!(historical_rows, vec![(1, "seed-1".into())]);
    let (post_delete_rows, _, _) = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::AtLeast(b_deleted.clone()), None, Duration::from_secs(10),
    ).await.unwrap();
    assert_eq!(post_delete_rows.len(), 7);
    assert!(!post_delete_rows.iter().any(|(id, _)| *id == 1));

    let latest_err = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::Latest(Default::default()), None, Duration::from_secs(10),
    ).await.unwrap_err();
    assert_ne!(latest_err.code(), tonic::Code::Unavailable, "Selection::Latest must fail closed: {latest_err}");
    let bogus_basis = v1::Basis { value: rtdb_types::rtdb_v1::Basis::new([99u8; 16], 1).to_bytes().to_vec() };
    let bogus_err = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::Exactly(bogus_basis), None, Duration::from_secs(10),
    ).await.unwrap_err();
    assert_ne!(bogus_err.code(), tonic::Code::Unavailable, "unknown basis must fail closed: {bogus_err}");
    let bad_cursor_err = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::AtLeast(b1.clone()),
        Some(v1::Page { limit: 2, after: b"not-a-valid-cursor".to_vec() }), Duration::from_secs(10),
    ).await.unwrap_err();
    assert_ne!(bad_cursor_err.code(), tonic::Code::Unavailable, "tampered cursor must fail closed: {bad_cursor_err}");
    let write_on_exact_err = request_receipt(&mut s1, &s1_bearer, "rtdb.v1.Transact", item_transaction(99, "forbidden"))
        .await.unwrap_err();
    assert_ne!(write_on_exact_err.code(), tonic::Code::Unavailable, "writes on exact-read session must fail closed: {write_on_exact_err}");

    application.stop(keepers[0]).await.unwrap();
    application.stop(keepers[1]).await.unwrap();
    let outage_err = query_items(
        &mut s1, &s1_bearer, v1::at::Selection::Exactly(b_deleted.clone()), None, Duration::from_secs(5),
    ).await.unwrap_err();
    assert!(
        matches!(outage_err.code(), tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::Cancelled),
        "quorum outage must fail closed with Unavailable/DeadlineExceeded/Cancelled: {outage_err}",
    );

    application.restart(keepers[0]).await.unwrap();
    application.restart(keepers[1]).await.unwrap();
    let recovered_rows = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            if let Ok((rows, _, _)) = query_items(
                &mut s1, &s1_bearer, v1::at::Selection::AtLeast(b_deleted.clone()), None, Duration::from_secs(8),
            ).await {
                break rows;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }).await.expect("failover exact session did not recover automatically after Logkeeper quorum returned");
    assert_eq!(recovered_rows.len(), 7);
    assert!(!recovered_rows.iter().any(|(id, _)| *id == 1));

    println!("PROOF7_CHAOS_SUMMARY: {}", json!({
        "drain_handoff_ms": (drain_handoff_ms * 100.0).round() / 100.0,
        "drain_reader_ok": drain_reader_ok.load(Ordering::Relaxed),
        "drain_reader_errors": drain_reader_err.load(Ordering::Relaxed),
        "rebalanced_back_to_replica": rebalanced_back_to_replica,
        "sigkill_reader_ok": sigkill_reader_ok.load(Ordering::Relaxed),
        "sigkill_reader_errors": sigkill_reader_err.load(Ordering::Relaxed),
        "latest_fail_closed_code": format!("{:?}", latest_err.code()),
        "bogus_basis_fail_closed_code": format!("{:?}", bogus_err.code()),
        "bad_cursor_fail_closed_code": format!("{:?}", bad_cursor_err.code()),
        "write_on_exact_fail_closed_code": format!("{:?}", write_on_exact_err.code()),
        "quorum_outage_failed_closed_code": format!("{:?}", outage_err.code()),
        "quorum_recovered_without_reconnect": true,
        "final_rows_verified": recovered_rows.len(),
    }));

    for mut node in nodes {
        let _ = node.kill().await;
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

async fn run_proof9_multi_replica_cell(
    directory: Arc<dyn Directory>,
    directory_arg: String,
    report_tag: &str,
    stop: CancellationToken,
) {
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;
    use std::collections::{BTreeMap, BTreeSet};
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
    use std::time::Instant;

    fn batch_item_transaction(ids: std::ops::Range<i64>, prefix: &str) -> v1::TransactRequest {
        let rows = ids.map(|id| v1::Row {
            cells: [
                ("_id".into(), scalar(Arc::new(Int64Array::from(vec![id])))),
                ("grp".into(), scalar(Arc::new(Int64Array::from(vec![id % 25])))),
                ("val".into(), scalar(Arc::new(Int64Array::from(vec![id * 7])))),
                ("label".into(), scalar(Arc::new(StringArray::from(vec![format!("{prefix}-{id}")])))),
            ].into(),
            ..Default::default()
        }).collect();
        v1::TransactRequest {
            key: Uuid::new_v4().as_bytes().to_vec(),
            ops: vec![v1::Op {
                op: Some(v1::op::Op::Put(v1::Put {
                    branch: "main".into(), table: "items".into(), rows, ..Default::default()
                })),
            }],
            ..Default::default()
        }
    }

    fn summarize(mut samples_us: Vec<u64>, elapsed: Duration) -> serde_json::Value {
        samples_us.sort_unstable();
        let n = samples_us.len();
        let pct = |p: f64| -> f64 {
            if n == 0 { return 0.0; }
            let idx = ((p / 100.0) * (n as f64)).ceil() as usize;
            samples_us[idx.saturating_sub(1).min(n - 1)] as f64 / 1000.0
        };
        let qps = if elapsed.as_secs_f64() > 0.0 { n as f64 / elapsed.as_secs_f64() } else { 0.0 };
        json!({
            "count": n,
            "elapsed_s": (elapsed.as_secs_f64() * 1000.0).round() / 1000.0,
            "ops_per_s": (qps * 100.0).round() / 100.0,
            "p50_ms": (pct(50.0) * 1000.0).round() / 1000.0,
            "p95_ms": (pct(95.0) * 1000.0).round() / 1000.0,
            "p99_ms": (pct(99.0) * 1000.0).round() / 1000.0,
            "max_ms": (pct(100.0) * 1000.0).round() / 1000.0,
        })
    }

    async fn open_session(
        address: SocketAddr, name: &str, installation: Uuid, exact_failover: bool,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, Option<String>), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        if exact_failover {
            handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
            handshake.metadata_mut().insert("x-rtdb-exact-read-failover", "1".parse().unwrap());
        }
        handshake.set_timeout(Duration::from_secs(10));
        let accepted = client.handshake(handshake).await?;
        let source = accepted.metadata().get("x-rtdb-exact-read-source").and_then(|v| v.to_str().ok()).map(str::to_owned);
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source))
    }

    async fn run_sql(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        selection: v1::at::Selection,
        sql: &str,
    ) -> Result<(Vec<arrow_array::RecordBatch>, u64, Option<String>), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(selection) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: sql.into(),
            ..Default::default()
        };
        let ticket = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut call = tonic::Request::new(Ticket { ticket: ticket.encode_to_vec().into() });
        call.metadata_mut().insert("authorization", bearer.clone());
        call.set_timeout(Duration::from_secs(10));
        let response = client.do_get(call).await?;
        let source = response.metadata().get("x-rtdb-exact-read-source").and_then(|v| v.to_str().ok()).map(str::to_owned);
        let mut stream = response.into_inner();
        let mut frames = Vec::new();
        let mut trailer = None;
        while let Some(frame) = stream.message().await? {
            if frame.data_header.is_empty() && frame.data_body.is_empty() && !frame.app_metadata.is_empty() {
                trailer = Some(v1::QueryTrailer::decode(frame.app_metadata.as_ref()).unwrap());
            } else {
                frames.push(Ok::<FlightData, arrow_flight::error::FlightError>(frame));
            }
        }
        let batches: Vec<_> = FlightRecordBatchStream::new_from_flight_data(futures::stream::iter(frames)).try_collect().await.unwrap();
        let pos = rtdb_types::rtdb_v1::Basis::from_bytes(&trailer.expect("trailer").basis.expect("basis").value).unwrap().position();
        Ok((batches, pos, source))
    }

    async fn run_agg(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        selection: v1::at::Selection,
    ) -> Result<(i64, u64, Option<String>), tonic::Status> {
        let (batches, pos, source) = run_sql(client, bearer, selection, "SELECT COUNT(*) AS c FROM items").await?;
        let count = batches[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        Ok((count, pos, source))
    }

    const GROUP_BY_SQL: &str = "SELECT grp, COUNT(*) AS cnt, SUM(val) AS total, MIN(val) AS lo, MAX(val) AS hi FROM items GROUP BY grp ORDER BY grp";

    async fn run_cpu_group_by_arm(
        sessions: Vec<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>)>,
        seed: v1::Basis,
        duration: Duration,
    ) -> (Vec<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>)>, serde_json::Value) {
        let done = Arc::new(AtomicBool::new(false));
        let started = Instant::now();
        let mut tasks = Vec::with_capacity(sessions.len());
        for (mut client, bearer) in sessions {
            let r_done = done.clone();
            let seed = seed.clone();
            tasks.push(tokio::spawn(async move {
                let mut lats = Vec::new();
                while !r_done.load(Ordering::Relaxed) {
                    let t0 = Instant::now();
                    let (batches, _, source) = run_sql(&mut client, &bearer, v1::at::Selection::Exactly(seed.clone()), GROUP_BY_SQL).await.unwrap();
                    lats.push(t0.elapsed().as_micros() as u64);
                    assert_eq!(source.as_deref(), Some("replica"));
                    let group_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                    assert_eq!(group_rows, 25);
                    let total_items: i64 = batches.iter()
                        .flat_map(|b| b.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied())
                        .sum();
                    assert_eq!(total_items, 2000);
                }
                (client, bearer, lats)
            }));
        }
        tokio::time::sleep(duration).await;
        done.store(true, Ordering::Relaxed);
        let mut lats = Vec::new();
        let mut returned = Vec::with_capacity(tasks.len());
        for task in tasks {
            let (c, b, l) = task.await.unwrap();
            lats.extend(l);
            returned.push((c, b));
        }
        (returned, summarize(lats, started.elapsed()))
    }

    const DB: &str = "proof9-scale";
    let root = tempfile::tempdir().unwrap();
    let _stop = stop.clone().drop_guard();

    let mut application = Cluster::start(Options::new([PRINCIPAL]).seed(99).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL]).seed(98)).await.unwrap();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 990)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("control-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [41u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_arg,
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let sockets: Vec<_> = (0..4).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let addresses: Vec<_> = sockets.iter().map(|socket| socket.local_addr().unwrap().to_string()).collect();
    let zones = ["p9-a", "p9-b", "p9-c", "p9-d"];
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 512 << 20, "cpu_millis_per_second": 16000, "replay_bytes": 64 << 20 })),
        (&demand, json!({ "memory_bytes": 128 << 20, "cpu_millis_per_second": 4000, "replay_bytes": 32 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand)
        .args(["--extra-warm-replicas", "1"]);
    let mut controller = controller.spawn().unwrap();
    drop(sockets);

    let spawn_worker = |index: usize| {
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{index}")))
            .args(["--control", &addresses[index], "--zone", zones[index]])
            .arg("--placement-capacity").arg(&budgets)
            .args(["--memory-limit", &(2u64 << 30).to_string(), "--warm-replica-bytes", &(256 << 20).to_string(), "--min-residency", "2"]);
        command.spawn().unwrap()
    };

    // Start 2 workers first (primary + 1 warm replica) to measure 1-replica CPU baseline.
    let mut nodes: Vec<_> = (0..2).map(&spawn_worker).collect();
    let initial_members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 2 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let initial_control: BTreeMap<_, _> = initial_members.iter().map(|(addr, id)| (id.clone(), addr.clone())).collect();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "99".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "8"])
        .spawn().unwrap();

    let installation = Uuid::new_v4();
    let admitted = installer_request(install_address, certificate, json!({
        "operation": "admit_install", "token": token, "name": DB, "authority": installation,
        "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
        "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": 1,
    })).await;
    assert_eq!(admitted["outcome"], "admitted", "{admitted}");

    let initial_route = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()).cloned() {
                break pair;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("controller did not assign initial primary + backup");
    assert!(initial_route.read_replicas.is_empty());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gateway::GatewayOptions::new(capabilities), stop.clone()));

    let (mut writer, writer_bearer, _) = open_session(flight_address, DB, installation, false).await.unwrap();
    let mut seed = None;
    for chunk in 0..10 {
        let start = chunk * 200 + 1;
        seed = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", batch_item_transaction(start..(start + 200), "seed"))
            .await.unwrap().basis;
    }
    let seed = seed.unwrap();
    let seed_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&seed.value).unwrap().position();

    tokio::time::timeout(Duration::from_secs(20), async {
        let ctrl = &initial_control[&initial_route.backup];
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(status) }) =
                control::call(ctrl, &Request::WarmReplicaStatus { name: DB.into() }, Duration::from_secs(2), &control_key).await
                && status.through >= seed_pos && status.flight_endpoint.is_some()
                && directory.deployment_by_name(DB).await.unwrap().and_then(|d| d.serving_residences).is_some_and(|r| r.len() >= 2)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("initial warm backup did not catch up");

    // Measure 1-replica CPU-bound GROUP BY throughput across 8 concurrent readers.
    let mut one_replica_sessions = Vec::with_capacity(8);
    for _ in 0..8 {
        let (client, bearer, source) = open_session(flight_address, DB, installation, true).await.unwrap();
        assert_eq!(source.as_deref(), Some("replica"));
        one_replica_sessions.push((client, bearer));
    }
    let (_dropped_one_replica, one_replica_cpu_group_by) = run_cpu_group_by_arm(
        one_replica_sessions, seed.clone(), Duration::from_secs(4),
    ).await;

    // Scale out dynamically: add workers 3 and 4 so controller promotes placement to 2 warm replicas across 3 zones.
    nodes.extend((2..4).map(&spawn_worker));
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.control_address.unwrap(), member.id)).collect();
            if members.len() == 4 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let control_for: BTreeMap<_, _> = members.iter().map(|(addr, id)| (id.clone(), addr.clone())).collect();

    let route = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()).cloned()
                && pair.read_replicas.len() == 1
            {
                break pair;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("controller did not scale out to backup + 1 extra warm replica");
    let extra_replica = route.read_replicas[0].clone();
    assert_ne!(route.primary, route.backup);
    assert_ne!(route.primary, extra_replica);
    assert_ne!(route.backup, extra_replica);

    let enrolled_replicas = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let mut ready = BTreeSet::new();
            for replica_id in [&route.backup, &extra_replica] {
                let ctrl = &control_for[replica_id];
                if let Ok(Response::WarmReplicaStatus { replica: Some(status) }) =
                    control::call(ctrl, &Request::WarmReplicaStatus { name: DB.into() }, Duration::from_secs(2), &control_key).await
                    && status.through >= seed_pos && status.flight_endpoint.is_some()
                {
                    ready.insert(replica_id.clone());
                }
            }
            if ready.len() == 2
                && directory.deployment_by_name(DB).await.unwrap().and_then(|d| d.serving_residences)
                    .is_some_and(|r| r.len() >= 3)
            {
                break ready.len();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("both warm replicas did not warm up and enroll");
    assert_eq!(enrolled_replicas, 2);

    // Open 8 failover exact-read sessions (round-robin fans them out 4+4 across both warm replicas).
    let mut sessions = Vec::with_capacity(8);
    for _ in 0..8 {
        let (client, bearer, source) = open_session(flight_address, DB, installation, true).await.unwrap();
        assert_eq!(source.as_deref(), Some("replica"));
        sessions.push((client, bearer));
    }

    // Measure 2-replica CPU-bound GROUP BY throughput on the exact same 2,000 rows & 8 readers.
    let (sessions, two_replica_cpu_group_by) = run_cpu_group_by_arm(
        sessions, seed.clone(), Duration::from_secs(4),
    ).await;
    let one_qps = one_replica_cpu_group_by["ops_per_s"].as_f64().unwrap();
    let two_qps = two_replica_cpu_group_by["ops_per_s"].as_f64().unwrap();
    let cpu_scaling_speedup = if one_qps > 0.0 { ((two_qps / one_qps) * 100.0).round() / 100.0 } else { 0.0 };

    let next_id = Arc::new(AtomicI64::new(2001));
    let run_8_reader_arm = |
        sessions: Vec<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>)>,
        writer: FlightServiceClient<tonic::transport::Channel>,
        writer_bearer: tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        pinned: Option<v1::Basis>,
        initial: v1::Basis,
        write_interval: Option<Duration>,
        next_id: Arc<AtomicI64>,
    | async move {
        let done = Arc::new(AtomicBool::new(false));
        let (basis_tx, basis_rx) = tokio::sync::watch::channel(initial);
        let started = Instant::now();
        let w_done = done.clone();
        let mut writer = writer;
        let writer_task = tokio::spawn(async move {
            let mut lats = Vec::new();
            while !w_done.load(Ordering::Relaxed) {
                let id = next_id.fetch_add(1, Ordering::Relaxed);
                let t0 = Instant::now();
                let r = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(id, "p9")).await.unwrap();
                let dt = t0.elapsed();
                lats.push(dt.as_micros() as u64);
                let _ = basis_tx.send(r.basis.unwrap());
                if let Some(iv) = write_interval && let Some(rem) = iv.checked_sub(dt) {
                    tokio::time::sleep(rem).await;
                }
            }
            (writer, writer_bearer, lats)
        });
        let mut r_tasks = Vec::with_capacity(sessions.len());
        for (mut client, bearer) in sessions {
            let r_done = done.clone();
            let r_rx = basis_rx.clone();
            let pinned = pinned.clone();
            r_tasks.push(tokio::spawn(async move {
                let mut lats = Vec::new();
                while !r_done.load(Ordering::Relaxed) {
                    let sel = match &pinned {
                        Some(b) => v1::at::Selection::Exactly(b.clone()),
                        None => v1::at::Selection::AtLeast(r_rx.borrow().clone()),
                    };
                    let t0 = Instant::now();
                    let (count, _, source) = run_agg(&mut client, &bearer, sel).await.unwrap();
                    lats.push(t0.elapsed().as_micros() as u64);
                    assert!(count >= 2000);
                    assert_eq!(source.as_deref(), Some("replica"));
                }
                (client, bearer, lats)
            }));
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        done.store(true, Ordering::Relaxed);
        let (writer, writer_bearer, w_lats) = writer_task.await.unwrap();
        let mut r_lats = Vec::new();
        let mut returned_sessions = Vec::with_capacity(r_tasks.len());
        for task in r_tasks {
            let (c, b, l) = task.await.unwrap();
            r_lats.extend(l);
            returned_sessions.push((c, b));
        }
        let elapsed = started.elapsed();
        let latest = basis_rx.borrow().clone();
        (returned_sessions, writer, writer_bearer, latest, json!({
            "writes": summarize(w_lats, elapsed),
            "reads": summarize(r_lats, elapsed),
        }))
    };

    let (sessions, writer, writer_bearer, after_at_least, two_replica_at_least) = run_8_reader_arm(
        sessions, writer, writer_bearer, None, seed.clone(), Some(Duration::from_millis(25)), next_id.clone(),
    ).await;
    let (mut sessions, mut writer, writer_bearer, after_exact, two_replica_exact) = run_8_reader_arm(
        sessions, writer, writer_bearer, Some(seed.clone()), after_at_least, None, next_id.clone(),
    ).await;

    // Phase 3: SIGKILL extra_replica while all 8 failover sessions keep reading -> must fail over to surviving backup replica with 0 errors and 0 holder fallback!
    let kill_stop = Arc::new(AtomicBool::new(false));
    let kill_ok = Arc::new(AtomicU64::new(0));
    let kill_err = Arc::new(AtomicU64::new(0));
    let mut kill_tasks = Vec::with_capacity(sessions.len());
    for (mut client, bearer) in sessions.drain(..) {
        let stop_flag = kill_stop.clone();
        let ok = kill_ok.clone();
        let err = kill_err.clone();
        let basis = after_exact.clone();
        kill_tasks.push(tokio::spawn(async move {
            let mut last_source = None;
            while !stop_flag.load(Ordering::Relaxed) {
                match run_agg(&mut client, &bearer, v1::at::Selection::AtLeast(basis.clone())).await {
                    Ok((count, _, source)) if count >= 2000 => {
                        ok.fetch_add(1, Ordering::Relaxed);
                        last_source = source;
                    }
                    _ => { err.fetch_add(1, Ordering::Relaxed); }
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            (client, bearer, last_source)
        }));
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    let extra_idx = (0..4).find(|i| members[&addresses[*i]] == extra_replica).unwrap();
    nodes[extra_idx].start_kill().unwrap();
    assert!(!nodes[extra_idx].wait().await.unwrap().success());
    let post_kill = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(next_id.fetch_add(1, Ordering::Relaxed), "post-kill"))
        .await.unwrap().basis.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    kill_stop.store(true, Ordering::Relaxed);
    let mut all_stayed_on_replica = true;
    for task in kill_tasks {
        let (mut client, bearer, _) = task.await.unwrap();
        let (_, _, source) = run_agg(&mut client, &bearer, v1::at::Selection::AtLeast(post_kill.clone())).await.unwrap();
        if source.as_deref() != Some("replica") {
            all_stayed_on_replica = false;
        }
    }
    assert_eq!(kill_err.load(Ordering::Relaxed), 0, "failover readers hit errors during 1-of-2 warm replica SIGKILL");
    assert!(kill_ok.load(Ordering::Relaxed) > 0);
    assert!(all_stayed_on_replica, "expected all 8 sessions to remain served by surviving warm replica without holder fallback");

    // Verify controller heals back to 2 live warm replicas using the 4th worker!
    let healed_extra = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()).cloned()
                && pair.read_replicas.len() == 1
                && pair.read_replicas[0] != extra_replica
            {
                break pair.read_replicas[0].clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("controller did not heal replacement extra warm replica onto 4th worker");
    assert_ne!(healed_extra, route.primary);
    assert_ne!(healed_extra, route.backup);

    println!("{report_tag}={}", serde_json::to_string_pretty(&json!({
        "config": { "workers": 4, "warm_replicas": 2, "readers": 8, "seed_rows": 2000 },
        "enrolled_warm_replicas": enrolled_replicas,
        "cpu_group_by_scaling": {
            "one_warm_replica": one_replica_cpu_group_by,
            "two_warm_replicas": two_replica_cpu_group_by,
            "speedup_2x_vs_1x": cpu_scaling_speedup,
        },
        "two_replica_at_least": two_replica_at_least,
        "two_replica_exact_pinned": two_replica_exact,
        "sigkill_one_of_two_replicas": {
            "reader_ok": kill_ok.load(Ordering::Relaxed),
            "reader_errors": kill_err.load(Ordering::Relaxed),
            "all_sessions_stayed_on_surviving_replica": all_stayed_on_replica,
            "healed_replacement_extra_replica": true,
        },
    })).unwrap());

    for mut node in nodes {
        let _ = node.kill().await;
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn proof9_multi_replica_horizontal_exact_read_scaling() {
    let stop = CancellationToken::new();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));
    run_proof9_multi_replica_cell(directory, directory_address.to_string(), "PROOF9_MULTI_REPLICA_JSON", stop).await;
    directory_task.await.unwrap().unwrap();
}

#[cfg(all(unix, feature = "dynamodb"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "local release-mode DynamoDB multi-replica scaling and failover proof"]
async fn proof9_dynamodb_multi_replica_warm_placement_and_failover() {
    let Ok(endpoint) = std::env::var("RTDB_DYNAMODB_ENDPOINT") else {
        panic!("RTDB_DYNAMODB_ENDPOINT must be set for proof9_dynamodb_multi_replica_warm_placement_and_failover");
    };
    let stop = CancellationToken::new();
    let prefix = format!("rtdb-p9-{}", Uuid::new_v4().simple());
    let directory = rtdb_directory::DynamoDirectory::local(&endpoint, rtdb_directory::DynamoTables::with_prefix(&prefix));
    directory.create_tables().await.unwrap();
    let directory = Arc::new(directory.follow_admission_slots().await.unwrap());
    run_proof9_multi_replica_cell(directory, format!("dynamodb:{prefix}"), "PROOF9_DYNAMODB_MULTI_REPLICA_JSON", stop).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn proof10_multi_tenant_rolling_drain_and_warm_memory_pressure() {
    use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
    use futures::TryStreamExt as _;
    use prost::Name as _;
    use std::collections::{BTreeMap, BTreeSet};
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::Instant;

    const TENANTS: usize = 4;
    const SEED_ROWS: i64 = 50;

    fn tenant_batch(ids: std::ops::RangeInclusive<i64>, prefix: &str) -> v1::TransactRequest {
        let rows = ids.map(|id| v1::Row {
            cells: [
                ("_id".into(), scalar(Arc::new(Int64Array::from(vec![id])))),
                ("label".into(), scalar(Arc::new(StringArray::from(vec![format!("{prefix}-{id}")])))),
            ].into(),
            ..Default::default()
        }).collect();
        v1::TransactRequest {
            key: Uuid::new_v4().as_bytes().to_vec(),
            ops: vec![v1::Op {
                op: Some(v1::op::Op::Put(v1::Put {
                    branch: "main".into(), table: "items".into(), rows, ..Default::default()
                })),
            }],
            ..Default::default()
        }
    }

    async fn open_session(
        address: SocketAddr, name: &str, installation: Uuid, exact_failover: bool,
    ) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, Option<String>), tonic::Status> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
        handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
        if exact_failover {
            handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
            handshake.metadata_mut().insert("x-rtdb-exact-read-failover", "1".parse().unwrap());
        }
        handshake.set_timeout(Duration::from_secs(10));
        let accepted = client.handshake(handshake).await?;
        let source = accepted.metadata().get("x-rtdb-exact-read-source").and_then(|v| v.to_str().ok()).map(str::to_owned);
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer, source))
    }

    async fn check_tenant_items(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        selection: v1::at::Selection,
        expected_prefix: &str,
    ) -> Result<(i64, i64, Option<String>), tonic::Status> {
        let request = v1::QueryRequest {
            source: Some(v1::Source {
                branch: "main".into(),
                at: Some(v1::At { selection: Some(selection) }),
                layer: v1::Layer::Merged as i32,
            }),
            sql: format!("SELECT COUNT(*) AS total, COUNT(CASE WHEN label LIKE '{expected_prefix}%' THEN 1 END) AS matching FROM items"),
            ..Default::default()
        };
        let ticket = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
        let mut call = tonic::Request::new(Ticket { ticket: ticket.encode_to_vec().into() });
        call.metadata_mut().insert("authorization", bearer.clone());
        call.set_timeout(Duration::from_secs(10));
        let response = client.do_get(call).await?;
        let source = response.metadata().get("x-rtdb-exact-read-source").and_then(|v| v.to_str().ok()).map(str::to_owned);
        let mut stream = response.into_inner();
        let mut frames = Vec::new();
        while let Some(frame) = stream.message().await? {
            if !(frame.data_header.is_empty() && frame.data_body.is_empty() && !frame.app_metadata.is_empty()) {
                frames.push(Ok::<FlightData, arrow_flight::error::FlightError>(frame));
            }
        }
        let batches: Vec<_> = FlightRecordBatchStream::new_from_flight_data(futures::stream::iter(frames)).try_collect().await.unwrap();
        let total = batches[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        let matching = batches[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        Ok((total, matching, source))
    }

    let root = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));

    let mut application = Cluster::start(Options::new([PRINCIPAL]).seed(101).timed()).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL]).seed(102)).await.unwrap();
    let application_binding = root.path().join("application.json");
    binding(&application, &application_binding, genesis(&application, 1010)).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("control-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [51u8; 32]).unwrap();
    let capabilities = Arc::new(CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let zones = ["p10-a", "p10-b", "p10-c", "p10-d"];
    let budgets = root.path().join("worker-budget.json");
    let demand = root.path().join("default-demand.json");
    for (path, data) in [
        (&budgets, json!({ "memory_bytes": 512 << 20, "cpu_millis_per_second": 4000, "replay_bytes": 128 << 20 })),
        (&demand, json!({ "memory_bytes": 128 << 20, "cpu_millis_per_second": 1000, "replay_bytes": 32 << 20 })),
    ] {
        std::fs::write(path, data.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();

    let spawn_worker = |tag: &str, zone: &str| {
        let sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = sock.local_addr().unwrap().to_string();
        drop(sock);
        let mut command = environment.process("node", &node_config);
        command.arg("--cache").arg(root.path().join(format!("cache-{tag}")))
            .args(["--control", &addr, "--zone", zone])
            .arg("--placement-capacity").arg(&budgets)
            // Tight warm-replica budget (256 MiB = at most 2 warm replicas per worker at 128 MiB demand).
            .args(["--memory-limit", &(2u64 << 30).to_string(), "--warm-replica-bytes", &(256 << 20).to_string(), "--min-residency", "2"]);
        (addr, command.spawn().unwrap())
    };

    let mut worker_slots: Vec<(String, tokio::process::Child)> = zones.iter().enumerate()
        .map(|(i, zone)| spawn_worker(&format!("init-{i}"), zone))
        .collect();

    let wait_eligible_members = |expected: usize| {
        let directory = directory.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                        .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                        .map(|member| (member.control_address.unwrap(), member.id)).collect();
                    if members.len() == expected { break members; }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }).await.unwrap()
        }
    };
    let members = wait_eligible_members(4).await;
    let mut control_for: BTreeMap<_, _> = members.iter().map(|(addr, id)| (id.clone(), addr.clone())).collect();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "aa".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "16"])
        .spawn().unwrap();

    let metrics = Arc::new(flight_gateway::FlightGatewayMetrics::default());
    let mut gw_options = gateway::GatewayOptions::new(capabilities);
    gw_options.flight_metrics = Some(Arc::clone(&metrics));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = listener.local_addr().unwrap();
    let flight_task = tokio::spawn(flight_gateway::serve(listener, directory.clone(), gw_options, stop.clone()));

    let mut tenants = Vec::with_capacity(TENANTS);
    for idx in 0..TENANTS {
        let name = format!("tenant-{idx}");
        let installation = Uuid::new_v4();
        let admitted = installer_request(install_address, certificate.clone(), json!({
            "operation": "admit_install", "token": token, "name": name, "authority": installation,
            "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
            "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": 1,
        })).await;
        assert_eq!(admitted["outcome"], "admitted", "{admitted}");
        let route = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(pair) = directory.capacity_state().await.unwrap().routes.get(&installation.to_string()).cloned() {
                    break pair;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("controller did not assign tenant placement");
        assert_ne!(route.primary, route.backup);

        let (mut writer, writer_bearer, _) = open_session(flight_address, &name, installation, false).await.unwrap();
        let prefix = format!("t{idx}-");
        let seed = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", tenant_batch(1..=SEED_ROWS, &format!("t{idx}-seed")))
            .await.unwrap().basis.unwrap();
        let seed_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&seed.value).unwrap().position();
        tokio::time::timeout(Duration::from_secs(20), async {
            let ctrl = &control_for[&route.backup];
            loop {
                if let Ok(Response::WarmReplicaStatus { replica: Some(status) }) =
                    control::call(ctrl, &Request::WarmReplicaStatus { name: name.clone() }, Duration::from_secs(2), &control_key).await
                    && status.through >= seed_pos && status.flight_endpoint.is_some()
                    && directory.deployment_by_name(&name).await.unwrap().and_then(|d| d.serving_residences).is_some_and(|r| r.len() >= 2)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("tenant warm backup did not enroll");
        tenants.push((name, installation, prefix, seed, writer, writer_bearer));
    }

    // Open 2 failover exact-read sessions per tenant (8 total across 4 tenants) + continuous writer per tenant.
    let done = Arc::new(AtomicBool::new(false));
    let reader_ok = Arc::new(AtomicU64::new(0));
    let reader_err = Arc::new(AtomicU64::new(0));
    let cross_tenant_leaks = Arc::new(AtomicU64::new(0));
    let mut writer_tasks = Vec::with_capacity(TENANTS);
    let mut reader_tasks = Vec::with_capacity(TENANTS * 2);
    let mut tenant_meta = Vec::with_capacity(TENANTS);

    for (idx, (name, installation, prefix, seed, mut writer, mut writer_bearer)) in tenants.into_iter().enumerate() {
        tenant_meta.push((name.clone(), installation, prefix.clone()));
        let (basis_tx, basis_rx) = tokio::sync::watch::channel(seed);
        let w_rx = basis_rx.clone();
        let w_done = done.clone();
        let w_name = name.clone();
        let w_prefix = format!("t{idx}-live");
        writer_tasks.push(tokio::spawn(async move {
            let mut committed: i64 = 0;
            let mut next_id: i64 = SEED_ROWS + 1;
            let mut reconnects: u64 = 0;
            while !w_done.load(Ordering::Relaxed) {
                let req = tenant_batch(next_id..=next_id, &w_prefix);
                let mut sent = false;
                while !sent && !w_done.load(Ordering::Relaxed) {
                    match request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", req.clone()).await {
                        Ok(receipt) => {
                            committed += 1;
                            next_id += 1;
                            let _ = basis_tx.send(receipt.basis.unwrap());
                            sent = true;
                        }
                        Err(_) => {
                            reconnects += 1;
                            tokio::time::sleep(Duration::from_millis(40)).await;
                            if let Ok((w, wb, _)) = open_session(flight_address, &w_name, installation, false).await {
                                writer = w;
                                writer_bearer = wb;
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(35)).await;
            }
            (committed, reconnects, w_rx.borrow().clone())
        }));

        for _ in 0..2 {
            let (mut client, bearer, source) = open_session(flight_address, &name, installation, true).await.unwrap();
            assert_eq!(source.as_deref(), Some("replica"));
            let r_done = done.clone();
            let r_rx = basis_rx.clone();
            let ok = reader_ok.clone();
            let err = reader_err.clone();
            let leaks = cross_tenant_leaks.clone();
            let r_prefix = prefix.clone();
            reader_tasks.push(tokio::spawn(async move {
                while !r_done.load(Ordering::Relaxed) {
                    let basis = r_rx.borrow().clone();
                    match check_tenant_items(&mut client, &bearer, v1::at::Selection::AtLeast(basis), &r_prefix).await {
                        Ok((total, matching, _)) if total >= SEED_ROWS => {
                            if total != matching {
                                leaks.fetch_add(1, Ordering::Relaxed);
                            }
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(other) => {
                            eprintln!("PROOF10_READER_UNEXPECTED_OK: {other:?}");
                            err.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(status) => {
                            eprintln!("PROOF10_READER_ERR: {status:?}");
                            err.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
                (client, bearer)
            }));
        }
    }

    // Rolling upgrade across 2 sequential worker drains + fresh zone replacements while all 4 tenants write & read.
    let mut drained_zones = Vec::new();
    let mut wave_ms = Vec::new();
    let mut drained_slots = BTreeSet::new();
    for wave in 0..2 {
        let wave_started = Instant::now();
        let state = directory.capacity_state().await.unwrap();
        let mut primary_counts: BTreeMap<rtdb_directory::MemberId, usize> = BTreeMap::new();
        for (_, id, _) in &tenant_meta {
            if let Some(pair) = state.routes.get(&id.to_string()) {
                *primary_counts.entry(pair.primary.clone()).or_default() += 1;
            }
        }
        let current_members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
            .filter(|m| m.may_receive_placements(rtdb_directory::now_ms()))
            .map(|m| (m.control_address.unwrap(), m.id)).collect();
        let target_slot = (0..4)
            .filter(|slot| !drained_slots.contains(slot))
            .max_by_key(|slot| {
                current_members.get(&worker_slots[*slot].0)
                    .and_then(|id| primary_counts.get(id)).copied().unwrap_or(0)
            }).unwrap();
        drained_slots.insert(target_slot);
        let target_member = current_members[&worker_slots[target_slot].0].clone();
        drained_zones.push(zones[target_slot]);

        let status = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
            .args(["drain", "--directory", &environment.directory, "--member", target_member.as_str()])
            .status().await.unwrap();
        assert!(status.success(), "wave {wave} drain command failed");

        tokio::time::timeout(Duration::from_secs(25), async {
            loop {
                let cap = directory.capacity_state().await.unwrap();
                let mut evacuated = true;
                for (name, id, _) in &tenant_meta {
                    let holder_still_on = directory.deployment_by_name(name).await.unwrap()
                        .and_then(|d| d.holder).is_some_and(|h| h == target_member);
                    let route_still_on = cap.routes.get(&id.to_string())
                        .is_some_and(|p| p.primary == target_member || p.backup == target_member);
                    if holder_still_on || route_still_on {
                        evacuated = false;
                        break;
                    }
                }
                if evacuated { break; }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.expect("drained worker did not evacuate all 4 tenants");

        let _ = worker_slots[target_slot].1.kill().await;
        worker_slots[target_slot] = spawn_worker(&format!("wave{wave}-{target_slot}"), zones[target_slot]);
        let refreshed = wait_eligible_members(4).await;
        control_for = refreshed.iter().map(|(addr, id)| (id.clone(), addr.clone())).collect();
        wave_ms.push((wave_started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0);
        // Let warm backups catch up and allow failover sessions to rebalance onto replicas before next wave.
        tokio::time::sleep(Duration::from_millis(900)).await;
    }

    // Wait for all 4 tenants to converge to enrolled warm backups, then let rebalance probe fire.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let cap = directory.capacity_state().await.unwrap();
            let mut ready = 0usize;
            for (name, id, _) in &tenant_meta {
                if let Some(pair) = cap.routes.get(&id.to_string())
                    && let Some(ctrl) = control_for.get(&pair.backup)
                    && let Ok(Response::WarmReplicaStatus { replica: Some(status) }) =
                        control::call(ctrl, &Request::WarmReplicaStatus { name: name.clone() }, Duration::from_secs(2), &control_key).await
                    && status.flight_endpoint.is_some()
                    && directory.deployment_by_name(name).await.unwrap().and_then(|d| d.serving_residences).is_some_and(|r| r.len() >= 2)
                {
                    ready += 1;
                }
            }
            if ready == TENANTS { break; }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("all 4 tenants did not converge to enrolled warm backups");
    tokio::time::sleep(Duration::from_millis(700)).await;

    done.store(true, Ordering::Relaxed);
    let mut tenant_results = Vec::with_capacity(TENANTS);
    for (idx, task) in writer_tasks.into_iter().enumerate() {
        let (committed, reconnects, latest_basis) = task.await.unwrap();
        assert!(committed > 0, "tenant {idx} committed no writes during rolling drain");
        let (name, installation, prefix) = &tenant_meta[idx];
        let (mut verifier, bearer, _) = open_session(flight_address, name, *installation, true).await.unwrap();
        let (total, matching, source) = check_tenant_items(
            &mut verifier, &bearer, v1::at::Selection::AtLeast(latest_basis), prefix,
        ).await.unwrap();
        assert_eq!(total, SEED_ROWS + committed, "tenant {name} lost or duplicated rows");
        assert_eq!(matching, total, "tenant {name} observed cross-tenant row contamination");
        assert_eq!(source.as_deref(), Some("replica"));
        tenant_results.push(json!({
            "tenant": name,
            "verified_rows": total,
            "live_writes": committed,
            "writer_reconnects": reconnects,
        }));
    }
    for task in reader_tasks {
        let _ = task.await.unwrap();
    }

    assert_eq!(reader_err.load(Ordering::Relaxed), 0, "multi-tenant failover readers hit errors during rolling drain");
    assert_eq!(cross_tenant_leaks.load(Ordering::Relaxed), 0, "cross-tenant data leak detected");
    assert!(reader_ok.load(Ordering::Relaxed) > 0);

    let stats = metrics.snapshot();
    assert!(stats.validation_cache_hits > 0, "expected FlightGatewayMetrics validation_cache_hits > 0, got {stats:?}");
    assert!(stats.exact_replica_routes >= (TENANTS * 2) as u64, "expected exact_replica_routes >= 8, got {stats:?}");
    assert!(stats.exact_failovers > 0, "expected exact_failovers > 0 across 2 rolling drains, got {stats:?}");

    println!("PROOF10_MULTI_TENANT_JSON={}", serde_json::to_string_pretty(&json!({
        "config": { "workers": 4, "tenants": TENANTS, "warm_replica_mib_per_worker": 256, "demand_mib": 128, "failover_readers": TENANTS * 2 },
        "rolling_drain_waves": {
            "drained_zones": drained_zones,
            "wave_durations_ms": wave_ms,
        },
        "failover_readers": {
            "ok": reader_ok.load(Ordering::Relaxed),
            "errors": reader_err.load(Ordering::Relaxed),
            "cross_tenant_leaks": cross_tenant_leaks.load(Ordering::Relaxed),
        },
        "flight_gateway_metrics": {
            "validation_cache_hits": stats.validation_cache_hits,
            "validation_cache_misses": stats.validation_cache_misses,
            "validation_cache_invalidations": stats.validation_cache_invalidations,
            "exact_replica_routes": stats.exact_replica_routes,
            "exact_holder_routes": stats.exact_holder_routes,
            "exact_failovers": stats.exact_failovers,
            "exact_replica_rebalances": stats.exact_replica_rebalances,
        },
        "tenants": tenant_results,
    })).unwrap());

    for (_, mut node) in worker_slots {
        let _ = node.kill().await;
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}
