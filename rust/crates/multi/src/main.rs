#![recursion_limit = "256"]

//! The RTDB cell processes (SPEC §6.1, SPEC r4 §3.3): `node`, `worker`, `ingress` (the edge) and `control`, plus the operator's
//! requests: `admin` to the control process, and `move` and `drain` to one node, each sent over the peer protocol
//! under a certificate of the cell's control pool (task role `rtdb.<cell>.control`).
//!
//! Every process but the edge holds one key for its life and presents its node certificate on every channel (P6); the
//! edge splices bytes and holds no key. No process keeps durable state (R2).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use rtdb_directory::{ConditionalStore, Registers};
use rtdb_identity::{Certificate, Clock, NodeIdentity, NodeKey, Standing, SystemClock, Trust};
use rtdb_log::{LogId, LogLimits};
use rtdb_multi::agent::{AgentOptions, admission::AdmissionOptions};
use rtdb_cell::{KEEPER_HINTS_EVERY, LogkeeperLogs, Scale, Zones};
use rtdb_edge::ingress::IngressOptions;
use rtdb_cell::peer::{Answer, Dialer, Request, parse_db_id};
use rtdb_multi::process::{self, IngressSettings, NodeSettings};
use rtdb_multi::worker::{WorkerSettings, run_worker};
use rtdb_cell::zone_peers;
use rtdb_server::config::{DiskCacheSettings, NodeConfiguration};
use rtdb_storage::disk_cache::DiskCache;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::sync::watch;
use tokio_rustls::rustls;
use tokio_util::sync::CancellationToken;

const HELP: &str = "RTDB cell processes\n\n\
Usage: rtdb-multi --build-info\n\
       rtdb-multi node IDENTITY --registers REGISTERS --config FILE --cache PATH --peer ADDR [--advertise-host HOST]\n\
                  --tls-certificate FILE --tls-private-key FILE [--client-port PORT]\n\
                  --q-cell-ms MS --quota-bytes N --max-record-bytes N --log HEX --zones ZONE,ZONE,...\n\
                  [--zone ZONE] [--park-after SECONDS] [--member-ttl SECONDS] [--witness-beacon-ms MS]\n\
                  [--node-buckets N] [--witness-reuse-ms MS]\n\
                  [--max-holdings N] [--activations N] [--drain-per-second N] [--no-local-compaction] [--memory-limit BYTES]\n\
                  [--peer-cache-port PORT] [--control ADDR] [--local [--ready-file FILE] [--parent-stdin]]\n\
       rtdb-multi worker IDENTITY --registers REGISTERS --config FILE --listen ADDR [--advertise-host HOST] [--zone ZONE]\n\
                  [--cache PATH] [--peer-cache-port PORT] [--local]\n\
       rtdb-multi ingress --cell CELL --registers REGISTERS --listen ADDR [--flight-listen ADDR] [--node-client-port PORT]\n\
                  [--k N] [--max-connections N] [--max-connections-per-database N] [--shutdown-grace SECONDS]\n\
       rtdb-multi control IDENTITY --registers REGISTERS --listen ADDR [--lifecycle-pool POOL] [--lifecycle-tier TIER] [--local [--ready-file FILE] [--parent-stdin]]\n\
       rtdb-multi admin IDENTITY --control ADDR --request JSON\n\
       rtdb-multi move IDENTITY --node ADDR --db-id UUID [--to NODE-ID]\n\
       rtdb-multi drain IDENTITY --node ADDR\n\
       rtdb-multi source-credential --config FILE --name NAME --credential-file FILE [--local]\n\n\
IDENTITY is --trust FILE and either --identity-url URL (the issuance function; needs the `aws` feature) or\n\
--certificate FILE --private-key FILE (a PKCS#8 DER key; the certificate is not renewed).\n\
REGISTERS is file:PATH (a directory, for development) or s3://BUCKET/PREFIX (needs the `s3` feature).\n\
A node places segments on the keepers that advertise themselves under hint/<cell>/ in REGISTERS; --q-cell-ms is the\n\
keepers' writer silence q. --zones names the cell's keeper zones, where the node reads their hints (nothing lists them);\n\
--node-buckets is how many hint leaves a node reads per zone (default 3); --witness-reuse-ms is how long a bound on now\n\
reuses keeper-witnessed time (default 1000).\n\
--witness-beacon-ms is β (default 1000): an idle writer appends a beacon once its keeper witness waited that long.\n\
--quota-bytes, --max-record-bytes and --log (the application log, in hex) bound funded and timed Store writes.\n\
An admin JSON request is one of {\"operation\":\"create\",\"name\":N,\"pool\":P} (tier, window_secs), drop, fork\n\
(tier, window_secs), restore (keep_undone), move (to_pool), declare_loss (keepers, terminated, statement, confirmed),\n\
route, set_history_window (window_secs, at most 1 day free or 35 days standard), set_tier (tier: free or standard)\n\
resolve or restore_points; see `admin::Request`.\n\
source-credential stores the file's credential in the key home of the configuration's storage domain as NAME, the name a\n\
source binding's credential reference gives; it replaces what NAME held. It runs where the operator holds the key home's\n\
write role, never over the wire: a source's credential never travels in a lifecycle request.\n\
The control process also serves the adapter's lifecycle actions for nodes, each only for its own pool: a node's\n\
create places its database in that pool, and an operator's in --lifecycle-pool (without one, refused), at\n\
--lifecycle-tier (free or standard, default standard).\n\
A node terminates client TLS on --client-port (default 6432, on the IP of --peer) with the cell's client certificate\n\
(--tls-certificate, --tls-private-key: a SAN per database name or a wildcard for the cell). The edge (`ingress`) holds\n\
no certificate: it reads the SNI of each client's ClientHello and splices the TCP stream to a node's --client-port\n\
(--node-client-port). pgwire clients use direct TLS (sslnegotiation=direct); Flight SQL clients use ALPN h2.\n\
A node or worker with a disk cache serves it to its zone's nodes and workers on --peer-cache-port (default 3003, on\n\
the IP of --peer or --listen; 0 picks a free port) unless the configuration sets peerCache.enabled: false.\n";

const LOCAL_PROCESS_PROTOCOL: u32 = 1;

const IDENTITY_FLAGS: &[&str] = &["trust", "identity-url", "certificate", "private-key"];

fn main() -> std::process::ExitCode {
    use std::process::ExitCode;
    let runtime = match tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_node::WORKER_STACK_BYTES).enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => { eprintln!("{error}"); return ExitCode::FAILURE; }
    };
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let result = runtime.block_on(run(arguments));
    runtime.shutdown_timeout(Duration::ZERO);
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}: {}", error.code, error.message.as_deref().unwrap_or(""));
            ExitCode::FAILURE
        }
    }
}

async fn run(arguments: Vec<String>) -> Result<()> {
    let Some(command) = arguments.first().cloned() else { return Err(usage("A command is required".into())) };
    if command == "--build-info" {
        #[derive(serde::Serialize)]
        struct BuildInfo {
            #[serde(flatten)]
            provenance: rtdb_types::BuildInfo,
            local_process_protocol: u32,
        }
        return print(&BuildInfo {
            provenance: rtdb_types::compiled_build_info(),
            local_process_protocol: LOCAL_PROCESS_PROTOCOL,
        });
    }
    let arguments = Arguments::parse(&command, &arguments[1..])?;
    if arguments.present("local") && matches!(command.as_str(), "node" | "control") {
        use rtdb_server::logging::{LogConfig, LogOutput, install, process_environment};
        install(LogConfig::from_environment(process_environment())?, LogOutput::Stderr)?;
    }
    match command.as_str() {
        "help" | "--help" | "-h" => { print!("{HELP}"); Ok(()) }
        "node" => node(&arguments).await,
        "worker" => worker(&arguments).await,
        "ingress" => ingress(&arguments).await,
        "control" => {
            let ready = local_ready_file(&arguments)?;
            if arguments.present("local") { local_process_arguments(&arguments, "listen")?; }
            let (identity, _standing, _renewal) = identity(&arguments).await?;
            let registers = registers(arguments.required("registers")?).await?;
            let tier = match arguments.optional("lifecycle-tier") {
                None | Some("standard") => rtdb_directory::registers::route::Tier::Standard,
                Some("free") => rtdb_directory::registers::route::Tier::Free,
                Some(other) => return Err(usage(format!("--lifecycle-tier {other} is not free or standard"))),
            };
            let lifecycle = rtdb_multi::lifecycle_api::LifecycleOptions {
                pool: arguments.optional("lifecycle-pool").map(rtdb_directory::Pool::new),
                tier,
                ..Default::default()
            };
            let cancellation = process_cancellation(&arguments)?;
            let listener = tokio::net::TcpListener::bind(arguments.address("listen")?).await.map_err(io)?;
            if let Some(path) = ready {
                publish_ready(path, &serde_json::json!({
                    "format": LOCAL_PROCESS_PROTOCOL,
                    "control": listener.local_addr().map_err(io)?,
                }))?;
            }
            rtdb_multi::control::run_control(identity, registers, listener, lifecycle, cancellation).await
        }
        "admin" => {
            let request = serde_json::from_str(arguments.required("request")?)
                .map_err(|error| usage(format!("--request is not an admin request: {error}")))?;
            operator(&arguments, "control", Request::Admin(request)).await
        }
        "move" => {
            let to = arguments.optional("to").map(str::to_owned);
            let db_id = parse_db_id(arguments.required("db-id")?)?;
            operator(&arguments, "node", Request::Move { db_id, to }).await
        }
        "drain" => operator(&arguments, "node", Request::Drain).await,
        "source-credential" => source_credential(&arguments).await,
        _ => Err(usage(format!("Unknown command {command}"))),
    }
}

/// `node`: the agent, the relay and the serving engine. `SIGTERM` drains (OD-SP12); the agent's exit stops the process.
async fn node(arguments: &Arguments) -> Result<()> {
    let ready = local_ready_file(arguments)?;
    let configuration = configuration(arguments, "peer")?;
    let cancellation = process_cancellation(arguments)?;
    let (identity, standing, renewal) = identity(arguments).await?;
    let store = register_store(arguments.required("registers")?).await?;
    let registers = Registers::new(Arc::clone(&store));
    let limits = LogLimits {
        quiet_ms: arguments.required_number("q-cell-ms")?,
        quota_bytes: arguments.required_number("quota-bytes")?,
        max_record_bytes: arguments.required_number("max-record-bytes")?,
        db_log: db_log(arguments.required("log")?)?,
    };
    let settings = configuration.domain_storage.as_ref()
        .ok_or_else(|| usage("A node needs its pool's domain storage, whose key home keeps its log's segment keys".into()))?;
    let credentials: Arc<dyn rtdb_db::SourceCredentials> = Arc::new(rtdb_server::domain_source_credentials(settings).await?);
    let logs = LogkeeperLogs::connect(&identity, store, limits, scale(arguments)?, keeper_zones(arguments)?, rtdb_server::domain_segment_keys(settings).await?).await?;
    tokio::spawn(Arc::clone(&logs).run_keepers(KEEPER_HINTS_EVERY, CancellationToken::new()));
    // SPEC P6: a renewal installs the new chain into the keepers' transport in place, so a writer keeps its segments
    // across it.
    if let Some(renewal) = &renewal {
        let logs = Arc::clone(&logs);
        renewal.on_renew(Arc::new(move |renewed: &NodeIdentity| logs.renew(renewed)));
    }
    // The adapter's lifecycle verbs on the node's Flight listener, relayed to the control process under the caller.
    let configuration = match arguments.optional("control") {
        Some(control) => {
            let dialer = Dialer::new(identity.clone(), rtdb_multi::control::ACT_TIMEOUT)?;
            configuration.with_adapter_lifecycle(Arc::new(rtdb_multi::lifecycle_api::LifecycleRelay::new(dialer, control)))
        }
        None => configuration,
    };
    // An adapter handoff on this node asks the database's rank successor to seal over it.
    let configuration = configuration.with_adapter_handoff(Arc::new(rtdb_multi::handoff::HandToSuccessor::new(&identity, registers.clone())?));
    // The adapter's heads read reads every pool's head registers through this node's log tier, and asks the writers this
    // node holds once its agent runs.
    let heads = rtdb_multi::heads::NodeHeads::new(
        registers.clone(), Arc::clone(&logs) as Arc<dyn rtdb_cell::Logs>, rtdb_directory::Cell::new(identity.scope().cell.to_string()),
    );
    let configuration = configuration.with_adapter_heads(Arc::new(rtdb_multi::heads::HeadsRoute(Arc::clone(&heads))));
    let allocation_limit_bytes = arguments.number("memory-limit", usize::MAX)?;
    let memory = execution_memory(&configuration, allocation_limit_bytes)?;
    let defaults = AgentOptions::default();
    let node_admission = AdmissionOptions::for_memory(memory.limit_bytes() as u64);
    let agent = AgentOptions {
        zone: arguments.optional("zone").unwrap_or(&defaults.zone).to_owned(),
        admission: AdmissionOptions {
            max_activations: arguments.number("activations", defaults.admission.max_activations)?,
            max_open: arguments.number("max-holdings", node_admission.max_open)?,
            ..node_admission
        },
        park_after: match arguments.optional("park-after") {
            Some(_) => Some(Duration::from_secs(arguments.required_number("park-after")?)).filter(|after| !after.is_zero()),
            None if arguments.present("local") => None,
            None => defaults.park_after,
        },
        member_ttl: seconds(arguments, "member-ttl", defaults.member_ttl)?,
        drain_per_second: arguments.number("drain-per-second", defaults.drain_per_second)?,
        witness_beacon_every: match arguments.optional("witness-beacon-ms") {
            Some(_) => Duration::from_millis(arguments.required_number("witness-beacon-ms")?),
            None => defaults.witness_beacon_every,
        },
        collection_every: configuration.domain_storage.as_ref().map_or(defaults.collection_every, |settings| settings.collection_interval),
        job_every: configuration.domain_storage.as_ref().map_or(defaults.job_every, |settings| settings.job_interval),
        ..defaults
    };
    let peer = arguments.address("peer")?;
    let client_tls = client_tls(arguments.required("tls-certificate")?, arguments.required("tls-private-key")?)?;
    let client = SocketAddr::new(peer.ip(), arguments.number("client-port", rtdb_edge::ingress::NODE_CLIENT_PORT)?);
    let local_registers = ready.map(|_| registers.clone());
    let sources = rtdb_server::source_factories(&credentials, &memory);
    let running = process::start_node(NodeSettings {
        identity, registers, logs, standing, configuration,
        allocation_limit_bytes, memory,
        peer, client, client_tls,
        advertise_host: arguments.optional("advertise-host").map(str::to_owned),
        peer_cache: Some(SocketAddr::new(peer.ip(), peer_cache_port(arguments)?)),
        cache_dir: arguments.required("cache")?.into(),
        local_compaction: !arguments.present("no-local-compaction"),
        sources,
        agent,
    }).await?;
    heads.attach(Arc::downgrade(&(Arc::clone(&running.agent) as Arc<dyn rtdb_multi::heads::LocalTips>)));
    if let (Some(path), Some(registers)) = (ready, local_registers) {
        let ready = publish_local_node(path, &running, &registers, &cancellation).await;
        if let Err(error) = ready {
            let _ = running.kill().await;
            return Err(error);
        }
    }
    let exit = running.exit();
    tokio::select! {
        _ = cancellation.cancelled() => running.shutdown().await,
        _ = exit.cancelled() => running.kill().await,
    }
}

async fn publish_local_node(
    path: &Path,
    running: &process::RunningNode,
    registers: &rtdb_directory::Registers,
    cancellation: &CancellationToken,
) -> Result<()> {
    let node = rtdb_directory::NodeId::new(running.agent.node_id());
    let peer = running.peer_address.to_string();
    let joined = async {
        loop {
            let member = registers.members().member_by_node(running.agent.pool(), &node).await?;
            if member.is_some_and(|(_, record)| record.addr == peer && !record.draining) {
                return Ok::<(), Anomaly>(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let stopped = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/local-membership",
        "The local node did not publish its current peer address");
    let exit = running.exit();
    tokio::select! {
        joined = tokio::time::timeout(Duration::from_secs(30), joined) =>
            joined.map_err(|_| stopped())??,
        _ = cancellation.cancelled() => return Err(stopped()),
        _ = exit.cancelled() => return Err(stopped()),
    }
    publish_ready(path, &serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "peer": running.peer_address,
            "pgwire": running.client_address,
            "flight": running.server.addresses().flight_sql,
            "node": running.agent.node_id(),
    }))
}

async fn worker(arguments: &Arguments) -> Result<()> {
    let mut configuration = configuration(arguments, "listen")?;
    let (identity, _standing, _renewal) = identity(arguments).await?;
    let registers = registers(arguments.required("registers")?).await?;
    // `--cache`, like the node's, when the configuration names no disk cache.
    if configuration.disk_cache.is_none() && let Some(path) = arguments.optional("cache") {
        configuration.disk_cache = Some(DiskCacheSettings { path: path.into(), maximum_bytes: Some(WORKER_CACHE_BYTES), maximum_ratio: 0.5 });
    }
    let listener = tokio::net::TcpListener::bind(arguments.address("listen")?).await.map_err(io)?;
    let listening = listener.local_addr().map_err(io)?;
    let addr = rtdb_cell::peer::advertised(listening, arguments.optional("advertise-host"))?;
    let memory = execution_memory(&configuration, arguments.number("memory-limit", usize::MAX)?)?;
    // The worker's disk cache: its jobs read their inputs through it, its lifetime orders the worker in `rank`, and the
    // zone's peers read it over mTLS.
    let disk = match &configuration.disk_cache {
        Some(settings) => Some(DiskCache::open(&settings.path, settings.maximum_bytes.unwrap_or(WORKER_CACHE_BYTES), Arc::clone(&memory))?),
        None => None,
    };
    let jobs = rtdb_cell::databases::jobs(rtdb_server::multi::domain_storage(&configuration, &identity.scope(), &memory, disk.as_ref()).await?);
    let zone = arguments.optional("zone").unwrap_or("local").to_owned();
    let cancellation = cancel_on_signal();
    let mut peer_tasks = tokio::task::JoinSet::new();
    let (mut cache, mut peer_cache) = (None, None);
    if let (Some(settings), Some(opened)) = (&configuration.disk_cache, &disk) {
        let lifetime = zone_peers::cache_lifetime(&settings.path)?;
        cache = Some(lifetime.hyphenated().to_string());
        let peer = process::PeerCache {
            identity: &identity, registers: registers.clone(), zone: zone.clone(),
            settings: &configuration.peer_cache, cache: Arc::clone(opened), lifetime, memory: &memory,
            bind: SocketAddr::new(listening.ip(), peer_cache_port(arguments)?), advertise_host: arguments.optional("advertise-host"),
        };
        peer_cache = process::join(peer, cancellation.clone(), &mut peer_tasks).await?;
    }
    let settings = WorkerSettings {
        identity, registers, jobs, listener, addr, zone,
        member_ttl: AgentOptions::default().member_ttl,
        cache, peer_cache,
    };
    let served = run_worker(settings, cancellation.clone()).await;
    cancellation.cancel();
    while let Some(joined) = peer_tasks.join_next().await {
        if let Ok(Err(error)) = joined { tracing::warn!(code = %error.code, "The peer cache listener stopped in error"); }
    }
    if let Some(disk) = disk { disk.close_and_wait().await; }
    served
}

/// A worker's disk cache when `--cache` gives only its path.
const WORKER_CACHE_BYTES: u64 = 1 << 30;

/// `--peer-cache-port`, else `zone_peers::PEER_CACHE_PORT`.
fn peer_cache_port(arguments: &Arguments) -> Result<u16> {
    arguments.number("peer-cache-port", zone_peers::PEER_CACHE_PORT)
}

async fn ingress(arguments: &Arguments) -> Result<()> {
    let cell = rtdb_directory::Cell::new(arguments.required("cell")?);
    let registers = registers(arguments.required("registers")?).await?;
    let mut listeners = vec![tokio::net::TcpListener::bind(arguments.address("listen")?).await.map_err(io)?];
    if arguments.optional("flight-listen").is_some() {
        listeners.push(tokio::net::TcpListener::bind(arguments.address("flight-listen")?).await.map_err(io)?);
    }
    let defaults = IngressOptions::default();
    let options = IngressOptions {
        k: arguments.number("k", defaults.k)?,
        maximum_connections: arguments.number("max-connections", defaults.maximum_connections)?,
        maximum_connections_per_database: arguments.number("max-connections-per-database", defaults.maximum_connections_per_database)?,
        shutdown_grace: seconds(arguments, "shutdown-grace", defaults.shutdown_grace)?,
        node_client_port: arguments.number("node-client-port", defaults.node_client_port)?,
        ..defaults
    };
    process::run_ingress(IngressSettings { cell, registers, listeners, options }, cancel_on_signal()).await
}

/// `admin`, `move` and `drain`: one request to the process at `--<to>`, answered once.
async fn operator(arguments: &Arguments, to: &str, request: Request) -> Result<()> {
    let (identity, _standing, _renewal) = identity(arguments).await?;
    let dialer = Dialer::new(identity, rtdb_multi::control::ACT_TIMEOUT)?;
    match dialer.request(arguments.required(to)?, &request).await?.0 {
        Answer::Done => Ok(()),
        Answer::Admin(reply) => print(&reply),
        Answer::Acted(acted) => print(&acted),
        Answer::Lifecycle(reply) => print(&reply),
        Answer::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
        Answer::Verdict(verdict) => Err(Anomaly::fault("rtdb.multi/operator", format!("Unexpected answer {verdict:?}"))),
    }
}

fn print(answer: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(answer).map_err(|error| Anomaly::fault("rtdb.multi/operator", error.to_string()))?);
    Ok(())
}

/// The process identity, its renewal standing, and the renewal task that must live as long as the process.
async fn identity(arguments: &Arguments) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let trust = Trust::from_pem(&std::fs::read(arguments.required("trust")?).map_err(io)?)?;
    if let Some(url) = arguments.optional("identity-url") {
        return issued(url, trust, clock).await;
    }
    let certificate = Certificate::from_pem(&std::fs::read(arguments.required("certificate")?).map_err(io)?)?;
    let key = NodeKey::from_pkcs8(&std::fs::read(arguments.required("private-key")?).map_err(io)?)?;
    let identity = NodeIdentity::new(key, certificate, trust, clock.now())?;
    Ok((identity.clone(), static_standing(identity, clock), None))
}

#[cfg(feature = "aws")]
async fn issued(url: &str, trust: Trust, clock: Arc<dyn Clock>) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    use rtdb_identity::{IdentityPort, Policy, Renewal};
    let port = rtdb_identity::aws::FunctionUrlPort::from_environment(url, trust.clone()).await?;
    let identity = NodeIdentity::obtain(port.as_ref(), trust, clock.now()).await?;
    let renewal = Renewal::spawn(identity.clone(), port as Arc<dyn IdentityPort>, Policy::default(), clock);
    Ok((identity, renewal.standing(), Some(renewal)))
}

#[cfg(not(feature = "aws"))]
async fn issued(_: &str, _: Trust, _: Arc<dyn Clock>) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    Err(Anomaly::unsupported("rtdb.multi/identity", "This binary was built without the aws feature"))
}

/// A certificate that is never renewed still hands off before it expires: `Expiring` one lead before `not_after`, then
/// `Expired`.
fn static_standing(identity: NodeIdentity, clock: Arc<dyn Clock>) -> watch::Receiver<Standing> {
    let not_after = identity.not_after();
    let lead = rtdb_identity::Policy::default().expiry_lead;
    let expiring_at = not_after.checked_sub(lead).unwrap_or(identity.not_before()).max(identity.not_before());
    let standing = move |now: SystemTime| {
        if now >= not_after { Standing::Expired }
        else if now >= expiring_at { Standing::Expiring { not_after } }
        else { Standing::Serving { not_after } }
    };
    let (sender, receiver) = watch::channel(standing(clock.now()));
    tokio::spawn(async move {
        loop {
            let now = clock.now();
            let next = if now < expiring_at { expiring_at } else if now < not_after { not_after } else { return };
            tokio::time::sleep(next.duration_since(now).unwrap_or_default().min(Duration::from_secs(60))).await;
            let current = standing(clock.now());
            sender.send_if_modified(|value| { let changed = *value != current; *value = current; changed });
            if sender.is_closed() { return; }
        }
    });
    receiver
}

/// The client-facing TLS configuration: the cell's public certificate, never the node identity.
fn client_tls(certificate: &str, private_key: &str) -> Result<Arc<rustls::ServerConfig>> {
    let certificate = std::fs::read(certificate).map_err(io)?;
    let private_key = std::fs::read(private_key).map_err(io)?;
    Ok(Arc::new(rtdb_server::tls::from_pem_identity(&certificate, &private_key)?))
}

async fn registers(spec: &str) -> Result<Registers> {
    Ok(Registers::new(register_store(spec).await?))
}

/// `--registers`: `file:PATH` (a directory, for development) or `s3://BUCKET[/PREFIX]` (conditional puts).
async fn register_store(spec: &str) -> Result<Arc<dyn ConditionalStore>> {
    if let Some(path) = spec.strip_prefix("file:") {
        return Ok(Arc::new(rtdb_directory::FileStore::open(Path::new(path))?));
    }
    if let Some(location) = spec.strip_prefix("s3://") {
        let (bucket, root) = location.split_once('/').unwrap_or((location, ""));
        return s3_register_store(bucket, root).await;
    }
    Err(usage(format!("{spec} is not a registers location: use file:PATH or s3://BUCKET/PREFIX")))
}

#[cfg(feature = "s3")]
async fn s3_register_store(bucket: &str, root: &str) -> Result<Arc<dyn ConditionalStore>> {
    let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    Ok(Arc::new(rtdb_directory::S3Store::from_sdk_config(&config, bucket, root)))
}

#[cfg(not(feature = "s3"))]
async fn s3_register_store(_: &str, _: &str) -> Result<Arc<dyn ConditionalStore>> {
    Err(Anomaly::unsupported("rtdb.multi/s3", "This binary was built without the s3 feature"))
}

/// `--log`: the application log id, in hex.
fn db_log(hex: &str) -> Result<LogId> {
    u128::from_str_radix(hex, 16).map(LogId).map_err(|_| usage("--log must be the log id in hex".into()))
}

/// The process's execution memory budget, from the configuration and `--memory-limit`.
fn execution_memory(configuration: &NodeConfiguration, allocation_limit_bytes: usize) -> Result<Arc<rtdb_types::MemoryBudget>> {
    Ok(rtdb_types::MemoryBudget::new(configuration.node_options(allocation_limit_bytes)?.execution_memory_bytes))
}

/// `source-credential`: one credential stored in the storage domain's key home.
async fn source_credential(arguments: &Arguments) -> Result<()> {
    let yaml = std::fs::read_to_string(arguments.required("config")?).map_err(io)?;
    let configuration = if arguments.present("local") { NodeConfiguration::from_local_multi_yaml(&yaml)? } else { NodeConfiguration::from_hosted_yaml(&yaml)? };
    let settings = configuration.domain_storage.as_ref()
        .ok_or_else(|| usage("A source credential is kept in the key home of the configuration's domain storage".into()))?;
    let name = rtdb_db::CredentialRef::new(arguments.required("name")?)?;
    let secret = rtdb_db::SourceSecret::new(std::fs::read(arguments.required("credential-file")?).map_err(io)?);
    rtdb_server::domain_source_credentials(settings).await?.put(&name, &secret).await
}

fn configuration(arguments: &Arguments, bind_flag: &str) -> Result<NodeConfiguration> {
    let yaml = std::fs::read_to_string(arguments.required("config")?).map_err(io)?;
    if !arguments.present("local") { return NodeConfiguration::from_hosted_yaml(&yaml); }
    local_process_arguments(arguments, bind_flag)?;
    NodeConfiguration::from_local_multi_yaml(&yaml)
}

fn local_process_arguments(arguments: &Arguments, bind_flag: &str) -> Result<()> {
    if arguments.optional("local").is_some() {
        return Err(usage("--local takes no value".into()));
    }
    let file_registers = arguments.required("registers")?.strip_prefix("file:")
        .is_some_and(|path| !path.is_empty() && Path::new(path).is_absolute());
    if !file_registers || arguments.present("identity-url") {
        return Err(usage("--local requires absolute file registers and a pre-issued local identity".into()));
    }
    if !arguments.address(bind_flag)?.ip().is_loopback() || arguments.present("advertise-host")
        || arguments.optional("control").is_some_and(|address| !address.parse::<SocketAddr>().is_ok_and(|addr| addr.ip().is_loopback()))
    {
        return Err(usage("--local requires loopback addresses".into()));
    }
    Ok(())
}

fn local_ready_file(arguments: &Arguments) -> Result<Option<&Path>> {
    if (arguments.present("ready-file") || arguments.present("parent-stdin")) && !arguments.present("local") {
        return Err(usage("--ready-file and --parent-stdin require --local".into()));
    }
    if arguments.optional("parent-stdin").is_some() {
        return Err(usage("--parent-stdin takes no value".into()));
    }
    if !arguments.present("ready-file") { return Ok(None); }
    let ready = Path::new(arguments.required("ready-file")?);
    if !ready.is_absolute() {
        return Err(usage("--ready-file requires an absolute path".into()));
    }
    Ok(Some(ready))
}

/// The CLI supplies a private session directory and accepts the receipt only
/// after it can decode the complete JSON object.
fn publish_ready(path: &Path, ready: &serde_json::Value) -> Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path).map_err(io)?;
    serde_json::to_writer(&file, ready).map_err(|error| io(std::io::Error::other(error)))?;
    (&file).write_all(b"\n").map_err(io)
}

fn process_cancellation(arguments: &Arguments) -> Result<CancellationToken> {
    let stop = cancel_on_signal();
    if arguments.present("parent-stdin") {
        let parent = stop.clone();
        std::thread::Builder::new().name("rtdb-parent-stdin".into()).spawn(move || {
            let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
            parent.cancel();
        }).map_err(io)?;
    }
    Ok(stop)
}

fn seconds(arguments: &Arguments, name: &str, default: Duration) -> Result<Duration> {
    Ok(arguments.optional(name).map(|_| arguments.required_number(name).map(Duration::from_secs)).transpose()?.unwrap_or(default))
}

/// Cancelled on `SIGTERM` or `SIGINT`.
fn cancel_on_signal() -> CancellationToken {
    let cancellation = CancellationToken::new();
    let cancel = cancellation.clone();
    tokio::spawn(async move { shutdown_signal().await; cancel.cancel(); });
    cancellation
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

struct Arguments { flags: BTreeMap<String, Option<String>> }

impl Arguments {
    fn parse(command: &str, arguments: &[String]) -> Result<Self> {
        let own: &[&str] = match command {
            "help" | "--help" | "-h" => &[],
            "node" => &[
                "log", "config", "cache", "peer", "advertise-host", "q-cell-ms", "quota-bytes",
                "max-record-bytes", "zone", "park-after", "member-ttl", "max-holdings", "activations",
                "drain-per-second", "no-local-compaction", "memory-limit", "peer-cache-port", "registers", "witness-beacon-ms",
                "zones", "node-buckets", "witness-reuse-ms",
                "tls-certificate", "tls-private-key", "client-port", "control", "local", "ready-file", "parent-stdin",
            ],
            "worker" => &["registers", "config", "listen", "advertise-host", "zone", "memory-limit", "cache", "peer-cache-port", "local"],
            "ingress" => &[
                "cell", "registers", "listen", "flight-listen", "node-client-port", "k", "max-connections",
                "max-connections-per-database", "shutdown-grace",
            ],
            "control" => &["registers", "listen", "lifecycle-pool", "lifecycle-tier", "local", "ready-file", "parent-stdin"],
            "admin" => &["control", "request"],
            "move" => &["node", "db-id", "to"],
            "drain" => &["node"],
            "source-credential" => &["config", "name", "credential-file", "local"],
            _ => return Err(usage(format!("Unknown command {command}"))),
        };
        let mut flags = BTreeMap::new();
        let mut iterator = arguments.iter().peekable();
        while let Some(flag) = iterator.next() {
            let name = flag.strip_prefix("--").ok_or_else(|| usage(format!("Unexpected argument {flag}")))?;
            if !own.contains(&name) && !IDENTITY_FLAGS.contains(&name) {
                return Err(usage(format!("Unknown {command} option {flag}")));
            }
            let value = if iterator.peek().is_some_and(|next| !next.starts_with("--")) { iterator.next().cloned() } else { None };
            flags.insert(name.to_owned(), value);
        }
        Ok(Self { flags })
    }

    fn optional(&self, name: &str) -> Option<&str> { self.flags.get(name).and_then(|value| value.as_deref()) }
    fn required(&self, name: &str) -> Result<&str> { self.optional(name).ok_or_else(|| usage(format!("--{name} is required"))) }
    fn present(&self, name: &str) -> bool { self.flags.contains_key(name) }

    fn address(&self, name: &str) -> Result<SocketAddr> {
        self.required(name)?.parse().map_err(|_| usage(format!("--{name} must be HOST:PORT")))
    }

    fn required_number<T: std::str::FromStr>(&self, name: &str) -> Result<T> {
        self.required(name)?.parse().map_err(|_| usage(format!("--{name} must be a number")))
    }

    fn number<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T> {
        match self.optional(name) {
            Some(_) => self.required_number(name),
            None => Ok(default),
        }
    }
}

/// The node's share of the cell's keeper hints, Logkeeper's defaults unless the flags say otherwise.
fn scale(arguments: &Arguments) -> Result<Scale> {
    let defaults = Scale::default();
    let reuse_ms = u64::try_from(defaults.witness_reuse.as_millis()).unwrap_or(u64::MAX);
    let scale = Scale {
        node_buckets: arguments.number("node-buckets", defaults.node_buckets)?,
        witness_reuse: Duration::from_millis(arguments.number("witness-reuse-ms", reuse_ms)?),
    };
    if scale.node_buckets == 0 {
        return Err(usage("--node-buckets must be positive".into()));
    }
    Ok(scale)
}

/// `--zones`: the cell's keeper zones, comma-separated. A node always places on keeper hints, so it needs them.
fn keeper_zones(arguments: &Arguments) -> Result<Zones> {
    rtdb_cell::keeper_zones(arguments.optional("zones").unwrap_or_default().split(',').map(str::to_owned))
}

fn usage(message: String) -> Anomaly { Anomaly::incorrect("rtdb.multi/usage", format!("{message}\n\n{HELP}")) }
fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/io", error.to_string()) }

#[test]
fn local_storage_requires_file_registers_and_loopback_listeners() {
    fn check(options: &[&str]) -> Result<()> {
        let options: Vec<_> = options.iter().map(|value| (*value).to_owned()).collect();
        local_process_arguments(&Arguments::parse("node", &options)?, "peer")
    }

    assert!(check(&["--local", "--registers", "file:/tmp/registers", "--peer", "127.0.0.1:8000"]).is_ok());
    assert!(check(&["--local", "--registers", "file:/tmp/registers", "--peer", "127.0.0.1:8000",
        "--control", "127.0.0.1:8001"]).is_ok());
    assert!(check(&["--local", "--registers", "s3://registers", "--peer", "127.0.0.1:8000"]).is_err());
    assert!(check(&["--local", "--registers", "file:/tmp/registers", "--peer", "0.0.0.0:8000"]).is_err());
    assert!(check(&["--local", "--registers", "file:/tmp/registers", "--peer", "127.0.0.1:8000",
        "--control", "192.0.2.1:8001"]).is_err());
}

#[test]
fn a_node_takes_logkeepers_scale_unless_its_flags_name_another() {
    fn parsed(options: &[&str]) -> Result<Scale> {
        let options: Vec<_> = options.iter().map(|value| (*value).to_owned()).collect();
        scale(&Arguments::parse("node", &options)?)
    }

    assert_eq!(parsed(&[]).unwrap(), Scale::default());
    assert_eq!(
        parsed(&["--node-buckets", "2", "--witness-reuse-ms", "0"]).unwrap(),
        Scale { node_buckets: 2, witness_reuse: Duration::ZERO },
    );
    assert!(parsed(&["--node-buckets", "0"]).is_err(), "a node reads at least one leaf per zone");
    assert!(Arguments::parse("node", &["--hint-buckets".to_owned(), "8".to_owned()]).is_err(), "a zone's buckets split on their own");
}

#[test]
fn a_node_without_its_cells_keeper_zones_is_refused() {
    fn parsed(options: &[&str]) -> Result<Zones> {
        let options: Vec<_> = options.iter().map(|value| (*value).to_owned()).collect();
        keeper_zones(&Arguments::parse("node", &options)?)
    }

    assert_eq!(parsed(&["--zones", "use1-az2,use1-az1,use1-az4"]).unwrap().names(), ["use1-az1", "use1-az2", "use1-az4"]);
    assert_eq!(parsed(&[]).unwrap_err().code, rtdb_cell::NO_KEEPER_ZONES);
    assert_eq!(parsed(&["--zones"]).unwrap_err().code, rtdb_cell::NO_KEEPER_ZONES, "a flag with no value");
    assert_eq!(parsed(&["--zones", "use1-az1,,use1-az2"]).unwrap_err().code, rtdb_cell::NO_KEEPER_ZONES, "an unnamed zone");
}
