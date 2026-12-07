#![recursion_limit = "256"]

//! The RTDB cell processes (SPEC §6.1, SPEC r4 §3.3): `node`, `worker`, `ingress` (the edge) and `control`, plus the operator's
//! requests: `admin` to the control process, and `move` and `drain` to one node, each sent over the peer protocol
//! under a certificate of the cell's control pool (task role `rtdb.<cell>.control`).
//!
//! Every process but the edge holds one key for its life and presents its node certificate on every channel (P6); the
//! edge splices bytes and holds no key. No process keeps durable state (R2).

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rtdb_cell::agent::AgentOptions;
use rtdb_host::command::{Arguments, HELP, StartedNode, configuration, execution_memory, identity, io, local_process_arguments, peer_cache_port, registers, seconds, start_node, usage};
use rtdb_edge::ingress::IngressOptions;
use rtdb_cell::peer::{Answer, Dialer, Request, parse_db_id};
use rtdb_host::process::{self, IngressSettings};
use rtdb_host::worker::{WorkerSettings, run_worker};
use rtdb_cell::zone_peers;
use rtdb_host::config::{DiskCacheSettings, NodeConfiguration};
use rtdb_read_tiers::DiskCache;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

const LOCAL_PROCESS_PROTOCOL: u32 = 1;

fn main() -> std::process::ExitCode {
    use std::process::ExitCode;
    let runtime = match tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES).enable_all().build() {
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
            provenance: rtdb_budget::version::BuildInfo,
            local_process_protocol: u32,
        }
        return print(&BuildInfo {
            provenance: rtdb_budget::version::compiled_build_info(),
            local_process_protocol: LOCAL_PROCESS_PROTOCOL,
        });
    }
    let arguments = Arguments::parse(&command, &arguments[1..])?;
    if arguments.present("local") && matches!(command.as_str(), "node" | "control") {
        use rtdb_host::host_effects::{install_logging, process_environment};
        use rtdb_metrics::logging::{LogConfig, LogOutput};
        install_logging(LogConfig::from_environment(process_environment())?, LogOutput::Stderr)?;
    }
    let effects = rtdb_host::host_effects::os_effects();
    match command.as_str() {
        "help" | "--help" | "-h" => { print!("{HELP}"); Ok(()) }
        "node" => node(&arguments, effects).await,
        "worker" => worker(&arguments, &effects).await,
        "ingress" => ingress(&arguments, &effects).await,
        "control" => {
            let ready = local_ready_file(&arguments)?;
            if arguments.present("local") { local_process_arguments(&arguments, "listen")?; }
            let (identity, _standing, _renewal) = identity(&arguments, &effects).await?;
            let store = rtdb_host::command::register_store(arguments.required("registers")?, Arc::clone(effects.monotonic())).await?;
            let cancellation = process_cancellation(&arguments)?;
            let listener = tokio::net::TcpListener::bind(arguments.address("listen")?).await.map_err(io)?;
            let bound = listener.local_addr().map_err(io)?;
            let addr = rtdb_cell::peer::advertised(bound, arguments.optional("advertise-host"))?;
            if let Some(path) = ready {
                publish_ready(path, &serde_json::json!({
                    "format": LOCAL_PROCESS_PROTOCOL,
                    "control": bound,
                }))?;
            }
            rtdb_host::control::run_control(identity, store, listener, addr, &effects, cancellation).await
        }
        "admin" => {
            let request = serde_json::from_str(arguments.required("request")?)
                .map_err(|error| usage(format!("--request is not an admin request: {error}")))?;
            operator(&arguments, &effects, "control", Request::Admin(request)).await
        }
        "move" => {
            let to = arguments.optional("to").map(str::to_owned);
            let db_id = parse_db_id(arguments.required("db-id")?)?;
            operator(&arguments, &effects, "node", Request::Move { db_id, to }).await
        }
        "drain" => operator(&arguments, &effects, "node", Request::Drain).await,
        "source-credential" => source_credential(&arguments, effects.wall().as_ref()).await,
        "due-signing-key" => rtdb_host::command::due_signing_key(&arguments, &effects).await,
        _ => Err(usage(format!("Unknown command {command}"))),
    }
}

/// `node`: the agent, the relay and the serving engine. `SIGTERM` drains (OD-SP12); the agent's exit stops the process.
async fn node(arguments: &Arguments, effects: rtdb_effects::Effects) -> Result<()> {
    let ready = local_ready_file(arguments)?;
    let configuration = configuration(arguments, "peer", effects.wall().as_ref())?;
    let cancellation = process_cancellation(arguments)?;
    let started = start_node(arguments, configuration, effects).await?;
    if let Some(path) = ready {
        let ready = publish_local_node(path, &started, &cancellation).await;
        if let Err(error) = ready {
            let _ = started.kill().await;
            return Err(error);
        }
    }
    let exit = started.exit();
    tokio::select! {
        _ = cancellation.cancelled() => started.shutdown().await,
        _ = exit.cancelled() => started.kill().await,
    }
}

async fn publish_local_node(
    path: &Path,
    started: &StartedNode,
    cancellation: &CancellationToken,
) -> Result<()> {
    let (running, registers) = (&started.running, &started.registers);
    let node = rtdb_store::directory::NodeId::new(running.agent.node_id());
    let peer = running.peer_address.to_string();
    let joined = async {
        loop {
            let member = registers.control_records().read_member(running.agent.pool(), &node).await?;
            if member.is_some_and(|record| record.addr() == peer && !record.draining()) {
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

async fn worker(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let mut configuration = configuration(arguments, "listen", effects.wall().as_ref())?;
    let (identity, _standing, _renewal) = identity(arguments, effects).await?;
    let registers = registers(arguments.required("registers")?, Arc::clone(effects.monotonic())).await?;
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
        Some(settings) => Some(DiskCache::open(&settings.path, settings.maximum_bytes.unwrap_or(WORKER_CACHE_BYTES), Arc::clone(&memory), Arc::clone(effects.monotonic()))?),
        None => None,
    };
    let jobs = rtdb_cell::databases::jobs(process::domain_storage(&configuration, &identity.scope(), &memory, disk.as_ref(), effects).await?);
    let zone = arguments.optional("zone").unwrap_or("local").to_owned();
    let cancellation = cancel_on_signal();
    let mut peer_tasks = tokio::task::JoinSet::new();
    let (mut cache, mut peer_cache) = (None, None);
    if let (Some(settings), Some(opened)) = (&configuration.disk_cache, &disk) {
        let lifetime = zone_peers::cache_lifetime(&settings.path)?;
        cache = Some(lifetime.hyphenated().to_string());
        let peer = process::PeerCache {
            wall: Arc::clone(effects.wall()),
            identity: &identity, registers: registers.clone(), membership: None, zone: zone.clone(),
            settings: &configuration.peer_cache, cache: Arc::clone(opened), lifetime, memory: &memory,
            bind: SocketAddr::new(listening.ip(), peer_cache_port(arguments)?), advertise_host: arguments.optional("advertise-host"),
        };
        peer_cache = process::join(peer, cancellation.clone(), &mut peer_tasks).await?;
    }
    let settings = WorkerSettings {
        wall: Arc::clone(effects.wall()),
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


async fn ingress(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let cell = rtdb_store::directory::Cell::new(arguments.required("cell")?);
    let trust = std::fs::read(arguments.required("trust")?).map_err(io)?;
    let membership_client = rtdb_cell::membership::MembershipClient::from_pem(cell.as_str(), &trust)?;
    let registers = registers(arguments.required("registers")?, Arc::clone(effects.monotonic())).await?;
    let mut listeners = vec![tokio::net::TcpListener::bind(arguments.address("listen")?).await.map_err(io)?];
    if arguments.optional("flight-listen").is_some() {
        listeners.push(tokio::net::TcpListener::bind(arguments.address("flight-listen")?).await.map_err(io)?);
    }
    let defaults = IngressOptions::default();
    let options = IngressOptions {
        k: arguments.number("k", defaults.k)?,
        maximum_connections: arguments.number("max-connections", defaults.maximum_connections)?,
        maximum_connections_per_pool: arguments.number("max-connections-per-pool", defaults.maximum_connections_per_pool)?,
        shutdown_grace: seconds(arguments, "shutdown-grace", defaults.shutdown_grace)?,
        node_client_port: arguments.number("node-client-port", defaults.node_client_port)?,
        ..defaults
    };
    process::run_ingress(IngressSettings { cell, registers, membership_client, listeners, options, wall: Arc::clone(effects.wall()) }, cancel_on_signal()).await
}

/// `admin`, `move` and `drain`: one request to the process at `--<to>`, answered once.
async fn operator(arguments: &Arguments, effects: &rtdb_effects::Effects, to: &str, request: Request) -> Result<()> {
    let (identity, _standing, _renewal) = identity(arguments, effects).await?;
    let dialer = Dialer::new(identity, rtdb_cell::control::ACT_TIMEOUT, Arc::clone(effects.wall()))?;
    match dialer.request(arguments.required(to)?, &request).await?.0 {
        Answer::Done => Ok(()),
        Answer::Admin(reply) => print(&reply),
        Answer::Acted(acted) => print(&acted),
        Answer::Refused(refusal) => Err(refusal),
        Answer::Verdict(verdict) => Err(Anomaly::fault("rtdb.multi/operator", format!("Unexpected answer {verdict:?}"))),
        Answer::AdapterReady | Answer::FootprintRoot(_) => {
            Err(Anomaly::fault("rtdb.multi/operator", "Unexpected peer relay reply"))
        }
    }
}

fn print(answer: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(answer).map_err(|error| Anomaly::fault("rtdb.multi/operator", error.to_string()))?);
    Ok(())
}


/// `source-credential`: one credential stored in the storage domain's key home.
async fn source_credential(arguments: &Arguments, wall: &dyn rtdb_effects::WallClock) -> Result<()> {
    let yaml = std::fs::read_to_string(arguments.required("config")?).map_err(io)?;
    let now = wall.now().to_system_time().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
    let configuration = if arguments.present("local") { NodeConfiguration::from_local_multi_yaml(&yaml, now)? } else { NodeConfiguration::from_hosted_yaml(&yaml, now)? };
    let settings = configuration.domain_storage.as_ref()
        .ok_or_else(|| usage("A source credential is kept in the key home of the configuration's domain storage".into()))?;
    let name = rtdb_source_state::CredentialRef::new(arguments.required("name")?)?;
    let secret = rtdb_keys::secret_vault::Secret::new(std::fs::read(arguments.required("credential-file")?).map_err(io)?);
    rtdb_host::domain_source_credentials(settings).await?.put(name.key_home_name(), &secret).await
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
