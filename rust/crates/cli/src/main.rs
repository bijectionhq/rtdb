#![recursion_limit = "256"]

//! The RTDB cell processes (SPEC §6.1, SPEC r4 §3.3): `rtdb run --config FILE` runs the node, worker, ingress (the
//! edge) or control process its configuration document names, plus the operator's requests: `admin` to the control
//! process, and `move` and `drain` to one node, each sent over the peer protocol under a certificate of the cell's
//! control pool (task role `rtdb.<cell>.control`).
//!
//! Every process but the edge holds one key for its life and presents its node certificate on every channel (P6); the
//! edge splices bytes and holds no key. No process keeps durable state (R2).

mod arguments;

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arguments::{Arguments, HELP, io, usage};
use rtdb_cell::agent::AgentOptions;
use rtdb_cell::peer::{Dialer, Request, parse_db_id};
use rtdb_cell::zone_peers;
use rtdb_deploy::config::{Config, ControlProcess, IngressProcess, NodeProcess, Process, WorkerProcess, WORKER_CACHE_BYTES};
use rtdb_deploy::providers;
use rtdb_host::process::{self, IngressSettings};
use rtdb_host::worker::{WorkerSettings, run_worker};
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
    if command == "iam-policy" {
        if arguments.len() > 1 {
            return Err(usage("iam-policy takes no arguments".into()));
        }
        print!("{}", rtdb_deploy::iam::terraform_template());
        return Ok(());
    }
    let arguments = Arguments::parse(&command, &arguments[1..])?;
    let effects = rtdb_effects::system::effects();
    match command.as_str() {
        "help" | "--help" | "-h" => { print!("{HELP}"); Ok(()) }
        "run" => run_process(&arguments, effects).await,
        "admin" => {
            let request = serde_json::from_str(arguments.required("request")?)
                .map_err(|error| usage(format!("--request is not an admin request: {error}")))?;
            let reply = operator_dialer(&arguments, &effects).await?
                .request_admin(arguments.required("control")?, request).await?;
            print(&reply)
        }
        "move" => {
            let to = arguments.optional("to").map(str::to_owned);
            let db_id = parse_db_id(arguments.required("db-id")?)?;
            operator_dialer(&arguments, &effects).await?
                .request_node_control(arguments.required("node")?, Request::Move { db_id, to }).await
        }
        "drain" => {
            operator_dialer(&arguments, &effects).await?
                .request_node_control(arguments.required("node")?, Request::Drain).await
        }
        "source-credential" => source_credential(&arguments).await,
        "due-signing-key" => due_signing_key(&arguments, &effects).await,
        _ => Err(usage(format!("Unknown command {command}"))),
    }
}

/// `run`: the process the document names, on the deployment it names. Only a local cell's processes take the ready-file
/// handshake.
async fn run_process(arguments: &Arguments, effects: rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let ready = local_ready_file(arguments, &config)?;
    if config.is_local() && matches!(config.process, Process::Node(_) | Process::Control(_)) {
        use rtdb_host::host_effects::{install_logging, process_environment};
        use rtdb_metrics::logging::{LogConfig, LogOutput};
        install_logging(LogConfig::from_environment(process_environment())?, LogOutput::Stderr)?;
    }
    let cancellation = process_cancellation(arguments)?;
    match &config.process {
        Process::Node(node_process) => node(&config, node_process, ready, cancellation, effects).await,
        Process::Worker(worker_process) => worker(&config, worker_process, cancellation, &effects).await,
        Process::Ingress(ingress_process) => ingress(&config, ingress_process, cancellation, &effects).await,
        Process::Control(control_process) => control(&config, control_process, ready, cancellation, &effects).await,
    }
}

fn now(effects: &rtdb_effects::Effects) -> SystemTime {
    effects.wall().now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH)
}

/// `node`: the agent, the relay and the serving engine. `SIGTERM` drains (OD-SP12); the agent's exit stops the process.
/// With `--ready-file`, the ready file is written once the node serves.
async fn node(
    config: &Config, node: &NodeProcess, ready: Option<&Path>, cancellation: CancellationToken, effects: rtdb_effects::Effects,
) -> Result<()> {
    let spec = node.spec(&config.deployment, now(&effects))?;
    let providers = providers::providers(&config.deployment, node.scale()?, effects).await?;
    let (handle, driver) = rtdb_host::assemble::assemble(spec, providers).await?;
    let mut running = tokio::spawn(driver.run());
    if let Some(path) = ready {
        let mut lifecycle = handle.lifecycle();
        let served = tokio::select! {
            addresses = lifecycle.serving() => addresses,
            () = cancellation.cancelled() => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.cli/local-membership",
                "The local node stopped before it served")),
        };
        let published = served.and_then(|addresses| publish_ready(path, &serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "peer": addresses.peer,
            "pgwire": addresses.client,
            "flight": addresses.flight,
            "node": addresses.node,
        })));
        if let Err(error) = published {
            handle.kill();
            let _ = running.await;
            return Err(error);
        }
    }
    tokio::select! {
        () = cancellation.cancelled() => handle.shutdown(),
        finished = &mut running => return finished.map_err(|error| Anomaly::fault("rtdb.cli/driver", error.to_string()))?,
    }
    running.await.map_err(|error| Anomaly::fault("rtdb.cli/driver", error.to_string()))?
}

/// `worker`: compaction jobs from its pool's nodes, over the deployment's storage domain.
async fn worker(config: &Config, worker: &WorkerProcess, cancellation: CancellationToken, effects: &rtdb_effects::Effects) -> Result<()> {
    let deployment = &config.deployment;
    let configuration = worker.configuration(now(effects))?;
    let (identity, _certification) = providers::identity(deployment, effects).await?;
    let registers = providers::registers(deployment, effects).await?;
    let listener = tokio::net::TcpListener::bind(worker.listen).await.map_err(io)?;
    let listening = listener.local_addr().map_err(io)?;
    let addr = rtdb_cell::peer::advertised(listening, worker.advertise_host.as_deref())?;
    let memory = configuration.execution_memory(worker.memory_limit_bytes.unwrap_or(usize::MAX))?;
    // The worker's disk cache: its jobs read their inputs through it, its lifetime orders the worker in `rank`, and the
    // zone's peers read it over mTLS.
    let disk = match &configuration.disk_cache {
        Some(settings) => Some(DiskCache::open(&settings.path, settings.maximum_bytes.unwrap_or(WORKER_CACHE_BYTES), Arc::clone(&memory), Arc::clone(effects.monotonic()))?),
        None => None,
    };
    let key_home = providers::key_home(deployment).await?;
    let media = providers::domain_media(deployment, &key_home, &identity.scope(), effects).await?;
    let jobs = rtdb_cell::databases::jobs(process::domain_storage(&configuration, media.storage, &memory, disk.as_ref(), effects)?);
    let zone = worker.zone.clone().unwrap_or_else(|| "local".to_owned());
    let mut peer_tasks = tokio::task::JoinSet::new();
    let (mut cache, mut peer_cache) = (None, None);
    if let (Some(settings), Some(opened)) = (&configuration.disk_cache, &disk) {
        let lifetime = zone_peers::cache_lifetime(&settings.path)?;
        cache = Some(lifetime.hyphenated().to_string());
        let peer = process::PeerCache {
            wall: Arc::clone(effects.wall()),
            identity: &identity, registers: registers.clone(), membership: None, zone: zone.clone(),
            settings: &configuration.peer_cache, cache: Arc::clone(opened), lifetime, memory: &memory,
            bind: worker.peer_cache(listening), advertise_host: worker.advertise_host.as_deref(),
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

/// `ingress`: the edge. It holds no identity, only the cell CA's anchors for membership gossip.
async fn ingress(config: &Config, ingress: &IngressProcess, cancellation: CancellationToken, effects: &rtdb_effects::Effects) -> Result<()> {
    let cell = rtdb_store::register::Cell::new(&ingress.cell);
    let trust = providers::trust_pem(&config.deployment)?;
    let membership_client = rtdb_cell::membership::MembershipClient::from_pem(cell.as_str(), &trust)?;
    let registers = providers::registers(&config.deployment, effects).await?;
    let mut listeners = vec![tokio::net::TcpListener::bind(ingress.listen).await.map_err(io)?];
    if let Some(flight) = ingress.flight_listen {
        listeners.push(tokio::net::TcpListener::bind(flight).await.map_err(io)?);
    }
    process::run_ingress(
        IngressSettings { cell, registers, membership_client, listeners, options: ingress.options(), wall: Arc::clone(effects.wall()) },
        cancellation,
    ).await
}

/// `control`: the admin API and `route/`.
async fn control(
    config: &Config, control: &ControlProcess, ready: Option<&Path>, cancellation: CancellationToken, effects: &rtdb_effects::Effects,
) -> Result<()> {
    let (identity, _certification) = providers::identity(&config.deployment, effects).await?;
    let store = providers::register_store(&config.deployment, effects).await?;
    let listener = tokio::net::TcpListener::bind(control.listen).await.map_err(io)?;
    let bound = listener.local_addr().map_err(io)?;
    let addr = rtdb_cell::peer::advertised(bound, control.advertise_host.as_deref())?;
    if let Some(path) = ready {
        publish_ready(path, &serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "control": bound,
        }))?;
    }
    rtdb_host::control::run_control(identity, store, listener, addr, effects, cancellation).await
}

/// Builds an authenticated peer dialer for one operator command (`admin`, `move`, or `drain`).
async fn operator_dialer(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<Dialer> {
    let (trust, source) = arguments.operator()?;
    let (identity, _certification) = providers::open_identity(&trust, &source, effects).await?;
    Dialer::new(identity, rtdb_cell::control::ACT_TIMEOUT, Arc::clone(effects.wall()))
}

fn print(answer: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(answer).map_err(|error| Anomaly::fault("rtdb.cli/operator", error.to_string()))?);
    Ok(())
}

/// `source-credential`: one credential stored in the key home of the document's storage domain.
async fn source_credential(arguments: &Arguments) -> Result<()> {
    let config = arguments.config()?;
    let name = rtdb_source_state::CredentialRef::new(arguments.required("name")?)?;
    let secret = rtdb_keys::secret_vault::Secret::new(std::fs::read(arguments.required("credential-file")?).map_err(io)?);
    providers::key_home(&config.deployment).await?.source_credentials()?.put(name.key_home_name(), &secret).await
}

/// `due-signing-key`: provisions or rotates the pool's wrapped due-ticket signing key, kept in the key home of the
/// document's storage domain, which must be the pool's.
async fn due_signing_key(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let scope = rtdb_identity::PoolAddress::new(arguments.required("cell")?, arguments.required("pool")?)?;
    let pool = rtdb_cell::peer::own_pool(&scope)?;
    let version = arguments.required_number("version")?;
    let store = providers::register_store(&config.deployment, effects).await?;
    let records = rtdb_cell::records::ControlRecords::new(store.clone());
    if records.pool_domain(&pool).await?.is_some_and(|bound| bound.as_str() != config.deployment.domain()) {
        return Err(usage("The configuration names a different storage domain than the pool".into()));
    }
    let keys = providers::key_home(&config.deployment).await?.due_signing_keys(&scope.cell, &scope.pool)?;
    rtdb_cell::grant_roots::GrantRoots::new(store).activate_signer(&pool, version, &keys).await
}

/// `--ready-file`, an absolute path, for a local cell's process only.
fn local_ready_file<'a>(arguments: &'a Arguments, config: &Config) -> Result<Option<&'a Path>> {
    if (arguments.present("ready-file") || arguments.present("parent-stdin")) && !config.is_local() {
        return Err(usage("--ready-file and --parent-stdin are for a local cell's processes".into()));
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
