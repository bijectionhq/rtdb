#![recursion_limit = "256"]

//! The RTDB cell processes (SPEC §6.1): `node`, `worker`, `ingress` and `reconcile`, plus the two operator requests a
//! cell admits, `release` and `drain`, sent over the peer protocol under a `Reconcile` certificate.
//!
//! Every process holds one key for its life and presents its node certificate on every channel (P6). No process keeps
//! durable state (R2).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use rtdb_directory::{Domain, FileTable, Table};
use rtdb_identity::{Certificate, NodeIdentity, NodeKey, Standing, Trust};
use rtdb_journal_logkeeper::{CellLimits, JournalId, Keepers};
use rtdb_multi::agent::AgentOptions;
use rtdb_multi::application::LifecycleOptions;
use rtdb_multi::ingress::IngressOptions;
use rtdb_multi::peer::{Answer, Dialer, Request, parse_inc};
use rtdb_multi::process::{self, IngressSettings, NodeSettings, ReconcileProcess};
use rtdb_multi::reconcile::ReconcileSettings;
use rtdb_multi::worker::{WorkerSettings, run_worker};
use rtdb_multi::zone_peers;
use rtdb_server::config::{DiskCacheSettings, NodeConfiguration};
use rtdb_storage::disk_cache::DiskCache;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::sync::watch;
use tokio_rustls::rustls;
use tokio_util::sync::CancellationToken;

const HELP: &str = "RTDB cell processes\n\n\
Usage: rtdb-multi --build-info\n\
       rtdb-multi node IDENTITY --table TABLE --registers REGISTERS [--domain DOMAIN] --journal HEX --config FILE --cache PATH --peer ADDR [--advertise-host HOST]\n\
                  --q-cell-ms MS --quota-bytes N --max-record-bytes N --max-batch-bytes N\n\
                  [--zone ZONE] [--park-after SECONDS] [--member-ttl SECONDS]\n\
                  [--max-holdings N] [--activations N] [--drain-per-second N] [--no-local-compaction] [--memory-limit BYTES]\n\
                  [--history-window SECONDS] [--peer-cache-port PORT]\n\
       rtdb-multi worker IDENTITY --table TABLE --config FILE --listen ADDR [--advertise-host HOST] [--zone ZONE]\n\
                  [--cache PATH] [--peer-cache-port PORT]\n\
       rtdb-multi ingress IDENTITY --table TABLE --listen ADDR [--flight-listen ADDR] --tls-certificate FILE --tls-private-key FILE\n\
                  [--k N] [--max-connections N] [--max-connections-per-database N] [--shutdown-grace SECONDS]\n\
       rtdb-multi reconcile IDENTITY --table TABLE --domains D,D [--drill-names NAME,NAME --config FILE]\n\
       rtdb-multi release IDENTITY --node ADDR --inc UUID [--to NODE-ID]\n\
       rtdb-multi drain IDENTITY --node ADDR\n\
       rtdb-multi lifecycle IDENTITY --node ADDR --request JSON\n\n\
IDENTITY is --trust FILE and either --identity-url URL (the issuance function; needs the `aws` feature) or\n\
--certificate FILE --private-key FILE (a PKCS#8 DER key; the certificate is not renewed).\n\
TABLE is file:PATH, or dynamodb:NAME (needs the `dynamodb` feature; RTDB_DYNAMODB_ENDPOINT points at DynamoDB Local).\n\
A node or worker with a disk cache serves it to its zone's nodes and workers on --peer-cache-port (default 3003, on\n\
the IP of --peer or --listen; 0 picks a free port) unless the configuration sets peerCache.enabled: false.\n";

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
        println!("rtdb-multi {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let arguments = Arguments::parse(&command, &arguments[1..])?;
    match command.as_str() {
        "help" | "--help" | "-h" => { print!("{HELP}"); Ok(()) }
        "node" => node(&arguments).await,
        "worker" => worker(&arguments).await,
        "ingress" => ingress(&arguments).await,
        "reconcile" => reconcile(&arguments).await,
        "release" => {
            let to = arguments.optional("to").map(str::to_owned);
            let inc = parse_inc(arguments.required("inc")?)?;
            operator(&arguments, Request::Release { inc, to }).await
        }
        "drain" => operator(&arguments, Request::Drain).await,
        "lifecycle" => {
            let request = serde_json::from_str(arguments.required("request")?)
                .map_err(|error| usage(format!("--request is not a lifecycle request: {error}")))?;
            operator(&arguments, Request::Lifecycle(request)).await
        }
        _ => Err(usage(format!("Unknown command {command}"))),
    }
}

/// `node`: the agent, the relay and the serving engine. `SIGTERM` drains (OD-SP12); the agent's exit stops the process.
async fn node(arguments: &Arguments) -> Result<()> {
    let (identity, standing, renewal) = identity(arguments).await?;
    let table = table(arguments.required("table")?).await?;
    let registers = registers(arguments.required("registers")?).await?;
    let configuration = configuration(arguments)?;
    let limits = CellLimits {
        q_cell_ms: arguments.required_number("q-cell-ms")?,
        quota_bytes: arguments.required_number("quota-bytes")?,
        max_record_bytes: arguments.required_number("max-record-bytes")?,
        max_batch_bytes: arguments.required_number("max-batch-bytes")?,
    };
    let journal = journal(arguments.required("journal")?)?;
    let keepers = Keepers::connect(journal, &identity, limits).await.map_err(io)?;
    // SPEC P6: a renewal installs the new chain into the keepers' transport in
    // place, so holders keep their tenures across it. The standing's release
    // before expiry remains only for a renewal that keeps failing.
    if let Some(renewal) = &renewal {
        let keepers = keepers.clone();
        renewal.on_renew(Arc::new(move |renewed: &NodeIdentity| keepers.renew(renewed).map_err(io)));
    }
    let allocation_limit_bytes = arguments.number("memory-limit", usize::MAX)?;
    let memory = execution_memory(&configuration, allocation_limit_bytes)?;
    // O7: the history window a create, fork or window change applies when its request gives none, `--history-window`
    // seconds, else 7 days; at most 35 days.
    let history_window = seconds(arguments, "history-window", rtdb_multi::application::HISTORY_WINDOW)?;
    if history_window > rtdb_db::MAX_HISTORY_WINDOW {
        return Err(usage(format!("--history-window is at most {} seconds (35 days)", rtdb_db::MAX_HISTORY_WINDOW.as_secs())));
    }
    let defaults = AgentOptions::default();
    let agent = AgentOptions {
        zone: arguments.optional("zone").unwrap_or(&defaults.zone).to_owned(),
        activations_in_flight: arguments.number("activations", defaults.activations_in_flight)?,
        max_holdings: arguments.optional("max-holdings").map(|_| arguments.required_number("max-holdings")).transpose()?,
        park_after: match arguments.optional("park-after") {
            Some(_) => Some(Duration::from_secs(arguments.required_number("park-after")?)).filter(|after| !after.is_zero()),
            None => defaults.park_after,
        },
        member_ttl: seconds(arguments, "member-ttl", defaults.member_ttl)?,
        drain_per_second: arguments.number("drain-per-second", defaults.drain_per_second)?,
        collection_every: configuration.domain_storage.as_ref().map_or(defaults.collection_every, |settings| settings.collection_interval),
        job_every: configuration.domain_storage.as_ref().map_or(defaults.job_every, |settings| settings.job_interval),
        ..defaults
    };
    // The pool's storage domain: `--domain`, else `domainStorage.domain`.
    let domain = match arguments.optional("domain") {
        Some(domain) => Domain::new(domain),
        None => Domain::new(
            configuration.domain_storage.as_ref()
                .ok_or_else(|| usage("--domain or a domainStorage section names the pool's storage domain".into()))?
                .domain.as_str(),
        ),
    };
    // The fork depth limit is storage's (`fork_cold` refuses `rtdb/fork-depth`); the control plane keeps none.
    let lifecycle = LifecycleOptions { history_window, ..LifecycleOptions::default() };
    let peer = arguments.address("peer")?;
    let running = process::start_node(NodeSettings {
        identity, table, registers, logs: rtdb_multi::cell::logkeeper_logs(), keepers, standing, configuration,
        allocation_limit_bytes, memory,
        domain,
        peer,
        advertise_host: arguments.optional("advertise-host").map(str::to_owned),
        peer_cache: Some(SocketAddr::new(peer.ip(), peer_cache_port(arguments)?)),
        cache_dir: arguments.required("cache")?.into(),
        local_compaction: !arguments.present("no-local-compaction"),
        agent,
        lifecycle,
    }).await?;
    let exit = running.exit();
    tokio::select! {
        _ = shutdown_signal() => running.shutdown().await,
        _ = exit.cancelled() => running.kill().await,
    }
}

async fn worker(arguments: &Arguments) -> Result<()> {
    let (identity, _standing, _renewal) = identity(arguments).await?;
    let table = table(arguments.required("table")?).await?;
    let mut configuration = configuration(arguments)?;
    // `--cache`, like the node's, when the configuration names no disk cache.
    if configuration.disk_cache.is_none() && let Some(path) = arguments.optional("cache") {
        configuration.disk_cache = Some(DiskCacheSettings { path: path.into(), maximum_bytes: Some(WORKER_CACHE_BYTES), maximum_ratio: 0.5 });
    }
    let listener = tokio::net::TcpListener::bind(arguments.address("listen")?).await.map_err(io)?;
    let listening = listener.local_addr().map_err(io)?;
    let addr = process::advertised(listening, arguments.optional("advertise-host"))?;
    let memory = execution_memory(&configuration, arguments.number("memory-limit", usize::MAX)?)?;
    // The worker's disk cache: its jobs read their inputs through it, its lifetime orders the worker in `rank`, and the
    // zone's peers read it over mTLS.
    let disk = match &configuration.disk_cache {
        Some(settings) => Some(DiskCache::open(&settings.path, settings.maximum_bytes.unwrap_or(WORKER_CACHE_BYTES), Arc::clone(&memory))?),
        None => None,
    };
    let jobs = rtdb_multi::application::jobs(&configuration, &identity, &memory, disk.as_ref()).await?;
    let zone = arguments.optional("zone").unwrap_or("local").to_owned();
    let cancellation = cancel_on_signal();
    let mut peer_tasks = tokio::task::JoinSet::new();
    let (mut cache, mut peer_cache) = (None, None);
    if let (Some(settings), Some(opened)) = (&configuration.disk_cache, &disk) {
        let lifetime = zone_peers::cache_lifetime(&settings.path)?;
        cache = Some(lifetime.hyphenated().to_string());
        let peer = zone_peers::PeerCache {
            identity: &identity, table: Arc::clone(&table), domain: jobs.domain(), zone: zone.clone(),
            settings: &configuration.peer_cache, cache: Arc::clone(opened), lifetime, memory: &memory,
            bind: SocketAddr::new(listening.ip(), peer_cache_port(arguments)?), advertise_host: arguments.optional("advertise-host"),
        };
        peer_cache = zone_peers::join(peer, cancellation.clone(), &mut peer_tasks).await?;
    }
    let settings = WorkerSettings {
        identity, table, jobs, listener, addr, zone,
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
    let (identity, _standing, _renewal) = identity(arguments).await?;
    let table = table(arguments.required("table")?).await?;
    let tls = client_tls(&identity, arguments.required("tls-certificate")?, arguments.required("tls-private-key")?)?;
    let pgwire = tokio::net::TcpListener::bind(arguments.address("listen")?).await.map_err(io)?;
    let flight = match arguments.optional("flight-listen") {
        Some(_) => Some(tokio::net::TcpListener::bind(arguments.address("flight-listen")?).await.map_err(io)?),
        None => None,
    };
    let defaults = IngressOptions::default();
    let options = IngressOptions {
        k: arguments.number("k", defaults.k)?,
        maximum_connections: arguments.number("max-connections", defaults.maximum_connections)?,
        maximum_connections_per_database: arguments.number("max-connections-per-database", defaults.maximum_connections_per_database)?,
        shutdown_grace: seconds(arguments, "shutdown-grace", defaults.shutdown_grace)?,
        ..defaults
    };
    process::run_ingress(IngressSettings { identity, table, tls, pgwire, flight, options }, cancel_on_signal()).await
}

async fn reconcile(arguments: &Arguments) -> Result<()> {
    let (identity, _standing, _renewal) = identity(arguments).await?;
    let table = table(arguments.required("table")?).await?;
    let drill_names = list(arguments.optional("drill-names"));
    let drill = match drill_names.is_empty() {
        true => None,
        false => {
            let configuration = configuration(arguments)?;
            let memory = execution_memory(&configuration, arguments.number("memory-limit", usize::MAX)?)?;
            Some(rtdb_multi::application::scratch_residences(&configuration, &identity, &memory).await?)
        }
    };
    let settings = ReconcileSettings {
        domains: list(arguments.optional("domains")).into_iter().map(Domain::new).collect(),
        drill_names,
        ..ReconcileSettings::default()
    };
    if settings.domains.is_empty() { return Err(usage("--domains names at least one storage domain".into())); }
    let lifecycle = rtdb_multi::application::lifecycle_handler(&identity, Arc::clone(&table))?;
    process::run_reconciler(ReconcileProcess { identity, table, lifecycle, drill, settings }, cancel_on_signal()).await
}

/// `release` and `drain`: one request to one node, answered once.
async fn operator(arguments: &Arguments, request: Request) -> Result<()> {
    let (identity, _standing, _renewal) = identity(arguments).await?;
    let dialer = Dialer::new(identity, Duration::from_secs(10))?;
    match dialer.request(arguments.required("node")?, &request).await?.0 {
        Answer::Done => Ok(()),
        Answer::Lifecycle(outcome) => {
            println!("{}", serde_json::to_string(&outcome).map_err(|error| Anomaly::fault("rtdb.multi/operator", error.to_string()))?);
            Ok(())
        }
        Answer::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
        Answer::Verdict(verdict) => Err(Anomaly::fault("rtdb.multi/operator", format!("Unexpected answer {verdict:?}"))),
    }
}

/// The process identity, its renewal standing, and the renewal task that must live as long as the process.
async fn identity(arguments: &Arguments) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    let trust = Trust::from_pem(&std::fs::read(arguments.required("trust")?).map_err(io)?)?;
    if let Some(url) = arguments.optional("identity-url") {
        return issued(url, trust).await;
    }
    let certificate = Certificate::from_pem(&std::fs::read(arguments.required("certificate")?).map_err(io)?)?;
    let key = NodeKey::from_pkcs8(&std::fs::read(arguments.required("private-key")?).map_err(io)?)?;
    let identity = NodeIdentity::new(key, certificate, trust, SystemTime::now())?;
    Ok((identity.clone(), static_standing(identity), None))
}

#[cfg(feature = "aws")]
async fn issued(url: &str, trust: Trust) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    use rtdb_identity::{IdentityPort, Policy, Renewal, SystemClock};
    let port = rtdb_identity::aws::FunctionUrlPort::from_environment(url, trust.clone()).await?;
    let identity = NodeIdentity::obtain(port.as_ref(), trust, SystemTime::now()).await?;
    let renewal = Renewal::spawn(identity.clone(), port as Arc<dyn IdentityPort>, Policy::default(), Arc::new(SystemClock));
    Ok((identity, renewal.standing(), Some(renewal)))
}

#[cfg(not(feature = "aws"))]
async fn issued(_: &str, _: Trust) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    Err(Anomaly::unsupported("rtdb.multi/identity", "This binary was built without the aws feature"))
}

/// A certificate that is never renewed still releases before it expires: `Release` one lead before `not_after`, then
/// `Expired`.
fn static_standing(identity: NodeIdentity) -> watch::Receiver<Standing> {
    let not_after = identity.not_after();
    let lead = rtdb_identity::Policy::default().release_lead;
    let release_at = not_after.checked_sub(lead).unwrap_or(identity.not_before()).max(identity.not_before());
    let standing = |now: SystemTime| {
        if now >= not_after { Standing::Expired }
        else if now >= release_at { Standing::Release { not_after } }
        else { Standing::Serving { not_after } }
    };
    let (sender, receiver) = watch::channel(standing(SystemTime::now()));
    tokio::spawn(async move {
        loop {
            let now = SystemTime::now();
            let next = if now < release_at { release_at } else if now < not_after { not_after } else { return };
            tokio::time::sleep(next.duration_since(now).unwrap_or_default().min(Duration::from_secs(60))).await;
            let current = standing(SystemTime::now());
            sender.send_if_modified(|value| { let changed = *value != current; *value = current; changed });
            if sender.is_closed() { return; }
        }
    });
    receiver
}

/// The client-facing TLS configuration: the cell's public certificate, never the node identity.
fn client_tls(identity: &NodeIdentity, certificate: &str, private_key: &str) -> Result<Arc<rustls::ServerConfig>> {
    use rustls::pki_types::PrivateKeyDer;
    use rustls::pki_types::pem::PemObject;
    let chain = Certificate::from_pem(&std::fs::read(certificate).map_err(io)?)?.chain().to_vec();
    let key = PrivateKeyDer::from_pem_file(private_key)
        .map_err(|error| Anomaly::incorrect("rtdb.multi/tls", format!("Could not read {private_key}: {error}")))?;
    let tls = |error: rustls::Error| Anomaly::incorrect("rtdb.multi/tls", error.to_string());
    let config = rustls::ServerConfig::builder_with_provider(Arc::clone(identity.trust().provider()))
        .with_safe_default_protocol_versions().map_err(tls)?
        .with_no_client_auth()
        .with_single_cert(chain, key).map_err(tls)?;
    Ok(Arc::new(config))
}

/// `--registers`: `file:PATH` (a directory, for development) or `s3://BUCKET[/PREFIX]` (conditional puts).
async fn registers(spec: &str) -> Result<rtdb_directory::Registers> {
    if let Some(path) = spec.strip_prefix("file:") {
        return Ok(rtdb_directory::Registers::new(Arc::new(rtdb_directory::FileStore::open(Path::new(path))?)));
    }
    if let Some(location) = spec.strip_prefix("s3://") {
        let (bucket, root) = location.split_once('/').unwrap_or((location, ""));
        return s3_registers(bucket, root).await;
    }
    Err(usage(format!("{spec} is not a registers location: use file:PATH or s3://BUCKET/PREFIX")))
}

#[cfg(feature = "s3")]
async fn s3_registers(bucket: &str, root: &str) -> Result<rtdb_directory::Registers> {
    let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    Ok(rtdb_directory::Registers::new(Arc::new(rtdb_directory::S3Store::from_sdk_config(&config, bucket, root))))
}

#[cfg(not(feature = "s3"))]
async fn s3_registers(_: &str, _: &str) -> Result<rtdb_directory::Registers> {
    Err(Anomaly::unsupported("rtdb.multi/s3", "This binary was built without the s3 feature"))
}

async fn table(spec: &str) -> Result<Arc<dyn Table>> {
    if let Some(path) = spec.strip_prefix("file:") { return Ok(Arc::new(FileTable::open(Path::new(path))?)); }
    if let Some(name) = spec.strip_prefix("dynamodb:") { return dynamodb(name).await; }
    Err(usage(format!("{spec} is not a table: use file:PATH or dynamodb:NAME")))
}

#[cfg(feature = "dynamodb")]
async fn dynamodb(name: &str) -> Result<Arc<dyn Table>> {
    let table = match std::env::var("RTDB_DYNAMODB_ENDPOINT") {
        Ok(endpoint) => {
            let table = rtdb_directory::DynamoTable::local(&endpoint, name);
            table.create_table().await?;
            table
        }
        Err(_) => rtdb_directory::DynamoTable::from_sdk_config(&aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await, name),
    };
    Ok(Arc::new(table))
}

#[cfg(not(feature = "dynamodb"))]
async fn dynamodb(_: &str) -> Result<Arc<dyn Table>> {
    Err(Anomaly::unsupported("rtdb.multi/dynamodb", "This binary was built without the dynamodb feature"))
}

fn journal(hex: &str) -> Result<JournalId> {
    u128::from_str_radix(hex, 16).map(JournalId).map_err(|_| usage("--journal must be the journal id in hex".into()))
}

/// The process's execution memory budget, from the configuration and `--memory-limit`.
fn execution_memory(configuration: &NodeConfiguration, allocation_limit_bytes: usize) -> Result<Arc<rtdb_types::MemoryBudget>> {
    Ok(rtdb_types::MemoryBudget::new(configuration.node_options(allocation_limit_bytes)?.execution_memory_bytes))
}

fn configuration(arguments: &Arguments) -> Result<NodeConfiguration> {
    let yaml = std::fs::read_to_string(arguments.required("config")?).map_err(io)?;
    NodeConfiguration::from_hosted_yaml(&yaml)
}

fn list(value: Option<&str>) -> Vec<String> {
    value.map(|value| value.split(',').map(str::trim).filter(|item| !item.is_empty()).map(str::to_owned).collect()).unwrap_or_default()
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
                "table", "domain", "journal", "config", "cache", "peer", "advertise-host", "q-cell-ms", "quota-bytes", "max-record-bytes",
                "max-batch-bytes", "zone", "park-after", "member-ttl", "max-holdings", "activations",
                "drain-per-second", "no-local-compaction", "memory-limit", "history-window", "peer-cache-port", "registers",
            ],
            "worker" => &["table", "config", "listen", "advertise-host", "zone", "memory-limit", "cache", "peer-cache-port"],
            "ingress" => &[
                "table", "listen", "flight-listen", "tls-certificate", "tls-private-key", "k", "max-connections",
                "max-connections-per-database", "shutdown-grace",
            ],
            "reconcile" => &["table", "domains", "drill-names", "config", "memory-limit"],
            "release" => &["node", "inc", "to"],
            "drain" => &["node"],
            "lifecycle" => &["node", "request"],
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

fn usage(message: String) -> Anomaly { Anomaly::incorrect("rtdb.multi/usage", format!("{message}\n\n{HELP}")) }
fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/io", error.to_string()) }
