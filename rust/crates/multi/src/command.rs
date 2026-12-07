//! The arguments of `rtdb-multi`'s commands, and the node they start: the `node` command's assembly, shared by the
//! binary and by a host process that embeds a node (`embedded`).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::logkeeper_logs::{self, LogkeeperLogs};
use rtdb_log::keeper::{Scale, Zones};
use rtdb_cell::zone_peers;
use rtdb_cell::registers::Registers;
use rtdb_store::ObjectStore;
use rtdb_effects::{Monotonic, WallClock, WallTime, deadline_tick};
use rtdb_identity::{Certificate, NodeIdentity, NodeKey, Standing, Trust};
use rtdb_log::CellLimits;
use crate::config::NodeConfiguration;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::sync::watch;
use tokio_rustls::rustls;
use tokio_util::sync::CancellationToken;

use rtdb_cell::agent::{AgentOptions, admission::AdmissionOptions};
use crate::process::{self, NodeSettings, RunningNode};

pub const HELP: &str = "RTDB cell processes\n\n\
Usage: rtdb-multi --build-info\n\
       rtdb-multi node IDENTITY --registers REGISTERS --config FILE --cache PATH --peer ADDR [--advertise-host HOST]\n\
                  --tls-certificate FILE --tls-private-key FILE [--client-port PORT]\n\
                  --q-cell-ms MS --quota-bytes N --max-record-bytes N --zones ZONE,ZONE,...\n\
                  [--zone ZONE] [--park-after SECONDS] [--member-ttl SECONDS]\n\
                  [--node-buckets N] [--witness-reuse-ms MS]\n\
                  [--max-holdings N] [--activations N] [--drain-per-second N] [--no-local-compaction] [--memory-limit BYTES]\n\
                  [--peer-cache-port PORT] [--local [--ready-file FILE] [--parent-stdin]]\n\
       rtdb-multi worker IDENTITY --registers REGISTERS --config FILE --listen ADDR [--advertise-host HOST] [--zone ZONE]\n\
                  [--cache PATH] [--peer-cache-port PORT] [--local]\n\
       rtdb-multi ingress --cell CELL --trust FILE --registers REGISTERS --listen ADDR [--flight-listen ADDR] [--node-client-port PORT]\n\
                  [--k N] [--max-connections N] [--max-connections-per-pool N] [--shutdown-grace SECONDS]\n\
       rtdb-multi control IDENTITY --registers REGISTERS --listen ADDR [--advertise-host HOST] [--local [--ready-file FILE] [--parent-stdin]]\n\
       rtdb-multi admin IDENTITY --control ADDR --request JSON\n\
       rtdb-multi move IDENTITY --node ADDR --db-id UUID [--to NODE-ID]\n\
       rtdb-multi drain IDENTITY --node ADDR\n\
       rtdb-multi source-credential --config FILE --name NAME --credential-file FILE [--local]\n\
       rtdb-multi due-signing-key --registers REGISTERS --config FILE --cell CELL --pool POOL --version N [--local]\n\n\
IDENTITY is --trust FILE and either --identity-url URL (the issuance function; needs the `aws` feature) or\n\
--certificate FILE --private-key FILE (a PKCS#8 DER key; the certificate is not renewed).\n\
REGISTERS is file:PATH (a directory, for development) or s3://BUCKET/PREFIX (needs the `s3` feature).\n\
A node places segments on the keepers that advertise themselves under hint/<cell>/ in REGISTERS; --q-cell-ms is the\n\
keepers' writer silence q. --zones names the cell's keeper zones, where the node reads their hints (nothing lists them);\n\
--node-buckets is how many hint leaves a node reads per zone (default 3); --witness-reuse-ms is how long a bound on now\n\
reuses keeper-witnessed time (default 1000).\n\
--quota-bytes and --max-record-bytes bound per-database retained bytes and record size.\n\
An admin JSON request is one of {\"operation\":\"create\",\"name\":N,\"pool\":P} (tier, window_secs), drop, fork\n\
(tier, window_secs), restore (keep_undone), move (to_pool), declare_loss (keepers, terminated, statement, confirmed),\n\
route, set_history_window (window_secs, bounded by the pool's HistoryPolicy)\n\
resolve or restore_points; see `admin::Request`.\n\
source-credential stores the file's credential in the key home of the configuration's storage domain as NAME, the name a\n\
source binding's credential reference gives; it replaces what NAME held. It runs where the operator holds the key home's\n\
write role, never over the wire: a source's credential never travels in a lifecycle request.\n\
due-signing-key provisions or rotates the pool's wrapped due-ticket signing key at the next grant-root set version.\n\
Run it with the operator's register and due-signing key-home grants.\n\
A node serves adapter lifecycle requests for its own pool under its HistoryPolicy.\n\
A node terminates client TLS on --client-port (default 6432, on the IP of --peer) with the cell's client certificate\n\
(--tls-certificate, --tls-private-key: a SAN per pool hostname or a wildcard for the cell). The edge (`ingress`) holds\n\
no certificate: it reads the SNI of each client's ClientHello and splices the TCP stream to a node's --client-port\n\
(--node-client-port). pgwire clients use direct TLS (sslnegotiation=direct); Flight SQL clients use ALPN h2.\n\
A node or worker with a disk cache serves it to its zone's nodes and workers on --peer-cache-port (default 3003, on\n\
the IP of --peer or --listen; 0 picks a free port) unless the configuration sets peerCache.enabled: false.\n";

const IDENTITY_FLAGS: &[&str] = &["trust", "identity-url", "certificate", "private-key"];

/// A node started from `rtdb-multi node`'s arguments, and the certificate renewal it holds while it runs.
pub struct StartedNode {
    pub running: RunningNode,
    pub registers: Registers,
    _renewal: Option<rtdb_identity::Renewal>,
}

impl StartedNode {
    /// Drains within the stop timeout, then stops ([`RunningNode::shutdown`]).
    pub async fn shutdown(self) -> Result<()> { self.running.shutdown().await }

    /// Stops serving without releasing ([`RunningNode::kill`]).
    pub async fn kill(self) -> Result<()> { self.running.kill().await }

    /// Cancelled when the agent needs the node to stop ([`RunningNode::exit`]).
    pub fn exit(&self) -> CancellationToken { self.running.exit() }
}

/// Starts the node `arguments` describe, serving `configuration` (read with [`configuration`]): the agent, the relay
/// and the serving engine.
pub async fn start_node(arguments: &Arguments, configuration: NodeConfiguration, effects: rtdb_effects::Effects) -> Result<StartedNode> {
    let (identity, standing, renewal) = identity(arguments, &effects).await?;
    let store = register_store(arguments.required("registers")?, Arc::clone(effects.monotonic())).await?;
    let registers = Registers::new(Arc::clone(&store));
    let limits = CellLimits::from_quiet_ms(
        arguments.required_number("q-cell-ms")?,
        arguments.required_number("quota-bytes")?,
        arguments.required_number("max-record-bytes")?,
    );
    let settings = configuration.domain_storage.as_ref()
        .ok_or_else(|| usage("A node needs its pool's domain storage, whose key home keeps its log's segment keys".into()))?;
    let credentials: Arc<dyn rtdb_keys::secret_vault::SecretVault> = Arc::new(crate::domain_source_credentials(settings).await?);
    let logs = LogkeeperLogs::connect(&identity, store, limits, scale(arguments)?, keeper_zones(arguments)?,
        crate::domain_segment_keys(settings).await?, &effects).await?;
    {
        let logs = Arc::clone(&logs);
        tokio::spawn(async move { logs.run_keepers(CancellationToken::new()).await });
    }
    // SPEC P6: a renewal installs the new chain into the keepers' transport in place, so a writer keeps its segments
    // across it.
    if let Some(renewal) = &renewal {
        let logs = Arc::clone(&logs);
        renewal.on_renew(Arc::new(move |renewed: &NodeIdentity| logs.renew(renewed)));
    }
    let history_policy = rtdb_cell::records::HistoryPolicy::default();
    let pool_feed = logs.pool_feed();
    let heads = rtdb_cell_api::heads::route::NodeHeads::new(rtdb_cell::head_access::HeadAccess::new(
        registers.clone(), logs.clone(),
        Some((rtdb_store::directory::Pool::new(identity.scope().pool.to_string()), pool_feed)),
        rtdb_store::directory::Cell::new(identity.scope().cell.to_string()),
    ));
    let mut configuration = configuration.with_adapter_heads(Arc::new(rtdb_cell_api::heads::route::HeadsRoute(Arc::clone(&heads))));
    configuration.trust_roots = Some(heads.clone());
    let allocation_limit_bytes = arguments.number("memory-limit", usize::MAX)?;
    let memory = execution_memory(&configuration, allocation_limit_bytes)?;
    let defaults = AgentOptions::default();
    let node_admission = AdmissionOptions::for_memory(memory.limit_bytes() as u64);
    let agent = AgentOptions {
        zone: arguments.optional("zone").unwrap_or(&defaults.zone).to_owned(),
        admission: AdmissionOptions {
            max_activations: arguments.number("activations", node_admission.max_activations)?,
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
        collection_every: configuration.domain_storage.as_ref().map_or(defaults.collection_every, |settings| settings.collection_interval),
        job_every: configuration.domain_storage.as_ref().map_or(defaults.job_every, |settings| settings.job_interval),
        ..defaults
    };
    let peer = arguments.address("peer")?;
    let tls_key = zeroize::Zeroizing::new(std::fs::read(arguments.required("tls-private-key")?).map_err(io)?);
    let client_tls = client_tls(arguments.required("tls-certificate")?, &tls_key)?;
    let client = SocketAddr::new(peer.ip(), arguments.number("client-port", rtdb_edge::ingress::NODE_CLIENT_PORT)?);
    let sources = crate::source_kinds(&credentials, &effects);
    let running = process::start_node(NodeSettings {
        effects,
        identity, registers: registers.clone(), logs: logs.lifecycle_logs(), heads, standing, configuration,
        allocation_limit_bytes, memory,
        peer, client, client_tls,
        advertise_host: arguments.optional("advertise-host").map(str::to_owned),
        peer_cache: Some(SocketAddr::new(peer.ip(), peer_cache_port(arguments)?)),
        cache_dir: arguments.required("cache")?.into(),
        local_compaction: !arguments.present("no-local-compaction"),
        sources,
        agent, history_policy,
    }).await?;
    Ok(StartedNode { running, registers, _renewal: renewal })
}

pub async fn due_signing_key(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {

    let scope = rtdb_identity::PoolAddress::new(arguments.required("cell")?, arguments.required("pool")?)?;
    let pool = rtdb_cell::peer::own_pool(&scope)?;
    let version = arguments.required_number("version")?;
    let yaml = std::fs::read_to_string(arguments.required("config")?).map_err(io)?;
    let now = effects.wall().now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
    let config = if arguments.present("local") { NodeConfiguration::from_local_multi_yaml(&yaml, now)? }
        else { NodeConfiguration::from_hosted_yaml(&yaml, now)? };
    let domain = config.domain_storage.as_ref()
        .ok_or_else(|| usage("A due signing key is kept in the key home of the configuration's domain storage".into()))?;
    let store = register_store(arguments.required("registers")?, Arc::clone(effects.monotonic())).await?;
    let records = rtdb_cell::records::ControlRecords::new(store.clone());
    if records.pool_domain(&pool).await?.is_some_and(|bound| bound.as_str() != domain.domain.as_str()) {
        return Err(usage("The configuration names a different storage domain than the pool".into()));
    }
    let keys = crate::resources::domain_due_signing_keys(domain, &scope.cell, &scope.pool).await?;
    rtdb_cell::grant_roots::GrantRoots::new(store).activate_signer(&pool, version, &keys).await
}

/// `--peer-cache-port`, else `zone_peers::PEER_CACHE_PORT`.
pub fn peer_cache_port(arguments: &Arguments) -> Result<u16> {
    arguments.number("peer-cache-port", zone_peers::PEER_CACHE_PORT)
}

/// The process identity, its renewal standing, and the renewal task that must live as long as the process.
pub async fn identity(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    let wall = Arc::clone(effects.wall());
    let monotonic = Arc::clone(effects.monotonic());
    let trust = Trust::from_pem(
        &std::fs::read(arguments.required("trust")?).map_err(io)?,
        Arc::new(rtdb_log::keeper::subject::LogkeeperSubjectCodec),
    )?;
    if let Some(url) = arguments.optional("identity-url") {
        return issued(url, trust, wall, monotonic).await;
    }
    let certificate = Certificate::from_pem(&std::fs::read(arguments.required("certificate")?).map_err(io)?)?;
    let key = NodeKey::from_pkcs8(&std::fs::read(arguments.required("private-key")?).map_err(io)?)?;
    let now = wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
    let identity = NodeIdentity::new(key, certificate, trust, now)?;
    Ok((identity.clone(), static_standing(identity, wall, monotonic), None))
}

#[cfg(feature = "aws")]
async fn issued(
    url: &str,
    trust: Trust,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    use rtdb_identity::{IdentityPort, Policy, Renewal};
    let port = rtdb_identity_aws::FunctionUrlPort::from_environment(url, trust.clone(), Arc::clone(&wall)).await?;
    let now = wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
    let identity = NodeIdentity::obtain(port.as_ref(), trust, now).await?;
    let renewal = Renewal::spawn(identity.clone(), port as Arc<dyn IdentityPort>, Policy::default(), wall, monotonic);
    Ok((identity, renewal.standing(), Some(renewal)))
}

#[cfg(not(feature = "aws"))]
async fn issued(
    _: &str,
    _: Trust,
    _: Arc<dyn WallClock>,
    _: Arc<dyn Monotonic>,
) -> Result<(NodeIdentity, watch::Receiver<Standing>, Option<rtdb_identity::Renewal>)> {
    Err(Anomaly::unsupported("rtdb.multi/identity", "This binary was built without the aws feature"))
}

/// A certificate that is never renewed still hands off before it expires: `Expiring` one lead before `not_after`, then
/// `Expired`.
fn static_standing(
    identity: NodeIdentity,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
) -> watch::Receiver<Standing> {
    let not_after_sys = identity.not_after();
    let not_before = WallTime::from_system_time(identity.not_before());
    let not_after = WallTime::from_system_time(not_after_sys);
    let lead = rtdb_identity::Policy::default().expiry_lead;
    let expiring_at = not_after.checked_sub(lead).unwrap_or(not_before).max(not_before);
    let standing = move |now: WallTime| {
        if now >= not_after { Standing::Expired }
        else if now >= expiring_at { Standing::Expiring { not_after: not_after_sys } }
        else { Standing::Serving { not_after: not_after_sys } }
    };
    let (sender, receiver) = watch::channel(standing(wall.now()));
    tokio::spawn(async move {
        loop {
            let now = wall.now();
            let next = if now < expiring_at { expiring_at } else if now < not_after { not_after } else { return };
            let capped = now.saturating_add(Duration::from_secs(60)).min(next);
            let deadline = deadline_tick(wall.as_ref(), monotonic.as_ref(), capped);
            monotonic.sleep_until(deadline).await;
            let current = standing(wall.now());
            sender.send_if_modified(|value| { let changed = *value != current; *value = current; changed });
            if sender.is_closed() { return; }
        }
    });
    receiver
}

/// The client-facing TLS configuration: the cell's public certificate, never the node identity.
fn client_tls(certificate: &str, private_key: &[u8]) -> Result<Arc<rustls::ServerConfig>> {
    let certificate = std::fs::read(certificate).map_err(io)?;
    Ok(Arc::new(crate::tls::pool_identity(&certificate, private_key)?))
}

pub async fn registers(spec: &str, monotonic: Arc<dyn rtdb_effects::Monotonic>) -> Result<Registers> {
    Ok(Registers::new(register_store(spec, monotonic).await?))
}

/// `--registers`: `file:PATH` (a directory, for development) or `s3://BUCKET[/PREFIX]` (conditional puts).
pub async fn register_store(spec: &str, monotonic: Arc<dyn rtdb_effects::Monotonic>) -> Result<Arc<dyn ObjectStore>> {
    if let Some(path) = spec.strip_prefix("file:") {
        return Ok(Arc::new(rtdb_store_fs::LocalStore::open(Path::new(path), monotonic)?));
    }
    if let Some(location) = spec.strip_prefix("s3://") {
        let (bucket, root) = location.split_once('/').unwrap_or((location, ""));
        return s3_register_store(bucket, root).await;
    }
    Err(usage(format!("{spec} is not a registers location: use file:PATH or s3://BUCKET/PREFIX")))
}

#[cfg(feature = "registers-s3")]
async fn s3_register_store(bucket: &str, root: &str) -> Result<Arc<dyn ObjectStore>> {
    use rtdb_blob::{CreateOutcome, ReplaceOutcome, StorageRoot};

    struct RegisterSpaceStore(rtdb_blob::RegisterSpace, rtdb_blob::ReadContextSource);

    #[async_trait::async_trait]
    impl rtdb_store::ObjectStore for RegisterSpaceStore {
        async fn head(&self, key: &rtdb_blob::ObjectKey) -> rtdb_blob::Result<rtdb_store::StoredObject> {
            let ctx = self.1.current();
            let Some((bytes, _)) = self.0.get_tagged(key, &ctx).await? else {
                return Err(rtdb_blob::Error::MissingObject(key.to_string()));
            };
            Ok(rtdb_store::StoredObject { key: key.clone(), size: bytes.len() as u64 })
        }
        async fn read_object(&self, key: &rtdb_blob::ObjectKey, _read: rtdb_store::ObjectRead<'_>) -> rtdb_blob::Result<bytes::Bytes> {
            let ctx = self.1.current();
            self.0.get_tagged(key, &ctx).await?.map(|(b, _)| b)
                .ok_or_else(|| rtdb_blob::Error::MissingObject(key.to_string()))
        }
        async fn get_tagged(&self, key: &rtdb_blob::ObjectKey) -> rtdb_blob::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
            let ctx = self.1.current();
            Ok(self.0.get_tagged(key, &ctx).await?.map(|(b, t)| (b, rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned)).unwrap_or_else(|| rtdb_store::Tag::content(&b)))))
        }
        async fn put_if(&self, key: &rtdb_blob::ObjectKey, bytes: bytes::Bytes, condition: rtdb_store::Condition, _: rtdb_store::UploadStaging<'_>) -> rtdb_blob::Result<rtdb_store::PutOutcome> {
            match condition {
                rtdb_store::Condition::Absent | rtdb_store::Condition::AbsentOrIdentical => {
                    match self.0.create(key, bytes.clone()).await? {
                        CreateOutcome::Created(t) => Ok(rtdb_store::PutOutcome::Applied(
                            rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned)).unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                        )),
                        CreateOutcome::Occupied => Ok(rtdb_store::PutOutcome::Conflict),
                    }
                }
                rtdb_store::Condition::Matches(tag) => {
                    let blob_tag = rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
                        .unwrap_or_else(|| rtdb_blob::Tag::new(""));
                    match self.0.replace(key, &blob_tag, bytes.clone()).await? {
                        ReplaceOutcome::Replaced(t) => Ok(rtdb_store::PutOutcome::Applied(
                            rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned)).unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                        )),
                        ReplaceOutcome::Conflict => Ok(rtdb_store::PutOutcome::Conflict),
                    }
                }
            }
        }
        async fn delete_tagged(&self, key: &rtdb_blob::ObjectKey, tag: &rtdb_store::Tag) -> rtdb_blob::Result<bool> {
            let blob_tag = rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
                .unwrap_or_else(|| rtdb_blob::Tag::new(""));
            self.0.delete_tagged(key, &blob_tag).await
        }
        async fn put_file(&self, key: &rtdb_blob::ObjectKey, source: &Path, _: rtdb_store::UploadStaging<'_>) -> rtdb_blob::Result<()> {
            let bytes = std::fs::read(source).map_err(|error| rtdb_blob::Error::io(source, error))?;
            let _ = self.0.create(key, bytes::Bytes::from(bytes)).await?;
            Ok(())
        }
        async fn list(&self, directory: Option<&rtdb_blob::ObjectKey>) -> rtdb_blob::Result<Vec<rtdb_store::StoredObject>> {
            let ctx = self.1.current();
            let entries = self.0.list_all(directory, &ctx).await?;
            Ok(entries.into_iter().map(|m| rtdb_store::StoredObject { key: m.key, size: m.size }).collect())
        }
        async fn delete(&self, key: &rtdb_blob::ObjectKey) -> rtdb_blob::Result<()> {
            let ctx = self.1.current();
            if let Some((_, tag)) = self.0.get_tagged(key, &ctx).await? {
                let _ = self.0.delete_tagged(key, &tag).await?;
            }
            Ok(())
        }
        fn bind_read_context(&self, source: &rtdb_blob::ReadContextSource) -> Option<Arc<dyn rtdb_store::ObjectStore>> {
            Some(Arc::new(RegisterSpaceStore(self.0.clone(), self.1.overlay(source))))
        }
    }

    let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
    let mut cfg = rtdb_s3::S3Config::new(bucket);
    cfg.region = aws.region().map(|r| r.as_ref().to_owned());
    cfg.endpoint = aws.endpoint_url().map(str::to_owned);
    let wall = Arc::clone(crate::host_effects::os_effects().wall());
    let creds = Arc::new(rtdb_cloud_identity::AwsDefaultChainSource::from_env_chain(wall).await?);
    let storage_root = if root.is_empty() { StorageRoot::root() } else { StorageRoot::parse(root)? };
    let opened = cfg.open(creds, rtdb_blob::IoRegion::new(), &storage_root).await?;
    Ok(Arc::new(RegisterSpaceStore(
        opened.registers,
        rtdb_blob::ReadContextSource::fixed(rtdb_blob::ReadContext::foreground()),
    )))
}

#[cfg(not(feature = "registers-s3"))]
async fn s3_register_store(_: &str, _: &str) -> Result<Arc<dyn ObjectStore>> {
    Err(Anomaly::unsupported("rtdb.multi/s3", "This binary was built without the s3 feature"))
}

/// The process's execution memory budget, from the configuration and `--memory-limit`.
pub fn execution_memory(configuration: &NodeConfiguration, allocation_limit_bytes: usize) -> Result<Arc<rtdb_budget::memory::MemoryBudget>> {
    Ok(rtdb_budget::memory::MemoryBudget::new(configuration.node_options(allocation_limit_bytes)?.execution_memory_bytes))
}

pub fn configuration(arguments: &Arguments, bind_flag: &str, wall: &dyn rtdb_effects::WallClock) -> Result<NodeConfiguration> {
    let yaml = std::fs::read_to_string(arguments.required("config")?).map_err(io)?;
    let now = wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
    if !arguments.present("local") { return NodeConfiguration::from_hosted_yaml(&yaml, now); }
    local_process_arguments(arguments, bind_flag)?;
    NodeConfiguration::from_local_multi_yaml(&yaml, now)
}

pub fn local_process_arguments(arguments: &Arguments, bind_flag: &str) -> Result<()> {
    if arguments.optional("local").is_some() {
        return Err(usage("--local takes no value".into()));
    }
    let file_registers = arguments.required("registers")?.strip_prefix("file:")
        .is_some_and(|path| !path.is_empty() && Path::new(path).is_absolute());
    if !file_registers || arguments.present("identity-url") {
        return Err(usage("--local requires absolute file registers and a pre-issued local identity".into()));
    }
    if !arguments.address(bind_flag)?.ip().is_loopback() || arguments.present("advertise-host")
    {
        return Err(usage("--local requires loopback addresses".into()));
    }
    Ok(())
}

pub fn seconds(arguments: &Arguments, name: &str, default: Duration) -> Result<Duration> {
    Ok(arguments.optional(name).map(|_| arguments.required_number(name).map(Duration::from_secs)).transpose()?.unwrap_or(default))
}

pub struct Arguments { flags: BTreeMap<String, Option<String>> }

impl Arguments {
    pub fn parse(command: &str, arguments: &[String]) -> Result<Self> {
        let own: &[&str] = match command {
            "help" | "--help" | "-h" => &[],
            "node" => &[
                "config", "cache", "peer", "advertise-host", "q-cell-ms", "quota-bytes",
                "max-record-bytes", "zone", "park-after", "member-ttl", "max-holdings", "activations",
                "drain-per-second", "no-local-compaction", "memory-limit", "peer-cache-port", "registers",
                "zones", "node-buckets", "witness-reuse-ms",
                "tls-certificate", "tls-private-key", "client-port", "local", "ready-file", "parent-stdin",
            ],
            "worker" => &["registers", "config", "listen", "advertise-host", "zone", "memory-limit", "cache", "peer-cache-port", "local"],
            "ingress" => &[
                "cell", "registers", "listen", "flight-listen", "node-client-port", "k", "max-connections",
                "max-connections-per-pool", "shutdown-grace",
            ],
            "control" => &["registers", "listen", "advertise-host", "local", "ready-file", "parent-stdin"],
            "admin" => &["control", "request"],
            "move" => &["node", "db-id", "to"],
            "drain" => &["node"],
            "source-credential" => &["config", "name", "credential-file", "local"],
            "due-signing-key" => &["registers", "config", "cell", "pool", "version", "local"],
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

    pub fn optional(&self, name: &str) -> Option<&str> { self.flags.get(name).and_then(|value| value.as_deref()) }
    pub fn required(&self, name: &str) -> Result<&str> { self.optional(name).ok_or_else(|| usage(format!("--{name} is required"))) }
    pub fn present(&self, name: &str) -> bool { self.flags.contains_key(name) }

    pub fn address(&self, name: &str) -> Result<SocketAddr> {
        self.required(name)?.parse().map_err(|_| usage(format!("--{name} must be HOST:PORT")))
    }

    pub fn required_number<T: std::str::FromStr>(&self, name: &str) -> Result<T> {
        self.required(name)?.parse().map_err(|_| usage(format!("--{name} must be a number")))
    }

    pub fn number<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T> {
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
    let node_buckets = arguments.number("node-buckets", defaults.node_buckets.get())?;
    Ok(Scale {
        node_buckets: NonZeroUsize::new(node_buckets).ok_or_else(|| usage("--node-buckets must be positive".into()))?,
        witness_reuse: Duration::from_millis(arguments.number("witness-reuse-ms", reuse_ms)?),
    })
}

/// `--zones`: the cell's keeper zones, comma-separated. A node always places on keeper hints, so it needs them.
fn keeper_zones(arguments: &Arguments) -> Result<Zones> {
    logkeeper_logs::keeper_zones(arguments.optional("zones").unwrap_or_default().split(',').map(str::to_owned))
}

pub fn usage(message: String) -> Anomaly { Anomaly::incorrect("rtdb.multi/usage", format!("{message}\n\n{HELP}")) }
pub fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/io", error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_storage_requires_file_registers_and_loopback_listeners() {
        fn check(options: &[&str]) -> Result<()> {
            let options: Vec<_> = options.iter().map(|value| (*value).to_owned()).collect();
            local_process_arguments(&Arguments::parse("node", &options)?, "peer")
        }

        assert!(check(&["--local", "--registers", "file:/tmp/registers", "--peer", "127.0.0.1:8000"]).is_ok());
        assert!(check(&["--local", "--registers", "s3://registers", "--peer", "127.0.0.1:8000"]).is_err());
        assert!(check(&["--local", "--registers", "file:/tmp/registers", "--peer", "0.0.0.0:8000"]).is_err());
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
            Scale { node_buckets: NonZeroUsize::new(2).unwrap(), witness_reuse: Duration::ZERO },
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

        assert_eq!(parsed(&["--zones", "use1-az2,use1-az1,use1-az4"]).unwrap().names().iter().map(|zone| zone.as_str()).collect::<Vec<_>>(), ["use1-az1", "use1-az2", "use1-az4"]);
        assert_eq!(parsed(&[]).unwrap_err().code, logkeeper_logs::NO_KEEPER_ZONES);
        assert_eq!(parsed(&["--zones"]).unwrap_err().code, logkeeper_logs::NO_KEEPER_ZONES, "a flag with no value");
        assert_eq!(parsed(&["--zones", "use1-az1,,use1-az2"]).unwrap_err().code, logkeeper_logs::NO_KEEPER_ZONES, "an unnamed zone");
    }
}
