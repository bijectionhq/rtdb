//! The one configuration document (Pass O §2, §3.3): `Config { deployment, process }`, YAML with no unknown field.
//!
//! The deployment names the real media ([`Deployment`]) and the cloud nodes' CloudWatch destination.
//! The process names the role and its settings, including the `engine` mapping decoded by
//! `NodeConfiguration::from_engine`.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use rtdb_cell::agent::{AgentOptions, admission::AdmissionOptions};
use rtdb_cell::lifecycle::desk::GenesisDatabase;
use rtdb_cell::edge::ingress::IngressOptions;
use rtdb_telemetry::settings::ModuleSettings;
use rtdb_host::config::NodeConfiguration;
use rtdb_host::config::yaml::Yaml;
use rtdb_host::spec::{ControlSections, FollowerSections, IngressSections, NodeSections, ProcessSpec, Role, WorkerSections};
use rtdb_log::CellLimits;
use rtdb_log::keeper::Scale;
use rtdb_store::register::Cell;
use rtdb_trust::access::AssignmentRoot;
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;

use crate::deployment::{CertificateFiles, Deployment};
use crate::secret::{Environment, resolve_authn, resolve_engine_secrets};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod config_step;
use config_step::{CombinedStand, LocalStand, PgwireStand, chosen};

/// The document a process runs from.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub deployment: Deployment,
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub process: Process,
}

/// The process a document runs, and its own sections.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Process {
    Node(NodeProcess),
    Worker(WorkerProcess),
    Follower(FollowerProcess),
    Ingress(IngressProcess),
    Control(ControlProcess),
    Local(LocalProcess),
}

/// One local process running Control and a node under separate identities.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LocalProcess {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// Control's certificate under the deployment's trust anchors. The deployment's identity belongs to the node.
    pub control_identity: CertificateFiles,
    pub control: ControlProcess,
    pub node: NodeProcess,
}

/// A node: the agent, the relay and the serving engine.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeProcess {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// Where the node accepts verified peers.
    pub peer: SocketAddr,
    /// The address peers use when the peer listener binds on all interfaces.
    #[serde(default)]
    pub advertise_host: Option<String>,
    /// The port the node's client front terminates client TLS on, on the peer listener's IP; `NODE_CLIENT_PORT` when
    /// absent. The node advertises the address it bound in its member record, and the edge dials exactly that.
    #[serde(default)]
    pub client_port: Option<u16>,
    /// The node's zone; the agent's default when absent.
    #[serde(default)]
    pub zone: Option<String>,
    /// The node's disk cache directory.
    pub cache: PathBuf,
    /// Bounds on per-database retained bytes and on one record's size.
    pub quota_bytes: u64,
    pub max_record_bytes: usize,
    /// The class used by hosted database placement. Standalone pools can omit it.
    #[serde(default)]
    pub pool_class: Option<rtdb_cell_records::pool_class::PoolClass>,
    /// The most nodes the node's pool scales to (its pool root's node service maximum), published in the pool's
    /// envelope; absent in a cell that bounds none.
    #[serde(default)]
    pub max_nodes: Option<std::num::NonZeroU32>,
    /// The pool class's reads per second per follower.
    #[serde(default)]
    pub follower_read_target: Option<std::num::NonZeroU32>,
    /// Whether the node serves pgwire.
    #[serde(default)]
    pub pgwire: Pgwire,
    /// A local deployment node's loopback developer listener; refused in any other deployment.
    #[serde(default)]
    pub local: Option<LocalListener>,
    /// How many hint leaves the node reads per keeper zone; Logkeeper's default when absent.
    #[serde(default)]
    pub node_buckets: Option<usize>,
    /// How many appends each of the node's writers keeps in flight (Logkeeper API-v1 §5.4), from 1 to 1024;
    /// Logkeeper's default (16) when absent.
    #[serde(default)]
    pub pipeline_depth: Option<usize>,
    /// How many writes a single-owner writer can hold in a burst. Defaults to 64.
    #[serde(default)]
    pub burst_capacity: Option<usize>,
    #[serde(default)]
    pub member_ttl_secs: Option<u64>,
    #[serde(default)]
    pub max_holdings: Option<usize>,
    #[serde(default)]
    pub activations: Option<usize>,
    #[serde(default)]
    pub drain_per_second: Option<u32>,
    /// Whether this node's writers compact their own databases; off when the pool has workers.
    #[serde(default = "enabled")]
    pub local_compaction: bool,
    /// The node's allocation limit; unbounded when absent.
    #[serde(default)]
    pub memory_limit_bytes: Option<usize>,
    /// The serving engine's settings.
    #[serde(default)]
    pub engine: Yaml,
}

/// Whether a node serves pgwire (wave 46 P4: pgwire is optional, and off for a pool reached only by typed gRPC).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Pgwire {
    /// The node runs its pgwire service, under the engine's `pgwire` settings, and its client front accepts ALPN
    /// `postgresql`.
    #[default]
    Served,
    /// The node runs no pgwire service, and its engine names no `pgwire` section.
    Off,
}

/// `process.node.local`: the plaintext loopback addresses a local deployment's node serves developer clients on,
/// beside its client front.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LocalListener {
    /// Where the node serves pgwire; requires `pgwire: served`.
    #[serde(default)]
    pub pgwire: Option<SocketAddr>,
    /// Where the node serves its gRPC services, Flight SQL among them unless the engine unmounts it.
    #[serde(default)]
    pub grpc: Option<SocketAddr>,
}

/// A worker: compaction jobs from its pool's nodes.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerProcess {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// The worker's peer listener: its pool's nodes dispatch jobs to it, and its zone reads its peer cache from it.
    pub peer: SocketAddr,
    #[serde(default)]
    pub advertise_host: Option<String>,
    #[serde(default)]
    pub zone: Option<String>,
    /// The worker's disk cache, when the engine settings name none.
    #[serde(default)]
    pub cache: Option<PathBuf>,
    #[serde(default)]
    pub memory_limit_bytes: Option<usize>,
    #[serde(default)]
    pub engine: Yaml,
}

/// A read follower: it serves the pool reads its pool's nodes relay to it, and writes no database.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FollowerProcess {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// Where the follower accepts its pool's nodes' relayed reads.
    pub peer: SocketAddr,
    /// The address peers use when the peer listener binds on all interfaces.
    #[serde(default)]
    pub advertise_host: Option<String>,
    /// The follower's zone; the agent's default when absent.
    #[serde(default)]
    pub zone: Option<String>,
    /// The follower's disk cache directory.
    pub cache: PathBuf,
    /// How many hint leaves the follower reads per keeper zone; Logkeeper's default when absent.
    #[serde(default)]
    pub node_buckets: Option<usize>,
    #[serde(default)]
    pub member_ttl_secs: Option<u64>,
    /// How many databases the follower follows at once; sized from its memory when absent.
    #[serde(default)]
    pub max_followed: Option<usize>,
    /// The follower's allocation limit; unbounded when absent.
    #[serde(default)]
    pub memory_limit_bytes: Option<usize>,
    /// The serving engine's settings.
    #[serde(default)]
    pub engine: Yaml,
}

/// The cell's single TLS listener for spliced pgwire and routed HTTP/2.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IngressProcess {
    /// Dedicated TCP reactors. Omit to use the process runtime.
    #[serde(default)]
    pub ingress_workers: Option<std::num::NonZeroUsize>,
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    /// The cell the edge routes into.
    pub cell: String,
    pub listen: SocketAddr,
    /// CA anchors for pool grants in HTTP/2 client certificates. Defaults to the cell's CA anchors.
    #[serde(default)]
    pub client_ca_pem: Option<String>,
    #[serde(default)]
    pub k: Option<usize>,
    #[serde(default)]
    pub max_connections: Option<usize>,
    #[serde(default)]
    pub max_connections_per_pool: Option<usize>,
    /// How long the edge lets its clients finish when it stops. With 9 seconds for the rest it has to fit the stop limit of the
    /// container, which is 30 seconds in the Terraform module.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
}

/// The control process: the admin API and `route/`.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ControlProcess {
    /// Optional address for this process's public HTTP probes.
    #[serde(default)]
    pub probe: Option<SocketAddr>,
    pub peer: SocketAddr,
    pub operator: SocketAddr,
    #[serde(default)]
    pub home_account: Option<rtdb_domain::cell_account::AccountId>,
    #[serde(default)]
    pub advertise_host: Option<String>,
    /// The public half of the cell's KMS assignment key, base64 DER SubjectPublicKeyInfo, which the process registers
    /// as the cell's first grant root when the cell has published none (round 28 items 6 and 8). Absent for a cell
    /// with no assignment key.
    #[serde(default)]
    pub assignment_root: Option<AssignmentRoot>,
    #[serde(default)]
    pub genesis_databases: Vec<GenesisDatabase>,
    /// `domainStorage.legalErasureBound` as an ISO-8601 duration, the same text the deployment gives every node: the
    /// bound every database drop the control process admits states its deadline under (K11). Required, with no
    /// default, so a cell never inherits a legal bound silently: a control process without it refuses to start.
    pub legal_erasure_bound: String,
    /// The cell's configured access policy in the exact shape of the node engine `authn` section, whose digest the
    /// control process records as the cell's configured policy revision. A node whose own `authn` grants differ refuses
    /// every configured-grant access. Omission is the default engine `authn`, which configures no account.
    #[serde(default)]
    pub configured_access: Option<Yaml>,
    /// Only `modules`, in the shape of the node engine's: where the process sends its metrics.
    #[serde(default)]
    pub engine: Yaml,
}

fn enabled() -> bool { true }


impl Config {
    /// Decodes and checks a document against an empty environment map (no `SecretRef::Env` lookups succeed).
    pub fn decode(text: &str) -> Result<Self> {
        Self::decode_with_environment(text, &Environment::empty())
    }

    /// Decodes and checks a document, resolving [`SecretRef`](crate::secret::SecretRef) values on secret engine fields
    /// against `environment` and refusing environment references everywhere else (Pass O §3.3, N18).
    pub fn decode_with_environment(text: &str, environment: &Environment) -> Result<Self> {
        let mut config: Self = serde_yaml::from_str(text).map_err(|error| invalid(format!("Invalid configuration: {error}")))?;
        if let Deployment::Cloud(cloud) = &mut config.deployment {
            cloud.aws = rtdb_identity_aws::network::AwsSettings::decode(|name| environment.get(name).map(str::to_owned))?;
        }
        config.deployment.validate()?;
        config.process.validate_network(config.is_local())?;
        match &mut config.process {
            Process::Node(node) => resolve_engine_secrets(&mut node.engine, environment)?,
            Process::Worker(worker) => resolve_engine_secrets(&mut worker.engine, environment)?,
            Process::Follower(follower) => resolve_engine_secrets(&mut follower.engine, environment)?,
            Process::Control(control) => control.resolve_secrets(environment)?,
            Process::Local(local) => {
                local.control.resolve_secrets(environment)?;
                resolve_engine_secrets(&mut local.node.engine, environment)?;
            }
            Process::Ingress(_) => {}
        }
        Ok(config)
    }

    /// Whether the document runs on one machine's disk.
    pub fn is_local(&self) -> bool { matches!(self.deployment, Deployment::Local(_)) }

    /// The spec for a single host role. A combined local process supplies two specs through `LocalProcess::specs`.
    pub fn spec(&self, wall: SystemTime) -> Result<ProcessSpec> {
        match &self.process {
            Process::Node(node) => node.spec(&self.deployment, wall),
            Process::Worker(worker) => worker.spec(&self.deployment, wall),
            Process::Follower(follower) => follower.spec(&self.deployment, wall),
            Process::Ingress(ingress) => Ok(ingress.spec()),
            Process::Control(control) => control.spec(&self.deployment),
            Process::Local(_) => Err(invalid("process.local has both a control spec and a node spec")),
        }
    }
}

impl Process {
    fn probe(&self) -> Result<Option<SocketAddr>> {
        Ok(match self {
            Self::Node(node) => node.probe,
            Self::Worker(worker) => worker.probe,
            Self::Follower(follower) => follower.probe,
            Self::Ingress(ingress) => ingress.probe,
            Self::Control(control) => control.probe,
            Self::Local(process) => process.probe_address()?,
        })
    }

    fn validate_network(&self, local: bool) -> Result<()> {
        if let Some(address) = self.probe()? {
            validate_listener(address, None, local)?;
        }
        match self {
            Self::Node(node) => validate_listener(node.peer, node.advertise_host.as_deref(), local),
            Self::Worker(worker) => validate_listener(worker.peer, worker.advertise_host.as_deref(), local),
            Self::Follower(follower) => validate_listener(follower.peer, follower.advertise_host.as_deref(), local),
            Self::Control(control) => control.validate_listeners(local),
            Self::Ingress(ingress) => validate_listener(ingress.listen, None, local),
            Self::Local(process) => process.validate_listeners(local),
        }
    }
}

fn validate_listener(listen: SocketAddr, advertise_host: Option<&str>, local: bool) -> Result<()> {
    rtdb_domain::member_endpoint::require_member_address(listen)?;
    if !config_step::may_listen(local, listen.ip().is_loopback()) {
        return Err(invalid("A local cell's processes listen on IPv6 loopback addresses"));
    }
    if let Some(host) = advertise_host && let Ok(ip) = host.parse() {
        rtdb_domain::member_endpoint::require_member_address(SocketAddr::new(ip, listen.port()))?;
    }
    if !config_step::may_advertise(local, advertise_host.is_some()) {
        return Err(invalid("A local cell's processes advertise their IPv6 loopback address"));
    }
    Ok(())
}

/// The count that the document sets, which is positive. `None` leaves it to the default.
fn positive(name: &str, count: Option<usize>) -> Result<Option<NonZeroUsize>> {
    if config_step::names_zero(count) {
        return Err(invalid(format!("{name} must be positive")));
    }
    Ok(count.and_then(NonZeroUsize::new))
}

impl LocalProcess {
    fn validate_listeners(&self, local: bool) -> Result<()> {
        let identity = &self.control_identity;
        match config_step::combined(local, identity.certificate.is_absolute(), identity.private_key.is_absolute()) {
            CombinedStand::Remote => return Err(invalid("process.local requires deployment.local")),
            CombinedStand::RelativeIdentity =>
                return Err(invalid("process.local.controlIdentity requires absolute certificate and privateKey paths")),
            CombinedStand::Stands => {}
        }
        self.control.validate_listeners(local)?;
        validate_listener(self.node.peer, self.node.advertise_host.as_deref(), local)
    }

    fn probe_address(&self) -> Result<Option<SocketAddr>> {
        if config_step::part_names_probe(self.node.probe.is_some(), self.control.probe.is_some()) {
            return Err(invalid("A combined local process names its probe only at process.local.probe"));
        }
        Ok(self.probe)
    }

    /// The Control and Node specs, in that order.
    pub fn specs(&self, deployment: &Deployment, wall: SystemTime) -> Result<(ProcessSpec, ProcessSpec)> {
        if !matches!(deployment, Deployment::Local(_)) {
            return Err(invalid("process.local requires deployment.local"));
        }
        let mut node = self.node.spec(deployment, wall)?;
        node.probe = self.probe_address()?;
        Ok((self.control.spec(deployment)?, node))
    }
}

impl NodeProcess {
    /// The keepers' sizing this node reads hints at.
    pub fn scale(&self) -> Result<Scale> {
        let defaults = Scale::default();
        let node_buckets = positive("nodeBuckets", self.node_buckets)?;
        let pipeline_depth = positive("pipelineDepth", self.pipeline_depth)?;
        let burst_capacity = positive("burstCapacity", self.burst_capacity)?;
        Ok(Scale {
            node_buckets: chosen(node_buckets, defaults.node_buckets),
            pipeline_depth: pipeline_depth.or(defaults.pipeline_depth),
            burst_capacity: chosen(burst_capacity, defaults.burst_capacity),
        })
    }

    /// Refuses engine settings for a pgwire service that is off, and drops the default ones then.
    fn settle_pgwire(&self, configuration: &mut NodeConfiguration) -> Result<()> {
        match config_step::pgwire_stand(self.pgwire == Pgwire::Served, self.engine.get("pgwire").is_some()) {
            PgwireStand::Served => {}
            PgwireStand::Contradicted => return Err(invalid("A node with pgwire off names no engine pgwire section")),
            PgwireStand::Off => configuration.pgwire = None,
        }
        Ok(())
    }

    fn local_listener(&self, local: bool) -> Result<Option<rtdb_host::spec::LocalListener>> {
        let pgwire = self.local.and_then(|listener| listener.pgwire);
        let grpc = self.local.and_then(|listener| listener.grpc);
        match config_step::local_stand(self.local.is_some(), local, pgwire.is_some(), self.pgwire == Pgwire::Served) {
            LocalStand::Absent => Ok(None),
            LocalStand::Foreign => Err(invalid("Only a local deployment's node serves a local listener")),
            LocalStand::WithoutPgwire => Err(invalid("A local listener serves pgwire only for a node with pgwire served")),
            LocalStand::Served => rtdb_host::spec::LocalListener::new(pgwire, grpc).map(Some),
        }
    }

    /// The agent's settings, for a node with `memory` bytes to serve from.
    fn agent(&self, memory: u64, job_every: Duration) -> AgentOptions {
        let defaults = AgentOptions::default();
        let admission = AdmissionOptions::for_memory(memory);
        AgentOptions {
            zone: chosen(self.zone.clone(), defaults.zone.clone()),
            admission: AdmissionOptions {
                max_activations: chosen(self.activations, admission.max_activations),
                max_open: chosen(self.max_holdings, admission.max_open),
                ..admission
            },
            member_ttl: chosen(self.member_ttl_secs.map(Duration::from_secs), defaults.member_ttl),
            drain_per_second: chosen(self.drain_per_second, defaults.drain_per_second),
            job_every,
            ..defaults
        }
    }

    /// The node's process spec, under `deployment`'s keepers.
    pub fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec> {
        let local = matches!(deployment, Deployment::Local(_));
        let mut configuration = NodeConfiguration::from_engine(self.engine.clone(), wall)?;
        self.settle_pgwire(&mut configuration)?;
        let local_listener = self.local_listener(local)?;
        configure_metrics(&mut configuration, deployment);
        let allocation_limit_bytes = chosen(self.memory_limit_bytes, usize::MAX);
        let memory = configuration.execution_memory(allocation_limit_bytes)?;
        let agent = self.agent(memory.limit_bytes() as u64, configuration.domain_storage.job_interval);
        let clock_bounds = deployment.keepers().resolved_clock_bounds()?;
        let peer = self.peer;
        Ok(ProcessSpec { probe: self.probe, role: Role::Node(NodeSections {
            configuration, allocation_limit_bytes, memory,
            limits: CellLimits::from_quiet_ms(deployment.keepers().quiet_ms, self.quota_bytes, self.max_record_bytes)
                .with_clock_bounds(clock_bounds),
            scale: self.scale()?,
            peer,
            client: SocketAddr::new(peer.ip(), chosen(self.client_port, NODE_CLIENT_PORT)),
            local: local_listener,
            advertise_host: self.advertise_host.clone(),
            cache_dir: self.cache.clone(),
            local_compaction: self.local_compaction,
            drain_within: chosen(config_step::short_drain(local).map(Duration::from_secs), rtdb_host::process::DRAIN_WITHIN),
            agent,
            history_policy: rtdb_cell_records::records::HistoryPolicy::default(),
            pool_class: self.pool_class.clone(),
            max_nodes: self.max_nodes,
            follower_read_target: self.follower_read_target,
        }) })
    }
}

fn configure_metrics(configuration: &mut NodeConfiguration, deployment: &Deployment) {
    if let Deployment::Cloud(cloud) = deployment {
        configuration.modules.push(ModuleSettings::CloudWatch {
            namespace: cloud.metrics.namespace.as_str().to_owned(),
        });
    }
}

impl FollowerProcess {
    /// The keepers' sizing this follower reads hints at.
    pub fn scale(&self) -> Result<Scale> {
        let defaults = Scale::default();
        Ok(Scale {
            node_buckets: chosen(positive("nodeBuckets", self.node_buckets)?, defaults.node_buckets),
            pipeline_depth: defaults.pipeline_depth,
            burst_capacity: defaults.burst_capacity,
        })
    }

    /// The follower's process spec, under `deployment`'s keepers. It writes nothing, so its log limits bound no quota
    /// of its own.
    pub fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec> {
        let mut configuration = NodeConfiguration::from_engine(self.engine.clone(), wall)?;
        configure_metrics(&mut configuration, deployment);
        let allocation_limit_bytes = chosen(self.memory_limit_bytes, usize::MAX);
        let memory = configuration.execution_memory(allocation_limit_bytes)?;
        let defaults = AgentOptions::default();
        let admission = AdmissionOptions::for_memory(memory.limit_bytes() as u64);
        let clock_bounds = deployment.keepers().resolved_clock_bounds()?;
        Ok(ProcessSpec { probe: self.probe, role: Role::Follower(FollowerSections {
            configuration, allocation_limit_bytes, memory,
            limits: CellLimits::from_quiet_ms(deployment.keepers().quiet_ms, 0, 0)
                .with_clock_bounds(clock_bounds),
            scale: self.scale()?,
            peer: self.peer,
            advertise_host: self.advertise_host.clone(),
            zone: chosen(self.zone.clone(), defaults.zone.clone()),
            cache_dir: self.cache.clone(),
            member_ttl: chosen(self.member_ttl_secs.map(Duration::from_secs), defaults.member_ttl),
            max_followed: chosen(self.max_followed, admission.max_followed),
        }) })
    }
}

impl WorkerProcess {
    /// The worker's engine settings, with its disk cache.
    pub fn configuration(&self, wall: SystemTime) -> Result<NodeConfiguration> {
        let mut configuration = NodeConfiguration::from_engine(self.engine.clone(), wall)?;
        if config_step::takes_cache(configuration.disk_cache.is_some(), self.cache.is_some()) && let Some(path) = &self.cache {
            configuration.disk_cache = Some(rtdb_host::config::DiskCacheSettings {
                path: path.clone(), maximum_bytes: Some(WORKER_CACHE_BYTES), maximum_ratio: 0.5,
            });
        }
        Ok(configuration)
    }

    /// The worker's process spec.
    pub fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec> {
        let mut configuration = self.configuration(wall)?;
        configure_metrics(&mut configuration, deployment);
        let memory = configuration.execution_memory(chosen(self.memory_limit_bytes, usize::MAX))?;
        let zone = chosen(self.zone.clone(), "local".to_owned());
        Ok(ProcessSpec {
            probe: self.probe,
            role: Role::Worker(WorkerSections {
                configuration,
                memory,
                peer: self.peer,
                advertise_host: self.advertise_host.clone(),
                zone,
                member_ttl: AgentOptions::default().member_ttl,
            }),
        })
    }
}

/// A worker's disk cache when the document gives only its path.
pub const WORKER_CACHE_BYTES: u64 = 1 << 30;

/// The node client front's port when `clientPort` is absent, so network rules can name it; the edge never assumes it.
pub const NODE_CLIENT_PORT: u16 = 6432;

impl IngressProcess {
    pub fn options(&self) -> IngressOptions {
        let defaults = IngressOptions::default();
        IngressOptions {
            topology: self.ingress_workers.map_or(defaults.topology, rtdb_cell::edge::ingress::IngressTopology::ThreadPerCore),
            k: chosen(self.k, defaults.k),
            maximum_connections: chosen(self.max_connections, defaults.maximum_connections),
            maximum_connections_per_pool: chosen(self.max_connections_per_pool, defaults.maximum_connections_per_pool),
            shutdown_grace: chosen(self.shutdown_grace_secs.map(Duration::from_secs), defaults.shutdown_grace),
            ..defaults
        }
    }

    /// The edge's process spec.
    pub fn spec(&self) -> ProcessSpec {
        ProcessSpec {
            probe: self.probe,
            role: Role::Ingress(IngressSections {
                cell: Cell::new(&self.cell),
                listen: self.listen,
                options: self.options(),
            }),
        }
    }
}

impl ControlProcess {
    fn validate_listeners(&self, local: bool) -> Result<()> {
        validate_listener(self.peer, self.advertise_host.as_deref(), local)?;
        validate_listener(self.operator, None, local)?;
        if config_step::collide(self.peer.port(), self.peer == self.operator) {
            return Err(invalid("Control requires distinct peer and operator listeners"));
        }
        Ok(())
    }

    fn resolve_secrets(&mut self, environment: &Environment) -> Result<()> {
        if let Some(access) = &mut self.configured_access {
            resolve_authn(access, environment)?;
        }
        resolve_engine_secrets(&mut self.engine, environment)
    }

    /// The control process's spec.
    pub fn spec(&self, deployment: &Deployment) -> Result<ProcessSpec> {
        let legal_erasure_bound = rtdb_host::config::parse_duration(&self.legal_erasure_bound)
            .map_err(|error| invalid(format!("Invalid control legalErasureBound: {}", error.message.unwrap_or_default())))?;
        if legal_erasure_bound.is_zero() {
            return Err(invalid("The control legalErasureBound must be positive"));
        }
        let clock_bounds = deployment.keepers().resolved_clock_bounds()?;
        Ok(ProcessSpec {
            probe: self.probe,
            role: Role::Control(ControlSections {
                peer: self.peer, operator: self.operator,
                advertise_host: self.advertise_host.clone(),
                home_account: self.home_account.clone(),
                assignment_root: self.assignment_root.clone(),
                genesis_databases: self.genesis_databases.clone(),
                clock_bounds,
                legal_erasure_bound,
                modules: rtdb_host::config::control_modules(self.engine.clone())?,
                configured_access: rtdb_host::config::configured_access(self.configured_access.clone())?,
            }),
        })
    }
}

pub(crate) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CONFIG, message)
}

#[cfg(test)]
pub(crate) mod tests;
