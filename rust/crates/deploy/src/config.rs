//! The one configuration document (Pass O §2, §3.3): `Config { deployment, process }`, YAML with no unknown field.
//!
//! The deployment names the real media ([`Deployment`]) and the cloud nodes' CloudWatch destination.
//! The process names the role and its settings, including the `engine` mapping decoded by
//! `NodeConfiguration::from_engine`.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
#[cfg(test)]
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use rtdb_cell::agent::{AgentOptions, admission::AdmissionOptions};
use rtdb_cell::lifecycle::desk::GenesisDatabase;
use rtdb_cell_ingress::ingress::IngressOptions;
use rtdb_telemetry::settings::ModuleSettings;
use rtdb_host::config::NodeConfiguration;
#[cfg(test)]
use serde_yaml::Value as Yaml;
use rtdb_host::spec::{ControlSections, FollowerSections, IngressSections, NodeSections, ProcessSpec, Role, WorkerSections};
use rtdb_log::CellLimits;
use rtdb_log::keeper::Scale;
use rtdb_store::register::Cell;
use rtdb_trust::access::AssignmentRoot;
use rtdb_value::error::{Anomaly, Result};

use crate::deployment::{Deployment, KeeperBounds};
use crate::secret::Environment;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod config_step;
use config_step::{CombinedStand, LocalStand, PgwireStand, chosen};

use rtdb_deploy_config::{
    Config, ControlProcess, Fields, FollowerProcess, IngressProcess, LocalProcess, NodeProcess, Pgwire,
    Process, WorkerProcess, secret::{visit_authn, visit_engine_secrets},
};

#[derive(Clone, Debug, PartialEq)]
pub struct Runtime;

impl Fields for Runtime {
    type Deployment = Deployment;
    type PoolClass = rtdb_cell_registers::pool_class::PoolClass;
    type AccountId = rtdb_domain::cell_account::AccountId;
    type AssignmentRoot = AssignmentRoot;
    type GenesisDatabase = GenesisDatabase;
}

/// A document after provider settings, network constraints and secrets have been checked.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedConfig {
    pub deployment: Deployment,
    pub process: Process<Runtime>,
}

impl ResolvedConfig {
    /// Decodes and checks a document against an empty environment map (no `SecretRef::Env` lookups succeed).
    pub fn decode(text: &str) -> Result<Self> {
        Self::decode_with_environment(text, &Environment::empty())
    }

    /// Decodes and checks a document, resolving [`SecretRef`](rtdb_deploy_config::secret::SecretRef) values on secret engine fields
    /// against `environment` and refusing environment references everywhere else (Pass O §3.3, N18).
    pub fn decode_with_environment(text: &str, environment: &Environment) -> Result<Self> {
        let Config { deployment, process } = Config::<Runtime>::parse(text)
            .map_err(|error| invalid(format!("Invalid configuration: {error}")))?;
        let mut config = Self { deployment, process };
        if let Deployment::Cloud(cloud) = &mut config.deployment {
            cloud.aws = rtdb_identity_aws::network::AwsSettings::decode(|name| environment.get(name).map(str::to_owned))?;
        }
        config.deployment.validate()?;
        config.process.validate_network(config.is_local())?;
        match &mut config.process {
            Process::Node(node) => visit_engine_secrets(&mut node.engine, environment)?,
            Process::Worker(worker) => visit_engine_secrets(&mut worker.engine, environment)?,
            Process::Follower(follower) => visit_engine_secrets(&mut follower.engine, environment)?,
            Process::Control(control) => control.resolve_secrets(environment)?,
            Process::Local(local) => {
                local.control.resolve_secrets(environment)?;
                visit_engine_secrets(&mut local.node.engine, environment)?;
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

trait NetworkConfig {
    fn probe(&self) -> Result<Option<SocketAddr>>;
    fn validate_network(&self, local: bool) -> Result<()>;
}

impl NetworkConfig for Process<Runtime> {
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

pub trait LocalSpec {
    fn validate_listeners(&self, local: bool) -> Result<()>;
    fn probe_address(&self) -> Result<Option<SocketAddr>>;
    fn specs(&self, deployment: &Deployment, wall: SystemTime) -> Result<(ProcessSpec, ProcessSpec)>;
}

impl LocalSpec for LocalProcess<Runtime> {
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
    fn specs(&self, deployment: &Deployment, wall: SystemTime) -> Result<(ProcessSpec, ProcessSpec)> {
        if !matches!(deployment, Deployment::Local(_)) {
            return Err(invalid("process.local requires deployment.local"));
        }
        let mut node = self.node.spec(deployment, wall)?;
        node.probe = self.probe_address()?;
        Ok((self.control.spec(deployment)?, node))
    }
}

pub(crate) trait NodeSpec {
    fn scale(&self) -> Result<Scale>;
    fn settle_pgwire(&self, configuration: &mut NodeConfiguration) -> Result<()>;
    fn local_listener(&self, local: bool) -> Result<Option<rtdb_host::spec::LocalListener>>;
    fn agent(&self, memory: u64, job_every: Duration) -> AgentOptions;
    fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec>;
}

impl NodeSpec for NodeProcess<Runtime> {
    /// The keepers' sizing this node reads hints at.
    fn scale(&self) -> Result<Scale> {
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
    fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec> {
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
                .with_clock_bounds(clock_bounds).with_operator_key(deployment.keepers().resolved_operator_key()?),
            scale: self.scale()?,
            peer,
            client: SocketAddr::new(peer.ip(), chosen(self.client_port, NODE_CLIENT_PORT)),
            local: local_listener,
            advertise_host: self.advertise_host.clone(),
            cache_dir: self.cache.clone(),
            local_compaction: self.local_compaction,
            drain_within: chosen(config_step::short_drain(local).map(Duration::from_secs), rtdb_host::process::DRAIN_WITHIN),
            agent,
            history_policy: rtdb_cell_registers::records::HistoryPolicy::default(),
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

pub(crate) trait FollowerSpec {
    fn scale(&self) -> Result<Scale>;
    fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec>;
}

impl FollowerSpec for FollowerProcess {
    /// The keepers' sizing this follower reads hints at.
    fn scale(&self) -> Result<Scale> {
        let defaults = Scale::default();
        Ok(Scale {
            node_buckets: chosen(positive("nodeBuckets", self.node_buckets)?, defaults.node_buckets),
            pipeline_depth: defaults.pipeline_depth,
            burst_capacity: defaults.burst_capacity,
        })
    }

    /// The follower's process spec, under `deployment`'s keepers. It writes nothing, so its log limits bound no quota
    /// of its own.
    fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec> {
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
                .with_clock_bounds(clock_bounds).with_operator_key(deployment.keepers().resolved_operator_key()?),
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

pub(crate) trait WorkerSpec {
    fn configuration(&self, wall: SystemTime) -> Result<NodeConfiguration>;
    fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec>;
}

impl WorkerSpec for WorkerProcess {
    /// The worker's engine settings, with its disk cache.
    fn configuration(&self, wall: SystemTime) -> Result<NodeConfiguration> {
        let mut configuration = NodeConfiguration::from_engine(self.engine.clone(), wall)?;
        if config_step::takes_cache(configuration.disk_cache.is_some(), self.cache.is_some()) && let Some(path) = &self.cache {
            configuration.disk_cache = Some(rtdb_host::config::DiskCacheSettings {
                path: path.clone(), maximum_bytes: Some(WORKER_CACHE_BYTES), maximum_ratio: 0.5,
            });
        }
        Ok(configuration)
    }

    /// The worker's process spec.
    fn spec(&self, deployment: &Deployment, wall: SystemTime) -> Result<ProcessSpec> {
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

pub(crate) trait IngressSpec {
    fn options(&self) -> IngressOptions;
    fn spec(&self) -> ProcessSpec;
}

impl IngressSpec for IngressProcess {
    fn options(&self) -> IngressOptions {
        let defaults = IngressOptions::default();
        IngressOptions {
            topology: self.ingress_workers.map_or(defaults.topology, rtdb_cell_ingress::ingress::IngressTopology::ThreadPerCore),
            k: chosen(self.k, defaults.k),
            maximum_connections: chosen(self.max_connections, defaults.maximum_connections),
            maximum_connections_per_pool: chosen(self.max_connections_per_pool, defaults.maximum_connections_per_pool),
            shutdown_grace: chosen(self.shutdown_grace_secs.map(Duration::from_secs), defaults.shutdown_grace),
            ..defaults
        }
    }

    /// The edge's process spec.
    fn spec(&self) -> ProcessSpec {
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

trait ControlSpec {
    fn validate_listeners(&self, local: bool) -> Result<()>;
    fn resolve_secrets(&mut self, environment: &Environment) -> Result<()>;
    fn spec(&self, deployment: &Deployment) -> Result<ProcessSpec>;
}

impl ControlSpec for ControlProcess<Runtime> {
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
            visit_authn(access, environment)?;
        }
        visit_engine_secrets(&mut self.engine, environment)
    }

    /// The control process's spec.
    fn spec(&self, deployment: &Deployment) -> Result<ProcessSpec> {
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
