//! What a process is, apart from the media it runs on (Pass O §2, §3.1): a [`ProcessSpec`] whose sealed [`Role`]
//! carries only that role's own sections (listeners, sizing, timing). It names no medium; [`Providers`](crate::providers::Providers)
//! is the only thing that differs between production and test.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::agent::AgentOptions;
use rtdb_cell_registers::records::HistoryPolicy;
use rtdb_cell_ingress::ingress::IngressOptions;
pub(crate) use rtdb_cell_ingress::ingress::IngressTopology;
use rtdb_log::CellLimits;
use rtdb_log::keeper::Scale;
use rtdb_store::register::Cell;

use crate::config::NodeConfiguration;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod listener_step;

/// One process, as `assemble` builds it.
pub struct ProcessSpec {
    pub role: Role,
    /// The process's single optional public HTTP probe listener.
    pub probe: Option<SocketAddr>,
}

/// A process's role and its own sections.
pub enum Role {
    Node(NodeSections),
    Worker(WorkerSections),
    Ingress(IngressSections),
    Control(ControlSections),
    Follower(FollowerSections),
}

impl Role {
    /// The role's name in diagnostics.
    pub fn name(&self) -> &'static str {
        use crate::providers::providers_step;

        match self {
            Self::Node(_) => providers_step::node_name(),
            Self::Worker(_) => providers_step::worker_name(),
            Self::Ingress(_) => providers_step::ingress_name(),
            Self::Control(_) => providers_step::control_name(),
            Self::Follower(_) => providers_step::follower_name(),
        }
    }
}

/// The loopback-only plaintext listener a `Deployment::Local` node serves its developer clients on, beside its client
/// front. Every address it holds is loopback, so it can never face a network.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalListener {
    pgwire: Option<SocketAddr>,
    grpc: Option<SocketAddr>,
    pub(crate) grpc_topology: IngressTopology,
}

impl LocalListener {
    /// - Errors: `rtdb.host/invalid-node-config` for an address that is not loopback, or when neither protocol is named.
    pub fn new(pgwire: Option<SocketAddr>, grpc: Option<SocketAddr>) -> rtdb_value::error::Result<Self> {
        use listener_step::Judged;
        let stated = |address: SocketAddr| (address, address.ip().to_canonical().is_loopback());
        match listener_step::judge(pgwire.map(stated), grpc.map(stated)) {
            Judged::Unnamed => Err(rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_NODE_CONFIG,
                "A local listener names pgwire, grpc or both")),
            Judged::Foreign(address) => Err(rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_NODE_CONFIG,
                format!("A local listener binds only loopback addresses, not {address}"))),
            Judged::Loopback => Ok(Self { pgwire, grpc, grpc_topology: IngressTopology::Shared }),
        }
    }

    /// Keep each local HTTP/2 session on its accepting reactor.
    pub(crate) fn with_grpc_topology(mut self, topology: IngressTopology) -> Self {
        self.grpc_topology = topology;
        self
    }

    /// Where developer clients reach the node's pgwire service in plaintext.
    pub fn pgwire(&self) -> Option<SocketAddr> { self.pgwire }

    /// Where developer clients reach the node's gRPC services, Flight SQL among them, in plaintext.
    pub fn grpc(&self) -> Option<SocketAddr> { self.grpc }
}

/// A node's sections.
pub struct NodeSections {
    /// The serving engine's and storage domain's settings.
    pub configuration: NodeConfiguration,
    /// The node's allocation limit, its `--memory-limit`.
    pub allocation_limit_bytes: usize,
    /// The node's execution memory, shared by the serving engine and the storage domain's databases.
    pub memory: Arc<MemoryBudget>,
    /// The cell's log limits; `limits.quiet_ms()` is the keepers' own `q`.
    pub limits: CellLimits,
    /// The log tier's sizing.
    pub scale: Scale,
    /// Where the node accepts verified peers.
    pub peer: SocketAddr,
    /// Where the node accepts client TLS from the edge.
    pub client: SocketAddr,
    /// The developer listener of a `Deployment::Local` node; no other deployment carries one.
    pub local: Option<LocalListener>,
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    pub cache_dir: PathBuf,
    /// Whether this node's writers compact their own databases; off when the pool has workers.
    pub local_compaction: bool,
    /// How long a requested shutdown waits for the node to release its writers.
    pub drain_within: Duration,
    pub agent: AgentOptions,
    pub history_policy: HistoryPolicy,
    pub pool_class: Option<rtdb_cell_registers::pool_class::PoolClass>,
    /// The most nodes the node's pool scales to, published in its pool envelope; `None` bounds none.
    pub max_nodes: Option<std::num::NonZeroU32>,
    /// Reads per second per follower in this pool's capacity band.
    pub follower_read_target: Option<std::num::NonZeroU32>,
}

/// A compaction worker's sections.
pub struct WorkerSections {
    /// The worker's engine settings (disk cache, peer cache, storage domain settings).
    pub configuration: NodeConfiguration,
    /// The worker's execution memory budget.
    pub memory: Arc<MemoryBudget>,
    /// The worker's peer listener: its pool's nodes dispatch jobs to it, and its zone reads its peer cache from it.
    pub peer: SocketAddr,
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    /// The worker's zone, advertised in its member record and used to scope its peer cache.
    pub zone: String,
    /// How long the worker's member record stays fresh before expiry.
    pub member_ttl: Duration,
}

/// A read follower's sections: it serves the pool reads its pool's nodes relay to it, from databases it follows and
/// never writes.
pub struct FollowerSections {
    /// The serving engine's and storage domain's settings.
    pub configuration: NodeConfiguration,
    /// The follower's allocation limit.
    pub allocation_limit_bytes: usize,
    /// The follower's execution memory, shared by the serving engine and its followed databases.
    pub memory: Arc<MemoryBudget>,
    /// The cell's log limits; `limits.quiet_ms()` is the keepers' own `q`.
    pub limits: CellLimits,
    /// The log tier's sizing.
    pub scale: Scale,
    /// Where the follower accepts its pool's nodes' relayed reads.
    pub peer: SocketAddr,
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    /// The follower's zone, advertised in its member record.
    pub zone: String,
    pub cache_dir: PathBuf,
    /// How long the follower's member record stays fresh before expiry.
    pub member_ttl: Duration,
    /// How many databases the follower follows at once, the least recently read dropped first.
    pub max_followed: usize,
}

/// The cell's client listener and shared connection budget.
pub struct IngressSections {
    /// The cell the edge routes into.
    pub cell: Cell,
    /// One TLS port for spliced pgwire and routed HTTP/2.
    pub listen: SocketAddr,
    /// Connection limits, candidate count, route TTL and shutdown grace.
    pub options: IngressOptions,
}

/// The control process's sections: the admin API and `route/`.
pub struct ControlSections {
    /// Where the control process accepts verified peer connections.
    pub peer: SocketAddr,
    /// Where named operators connect with mutual TLS.
    pub operator: SocketAddr,
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    /// The home account whose admission is intrinsic, when the cell manages AWS member accounts.
    pub home_account: Option<rtdb_domain::cell_account::AccountId>,
    /// The cell's assignment root, which the process registers as the cell's first root when the cell has published
    /// none; `None` for a cell whose deployment holds no assignment key.
    pub assignment_root: Option<rtdb_trust::access::AssignmentRoot>,
    /// The deployment's database declarations, commissioned before the process reports ready.
    pub genesis_databases: Vec<rtdb_cell::lifecycle::desk::GenesisDatabase>,
    /// The deployment's resolved X-7 keeper clock uncertainty policy floor (`deployment.keepers.clockBounds`),
    /// enforced by Control before advancing receipt watermarks or birth floors.
    pub clock_bounds: rtdb_domain::lapse::ClockBounds,
    /// The deployment's `domainStorage.legalErasureBound`: every database drop the process admits stamps its deadline
    /// with the bound in force at its admission (K11). The deployment states it; the process reads no default.
    pub legal_erasure_bound: Duration,
    /// The cell's configured access policy, whose realm-scoped digest the process records as the cell's latest
    /// configured policy revision after the assignment-root genesis. Every node enforcing a different policy refuses
    /// configured-grant access.
    pub configured_access: rtdb_auth::AuthConfig,
    /// Where the process sends its metrics. It keeps none without a module.
    pub modules: Vec<rtdb_telemetry::settings::ModuleSettings>,
}
