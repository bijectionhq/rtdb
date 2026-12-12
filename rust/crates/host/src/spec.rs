//! What a process is, apart from the media it runs on (Pass O §2, §3.1): a [`ProcessSpec`] whose sealed [`Role`]
//! carries only that role's own sections (listeners, sizing, timing). It names no medium; [`Providers`](crate::providers::Providers)
//! is the only thing that differs between production and test.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::agent::AgentOptions;
use rtdb_cell::records::HistoryPolicy;
use rtdb_edge::ingress::IngressOptions;
use rtdb_log::CellLimits;
use rtdb_log::keeper::Scale;
use rtdb_store::register::Cell;

use crate::config::NodeConfiguration;

/// One process, as `assemble` builds it.
pub struct ProcessSpec {
    pub role: Role,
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
        match self {
            Self::Node(_) => "node",
            Self::Worker(_) => "worker",
            Self::Ingress(_) => "ingress",
            Self::Control(_) => "control",
            Self::Follower(_) => "follower",
        }
    }
}

/// Where a database's home runs relative to its shard writers (SHARD-v2 R4), chosen per node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ShardHome {
    /// Every shard writer of a database this node holds runs in this process, reaching home in process: no endpoint is
    /// built and the node's peer front serves no shard port. A database of one shard is always this.
    #[default]
    Local,
    /// Shard writers and followers on other nodes of the pool dial this node for the home of the databases it holds,
    /// over its peer front: the node serves `rtdb.shard.v1.ShardPort` for each database of more than one shard.
    Remote,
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
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    /// Where the node serves its disk cache to its zone; `None` keeps it out of the peer cache.
    pub peer_cache: Option<SocketAddr>,
    pub cache_dir: PathBuf,
    /// Whether this node's writers compact their own databases; off when the pool has workers.
    pub local_compaction: bool,
    pub agent: AgentOptions,
    pub history_policy: HistoryPolicy,
    pub pool_class: Option<rtdb_cell::pool_envelope::PoolClass>,
    /// The most nodes the node's pool scales to, published in its pool envelope; `None` bounds none.
    pub max_nodes: Option<std::num::NonZeroU32>,
    /// Reads per second per follower in this pool's capacity band.
    pub follower_read_target: Option<std::num::NonZeroU32>,
    /// Whether this node serves the home of its databases to shard writers on other nodes.
    pub shard_home: ShardHome,
}

/// A compaction worker's sections.
pub struct WorkerSections {
    /// The worker's engine settings (disk cache, peer cache, storage domain settings).
    pub configuration: NodeConfiguration,
    /// The worker's execution memory budget.
    pub memory: Arc<MemoryBudget>,
    /// Where the worker accepts verified job requests from its pool's nodes.
    pub listen: SocketAddr,
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    /// The worker's zone, advertised in its member record and used to scope its peer cache.
    pub zone: String,
    /// Where the worker serves its disk cache to its zone; `None` keeps it out of the peer cache.
    pub peer_cache: Option<SocketAddr>,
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

/// The cell's client listeners and shared connection budget.
pub struct IngressSections {
    /// The cell the edge routes into.
    pub cell: Cell,
    /// Splices pgwire to the pool named in SNI.
    pub pgwire: SocketAddr,
    /// Terminates TLS and routes each HTTP/2 RPC to its authorized pool.
    pub http2: Option<SocketAddr>,
    /// Connection limits, candidate count, route TTL and shutdown grace.
    pub options: IngressOptions,
}

/// The control process's sections: the admin API and `route/`.
pub struct ControlSections {
    /// Where the control process accepts verified operator and peer connections.
    pub listen: SocketAddr,
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    /// The home account whose admission is intrinsic, when the cell manages AWS member accounts.
    pub home_account: Option<rtdb_value::cell_account::AccountId>,
    /// The cell's assignment root, which the process registers as the cell's first root when the cell has published
    /// none; `None` for a cell whose deployment holds no assignment key.
    pub assignment_root: Option<rtdb_trust::access::AssignmentRoot>,
    /// The deployment's database declarations, commissioned before the process reports ready.
    pub genesis_databases: Vec<rtdb_cell::lifecycle::desk::GenesisDatabase>,
    /// The deployment's `domainStorage.legalErasureBound`: every database drop the process admits stamps its deadline
    /// with the bound in force at its admission (K11). The deployment states it; the process reads no default.
    pub legal_erasure_bound: Duration,
}
