//! What a process is, apart from the media it runs on (Pass O §2, §3.1): a [`ProcessSpec`] whose sealed [`Role`]
//! carries only that role's own sections (listeners, sizing, timing). It names no medium; [`Providers`](crate::providers::Providers)
//! is the only thing that differs between production and test.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::agent::AgentOptions;
use rtdb_cell::records::HistoryPolicy;
use rtdb_log::CellLimits;
use rtdb_log::keeper::Scale;

use crate::config::NodeConfiguration;

/// One process, as `assemble` builds it.
pub struct ProcessSpec {
    pub role: Role,
}

/// A process's role and its own sections.
///
/// The worker, ingress and control roles still start through `worker::run_worker`, `process::run_ingress` and the
/// binary's control path; each becomes a variant here as its assembly moves under `assemble`.
pub enum Role {
    Node(NodeSections),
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
}
