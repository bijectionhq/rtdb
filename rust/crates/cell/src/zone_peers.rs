//! The control plane's side of the zone peer cache (storage `peer_cache`): which of the zone's nodes and workers
//! serve their disk caches, the identity each cache is ranked by, and the verified listener this process serves its
//! own cache on.
//!
//! The peer cache is a pure hint. A peer answers only from its own caches and every byte it returns is checked against
//! the object's published digests, so a stale roster, a wrong zone or a forged member record costs a slower read, never a
//! wrong one.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use rtdb_identity::Clock as _;
use rtdb_unit_store::peer_cache::{NodeId, ZonePeers};
use rtdb_store::directory::Pool;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use crate::membership::Membership;

/// The default `--peer-cache-port` of nodes and workers: after the peer listener (3001) and the jobs listener (3002).
pub const PEER_CACHE_PORT: u16 = 3003;

/// The file, inside the disk cache's directory, that keeps the cache's lifetime across restarts. The disk cache leaves
/// names it does not own alone.
const CACHE_LIFETIME: &str = ".rtdb-cache-id";

/// The peer cache's identity of a member whose cache lifetime (or, failing that, node id) is `id`.
///
/// `Uuid::as_u128` is big-endian, so `NodeId`'s order, its `{:032x}` form that `PeerFetch` ranks by, and the UUID's
/// own hyphenated text that `rank` breaks ties on all sort the same way.
pub fn peer_node(id: Uuid) -> NodeId { NodeId(id.as_u128()) }

/// The lifetime of the disk cache at `root`: the UUID kept next to its regions, or a new one kept there now.
///
/// The process's node id is its ECS task id, fixed by the issuance function, so it cannot outlive the task. This id
/// outlives the process whenever the cache directory does, and `rank` orders members by it, so a restart that keeps
/// its NVMe cache keeps its place in every placement and peer order. Call it only with the cache open: the cache's
/// exclusive lock on `root` keeps a second process from advertising the same id.
pub fn cache_lifetime(root: &Path) -> Result<Uuid> {
    let path = root.join(CACHE_LIFETIME);
    match std::fs::read_to_string(&path) {
        Ok(text) => match Uuid::try_parse(text.trim()) {
            Ok(id) => return Ok(id),
            Err(_) => tracing::warn!(path = %path.display(), "The disk cache's lifetime file is malformed; starting a new lifetime"),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io(error)),
    }
    let id = Uuid::new_v4();
    let staged = root.join(format!("{CACHE_LIFETIME}.tmp"));
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&staged).map_err(io)?;
        file.write_all(id.hyphenated().to_string().as_bytes()).map_err(io)?;
        file.sync_all().map_err(io)?;
    }
    std::fs::rename(&staged, &path).map_err(io)?;
    Ok(id)
}

/// The zone's peer-cache addresses from the pool's current membership version.
pub struct RosterPeers {
    clock: &'static dyn rtdb_budget::runtime::HostClock,
    membership: Arc<Membership>,
    pool: Pool,
    zone: String,
}

impl RosterPeers {
    pub fn new(membership: Arc<Membership>, pool: Pool, zone: String, clock: &'static dyn rtdb_budget::runtime::HostClock) -> Arc<Self> {
        Arc::new(Self { membership, pool, zone, clock })
    }
}

impl ZonePeers for RosterPeers {
    fn peers(&self) -> Vec<(NodeId, SocketAddr)> {
        self.membership.pool(&self.pool).map_or_else(Vec::new, |snapshot| {
            snapshot.cache_peers(&self.zone, self.clock.unix_millis())
        })
    }
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/peer-cache", error.to_string()) }
