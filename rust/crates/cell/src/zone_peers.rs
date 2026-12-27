//! The control plane's side of the zone peer cache (storage `peer_cache`): which of the zone's nodes and workers
//! serve their disk caches, the identity each cache is ranked by, and the verified listener this process serves its
//! own cache on.
//!
//! The peer cache is a pure hint. A peer answers only from its own caches and every byte it returns is checked against
//! the object's published digest or opened under its keys, so a stale roster, a wrong zone or a forged member record costs a
//! slower read, never a wrong one.

#[path = "zone_peers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_peers_step;
use zone_peers_step as step;

use std::path::Path;
use std::sync::Arc;

use rtdb_identity::{Certified, network_caps::MemberAddress};
use rtdb_read_tiers::{peer_cache::ZonePeers, peer_server::PeerRoster};
use rtdb_store::register::{Cell, Pool};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::NodeId};
use uuid::Uuid;

use rtdb_cell_membership::membership::Membership;

/// The file, inside the disk cache's directory, that keeps the cache's lifetime across restarts. The disk cache leaves
/// names it does not own alone.
const CACHE_LIFETIME: &str = ".rtdb-cache-id";

/// The lifetime of the disk cache at `root`: the UUID kept next to its regions, or a new one kept there now.
///
/// The process's node id is its ECS task id, fixed by the issuance function, so it cannot outlive the task. This id
/// outlives the process whenever the cache directory does, and `rank` orders members by it, so a restart that keeps
/// its NVMe cache keeps its place in every placement and peer order. Call it only with the cache open: the cache's
/// exclusive lock on `root` keeps a second process from advertising the same id.
pub fn cache_lifetime(root: &Path, entropy: &dyn logkeeper_effects::Entropy) -> Result<NodeId> {
    let path = root.join(CACHE_LIFETIME);
    let record = match std::fs::read_to_string(&path) {
        Ok(text) => {
            let parsed = step::decoded(Uuid::try_parse(text.trim()));
            Some(step::record_id(parsed.map(NodeId::new)))
        }
        Err(error) => {
            step::read_failure(error.kind() == std::io::ErrorKind::NotFound, error).map_err(io)?;
            None
        }
    };
    match step::lifetime(record) {
        step::Lifetime::Reuse(id) => return Ok(id),
        step::Lifetime::Replace => {
            tracing::warn!(path = %path.display(), "The disk cache's lifetime file is malformed; starting a new lifetime");
        }
        step::Lifetime::Create => {}
    }
    let bytes = rtdb_effects::entropy::uuid_from(entropy).map_err(|_| rtdb_value::errors::entropy_failed())?;
    let id = NodeId::new(Uuid::from_bytes(bytes))?;
    let staged = root.join(format!("{CACHE_LIFETIME}.tmp"));
    step::published(id, keep_lifetime(&staged, &path, id)).map_err(io)
}

/// Gives the id its name for good: the bytes are synced before the name points at them, and the name before an answer.
fn keep_lifetime(staged: &Path, path: &Path, id: NodeId) -> std::io::Result<()> {
    use std::io::Write;

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    let mut written = logkeeper_durable::Disk(logkeeper_durable::SyncPolicy::Full).create(&options, staged, path)?;
    written.file().write_all(id.as_uuid().hyphenated().to_string().as_bytes())?;
    written.sync()?.publish()?.settle().map(drop)
}

/// The zone's peer-cache addresses from the pool's current membership version.
pub struct RosterPeers {
    wall: Arc<dyn logkeeper_effects::WallClock>,
    membership: Arc<Membership>,
    cell: Cell,
    pool: Pool,
    zone: String,
}

impl RosterPeers {
    pub fn new(
        membership: Arc<Membership>, cell: Cell, pool: Pool, zone: String, wall: Arc<dyn logkeeper_effects::WallClock>,
    ) -> Arc<Self> {
        Arc::new(Self { membership, cell, pool, zone, wall })
    }
}

impl PeerRoster for RosterPeers {
    /// Whether the pool's current membership holds `peer` as a live writer or worker. Without a current view it holds nobody,
    /// so an asker reads the provider.
    fn admits(&self, peer: &Certified) -> bool {
        step::admitted(self.membership.pool(&self.pool).map(|view| {
            view.admits_member(&self.cell, &self.pool, peer, rtdb_cell_records::timing::wall_millis(self.wall.as_ref()))
        }))
    }

    fn route(&self, cache: NodeId) -> Option<MemberAddress> {
        step::routed(self.membership.pool(&self.pool).map(|view| {
            view.cache_route(&self.zone, cache, rtdb_cell_records::timing::wall_millis(self.wall.as_ref()))
        }))
    }
}

impl ZonePeers for RosterPeers {
    fn peers(&self) -> Vec<NodeId> {
        step::roster(self.membership.pool(&self.pool).map(|snapshot| {
            snapshot.cache_peers(&self.zone, rtdb_cell_records::timing::wall_millis(self.wall.as_ref()))
        }))
    }
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::from_code(rtdb_cell_records::errors::PEER_CACHE, error.to_string()) }

#[cfg(test)]
#[test]
fn cache_identity_draws_only_when_the_directory_has_no_valid_lifetime() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    let entropy = || DeterministicEffects::new(Seed(13), FaultPlan::empty()).unwrap().effects().entropy().clone();
    let source = entropy();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let id = cache_lifetime(first.path(), source.as_ref()).unwrap();
    assert_eq!(cache_lifetime(first.path(), source.as_ref()).unwrap(), id);
    let next = cache_lifetime(second.path(), source.as_ref()).unwrap();
    let replay = entropy();
    let draw = || Uuid::from_bytes(rtdb_effects::entropy::uuid_from(replay.as_ref()).unwrap());
    assert_eq!(id.as_uuid(), draw());
    assert_eq!(next.as_uuid(), draw());
    assert_ne!(id, next);
}
