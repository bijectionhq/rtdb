use std::path::Path;

use rtdb_domain::names::NodeId;
use rtdb_value::error::{Anomaly, Code, Kind, Result, UnavailableKind};
use uuid::Uuid;

use super::{DiskCache, lifetime_step as step};

pub const PEER_CACHE: Code = Code::new("rtdb.multi/peer-cache", Kind::Unavailable(UnavailableKind::Unavailable));

impl DiskCache {
    /// Recover or publish this cache's placement identity while its directory lock is held.
    pub fn lifetime(&self, entropy: &dyn bijection_effects::Entropy) -> Result<NodeId> {
        cache_lifetime(&self.root, entropy)
    }
}

/// The file, inside the disk cache's directory, that keeps the cache's lifetime across restarts. The disk cache leaves
/// names it does not own alone.
const CACHE_LIFETIME: &str = ".rtdb-cache-id";

/// The lifetime of the disk cache at `root`: the UUID kept next to its regions, or a new one kept there now.
///
/// The process's node id is its ECS task id, fixed by the issuance function, so it cannot outlive the task. This id
/// outlives the process whenever the cache directory does, and `rank` orders members by it, so a restart that keeps
/// its NVMe cache keeps its place in every placement and peer order. Call it only with the cache open: the cache's
/// exclusive lock on `root` keeps a second process from advertising the same id.
fn cache_lifetime(root: &Path, entropy: &dyn bijection_effects::Entropy) -> Result<NodeId> {
    let path = root.join(CACHE_LIFETIME);
    match step::lifetime(read_lifetime(&path)?) {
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

fn read_lifetime(path: &Path) -> Result<Option<Option<NodeId>>> {
    Ok(match std::fs::read_to_string(path) {
        Ok(text) => {
            let parsed = step::decoded(Uuid::try_parse(text.trim()));
            Some(step::record_id(parsed.map(NodeId::new)))
        }
        Err(error) => {
            step::read_failure(error.kind() == std::io::ErrorKind::NotFound, error).map_err(io)?;
            None
        }
    })
}

/// Gives the id its name for good: the bytes are synced before the name points at them, and the name before an answer.
fn keep_lifetime(staged: &Path, path: &Path, id: NodeId) -> std::io::Result<()> {
    use std::io::Write;

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    let mut written = rtdb_blob::durable::SyncPolicy::Full.create(&options, staged, path)?;
    written.file().write_all(id.as_uuid().hyphenated().to_string().as_bytes())?;
    written.sync()?.publish()?.settle()
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::from_code(PEER_CACHE, error.to_string()) }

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
