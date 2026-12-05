use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use rtdb_log::{FreshProbe, PoolLog, WeakFreshProbe};
use rtdb_store::directory::Db;

/// Passive: the node's one probe per database, so that every fresh read of it on this node shares rounds. An entry
/// lives as long as a reader or writer holds its probe.
pub(crate) struct FreshProbes {
    log: PoolLog,
    probes: Mutex<HashMap<Db, WeakFreshProbe>>,
}

impl FreshProbes {
    pub(crate) fn new(log: PoolLog) -> Self { Self { log, probes: Mutex::default() } }

    /// `db`'s probe on this node.
    pub(crate) fn of(&self, db: Db) -> FreshProbe {
        let mut probes = self.probes.lock();
        if let Some(probe) = probes.get(&db).and_then(WeakFreshProbe::upgrade) {
            return probe;
        }
        probes.retain(|_, weak| weak.upgrade().is_some());
        let probe = FreshProbe::new(self.log.database(db.0));
        probes.insert(db, probe.downgrade());
        probe
    }
}
