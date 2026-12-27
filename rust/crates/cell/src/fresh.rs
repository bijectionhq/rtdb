#![allow(clippy::disallowed_types, reason = "Each database looks up its own probe. Retention only discards expired weak references and emits no ordered result.")]

use std::collections::HashMap;

use parking_lot::Mutex;
use rtdb_log::{FreshProbe, PoolLog, WeakFreshProbe};
use rtdb_store::register::Db;

#[path = "fresh_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fresh_step;

/// Passive: the node's one probe per database, so that every fresh read of it on this node shares rounds. An entry
/// lives as long as a reader or writer holds its probe.
pub(crate) struct FreshProbes {
    log: PoolLog,
    probes: Mutex<HashMap<Db, WeakFreshProbe>>,
}

impl FreshProbes {
    pub(crate) fn new(log: PoolLog) -> Self {
        let probes = HashMap::with_capacity(fresh_step::initial_capacity());
        Self { log, probes: Mutex::new(probes) }
    }

    /// `db`'s probe on this node.
    pub(crate) fn of(&self, db: Db) -> FreshProbe {
        let mut probes = self.probes.lock();
        let slot = fresh_step::lookup(probes.get(&db).map(WeakFreshProbe::upgrade));
        if let Some(probe) = fresh_step::reuse(slot) {
            return probe;
        }
        probes.retain(|_, weak| fresh_step::retained(fresh_step::upgraded(weak.upgrade())));
        let probe = FreshProbe::new(self.log.database(db.0));
        probes.insert(db, probe.downgrade());
        probe
    }
}
