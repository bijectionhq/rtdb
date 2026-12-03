//! Fresh reads at any node (IDEAL §0.3, §2.3): no lease, no read fence, no signed time.
//!
//! There is one reader rule, and [`FreshProbe::cut`] is it: a read answers only from a `Log::fresh` round sent after
//! it was invoked, from a quorum that is all unfenced and shows `commit ≥ target`. Concurrent reads of one database on
//! this node share rounds through the node's [`FreshProbes`], the writer's own residence included. A non-fresh read
//! answers at the node's local position and reports it. Read-your-writes passes the position a write returned as a
//! token: wait until local ≥ token, or go fresh.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_db::{FreshProbe, WeakFreshProbe};
use rtdb_directory::Db;
use rtdb_journal_logkeeper::log::{Log, Lsn};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use super::db_id;
use super::seam::Fut;

/// A node's local state of one database: how far it has applied, and a wait for more.
pub trait Local: Send + Sync {
    /// The highest position applied locally.
    fn applied(&self) -> Lsn;
    /// Resolves once `applied() ≥ at`, or with `false` after `within`.
    fn reach(&self, at: Lsn, within: Duration) -> Fut<'_, bool>;
}

/// The position a read answered at, and whether it is fresh. A non-fresh answer carries its cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Answered {
    pub at: Lsn,
    pub fresh: bool,
}

/// What a read asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    /// Whatever is local; the answer reports its cut.
    Local,
    /// At least the position a previous write returned (read-your-writes), else fresh.
    AtLeast(Lsn),
    /// Everything committed before the read began.
    Fresh,
}

/// Passive: the node's one probe per database, so that every fresh read of it on this node shares rounds. An entry
/// lives as long as a reader or residence holds its probe.
pub struct FreshProbes {
    log: Arc<dyn Log>,
    probes: Mutex<HashMap<Db, WeakFreshProbe>>,
}

impl FreshProbes {
    pub fn new(log: Arc<dyn Log>) -> Self { Self { log, probes: Mutex::default() } }

    /// `db`'s probe on this node.
    pub fn of(&self, db: Db) -> FreshProbe {
        let mut probes = self.probes.lock();
        if let Some(probe) = probes.get(&db).and_then(WeakFreshProbe::upgrade) {
            return probe;
        }
        probes.retain(|_, weak| weak.upgrade().is_some());
        let probe = FreshProbe::new(Arc::clone(&self.log), db_id(db));
        probes.insert(db, probe.downgrade());
        probe
    }
}

/// Decides the position a read at this node answers at.
pub async fn position(probe: &FreshProbe, local: &dyn Local, freshness: Freshness, within: Duration) -> Result<Answered> {
    match freshness {
        Freshness::Local => return Ok(Answered { at: local.applied(), fresh: false }),
        Freshness::AtLeast(token) => {
            if local.applied() >= token || local.reach(token, within).await? {
                return Ok(Answered { at: local.applied(), fresh: false });
            }
        }
        Freshness::Fresh => {}
    }
    fresh(probe, local, within).await
}

/// A fresh read: the cut of a round sent after this call, once local state covers it.
pub async fn fresh(probe: &FreshProbe, local: &dyn Local, within: Duration) -> Result<Answered> {
    let at = probe.cut().await?.position();
    if local.applied() >= at || local.reach(at, within).await? {
        return Ok(Answered { at: local.applied(), fresh: true });
    }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/read-behind",
        format!("{}: this node is behind the committed log; retry at the writer", Db(probe.db().0))))
}
