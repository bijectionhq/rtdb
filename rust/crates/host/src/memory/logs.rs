//! The log of a memory cell: the Logkeeper testkit's keepers, head register and segment keys in this process.
//!
//! Every keeper reads the clock of the runtime that built the cluster, so a paused runtime also pauses the keepers.
//! Each process of the cell reaches them through its own [`ProcessLogs`], under the key of its own certificate.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use rtdb_cell_custody::pools::Directory;
use rtdb_domain::placement::Scope;
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, cell_authority::EvidenceVerifier};
use rtdb_identity_records::pool_role::{self, Access};
use rtdb_log::{RtdbLog, SourceId, StorageRefusal};
use rtdb_log::test_support::cluster::{Access as LogAccess, MemoryCluster, MemoryNode, OpenError};
use rtdb_pool_feed::KeeperRoster;
use rtdb_value::error::{Anomaly, Result};

/// The keepers of a memory cell, spread round-robin across three zones.
const KEEPERS: u128 = 6;

/// How long a writer is silent before the keepers let another one take its log.
const QUIET: Duration = Duration::from_secs(1);

fn open_error(error: OpenError) -> Anomaly {
    match error {
        OpenError::Configuration(message) => Anomaly::from_code(crate::errors::MEMORY_MEDIA, message),
        OpenError::Refused(why) => why.anomaly(),
    }
}

/// One cell's log cluster, and the faults that a test puts on it. A keeper is named as the commit feed names it.
#[derive(Clone)]
pub struct LogCluster {
    media: MemoryCluster,
}

impl LogCluster {
    pub fn new(cell: &str, domain: &str, effects: &Effects) -> Result<Self> {
        let media = MemoryCluster::new(cell, domain, KEEPERS, QUIET, effects.wall().now().as_micros()).map_err(open_error)?;
        Ok(Self { media })
    }

    /// The same cluster, whose new processes roll each log once a generation is `lifetime` old.
    pub fn rolling_every(self, lifetime: Duration) -> Self { Self { media: self.media.rolling_every(lifetime) } }

    /// The log clients of the process that `identity` certifies. Its certificate states whether it may write.
    pub fn process(&self, identity: &NodeIdentity, effects: &Effects) -> Result<ProcessLogs> {
        let access = pool_role::access(identity.role()).ok_or_else(|| StorageRefusal::Unauthorized.anomaly())?;
        Ok(ProcessLogs {
            cluster: self.clone(), identity: identity.clone(), access, effects: effects.clone(), clients: Default::default(),
        })
    }

    /// Judges the evidence that the writers and keepers of this cluster sign.
    pub fn identities(&self) -> Arc<dyn EvidenceVerifier> { self.media.identities() }

    /// Every keeper, whether or not it runs.
    pub fn keepers(&self) -> Vec<SourceId> { self.media.keepers() }

    /// The keepers that hold the newest records of the log of `db`, stopped ones too.
    pub fn holders(&self, db: uuid::Uuid) -> Vec<SourceId> { self.media.holders(db) }

    /// Stops `keeper`. It answers nothing and keeps its disk.
    pub fn stop(&self, keeper: SourceId) { self.media.stop(keeper); }

    /// Starts `keeper` again from its disk.
    pub fn restart(&self, keeper: SourceId) { self.media.restart(keeper); }

    /// Cuts the power of `keeper` and starts it again from what its disk had synced.
    pub fn crash(&self, keeper: SourceId) { self.media.crash(keeper); }

    /// Damages one byte of the log of `keeper` at rest. The store refuses to open it, so the keeper stays down until
    /// [`Self::replace_disk`].
    pub fn damage(&self, keeper: SourceId) { self.media.damage(keeper); }

    /// Starts `keeper` on an empty disk under a new store identity, and refreshes opened clients' keeper sets.
    pub fn replace_disk(&self, keeper: SourceId) { self.media.replace_disk(keeper); }

    /// Answers of `keeper` take `delay` longer. Zero ends the fault.
    pub fn delay(&self, keeper: SourceId, delay: Duration) { self.media.delay(keeper, delay); }

    /// `keeper` answers `delay` after it decided a request. A caller that gives up first does not learn that the keeper stored it.
    /// Zero ends the fault.
    pub fn hold_replies(&self, keeper: SourceId, delay: Duration) { self.media.hold_replies(keeper, delay); }

    /// Cuts the link between the process of `identity` and `keeper`, or heals it.
    pub fn cut(&self, identity: &NodeIdentity, keeper: SourceId, cut: bool) {
        self.media.cut(identity.key().digest(), keeper, cut);
    }

    /// Sets the wall clock of `keeper` off from true time by `micros`.
    pub fn skew(&self, keeper: SourceId, micros: i64) { self.media.skew(keeper, micros); }

    /// Puts the head register out of reach, or back in reach.
    pub fn set_heads_down(&self, down: bool) { self.media.set_heads_down(down); }

    /// The next `writes` of a head land without an answer.
    pub fn lose_head_replies(&self, writes: u32) { self.media.lose_head_replies(writes); }

    /// Puts the segment keys out of reach of every process and keeper, or back in reach.
    pub fn set_keys_down(&self, down: bool) { self.media.set_keys_down(down); }

    /// Ends every slow answer, and every fault of the head register and of the segment keys. A stopped keeper stays down, a cut
    /// link stays cut and a clock stays off.
    pub fn heal(&self) { self.media.heal(); }
}

/// The log clients of one process of a memory cell, one for each pool that it reads or writes.
pub struct ProcessLogs {
    cluster: LogCluster,
    identity: NodeIdentity,
    access: Access,
    effects: Effects,
    clients: parking_lot::Mutex<BTreeMap<Scope, Arc<dyn RtdbLog>>>,
}

impl ProcessLogs {
    fn open(&self, scope: &Scope) -> Result<Arc<dyn RtdbLog>> {
        let access = match self.access {
            Access::Writer => LogAccess::Writer,
            Access::Reader => LogAccess::Reader,
        };
        let node = MemoryNode {
            id: self.identity.node().as_uuid().as_u128(), key: self.identity.key().digest(), access,
            monotonic: self.effects.monotonic().clone(), entropy: self.effects.entropy().clone(), wall: self.effects.wall().clone(),
        };
        Ok(Arc::new(self.cluster.media.open(scope, node).map_err(open_error)?))
    }
}

#[async_trait::async_trait]
impl Directory for ProcessLogs {
    async fn connect(&self, scope: &Scope) -> Result<Arc<dyn RtdbLog>> {
        let mut clients = self.clients.lock();
        if let Some(client) = clients.get(scope) { return Ok(client.clone()); }
        let client = self.open(scope)?;
        clients.insert(scope.clone(), client.clone());
        Ok(client)
    }

    async fn sources(&self, scope: &Scope) -> Result<KeeperRoster> {
        self.cluster.media.admit(scope).map_err(StorageRefusal::anomaly)?;
        Ok(KeeperRoster { keepers: self.cluster.keepers(), complete: true })
    }
}
