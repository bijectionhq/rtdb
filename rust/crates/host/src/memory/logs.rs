//! The log of a memory cell: the Logkeeper testkit's keepers, head register and segment keys in this process.
//!
//! Every keeper reads the clock of the runtime that built the cluster, so a paused runtime also pauses the keepers.
//! Each process of the cell reaches them through its own [`ProcessLogs`], under the key of its own certificate.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use logkeeper::{ClusterId, GroupId, KeeperId, KeeperSet, Log, LogConfig, LogId, NodePorts, OwnerGroup, ScopeId};
use logkeeper_contract::{NodeId as LogNodeId, Role as LogRole};
use logkeeper_testkit::{FaultRegisters, MemoryKeepers, MemorySegmentKeys};
use rtdb_cell_custody::pools::Directory;
use rtdb_domain::placement::Scope;
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, cell_authority::EvidenceVerifier};
use rtdb_identity_records::pool_role::{self, Access};
use rtdb_log::{Adapter, RtdbLog, SourceId, StorageRefusal};
use rtdb_pool_feed::KeeperRoster;
use rtdb_value::error::{Anomaly, Result};

/// The keepers of a memory cell, spread round-robin across [`ZONES`] zones.
const KEEPERS: u128 = 6;
const ZONES: u128 = 3;

/// How long a writer is silent before the keepers let another one take its log.
const QUIET: Duration = Duration::from_secs(1);

fn media(error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::MEMORY_MEDIA, error.to_string()) }

/// One cell's log cluster, and the faults that a test puts on it. A keeper is named as the commit feed names it.
#[derive(Clone)]
pub struct LogCluster {
    keepers: MemoryKeepers,
    heads: Arc<FaultRegisters>,
    segment_keys: Arc<MemorySegmentKeys>,
    cluster: ClusterId,
    scope: ScopeId,
    /// How long a writer keeps one generation of its log. `None` is the backend's own bound.
    generation_lifetime: Option<Duration>,
    /// Opened log clients whose `KeeperSet` tracks replaced keeper stores.
    opened: Arc<parking_lot::Mutex<Vec<Log>>>,
}

impl LogCluster {
    /// The keepers of `cell` for the logs of the storage domain `domain`. Their clocks start now, at the wall time of `effects`.
    pub fn new(cell: &str, domain: &str, effects: &Effects) -> Result<Self> {
        let cluster = ClusterId::new(cell).ok_or_else(|| media("The cell names no log cluster"))?;
        let scope = ScopeId::new(domain).ok_or_else(|| media("The storage domain names no log scope"))?;
        let quiet_ms = u64::try_from(QUIET.as_millis()).map_err(media)?;
        let keepers = MemoryKeepers::at_wall_epoch(KEEPERS, ZONES, quiet_ms, effects.wall().now().as_micros())
            .in_cluster(cluster.clone()).map_err(media)?;
        let segment_keys = Arc::new(MemorySegmentKeys::for_scope(scope.clone()));
        keepers.read_keys(segment_keys.copies());
        Ok(Self { keepers, heads: Arc::default(), segment_keys, cluster, scope, generation_lifetime: None, opened: Arc::default() })
    }

    /// The same cluster, whose processes from here on roll each log that they write once a generation is `lifetime` old.
    pub fn rolling_every(self, lifetime: Duration) -> Self { Self { generation_lifetime: Some(lifetime), ..self } }

    /// The log clients of the process that `identity` certifies. Its certificate states whether it may write.
    pub fn process(&self, identity: &NodeIdentity, effects: &Effects) -> Result<ProcessLogs> {
        let access = pool_role::access(identity.role()).ok_or_else(|| StorageRefusal::Unauthorized.anomaly())?;
        Ok(ProcessLogs {
            cluster: self.clone(), identity: identity.clone(), access, effects: effects.clone(), clients: Default::default(),
        })
    }

    /// Judges the evidence that the writers and keepers of this cluster sign.
    pub fn identities(&self) -> Arc<dyn EvidenceVerifier> { self.keepers.identities() }

    /// Every keeper, whether or not it runs.
    pub fn keepers(&self) -> Vec<SourceId> {
        self.keepers.members().iter().map(|member| SourceId(member.keeper.0)).collect()
    }

    /// The keepers that hold the newest records of the log of `db`, stopped ones too.
    pub fn holders(&self, db: uuid::Uuid) -> Vec<SourceId> {
        let log = LogId(db.as_u128());
        let held: Vec<_> = self.keepers.all().into_iter()
            .filter(|(_, segment, _)| self.keepers.log_of(*segment) == Some(log)).collect();
        let newest = held.iter().map(|(_, _, state)| state.base).max();
        held.iter().filter(|(_, _, state)| Some(state.base) == newest).map(|(keeper, ..)| SourceId(keeper.0)).collect()
    }

    /// Stops `keeper`. It answers nothing and keeps its disk.
    pub fn stop(&self, keeper: SourceId) { self.keepers.stop(KeeperId(keeper.0)); }

    /// Starts `keeper` again from its disk.
    pub fn restart(&self, keeper: SourceId) { self.keepers.restart(KeeperId(keeper.0)); }

    /// Cuts the power of `keeper` and starts it again from what its disk had synced.
    pub fn crash(&self, keeper: SourceId) { self.keepers.crash(KeeperId(keeper.0)); }

    /// Damages one byte of the log of `keeper` at rest. The store refuses to open it, so the keeper stays down until
    /// [`Self::replace_disk`].
    pub fn damage(&self, keeper: SourceId) { self.keepers.damage(KeeperId(keeper.0)); }

    /// Starts `keeper` on an empty disk under a new store identity, and refreshes opened clients' keeper sets.
    pub fn replace_disk(&self, keeper: SourceId) {
        self.keepers.replace_store(KeeperId(keeper.0));
        let updated = KeeperSet::new(self.keepers.members());
        for client in self.opened.lock().iter() {
            client.set_keepers(updated.clone());
        }
    }

    /// Answers of `keeper` take `delay` longer. Zero ends the fault.
    pub fn delay(&self, keeper: SourceId, delay: Duration) { self.keepers.delay(KeeperId(keeper.0), delay); }

    /// `keeper` answers `delay` after it decided a request. A caller that gives up first does not learn that the keeper stored it.
    /// Zero ends the fault.
    pub fn hold_replies(&self, keeper: SourceId, delay: Duration) { self.keepers.delay_replies(KeeperId(keeper.0), delay); }

    /// Cuts the link between the process of `identity` and `keeper`, or heals it.
    pub fn cut(&self, identity: &NodeIdentity, keeper: SourceId, cut: bool) {
        self.keepers.cut(identity.key().digest(), KeeperId(keeper.0), cut);
    }

    /// Sets the wall clock of `keeper` off from true time by `micros`.
    pub fn skew(&self, keeper: SourceId, micros: i64) { self.keepers.skew(KeeperId(keeper.0), micros); }

    /// Puts the head register out of reach, or back in reach.
    pub fn set_heads_down(&self, down: bool) { self.heads.set_down(down); }

    /// The next `writes` of a head land without an answer.
    pub fn lose_head_replies(&self, writes: u32) { for _ in 0..writes { self.heads.lose_reply(); } }

    /// Puts the segment keys out of reach of every process and keeper, or back in reach.
    pub fn set_keys_down(&self, down: bool) { self.segment_keys.set_down(down); }

    /// Ends every slow answer, and every fault of the head register and of the segment keys. A stopped keeper stays down, a cut
    /// link stays cut and a clock stays off.
    pub fn heal(&self) {
        for keeper in self.keepers() {
            self.delay(keeper, Duration::ZERO);
            self.hold_replies(keeper, Duration::ZERO);
        }
        self.heads.heal();
        self.set_keys_down(false);
    }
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
    fn admit(&self, scope: &Scope) -> Result<()> {
        if scope.cell.as_str() != self.cluster.cluster.as_str() || scope.pool.domain.as_str() != self.cluster.scope.as_str() {
            return Err(StorageRefusal::Unauthorized.anomaly());
        }
        Ok(())
    }

    fn open(&self, scope: &Scope) -> Result<Arc<dyn RtdbLog>> {
        let LogCluster { keepers, heads, segment_keys, cluster, scope: domain, generation_lifetime, opened } = &self.cluster;
        let owner = OwnerGroup::new(scope.pool.name.as_str()).ok_or_else(|| StorageRefusal::Unauthorized.anomaly())?;
        let group = GroupId::new(domain.clone(), owner);
        let role = match self.access {
            Access::Writer => LogRole::Writer(group.clone()),
            Access::Reader => LogRole::Reader(group.clone()),
        };
        let mut config = LogConfig::new(QUIET);
        if let Some(lifetime) = generation_lifetime { config.segment_lifetime = *lifetime; }
        let node = LogNodeId(self.identity.node().as_uuid().as_u128());
        let client = Log::new(
            keepers.port_in(self.identity.key().digest(), node, cluster.clone(), role),
            heads.clone(), segment_keys.clone(), KeeperSet::new(keepers.members()), cluster.clone(), group,
            config, keepers.identities(),
            NodePorts {
                monotonic: self.effects.monotonic().clone(), entropy: self.effects.entropy().clone(),
                wall: self.effects.wall().clone(),
            },
        ).map_err(media)?;
        opened.lock().push(client.clone());
        Ok(Arc::new(Adapter::hosted(client, scope).map_err(StorageRefusal::anomaly)?))
    }
}

#[async_trait::async_trait]
impl Directory for ProcessLogs {
    async fn connect(&self, scope: &Scope) -> Result<Arc<dyn RtdbLog>> {
        self.admit(scope)?;
        let mut clients = self.clients.lock();
        if let Some(client) = clients.get(scope) { return Ok(client.clone()); }
        let client = self.open(scope)?;
        clients.insert(scope.clone(), client.clone());
        Ok(client)
    }

    async fn sources(&self, scope: &Scope) -> Result<KeeperRoster> {
        self.admit(scope)?;
        Ok(KeeperRoster { keepers: self.cluster.keepers(), complete: true })
    }
}
