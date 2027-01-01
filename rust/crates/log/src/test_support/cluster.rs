//! Passive in-process media for every pool in one cell and storage domain.

use std::{
    sync::{Arc, Mutex, Weak, atomic::{AtomicI64, Ordering}},
    time::Duration,
};

use bijection_effects::{Entropy, Monotonic, WallClock, WallTime};
use logkeeper::{ClusterId, KeeperId, KeeperSet, Log, LogBackend, LogConfig, NodePorts, ScopeId};
use logkeeper_contract::{EvidenceVerifier, NodeId, Role};
use logkeeper_testkit::{FaultRegisters, MemoryKeepers, MemorySegmentKeys, RegisterFaults};
use rtdb_domain::placement::Scope;
use uuid::Uuid;

use crate::{Adapter, SourceId, StorageRefusal, log_address};

#[derive(Debug)]
pub enum OpenError {
    Configuration(String),
    Refused(StorageRefusal),
}

pub enum Access {
    Reader,
    Writer,
}

/// The identity and runtime ports of one process.
pub struct MemoryNode {
    pub id: u128,
    pub key: [u8; 32],
    pub access: Access,
    pub monotonic: Arc<dyn Monotonic>,
    pub entropy: Arc<dyn Entropy>,
    pub wall: Arc<dyn WallClock>,
}

struct KeeperWall {
    keepers: MemoryKeepers,
    ahead: AtomicI64,
}

impl WallClock for KeeperWall {
    fn now(&self) -> WallTime {
        WallTime::from_micros(self.keepers.true_now_us().saturating_add(self.ahead.load(Ordering::SeqCst)))
    }
}

#[derive(Clone)]
pub struct MemoryCluster {
    pub(super) keepers: MemoryKeepers,
    heads: Arc<FaultRegisters>,
    keys: Arc<MemorySegmentKeys>,
    wall: Arc<KeeperWall>,
    cluster: ClusterId,
    domain: ScopeId,
    pub(super) config: LogConfig,
    /// Refresh live hosted clients on disk replacement without keeping processes alive.
    opened: Arc<Mutex<Vec<Weak<dyn LogBackend>>>>,
}

impl MemoryCluster {
    /// Spread the stores round-robin across three zones on the caller's Tokio clock.
    pub fn new(cell: &str, domain: &str, stores: u128, quiet: Duration, starts_at: i64) -> Result<Self, OpenError> {
        let cluster = ClusterId::new(cell).ok_or_else(|| OpenError::Configuration("The cell names no log cluster".into()))?;
        let domain = ScopeId::new(domain).ok_or_else(|| OpenError::Configuration("The storage domain names no log scope".into()))?;
        if stores < 3 { return Err(OpenError::Configuration("Each of the three zones needs a keeper".into())); }
        let quiet_ms = u64::try_from(quiet.as_millis()).map_err(|why| OpenError::Configuration(why.to_string()))?;
        let keepers = MemoryKeepers::at_wall_epoch(stores, 3, quiet_ms, starts_at)
            .in_cluster(cluster.clone()).map_err(OpenError::Configuration)?;
        let keys = Arc::new(MemorySegmentKeys::for_scope(domain.clone()));
        keepers.read_keys(keys.copies());
        let wall = Arc::new(KeeperWall { keepers: keepers.clone(), ahead: AtomicI64::new(0) });
        Ok(Self {
            keepers, heads: Arc::default(), keys, wall, cluster, domain, config: LogConfig::new(quiet), opened: Arc::default(),
        })
    }

    pub fn rolling_every(mut self, lifetime: Duration) -> Self {
        self.config.segment_lifetime = lifetime;
        self
    }

    pub fn admit(&self, scope: &Scope) -> Result<(), StorageRefusal> {
        if scope.cell.as_str() != self.cluster.as_str() || scope.pool.domain.as_str() != self.domain.as_str() {
            return Err(StorageRefusal::Unauthorized);
        }
        Ok(())
    }

    pub(super) fn client(&self, scope: &Scope, node: MemoryNode) -> Result<Log, OpenError> {
        self.admit(scope).map_err(OpenError::Refused)?;
        let group = log_address::group_id(&scope.pool);
        let role = match node.access {
            Access::Reader => Role::Reader(group.clone()),
            Access::Writer => Role::Writer(group.clone()),
        };
        Log::new(
            self.keepers.port_in(node.key, NodeId(node.id), self.cluster.clone(), role),
            self.heads.clone(), self.keys.clone(), KeeperSet::new(self.keepers.members()), self.cluster.clone(), group,
            self.config.clone(), self.identities(),
            NodePorts { monotonic: node.monotonic, entropy: node.entropy, wall: node.wall },
        ).map_err(OpenError::Configuration)
    }

    pub fn open(&self, scope: &Scope, node: MemoryNode) -> Result<Adapter, OpenError> {
        let mut opened = self.opened.lock().unwrap();
        let states_writer = matches!(node.access, Access::Writer);
        let client = self.client(scope, node)?;
        let reader = client.reader();
        let log = Adapter::certified(client, reader, scope, states_writer).map_err(OpenError::Refused)?;
        opened.retain(|client| client.strong_count() > 0);
        opened.push(log.port.downgrade());
        Ok(log)
    }

    pub fn identities(&self) -> Arc<dyn EvidenceVerifier> { self.keepers.identities() }

    pub fn wall(&self) -> Arc<dyn WallClock> { self.wall.clone() }

    pub fn now(&self) -> i64 { self.wall.now().as_micros() }

    /// Move every keeper and every node using the keeper wall forward together.
    pub fn set_time(&self, micros: i64) {
        let by = micros.checked_sub(self.now()).filter(|by| *by >= 0).expect("keeper time never runs backward");
        let ahead = self.wall.ahead.fetch_add(by, Ordering::SeqCst).saturating_add(by);
        for keeper in self.keepers() { self.skew(keeper, ahead); }
    }

    pub fn keepers(&self) -> Vec<SourceId> {
        self.keepers.members().iter().map(|member| SourceId(member.keeper.0)).collect()
    }

    pub fn holders(&self, db: Uuid) -> Vec<SourceId> {
        let log = log_address::log_id(db);
        let held: Vec<_> = self.keepers.all().into_iter()
            .filter(|(_, segment, _)| self.keepers.log_of(*segment) == Some(log)).collect();
        let newest = held.iter().map(|(_, _, state)| state.base).max();
        held.iter().filter(|(_, _, state)| Some(state.base) == newest).map(|(keeper, ..)| SourceId(keeper.0)).collect()
    }

    pub fn wal_len(&self, keeper: SourceId) -> usize { self.keepers.wal(KeeperId(keeper.0)).len() }
    pub fn stop(&self, keeper: SourceId) { self.keepers.stop(KeeperId(keeper.0)); }
    pub fn restart(&self, keeper: SourceId) { self.keepers.restart(KeeperId(keeper.0)); }
    pub fn crash(&self, keeper: SourceId) { self.keepers.crash(KeeperId(keeper.0)); }
    pub fn damage(&self, keeper: SourceId) { self.keepers.damage(KeeperId(keeper.0)); }

    pub fn replace_disk(&self, keeper: SourceId) {
        let mut opened = self.opened.lock().unwrap();
        self.keepers.replace_store(KeeperId(keeper.0));
        let updated = KeeperSet::new(self.keepers.members());
        opened.retain(|weak| {
            let Some(log) = weak.upgrade() else { return false };
            log.client().set_keepers(updated.clone());
            true
        });
    }

    pub fn delay(&self, keeper: SourceId, delay: Duration) { self.keepers.delay(KeeperId(keeper.0), delay); }
    pub fn hold_replies(&self, keeper: SourceId, delay: Duration) { self.keepers.delay_replies(KeeperId(keeper.0), delay); }
    pub fn cut(&self, key: [u8; 32], keeper: SourceId, cut: bool) { self.keepers.cut(key, KeeperId(keeper.0), cut); }
    pub fn skew(&self, keeper: SourceId, micros: i64) { self.keepers.skew(KeeperId(keeper.0), micros); }

    pub fn fault_heads(&self, busy: u32, ambiguous: u32) { self.heads.fault(RegisterFaults { busy, ambiguous }); }
    pub fn heal_heads(&self) { self.heads.heal(); }
    pub fn set_heads_down(&self, down: bool) { self.heads.set_down(down); }
    pub fn lose_head_replies(&self, writes: u32) { for _ in 0..writes { self.heads.lose_reply(); } }
    pub fn set_keys_down(&self, down: bool) { self.keys.set_down(down); }

    pub fn heal(&self) {
        for keeper in self.keepers() {
            self.delay(keeper, Duration::ZERO);
            self.hold_replies(keeper, Duration::ZERO);
        }
        self.heal_heads();
        self.set_keys_down(false);
    }
}
