//! The log of one cell in this process: real keepers, a head register and the segment keys, for tests.
//!
//! Every pool of the cell has its logs on the same keepers. Node `n` calls them under the key `[n; 32]`.

use std::{sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use bijection_effects::{WallClock, WallTime};
use logkeeper::{ClusterId, GroupId, KeeperSet, Log, LogConfig, NodePorts, OwnerGroup, ScopeId};
use logkeeper_contract::{EvidenceVerifier, NodeId as LogNodeId};
use logkeeper_testkit::{FaultRegisters, MemoryKeepers, MemorySegmentKeys};
use rtdb_domain::placement::Scope;
use rtdb_effects::Effects;
use rtdb_log::{Adapter, RtdbLog};

/// How long a writer is silent before the keepers let another one take its log.
const QUIET: Duration = Duration::from_millis(100);

/// The wall clock of the cell. The keepers read it, and every node dates its segments by it.
struct KeeperWall {
    keepers: MemoryKeepers,
    /// How far a test moved the clocks past the time that went by, in microseconds.
    ahead: AtomicI64,
}

impl WallClock for KeeperWall {
    fn now(&self) -> WallTime {
        WallTime::from_micros(self.keepers.true_now_us().saturating_add(self.ahead.load(Ordering::SeqCst)))
    }
}

/// Passive: the keepers of one cell and what its nodes share with them.
#[derive(Clone)]
pub struct CellKeepers {
    keepers: MemoryKeepers,
    identities: Arc<dyn EvidenceVerifier>,
    /// The registers of the heads. A test loses their answers here, or puts them out of reach.
    pub heads: Arc<FaultRegisters>,
    keys: Arc<MemorySegmentKeys>,
    wall: Arc<KeeperWall>,
    effects: Effects,
    cluster: ClusterId,
    domain: ScopeId,
}

impl CellKeepers {
    /// The keepers of the cell and the storage domain of `scope`, whose clocks read `starts_at` microseconds now. A clock near
    /// the epoch gives no time, because its lower bound would lie before it.
    pub fn new(scope: &Scope, starts_at: i64, effects: Effects) -> Self {
        let cluster = ClusterId::new(scope.cell.as_str()).expect("a cell names a cluster");
        let domain = ScopeId::new(scope.pool.domain.as_str()).expect("a storage domain names a scope");
        let quiet_ms = u64::try_from(QUIET.as_millis()).expect("the silence is short");
        let keepers = MemoryKeepers::at_wall_epoch(3, 3, quiet_ms, starts_at).in_cluster(cluster.clone()).expect("the keepers start");
        let keys = Arc::new(MemorySegmentKeys::for_scope(domain.clone()));
        keepers.read_keys(keys.copies());
        let wall = Arc::new(KeeperWall { keepers: keepers.clone(), ahead: AtomicI64::new(0) });
        let identities = keepers.identities();
        Self { keepers, identities, heads: Arc::default(), keys, wall, effects, cluster, domain }
    }

    /// The keepers themselves. A test stops one here, or cuts it off.
    pub fn keepers(&self) -> &MemoryKeepers { &self.keepers }

    /// Who certifies the writers and the keepers of the cell.
    pub fn identities(&self) -> &dyn EvidenceVerifier { self.identities.as_ref() }

    /// [`Self::identities`], for a reader that keeps them.
    pub fn shared_identities(&self) -> Arc<dyn EvidenceVerifier> { Arc::clone(&self.identities) }

    /// A new process of `node` over the logs of the pool of `scope`.
    pub fn log(&self, node: u8, scope: &Scope) -> Arc<dyn RtdbLog> {
        let owner = OwnerGroup::new(scope.pool.name.as_str()).expect("a pool names an owner group");
        let group = GroupId::new(self.domain.clone(), owner);
        let client = Log::new(
            self.keepers.port([node; 32], LogNodeId(u128::from(node)), self.cluster.clone(), group.clone()),
            self.heads.clone(), self.keys.clone(), KeeperSet::new(self.keepers.members()), self.cluster.clone(), group,
            LogConfig::new(QUIET), Arc::clone(&self.identities),
            NodePorts {
                monotonic: Arc::clone(self.effects.monotonic()), entropy: Arc::clone(self.effects.entropy()), wall: self.wall.clone(),
            },
        ).expect("a valid log configuration");
        Arc::new(Adapter::hosted(client, scope).expect("the client is of this scope"))
    }

    /// What the clock of every keeper reads now, in microseconds.
    pub fn now(&self) -> i64 { self.wall.now().as_micros() }

    /// Moves the clock of every keeper on to `micros`. It goes on from there.
    pub fn set_time(&self, micros: i64) {
        let by = micros.checked_sub(self.now()).filter(|by| *by >= 0).expect("keeper time never runs backward");
        let ahead = self.wall.ahead.fetch_add(by, Ordering::SeqCst).saturating_add(by);
        for member in self.keepers.members() { self.keepers.skew(member.keeper, ahead); }
    }
}
