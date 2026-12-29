//! Every pool of the cell shares the same keepers. Node `n` calls them under the key `[n; 32]`.

use std::{sync::Arc, time::Duration};

use rtdb_domain::placement::Scope;
use rtdb_effects::Effects;
use rtdb_frame_evidence::certificate::EvidenceVerifier;
use rtdb_log::{RtdbLog, test_support::cluster::{Access, MemoryCluster, MemoryNode}};

/// How long a writer is silent before the keepers let another one take its log.
const QUIET: Duration = Duration::from_millis(100);

#[derive(Clone)]
pub struct CellKeepers {
    cluster: MemoryCluster,
    identities: Arc<dyn EvidenceVerifier>,
    effects: Effects,
}

impl CellKeepers {
    pub fn new(scope: &Scope, starts_at: i64, effects: Effects) -> Self {
        let cluster = MemoryCluster::new(scope.cell.as_str(), scope.pool.domain.as_str(), 3, QUIET, starts_at)
            .expect("the keepers start");
        Self { identities: cluster.identities(), cluster, effects }
    }

    pub fn cluster(&self) -> &MemoryCluster { &self.cluster }

    pub fn identities(&self) -> &dyn EvidenceVerifier { self.identities.as_ref() }

    pub fn shared_identities(&self) -> Arc<dyn EvidenceVerifier> { Arc::clone(&self.identities) }

    /// A new process of `node` over the logs of the pool of `scope`.
    pub fn log(&self, node: u8, scope: &Scope) -> Arc<dyn RtdbLog> {
        let process = MemoryNode {
            id: u128::from(node), key: [node; 32], access: Access::Writer,
            monotonic: self.effects.monotonic().clone(), entropy: self.effects.entropy().clone(), wall: self.cluster.wall(),
        };
        Arc::new(self.cluster.open(scope, process).expect("the client is of this scope"))
    }

    pub fn now(&self) -> i64 { self.cluster.now() }

    pub fn set_time(&self, micros: i64) { self.cluster.set_time(micros); }
}
