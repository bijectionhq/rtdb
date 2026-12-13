use std::sync::{Arc, Mutex};
use std::time::Duration;

use logkeeper_contract::{CellId, DbId, DbRef, DomainId, IdentityVerifier, NoRoots, NodeId, PoolId, RootFetch};
use logkeeper_testkit::conformance::{LogHarness, run_advances, run_moves};
use logkeeper_testkit::{MemoryLog, MemoryLogWorld};

const QUIET: Duration = Duration::from_secs(60);

struct MemoryHarness {
    world: Arc<Mutex<MemoryLogWorld>>,
    cell: CellId,
    pool: PoolId,
}

impl MemoryHarness {
    fn new() -> Self {
        Self {
            world: MemoryLog::world(QUIET),
            cell: CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::test_pool("source"),
        }
    }

    fn handle(&self, n: u8, pool: PoolId, roots: Arc<dyn RootFetch>) -> MemoryLog {
        MemoryLog::handle(
            &self.world, self.key(n), NodeId(u128::from(n)), self.cell.clone(), pool, roots,
        )
    }
}

impl LogHarness for MemoryHarness {
    type Log = MemoryLog;

    fn node_with(&self, n: u8, roots: Arc<dyn RootFetch>) -> MemoryLog {
        self.handle(n, self.pool.clone(), roots)
    }

    fn node_in(&self, n: u8, pool: PoolId) -> MemoryLog {
        self.handle(n, pool, Arc::new(NoRoots))
    }

    fn outsider(&self) -> MemoryLog {
        self.node_in(254, logkeeper_testkit::test_pool("peer"))
    }

    fn stranger(&self) -> MemoryLog {
        self.handle(
            255,
            logkeeper_testkit::pool_in(DomainId::new("other-domain").unwrap(), "stranger"),
            Arc::new(NoRoots),
        )
    }

    fn db(&self, n: u128) -> DbRef {
        DbRef { cell: self.cell.clone(), pool: self.pool.clone(), db: DbId(n) }
    }

    fn quiet(&self) -> Duration {
        QUIET
    }

    fn key(&self, n: u8) -> [u8; 32] {
        [n; 32]
    }

    fn verifier(&self) -> Arc<dyn IdentityVerifier> {
        self.world.lock().unwrap().identities()
    }
}

#[tokio::test(start_paused = true)]
async fn memory_log_conforms_to_single_slot_moves() {
    run_moves(&MemoryHarness::new()).await;
}

#[tokio::test(start_paused = true)]
async fn memory_log_conforms_to_domain_pool_feed_reads() {
    run_advances(&MemoryHarness::new()).await;
}
