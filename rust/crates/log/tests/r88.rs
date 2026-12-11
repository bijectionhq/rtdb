use std::sync::{Arc, Mutex};
use std::time::Duration;

use logkeeper_contract::{CellId, DbId, DbRef, DomainId, IdentityVerifier, NoRoots, NodeId, PoolId, RootFetch};
use logkeeper_testkit::conformance::{LogHarness, run_advances, run_live_move};
use logkeeper_testkit::{MemoryLog, MemoryLogWorld, test_domain};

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
            pool: PoolId::new("source").unwrap(),
        }
    }

    fn handle(&self, n: u8, pool: PoolId, domain: DomainId, roots: Arc<dyn RootFetch>) -> MemoryLog {
        MemoryLog::handle_in(
            &self.world, self.key(n), NodeId(u128::from(n)), self.cell.clone(), domain, pool, roots,
        )
    }
}

impl LogHarness for MemoryHarness {
    type Log = MemoryLog;

    fn node_with(&self, n: u8, roots: Arc<dyn RootFetch>) -> MemoryLog {
        self.handle(n, self.pool.clone(), test_domain(), roots)
    }

    fn node_in(&self, n: u8, pool: PoolId) -> MemoryLog {
        self.handle(n, pool, test_domain(), Arc::new(NoRoots))
    }

    fn outsider(&self) -> MemoryLog {
        self.node_in(254, PoolId::new("peer").unwrap())
    }

    fn stranger(&self) -> MemoryLog {
        self.handle(
            255,
            PoolId::new("stranger").unwrap(),
            DomainId::new("other-domain").unwrap(),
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
async fn memory_log_conforms_to_live_takeover() {
    run_live_move(&MemoryHarness::new()).await;
}

#[tokio::test(start_paused = true)]
async fn memory_log_conforms_to_domain_pool_feed_reads() {
    run_advances(&MemoryHarness::new()).await;
}
