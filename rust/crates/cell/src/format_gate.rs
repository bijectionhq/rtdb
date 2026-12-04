//! The writer format gate uses the node's published membership version.

use std::sync::Arc;

use rtdb_identity::Clock as _;
use rtdb_store::directory::{NodeId, Pool};

use crate::databases::MemberWorkers;
use crate::seam::Fut;

pub struct PoolFormatGate {
    pool: Pool,
    node: NodeId,
    workers: Arc<MemberWorkers>,
}

impl PoolFormatGate {
    pub fn new(pool: Pool, node: NodeId, workers: Arc<MemberWorkers>) -> Arc<Self> {
        Arc::new(Self { pool, node, workers })
    }
}

impl rtdb_writer::FormatGate for PoolFormatGate {
    fn pool_reads(&self) -> Fut<'_, Option<u32>> {
        Box::pin(async move {
            let now = self.workers.clock.unix_millis();
            Ok(self.workers.membership().pool(&self.pool).and_then(|view| view.read_format(&self.node, now)))
        })
    }
}
