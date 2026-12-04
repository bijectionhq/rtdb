//! The control plane's side of `rtdb_writer::FormatGate` (IDEAL L8): the formats the nodes around this one on its pool's
//! ring advertise in `member/<pool>/` as `reads_up_to`.
//!
//! A writer's database is one this node is among the first `k` ring candidates for, and every candidate of such a key
//! lies in the node's [`Neighbourhood`]: the nodes that may take the database over are the ones the gate reads. It
//! finds its own ring position through its `alias/<pool>/node/` register and reads O(k) node records, never the whole
//! ring, once per [`GATE_EVERY`] for every writer of the node. Workers read the published pages of every database of
//! the pool, so the gate also waits on each of them, from the worker list job dispatch already keeps
//! ([`MemberWorkers`]). A member that joined since reads at most that late; one that cannot read a format a writer
//! raised refuses the install, which redirects and never poisons.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_store::directory::{NodeId, Pool, Registers};
use rtdb_identity::Clock as _;
use rtdb_store::directory::registers::member::records_format_gate;

use crate::rank::{K, Neighbourhood};
use crate::seam::Fut;
use crate::databases::MemberWorkers;

/// How long one read of the neighbourhood answers the gate.
pub const GATE_EVERY: Duration = Duration::from_secs(10);

pub struct PoolFormatGate {
    registers: Registers,
    pool: Pool,
    node: NodeId,
    workers: Arc<MemberWorkers>,
    every: Duration,
    /// The last read's answer and when it was taken.
    read: Mutex<Option<(std::time::Instant, Option<u32>)>>,
}

impl PoolFormatGate {
    /// The gate of the node `node` of `pool`, over the pool's `workers`.
    pub fn new(registers: Registers, pool: Pool, node: NodeId, workers: Arc<MemberWorkers>) -> Arc<Self> {
        Self::every(registers, pool, node, workers, GATE_EVERY)
    }

    pub fn every(registers: Registers, pool: Pool, node: NodeId, workers: Arc<MemberWorkers>, every: Duration) -> Arc<Self> {
        Arc::new(Self { registers, pool, node, workers, every, read: Mutex::new(None) })
    }

    /// The lowest format the nodes of this node's neighbourhood and the pool's workers read, or `None` before this
    /// node advertises.
    async fn neighbourhood_reads(&self) -> rtdb_types::Result<Option<u32>> {
        let Some((me, _)) = self.registers.members().member_by_node(&self.pool, &self.node).await? else { return Ok(None) };
        let around = Neighbourhood::of(&self.registers, &self.pool, &me, K).await?;
        let workers = self.workers.records().await?;
        let records = around.nodes().iter().map(|candidate| &candidate.record).chain(workers.iter().map(|(_, record)| record));
        Ok(records_format_gate(records, self.workers.clock.unix_millis()))
    }
}

impl rtdb_writer::FormatGate for PoolFormatGate {
    fn pool_reads(&self) -> Fut<'_, Option<u32>> {
        Box::pin(async move {
            if let Some((at, reads)) = *self.read.lock()
                && self.workers.clock.runtime_now().saturating_duration_since(at) < self.every
            {
                return Ok(reads);
            }
            let reads = self.neighbourhood_reads().await?;
            *self.read.lock() = Some((self.workers.clock.runtime_now(), reads));
            Ok(reads)
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_writer::FormatGate as _;
    use rtdb_store::directory::{FileStore, NodeId};
    use rtdb_store::directory::registers::member::{MemberRecord, MemberRole};

    use super::*;
    use rtdb_identity::SystemClock;

    fn record(reads_up_to: u32) -> MemberRecord {
        MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "n:1".into(), key_digest: "00".into(), peer_cache: None, cache: None,
            reads_up_to, draining: false, utilization: 0.0, expires_at: SystemClock.unix_millis() + 60_000,
        }
    }

    fn gate(registers: &Registers, pool: &Pool, node: &NodeId, every: Duration) -> Arc<PoolFormatGate> {
        let clock = &rtdb_testkit::TestHostClock;
        let workers = MemberWorkers::new(registers.clone(), pool.clone(), clock);
        PoolFormatGate::every(registers.clone(), pool.clone(), node.clone(), workers, every)
    }

    #[tokio::test]
    async fn one_read_answers_the_gate_until_it_is_due_again() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("p");
        let (a, b) = (NodeId::new("a"), NodeId::new("b"));
        let cached = gate(&registers, &pool, &a, Duration::from_secs(3_600));
        assert_eq!(cached.pool_reads().await.unwrap(), None, "a node not yet advertised sees no member");
        let fresh = gate(&registers, &pool, &a, Duration::ZERO);
        registers.members().advertise_member(&pool, &a, &record(3)).await.unwrap();
        let cached = gate(&registers, &pool, &a, Duration::from_secs(3_600));
        assert_eq!(cached.pool_reads().await.unwrap(), Some(3));
        registers.members().advertise_member(&pool, &b, &record(2)).await.unwrap();
        assert_eq!(cached.pool_reads().await.unwrap(), Some(3), "the writers' path does not read the ring again");
        assert_eq!(fresh.pool_reads().await.unwrap(), Some(2), "a read that is due sees the new neighbour");
    }

    #[tokio::test(start_paused = true)]
    async fn a_cached_read_falls_due_on_the_runtime_clock() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("p");
        let (a, b) = (NodeId::new("a"), NodeId::new("b"));
        registers.members().advertise_member(&pool, &a, &record(3)).await.unwrap();
        let cached = gate(&registers, &pool, &a, GATE_EVERY);
        assert_eq!(cached.pool_reads().await.unwrap(), Some(3));
        registers.members().advertise_member(&pool, &b, &record(2)).await.unwrap();
        tokio::time::advance(GATE_EVERY / 2).await;
        assert_eq!(cached.pool_reads().await.unwrap(), Some(3), "within GATE_EVERY the last read answers");
        tokio::time::advance(GATE_EVERY).await;
        assert_eq!(cached.pool_reads().await.unwrap(), Some(2), "past it the gate reads the neighbourhood again");
    }

    #[tokio::test]
    async fn the_gate_reads_the_neighbourhood_not_the_pool() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("p");
        let nodes: Vec<NodeId> = (0..4 * K).map(|n| NodeId::new(format!("n{n}"))).collect();
        let mut keys = Vec::new();
        for node in &nodes { keys.push(registers.members().advertise_member(&pool, node, &record(3)).await.unwrap()); }
        let me = keys[0].clone();
        let around = Neighbourhood::of(&registers, &pool, &me, K).await.unwrap();
        let inside = |node: &NodeId| around.nodes().iter().any(|candidate| candidate.key.node == *node);
        let far = nodes.iter().find(|node| !inside(node)).expect("a pool of 4k nodes has nodes outside a neighbourhood");
        let near = nodes.iter().find(|node| **node != me.node && inside(node)).expect("a neighbour");
        let gate = gate(&registers, &pool, &me.node, Duration::ZERO);
        registers.members().advertise_member(&pool, far, &record(1)).await.unwrap();
        assert_eq!(gate.pool_reads().await.unwrap(), Some(3), "a node that can never take this node's databases over holds nothing");
        registers.members().advertise_member(&pool, near, &record(2)).await.unwrap();
        assert_eq!(gate.pool_reads().await.unwrap(), Some(2), "a neighbour that may take one over holds the gate");
    }

    #[tokio::test]
    async fn a_lagging_worker_holds_the_raise() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("p");
        let me = NodeId::new("a");
        registers.members().advertise_member(&pool, &me, &record(3)).await.unwrap();
        assert_eq!(gate(&registers, &pool, &me, Duration::ZERO).pool_reads().await.unwrap(), Some(3));
        let worker = MemberRecord { role: MemberRole::Worker, draining: true, ..record(2) };
        registers.members().advertise_member(&pool, &NodeId::new("w"), &worker).await.unwrap();
        assert_eq!(gate(&registers, &pool, &me, Duration::ZERO).pool_reads().await.unwrap(), Some(2),
            "a worker reads every database's published pages, draining or not, until its record expires");
    }
}
