//! The control plane's side of `rtdb_db::FormatGate` (IDEAL L8): the formats the nodes around this one on its pool's
//! ring advertise in `member/<pool>/` as `reads_up_to`.
//!
//! A writer's database is one this node is among the first `k` ring candidates for, and every candidate of such a key
//! lies in the node's [`Neighbourhood`]: the nodes that may take the database over are the ones the gate reads. It
//! finds its own ring position through its `alias/<pool>/node/` register and reads O(k) member records, never the whole
//! pool, once per [`GATE_EVERY`] for every writer of the node. A node that joined since reads at most that late; one
//! that cannot read a format a writer raised refuses the install, which redirects and never poisons. Workers take no
//! ring slot, so the gate does not wait on them.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rtdb_directory::{NodeId, Pool, Registers, now_ms, records_format_gate};

use crate::cell::rank::{K, Neighbourhood};
use crate::cell::seam::Fut;

/// How long one read of the neighbourhood answers the gate.
pub const GATE_EVERY: Duration = Duration::from_secs(10);

pub struct PoolFormatGate {
    registers: Registers,
    pool: Pool,
    node: NodeId,
    every: Duration,
    /// The last read's answer and when it was taken.
    read: Mutex<Option<(Instant, Option<u32>)>>,
}

impl PoolFormatGate {
    /// The gate of the node `node` of `pool`.
    pub fn new(registers: Registers, pool: Pool, node: NodeId) -> Arc<Self> { Self::every(registers, pool, node, GATE_EVERY) }

    pub fn every(registers: Registers, pool: Pool, node: NodeId, every: Duration) -> Arc<Self> {
        Arc::new(Self { registers, pool, node, every, read: Mutex::new(None) })
    }

    /// The lowest format the nodes of this node's neighbourhood read, or `None` before this node advertises.
    async fn neighbourhood_reads(&self) -> rtdb_types::Result<Option<u32>> {
        let Some((me, _)) = self.registers.member_by_node(&self.pool, &self.node).await? else { return Ok(None) };
        let around = Neighbourhood::of(&self.registers, &self.pool, &me, K).await?;
        Ok(records_format_gate(around.nodes().iter().map(|candidate| &candidate.record), now_ms()))
    }
}

impl rtdb_db::FormatGate for PoolFormatGate {
    fn pool_reads(&self) -> Fut<'_, Option<u32>> {
        Box::pin(async move {
            if let Some((at, reads)) = *self.read.lock()
                && at.elapsed() < self.every
            {
                return Ok(reads);
            }
            let reads = self.neighbourhood_reads().await?;
            *self.read.lock() = Some((Instant::now(), reads));
            Ok(reads)
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_db::FormatGate as _;
    use rtdb_directory::{FileStore, MemberRecord, MemberRole, NodeId};

    use super::*;

    fn record(reads_up_to: u32) -> MemberRecord {
        MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "n:1".into(), key_digest: "00".into(), peer_cache: None, cache: None,
            reads_up_to, draining: false, utilization: 0.0, expires_at: now_ms() + 60_000,
        }
    }

    #[tokio::test]
    async fn one_read_answers_the_gate_until_it_is_due_again() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("p");
        let (a, b) = (NodeId::new("a"), NodeId::new("b"));
        let cached = PoolFormatGate::every(registers.clone(), pool.clone(), a.clone(), Duration::from_secs(3_600));
        assert_eq!(cached.pool_reads().await.unwrap(), None, "a node not yet advertised sees no member");
        let fresh = PoolFormatGate::every(registers.clone(), pool.clone(), a.clone(), Duration::ZERO);
        registers.advertise_member(&pool, &a, &record(3)).await.unwrap();
        let cached = PoolFormatGate::every(registers.clone(), pool.clone(), a, Duration::from_secs(3_600));
        assert_eq!(cached.pool_reads().await.unwrap(), Some(3));
        registers.advertise_member(&pool, &b, &record(2)).await.unwrap();
        assert_eq!(cached.pool_reads().await.unwrap(), Some(3), "the writers' path does not read the ring again");
        assert_eq!(fresh.pool_reads().await.unwrap(), Some(2), "a read that is due sees the new neighbour");
    }

    #[tokio::test]
    async fn the_gate_reads_the_neighbourhood_not_the_pool() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("p");
        let nodes: Vec<NodeId> = (0..4 * K).map(|n| NodeId::new(format!("n{n}"))).collect();
        let mut keys = Vec::new();
        for node in &nodes { keys.push(registers.advertise_member(&pool, node, &record(3)).await.unwrap()); }
        let me = keys[0].clone();
        let around = Neighbourhood::of(&registers, &pool, &me, K).await.unwrap();
        let inside = |node: &NodeId| around.nodes().iter().any(|candidate| candidate.key.node == *node);
        let far = nodes.iter().find(|node| !inside(node)).expect("a pool of 4k nodes has nodes outside a neighbourhood");
        let near = nodes.iter().find(|node| **node != me.node && inside(node)).expect("a neighbour");
        let gate = PoolFormatGate::every(registers.clone(), pool.clone(), me.node.clone(), Duration::ZERO);
        registers.advertise_member(&pool, far, &record(1)).await.unwrap();
        assert_eq!(gate.pool_reads().await.unwrap(), Some(3), "a node that can never take this node's databases over holds nothing");
        registers.advertise_member(&pool, near, &record(2)).await.unwrap();
        assert_eq!(gate.pool_reads().await.unwrap(), Some(2), "a neighbour that may take one over holds the gate");
    }
}
