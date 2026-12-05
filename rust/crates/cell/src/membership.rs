use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use rtdb_identity::Clock as _;
use rtdb_unit_store::peer_cache::NodeId as CacheId;
use rtdb_store::directory::{FormatVersion, Millis, NodeId, Pool};
use crate::registers::Registers;
use crate::registers::member::{MemberKey, MemberRecord, MembershipSnapshot, SnapshotRead, records_format_gate};
use crate::registers::ring_position;
use rtdb_store::Tag;
use rtdb_types::{HostClock, Result};
use tokio_util::sync::CancellationToken;

use crate::rank::{Candidate, K, order};

pub const POLL_EVERY: Duration = Duration::from_secs(2);

/// The latest published membership versions. A node follows its own pool and a cell edge follows each pool.
#[derive(Default)]
pub struct Membership {
    pools: RwLock<BTreeMap<Pool, Arc<PoolSnapshot>>>,
}

pub struct PoolSnapshot {
    pub version: Tag,
    refresh_by: Millis,
    nodes: Vec<Candidate>,
    node_positions: BTreeMap<NodeId, usize>,
    worker_floor: Option<FormatVersion>,
    pub(crate) workers: Vec<(MemberKey, MemberRecord)>,
    cache_zones: BTreeMap<String, CachePeers>,
}

type CachePeers = BTreeMap<CacheId, (SocketAddr, Millis)>;

impl PoolSnapshot {
    fn new(version: Tag, snapshot: MembershipSnapshot) -> Self {
        let mut cache_zones = BTreeMap::<String, CachePeers>::new();
        for (key, record) in &snapshot.members {
            if record.draining { continue; }
            let Some(addr) = record.peer_cache.as_deref().and_then(|addr| addr.parse().ok()) else { continue; };
            let Ok(id) = uuid::Uuid::try_parse(record.rank_id(&key.node)) else { continue; };
            let expires_at = record.expires_at;
            let peers = cache_zones.entry(record.zone.clone()).or_default();
            peers.entry(CacheId(id.as_u128())).and_modify(|entry| {
                if entry.1 < expires_at { *entry = (addr, expires_at); }
            }).or_insert((addr, expires_at));
        }
        let (nodes, workers): (Vec<_>, Vec<_>) = snapshot.members.into_iter().partition(|(_, record)| record.role.is_node());
        let mut nodes: Vec<_> = nodes.into_iter().map(|(key, record)| Candidate { key, record }).collect();
        nodes.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let node_positions = nodes.iter().enumerate().map(|(index, candidate)| (candidate.key.node.clone(), index)).collect();
        let worker_floor = workers.iter().map(|(_, record)| record.reads_up_to).min();
        Self { version, refresh_by: snapshot.refresh_by, nodes, node_positions, worker_floor, workers, cache_zones }
    }

    pub fn live_nodes(&self, now: Millis) -> impl Iterator<Item = &Candidate> {
        self.nodes.iter().filter(move |candidate| candidate.record.expires_at > now)
    }

    pub(crate) fn contains_node(&self, node: &NodeId, now: Millis) -> bool {
        self.node_positions.get(node).is_some_and(|&index| self.nodes[index].record.expires_at > now)
    }

    pub fn rank(&self, key: &str, now: Millis, format: Option<FormatVersion>) -> Vec<Candidate> {
        order(key, self.clockwise(key).take(K).cloned().collect(), now, format)
    }

    fn clockwise(&self, key: &str) -> impl Iterator<Item = &Candidate> {
        let from = ring_position(key);
        let start = self.nodes.partition_point(|candidate| candidate.key.ring < from);
        self.nodes[start..].iter().chain(&self.nodes[..start])
    }

    pub(crate) fn cache_peers(&self, zone: &str, now: Millis) -> Vec<(CacheId, SocketAddr)> {
        self.cache_zones.get(zone).into_iter().flatten()
            .filter(|(_, (_, expires_at))| *expires_at > now).map(|(id, (addr, _))| (*id, *addr)).collect()
    }

    pub(crate) fn read_format(&self, node: &NodeId, now: Millis) -> Option<FormatVersion> {
        if self.refresh_by <= now { return None; }
        let &mine = self.node_positions.get(node)?;
        if self.nodes[mine].record.expires_at <= now { return None; }
        let len = self.nodes.len();
        let start = (mine + len - K.min(len)) % len;
        let neighbours = self.nodes[start..].iter().chain(&self.nodes[..start]).take((2 * K).min(len));
        let nodes = records_format_gate(neighbours.map(|candidate| &candidate.record), now);
        nodes.into_iter().chain(self.worker_floor).min()
    }

    pub fn ranks_first(&self, node: &NodeId, key: &str, now: Millis) -> bool {
        let mut clockwise = self.clockwise(key);
        let ranked = order(key, clockwise.by_ref().take(K).cloned().collect(), now, None);
        ranked.first().or_else(|| clockwise.find(|candidate| candidate.record.is_candidate(now, None)))
            .is_some_and(|candidate| candidate.key.node == *node)
    }
}

impl Membership {
    pub fn pool(&self, pool: &Pool) -> Option<Arc<PoolSnapshot>> { self.pools.read().get(pool).cloned() }

    pub async fn refresh(&self, registers: &Registers, pool: &Pool) -> Result<()> {
        let current = self.pool(pool);
        let known = current.as_ref().map(|view| &view.version);
        let observed = registers.members().snapshot(pool, known).await?;
        let mut pools = self.pools.write();
        if pools.get(pool).map(|view| &view.version) != known { return Ok(()); }
        match observed {
            SnapshotRead::Changed(observed) => {
                pools.insert(pool.clone(), Arc::new(PoolSnapshot::new(observed.tag, observed.value)));
            }
            SnapshotRead::Missing => { pools.remove(pool); }
            SnapshotRead::Unchanged => {}
        }
        Ok(())
    }

    pub async fn refresh_all(&self, registers: &Registers) -> Result<()> {
        let pools: BTreeSet<_> = registers.members().snapshot_pools().await?.into_iter().collect();
        self.pools.write().retain(|pool, _| pools.contains(pool));
        let mut failure = None;
        for pool in pools {
            if let Err(error) = self.refresh(registers, &pool).await { failure.get_or_insert(error); }
        }
        failure.map_or(Ok(()), Err)
    }

    pub async fn run_pool(&self, registers: &Registers, pool: &Pool, cancellation: CancellationToken) {
        let mut ticks = tokio::time::interval(POLL_EVERY);
        loop {
            let refreshed = tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = ticks.tick() => self.refresh(registers, pool).await,
            };
            if let Err(error) = refreshed {
                tracing::warn!(code = %error.code, "Could not refresh pool membership");
            }
        }
    }

    pub async fn run_cell(&self, registers: &Registers, cancellation: CancellationToken) {
        let mut ticks = tokio::time::interval(POLL_EVERY);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = ticks.tick() => {}
            }
            if let Err(error) = self.refresh_all(registers).await {
                tracing::warn!(code = %error.code, "Could not refresh pool membership");
            }
        }
    }

    /// The published first candidate refreshes the snapshot. If it stops, any live node can replace the stale
    /// version, with the CAS deciding which publication wins.
    pub async fn publish(
        &self, registers: &Registers, pool: &Pool, node: &NodeId, clock: &dyn HostClock, heartbeat: Duration,
    ) -> Result<()> {
        self.refresh(registers, pool).await?;
        let current = self.pool(pool);
        let now = clock.unix_millis();
        if current.as_ref().is_some_and(|view| {
            view.refresh_by > now && !view.ranks_first(node, pool.as_str(), now)
        }) { return Ok(()); }
        let mut keys = registers.members().member_keys(pool).await?.into_iter();
        let mut reads = tokio::task::JoinSet::new();
        let mut members = Vec::new();
        loop {
            while reads.len() < 32 {
                let Some(key) = keys.next() else { break; };
                let (registers, pool) = (registers.clone(), pool.clone());
                reads.spawn(async move {
                    Ok::<_, rtdb_types::Anomaly>(registers.members().member(&pool, &key).await?.map(|record| (key, record)))
                });
            }
            let Some(observed) = reads.join_next().await else { break; };
            if let Some(record) = observed.map_err(|error| rtdb_types::Anomaly::fault("rtdb.multi/member-read", error.to_string()))?? {
                members.push(record);
            }
        }
        let now = clock.unix_millis();
        members.retain(|(_, record)| record.expires_at > now);
        let refresh_by = now.saturating_add(crate::lifecycle::millis(heartbeat).saturating_mul(2));
        let snapshot = MembershipSnapshot { refresh_by, members };
        if let Some(tag) = registers.members().put_snapshot(pool, current.as_ref().map(|view| &view.version), &snapshot).await?.applied() {
            let mut pools = self.pools.write();
            if pools.get(pool).map(|view| &view.version) == current.as_ref().map(|view| &view.version) {
                pools.insert(pool.clone(), Arc::new(PoolSnapshot::new(tag, snapshot)));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_testkit::memory_store::MemoryStore;
    use crate::registers::member::MemberRole;

    use super::*;

    #[test]
    fn membership_cache_peers_filter_by_zone_drain_and_expiry() {
        let id = uuid::Uuid::from_u128(5);
        let node = NodeId::new(id.to_string());
        let key = MemberKey { ring: ring_position(node.as_str()), node };
        let record = MemberRecord { role: MemberRole::Worker, zone: "a".into(), addr: "localhost:1".into(), key_digest: "aa".into(),
            peer_cache: Some("127.0.0.1:3003".into()), cache: None, reads_up_to: 2, draining: false, utilization: 0.0, expires_at: 20 };
        let drained = MembershipSnapshot { refresh_by: 10, members: vec![(key.clone(), MemberRecord { draining: true, ..record.clone() })] };
        let draining = PoolSnapshot::new(Tag::new("draining".into()), drained);
        assert!(draining.cache_peers("a", 5).is_empty());
        let active = PoolSnapshot::new(Tag::new("active".into()), MembershipSnapshot { refresh_by: 10, members: vec![(key, record)] });
        assert_eq!(active.cache_peers("a", 5), vec![(CacheId(id.as_u128()), "127.0.0.1:3003".parse().unwrap())]);
        assert!(active.cache_peers("b", 5).is_empty());
        assert!(active.cache_peers("a", 20).is_empty());
    }

    #[test]
    fn workers_hold_the_format_gate_without_taking_ring_slots() {
        let node = NodeId::new("node");
        let worker = NodeId::new("worker");
        let members = [(node.clone(), MemberRole::Node, 3), (worker, MemberRole::Worker, 2)].into_iter().map(|(node, role, reads_up_to)| {
            let key = MemberKey { ring: ring_position(node.as_str()), node };
            let record = MemberRecord { role, zone: "a".into(), addr: "localhost:1".into(), key_digest: "aa".into(),
                peer_cache: None, cache: None, reads_up_to, draining: role == MemberRole::Worker, utilization: 0.0, expires_at: 20 };
            (key, record)
        }).collect();
        let snapshot = PoolSnapshot::new(Tag::new("snapshot".into()), MembershipSnapshot { refresh_by: 10, members });
        assert_eq!(snapshot.read_format(&node, 5), Some(2));
        assert_eq!(snapshot.read_format(&node, 10), None);
        let candidates = snapshot.rank("database", 5, None);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].key.node, node);
    }

    #[test]
    fn background_rank_skips_an_ineligible_candidate_window() {
        let key = "due/p/retry-v3/00";
        let from = ring_position(key);
        let mut keys: Vec<_> = (0..=K).map(|index| crate::rank::uncached(&format!("node-{index}"))).collect();
        keys.sort_by(|a, b| (a.ring < from, &a.ring).cmp(&(b.ring < from, &b.ring)));
        let runner = keys.last().unwrap().node.clone();
        let members = keys.into_iter().enumerate().map(|(index, key)| {
            let record = MemberRecord { role: MemberRole::Node, zone: "a".into(), addr: "localhost:1".into(), key_digest: "aa".into(),
                peer_cache: None, cache: None, reads_up_to: 2, draining: index < K && index % 2 == 0, utilization: 0.0,
                expires_at: if index < K && index % 2 == 1 { 5 } else { 20 } };
            (key, record)
        }).collect();
        let snapshot = PoolSnapshot::new(Tag::new("snapshot".into()), MembershipSnapshot { refresh_by: 10, members });
        assert!(snapshot.rank(key, 5, None).is_empty());
        assert!(snapshot.ranks_first(&runner, key, 5));
        assert!(!snapshot.ranks_first(&runner, key, 20));
    }

    #[tokio::test]
    async fn membership_keeps_one_version_and_ranks_without_rereading_the_store() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("p");
        let node = NodeId::new("node");
        let worker = NodeId::new("worker");
        let mut members = Vec::new();
        for (id, role) in [(node.clone(), MemberRole::Node), (worker, MemberRole::Worker)] {
            let key = MemberKey { ring: ring_position(id.as_str()), node: id };
            let record = MemberRecord { role, zone: "a".into(), addr: "localhost:1".into(), key_digest: "aa".into(),
                peer_cache: None, cache: None, reads_up_to: 2, draining: false, utilization: 0.0, expires_at: 20 };
            members.push((key, record));
        }
        let snapshot = MembershipSnapshot { refresh_by: 10, members };
        let version = registers.members().put_snapshot(&pool, None, &snapshot).await.unwrap().applied().unwrap();
        let membership = Membership::default();
        membership.refresh(&registers, &pool).await.unwrap();
        let first = membership.pool(&pool).unwrap();
        membership.refresh(&registers, &pool).await.unwrap();
        assert!(Arc::ptr_eq(&first, &membership.pool(&pool).unwrap()));
        assert!(first.ranks_first(&node, "unknown database", 5));
        assert!(first.rank("unknown database", 5, Some(3)).is_empty());
        assert!(first.rank("unknown database", 20, None).is_empty());
        registers.members().put_snapshot(&pool, Some(&version), &MembershipSnapshot { refresh_by: 11, members: vec![] }).await.unwrap();
        assert!(membership.pool(&pool).unwrap().ranks_first(&node, "unknown database", 5));
        membership.refresh(&registers, &pool).await.unwrap();
        assert!(membership.pool(&pool).unwrap().rank("unknown database", 5, None).is_empty());
    }
}
