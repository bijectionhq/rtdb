use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, stream};
use parking_lot::RwLock;
use rtdb_identity::Clock;
use rtdb_unit_store::peer_cache::NodeId as CacheId;
use rtdb_store::directory::{FormatVersion, Millis, NodeId, Pool};
use crate::registers::Registers;
use crate::registers::member::{MemberKey, MemberRecord, MembershipSnapshot, SnapshotRead, records_format_gate};
use crate::registers::ring_position;
use rtdb_store::Tag;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use crate::rank::{Candidate, K, order, placement_order};

pub mod agent;
pub(crate) mod gossip;
pub mod pool;
pub use gossip::MembershipClient;

pub(crate) const POLL_EVERY: Duration = Duration::from_secs(2);
const DISCOVER_EVERY: Duration = Duration::from_secs(10);
const REFRESHERS: usize = 3;
const GOSSIP_FANOUT: usize = 16;
const CELL_REFRESH_CONCURRENCY: usize = 32;

/// The latest published membership versions. A node follows its own pool and a cell edge follows each pool.
#[derive(Default)]
pub struct Membership {
    pools: RwLock<BTreeMap<Pool, Arc<PoolSnapshot>>>,
}

pub struct PoolSnapshot {
    pub version: Tag,
    refresh_by: Millis,
    encoded: Bytes,
    nodes: Vec<Candidate>,
    node_positions: BTreeMap<NodeId, usize>,
    repair_expiry: RingExpiry,
    worker_floor: Option<FormatVersion>,
    pub(crate) workers: Vec<(MemberKey, MemberRecord)>,
    cache_zones: BTreeMap<String, CachePeers>,
}

type CachePeers = BTreeMap<CacheId, (SocketAddr, Millis)>;

// The maximum expiry in each subtree lets a node find its predecessor through expired runs.
struct RingExpiry {
    leaves: usize,
    latest: Vec<Millis>,
}

impl RingExpiry {
    fn new(nodes: &[Candidate]) -> Self {
        let leaves = nodes.len().next_power_of_two();
        let mut latest = vec![Millis::MIN; 2 * leaves];
        for (index, node) in nodes.iter().enumerate() {
            if !node.record.draining { latest[leaves + index] = node.record.expires_at; }
        }
        for index in (1..leaves).rev() {
            latest[index] = latest[2 * index].max(latest[2 * index + 1]);
        }
        Self { leaves, latest }
    }

    fn first_live_from(&self, from: usize, now: Millis) -> Option<usize> {
        self.first_live(1, 0, self.leaves, from, now)
    }

    fn first_live(&self, index: usize, start: usize, len: usize, from: usize, now: Millis) -> Option<usize> {
        if start + len <= from || self.latest[index] <= now { return None; }
        if len == 1 { return Some(start); }
        let half = len / 2;
        self.first_live(2 * index, start, half, from, now)
            .or_else(|| self.first_live(2 * index + 1, start + half, half, from, now))
    }

    fn last_live_before(&self, before: usize, now: Millis) -> Option<usize> {
        self.last_live(1, 0, self.leaves, before, now)
    }

    fn last_live(&self, index: usize, start: usize, len: usize, before: usize, now: Millis) -> Option<usize> {
        if start >= before || self.latest[index] <= now { return None; }
        if len == 1 { return Some(start); }
        let half = len / 2;
        self.last_live(2 * index + 1, start + half, half, before, now)
            .or_else(|| self.last_live(2 * index, start, half, before, now))
    }
}

impl PoolSnapshot {
    fn decode(version: Tag, encoded: Bytes) -> Result<Self> {
        gossip::snapshot_size(encoded.len())?;
        let snapshot = MembershipSnapshot::decode(&encoded)?;
        Ok(Self::new(version, snapshot, encoded))
    }

    fn new(version: Tag, snapshot: MembershipSnapshot, encoded: Bytes) -> Self {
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
        let repair_expiry = RingExpiry::new(&nodes);
        let worker_floor = workers.iter().map(|(_, record)| record.reads_up_to).min();
        Self { version, refresh_by: snapshot.refresh_by, encoded, nodes, node_positions, repair_expiry, worker_floor, workers, cache_zones }
    }

    pub fn live_nodes(&self, now: Millis) -> impl Iterator<Item = &Candidate> {
        self.nodes.iter().filter(move |candidate| candidate.record.expires_at > now)
    }

    pub(crate) fn contains_node(&self, node: &NodeId, now: Millis) -> bool {
        self.node_positions.get(node).is_some_and(|&index| self.nodes[index].record.expires_at > now)
    }

    pub fn rank(&self, key: &str, now: Millis, format: Option<FormatVersion>) -> Vec<Candidate> {
        placement_order(key, self.clockwise(key).take(K).cloned().collect(), now, format)
    }

    pub(crate) fn affinity_rank(&self, key: &str, now: Millis) -> Vec<Candidate> {
        order(key, self.clockwise(key).take(K).cloned().collect(), now, None)
    }

    fn ring_start(&self, key: &str) -> usize {
        let from = ring_position(key);
        self.nodes.partition_point(|candidate| candidate.key.ring < from)
    }

    fn clockwise(&self, key: &str) -> impl Iterator<Item = &Candidate> {
        let start = self.ring_start(key);
        self.nodes[start..].iter().chain(&self.nodes[..start])
    }

    fn refreshers(&self, pool: &Pool, now: Millis) -> impl Iterator<Item = &Candidate> {
        self.clockwise(pool.as_str()).filter(move |candidate| candidate.record.is_candidate(now, None)).take(REFRESHERS)
    }

    fn gossip_targets(&self, pool: &Pool, reader: &str, now: Millis) -> Vec<Candidate> {
        if let Some(&mine) = self.node_positions.get(&NodeId::new(reader)) {
            let start = self.ring_start(pool.as_str());
            let len = self.nodes.len();
            let mut slot = (mine + len - start) % len;
            let mut targets = Vec::new();
            while slot >= REFRESHERS {
                slot = (slot - REFRESHERS) / GOSSIP_FANOUT;
                let parent = &self.nodes[(start + slot) % len];
                if parent.record.is_candidate(now, None) { targets.push(parent.clone()); }
            }
            if !targets.is_empty() { return targets; }
        }
        self.clockwise(reader).filter(|candidate| candidate.key.node.as_str() != reader && candidate.record.is_candidate(now, None))
            .take(REFRESHERS).cloned().collect()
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
        self.background_owner(key, now).is_some_and(|candidate| candidate.key.node == *node)
    }

    pub(crate) fn background_owner(&self, key: &str, now: Millis) -> Option<Candidate> {
        let start = self.ring_start(key);
        let mut clockwise = self.nodes[start..].iter().chain(&self.nodes[..start]);
        let ranked = order(key, clockwise.by_ref().take(K).cloned().collect(), now, None);
        ranked.into_iter().next().or_else(|| {
            self.repair_expiry.first_live_from(start, now).or_else(|| self.repair_expiry.first_live_from(0, now))
                .map(|index| self.nodes[index].clone())
        })
    }

    pub(crate) fn background_candidate_interval(&self, node: &NodeId, now: Millis) -> Option<(&str, &str)> {
        let &mine = self.node_positions.get(node)?;
        let current = &self.nodes[mine];
        if !current.record.is_candidate(now, None) { return None; }
        let len = self.nodes.len();
        let lower = self.repair_expiry.last_live_before(mine, now)
            .or_else(|| self.repair_expiry.last_live_before(len, now)).unwrap_or(mine);
        let prior_live = if mine == lower { len } else { (mine + len - lower) % len };
        let start = (mine + len - prior_live.max(K.min(len))) % len;
        Some((self.nodes[start].key.ring.as_str(), current.key.ring.as_str()))
    }

    pub(crate) fn head_repair_interval(&self, node: &NodeId, now: Millis) -> Option<(&str, &str)> {
        let &mine = self.node_positions.get(node)?;
        let current = &self.nodes[mine];
        if !current.record.is_candidate(now, None) { return None; }
        let ring = current.key.ring.as_str();
        if let Some(previous) = self.repair_expiry.last_live_before(mine, now) {
            let previous = self.nodes[previous].key.ring.as_str();
            return (previous != ring).then_some((previous, ring));
        }
        let previous = self.repair_expiry.last_live_before(self.nodes.len(), now)?;
        Some((self.nodes[previous].key.ring.as_str(), ring))
    }
}

impl Membership {
    pub fn pool(&self, pool: &Pool) -> Option<Arc<PoolSnapshot>> { self.pools.read().get(pool).cloned() }

    fn replace(&self, pool: &Pool, current: Option<&PoolSnapshot>, next: Option<PoolSnapshot>) {
        let mut pools = self.pools.write();
        if pools.get(pool).map(|view| &view.version) != current.map(|view| &view.version) { return; }
        if let Some(next) = next {
            pools.insert(pool.clone(), Arc::new(next));
        } else {
            pools.remove(pool);
        }
    }

    pub(crate) async fn refresh_authority(&self, registers: &Registers, pool: &Pool) -> Result<()> {
        let current = self.pool(pool);
        let known = current.as_ref().map(|view| &view.version);
        match registers.members().snapshot(pool, known).await? {
            SnapshotRead::Changed(observed) => {
                let view = PoolSnapshot::decode(observed.tag, observed.value)?;
                self.replace(pool, current.as_deref(), Some(view));
            }
            SnapshotRead::Missing => self.replace(pool, current.as_deref(), None),
            SnapshotRead::Unchanged => {}
        }
        Ok(())
    }

    async fn gossip_with(&self, client: &MembershipClient, pool: &Pool, targets: Vec<Candidate>, clock: &dyn Clock) -> bool {
        let current = self.pool(pool);
        for target in targets {
            match client.follow(pool, &target, current.as_deref(), clock).await {
                Ok(Some(next)) => {
                    self.replace(pool, current.as_deref(), Some(next));
                    return true;
                }
                Ok(None) => return true,
                Err(error) => tracing::debug!(code = %error.code, node = %target.key.node, "Could not follow pool membership peer"),
            }
        }
        false
    }

    async fn follow(&self, registers: &Registers, client: &MembershipClient, pool: &Pool, reader: &str, clock: &dyn Clock) -> Result<()> {
        let now = clock.unix_millis();
        if let Some(view) = self.pool(pool)
            && view.refresh_by > now
            && self.gossip_with(client, pool, view.gossip_targets(pool, reader, now), clock).await
        { return Ok(()); }
        let recovery_key = format!("{reader}/{}", now / crate::lifecycle::millis(POLL_EVERY));
        let targets = registers.members().live_nodes_from(pool, &recovery_key, REFRESHERS, now).await?;
        let targets = targets.into_iter().filter(|target| target.key.node.as_str() != reader).collect();
        self.gossip_with(client, pool, targets, clock).await;
        Ok(())
    }

    pub async fn refresh_node(
        &self, registers: &Registers, client: &MembershipClient, pool: &Pool, node: &NodeId,
        clock: &dyn Clock, heartbeat: Duration, draining: bool,
    ) -> Result<()> {
        if draining {
            return self.follow(registers, client, pool, node.as_str(), clock).await;
        }
        let now = clock.unix_millis();
        let current = self.pool(pool);
        let refreshes = if let Some(view) = current.as_ref().filter(|view| view.refresh_by > now) {
            view.refreshers(pool, now).any(|candidate| candidate.key.node == *node)
        } else {
            registers.members().live_nodes_from(pool, pool.as_str(), REFRESHERS, now).await?
                .into_iter().any(|candidate| candidate.key.node == *node)
        };
        if !refreshes {
            return self.follow(registers, client, pool, node.as_str(), clock).await;
        }
        self.refresh_authority(registers, pool).await?;
        let current = self.pool(pool);
        let now = clock.unix_millis();
        if current.as_ref().is_some_and(|view| view.refresh_by > now && (
            view.refresh_by > now.saturating_add(crate::lifecycle::millis(heartbeat))
            || view.refreshers(pool, now).next().is_none_or(|first| first.key.node != *node)
        )) { return Ok(()); }
        self.publish(registers, pool, current.as_deref(), clock, heartbeat).await
    }

    async fn publish(
        &self, registers: &Registers, pool: &Pool, current: Option<&PoolSnapshot>, clock: &dyn Clock, heartbeat: Duration,
    ) -> Result<()> {
        let mut keys = registers.members().member_keys(pool).await?.into_iter();
        let mut reads = tokio::task::JoinSet::new();
        let mut members = Vec::new();
        loop {
            while reads.len() < 32 {
                let Some(key) = keys.next() else { break; };
                let (registers, pool) = (registers.clone(), pool.clone());
                reads.spawn(async move {
                    Ok::<_, rtdb_value::error::Anomaly>(registers.members().member(&pool, &key).await?.map(|record| (key, record)))
                });
            }
            let Some(observed) = reads.join_next().await else { break; };
            if let Some(record) = observed.map_err(|error| rtdb_value::error::Anomaly::fault("rtdb.multi/member-read", error.to_string()))?? {
                members.push(record);
            }
        }
        let now = clock.unix_millis();
        members.retain(|(_, record)| record.expires_at > now);
        let refresh_by = now.saturating_add(crate::lifecycle::millis(heartbeat).saturating_mul(2))
            .max(current.map_or(0, |view| view.refresh_by.saturating_add(1)));
        let snapshot = MembershipSnapshot { refresh_by, members };
        let encoded = snapshot.encode()?;
        gossip::snapshot_size(encoded.len())?;
        if let Some(tag) = registers.members().put_encoded_snapshot(pool, current.map(|view| &view.version), encoded.clone()).await?.applied() {
            self.replace(pool, current, Some(PoolSnapshot::new(tag, snapshot, encoded)));
        }
        Ok(())
    }
}

pub async fn run_pool(membership: &Membership, registers: &Registers, client: &MembershipClient, pool: &Pool, reader: &str, clock: &dyn Clock, cancellation: CancellationToken) {
    let mut ticks = interval(POLL_EVERY);
    cancellation.run_until_cancelled(async {
        loop {
            ticks.tick().await;
            if let Err(error) = membership.follow(registers, client, pool, reader, clock).await {
                tracing::warn!(code = %error.code, %pool, "Could not follow pool membership");
            }
        }
    }).await;
}

pub async fn run_cell(membership: &Membership, registers: &Registers, client: &MembershipClient, clock: &dyn Clock, cancellation: CancellationToken) {
    let reader = uuid::Uuid::new_v4().to_string();
    let mut pools = BTreeSet::new();
    let mut ticks = interval(POLL_EVERY);
    let mut discovery = interval(DISCOVER_EVERY);
    cancellation.run_until_cancelled(async {
        loop {
            tokio::select! {
                biased;
                _ = discovery.tick() => {
                    match registers.members().snapshot_pools().await {
                        Ok(found) => {
                            pools = found.into_iter().collect();
                            membership.pools.write().retain(|pool, _| pools.contains(pool));
                        }
                        Err(error) => tracing::warn!(code = %error.code, "Could not discover cell pools"),
                    }
                }
                _ = ticks.tick() => {
                    let reader = reader.as_str();
                    stream::iter(&pools).for_each_concurrent(CELL_REFRESH_CONCURRENCY, |pool| async move {
                        if let Err(error) = membership.follow(registers, client, pool, reader, clock).await {
                            tracing::warn!(code = %error.code, %pool, "Could not follow pool membership");
                        }
                    }).await;
                }
            }
        }
    }).await;
}

pub(crate) fn interval(every: Duration) -> tokio::time::Interval {
    let mut ticks = tokio::time::interval(every);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticks
}

#[cfg(test)]
mod tests {
    use rtdb_identity::SystemClock;
    use rtdb_testkit::identity::FakeAuthority;
    use rtdb_testkit::memory_store::MemoryStore;
    use crate::registers::member::MemberRole;

    use super::*;

    fn view(tag: &str, snapshot: MembershipSnapshot) -> PoolSnapshot {
        let encoded = snapshot.encode().unwrap();
        PoolSnapshot::new(Tag::new(tag.into()), snapshot, encoded)
    }
    fn node_record(expires_at: Millis) -> MemberRecord {
        MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "127.0.0.1:0".into(), key_digest: "aa".into(),
            peer_cache: None, cache: None, reads_up_to: 2, draining: false, utilization: 0.0, expires_at,
        }
    }

    #[test]
    fn head_repair_intervals_transfer_at_expiry_and_omit_draining_nodes() {
        let member = |node: &str, position: u64, expires_at, draining| {
            (MemberKey { ring: format!("{position:016x}"), node: NodeId::new(node) },
                MemberRecord { draining, ..node_record(expires_at) })
        };
        let members = vec![
            member("first", 1, 100, false),
            member("draining", 2, 100, true),
            member("expiring", 3, 10, false),
            member("last", 4, 20, false),
        ];
        let pool = view("ring", MembershipSnapshot { refresh_by: 50, members });
        let interval = |node, now| pool.head_repair_interval(&NodeId::new(node), now);
        assert_eq!(interval("first", 9), Some(("0000000000000004", "0000000000000001")));
        assert_eq!(interval("draining", 9), None);
        assert_eq!(interval("expiring", 9), Some(("0000000000000001", "0000000000000003")));
        assert_eq!(interval("expiring", 10), None);
        assert_eq!(interval("last", 10), Some(("0000000000000001", "0000000000000004")));
        assert_eq!(interval("first", 20), Some(("0000000000000001", "0000000000000001")));
    }

    #[test]
    fn membership_gossip_spreads_direct_followers_over_the_ring() {
        let pool = Pool::new("p");
        let members = (0..4096).map(|id| (crate::rank::uncached(&format!("node-{id}")), node_record(100))).collect();
        let view = view("first", MembershipSnapshot { refresh_by: 50, members });
        let refreshers: BTreeSet<_> = view.refreshers(&pool, 1).map(|candidate| candidate.key.node.clone()).collect();
        assert_eq!(refreshers.len(), REFRESHERS);
        let mut children = BTreeMap::<NodeId, usize>::new();
        for candidate in view.live_nodes(1).filter(|candidate| !refreshers.contains(&candidate.key.node)) {
            let targets = view.gossip_targets(&pool, candidate.key.node.as_str(), 1);
            assert!(refreshers.contains(&targets.last().unwrap().key.node));
            *children.entry(targets[0].key.node.clone()).or_default() += 1;
        }
        assert!(children.len() > REFRESHERS);
        assert!(children.values().all(|count| *count <= GOSSIP_FANOUT));
    }

    #[tokio::test]
    async fn membership_non_refreshers_do_not_read_the_authoritative_version() {
        let authority = FakeAuthority::new(Arc::new(SystemClock), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let client = MembershipClient::new("cell", authority.trust()).unwrap();
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let now = SystemClock.unix_millis();
        let snapshot = MembershipSnapshot {
            refresh_by: now + 30_000,
            members: (0..8).map(|id| (crate::rank::uncached(&format!("node-{id}")), node_record(now + 60_000))).collect(),
        };
        let tag = registers.members().put_snapshot(&pool, None, &snapshot).await.unwrap().applied().unwrap();
        let refresher = Membership::default();
        let follower = Membership::default();
        refresher.refresh_authority(&registers, &pool).await.unwrap();
        follower.refresh_authority(&registers, &pool).await.unwrap();
        let view = follower.pool(&pool).unwrap();
        let publisher = view.refreshers(&pool, now).next().unwrap().key.node.clone();
        let reader = view.clockwise(pool.as_str()).nth(REFRESHERS).unwrap().key.node.clone();
        let next = MembershipSnapshot { refresh_by: snapshot.refresh_by + 1, ..snapshot };
        let next = registers.members().put_snapshot(&pool, Some(&tag), &next).await.unwrap().applied().unwrap();
        follower.refresh_node(&registers, &client, &pool, &reader, &SystemClock, Duration::from_secs(10), false).await.unwrap();
        refresher.refresh_node(&registers, &client, &pool, &publisher, &SystemClock, Duration::from_secs(10), false).await.unwrap();
        assert!(Arc::ptr_eq(&view, &follower.pool(&pool).unwrap()));
        assert_eq!(refresher.pool(&pool).unwrap().version, next);
    }

    #[tokio::test]
    async fn membership_recovers_from_an_expired_snapshot_using_live_advertisements() {
        let authority = FakeAuthority::new(Arc::new(SystemClock), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let client = MembershipClient::new("cell", authority.trust()).unwrap();
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let now = SystemClock.unix_millis();
        let expired = NodeId::new("expired");
        let replacement = NodeId::new("live");
        let expired_record = node_record(now - 1);
        let old_key = registers.members().advertise_member(&pool, &expired, &expired_record).await.unwrap();
        let old = MembershipSnapshot { refresh_by: now - 1, members: vec![(old_key, expired_record)] };
        let prior = registers.members().put_snapshot(&pool, None, &old).await.unwrap().applied().unwrap();
        registers.members().advertise_member(&pool, &replacement, &node_record(now + 60_000)).await.unwrap();

        let membership = Membership::default();
        membership.refresh_node(&registers, &client, &pool, &replacement, &SystemClock, Duration::from_secs(10), false).await.unwrap();
        let current = membership.pool(&pool).unwrap();
        assert_ne!(current.version, prior);
        assert_eq!(current.live_nodes(now).map(|node| &node.key.node).collect::<Vec<_>>(), vec![&replacement]);
    }

    #[test]
    fn membership_cache_peers_filter_by_zone_drain_and_expiry() {
        let id = uuid::Uuid::from_u128(5);
        let node = NodeId::new(id.to_string());
        let key = MemberKey { ring: ring_position(node.as_str()), node };
        let record = MemberRecord { role: MemberRole::Worker, zone: "a".into(), addr: "localhost:1".into(), key_digest: "aa".into(),
            peer_cache: Some("127.0.0.1:3003".into()), cache: None, reads_up_to: 2, draining: false, utilization: 0.0, expires_at: 20 };
        let drained = MembershipSnapshot { refresh_by: 10, members: vec![(key.clone(), MemberRecord { draining: true, ..record.clone() })] };
        let draining = view("draining", drained);
        assert!(draining.cache_peers("a", 5).is_empty());
        let active = view("active", MembershipSnapshot { refresh_by: 10, members: vec![(key, record)] });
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
        let snapshot = view("snapshot", MembershipSnapshot { refresh_by: 10, members });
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
        let snapshot = view("snapshot", MembershipSnapshot { refresh_by: 10, members });
        assert!(snapshot.rank(key, 5, None).is_empty());
        assert!(snapshot.ranks_first(&runner, key, 5));
        assert!(!snapshot.ranks_first(&runner, key, 20));
    }

    #[tokio::test]
    async fn placement_uses_new_advertised_pressure_while_background_ownership_stays_stable() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let edge = crate::routing::CellRouter::new(registers.clone(), rtdb_store::directory::Cell::new("c"),
            Duration::from_secs(60), None, &rtdb_testkit::TestHostClock);
        let membership = edge.membership();
        let pool = Pool::new("p");
        let db = rtdb_store::directory::Db(uuid::Uuid::nil());
        let key = db.to_string();
        let now = SystemClock.unix_millis();
        let expires_at = now + 60_000;
        let mut snapshot = MembershipSnapshot {
            refresh_by: expires_at,
            members: ["a", "b"].into_iter().map(|name| (crate::rank::uncached(name), node_record(expires_at))).collect(),
        };
        let version = registers.members().put_snapshot(&pool, None, &snapshot).await.unwrap().applied().unwrap();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        let first = edge.ring(&pool, db)[0].key.clone();
        snapshot.members.iter_mut().find(|(member, _)| *member == first).unwrap().1.utilization = 1.0;
        registers.members().put_snapshot(&pool, Some(&version), &snapshot).await.unwrap().applied().unwrap();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        assert_ne!(edge.ring(&pool, db)[0].key, first);
        assert!(membership.pool(&pool).unwrap().ranks_first(&first.node, &key, now));
    }

    #[test]
    fn connection_keys_reach_beyond_one_candidate_window() {
        let members = (0..3 * K).map(|index| (crate::rank::uncached(&format!("node-{index}")), node_record(20))).collect();
        let snapshot = view("ring", MembershipSnapshot { refresh_by: 10, members });
        let mut selected = BTreeSet::new();
        for port in 10_000..10_256 {
            let candidates = snapshot.rank(&format!("127.0.0.1:{port}"), 5, None);
            assert_eq!(candidates.len(), K);
            selected.insert(candidates[0].key.node.clone());
        }
        assert!(selected.len() > K);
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
        membership.refresh_authority(&registers, &pool).await.unwrap();
        let first = membership.pool(&pool).unwrap();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        assert!(Arc::ptr_eq(&first, &membership.pool(&pool).unwrap()));
        assert!(first.ranks_first(&node, "unknown database", 5));
        assert!(first.rank("unknown database", 5, Some(3)).is_empty());
        assert!(first.rank("unknown database", 20, None).is_empty());
        registers.members().put_snapshot(&pool, Some(&version), &MembershipSnapshot { refresh_by: 11, members: vec![] }).await.unwrap();
        assert!(membership.pool(&pool).unwrap().ranks_first(&node, "unknown database", 5));
        membership.refresh_authority(&registers, &pool).await.unwrap();
        assert!(membership.pool(&pool).unwrap().rank("unknown database", 5, None).is_empty());
    }
}
