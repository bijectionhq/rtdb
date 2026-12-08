use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, stream};
use parking_lot::RwLock;
use rtdb_effects::WallClock;
use rtdb_read_tiers::peer_cache::NodeId as CacheId;
use rtdb_history::admission::{AdmittedSchemas, SchemaInventory};
use rtdb_store::register::{Millis, NodeId, Pool};
use crate::records::{ControlRecords, MemberRecord, PoolSnapshotRecord};
use crate::registers::Registers;
use crate::registers::ring_position;
use rtdb_store::{Tag, TaggedRead};
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use crate::rank::{Candidate, K, MemberKey, order, placement_order};

pub mod agent;
pub(crate) mod gossip;
pub mod pool;
pub mod renew_step;
pub mod snapshot_step;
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
    version_number: u64,
    refresh_by: Millis,
    encoded: Bytes,
    nodes: Vec<Candidate>,
    node_positions: BTreeMap<NodeId, usize>,
    repair_expiry: RingExpiry,
    pub(crate) workers: Vec<MemberRecord>,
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
            if !node.record.draining() { latest[leaves + index] = node.record.expires_at_millis; }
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
        let snapshot = ControlRecords::decode_snapshot(&encoded)?;
        Ok(Self::new(version, snapshot, encoded))
    }

    fn new(version: Tag, snapshot: PoolSnapshotRecord, encoded: Bytes) -> Self {
        let mut cache_zones = BTreeMap::<String, CachePeers>::new();
        for record in &snapshot.members {
            if record.draining() { continue; }
            let Some(addr) = record.peer_cache().and_then(|addr| addr.parse().ok()) else { continue; };
            let Ok(id) = uuid::Uuid::try_parse(record.rank_id()) else { continue; };
            let expires_at = record.expires_at_millis;
            let peers = cache_zones.entry(record.zone.clone()).or_default();
            peers.entry(CacheId(id.as_u128())).and_modify(|entry| {
                if entry.1 < expires_at { *entry = (addr, expires_at); }
            }).or_insert((addr, expires_at));
        }
        let version_number = snapshot.version;
        let refresh_by = snapshot.refresh_by();
        let mut nodes = Vec::new();
        let mut workers = Vec::new();
        for record in snapshot.members {
            if record.is_node() {
                nodes.push(Candidate::of(record));
            } else if matches!(record.role, crate::records::MemberRole::Worker { .. }) {
                workers.push(record);
            }
        }
        nodes.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let node_positions = nodes.iter().enumerate().map(|(index, candidate)| (candidate.key.node.clone(), index)).collect();
        let repair_expiry = RingExpiry::new(&nodes);
        Self { version, version_number, refresh_by, encoded, nodes, node_positions, repair_expiry, workers, cache_zones }
    }

    pub fn live_nodes(&self, now: Millis) -> impl Iterator<Item = &Candidate> {
        self.nodes.iter().filter(move |candidate| candidate.record.expires_at_millis > now)
    }

    pub(crate) fn by_writer(&self, writer_key: [u8; 32], now: Millis) -> Option<&Candidate> {
        self.nodes.iter().find(|candidate| candidate.record.writer_key() == Some(writer_key) && candidate.record.expires_at_millis > now)
    }

    pub(crate) fn contains_node(&self, node: &NodeId, now: Millis) -> bool {
        self.node_positions.get(node).is_some_and(|&index| self.nodes[index].record.expires_at_millis > now)
    }

    pub fn rank(&self, key: &str, now: Millis, schemas: Option<&AdmittedSchemas>) -> Vec<Candidate> {
        placement_order(key, self.clockwise(key).take(K).cloned().collect(), now, schemas)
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

    pub(crate) fn schema_eligible(
        &self,
        node: &NodeId,
        candidate: &SchemaInventory,
        admitted: &AdmittedSchemas,
        now: Millis,
    ) -> bool {
        if self.refresh_by <= now { return false; }
        let Some(&mine) = self.node_positions.get(node) else { return false; };
        if self.nodes[mine].record.expires_at_millis <= now { return false; }
        let len = self.nodes.len();
        let start = (mine + len - K.min(len)) % len;
        let neighbours = self.nodes[start..].iter().chain(&self.nodes[..start]).take((2 * K).min(len));
        let unexpired = neighbours
            .filter(|member| member.record.expires_at_millis > now)
            .filter_map(|member| member.record.schemas())
            .chain(
                self.workers.iter()
                    .filter(|worker| worker.expires_at_millis > now)
                    .filter_map(MemberRecord::schemas),
            );
        admitted.eligible_advertised(candidate, unexpired)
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
        match registers.control_records().read_snapshot_raw(pool, known).await? {
            TaggedRead::Changed(bytes, tag) => {
                let view = PoolSnapshot::decode(tag, bytes)?;
                self.replace(pool, current.as_deref(), Some(view));
            }
            TaggedRead::Missing => self.replace(pool, current.as_deref(), None),
            TaggedRead::Unchanged => {}
        }
        Ok(())
    }

    async fn live_nodes_from(
        records: &ControlRecords, pool: &Pool, from: &str, count: usize, now: Millis,
    ) -> Result<Vec<Candidate>> {
        let start = ring_position(from);
        let mut nodes: Vec<Candidate> = records
            .list_members(pool)
            .await?
            .into_iter()
            .filter(|record| record.is_candidate(now, None))
            .map(Candidate::of)
            .collect();
        nodes.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let offset = nodes.partition_point(|candidate| candidate.key.ring < start);
        Ok(nodes[offset..].iter().chain(&nodes[..offset]).take(count).cloned().collect())
    }

    async fn gossip_with(&self, client: &MembershipClient, pool: &Pool, targets: Vec<Candidate>, wall: &dyn WallClock) -> bool {
        let current = self.pool(pool);
        for target in targets {
            match client.follow(pool, &target, current.as_deref(), wall).await {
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

    async fn follow(&self, registers: &Registers, client: &MembershipClient, pool: &Pool, reader: &str, wall: &dyn WallClock) -> Result<()> {
        let now = wall.now().as_millis().max(0);
        if let Some(view) = self.pool(pool)
            && view.refresh_by > now
            && self.gossip_with(client, pool, view.gossip_targets(pool, reader, now), wall).await
        { return Ok(()); }
        let recovery_key = format!("{reader}/{}", now / crate::lifecycle::millis(POLL_EVERY));
        let targets = Self::live_nodes_from(&registers.control_records(), pool, &recovery_key, REFRESHERS, now).await?;
        let targets = targets.into_iter().filter(|target| target.key.node.as_str() != reader).collect();
        self.gossip_with(client, pool, targets, wall).await;
        Ok(())
    }

    pub async fn refresh_node(
        &self, registers: &Registers, client: &MembershipClient, pool: &Pool, node: &NodeId,
        wall: &dyn WallClock, heartbeat: Duration, draining: bool,
    ) -> Result<()> {
        if draining {
            return self.follow(registers, client, pool, node.as_str(), wall).await;
        }
        let now = wall.now().as_millis().max(0);
        let current = self.pool(pool);
        let refreshes = if let Some(view) = current.as_ref().filter(|view| view.refresh_by > now) {
            view.refreshers(pool, now).any(|candidate| candidate.key.node == *node)
        } else {
            Self::live_nodes_from(&registers.control_records(), pool, pool.as_str(), REFRESHERS, now).await?
                .into_iter().any(|candidate| candidate.key.node == *node)
        };
        if !refreshes {
            return self.follow(registers, client, pool, node.as_str(), wall).await;
        }
        self.refresh_authority(registers, pool).await?;
        let current = self.pool(pool);
        let now = wall.now().as_millis().max(0);
        if current.as_ref().is_some_and(|view| view.refresh_by > now && (
            view.refresh_by > now.saturating_add(crate::lifecycle::millis(heartbeat))
            || view.refreshers(pool, now).next().is_none_or(|first| first.key.node != *node)
        )) { return Ok(()); }
        self.publish(registers, pool, current.as_deref(), wall, heartbeat).await
    }

    async fn publish(
        &self, registers: &Registers, pool: &Pool, current: Option<&PoolSnapshot>, wall: &dyn WallClock, heartbeat: Duration,
    ) -> Result<()> {
        let records = registers.control_records();
        let mut members = records.list_members(pool).await?;
        let now = wall.now().as_millis().max(0);
        members.retain(|record| record.expires_at_millis > now);
        let refresh_by = now.saturating_add(crate::lifecycle::millis(heartbeat).saturating_mul(2))
            .max(current.map_or(0, |view| view.refresh_by.saturating_add(1)));
        let snapshot = PoolSnapshotRecord {
            version: current.map_or(1, |view| view.version_number.saturating_add(1)),
            updated_at_millis: now,
            refresh_by_millis: refresh_by,
            members,
        };
        let encoded = ControlRecords::encode_snapshot(&snapshot)?;
        gossip::snapshot_size(encoded.len())?;
        if let Some(tag) = records.put_snapshot_raw(pool, current.map(|view| &view.version), encoded.clone()).await?.applied() {
            self.replace(pool, current, Some(PoolSnapshot::new(tag, snapshot, encoded)));
        }
        Ok(())
    }
}

pub async fn run_pool(membership: &Membership, registers: &Registers, client: &MembershipClient, pool: &Pool, reader: &str, wall: &dyn WallClock, cancellation: CancellationToken) {
    let mut ticks = interval(POLL_EVERY);
    cancellation.run_until_cancelled(async {
        loop {
            ticks.tick().await;
            if let Err(error) = membership.follow(registers, client, pool, reader, wall).await {
                tracing::warn!(code = %error.code, %pool, "Could not follow pool membership");
            }
        }
    }).await;
}

pub async fn run_cell(membership: &Membership, registers: &Registers, client: &MembershipClient, wall: &dyn WallClock, cancellation: CancellationToken) {
    let reader = uuid::Uuid::new_v4().to_string();
    let mut pools = BTreeSet::new();
    let mut ticks = interval(POLL_EVERY);
    let mut discovery = interval(DISCOVER_EVERY);
    cancellation.run_until_cancelled(async {
        loop {
            tokio::select! {
                biased;
                _ = discovery.tick() => {
                    match registers.control_records().snapshot_pools().await {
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
                        if let Err(error) = membership.follow(registers, client, pool, reader, wall).await {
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
    use rtdb_identity::local::LocalAuthority;
    use rtdb_store::memory::MemoryStore;
    use crate::records::MemberRole;

    use super::*;

    fn view(tag: &str, snapshot: PoolSnapshotRecord) -> PoolSnapshot {
        let encoded = ControlRecords::encode_snapshot(&snapshot).unwrap();
        PoolSnapshot::new(Tag::new(tag.into()), snapshot, encoded)
    }

    fn node_record(node: &str, expires_at: Millis) -> MemberRecord {
        MemberRecord {
            node: NodeId::new(node),
            instance: Default::default(),
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0xaa; 32],
                addr: "127.0.0.1:0".into(),
                peer_cache: None,
                cache: None,
                schemas: Default::default(),
                draining: false,
                utilization: 0.0,
            },
            expires_at_millis: expires_at,
        }
    }

    fn snap(refresh_by: Millis, members: Vec<MemberRecord>) -> PoolSnapshotRecord {
        PoolSnapshotRecord { version: 1, updated_at_millis: 0, refresh_by_millis: refresh_by, members }
    }

    #[test]
    fn membership_gossip_spreads_direct_followers_over_the_ring() {
        let pool = Pool::new("p");
        let members = (0..4096).map(|id| node_record(&format!("node-{id}"), 100)).collect();
        let view = view("first", snap(50, members));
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
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let client = MembershipClient::new("cell", authority.trust()).unwrap();
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let records = registers.control_records();
        let pool = Pool::new("pool");
        let now = wall.now().as_millis().max(0);
        let snapshot = snap(now + 30_000, (0..8).map(|id| node_record(&format!("node-{id}"), now + 60_000)).collect());
        let tag = records.put_snapshot(&pool, None, &snapshot).await.unwrap().applied().unwrap();
        let refresher = Membership::default();
        let follower = Membership::default();
        refresher.refresh_authority(&registers, &pool).await.unwrap();
        follower.refresh_authority(&registers, &pool).await.unwrap();
        let view = follower.pool(&pool).unwrap();
        let publisher = view.refreshers(&pool, now).next().unwrap().key.node.clone();
        let reader = view.clockwise(pool.as_str()).nth(REFRESHERS).unwrap().key.node.clone();
        let next = PoolSnapshotRecord { version: 2, refresh_by_millis: snapshot.refresh_by_millis + 1, ..snapshot };
        let next = records.put_snapshot(&pool, Some(&tag), &next).await.unwrap().applied().unwrap();
        follower.refresh_node(&registers, &client, &pool, &reader, wall.as_ref(), Duration::from_secs(10), false).await.unwrap();
        refresher.refresh_node(&registers, &client, &pool, &publisher, wall.as_ref(), Duration::from_secs(10), false).await.unwrap();
        assert!(Arc::ptr_eq(&view, &follower.pool(&pool).unwrap()));
        assert_eq!(refresher.pool(&pool).unwrap().version, next);
    }

    #[tokio::test]
    async fn membership_recovers_from_an_expired_snapshot_using_live_advertisements() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let client = MembershipClient::new("cell", authority.trust()).unwrap();
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let records = registers.control_records();
        let pool = Pool::new("pool");
        let now = wall.now().as_millis().max(0);
        let expired = NodeId::new("expired");
        let replacement = NodeId::new("live");
        let expired_record = node_record("expired", now - 1);
        records.members().create(&records.member_key(&pool, &expired).unwrap(), &expired_record).await.unwrap();
        let old = snap(now - 1, vec![expired_record]);
        let prior = records.put_snapshot(&pool, None, &old).await.unwrap().applied().unwrap();
        let live_record = node_record("live", now + 60_000);
        records.members().create(&records.member_key(&pool, &replacement).unwrap(), &live_record).await.unwrap();

        let membership = Membership::default();
        membership.refresh_node(&registers, &client, &pool, &replacement, wall.as_ref(), Duration::from_secs(10), false).await.unwrap();
        let current = membership.pool(&pool).unwrap();
        assert_ne!(current.version, prior);
        assert_eq!(current.live_nodes(now).map(|node| &node.key.node).collect::<Vec<_>>(), vec![&replacement]);
    }

    #[test]
    fn membership_cache_peers_filter_by_zone_drain_and_expiry() {
        let id = uuid::Uuid::from_u128(5);
        let node = NodeId::new(id.to_string());
        let worker = |draining| MemberRecord {
            node: node.clone(),
            instance: Default::default(),
            zone: "a".into(),
            role: MemberRole::Worker {
                addr: "localhost:1".into(),
                peer_cache: Some("127.0.0.1:3003".into()),
                cache: None,
                schemas: Default::default(),
                draining,
            },
            expires_at_millis: 20,
        };
        let draining = view("draining", snap(10, vec![worker(true)]));
        assert!(draining.cache_peers("a", 5).is_empty());
        let active = view("active", snap(10, vec![worker(false)]));
        assert_eq!(active.cache_peers("a", 5), vec![(CacheId(id.as_u128()), "127.0.0.1:3003".parse().unwrap())]);
        assert!(active.cache_peers("b", 5).is_empty());
        assert!(active.cache_peers("a", 20).is_empty());
    }

    #[test]
    fn workers_participate_in_schema_eligibility_without_taking_ring_slots() {
        let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
        let advertised = inventory.advertised();
        let admitted = AdmittedSchemas::default();
        let node = NodeId::new("node");
        let worker = NodeId::new("worker");
        let members = vec![
            MemberRecord {
                node: node.clone(),
                instance: Default::default(),
                zone: "a".into(),
                role: MemberRole::Node {
                    writer_key: [0xaa; 32], addr: "localhost:1".into(), peer_cache: None, cache: None,
                    schemas: advertised, draining: false, utilization: 0.0,
                },
                expires_at_millis: 20,
            },
            MemberRecord {
                node: worker,
                instance: Default::default(),
                zone: "a".into(),
                role: MemberRole::Worker {
                    addr: "localhost:1".into(), peer_cache: None, cache: None, schemas: Default::default(), draining: true,
                },
                expires_at_millis: 20,
            },
        ];
        let snapshot = view("snapshot", snap(10, members));
        assert!(!snapshot.schema_eligible(&node, &inventory, &admitted, 5), "worker without write schema blocks eligibility");
        assert!(!snapshot.schema_eligible(&node, &inventory, &admitted, 10), "stale snapshot blocks eligibility");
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
        let members = keys.into_iter().enumerate().map(|(index, key)| MemberRecord {
            node: key.node,
            instance: Default::default(),
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0xaa; 32], addr: "localhost:1".into(), peer_cache: None, cache: None,
                schemas: Default::default(), draining: index < K && index % 2 == 0, utilization: 0.0,
            },
            expires_at_millis: if index < K && index % 2 == 1 { 5 } else { 20 },
        }).collect();
        let snapshot = view("snapshot", snap(10, members));
        assert!(snapshot.rank(key, 5, None).is_empty());
        assert!(snapshot.ranks_first(&runner, key, 5));
        assert!(!snapshot.ranks_first(&runner, key, 20));
    }

    #[tokio::test]
    async fn placement_uses_new_advertised_pressure_while_background_ownership_stays_stable() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let records = registers.control_records();
        let wall = rtdb_effects::system::wall();
        let edge = crate::routing::CellRouter::new(registers.clone(), rtdb_store::register::Cell::new("c"),
            Duration::from_secs(60), None, Arc::clone(&wall));
        let membership = edge.membership();
        let pool = Pool::new("p");
        let db = rtdb_store::register::Db(uuid::Uuid::nil());
        let key = db.to_string();
        let now = wall.now().as_millis().max(0);
        let expires_at = now + 60_000;
        let mut snapshot = snap(expires_at, ["a", "b"].into_iter().map(|name| node_record(name, expires_at)).collect());
        let version = records.put_snapshot(&pool, None, &snapshot).await.unwrap().applied().unwrap();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        let first = edge.ring(&pool, db)[0].key.clone();
        let target = snapshot.members.iter_mut().find(|member| member.node == first.node).unwrap();
        if let MemberRole::Node { utilization, .. } = &mut target.role {
            *utilization = 1.0;
        }
        snapshot.version += 1;
        records.put_snapshot(&pool, Some(&version), &snapshot).await.unwrap().applied().unwrap();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        assert_ne!(edge.ring(&pool, db)[0].key, first);
        assert!(membership.pool(&pool).unwrap().ranks_first(&first.node, &key, now));
    }

    #[test]
    fn connection_keys_reach_beyond_one_candidate_window() {
        let members = (0..3 * K).map(|index| node_record(&format!("node-{index}"), 20)).collect();
        let snapshot = view("ring", snap(10, members));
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
        let records = registers.control_records();
        let pool = Pool::new("p");
        let node = NodeId::new("node");
        let worker = NodeId::new("worker");
        let members = vec![
            node_record("node", 20),
            MemberRecord {
                node: worker,
                instance: Default::default(),
                zone: "a".into(),
                role: MemberRole::Worker {
                    addr: "localhost:1".into(), peer_cache: None, cache: None, schemas: Default::default(), draining: false,
                },
                expires_at_millis: 20,
            },
        ];
        let snapshot = snap(10, members);
        let version = records.put_snapshot(&pool, None, &snapshot).await.unwrap().applied().unwrap();
        let membership = Membership::default();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        let first = membership.pool(&pool).unwrap();
        membership.refresh_authority(&registers, &pool).await.unwrap();
        assert!(Arc::ptr_eq(&first, &membership.pool(&pool).unwrap()));
        let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
        let required = AdmittedSchemas::default()
            .apply(AdmittedSchemas::default().admissions(&inventory).unwrap().unwrap(), &inventory)
            .unwrap();
        assert!(first.ranks_first(&node, "unknown database", 5));
        assert!(first.rank("unknown database", 5, Some(&required)).is_empty());
        assert!(first.rank("unknown database", 20, None).is_empty());
        records.put_snapshot(&pool, Some(&version), &PoolSnapshotRecord { version: 2, updated_at_millis: 0, refresh_by_millis: 11, members: vec![] }).await.unwrap();
        assert!(membership.pool(&pool).unwrap().ranks_first(&node, "unknown database", 5));
        membership.refresh_authority(&registers, &pool).await.unwrap();
        assert!(membership.pool(&pool).unwrap().rank("unknown database", 5, None).is_empty());
    }
}
