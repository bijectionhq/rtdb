//! Bounded `rank` (SPEC r4 §5.3): the first `k` nodes clockwise from `H(key)` on the pool's ring, then ordered by
//! rendezvous score among those `k`. The ring is the pool's nodes only: workers advertise under `member/<pool>/` too,
//! but they never take a candidate slot, so a pool with workers still yields `k` node candidates. Routing, failover
//! and the timer runner read O(k + workers passed) member records, never the whole pool. A stale ring costs a
//! redirect, never safety (T9).

use std::collections::HashSet;

use rtdb_store::directory::registers::ring_position;
use rtdb_store::directory::{FormatVersion, Millis, NodeId, Pool, Registers};
use rtdb_store::directory::registers::member::{MemberKey, MemberRecord, MemberRole};
use rtdb_types::Result;

/// About eight: enough candidates to skip a few draining or expired members without a second listing.
pub const K: usize = 8;

/// One candidate: where it sits on the ring and what it advertised.
#[derive(Clone, Debug, PartialEq)]
pub struct Candidate {
    pub key: MemberKey,
    pub record: MemberRecord,
}

/// Orders ring candidates for `key` by rendezvous score over their rank ids, after the hard filters. Pure.
pub fn order(key: &str, candidates: Vec<Candidate>, now: Millis, format: Option<FormatVersion>) -> Vec<Candidate> {
    let eligible: Vec<Candidate> = candidates.into_iter().filter(|candidate| candidate.record.is_candidate(now, format)).collect();
    let ranked = rtdb_types::affinity::rank(key, &eligible, |candidate| candidate.record.rank_id(&candidate.key.node));
    ranked.into_iter().cloned().collect()
}

/// `rank(key, members)` over the bounded ring of `pool`'s nodes: the first `k` members clockwise from `H(key)` whose
/// record has the `Node` role, then [`order`].
///
/// The member keys do not name the role, so the walk lists `k` keys, reads their records, and lists twice as far
/// while workers (or records gone since the listing) left it short of `k` nodes and the ring has more. Each record is
/// read once; a pool without workers costs one listing and `k` reads, as before.
pub async fn rank(registers: &Registers, pool: &Pool, key: &str, k: usize, now: Millis, format: Option<FormatVersion>) -> Result<Vec<Candidate>> {
    Ok(order(key, nodes_from(registers, pool, &ring_position(key), k).await?, now, format))
}

/// The first `k` node members clockwise from ring position `from`, in ring order, each record read once. Fewer only
/// when the ring holds fewer.
async fn nodes_from(registers: &Registers, pool: &Pool, from: &str, k: usize) -> Result<Vec<Candidate>> {
    let mut seen: HashSet<MemberKey> = HashSet::new();
    let mut nodes = Vec::new();
    let mut window = k.max(1);
    loop {
        let ring = registers.members().ring_from(pool, from, window).await?;
        // Each listing extends the last one clockwise, so the members not yet read are the new ones, in ring order.
        for member in &ring {
            if nodes.len() >= k { break; }
            if !seen.insert(member.clone()) { continue; }
            if let Some(record) = registers.members().member(pool, member).await?
                && record.role == MemberRole::Node
            {
                nodes.push(Candidate { key: member.clone(), record });
            }
        }
        if nodes.len() >= k || ring.len() < window { break; }
        window = window.saturating_mul(2);
    }
    Ok(nodes)
}

/// The member key of a node advertised without a cache: its ring position is its node id's.
pub fn uncached(node: &str) -> MemberKey { MemberKey { ring: ring_position(node), node: NodeId::new(node) } }

fn position(ring: &str) -> u64 { u64::from_str_radix(ring, 16).unwrap_or(0) }

/// How far clockwise `to` lies from `from`.
fn clockwise(from: u64, to: u64) -> u64 { to.wrapping_sub(from) }

/// The ring around one member: its node neighbours, enough to decide every key it ranks first for without reading
/// another record.
#[derive(Clone, Debug, PartialEq)]
pub struct Neighbourhood {
    /// Node candidates in clockwise order: from the `k`-th predecessor, or by position when `whole`.
    nodes: Vec<Candidate>,
    /// `nodes` is the whole ring, so a walk from any key wraps within it.
    whole: bool,
    /// The positions whose first `k` nodes include the member: `(after, through]` clockwise. Unused when `whole`.
    after: u64,
    through: u64,
}

impl Neighbourhood {
    /// `me`'s neighbourhood: the `k` node members counter-clockwise of it, it, and the `k − 1` clockwise. A key whose
    /// ring position lies after the `k`-th predecessor and at or before `me` has `me` among its first `k` nodes, and
    /// all of those `k` are in the neighbourhood; at any other key `me` is not among them. It reads O(k) member records
    /// and, while members are spread by their hashes, lists O(k) keys: the arc behind `me` doubles until it holds `k`
    /// nodes.
    pub async fn of(registers: &Registers, pool: &Pool, me: &MemberKey, k: usize) -> Result<Self> {
        let k = k.max(1);
        let successors = nodes_from(registers, pool, &me.ring, k).await?;
        if successors.len() < k {
            return Ok(Self::whole(successors));
        }
        let mine = position(&me.ring);
        let reach = successors.last().map_or(1, |last| clockwise(mine, position(&last.key.ring)).max(1));
        let mut span = reach.saturating_mul(2);
        let predecessors = loop {
            let before = nodes_between(registers, pool, mine.wrapping_sub(span), mine).await?;
            if before.len() >= k {
                break before[before.len() - k..].to_vec();
            }
            if span == u64::MAX {
                return Ok(Self::whole(before.into_iter().chain(successors).collect()));
            }
            span = span.saturating_mul(2);
        };
        if successors.iter().any(|successor| predecessors.iter().any(|predecessor| predecessor.key == successor.key)) {
            return Ok(Self::whole(predecessors.into_iter().chain(successors).collect()));
        }
        let after = position(&predecessors[0].key.ring);
        Ok(Self { nodes: predecessors.into_iter().chain(successors).collect(), whole: false, after, through: mine })
    }

    /// The node candidates of the neighbourhood, `me` among them once it advertises.
    pub fn nodes(&self) -> &[Candidate] { &self.nodes }

    fn whole(mut nodes: Vec<Candidate>) -> Self {
        nodes.sort_by(|a, b| a.key.cmp(&b.key));
        nodes.dedup_by(|a, b| a.key == b.key);
        Self { nodes, whole: true, after: 0, through: 0 }
    }

    /// Whether `me` ranks first for `key` among the first `k` nodes clockwise from it, as [`rank`] would decide with
    /// no format required. Pure.
    pub fn ranks_first(&self, me: &MemberKey, key: &str, k: usize, now: Millis) -> bool {
        let at = position(&ring_position(key));
        let k = k.max(1);
        let candidates: Vec<Candidate> = if self.whole {
            let start = self.nodes.iter().position(|node| position(&node.key.ring) >= at).unwrap_or(0);
            self.nodes.iter().cycle().skip(start).take(k.min(self.nodes.len())).cloned().collect()
        } else {
            let from = clockwise(self.after, at);
            if from == 0 || from > clockwise(self.after, self.through) { return false; }
            self.nodes.iter().filter(|node| clockwise(self.after, position(&node.key.ring)) >= from).take(k).cloned().collect()
        };
        order(key, candidates, now, None).first().is_some_and(|first| first.key == *me)
    }
}

/// The node members whose ring positions lie in `[from, to)` clockwise, in clockwise order.
async fn nodes_between(registers: &Registers, pool: &Pool, from: u64, to: u64) -> Result<Vec<Candidate>> {
    let end = clockwise(from, to);
    let start = format!("{from:016x}");
    let mut window = K;
    loop {
        let ring = registers.members().ring_from(pool, &start, window).await?;
        let inside = ring.iter().take_while(|member| clockwise(from, position(&member.ring)) < end).count();
        if inside < ring.len() || ring.len() < window {
            let mut nodes = Vec::new();
            for member in &ring[..inside] {
                if let Some(record) = registers.members().member(pool, member).await?
                    && record.role == MemberRole::Node
                {
                    nodes.push(Candidate { key: member.clone(), record });
                }
            }
            return Ok(nodes);
        }
        window = window.saturating_mul(2);
    }
}

/// `key`'s [`rank`] candidates in `pool` other than the member `me`, in rank order: where this node sends a database it
/// gives up (a drain's move, an adapter handoff's seal).
pub async fn successors(registers: &Registers, pool: &Pool, key: &str, me: &NodeId, now: Millis) -> Result<Vec<Candidate>> {
    Ok(rank(registers, pool, key, K, now, None).await?.into_iter().filter(|candidate| candidate.key.node != *me).collect())
}

/// The ring key of a timer prefix: its runner is `rank(prefix_key(hh), members)[0]` (SPEC r4 §5.5).
pub fn prefix_key(pool: &Pool, prefix: u8) -> String { format!("due/{pool}/{prefix:02x}") }

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_store::directory::{FileStore, NodeId};

    use super::*;

    fn candidate(node: &str, draining: bool, expires_at: Millis) -> Candidate { member(node, MemberRole::Node, draining, expires_at) }

    fn member(node: &str, role: MemberRole, draining: bool, expires_at: Millis) -> Candidate {
        Candidate {
            key: MemberKey { ring: ring_position(node), node: NodeId::new(node) },
            record: MemberRecord {
                role, zone: "a".into(), addr: format!("{node}:1"), key_digest: "00".into(), peer_cache: None, cache: None,
                reads_up_to: 1, draining, utilization: 0.0, expires_at,
            },
        }
    }

    #[test]
    fn order_filters_draining_and_expired_and_is_stable_under_removal() {
        let all = vec![candidate("a", false, 10), candidate("b", false, 10), candidate("c", true, 10), candidate("d", false, 1)];
        let ordered = order("db", all.clone(), 5, None);
        assert_eq!(ordered.len(), 2);
        assert!(ordered.iter().all(|candidate| ["a", "b"].contains(&candidate.key.node.as_str())));
        // Removing a member never reorders the others.
        let first = ordered[0].clone();
        let without_second: Vec<_> = all.into_iter().filter(|candidate| candidate.key != ordered[1].key).collect();
        assert_eq!(order("db", without_second, 5, None), vec![first]);
    }

    /// Workers share `member/<pool>/` with the nodes, and outnumber them here: the ring still yields `k` node
    /// candidates, the first `k` nodes clockwise, and no worker.
    #[tokio::test]
    async fn workers_take_no_ring_slot() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("p");
        for index in 0..K + 2 {
            let node = format!("node-{index}");
            registers.members().advertise_member(&pool, &NodeId::new(&node), &member(&node, MemberRole::Node, false, 100).record).await.unwrap();
        }
        for index in 0..4 * K {
            let worker = format!("worker-{index}");
            registers.members().advertise_member(&pool, &NodeId::new(&worker), &member(&worker, MemberRole::Worker, false, 100).record).await.unwrap();
        }
        for key in ["db-1", "db-2", "db-3", "due/p/00"] {
            let ranked = rank(&registers, &pool, key, K, 5, None).await.unwrap();
            assert_eq!(ranked.len(), K, "{key}: k node candidates despite the workers");
            assert!(ranked.iter().all(|candidate| candidate.record.role == MemberRole::Node));
            // They are the first k nodes clockwise from the key.
            let mut nodes: Vec<MemberKey> = registers.members().members(&pool).await.unwrap().into_iter()
                .filter(|(_, record)| record.role == MemberRole::Node).map(|(member, _)| member).collect();
            nodes.sort_by(|a, b| a.ring.cmp(&b.ring));
            let from = ring_position(key);
            let start = nodes.iter().position(|member| member.ring >= from).unwrap_or(0);
            let mut expected: Vec<MemberKey> = nodes.iter().cycle().skip(start).take(K).cloned().collect();
            let mut got: Vec<MemberKey> = ranked.into_iter().map(|candidate| candidate.key).collect();
            expected.sort_by(|a, b| a.ring.cmp(&b.ring));
            got.sort_by(|a, b| a.ring.cmp(&b.ring));
            assert_eq!(got, expected, "{key}");
        }
        // A pool of fewer than k nodes yields them all, after walking the whole ring.
        let small = Pool::new("q");
        for name in ["node-a", "worker-a", "worker-b"] {
            let role = if name.starts_with("node") { MemberRole::Node } else { MemberRole::Worker };
            registers.members().advertise_member(&small, &NodeId::new(name), &member(name, role, false, 100).record).await.unwrap();
        }
        assert_eq!(rank(&registers, &small, "db-1", K, 5, None).await.unwrap().len(), 1);
    }

    /// Every node decides from its own neighbourhood exactly the timer prefixes `rank` gives it, workers and small
    /// pools included, so each prefix has one runner and none is left without.
    #[tokio::test]
    async fn a_neighbourhood_decides_every_prefix_as_rank_does() {
        for (nodes, workers) in [(1, 0), (3, 2), (K - 1, 3), (K, 0), (K + 1, 4), (2 * K - 1, 0), (5 * K, 7)] {
            let registers = Registers::new(Arc::new(FileStore::in_memory()));
            let pool = Pool::new("p");
            for index in 0..nodes {
                let node = format!("node-{index}");
                registers.members().advertise_member(&pool, &NodeId::new(&node), &member(&node, MemberRole::Node, false, 100).record).await.unwrap();
            }
            for index in 0..workers {
                let worker = format!("worker-{index}");
                registers.members().advertise_member(&pool, &NodeId::new(&worker), &member(&worker, MemberRole::Worker, false, 100).record).await.unwrap();
            }
            let mut runners = vec![0usize; 256];
            for index in 0..nodes {
                let me = uncached(&format!("node-{index}"));
                let around = Neighbourhood::of(&registers, &pool, &me, K).await.unwrap();
                for prefix in 0..=255u8 {
                    let key = prefix_key(&pool, prefix);
                    let first = rank(&registers, &pool, &key, K, 5, None).await.unwrap().into_iter().next().map(|first| first.key);
                    assert_eq!(around.ranks_first(&me, &key, K, 5), first.as_ref() == Some(&me), "{nodes} nodes, {key}");
                    if around.ranks_first(&me, &key, K, 5) { runners[prefix as usize] += 1; }
                }
            }
            assert!(runners.iter().all(|count| *count == 1), "{nodes} nodes: every prefix has exactly one runner");
        }
    }
}
