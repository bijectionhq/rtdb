//! Bounded `rank` (SPEC r4 §5.3): the first `k` nodes clockwise from `H(key)` on the pool's ring, then ordered by
//! rendezvous score among those `k`. The ring is the pool's nodes only: workers advertise under `member/<pool>/` too,
//! but they never take a candidate slot, so a pool with workers still yields `k` node candidates. Routing, failover
//! and the timer runner read O(k + workers passed) member records, never the whole pool. A stale ring costs a
//! redirect, never safety (T9).

use std::collections::HashSet;

use rtdb_directory::registers::ring_position;
use rtdb_directory::{FormatVersion, MemberKey, MemberRecord, MemberRole, Millis, NodeId, Pool, Registers};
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
    let ranked = rtdb_affinity::rank(key, &eligible, |candidate| candidate.record.rank_id(&candidate.key.node));
    ranked.into_iter().cloned().collect()
}

/// `rank(key, members)` over the bounded ring of `pool`'s nodes: the first `k` members clockwise from `H(key)` whose
/// record has the `Node` role, then [`order`].
///
/// The member keys do not name the role, so the walk lists `k` keys, reads their records, and lists twice as far
/// while workers (or records gone since the listing) left it short of `k` nodes and the ring has more. Each record is
/// read once; a pool without workers costs one listing and `k` reads, as before.
pub async fn rank(registers: &Registers, pool: &Pool, key: &str, k: usize, now: Millis, format: Option<FormatVersion>) -> Result<Vec<Candidate>> {
    let from = ring_position(key);
    let mut seen: HashSet<MemberKey> = HashSet::new();
    let mut nodes = Vec::new();
    let mut window = k.max(1);
    loop {
        let ring = registers.ring_from(pool, &from, window).await?;
        // Each listing extends the last one clockwise, so the members not yet read are the new ones, in ring order.
        for member in &ring {
            if nodes.len() >= k { break; }
            if !seen.insert(member.clone()) { continue; }
            if let Some(record) = registers.member(pool, member).await?
                && record.role == MemberRole::Node
            {
                nodes.push(Candidate { key: member.clone(), record });
            }
        }
        if nodes.len() >= k || ring.len() < window { break; }
        window = window.saturating_mul(2);
    }
    Ok(order(key, nodes, now, format))
}

/// `key`'s [`rank`] candidates in `pool` other than the member `me`, in rank order: where this node sends a database it
/// gives up (a drain's move, an adapter handoff's claim).
pub async fn successors(registers: &Registers, pool: &Pool, key: &str, me: &NodeId, now: Millis) -> Result<Vec<Candidate>> {
    Ok(rank(registers, pool, key, K, now, None).await?.into_iter().filter(|candidate| candidate.key.node != *me).collect())
}

/// The ring key of a timer prefix: its runner is `rank(prefix_key(hh), members)[0]` (SPEC r4 §5.5).
pub fn prefix_key(pool: &Pool, prefix: u8) -> String { format!("due/{pool}/{prefix:02x}") }

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_directory::{FileStore, NodeId};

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
            registers.advertise_member(&pool, &NodeId::new(&node), &member(&node, MemberRole::Node, false, 100).record).await.unwrap();
        }
        for index in 0..4 * K {
            let worker = format!("worker-{index}");
            registers.advertise_member(&pool, &NodeId::new(&worker), &member(&worker, MemberRole::Worker, false, 100).record).await.unwrap();
        }
        for key in ["db-1", "db-2", "db-3", "due/p/00"] {
            let ranked = rank(&registers, &pool, key, K, 5, None).await.unwrap();
            assert_eq!(ranked.len(), K, "{key}: k node candidates despite the workers");
            assert!(ranked.iter().all(|candidate| candidate.record.role == MemberRole::Node));
            // They are the first k nodes clockwise from the key.
            let mut nodes: Vec<MemberKey> = registers.members(&pool).await.unwrap().into_iter()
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
            registers.advertise_member(&small, &NodeId::new(name), &member(name, role, false, 100).record).await.unwrap();
        }
        assert_eq!(rank(&registers, &small, "db-1", K, 5, None).await.unwrap().len(), 1);
    }
}
