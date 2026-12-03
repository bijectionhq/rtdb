//! Bounded `rank` (SPEC r4 §5.3): the first `k` members clockwise from `H(key)` on the pool's ring, read with one
//! listing of `member/<pool>/`, then ordered by rendezvous score among those `k`. Routing, failover and the timer
//! runner read O(k) member records, never the whole pool. A stale ring costs a redirect, never safety (T9).

use rtdb_directory::registers::ring_position;
use rtdb_directory::{FormatVersion, MemberKey, MemberRecord, Millis, Pool, Registers};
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

/// `rank(key, members)` over the bounded ring of `pool`: one listing, then at most `k` record reads.
pub async fn rank(registers: &Registers, pool: &Pool, key: &str, k: usize, now: Millis, format: Option<FormatVersion>) -> Result<Vec<Candidate>> {
    let mut candidates = Vec::new();
    for member in registers.ring_from(pool, &ring_position(key), k).await? {
        if let Some(record) = registers.member(pool, &member).await? {
            candidates.push(Candidate { key: member, record });
        }
    }
    Ok(order(key, candidates, now, format))
}

/// The ring key of a timer prefix: its runner is `rank(prefix_key(hh), members)[0]` (SPEC r4 §5.5).
pub fn prefix_key(pool: &Pool, prefix: u8) -> String { format!("due/{pool}/{prefix:02x}") }

#[cfg(test)]
mod tests {
    use rtdb_directory::NodeId;

    use super::*;

    fn candidate(node: &str, draining: bool, expires_at: Millis) -> Candidate {
        Candidate {
            key: MemberKey { ring: ring_position(node), node: NodeId::new(node) },
            record: MemberRecord {
                role: rtdb_directory::MemberRole::Node, zone: "a".into(), addr: format!("{node}:1"), key_digest: "00".into(), peer_cache: None, cache: None,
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
}
