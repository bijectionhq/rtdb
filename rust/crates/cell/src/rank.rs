//! Bounded `rank` (SPEC r4 §5.3): the first `k` nodes clockwise from `H(key)` on the pool's ring, then ordered by
//! rendezvous score among those `k`. The ring is the pool's nodes only: workers advertise under `member/<pool>/` too,
//! but they never take a candidate slot. The pool membership snapshot supplies the ring.

use rtdb_store::directory::registers::ring_position;
use rtdb_store::directory::{FormatVersion, Millis, NodeId};
use rtdb_store::directory::registers::member::{MemberKey, MemberRecord};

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

/// A member whose rank id is its node id.
pub fn uncached(node: &str) -> MemberKey { MemberKey { ring: ring_position(node), node: NodeId::new(node) } }

#[cfg(test)]
mod tests {
    use rtdb_store::directory::registers::member::MemberRole;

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

}
