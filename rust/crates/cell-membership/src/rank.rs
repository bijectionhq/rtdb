//! Bounded `rank` (SPEC r4 §5.3): rendezvous over the first `k` nodes clockwise from `H(key)` on the pool's ring.
//! Placement weights the score by admission headroom.
//! Only the pool's data nodes take slots in the ring.

use rtdb_cell_records::records::MemberRecord;
use rtdb_cell_records::registers::ring_position;
use rtdb_history::admission::AdmittedSchemas;
use rtdb_store::register::{Millis, NodeId};

/// About eight: enough candidates to skip a few draining or expired members without a second listing.
pub const K: usize = 8;

/// One member's place on its pool's ring.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemberKey {
    pub ring: String,
    pub node: NodeId,
}

/// One candidate: where it sits on the ring and what it advertised.
#[derive(Clone, Debug, PartialEq)]
pub struct Candidate {
    pub key: MemberKey,
    pub record: MemberRecord,
}

impl Candidate {
    pub fn of(record: MemberRecord) -> Self {
        let key = MemberKey { ring: ring_position(record.rank_id()), node: record.node.clone() };
        Self { key, record }
    }
}

const RANK_DOMAIN: &[u8] = b"rtdb.cell.rank.v1\0";

/// Orders ring candidates for `key` by rendezvous score over their rank ids, after the hard filters. Pure.
pub fn order(key: &str, candidates: Vec<Candidate>, now: Millis, schemas: Option<&AdmittedSchemas>) -> Vec<Candidate> {
    let eligible: Vec<Candidate> = candidates.into_iter().filter(|candidate| candidate.record.is_candidate(now, schemas)).collect();
    let ranked = rtdb_domain::rendezvous::rank(RANK_DOMAIN, key, &eligible, |candidate| candidate.record.rank_id());
    ranked.into_iter().cloned().collect()
}

pub(crate) fn placement_order(key: &str, candidates: Vec<Candidate>, now: Millis, schemas: Option<&AdmittedSchemas>) -> Vec<Candidate> {
    by_headroom(key, candidates.into_iter().filter(|candidate| candidate.record.is_candidate(now, schemas)).collect())
}

/// Orders the followers a read of `key` is relayed to: rendezvous over every live, undrained follower that reads
/// `schemas`, weighted by headroom as node placement is, so one database's reads settle on the same few followers.
pub(crate) fn follower_order(key: &str, followers: &[Candidate], now: Millis, schemas: Option<&AdmittedSchemas>) -> Vec<Candidate> {
    by_headroom(key, followers.iter().filter(|candidate| candidate.record.is_follower(now, schemas)).cloned().collect())
}

/// The first eight bytes of a score, big-endian.
pub(crate) fn leading_bits(score: &[u8; 32]) -> u64 {
    let [a, b, c, d, e, f, g, h, ..] = *score;
    u64::from_be_bytes([a, b, c, d, e, f, g, h])
}

fn by_headroom(key: &str, eligible: Vec<Candidate>) -> Vec<Candidate> {
    let mut ranked: Vec<_> = eligible.into_iter()
        .map(|candidate| {
            let score = rtdb_domain::rendezvous::score(RANK_DOMAIN, key, candidate.record.rank_id());
            let sample = leading_bits(&score) >> 12;
            let uniform = (sample + 1) as f64 / ((1_u64 << 52) + 1) as f64;
            let headroom = 1.0 - candidate.record.utilization().clamp(0.0, 1.0);
            // Exponential races choose a candidate with probability proportional to its headroom.
            let priority = if headroom > 0.0 { -libm::log(uniform) / headroom } else { f64::INFINITY };
            (priority, score, candidate)
        }).collect();
    ranked.sort_unstable_by(|(priority_a, score_a, a), (priority_b, score_b, b)| {
        priority_a.total_cmp(priority_b).then_with(|| score_b.cmp(score_a)).then_with(|| a.key.cmp(&b.key))
    });
    ranked.into_iter().map(|(_, _, candidate)| candidate).collect()
}

/// A member whose rank id is its node id.
pub fn uncached(node: &str) -> MemberKey { MemberKey { ring: ring_position(node), node: NodeId::new(node) } }

#[cfg(test)]
mod tests {
    use rtdb_cell_records::records::MemberRole;

    use super::*;

    fn candidate(node: &str, draining: bool, expires_at: Millis) -> Candidate {
        Candidate::of(MemberRecord {
            node: NodeId::new(node),
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0; 32],
                addr: format!("{node}:1"),
                client: None,
                serves_cache: false,
                cache: None,
                schemas: Default::default(),
                draining,
            },
            expires_at_millis: expires_at,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        })
    }

    /// Two platforms' logarithms differ in the last bit of ln(3), and every node must rank as its peers do.
    #[test]
    fn a_priority_has_the_same_bits_on_every_platform() {
        assert_eq!(libm::log(3.0).to_bits(), 0x3ff1_93ea_7aad_030a);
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

    #[test]
    fn placement_defers_saturated_nodes_and_preserves_affinity_on_equal_load() {
        let mut candidates = vec![candidate("a", false, 10), candidate("b", false, 10), candidate("draining", true, 10)];
        let affinity = order("db", candidates.clone(), 5, None);
        assert_eq!(placement_order("db", candidates.clone(), 5, None), affinity);
        let first = candidates.iter_mut().find(|candidate| candidate.key == affinity[0].key).unwrap();
        first.record.utilization = 1.0;
        let placed = placement_order("db", candidates, 5, None);
        assert_eq!((&placed[0].key, &placed[1].key), (&affinity[1].key, &affinity[0].key));
    }
}
