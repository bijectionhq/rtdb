use rtdb_cell_registers::admin::{AdvertisedMember, AdvertisedRole, AdvertisedStanding, PoolPopulation, Reply};
use rtdb_cell_registers::records::{EndEvidence, NodeId, OperatorRequest, PoolKekOrder};

use super::{Answer, optional, p, pool, step, uuid};
use p::member::{Role, Standing};

const _: () = {
    assert!(Role::Node as i32 == 1 && Role::Worker as i32 == 2 && Role::Control as i32 == 3);
    assert!(Role::Follower as i32 == 4 && Role::AnalyticalReader as i32 == 5);
    assert!(Standing::Current as i32 == 1 && Standing::Draining as i32 == 2);
    assert!(Standing::Lapsed as i32 == 3 && Standing::Ended as i32 == 4);
};

fn role_tag(role: AdvertisedRole) -> step::MemberRole {
    use step::MemberRole;
    match role {
        AdvertisedRole::Node => MemberRole::Node,
        AdvertisedRole::Worker => MemberRole::Worker,
        AdvertisedRole::Control => MemberRole::Control,
        AdvertisedRole::Follower => MemberRole::Follower,
        AdvertisedRole::AnalyticalReader => MemberRole::AnalyticalReader,
    }
}

fn member(v: AdvertisedMember) -> p::Member {
    p::Member {
        node: v.node.0, instance: v.instance.as_bytes().to_vec(), revision: v.revision,
        role: step::role_number(role_tag(v.role)),
        standing: match v.standing {
            AdvertisedStanding::Current => Standing::Current,
            AdvertisedStanding::Draining => Standing::Draining,
            AdvertisedStanding::Lapsed => Standing::Lapsed,
            AdvertisedStanding::Ended => Standing::Ended,
        } as i32,
        expires_at_millis: v.expires_at_millis,
        evidence: v.evidence.map(|e| p::EndEvidence { because: e.because, by: e.by, at: e.at }),
    }
}

fn advertised(v: p::Member) -> Option<AdvertisedMember> {
    Some(AdvertisedMember {
        node: NodeId::new(v.node), instance: uuid(v.instance)?, revision: v.revision,
        role: step::member_role(
            v.role, AdvertisedRole::Node, AdvertisedRole::Worker, AdvertisedRole::Control,
            AdvertisedRole::Follower, AdvertisedRole::AnalyticalReader,
        )?,
        standing: step::member_standing(
            v.standing, AdvertisedStanding::Current, AdvertisedStanding::Draining,
            AdvertisedStanding::Lapsed, AdvertisedStanding::Ended,
        )?,
        expires_at_millis: v.expires_at_millis,
        evidence: v.evidence.map(|e| EndEvidence { because: e.because, by: e.by, at: e.at }),
    })
}

impl Answer for p::Membership {
    fn encode_reply(reply: Reply) -> Option<Self> {
        use p::membership::Outcome;
        Some(Self { outcome: Some(match reply {
            Reply::MemberPools { cell, pools } => Outcome::Pools(p::MemberPools {
                cell, pools: pools.into_iter().map(|v| v.0).collect(),
            }),
            Reply::Members(v) => Outcome::Population(p::Population {
                pool: v.pool.0, read_at_millis: v.read_at_millis, membership: v.membership, complete: v.complete,
                unread: v.unread.into_iter().map(|v| v.0).collect(), members: v.members.into_iter().map(member).collect(),
            }),
            _ => return None,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        use p::membership::Outcome;
        Some(match self.outcome? {
            Outcome::Pools(v) => Reply::MemberPools { cell: v.cell, pools: v.pools.into_iter().map(pool).collect() },
            Outcome::Population(v) => Reply::Members(PoolPopulation {
                pool: pool(v.pool), read_at_millis: v.read_at_millis, membership: v.membership, complete: v.complete,
                unread: v.unread.into_iter().map(NodeId::new).collect(),
                members: v.members.into_iter().map(advertised).collect::<Option<_>>()?,
            }),
        })
    }
}

impl Answer for p::SettledMember {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let Reply::MemberSettled { pool, member: v } = reply else { return None };
        Some(Self { pool: pool.0, member: Some(member(v)) })
    }
    fn decode_reply(self) -> Option<Reply> {
        Some(Reply::MemberSettled { pool: pool(self.pool), member: advertised(self.member?)? })
    }
}

fn order(v: PoolKekOrder) -> p::KekOrder {
    let by = |v: OperatorRequest| p::OrderedBy { by: v.by, at: v.at };
    p::KekOrder {
        pool: v.pool.0, replaced: v.replaced, successor: v.successor, ordered: Some(by(v.ordered)), settled: v.settled.map(by),
    }
}

fn kek(v: p::KekOrder) -> Option<PoolKekOrder> {
    let by = |v: p::OrderedBy| OperatorRequest { by: v.by, at: v.at };
    Some(PoolKekOrder {
        pool: pool(v.pool), replaced: v.replaced, successor: v.successor, ordered: by(v.ordered?), settled: v.settled.map(by),
    })
}

impl Answer for p::PoolKek {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let Reply::PoolKek { pool, generation, created_by, unsettled } = reply else { return None };
        Some(Self { pool: pool.0, generation, created_by: created_by.map(order), unsettled: unsettled.map(order) })
    }
    fn decode_reply(self) -> Option<Reply> {
        Some(Reply::PoolKek {
            pool: pool(self.pool), generation: self.generation, created_by: optional(self.created_by, kek)?, unsettled: optional(self.unsettled, kek)?,
        })
    }
}

impl Answer for p::KekOrder {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let Reply::PoolKekRotated { order: v } = reply else { return None };
        Some(order(v))
    }
    fn decode_reply(self) -> Option<Reply> { Some(Reply::PoolKekRotated { order: kek(self)? }) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn membership_requires_a_known_role_and_standing_and_nonzero_instance() {
        let wire = p::Member {
            instance: vec![1; 16], role: Role::Worker as i32, standing: Standing::Lapsed as i32,
            ..Default::default()
        };
        for role in 1..=5 {
            for standing in 1..=4 {
                let record = p::Member { role, standing, ..wire.clone() };
                assert_eq!(member(advertised(record.clone()).unwrap()), record);
            }
        }
        for tag in [-1, 0, 6, i32::MAX] {
            assert!(advertised(p::Member { role: tag, ..wire.clone() }).is_none());
            assert!(advertised(p::Member { standing: tag, ..wire.clone() }).is_none());
        }
        assert!(advertised(p::Member { standing: 5, ..wire.clone() }).is_none());
        assert!(advertised(p::Member { instance: vec![0; 16], ..wire }).is_none());
    }
}
