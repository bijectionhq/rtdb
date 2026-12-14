//! Passive admission and ranking of Control registrations for the current roster revision.

use rtdb_blob::Tag;
use rtdb_effects::WallClock;
use rtdb_store::register::{Millis, NodeId, Tagged};
use rtdb_value::error::Result;
use uuid::Uuid;

use crate::records::{ControlRecords, MemberRecord};

use super::Membership;

#[derive(Clone, Copy)]
pub(crate) enum ControlRank<'a> {
    Lifecycle(&'a str),
    RouteAppender(&'a str),
    RegisterDisposal(&'a str),
    ClassBalance(&'a str),
}

pub(crate) enum ControlQuery<'a> {
    Ranked(ControlRank<'a>),
    Exact(&'a NodeId),
}

/// Standing observed in the cell's validated roster at one CAS revision.
#[derive(Clone)]
pub(crate) struct ControlMember {
    member: Tagged<MemberRecord>,
    roster_revision: Tag,
}

impl ControlMember {
    pub(crate) fn node(&self) -> &NodeId { &self.member.value.node }

    pub(crate) fn instance(&self) -> Uuid { self.member.value.instance }

    pub(crate) fn addr(&self) -> &str { self.member.value.addr() }

    pub(crate) fn live_at(&self, now: Millis) -> bool { now < self.member.value.expires_at_millis }

    pub(crate) fn same_registration(&self, current: &Self) -> bool {
        self.node() == current.node()
            && (self.roster_revision == current.roster_revision
                || (self.member.tag == current.member.tag && self.instance() == current.instance()
                    && self.addr() == current.addr()))
    }
}

impl Membership {
    pub(crate) async fn resolve_control(
        records: &ControlRecords, wall: &dyn WallClock, query: ControlQuery<'_>,
    ) -> Result<Vec<ControlMember>> {
        let Some(roster) = records.read_control_roster().await? else { return Ok(Vec::new()); };
        let now = crate::timing::wall_millis(wall);
        let live: Vec<_> = roster.value.live(now)
            .map(|member| ControlMember { member, roster_revision: roster.tag.clone() })
            .collect();
        let ordered = match query {
            ControlQuery::Exact(node) => live.into_iter().filter(|member| member.node() == node).collect(),
            ControlQuery::Ranked(rank) => {
                let (domain, key): (&[u8], &str) = match rank {
                    ControlRank::Lifecycle(key) => (b"rtdb.cell.lifecycle-control.v1\0", key),
                    ControlRank::RouteAppender(pool) => (b"rtdb.cell.route-appender.v1\0", pool),
                    ControlRank::RegisterDisposal(subject) => (b"rtdb.cell.register-disposal.v1\0", subject),
                    ControlRank::ClassBalance(class) => (b"rtdb.cell.class-balancer.v1\0", class),
                };
                rtdb_domain::rendezvous::rank(domain, key, &live, |member| member.member.value.rank_id())
                    .into_iter().cloned().collect()
            }
        };
        Ok(ordered)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_effects::manual::FixedWall;
    use rtdb_store::register::{Pool, RegisterStore};

    use crate::records::MemberRole;

    use super::*;

    #[tokio::test]
    async fn control_resolution_reopens_the_exact_live_registration_at_expiry() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new(rtdb_identity::CONTROL_POOL);
        let node = NodeId::new(Uuid::from_u128(1).to_string());
        let standing = records.member_standing(&pool, &node);
        let mut record = MemberRecord {
            node: node.clone(), instance: Uuid::from_u128(2), zone: "control".into(),
            role: MemberRole::Control { addr: "[::1]:7000".into() },
            expires_at_millis: 20, utilization: 0.0, writer_append_capacity: None, placement_load: None,
        };
        standing.cas(None, &record, 1).await.unwrap().applied().unwrap();
        let earlier = FixedWall::at_micros(19_000);
        let at_expiry = FixedWall::at_micros(20_000);
        let old = Membership::resolve_control(&records, earlier.as_ref(), ControlQuery::Exact(&node))
            .await.unwrap().pop().unwrap();
        assert_eq!(old.instance(), record.instance);
        assert!(Membership::resolve_control(&records, at_expiry.as_ref(), ControlQuery::Ranked(ControlRank::RouteAppender("data")))
            .await.unwrap().is_empty());
        record.instance = Uuid::from_u128(3);
        record.expires_at_millis = 40;
        standing.cas(None, &record, 20).await.unwrap().applied().unwrap();
        let current = Membership::resolve_control(&records, at_expiry.as_ref(), ControlQuery::Exact(&node))
            .await.unwrap().pop().unwrap();
        assert_eq!(current.instance(), record.instance);
        assert_ne!(old.roster_revision, current.roster_revision);
        assert!(!old.same_registration(&current));
    }
}
