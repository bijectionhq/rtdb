//! Passive admission and ranking of Control registrations for the current roster revision.

use bijection_effects::WallClock;
use rtdb_store::register::{Millis, NodeId, Tag, Tagged};
use rtdb_value::error::Result;
use uuid::Uuid;

use rtdb_cell_registers::records::{ControlRecords, MemberRecord, MemberTag};

use super::Membership;

#[path = "control_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;
use control_step as step;

#[derive(Clone, Copy)]
pub enum ControlRank<'a> {
    Lifecycle(&'a str),
    RouteAppender(&'a str),
    RegisterDisposal(&'a str),
    ClassBalance(&'a str),
    Reclamation(&'a str),
}

pub enum ControlQuery<'a> {
    Ranked(ControlRank<'a>),
    Exact(&'a NodeId),
}

/// Standing observed in the cell's validated roster at one CAS revision.
#[derive(Clone)]
pub struct ControlMember {
    member: Tagged<MemberRecord, MemberTag>,
    roster_revision: Tag,
}

impl ControlMember {
    pub fn node(&self) -> &NodeId { &self.member.value.node }

    pub fn instance(&self) -> Uuid { self.member.value.instance }

    pub fn addr(&self) -> &str { self.member.value.addr() }

    pub fn expires_at(&self) -> Millis { self.member.value.expires_at_millis }

    pub fn live_at(&self, now: Millis) -> bool { step::is_live(now, self.member.value.expires_at_millis) }

    pub fn same_registration(&self, current: &Self) -> bool {
        let same_seat = step::is_same_seat(
            self.member.tag == current.member.tag, self.instance() == current.instance(), self.addr() == current.addr(),
        );
        step::is_same_registration(self.node() == current.node(), self.roster_revision == current.roster_revision, same_seat)
    }
}

impl<'a> ControlRank<'a> {
    /// The domain of the draw and the key that it is over.
    fn draw(self) -> (&'static [u8], &'a str) {
        match self {
            Self::Lifecycle(key) => (b"rtdb.cell.lifecycle-control.v1\0", key),
            Self::RouteAppender(pool) => (b"rtdb.cell.route-appender.v1\0", pool),
            Self::RegisterDisposal(subject) => (b"rtdb.cell.register-disposal.v1\0", subject),
            Self::ClassBalance(class) => (b"rtdb.cell.class-balancer.v1\0", class),
            Self::Reclamation(cell) => (b"rtdb.cell.reclamation.v1\0", cell),
        }
    }

    fn order(self, live: &[ControlMember]) -> Vec<ControlMember> {
        let (domain, key) = self.draw();
        rtdb_domain::rendezvous::rank(domain, key, live, |member| member.member.value.rank_id()).into_iter().cloned().collect()
    }
}

impl ControlQuery<'_> {
    fn select(self, live: Vec<ControlMember>) -> Vec<ControlMember> {
        match self {
            Self::Exact(node) => live.into_iter().filter(|member| member.node() == node).collect(),
            Self::Ranked(rank) => rank.order(&live),
        }
    }
}

async fn roster_still_current(records: &ControlRecords, query: &ControlQuery<'_>, revision: &Tag) -> Result<bool> {
    if !matches!(query, ControlQuery::Ranked(ControlRank::Reclamation(_))) { return Ok(true); }
    let current = records.read_control_roster().await?;
    Ok(step::roster_stands(current.map(|roster| roster.tag == *revision)))
}

impl Membership {
    pub async fn resolve_control(
        records: &ControlRecords, wall: &dyn WallClock, query: ControlQuery<'_>,
    ) -> Result<Vec<ControlMember>> {
        let Some(roster) = records.read_control_roster().await? else { return Ok(Vec::new()); };
        let now = rtdb_cell_registers::timing::wall_millis(wall);
        // Bracket the lease test with the same authoritative roster revision. A
        // delayed first read must not combine an old ranking with a later clock.
        if !roster_still_current(records, &query, &roster.tag).await? { return Ok(Vec::new()); }
        let live: Vec<_> = roster.value.live(now)
            .map(|member| ControlMember { member, roster_revision: roster.tag.clone() })
            .collect();
        Ok(query.select(live))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_effects::manual::FixedWall;
    use rtdb_store::register::{Pool, RegisterStore};

    use rtdb_cell_registers::records::MemberRole;

    use super::*;

    #[tokio::test]
    async fn control_resolution_reopens_the_exact_live_registration_at_expiry() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new(rtdb_identity_records::CONTROL_POOL);
        let node = NodeId::new(Uuid::from_u128(1).to_string());
        let standing = records.member_standing(&pool, &node);
        let mut record = MemberRecord {
            node: node.clone(), instance: Uuid::from_u128(2), revision: None, zone: "control".into(),
            role: MemberRole::Control { addr: "[::1]:7000".into() },
            expires_at_millis: 20, utilization: 0.0, writer_append_capacity: None, placement_load: None, evidence: None,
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
