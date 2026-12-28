//! The processes that advertised themselves in one pool, for an operator that asks which builds are left.
//!
//! The published summary answers who may take work, so it drops a member whose lease expired. That process may still
//! run: a lapsed agent renews again and drains nothing. This reads the members' own records, which only a clean stop
//! removes. A member missing here is therefore no evidence that its process ended. An operator who knows that a crashed
//! process ended states it on its record, and it is then listed as ended.

use bijection_effects::{Monotonic, WallClock};
use rtdb_cell_registers::records::{ControlRecords, EndEvidence, MemberCensusRequest, MemberRecord, MemberRole};
use rtdb_store::register::{Millis, NodeId, Pool, RegisterRead};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use super::Membership;

#[path = "population_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod population_step;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdvertisedRole {
    Node,
    Worker,
    Control,
    Follower,
    AnalyticalReader,
}

impl From<&MemberRole> for AdvertisedRole {
    fn from(role: &MemberRole) -> Self {
        match role {
            MemberRole::Node { .. } => Self::Node,
            MemberRole::Worker { .. } => Self::Worker,
            MemberRole::Control { .. } => Self::Control,
            MemberRole::Follower { .. } => Self::Follower,
            MemberRole::AnalyticalReader { .. } => Self::AnalyticalReader,
        }
    }
}

/// What a member's own record says about it at the time of the read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdvertisedStanding {
    Current,
    Draining,
    /// Its lease expired without a clean stop. The process may be gone, paused or cut off, and may resume.
    Lapsed,
    /// An operator stated that this instance ended. It can never renew again.
    Ended,
}

impl From<population_step::Standing> for AdvertisedStanding {
    fn from(standing: population_step::Standing) -> Self {
        match standing {
            population_step::Standing::Current => Self::Current,
            population_step::Standing::Draining => Self::Draining,
            population_step::Standing::Lapsed => Self::Lapsed,
            population_step::Standing::Ended => Self::Ended,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdvertisedMember {
    pub node: NodeId,
    pub instance: uuid::Uuid,
    pub role: AdvertisedRole,
    /// The RTDB commit compiled into the process, absent when it states none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    pub standing: AdvertisedStanding,
    pub expires_at_millis: Millis,
    /// The statement behind [`AdvertisedStanding::Ended`], and absent for every other standing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<EndEvidence>,
}

impl AdvertisedMember {
    fn of(record: MemberRecord, now: Millis) -> Self {
        let standing = population_step::standing(record.evidence.is_some(), record.expires_at_millis, now, record.draining());
        Self {
            role: AdvertisedRole::from(&record.role),
            node: record.node,
            instance: record.instance,
            revision: record.revision,
            standing: AdvertisedStanding::from(standing),
            expires_at_millis: record.expires_at_millis,
            evidence: record.evidence,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolPopulation {
    pub pool: Pool,
    pub read_at_millis: Millis,
    /// The membership log version that stood both before and after the members were read. It is 0 when the log moved
    /// meanwhile, for a pool that published none, and for the control pool, whose roster forgets lapsed replicas.
    pub membership: u64,
    /// Whether every advertisement the pool holds was enumerated and read.
    pub complete: bool,
    /// The named members whose record could not be read.
    pub unread: Vec<NodeId>,
    pub members: Vec<AdvertisedMember>,
}

impl Membership {
    /// Settles the data member `node` of `pool` as ended, on an operator's statement about exactly `instance`.
    pub async fn settle_ended(
        records: &ControlRecords, pool: &Pool, node: &NodeId, instance: uuid::Uuid, evidence: EndEvidence,
        wall: &dyn WallClock,
    ) -> Result<AdvertisedMember> {
        let settled = records.member_standing(pool, node).settle_ended(instance, evidence, wall).await?;
        Ok(AdvertisedMember::of(settled, rtdb_cell_registers::timing::wall_millis(wall)))
    }

    /// Reads `pool`'s population from its members' own records, and those the published log names besides.
    pub async fn population(records: &ControlRecords, pool: &Pool, wall: &dyn WallClock, clock: &dyn Monotonic) -> Result<PoolPopulation> {
        if pool.as_str() == rtdb_identity_records::CONTROL_POOL {
            Self::control_population(records, pool, wall).await
        } else {
            Self::data_population(records, pool, wall, clock).await
        }
    }

    async fn control_population(records: &ControlRecords, pool: &Pool, wall: &dyn WallClock) -> Result<PoolPopulation> {
        let roster = records.read_control_roster().await?;
        let now = rtdb_cell_registers::timing::wall_millis(wall);
        Ok(PoolPopulation {
            pool: pool.clone(),
            read_at_millis: now,
            membership: 0,
            complete: roster.is_some(),
            unread: Vec::new(),
            members: roster.iter().flat_map(|roster| roster.value.members())
                .map(|record| AdvertisedMember::of(record, now)).collect(),
        })
    }

    async fn data_population(records: &ControlRecords, pool: &Pool, wall: &dyn WallClock, clock: &dyn Monotonic) -> Result<PoolPopulation> {
        let before = Self::published(records, pool).await?;
        let known = before.iter().flat_map(|view| view.adverts.iter()).map(|advert| advert.node.clone()).collect();
        let census = records.list_members(pool, MemberCensusRequest::Enumerate(known), clock).await?;
        let after = match records.read_membership_summary(pool, None).await? {
            RegisterRead::Changed(summary) => Some(summary.value.through),
            RegisterRead::Missing | RegisterRead::Unchanged => None,
        };
        let now = rtdb_cell_registers::timing::wall_millis(wall);
        let mut members: Vec<_> = census.members.into_iter().map(|record| AdvertisedMember::of(record, now)).collect();
        members.sort_by(|a, b| a.node.cmp(&b.node));
        Ok(PoolPopulation {
            pool: pool.clone(),
            read_at_millis: now,
            membership: population_step::stood_through(before.map(|view| view.through()), after),
            complete: census.coverage.is_complete(),
            unread: census.unresolved.into_iter().collect(),
            members,
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::records::{CensusCoverage, MemberChange, MembershipDelta, MembershipSummaryRecord};
    use rtdb_effects::manual::FixedWall;
    use rtdb_store::register::RegisterStore;
    use uuid::Uuid;

    use super::*;

    const OLD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const NEW: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn member(node: &str, revision: Option<&str>, expires_at_millis: Millis, draining: bool) -> MemberRecord {
        MemberRecord {
            node: NodeId::new(node),
            instance: Uuid::from_u128(1),
            revision: revision.map(str::to_owned),
            zone: "zone".into(),
            role: MemberRole::Follower { addr: "[fd00::1]:7000".into(), cache: None, schemas: Default::default(), draining },
            expires_at_millis,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        }
    }

    async fn publish(records: &ControlRecords, pool: &Pool, version: u64, members: &[&MemberRecord]) {
        let delta = MembershipDelta {
            version, changes: members.iter().map(|member| MemberChange::Advertised(member.advert())).collect(),
        };
        records.append_membership_delta(pool, &delta).await.unwrap().applied().unwrap();
        let expected = match records.read_membership_summary(pool, None).await.unwrap() {
            RegisterRead::Changed(summary) => Some(summary.tag),
            RegisterRead::Missing | RegisterRead::Unchanged => None,
        };
        records.put_membership_summary(pool, expected.as_ref(), &MembershipSummaryRecord {
            version, coverage: CensusCoverage::Enumerated(0), through: version, checkpoint: 0, log_floor: 0,
            updated_at_millis: 0, refresh_by_millis: 100, leases: members.iter().map(|member| member.lease()).collect(),
        }).await.unwrap().applied().unwrap();
    }

    #[tokio::test]
    async fn a_lapsed_member_outside_the_published_view_still_names_its_build() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("pool");
        let paused = member("paused", Some(OLD), 10, false);
        let live = member("live", Some(NEW), 100, false);
        let leaving = member("leaving", None, 100, true);
        for record in [&paused, &live, &leaving] {
            records.members().create(&records.member_key(&pool, &record.node).unwrap(), record).await.unwrap().applied().unwrap();
        }
        let wall = FixedWall::at_micros(50_000);
        let unpublished = Membership::population(&records, &pool, wall.as_ref(), rtdb_effects::system::monotonic().as_ref()).await.unwrap();
        assert_eq!((unpublished.membership, unpublished.complete, unpublished.members.len()), (0, true, 3));

        publish(&records, &pool, 1, &[&live, &leaving]).await;
        let read = Membership::population(&records, &pool, wall.as_ref(), rtdb_effects::system::monotonic().as_ref()).await.unwrap();
        assert_eq!((read.membership, read.complete, read.unread.len(), read.read_at_millis), (1, true, 0, 50));
        assert_eq!(
            read.members.iter().map(|member| (member.node.as_str(), member.revision.as_deref(), member.standing)).collect::<Vec<_>>(),
            [
                ("leaving", None, AdvertisedStanding::Draining),
                ("live", Some(NEW), AdvertisedStanding::Current),
                ("paused", Some(OLD), AdvertisedStanding::Lapsed),
            ],
        );
    }

    #[tokio::test]
    async fn an_ended_member_stays_listed_with_its_evidence() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("pool");
        let crashed = member("crashed", Some(OLD), 10, false);
        records.members().create(&records.member_key(&pool, &crashed.node).unwrap(), &crashed).await.unwrap().applied().unwrap();
        let wall = FixedWall::at_micros(50_000);
        let evidence = EndEvidence::stated("its task was stopped".into(), "operator.c.ops".into(), 50).unwrap();
        let settled = Membership::settle_ended(
            &records, &pool, &crashed.node, crashed.instance, evidence.clone(), wall.as_ref(),
        ).await.unwrap();
        assert_eq!((settled.standing, settled.evidence.as_ref()), (AdvertisedStanding::Ended, Some(&evidence)));
        let read = Membership::population(&records, &pool, wall.as_ref(), rtdb_effects::system::monotonic().as_ref()).await.unwrap();
        assert_eq!((read.complete, read.members.as_slice()), (true, [settled.clone()].as_slice()));
        let printed = serde_json::to_value(&settled).unwrap();
        assert_eq!(printed["standing"], "ended");
        assert_eq!(printed["evidence"], serde_json::json!({
            "because": "its task was stopped", "by": "operator.c.ops", "at": 50,
        }));
    }

    #[tokio::test]
    async fn a_pool_is_listed_from_its_first_advertisement() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (joining, published) = (Pool::new("joining"), Pool::new("published"));
        let record = member("first", Some(NEW), 100, false);
        records.members().create(&records.member_key(&joining, &record.node).unwrap(), &record).await.unwrap().applied().unwrap();
        publish(&records, &published, 1, &[]).await;
        assert_eq!(records.membership_pools().await.unwrap(), [published.clone()]);
        assert_eq!(records.member_pools().await.unwrap().into_iter().collect::<Vec<_>>(), [joining, published]);
    }

    #[tokio::test]
    async fn the_control_roster_states_builds_and_no_membership_version() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new(rtdb_identity_records::CONTROL_POOL);
        let wall = FixedWall::at_micros(50_000);
        assert!(!Membership::population(&records, &pool, wall.as_ref(), rtdb_effects::system::monotonic().as_ref()).await.unwrap().complete);

        let replica = MemberRecord {
            role: MemberRole::Control { addr: "[::1]:7000".into() }, ..member("control", Some(OLD), 40, false)
        };
        records.member_standing(&pool, &replica.node).cas(None, &replica, 1).await.unwrap().applied().unwrap();
        let read = Membership::population(&records, &pool, wall.as_ref(), rtdb_effects::system::monotonic().as_ref()).await.unwrap();
        assert_eq!((read.membership, read.complete), (0, true));
        let [control] = read.members.as_slice() else { panic!("one control replica") };
        assert_eq!((control.role, control.revision.as_deref(), control.standing),
            (AdvertisedRole::Control, Some(OLD), AdvertisedStanding::Lapsed));
    }
}
