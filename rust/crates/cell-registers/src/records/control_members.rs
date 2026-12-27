//! The control pool's live advertisements share one conditional roster.

use std::collections::BTreeMap;

use rtdb_identity::CONTROL_POOL;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_members_step;
use control_members_step::{EndAnswer, StandingPlace, Withdrawal, WriteRoute, end_answer, held_seat, names_instance, record_expectation, roster_changed, standing_place, withdrawal, write_route};

use super::{*, member_end_step::{EndRefused, HeldMember, ending}, roster_step::{HeldSeat, seating, stays}};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlMembers(
    #[serde(deserialize_with = "decode_control_members")] BTreeMap<NodeId, ControlLease>,
);

impl ControlMembers {
    /// Gives the seat of `node` to `lease`, or takes it away.
    fn seat(&mut self, node: &NodeId, lease: Option<&ControlLease>) {
        match lease {
            Some(lease) => drop(self.0.insert(node.clone(), lease.clone())),
            None => drop(self.0.remove(node)),
        }
    }
}

/// The random name of one write of a seat in the control roster. The provider's tag is of the whole roster, which another
/// seat's renewal changes too, so each write names itself inside its lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeatRegistration(String);

/// What the standing of one member was read or written at.
///
/// A member of a data pool has a record of its own, and the tag of that record's write. A control member is a part of the
/// roster's record, and its [`SeatRegistration`] is no [`Tag`]: the store takes it for no write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemberTag {
    Record(Tag),
    Seat(SeatRegistration),
}

impl MemberTag {
    fn record(&self) -> Option<&Tag> {
        match self {
            Self::Record(tag) => Some(tag),
            Self::Seat(_) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlLease {
    #[serde(serialize_with = "encode_registration", deserialize_with = "decode_registration")]
    registration: SeatRegistration,
    instance: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    #[serde(deserialize_with = "decode_endpoint")]
    addr: String,
    zone: String,
    expires_at_millis: Millis,
}

fn encode_registration<S: serde::Serializer>(registration: &SeatRegistration, output: S) -> std::result::Result<S::Ok, S::Error> {
    output.serialize_str(&registration.0)
}

fn decode_registration<'de, D: serde::Deserializer<'de>>(input: D) -> std::result::Result<SeatRegistration, D::Error> {
    String::deserialize(input).map(SeatRegistration)
}

fn decode_control_members<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<BTreeMap<NodeId, ControlLease>, D::Error> {
    struct ControlMembersVisitor;

    impl<'de> serde::de::Visitor<'de> for ControlMembersVisitor {
        type Value = BTreeMap<NodeId, ControlLease>;

        fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            out.write_str("one control lease per node")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut entries: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut members = BTreeMap::new();
            while let Some((node, lease)) = entries.next_entry()? {
                if members.insert(node, lease).is_some() {
                    return Err(serde::de::Error::custom(
                        "a control roster contains a duplicate node",
                    ));
                }
            }
            Ok(members)
        }
    }

    input.deserialize_map(ControlMembersVisitor)
}

fn decode_endpoint<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<String, D::Error> {
    let addr = String::deserialize(input)?;
    rtdb_domain::member_endpoint::check_member_endpoint(&addr).map_err(serde::de::Error::custom)?;
    Ok(addr)
}

impl ControlLease {
    fn member(&self, node: &NodeId) -> MemberRecord {
        MemberRecord {
            node: node.clone(),
            instance: self.instance,
            revision: self.revision.clone(),
            zone: self.zone.clone(),
            role: MemberRole::Control {
                addr: self.addr.clone(),
            },
            expires_at_millis: self.expires_at_millis,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        }
    }
}

/// A decoded roster whose keys and advertisements have been admitted together.
pub struct ControlRoster {
    members: ControlMembers,
}

impl ControlRoster {
    /// Every replica the roster still holds, its lease expired or not. The next roster write drops the expired ones,
    /// so a replica missing here may still run.
    pub fn members(&self) -> impl Iterator<Item = MemberRecord> + '_ {
        self.members.0.iter().map(|(node, lease)| lease.member(node))
    }

    pub fn live(self, now: Millis) -> impl Iterator<Item = Tagged<MemberRecord, MemberTag>> {
        self.members.0.into_iter().filter_map(move |(node, lease)| {
            stays(lease.expires_at_millis, now).then(|| Tagged {
                value: lease.member(&node),
                tag: MemberTag::Seat(lease.registration),
            })
        })
    }
}

/// The compare-and-swap standing of one member, whether it occupies a private
/// data-pool record or an entry in the control pool's roster.
pub struct MemberStanding<'a> {
    records: &'a ControlRecords,
    pool: &'a Pool,
    node: &'a NodeId,
}

impl ControlRecords {
    fn control_roster(&self) -> Result<(Register<ControlMembers>, RegisterKey)> {
        let register = self
            .store
            .family(ControlFamily::ControlMembers.declaration());
        let key = register.key(CONTROL_POOL, &["roster"])?;
        Ok((register, key))
    }

    pub fn member_standing<'a>(
        &'a self,
        pool: &'a Pool,
        node: &'a NodeId,
    ) -> MemberStanding<'a> {
        MemberStanding {
            records: self,
            pool,
            node,
        }
    }

    pub async fn read_control_roster(&self) -> Result<Option<Tagged<ControlRoster>>> {
        let (register, key) = self.control_roster()?;
        Ok(register.read(&key).await?.map(|current| Tagged {
            tag: current.tag,
            value: ControlRoster { members: current.value },
        }))
    }
}

impl MemberStanding<'_> {
    pub async fn read(
        &self,
        wall: &dyn bijection_effects::WallClock,
    ) -> Result<Option<Tagged<MemberRecord, MemberTag>>> {
        match standing_place(self.in_control_pool()) {
            StandingPlace::Record => self.read_record().await,
            StandingPlace::Roster => self.read_seat(wall).await,
        }
    }

    fn in_control_pool(&self) -> bool {
        self.pool.as_str() == CONTROL_POOL
    }

    async fn read_record(&self) -> Result<Option<Tagged<MemberRecord, MemberTag>>> {
        let held = self.records.read_member(self.pool, self.node).await?;
        Ok(held.map(|held| Tagged { value: held.value, tag: MemberTag::Record(held.tag) }))
    }

    async fn read_seat(&self, wall: &dyn bijection_effects::WallClock) -> Result<Option<Tagged<MemberRecord, MemberTag>>> {
        let (register, key) = self.records.control_roster()?;
        let current = register.read(&key).await?;
        let now = crate::timing::wall_millis(wall);
        Ok(current.and_then(|current| {
            let lease = current.value.0.get(self.node)?;
            stays(lease.expires_at_millis, now).then(|| Tagged {
                tag: MemberTag::Seat(lease.registration.clone()),
                value: lease.member(self.node),
            })
        }))
    }

    pub async fn cas(
        &self,
        expected: Option<&MemberTag>,
        member: &MemberRecord,
        now: Millis,
    ) -> Result<CasOutcome<MemberTag>> {
        let endpoint = match &member.role {
            MemberRole::Control { addr } => Some(addr.as_str()),
            _ => None,
        };
        match write_route(member.node == *self.node, self.in_control_pool(), endpoint) {
            WriteRoute::OtherNode => Err(Anomaly::from_code(
                crate::errors::MEMBERSHIP_LOG,
                "The member advertisement does not match its node key",
            )),
            WriteRoute::Record => self.write_record(expected, member).await,
            WriteRoute::NoEndpoint => Err(Anomaly::from_code(
                crate::errors::CONTROL_POOL,
                "The control roster requires a control advertisement",
            )),
            WriteRoute::Seat(addr) => self.write_seat(expected, member, addr, now).await,
        }
    }

    async fn write_record(&self, expected: Option<&MemberTag>, member: &MemberRecord) -> Result<CasOutcome<MemberTag>> {
        member.role.require_data_advertisement()?;
        let key = self.records.member_key(self.pool, self.node)?;
        let Some(expected) = record_expectation(expected.is_some(), expected.and_then(MemberTag::record)) else {
            return Ok(CasOutcome::Conflict);
        };
        Ok(match self.records.members().cas(Expected::at(&key, expected)?, member).await? {
            CasOutcome::Applied(tag) => CasOutcome::Applied(MemberTag::Record(tag)),
            CasOutcome::Conflict => CasOutcome::Conflict,
        })
    }

    async fn write_seat(
        &self, expected: Option<&MemberTag>, member: &MemberRecord, addr: &str, now: Millis,
    ) -> Result<CasOutcome<MemberTag>> {
        rtdb_domain::member_endpoint::check_member_endpoint(addr)?;
        let registration = SeatRegistration(Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()).simple().to_string());
        let lease = ControlLease {
            registration: registration.clone(),
            instance: member.instance,
            revision: member.revision.clone(),
            addr: addr.to_owned(),
            zone: member.zone.clone(),
            expires_at_millis: member.expires_at_millis,
        };
        let written = self.update_control(expected, Some(lease), now).await?;
        Ok(match held_seat(written, registration) {
            Some(registration) => CasOutcome::Applied(MemberTag::Seat(registration)),
            None => CasOutcome::Conflict,
        })
    }

    pub async fn withdraw(&self, expected: &MemberTag, now: Millis) -> Result<bool> {
        match withdrawal(self.in_control_pool(), expected.record()) {
            Withdrawal::Seat => self.update_control(Some(expected), None, now).await,
            Withdrawal::Record(tag) => {
                let key = self.records.member_key(self.pool, self.node)?;
                Ok(self.records.members().delete_tagged(tag.at(&key)?).await?.is_absent())
            }
            Withdrawal::Nothing => Ok(false),
        }
    }

    /// Settles this data member as ended, on an operator's statement about exactly `instance`.
    ///
    /// The end is written into the member's own record, under the tag it was read at. That one write also closes it: the
    /// process holds the tag of its last renewal, so its next write conflicts, and it finds an ended record where it
    /// would adopt its own ([`MemberRecord::evidence`]). A deleted record would let it join again.
    ///
    /// The first statement stays, and a repeated one answers with it. The control roster keeps no expired replica, so a
    /// control member has no record to settle.
    pub async fn settle_ended(
        &self, instance: Uuid, evidence: EndEvidence, wall: &dyn bijection_effects::WallClock,
    ) -> Result<MemberRecord> {
        let key = self.records.member_key(self.pool, self.node)?;
        let outcome = self.records.members().exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |observed| {
            self.judge_end(observed, instance, &evidence, crate::timing::wall_millis(wall))
        }).await?.into_update(&key)?;
        let contended = matches!(outcome, UpdateOutcome::Contended);
        let held = match outcome {
            UpdateOutcome::Applied(settled) => Some(settled),
            UpdateOutcome::Unchanged(held) => held,
            UpdateOutcome::Contended => None,
        };
        match end_answer(contended, held) {
            EndAnswer::Settled(settled) => Ok(settled.value),
            EndAnswer::Unnamed => Err(unnamed_instance()),
            EndAnswer::Contended => Err(Anomaly::from_code(
                crate::errors::MEMBERSHIP_LOG, "The member record kept changing while its end was stated",
            )),
        }
    }

    /// What a statement that `instance` ended makes of the record that stands at `now`.
    fn judge_end(
        &self, observed: Option<&MemberRecord>, instance: Uuid, evidence: &EndEvidence, now: Millis,
    ) -> Ruling<MemberRecord, Anomaly> {
        let judged = observed.map(|held| HeldMember {
            named_instance: names_instance(held.node == *self.node, held.instance.as_u128(), instance.as_u128()),
            ended: held.evidence.is_some(),
            expires_at_millis: held.expires_at_millis,
        });
        match (ending(judged, now), observed) {
            (Ruling::Write(()), Some(held)) => Ruling::Write(MemberRecord { evidence: Some(evidence.clone()), ..held.clone() }),
            (Ruling::Keep, _) => Ruling::Keep,
            (Ruling::Write(()), None) | (Ruling::Refuse(EndRefused::Unnamed), _) => Ruling::Refuse(unnamed_instance()),
            (Ruling::Refuse(EndRefused::Current), _) => Ruling::Refuse(Anomaly::from_code(
                crate::errors::MEMBER_CURRENT, "The member renewed its lease and may still run; drain it instead",
            )),
        }
    }

    async fn update_control(
        &self,
        expected: Option<&MemberTag>,
        next: Option<ControlLease>,
        now: Millis,
    ) -> Result<bool> {
        let (register, key) = self.records.control_roster()?;
        let outcome = register
            .exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |observed| {
                let seat = observed.and_then(|roster| roster.0.get(self.node)).map(|lease| HeldSeat {
                    named: matches!(expected, Some(MemberTag::Seat(named)) if *named == lease.registration), expires_at_millis: lease.expires_at_millis,
                });
                seating(seat, expected.is_some(), now).map(|()| {
                    let mut roster = observed.cloned().unwrap_or_default();
                    roster.0.retain(|_, lease| stays(lease.expires_at_millis, now));
                    roster.seat(self.node, next.as_ref());
                    roster
                })
            })
            .await?
            .into_update(&key)?;
        let written = matches!(outcome, UpdateOutcome::Applied(_));
        roster_changed(written, matches!(outcome, UpdateOutcome::Contended)).ok_or_else(|| Anomaly::from_code(
            crate::errors::MEMBERSHIP_LOG, "The control roster changed during admission",
        ))
    }
}

fn unnamed_instance() -> Anomaly {
    Anomaly::from_code(
        crate::errors::MEMBER_INSTANCE, "The pool holds no record of this instance, which does not show that it ended",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_duplicate_control_node_refuses_the_whole_register() {
        let lease = ControlLease {
            registration: SeatRegistration("first".into()),
            instance: Uuid::nil(),
            revision: None,
            addr: "[::1]:7000".into(),
            zone: "zone".into(),
            expires_at_millis: 100,
        };
        let other = ControlLease {
            registration: SeatRegistration("second".into()),
            ..lease.clone()
        };
        let lease = serde_json::to_string(&lease).unwrap();
        let other = serde_json::to_string(&other).unwrap();
        let format = ControlFamily::ControlMembers.declaration().format();
        let write = "00000000-0000-4000-8000-000000000001";
        let envelope =
            format!(r#"{{"format":{format},"write":"{write}","value":{{"node":{lease},"other":{other}}}}}"#);
        let valid =
            rtdb_store::register::decode_envelope::<ControlMembers>(format, envelope.as_bytes())
                .unwrap();
        assert_eq!(valid.0.len(), 2);

        let duplicate =
            format!(r#"{{"format":{format},"write":"{write}","value":{{"node":{lease},"node":{other}}}}}"#);
        let rejected =
            rtdb_store::register::decode_envelope::<ControlMembers>(format, duplicate.as_bytes());
        assert!(rejected.is_err());
    }

    #[tokio::test]
    async fn a_restarting_control_node_can_claim_its_expired_advertisement() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new(CONTROL_POOL);
        let node = NodeId::new("control");
        let standing = records.member_standing(&pool, &node);
        let mut record = MemberRecord {
            node: node.clone(),
            instance: Uuid::from_u128(1),
            revision: None,
            zone: "control".into(),
            role: MemberRole::Control {
                addr: "[::1]:7000".into(),
            },
            expires_at_millis: 20,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        let invalid = MemberRecord {
            role: MemberRole::Control {
                addr: "127.0.0.1:7000".into(),
            },
            ..record.clone()
        };
        assert_eq!(
            standing.cas(None, &invalid, 0).await.unwrap_err().code,
            rtdb_domain::errors::MEMBER_IPV4,
        );
        let invalid = MemberRecord {
            role: MemberRole::Control {
                addr: String::new(),
            },
            ..record.clone()
        };
        assert_eq!(
            standing.cas(None, &invalid, 0).await.unwrap_err().code,
            rtdb_domain::errors::ADDRESS_KIND
        );
        assert!(serde_json::to_value(&record).is_err());
        let data = Pool::new("data");
        assert_eq!(
            records
                .member_standing(&data, &node)
                .cas(None, &record, 0)
                .await
                .unwrap_err()
                .code,
            crate::errors::CONTROL_POOL
        );
        let old_tag = standing
            .cas(None, &record, 1)
            .await
            .unwrap()
            .applied()
            .unwrap();
        record.instance = Uuid::from_u128(2);
        record.expires_at_millis = 40;
        assert!(matches!(
            standing.cas(None, &record, 19).await.unwrap(),
            CasOutcome::Conflict
        ));
        let before_expiry = rtdb_effects::manual::FixedWall::at_micros(19_000);
        let at_expiry = rtdb_effects::manual::FixedWall::at_micros(20_000);
        assert!(
            standing
                .read(before_expiry.as_ref())
                .await
                .unwrap()
                .is_some()
        );
        assert!(standing.read(at_expiry.as_ref()).await.unwrap().is_none());
        assert!(
            standing
                .cas(None, &record, 20)
                .await
                .unwrap()
                .applied()
                .is_some()
        );
        assert!(!standing.withdraw(&old_tag, 20).await.unwrap());
        assert_eq!(
            standing
                .read(at_expiry.as_ref())
                .await
                .unwrap()
                .unwrap()
                .value
                .instance,
            record.instance
        );
    }

    #[tokio::test]
    async fn an_end_is_stated_once_on_the_exact_instance_after_its_lease() {
        use rtdb_effects::manual::FixedWall;

        let records = ControlRecords::on(RegisterStore::in_memory());
        let (pool, node, instance) = (Pool::new("p1"), NodeId::new("n1"), Uuid::from_u128(1));
        let standing = records.member_standing(&pool, &node);
        let evidence = |by: &str| EndEvidence::stated("its host was terminated".into(), by.into(), 20).unwrap();
        let (before, expired) = (FixedWall::at_micros(19_000), FixedWall::at_micros(20_000));

        let absent = standing.settle_ended(instance, evidence("a"), expired.as_ref()).await.unwrap_err();
        assert_eq!(absent.code, crate::errors::MEMBER_INSTANCE, "a missing record settles nothing");

        let record = MemberRecord {
            node: node.clone(), instance, revision: Some("a".repeat(40)), zone: "z1".into(),
            role: MemberRole::Follower {
                addr: "[fd00::1]:1".into(), cache: None, schemas: Default::default(), draining: false,
            },
            expires_at_millis: 20, utilization: 0.5, writer_append_capacity: None, placement_load: None, evidence: None,
        };
        let renewed = standing.cas(None, &record, 0).await.unwrap().applied().unwrap();
        for (named, wall, code) in [
            (Uuid::from_u128(2), &expired, crate::errors::MEMBER_INSTANCE),
            (instance, &before, crate::errors::MEMBER_CURRENT),
        ] {
            let refused = standing.settle_ended(named, evidence("a"), wall.as_ref()).await.unwrap_err();
            assert_eq!(refused.code, code);
        }
        assert_eq!(records.read_member(&pool, &node).await.unwrap().unwrap().value, record);

        let settled = standing.settle_ended(instance, evidence("a"), expired.as_ref()).await.unwrap();
        assert_eq!(settled, MemberRecord { evidence: Some(evidence("a")), ..record.clone() }, "nothing else changes");
        assert_eq!(standing.settle_ended(instance, evidence("b"), expired.as_ref()).await.unwrap(), settled);

        // What the process still holds writes nothing: its last tag, the key's absence and a clean stop.
        for expected in [Some(&renewed), None] {
            assert!(matches!(standing.cas(expected, &record, 30).await.unwrap(), CasOutcome::Conflict));
        }
        assert!(!standing.withdraw(&renewed, 30).await.unwrap());
        assert_eq!(records.read_member(&pool, &node).await.unwrap().unwrap().value, settled);
    }

    #[tokio::test]
    async fn a_control_replica_has_no_record_to_settle() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (pool, node) = (Pool::new(CONTROL_POOL), NodeId::new("control"));
        let evidence = EndEvidence::stated("its host was terminated".into(), "a".into(), 20).unwrap();
        let refused = records.member_standing(&pool, &node)
            .settle_ended(Uuid::from_u128(1), evidence, rtdb_effects::manual::FixedWall::at_micros(20_000).as_ref())
            .await.unwrap_err();
        assert_eq!(refused.code, crate::errors::CONTROL_POOL);
    }

    #[test]
    fn a_statement_says_in_one_line_how_the_end_is_known() {
        for because in ["", "  ", "one\ntwo", &"x".repeat(EndEvidence::MAX_BECAUSE_BYTES + 1)] {
            let refused = EndEvidence::stated(because.to_owned(), "a".into(), 1).unwrap_err();
            assert_eq!(refused.code, crate::errors::MEMBER_EVIDENCE);
        }
    }

    #[tokio::test]
    async fn control_roster_retains_every_live_peer_and_fences_old_registrations() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new(CONTROL_POOL);
        let mut last = None;
        for index in 0..129 {
            let node = NodeId::new(format!("control-{index}"));
            let record = MemberRecord {
                node: node.clone(),
                instance: Uuid::from_u128(index + 1),
                revision: None,
                zone: "control".into(),
                role: MemberRole::Control {
                    addr: "[::1]:7000".into(),
                },
                expires_at_millis: 100,
                utilization: 0.0,
                writer_append_capacity: None,
                placement_load: None,
                evidence: None,
            };
            let tag = records
                .member_standing(&pool, &node)
                .cas(None, &record, 1)
                .await
                .unwrap()
                .applied()
                .unwrap();
            last = Some((node, record, tag));
        }
        assert_eq!(
            records.read_control_roster().await.unwrap().unwrap().value.live(1).count(),
            129
        );
        let (node, mut record, first_tag) = last.unwrap();
        let standing = records.member_standing(&pool, &node);
        record.expires_at_millis = 200;
        let renewed = standing.cas(Some(&first_tag), &record, 100).await.unwrap();
        assert!(matches!(renewed, CasOutcome::Applied(_)));
        assert!(!standing.withdraw(&first_tag, 100).await.unwrap());
        assert_eq!(
            records.read_control_roster().await.unwrap().unwrap().value.live(100).count(),
            1
        );
    }
}
