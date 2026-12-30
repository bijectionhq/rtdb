//! What stays of a database after disposal deleted its birth record: how it ended, for whoever its birth admitted and for
//! whoever reaches the database it was forked from.

use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_domain::{audience_step::{Admission, admits}, names::CellName, tenant::{TenantMember, PrincipalIdentity}};

use super::*;
use crate::standing::TerminalDecision;
use rtdb_cell_records::head_look::told_end::AudienceRead;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_w42_step;
use ended_step::{DropFacts, Hearing, MemberForm};

/// How a database ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DatabaseEnd {
    /// Dropped, discarded or expired.
    Dropped,
    /// Ended by a terminal seal or a split. The databases that its order named carry the data on.
    Ended,
    /// Declared lost. The successor carries on what they share.
    Lost(LossRecord),
}

impl DatabaseEnd {
    /// The end that `decision` states, with the recorded `loss` of a lost database.
    ///
    /// `None` for an id that was retired before any birth, under which no database ended.
    pub fn decided(decision: &TerminalDecision, loss: Option<LossRecord>) -> Option<Self> {
        Some(match decision {
            TerminalDecision::Unborn => return None,
            TerminalDecision::Dropped { .. } => Self::Dropped,
            TerminalDecision::Sealed { .. } => Self::Ended,
            TerminalDecision::Lost { successor, .. } => Self::Lost(loss.unwrap_or_else(|| LossRecord::decided(Db(*successor), None))),
        })
    }
}

/// Where and when a database ended. Register disposal knows it from the head and from the order that its End selected, and
/// nothing else tells it once those are gone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndedAt {
    /// The version of the head that holds the End.
    pub head_version: u64,
    /// The last position of the database.
    pub position: u64,
    /// By when the data of a dropped database is unreadable ([`DropRecord::unreadable_by_micros`]). `None` where the End is
    /// no ordered or expired drop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unreadable_by_micros: Option<i64>,
    /// When the drop was admitted, at least ([`DropRecord::admitted_at_micros`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped_at_micros: Option<i64>,
    /// Whether somebody ordered the drop, with a decision about legal holds, or RTDB ended a database that no name served.
    /// `None` where the End is neither.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordered: Option<bool>,
    /// When the control process recorded the end, by its own clock. The database had ended by then.
    pub recorded_at_millis: i64,
}

impl EndedAt {
    /// The end at `position`, which the head of `head_version` holds. `drop` is the record that its End selected.
    pub fn of(head_version: u64, position: u64, drop: Option<&DropRecord>, recorded_at_millis: i64) -> Self {
        let kept = ended_step::kept_drop(drop.map(|drop| DropFacts {
            unreadable_by: drop.unreadable_by_micros, admitted_at: drop.admitted_at_micros,
            ordered: match drop.basis { DropBasis::Ordered { .. } => true, DropBasis::Unbound => false },
        }));
        Self {
            head_version, position, recorded_at_millis,
            unreadable_by_micros: kept.unreadable_by, dropped_at_micros: kept.dropped_at, ordered: kept.ordered,
        }
    }
}

/// The end of a disposed database (`ControlFamily::EndedDatabase`). Register disposal writes it before it deletes the birth
/// record, and nothing changes or deletes it, so an owner who asks late still learns the end. A later end of a child or of a
/// successor is in the record of that one. A lost database keeps its birth record, so none is written for it. The record
/// outlives every erase, so it holds ids, the name of the pool and digests, and no database name, label or key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndedDatabase {
    birth_key: [u8; 32],
    /// The database it was forked from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from: Option<Db>,
    pub end: DatabaseEnd,
    /// `None` in a record that was written before this was kept. Nothing can add it later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<EndedAt>,
    /// Who may hear the end. `None` in a record that was written before this was kept, whose end no grant is told.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<EndedAccess>,
}

/// What a grant has to cover, and whom it has to belong to, to be told the end of a disposed database. The birth key is no
/// such proof: it is the id itself wherever the creator named none.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndedAccess {
    /// The pool whose head held the End.
    pub pool: Pool,
    audience: EndedAudience,
}

/// The audience of the birth. A member is kept as a digest under the id of the database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum EndedAudience {
    Open,
    Closed,
    Members(BTreeSet<[u8; 32]>),
}

impl EndedAccess {
    pub fn of(db: Db, pool: &Pool, admitted: &AttachmentAccess) -> Self {
        let audience = match admitted {
            AttachmentAccess::Open => EndedAudience::Open,
            AttachmentAccess::Closed => EndedAudience::Closed,
            AttachmentAccess::Restricted { identities, .. } =>
                EndedAudience::Members(identities.selectors().map(|member| member_digest(db, member)).collect()),
        };
        Self { pool: pool.clone(), audience }
    }

    /// Whether the birth of `db` in `realm` admitted `member`.
    fn admits(&self, db: Db, realm: &CellName, member: Option<TenantMember<'_>>) -> bool {
        match &self.audience {
            EndedAudience::Open => admits(Admission::Everyone, None),
            EndedAudience::Closed => admits(Admission::NoOne, None),
            EndedAudience::Members(members) => admits(Admission::Listed, member.map(|member|
                PrincipalIdentity::from_member(realm, member).is_some_and(|member| members.contains(&member_digest(db, &member))))),
        }
    }
}

impl EndedDatabase {
    pub fn of(db: Db, birth: &NamedRecord, end: DatabaseEnd, at: EndedAt, access: EndedAccess) -> Self {
        let birth_key = rtdb_domain::feed_key::at_birth(&birth.feed_key, db.0);
        Self {
            birth_key: birth_key_digest(db, &birth_key), forked_from: birth.fork_source.as_ref().map(|source| source.parent), end,
            at: Some(at), access: Some(access),
        }
    }

    /// Whether disposal saw this reservation dropped while it still had no audience.
    /// This corroborates a disposition. It cannot identify the preparation on its own.
    pub fn dropped_while_hidden(&self, db: Db, parent: Db, pool: &Pool, feed_key: &[u8]) -> bool {
        if !ended_w42_step::dropped_child(matches!(self.end, DatabaseEnd::Dropped), self.forked_from == Some(parent)) {
            return false;
        }
        let same_birth = self.was_born_with(db, &rtdb_domain::feed_key::at_birth(feed_key, db.0));
        let access = self.access.as_ref().map(|access| (&access.pool == pool, matches!(access.audience, EndedAudience::Closed)));
        ended_w42_step::hidden_birth(same_birth, access)
    }

    /// Whether the birth of `db` in `realm` admitted `member`, as far as this record tells.
    pub fn audience(&self, db: Db, realm: &CellName, member: Option<TenantMember<'_>>) -> AudienceRead {
        match ended_step::hearing(self.access.as_ref().map(|access| access.admits(db, realm, member))) {
            Hearing::Unrecorded => AudienceRead::Unrecorded,
            Hearing::Admitted => AudienceRead::Admits,
            Hearing::Refused => AudienceRead::Refuses,
        }
    }

    /// Whether `db` was born with `birth_key`. That tells one incarnation from another, and admits nobody.
    pub fn was_born_with(&self, db: Db, birth_key: &[u8]) -> bool {
        ended_step::is_same_digest(&self.birth_key, &birth_key_digest(db, birth_key))
    }
}

fn birth_key_digest(db: Db, birth_key: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/ended-database/birth-key/v1\0");
    digest.update(db.0.as_bytes());
    digest.update(birth_key);
    digest.finalize().into()
}

/// Every part has its length before it, so no two members run together.
fn member_digest(db: Db, member: &PrincipalIdentity) -> [u8; 32] {
    let (form, parts): (MemberForm, [&[u8]; 3]) = match member {
        PrincipalIdentity::Local { realm, subject, incarnation } =>
            (MemberForm::Local, [realm.as_str().as_bytes(), subject.as_bytes(), incarnation.as_bytes().as_slice()]),
        PrincipalIdentity::Oidc { issuer, subject } => (MemberForm::Oidc, [issuer.as_bytes(), subject.as_bytes(), b"".as_slice()]),
        PrincipalIdentity::CapabilityKey { cell, key_digest } =>
            (MemberForm::CapabilityKey, [cell.as_str().as_bytes(), key_digest.as_slice(), b"".as_slice()]),
    };
    let mut digest = Sha256::new();
    digest.update(b"rtdb/ended-database/member/v1\0");
    digest.update(db.0.as_bytes());
    digest.update([ended_step::member_byte(form)]);
    for part in parts {
        digest.update(ended_step::part_word(part.len()).to_be_bytes());
        digest.update(part);
    }
    digest.finalize().into()
}

/// A chosen id or reserved fork fenced before birth (`ControlFamily::UnbornBirth`). Register disposal records the fence
/// before forgetting the pool. The record outlives every erase, so it carries only a digest. A fork has no Create order
/// to replay. Its separate domain binds the retired id for a frozen census without retaining the parent or the filter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnbornBirth {
    order: [u8; 32],
}

impl UnbornBirth {
    /// `None` where every attempt planned an id of its own, because then nobody asks for this one again.
    pub fn of(db: Db, reserved: &Provisioned) -> Option<Self> {
        ended_step::is_asked_again(reserved.held_until_micros)
            .then(|| Self { order: order_digest(db, &reserved.owner, &reserved.request) })
    }

    pub fn retired_fork(db: Db) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"rtdb/unborn-birth/fork/v1\0");
        digest.update(db.0.as_bytes());
        Self { order: digest.finalize().into() }
    }

    /// Whether the caller of `owner` reserved this birth with `request`, under whichever of its keys.
    pub fn was_ordered_by(&self, db: Db, owner: &RetryId, request: &str) -> bool {
        ended_step::is_same_digest(&self.order, &order_digest(db, owner, request))
    }
}

/// Both texts are digests in hexadecimal of one length, so no two orders run together.
fn order_digest(db: Db, owner: &RetryId, request: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/unborn-birth/order/v1\0");
    digest.update(db.0.as_bytes());
    digest.update(owner.principal.as_bytes());
    digest.update(request.as_bytes());
    digest.finalize().into()
}

impl ControlRecords {
    fn unborn_births(&self) -> Register<UnbornBirth> { self.store.family(ControlFamily::UnbornBirth.declaration()) }

    /// Records for good that `db` ended unborn.
    pub async fn record_unborn(&self, cell: &Cell, db: Db, unborn: &UnbornBirth) -> Result<()> {
        let key = ControlFamily::UnbornBirth.key(cell.as_str(), &[&db.to_string()])?;
        let _ = self.unborn_births().create(&key, unborn).await?;
        Ok(())
    }

    /// The birth that ended unborn under `db`, once its registers were disposed of.
    pub async fn unborn_birth(&self, cell: &Cell, db: Db) -> Result<Option<UnbornBirth>> {
        let key = ControlFamily::UnbornBirth.key(cell.as_str(), &[&db.to_string()])?;
        Ok(self.unborn_births().read(&key).await?.map(|record| record.value))
    }

    fn ended_databases(&self) -> Register<EndedDatabase> { self.store.family(ControlFamily::EndedDatabase.declaration()) }

    /// Records the end of `db` for good. The first record stands.
    pub async fn record_end(&self, cell: &Cell, db: Db, ended: &EndedDatabase) -> Result<()> {
        let key = ControlFamily::EndedDatabase.key(cell.as_str(), &[&db.to_string()])?;
        let _ = self.ended_databases().create(&key, ended).await?;
        Ok(())
    }

    /// The recorded end of `db`, once its registers were disposed of.
    pub async fn ended(&self, cell: &Cell, db: Db) -> Result<Option<EndedDatabase>> {
        let key = ControlFamily::EndedDatabase.key(cell.as_str(), &[&db.to_string()])?;
        Ok(self.ended_databases().read(&key).await?.map(|record| record.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_unborn_birth_is_known_to_the_caller_that_reserved_it_and_its_id_stays_spent() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, db) = (Cell::new("c1"), Db(uuid::Uuid::from_u128(1)));
        let reserved = Provisioned {
            owner: RetryId::new("alice", b"monday"), request: "aa".into(), pool: Pool::new("p1"),
            stale_work_bound_micros: None, held_until_micros: Some(7),
        };
        let unborn = UnbornBirth::of(db, &reserved).unwrap();
        records.record_unborn(&cell, db, &unborn).await.unwrap();
        assert_eq!(records.unborn_birth(&cell, db).await.unwrap(), Some(unborn.clone()));

        assert!(unborn.was_ordered_by(db, &RetryId::new("alice", b"friday"), "aa"), "a later key of the same caller");
        assert!(!unborn.was_ordered_by(db, &RetryId::new("bob", b"monday"), "aa"));
        assert!(!unborn.was_ordered_by(db, &RetryId::new("alice", b"monday"), "bb"), "another request");
        assert!(!unborn.was_ordered_by(Db(uuid::Uuid::from_u128(2)), &reserved.owner, "aa"));

        let birth = NamedRecord::new("orders", BirthStatement::new([0x5a; 32]).unwrap());
        assert_eq!(records.create_named(&cell, db, &birth).await.unwrap_err().code, crate::errors::PLANNED_ENDED);
        assert!(records.ended(&cell, db).await.unwrap().is_none(), "no database ended under it");
        assert!(UnbornBirth::of(db, &Provisioned { held_until_micros: None, ..reserved }).is_none(), "nobody asks again for a planned id");
    }

    #[tokio::test]
    async fn the_first_recorded_end_stands_and_answers_only_its_own_birth_key() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, db, parent) = (Cell::new("c1"), Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)));
        let birth = NamedRecord {
            feed_key: b"customer-key".to_vec(),
            fork_source: Some(ForkSource { parent, cut: rtdb_storage_encoding::coord::TerminalCut { position: 7, time_micros: None } }),
            ..NamedRecord::new("orders", BirthStatement::new([0x5a; 32]).unwrap())
        };
        let at = EndedAt { head_version: 4, position: 9, unreadable_by_micros: Some(70), recorded_at_millis: 80, ..EndedAt::default() };
        let selector = |subject: &str| PrincipalIdentity::Oidc { issuer: "https://login.example".into(), subject: subject.into() };
        let audience = rtdb_domain::tenant::DatabaseAudience::provision(selector("quinn"), None).unwrap();
        let realm = CellName::try_from("c1".to_owned()).unwrap();
        let admitted = AttachmentAccess::from_birth(realm.clone(), TenantAccess::restricted(audience, Default::default()));
        let access = EndedAccess::of(db, &Pool::new("p1"), &admitted);
        let ended = EndedDatabase::of(db, &birth, DatabaseEnd::Dropped, at, access.clone());
        records.record_end(&cell, db, &ended).await.unwrap();
        records.record_end(&cell, db, &EndedDatabase::of(db, &birth, DatabaseEnd::Ended, EndedAt::default(), access.clone())).await.unwrap();
        assert_eq!(records.ended(&cell, db).await.unwrap(), Some(ended.clone()));
        assert_eq!((ended.forked_from, ended.end.clone()), (Some(parent), DatabaseEnd::Dropped));
        assert!(ended.was_born_with(db, b"customer-key"));
        let pool = Pool::new("p1");
        assert!(!ended.dropped_while_hidden(db, parent, &pool, b"customer-key"));
        let hidden = EndedDatabase::of(db, &birth, DatabaseEnd::Dropped, at, EndedAccess::of(db, &pool, &AttachmentAccess::Closed));
        assert!(hidden.dropped_while_hidden(db, parent, &pool, b"customer-key"));
        assert!(!hidden.dropped_while_hidden(db, parent, &pool, b"other"));
        assert!(!hidden.dropped_while_hidden(db, parent, &Pool::new("p2"), b"customer-key"));
        assert!(!ended.was_born_with(db, b"other") && !ended.was_born_with(parent, b"customer-key"));
        let stored = serde_json::to_string(&ended).unwrap();
        assert!(!stored.contains("orders") && !stored.contains("customer") && !stored.contains("quinn") && !stored.contains("login"),
            "it outlives an erase: {stored}");
        assert_eq!(serde_json::from_str::<EndedDatabase>(&stored).unwrap(), ended);
        let member = |subject| Some(TenantMember::Oidc { issuer: "https://login.example", subject });
        assert_eq!(ended.audience(db, &realm, member("quinn")), AudienceRead::Admits);
        assert_eq!(ended.audience(db, &realm, member("eve")), AudienceRead::Refuses);
        assert_eq!(ended.audience(parent, &realm, member("quinn")), AudienceRead::Refuses, "no digest links two databases");
        assert_eq!(ended.audience(db, &realm, None), AudienceRead::Refuses);
        assert_eq!(records.create_named(&cell, db, &birth).await.unwrap_err().code, crate::errors::PLANNED_ENDED, "a spent id takes no second birth record");
        assert!(records.named(&cell, db).await.unwrap().is_none());
        // A birth without a feed key has its id for one.
        let plain = EndedDatabase::of(db, &NamedRecord { feed_key: Vec::new(), ..birth }, DatabaseEnd::Dropped, at, access);
        assert!(plain.was_born_with(db, db.0.as_bytes()));
    }

    #[test]
    fn a_record_without_the_place_of_its_end_still_reads_and_writes_the_same_bytes() {
        let digest = serde_json::to_string(&[7_u8; 32]).unwrap();
        let old = format!(r#"{{"birth_key":{digest},"end":"dropped"}}"#);
        let read: EndedDatabase = serde_json::from_str(&old).unwrap();
        assert_eq!((read.end.clone(), read.at, read.access.clone()), (DatabaseEnd::Dropped, None, None));
        let realm = CellName::try_from("c1".to_owned()).unwrap();
        assert_eq!(read.audience(Db(uuid::Uuid::from_u128(1)), &realm, None), AudienceRead::Unrecorded);
        assert_eq!(serde_json::to_string(&read).unwrap(), old);
        let placed = r#"{"head_version":4,"position":9,"unreadable_by_micros":70,"recorded_at_millis":80}"#;
        let read: EndedAt = serde_json::from_str(placed).unwrap();
        assert_eq!((read.dropped_at_micros, read.ordered), (None, None), "nothing tells them later");
        assert_eq!(serde_json::to_string(&read).unwrap(), placed);
    }

    #[test]
    fn the_end_of_a_drop_tells_when_it_was_admitted_and_whether_it_was_ordered() {
        let hour = std::time::Duration::from_secs(3600);
        let ordered = DropBasis::Ordered { expected_version: 3 };
        let told = |basis| EndedAt::of(4, 9, Some(&DropRecord::stamp(50, hour, DropOrigin::default(), basis).unwrap()), 80);
        assert_eq!((told(ordered.clone()).dropped_at_micros, told(ordered.clone()).ordered), (Some(50), Some(true)));
        assert_eq!((told(DropBasis::Unbound).dropped_at_micros, told(DropBasis::Unbound).ordered), (Some(50), Some(false)));
        assert_eq!(EndedAt::of(4, 9, None, 80), EndedAt { head_version: 4, position: 9, recorded_at_millis: 80, ..EndedAt::default() });

        let old = DropRecord { admitted_at_micros: None, ..DropRecord::stamp(50, hour, DropOrigin::default(), ordered).unwrap() };
        let stored = serde_json::to_string(&old).unwrap();
        assert!(!stored.contains("admitted_at_micros"), "a record without it keeps its bytes: {stored}");
        assert_eq!(serde_json::from_str::<DropRecord>(&stored).unwrap(), old);
        assert_eq!(EndedAt::of(4, 9, Some(&old), 80).dropped_at_micros, None, "nobody calculates it from the deadline");
    }
}
