//! The keepers of every segment a head installs, in one tagged object per database in the head's annex.
//!
//! A segment takes its first record only after a head swap installs it, and its members are here before that swap is sent.
//! So a segment that is not here never held a record. The chain of predecessors names the members too, but it breaks
//! where no keeper describes a segment, and everything older is then unknown. A successor over an empty
//! segment saves its genesis here first. It has no records from which to make an archive pack.
//! Only `hand_over_installed` removes an entry, once the collection ledger holds its keeper release row.
//! A swap that lost leaves an entry whose keepers are asked like any other and answer that they store nothing.

use std::{collections::BTreeMap, future::Future};

use logkeeper_contract::{KeeperId, Member, PoolName, SegmentGenesis, StoreIncarnation, Zone};

use super::*;
use super::annex_records::{read_tagged_json, tagged_json};
use crate::database_scope::SegmentKeepers;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keepers_step;
use keepers_step::{Change, Form};

const INSTALLED: &[u8] = rtdb_value::format_tag::named(b"rtdb/installed-keepers/v3\0");

fn installed_keepers_key(db: &DbRef) -> String {
    logkeeper::locator::head_annex_key(db, "installed-keepers")
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledKeepers {
    /// A departure changes the bytes even when no roster remains. Tags can be content based.
    departure: u64,
    segments: BTreeMap<Uuid, InstalledSegment>,
}

#[derive(PartialEq, Eq, serde::Deserialize, serde::Serialize)]
enum InstalledSegment {
    Roster(InstalledRoster),
    /// A complete Logkeeper genesis also names its own keepers.
    Empty(Vec<u8>),
}

/// A database moves between the pools of one cell and domain, which its head's address names, so an entry adds its pool.
#[derive(PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledRoster {
    pool: String,
    /// When its genesis was issued.
    issued_ms: u64,
    members: Vec<InstalledMember>,
}

#[derive(PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledMember {
    keeper: Uuid,
    zone: String,
    store: Uuid,
}

impl InstalledRoster {
    fn of(genesis: &SegmentGenesis) -> Self {
        Self {
            pool: genesis.db.pool.name.as_str().to_owned(), issued_ms: genesis.issued_ms(),
            members: genesis.members.iter().map(|member| InstalledMember {
                keeper: Uuid::from_u128(member.keeper.0), zone: member.zone.as_str().to_owned(),
                store: Uuid::from_u128(member.store.0),
            }).collect(),
        }
    }

    fn keepers(self, db: &DbRef, segment: Uuid) -> Option<SegmentKeepers> {
        let (mut db, issued_by_ms) = (db.clone(), self.issued_ms);
        db.pool.name = PoolName::new(self.pool)?;
        let members = self.members.into_iter().map(|member| Some(Member {
            keeper: KeeperId(member.keeper.as_u128()), zone: Zone::new(member.zone)?,
            store: StoreIncarnation(member.store.as_u128()),
        })).collect::<Option<Vec<_>>>()?;
        keepers_step::names_keepers(members.len())
            .then_some(SegmentKeepers { db, segment: SegmentId(segment.as_u128()), members, issued_by_ms })
    }
}

impl InstalledSegment {
    fn open(bytes: &[u8], db: &DbRef, id: SegmentId) -> ReadResult<SegmentGenesis> {
        let genesis = SegmentGenesis::decode(bytes).ok_or(Refusal::Corrupted)?;
        if !keepers_step::open_genesis(genesis.id().0, id.0, genesis.db.same_database(db)) {
            return Err(Refusal::Corrupted);
        }
        Ok(genesis)
    }

    fn keepers(self, db: &DbRef, segment: Uuid) -> Option<SegmentKeepers> {
        let roster = match self {
            Self::Roster(roster) => roster,
            Self::Empty(bytes) => InstalledRoster::of(&Self::open(&bytes, db, SegmentId(segment.as_u128())).ok()?),
        };
        roster.keepers(db, segment)
    }
}

impl InstalledKeepers {
    /// Compare the representation already stored, including the complete bytes of an empty segment.
    fn record(&mut self, genesis: &SegmentGenesis, requested: Form) -> Result<bool, RegisterError> {
        let id = Uuid::from_u128(genesis.id().0);
        let held = self.segments.get(&id).map(|entry| match entry {
            InstalledSegment::Roster(roster) => (Form::Roster, *roster == InstalledRoster::of(genesis)),
            InstalledSegment::Empty(bytes) => (Form::Genesis, *bytes == genesis.bytes()),
        });
        let entry = match keepers_step::change(requested, held) {
            Change::NewRoster => InstalledSegment::Roster(InstalledRoster::of(genesis)),
            Change::SaveGenesis => InstalledSegment::Empty(genesis.bytes()),
            Change::Keep => return Ok(false),
            Change::Lost => return Err(RegisterError::Lost),
            Change::Conflict => return Err(malformed()),
        };
        self.segments.insert(id, entry);
        Ok(true)
    }

    fn forget(&mut self, HandedOver(segments): &HandedOver) -> bool {
        let before = self.segments.len();
        for segment in segments {
            self.segments.remove(&Uuid::from_u128(segment.0));
        }
        keepers_step::let_go(before, self.segments.len())
    }
}

/// Segments whose keepers another record now owes. Only [`HandedOver::owe`] adds one, after that record is stored, and an entry
/// is forgotten for no other reason.
#[derive(Default)]
struct HandedOver(Vec<SegmentId>);

impl HandedOver {
    async fn owe<F>(&mut self, kept: SegmentKeepers, owe: impl FnOnce(SegmentKeepers) -> F) -> rtdb_value::error::Result<()>
    where
        F: Future<Output = rtdb_value::error::Result<()>>,
    {
        let segment = kept.segment;
        owe(kept).await?;
        self.0.push(segment);
        Ok(())
    }
}

/// What a write of head bytes knows about the segments in them. `commit_head` takes one with every write and refuses a
/// segment that is neither in the object it replaces nor named here. Only this module makes one that names a segment, after
/// that segment's members are stored.
pub(super) struct KeepersOnRecord(OnRecord);

enum OnRecord {
    Nothing,
    Segment { head: String, segment: SegmentId },
}

impl KeepersOnRecord {
    /// For a write that opens no segment.
    pub(super) fn nothing() -> Self { Self(OnRecord::Nothing) }

    /// The segment of the head at `key` whose members are stored.
    pub(super) fn segment(&self, key: &str) -> Option<u128> {
        draft_step::recorded_segment(match &self.0 {
            OnRecord::Segment { head, segment } => Some((head == key, segment.0)),
            OnRecord::Nothing => None,
        })
    }
}

impl ScopedHeadRegisters {
    /// The object is there from the database's birth, so a missing one is a fault and never an empty set.
    pub(super) async fn provision_installed_keepers(&self, db: &DbRef) -> Result<(), RegisterError> {
        let empty = tagged_json(INSTALLED, &InstalledKeepers::default())?;
        self.provision_if_absent(&installed_keepers_key(db), empty).await
    }

    async fn installed_object(&self, db: &DbRef) -> Result<(Bytes, Tag), RegisterError> {
        let key = installed_keepers_key(db);
        self.store.get(&key).await?.ok_or_else(|| RegisterError::unprovisioned(&key))
    }

    fn decode_installed((bytes, tag): (Bytes, Tag)) -> Result<(InstalledKeepers, Tag), RegisterError> {
        Ok((read_tagged_json(INSTALLED, &bytes)?, tag))
    }

    async fn read_installed_keepers(&self, db: &DbRef) -> ReadResult<InstalledKeepers> {
        let object = self.installed_object(db).await.map_err(read_error)?;
        let (installed, _) = Self::decode_installed(object).map_err(|_| Refusal::Corrupted)?;
        Ok(installed)
    }

    async fn update_installed_keepers(
        &self, db: &DbRef, update: impl Fn(&mut InstalledKeepers) -> Result<bool, RegisterError>,
    ) -> Result<(), RegisterError> {
        let key = installed_keepers_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut installed, tag) = Self::decode_installed(self.installed_object(db).await?)?;
            if !update(&mut installed)? { return Ok(()); }
            if self.save_installed(&key, &installed, tag).await? { return Ok(()); }
        }
        Err(RegisterError::Busy)
    }

    async fn save_installed(&self, key: &str, installed: &InstalledKeepers, tag: Tag) -> Result<bool, RegisterError> {
        let bytes = tagged_json(INSTALLED, installed)?;
        let put = put_if_exact(self.store.as_ref(), key, bytes, Condition::Matches(tag)).await;
        match draft_step::swapped(super::annex_records::told(&put), true) {
            draft_step::After::Written => Ok(true),
            draft_step::After::Again => Ok(false),
            draft_step::After::Failed => put.map(|_| true),
        }
    }

    pub(super) async fn matching_head(&self, key: &str, expected: &Tag) -> Result<HeadObject, RegisterError> {
        let object = self.head_object(key).await?.ok_or(RegisterError::Lost)?;
        if object.tag() != expected { return Err(RegisterError::Lost); }
        Ok(object)
    }

    /// Read the installation tag before checking the head on every attempt. A departure that follows
    /// that check changes the tag, so a delayed roster cannot appear after the departing pool's census.
    pub(super) async fn record_installed_keepers(
        &self, next: &HeadRecord, expected: &Tag,
    ) -> Result<(HeadObject, KeepersOnRecord), RegisterError> {
        let Head::Hot { genesis, .. } = &next.head else { return Err(malformed()); };
        let head = head_key(&next.db);
        let key = installed_keepers_key(&next.db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut installed, tag) = Self::decode_installed(self.installed_object(&next.db).await?)?;
            let object = self.matching_head(&head, expected).await?;
            if !installed.record(genesis, Form::Roster)? || self.save_installed(&key, &installed, tag).await? {
                return Ok((object, KeepersOnRecord(OnRecord::Segment { head, segment: genesis.id() })));
            }
        }
        Err(RegisterError::Busy)
    }

    /// After the public head has moved or ended, order its last possible old roster before the census.
    pub(crate) async fn fence_installations(&self, db: &DbRef) -> ReadResult<()> {
        self.update_installed_keepers(db, |installed| {
            installed.departure = installed.departure.checked_add(1).ok_or_else(malformed)?;
            Ok(true)
        }).await.map_err(read_error)
    }

    /// A roll, park or end can leave the position unchanged. Preserve that predecessor before the CAS,
    /// even for a private head. A lost comparison leaves the same immutable genesis for a retry.
    pub(super) async fn keep_empty_predecessor(&self, before: &Head, next: &Head) -> Result<(), RegisterError> {
        let Head::Hot { segment, genesis, .. } = before else { return Ok(()) };
        let save = keepers_step::preserve(next.recorded().0, genesis.predecessor_end().0, segment.0, genesis.id().0)
            .map_err(|()| malformed())?;
        if !save { return Ok(()); }
        self.update_installed_keepers(&genesis.db, |installed| installed.record(genesis, Form::Genesis)).await
    }

    pub(crate) async fn empty_genesis(&self, db: &DbRef, id: SegmentId) -> ReadResult<Option<SegmentGenesis>> {
        let installed = self.read_installed_keepers(db).await?;
        match installed.segments.get(&Uuid::from_u128(id.0)) {
            Some(InstalledSegment::Empty(bytes)) => InstalledSegment::open(bytes, db, id).map(Some),
            Some(InstalledSegment::Roster(_)) | None => Ok(None),
        }
    }

    /// Every segment that a head installed or tried to install, and that the collection ledger has not taken over.
    pub(crate) async fn installed_keepers(&self, db: &DbRef) -> ReadResult<Vec<SegmentKeepers>> {
        let installed = self.read_installed_keepers(db).await?;
        installed.segments.into_iter()
            .map(|(segment, entry)| entry.keepers(db, segment).ok_or(Refusal::Corrupted)).collect()
    }

    /// Gives `owe` each entry, of `only` when it names a segment, and forgets those entries once every call succeeded. No
    /// other path removes an entry. A crash in between leaves both, which only asks the keepers again.
    pub(crate) async fn hand_over_installed<F>(
        &self, db: &DbRef, only: Option<SegmentId>, owe: impl Fn(SegmentKeepers) -> F,
    ) -> rtdb_value::error::Result<()>
    where
        F: Future<Output = rtdb_value::error::Result<()>>,
    {
        let mut owed = HandedOver::default();
        for kept in self.installed_keepers(db).await.map_err(crate::log_error)? {
            if !draft_step::hand_over(only.map(|id| id.0), kept.segment.0) { continue; }
            owed.owe(kept, &owe).await?;
        }
        if keepers_step::keeps_all(owed.0.len()) { return Ok(()); }
        self.update_installed_keepers(db, |installed| Ok(installed.forget(&owed))).await
            .map_err(|error| crate::log_error(read_error(error)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment(pool: &str, store: u128) -> InstalledSegment {
        InstalledSegment::Roster(InstalledRoster {
            pool: pool.into(), issued_ms: 5,
            members: vec![InstalledMember { keeper: Uuid::from_u128(1), zone: "z1".into(), store: Uuid::from_u128(store) }],
        })
    }

    fn db() -> DbRef {
        DbRef {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::pool_in(logkeeper_contract::DomainId::new("d1").unwrap(), "p1"),
            db: logkeeper_contract::DbId(1),
        }
    }

    #[tokio::test]
    async fn a_delayed_roster_cannot_follow_the_last_departure_inventory() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        let key = installed_keepers_key(&db);
        let (mut delayed, tag) = ScopedHeadRegisters::decode_installed(registers.installed_object(&db).await.unwrap()).unwrap();
        delayed.segments.insert(Uuid::from_u128(7), segment("p1", 7));
        registers.fence_installations(&db).await.unwrap();
        assert!(!registers.save_installed(&key, &delayed, tag).await.unwrap());
        assert!(registers.installed_keepers(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_entry_names_its_own_pool_and_goes_only_by_name() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        assert!(registers.installed_keepers(&db).await.is_err(), "an object that is gone is not an empty set");
        registers.provision_installed_keepers(&db).await.unwrap();
        let mut moved = db.clone();
        moved.pool.name = PoolName::new("p2").unwrap();
        for (id, pool) in [(7, "p1"), (8, "p2")] {
            registers.update_installed_keepers(&db, |held| {
                Ok(held.segments.insert(Uuid::from_u128(id), segment(pool, id)).is_none())
            }).await.unwrap();
        }
        let held = registers.installed_keepers(&moved).await.unwrap();
        assert_eq!(held.iter().map(|kept| (kept.segment.0, kept.db.pool.name.as_str(), kept.members[0].store.0)).collect::<Vec<_>>(),
            [(7, "p1", 7), (8, "p2", 8)]);
        let left = async || {
            registers.installed_keepers(&db).await.unwrap().iter().map(|kept| kept.segment.0).collect::<Vec<_>>()
        };
        let refuse = |_| std::future::ready(Err(crate::log_error(Refusal::Busy)));
        assert!(registers.hand_over_installed(&db, None, refuse).await.is_err());
        assert_eq!(left().await, [7, 8], "nobody took them over");
        registers.hand_over_installed(&db, Some(SegmentId(99)), |_| std::future::ready(Ok(()))).await.unwrap();
        assert_eq!(left().await, [7, 8]);
        registers.hand_over_installed(&db, Some(SegmentId(7)), |_| std::future::ready(Ok(()))).await.unwrap();
        assert_eq!(left().await, [8]);
    }

    #[tokio::test]
    async fn two_empty_rolls_at_one_base_keep_their_own_genesis_through_retry_and_park() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let genesis = |seed| crate::sealed_frame::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[seed; 32]), Lsn(1));
        let (one, two) = (genesis(1), genesis(2));
        let db = &one.db;
        registers.provision_installed_keepers(db).await.unwrap();
        for entry in [&one, &two] {
            registers.update_installed_keepers(db, |held| held.record(entry, Form::Roster)).await.unwrap();
            assert_eq!(registers.empty_genesis(db, entry.id()).await.unwrap(), None);
        }
        let hot = Head::hot(one.clone());
        let next = Head::hot(two.clone());
        let parked = Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new()));
        for _ in 0..2 {
            registers.keep_empty_predecessor(&hot, &next).await.unwrap();
            registers.keep_empty_predecessor(&next, &parked).await.unwrap();
            registers.update_installed_keepers(db, |held| held.record(&one, Form::Roster)).await.unwrap();
            for entry in [&one, &two] {
                assert_eq!(registers.empty_genesis(db, entry.id()).await.unwrap().as_ref(), Some(entry));
            }
        }
        assert_eq!(InstalledSegment::open(&one.bytes(), db, two.id()), Err(Refusal::Corrupted));
        registers.hand_over_installed(db, Some(one.id()), |_| std::future::ready(Ok(()))).await.unwrap();
        assert_eq!(registers.empty_genesis(db, one.id()).await.unwrap(), None);
        assert_eq!(registers.keep_empty_predecessor(&hot, &next).await, Err(RegisterError::Lost));
        assert_eq!(registers.empty_genesis(db, two.id()).await.unwrap(), Some(two));
    }

    #[test]
    fn only_the_recorded_head_can_present_the_segment() {
        let receipt = KeepersOnRecord(OnRecord::Segment { head: "one".into(), segment: SegmentId(u128::MAX) });
        assert_eq!(receipt.segment("one"), Some(u128::MAX));
        assert_eq!(receipt.segment("two"), None);
        assert_eq!(KeepersOnRecord::nothing().segment("one"), None);
    }

    #[test]
    fn one_segment_never_changes_its_members() {
        let genesis = crate::sealed_frame::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[9; 32]), Lsn(1));
        let id = Uuid::from_u128(genesis.id().0);
        let mut held = InstalledKeepers::default();
        assert_eq!(held.record(&genesis, Form::Genesis), Err(RegisterError::Lost));
        assert_eq!(held.record(&genesis, Form::Roster), Ok(true));
        assert_eq!(held.record(&genesis, Form::Roster), Ok(false));
        let mut other = InstalledRoster::of(&genesis);
        other.members[0].store = Uuid::from_u128(other.members[0].store.as_u128() ^ 1);
        for conflict in [InstalledSegment::Roster(other), InstalledSegment::Empty(vec![0])] {
            held.segments.insert(id, conflict);
            assert_eq!(held.record(&genesis, Form::Roster), Err(malformed()));
            assert_eq!(held.record(&genesis, Form::Genesis), Err(malformed()));
        }
    }

    #[test]
    fn a_saved_genesis_must_belong_to_the_database_and_empty_predecessor() {
        let genesis = crate::sealed_frame::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[3; 32]), Lsn(1));
        let mut foreign = genesis.db.clone();
        foreign.db = logkeeper_contract::DbId(foreign.db.0 ^ 1);
        assert_eq!(InstalledSegment::open(&genesis.bytes(), &foreign, genesis.id()), Err(Refusal::Corrupted));
        assert_eq!(keepers_step::preserve(8, 7, 2, 3), Ok(false));
        assert_eq!(keepers_step::preserve(7, 7, 2, 3), Err(()));
        assert_eq!(keepers_step::preserve(7, 7, u128::MAX, u128::MAX), Ok(true));
    }

    #[test]
    fn a_record_of_another_version_is_refused() {
        let current = tagged_json(INSTALLED, &InstalledKeepers::default()).unwrap();
        assert!(read_tagged_json::<InstalledKeepers>(INSTALLED, &current).is_ok());
        let untagged = &current[INSTALLED.len()..];
        for other in [untagged.to_vec(), [b"rtdb/installed-keepers/v2\0".as_slice(), untagged].concat()] {
            assert_eq!(read_tagged_json::<InstalledKeepers>(INSTALLED, &other).err(), Some(malformed()));
        }
    }
}
