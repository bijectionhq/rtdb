//! The keepers of every segment a head installs, in one tagged object per database in the head's annex.
//!
//! A segment takes its first record only after a head swap installs it, and its members are here before that swap is sent.
//! So a segment that is not here never held a record. The chain of predecessors names the members too, but it breaks
//! where no keeper describes a segment, and everything older is then unknown. A successor over an empty
//! segment saves its genesis here first. It has no records from which to make an archive pack.
//! Only `hand_over_installed` removes an entry, once the collection ledger holds its keeper release row.
//! A swap that lost leaves an entry whose keepers are asked like any other and answer that they store nothing.

use std::collections::BTreeMap;

use logkeeper_contract::{KeeperId, Member, PoolName, SegmentGenesis, StoreIncarnation, Zone};

use super::*;
use super::annex_records::{read_tagged_json, tagged_json};
use crate::{KeeperJournaled, database_scope::SegmentKeepers};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keepers_step;
use keepers_step::{Change, Form};

const INSTALLED: &[u8] = rtdb_value::format_tag::named(b"rtdb/installed-keepers/v4\0");

fn installed_keepers_key(db: &DbRef) -> String {
    logkeeper::locator::head_annex_key(db, "installed-keepers")
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledKeepers {
    /// A departure changes the bytes even when no roster remains. Tags can be content based.
    departure: u64,
    segments: BTreeMap<Uuid, Installation>,
}

/// Keep the origin through a roster's upgrade to the full empty genesis.
/// A retry cannot reclassify a public key or reuse a cancelled turn.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Installation {
    origin: Origin,
    segment: InstalledSegment,
}

#[derive(PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
enum Origin {
    Public,
    Private { expected: u64, turn: Vec<u8> },
}

enum Update {
    Register(Origin),
    Preserve,
}

/// One exact roster from a departure census. Only this module can pair it
/// with a public read that proves its private attempt was abandoned.
#[derive(Debug)]
pub struct DepartingKeeper {
    roster: SegmentKeepers,
    cancelled: Option<(HeadVersion, HeadVersion)>,
}

impl DepartingKeeper {
    pub fn roster(&self) -> &SegmentKeepers { &self.roster }

    pub fn is_cancelled_private(&self) -> bool { self.cancelled.is_some() }

    pub(crate) fn cancelled_private(&self) -> Option<(HeadVersion, HeadVersion)> { self.cancelled }
}

#[derive(PartialEq, Eq, serde::Deserialize, serde::Serialize)]
enum InstalledSegment {
    Roster(InstalledRoster),
    /// A complete Logkeeper genesis also names its own keepers.
    Empty(Vec<u8>),
}

/// Only a position, never authority to release a hold. Bound the number of
/// names by the first read so a busy destination cannot extend this pass.
/// A fresh fenced census catches insertions on either side of the cursor.
#[derive(Clone, Copy, Debug)]
pub struct DepartureCursor {
    after: Uuid,
    remaining: usize,
}

impl InstalledKeepers {
    /// Discard the register image before awaiting a public head observation.
    /// Each name consumes one slot, including names from other pools.
    fn departure_batch(
        self, after: Option<DepartureCursor>, limit: usize,
    ) -> (Vec<(Uuid, Installation)>, Option<DepartureCursor>) {
        let remaining = after.map_or(self.segments.len(), |cursor| cursor.remaining);
        let mut entries = self.segments.into_iter()
            .skip_while(|(id, _)| after.is_some_and(|cursor| *id <= cursor.after))
            .take(remaining).peekable();
        let batch: Vec<_> = entries.by_ref().take(limit).collect();
        let next = batch.last().and_then(|(id, _)| entries.peek().map(|_| DepartureCursor {
            after: *id, remaining: remaining - batch.len(),
        }));
        (batch, next)
    }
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
    fn record(&mut self, genesis: &SegmentGenesis, update: Update) -> Result<bool, RegisterError> {
        let id = Uuid::from_u128(genesis.id().0);
        let held = self.segments.get_mut(&id);
        let requested = match &update {
            Update::Register(origin) => {
                if held.as_ref().is_some_and(|entry| &entry.origin != origin) { return Err(malformed()); }
                Form::Roster
            }
            Update::Preserve => Form::Genesis,
        };
        let same = held.as_ref().map(|entry| match &entry.segment {
            InstalledSegment::Roster(roster) => (Form::Roster, *roster == InstalledRoster::of(genesis)),
            InstalledSegment::Empty(bytes) => (Form::Genesis, *bytes == genesis.bytes()),
        });
        match keepers_step::change(requested, same) {
            Change::NewRoster => {
                let Update::Register(origin) = update else { return Err(malformed()) };
                let segment = InstalledSegment::Roster(InstalledRoster::of(genesis));
                self.segments.insert(id, Installation { origin, segment });
            }
            Change::SaveGenesis => held.ok_or_else(malformed)?.segment = InstalledSegment::Empty(genesis.bytes()),
            Change::Keep => return Ok(false),
            Change::Lost => return Err(RegisterError::Lost),
            Change::Conflict => return Err(malformed()),
        }
        Ok(true)
    }

    /// Validate against this attempt's register image. An error discards the entire
    /// draft. A concurrent handover can already have removed the same entry.
    fn forget(&mut self, db: &DbRef, receipts: &[KeeperJournaled<SegmentKeepers>]) -> Result<bool, RegisterError> {
        let before = self.segments.len();
        for receipt in receipts {
            let kept = receipt.roster();
            if !kept.db.same_database(db) { return Err(malformed()); }
            let id = Uuid::from_u128(kept.segment.0);
            if let Some(entry) = self.segments.remove(&id) {
                let installed = entry.segment.keepers(db, id).ok_or_else(malformed)?;
                if !installed.names_the_same(kept) { return Err(malformed()); }
            }
        }
        Ok(keepers_step::let_go(before, self.segments.len()))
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
        &self, next: &HeadRecord, expected: &Tag, private: Option<(&PendingRestore<'_>, HeadVersion)>,
    ) -> Result<(HeadObject, KeepersOnRecord), RegisterError> {
        let Head::Hot { genesis, .. } = &next.head else { return Err(malformed()); };
        let head = head_key(&next.db);
        let key = installed_keepers_key(&next.db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut installed, tag) = Self::decode_installed(self.installed_object(&next.db).await?)?;
            let object = self.matching_head(&head, expected).await?;
            // Bind private provenance to the exact claim and the working head
            // under the head tag we just checked, even if the later swap loses.
            let origin = if let Some((pending, version)) = private {
                let turn = restore::issue(pending).ok_or_else(malformed)?;
                let checked = RestoreTurn { db: next.db.clone(), input: Bytes::copy_from_slice(&turn) };
                let (prior, ..) = visible(object.bytes(), HeadView::Current(Some(&checked)))?;
                if prior.version != version { return Err(RegisterError::Lost); }
                Origin::Private { expected: version.0, turn: turn.to_vec() }
            } else {
                if restore::marked(object.bytes()) { return Err(RegisterError::Busy); }
                Origin::Public
            };
            if !installed.record(genesis, Update::Register(origin))? || self.save_installed(&key, &installed, tag).await? {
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
        self.update_installed_keepers(&genesis.db, |installed| installed.record(genesis, Update::Preserve)).await
    }

    pub(crate) async fn empty_genesis(&self, db: &DbRef, id: SegmentId) -> ReadResult<Option<SegmentGenesis>> {
        let installed = self.read_installed_keepers(db).await?;
        match installed.segments.get(&Uuid::from_u128(id.0)).map(|entry| &entry.segment) {
            Some(InstalledSegment::Empty(bytes)) => InstalledSegment::open(bytes, db, id).map(Some),
            Some(InstalledSegment::Roster(_)) | None => Ok(None),
        }
    }

    /// Every segment that a head installed or tried to install, and that the collection ledger has not taken over.
    pub(crate) async fn installed_keepers(&self, db: &DbRef) -> ReadResult<Vec<SegmentKeepers>> {
        let installed = self.read_installed_keepers(db).await?;
        installed.segments.into_iter()
            .map(|(segment, entry)| entry.segment.keepers(db, segment).ok_or(Refusal::Corrupted)).collect()
    }

    /// A pending turn refuses the public read. Exposure, even before a move
    /// and wake, would have passed every expected version on the private chain.
    pub(crate) async fn departure_page(
        &self, db: &DbRef, after: Option<DepartureCursor>, limit: usize,
    ) -> ReadResult<(Vec<DepartingKeeper>, Option<DepartureCursor>)> {
        if limit == 0 { return Err(Refusal::InvalidBasis); }
        let (batch, next) = self.read_installed_keepers(db).await?.departure_batch(after, limit);
        let public = if batch.iter().any(|(_, entry)| matches!(&entry.origin, Origin::Private { .. })) {
            let observed = self.read(db, None).await?.head;
            (observed.pool != db.pool && matches!(observed.value, Head::Cold(_) | Head::Hot { .. })).then_some(observed.version)
        } else { None };
        let mut selected = Vec::new();
        for (id, entry) in batch {
            let roster = entry.segment.keepers(db, id).ok_or(Refusal::Corrupted)?;
            if roster.db.pool != db.pool { continue; }
            let private = match entry.origin {
                Origin::Public => None,
                Origin::Private { expected, turn } => {
                    if turn.len() != restore::TURN || expected == 0 { return Err(Refusal::Corrupted); }
                    Some(HeadVersion(expected))
                }
            };
            let cancelled = private.zip(public).filter(|(expected, observed)| {
                keepers_step::abandoned(expected.0, observed.0)
            });
            selected.push(DepartingKeeper { roster, cancelled });
        }
        Ok((selected, next))
    }

    /// The full census follows the departure fence. An individual key only needs its own entry.
    pub(crate) async fn installed_for_handover(&self, db: &DbRef, only: Option<SegmentId>) -> ReadResult<Vec<SegmentKeepers>> {
        if only.is_none() { self.fence_installations(db).await?; }
        let mut installed = self.installed_keepers(db).await?;
        installed.retain(|entry| draft_step::hand_over(only.map(|id| id.0), entry.segment.0));
        Ok(installed)
    }

    /// Remove all accepted entries in one tagged update, rechecking each roster on conflict.
    pub(crate) async fn hand_over_installed(&self, db: &DbRef, receipts: &[KeeperJournaled<SegmentKeepers>]) -> ReadResult<()> {
        if keepers_step::keeps_all(receipts.len()) { return Ok(()); }
        self.update_installed_keepers(db, |installed| installed.forget(db, receipts)).await.map_err(read_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_log_release::keeper_journaled;

    fn segment(pool: &str, store: u128) -> Installation {
        let roster = InstalledRoster {
            pool: pool.into(), issued_ms: 5,
            members: vec![InstalledMember { keeper: Uuid::from_u128(1), zone: "z1".into(), store: Uuid::from_u128(store) }],
        };
        Installation { origin: Origin::Public, segment: InstalledSegment::Roster(roster) }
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
        assert!(registers.installed_for_handover(&db, None).await.unwrap().is_empty());
        assert!(!registers.save_installed(&key, &delayed, tag).await.unwrap());
        assert!(registers.installed_keepers(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_receipt_must_match_the_entire_installed_roster() {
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
        registers.hand_over_installed(&db, &[]).await.unwrap();
        assert_eq!(left().await, [7, 8], "nobody took them over");
        assert!(registers.installed_for_handover(&db, Some(SegmentId(99))).await.unwrap().is_empty());
        let mut wrong = held[1].clone();
        wrong.issued_by_ms += 1;
        let batch = [keeper_journaled(held[0].clone()), keeper_journaled(wrong)];
        assert!(registers.hand_over_installed(&db, &batch).await.is_err());
        assert_eq!(left().await, [7, 8], "one mismatch leaves the entire draft unpublished");
        let mut wrong = held[0].clone();
        wrong.db.pool = moved.pool.clone();
        assert!(registers.hand_over_installed(&db, &[keeper_journaled(wrong)]).await.is_err());
        let mut wrong = held[0].clone();
        wrong.db.db = logkeeper_contract::DbId(2);
        assert!(registers.hand_over_installed(&db, &[keeper_journaled(wrong)]).await.is_err());
        let mut wrong = held[0].clone();
        wrong.members[0].store = StoreIncarnation(11);
        assert!(registers.hand_over_installed(&db, &[keeper_journaled(wrong)]).await.is_err());
        assert_eq!(left().await, [7, 8]);
        let one = registers.installed_for_handover(&db, Some(SegmentId(7))).await.unwrap();
        assert_eq!(one, held[..1]);
        registers.hand_over_installed(&db, &[keeper_journaled(one[0].clone())]).await.unwrap();
        assert_eq!(left().await, [8]);
        let both: Vec<_> = held.into_iter().map(keeper_journaled).collect();
        registers.hand_over_installed(&db, &both).await.unwrap();
        assert!(left().await.is_empty(), "a concurrent removal is already complete");
    }

    #[tokio::test]
    async fn a_departure_has_a_finite_budget_and_the_final_census_still_sees_skipped_names() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        registers.update_installed_keepers(&db, |held| {
            for id in [2, 4] { held.segments.insert(Uuid::from_u128(id), segment("p1", id)); }
            Ok(true)
        }).await.unwrap();
        let (first, next) = registers.departure_page(&db, None, 1).await.unwrap();
        assert_eq!(first[0].roster().segment, SegmentId(2));
        registers.hand_over_installed(&db, &[keeper_journaled(first[0].roster().clone())]).await.unwrap();
        registers.update_installed_keepers(&db, |held| {
            for id in [1, 3, 5] { held.segments.insert(Uuid::from_u128(id), segment("p2", id)); }
            Ok(true)
        }).await.unwrap();
        let (foreign, end) = registers.departure_page(&db, next, 32).await.unwrap();
        assert!(foreign.is_empty() && end.is_none());
        let fenced = registers.installed_for_handover(&db, None).await.unwrap();
        assert!(fenced.iter().any(|entry| entry.db == db && entry.segment == SegmentId(4)));
        let (retry, _) = registers.departure_page(&db, None, 32).await.unwrap();
        assert_eq!(retry[0].roster().segment, SegmentId(4));
    }

    #[tokio::test]
    async fn a_batch_removes_only_the_selected_rosters_in_one_tagged_update() {
        let counted = logkeeper_testkit::CountingRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let registers = ScopedHeadRegisters::new(counted.clone());
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        registers.update_installed_keepers(&db, |held| {
            for id in 1..=64 {
                held.segments.insert(Uuid::from_u128(id), segment(if id == 17 { "p2" } else { "p1" }, id));
            }
            Ok(true)
        }).await.unwrap();
        counted.counts.take();
        assert!(registers.departure_page(&db, None, 0).await.is_err());
        let (first, more) = registers.departure_page(&db, None, 16).await.unwrap();
        assert_eq!((first.len(), more.is_some()), (16, true));
        let (foreign, more) = registers.departure_page(&db, more, 1).await.unwrap();
        assert!(foreign.is_empty() && more.is_some());
        let (rest, more) = registers.departure_page(&db, more, 47).await.unwrap();
        assert_eq!((rest.len(), more.is_some()), (47, false));
        assert_eq!(counted.counts.take()["get"], 3);
        assert_eq!(rest[0].roster().segment, SegmentId(18));
        assert!(rest.iter().all(|item| item.cancelled_private().is_none()));
        let batch: Vec<_> = registers.installed_keepers(&db).await.unwrap().into_iter()
            .filter(|entry| entry.db.pool == db.pool).map(keeper_journaled).collect();
        counted.counts.take();
        registers.hand_over_installed(&db, &batch).await.unwrap();
        let cost = counted.counts.take();
        assert_eq!(cost["get"], 1);
        assert_eq!(cost.values().sum::<usize>(), 2, "one read and one tagged write");
        let left = registers.installed_keepers(&db).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].segment, SegmentId(17));
    }

    #[tokio::test]
    async fn two_empty_rolls_at_one_base_keep_their_own_genesis_through_retry_and_park() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let genesis = |seed| crate::sealed_frame::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[seed; 32]), Lsn(1));
        let (one, two) = (genesis(1), genesis(2));
        let db = &one.db;
        registers.provision_installed_keepers(db).await.unwrap();
        for entry in [&one, &two] {
            registers.update_installed_keepers(db, |held| held.record(entry, Update::Register(Origin::Public))).await.unwrap();
            assert_eq!(registers.empty_genesis(db, entry.id()).await.unwrap(), None);
        }
        let hot = Head::hot(one.clone());
        let next = Head::hot(two.clone());
        let parked = Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new()));
        for _ in 0..2 {
            registers.keep_empty_predecessor(&hot, &next).await.unwrap();
            registers.keep_empty_predecessor(&next, &parked).await.unwrap();
            registers.update_installed_keepers(db, |held| held.record(&one, Update::Register(Origin::Public))).await.unwrap();
            for entry in [&one, &two] {
                assert_eq!(registers.empty_genesis(db, entry.id()).await.unwrap().as_ref(), Some(entry));
            }
        }
        assert_eq!(InstalledSegment::open(&one.bytes(), db, two.id()), Err(Refusal::Corrupted));
        let mut installed = registers.installed_for_handover(db, Some(one.id())).await.unwrap();
        registers.hand_over_installed(db, &[keeper_journaled(installed.pop().unwrap())]).await.unwrap();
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
        assert_eq!(held.record(&genesis, Update::Preserve), Err(RegisterError::Lost));
        assert_eq!(held.record(&genesis, Update::Register(Origin::Public)), Ok(true));
        assert_eq!(held.record(&genesis, Update::Register(Origin::Public)), Ok(false));
        let private = || Update::Register(Origin::Private { expected: 2, turn: vec![1; restore::TURN] });
        assert_eq!(held.record(&genesis, private()), Err(malformed()));
        let mut hidden = InstalledKeepers::default();
        assert_eq!(hidden.record(&genesis, private()), Ok(true));
        assert_eq!(hidden.record(&genesis, Update::Preserve), Ok(true));
        assert_eq!(hidden.record(&genesis, private()), Ok(false));
        assert_eq!(hidden.record(&genesis, Update::Register(Origin::Public)), Err(malformed()));
        let different_turn = Origin::Private { expected: 2, turn: vec![2; restore::TURN] };
        assert_eq!(hidden.record(&genesis, Update::Register(different_turn)), Err(malformed()));
        let mut other = InstalledRoster::of(&genesis);
        other.members[0].store = Uuid::from_u128(other.members[0].store.as_u128() ^ 1);
        for conflict in [InstalledSegment::Roster(other), InstalledSegment::Empty(vec![0])] {
            held.segments.insert(id, Installation { origin: Origin::Public, segment: conflict });
            assert_eq!(held.record(&genesis, Update::Register(Origin::Public)), Err(malformed()));
            assert_eq!(held.record(&genesis, Update::Preserve), Err(malformed()));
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
        for other in [untagged.to_vec(), [b"rtdb/installed-keepers/v3\0".as_slice(), untagged].concat()] {
            assert_eq!(read_tagged_json::<InstalledKeepers>(INSTALLED, &other).err(), Some(malformed()));
        }
    }
}
