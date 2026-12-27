//! Durable rosters for segment attempts, with one tagged directory beside the head.
//! Logkeeper reserves a name before key creation or keeper requests. The head
//! writer and the recovery worker compete to admit or withdraw that reservation.
//!
//! A segment takes its first record only after a head swap installs it, and its members are here before that swap is sent.
//! So a segment that is not here never held a record. The chain of predecessors names the members too, but it breaks
//! where no keeper describes a segment, and everything older is then unknown. A successor over an empty
//! segment saves its genesis here first. It has no records from which to make an archive pack.
//! Only `hand_over_installed` removes an entry, once the collection ledger holds its keeper release row.
//! A swap that lost leaves an entry whose keepers are asked like any other and answer that they store nothing.

use std::collections::BTreeMap;

use logkeeper_contract::{KeeperId, Member, SegmentGenesis, StoreIncarnation, Zone};

use super::*;
use super::seal_preparations::{read_tagged_json, tagged_json};
use crate::{KeeperJournaled, database_scope::SegmentKeepers};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keepers_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod installed_keepers_w31_step;
mod pages;
use installed_keepers_w31_step::{self as attempt_step, Link};
use keepers_step::{Change, Form};

const INSTALLED: &[u8] = rtdb_value::format_tag::named(b"rtdb/installed-keepers/v8\0");

pub(super) fn birth_slot(db: &LogRef) -> Result<(String, Bytes), RegisterError> {
    Ok((installed_keepers_key(db), tagged_json(INSTALLED, &pages::Directory::default())?))
}

fn installed_keepers_key(db: &LogRef) -> String {
    log_sidecar_key(db, "installed-keepers")
}

#[derive(Clone, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledKeepers {
    segments: BTreeMap<Uuid, Installation>,
}

/// Keep the origin through a roster's upgrade to the full empty genesis.
/// A retry cannot reclassify a public key or reuse a cancelled turn.
#[derive(Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Installation {
    origin: Origin,
    segment: InstalledSegment,
}

#[derive(Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
enum Origin {
    Preparing { tag: String, expected: u64 },
    Withdrawn { expected: u64 },
    Closed,
    /// May still win its head CAS. Before replacing a public open head we
    /// permanently protect that winner, including an empty predecessor.
    Sending { expected: u64, tag: String },
    Public,
    /// Only the chain selected by the private Park is protected before
    /// exposure. A losing sibling at the same version stays unprotected.
    Private { expected: u64, turn: Vec<u8>, previous: Option<Uuid>, protection: Protection },
    Excluded { expected: u64 },
}

/// Only the selected Park tip carries a cursor. Its directory comparison
/// also protects every link it passes, so a restart can trust the frontier.
#[derive(Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
enum Protection {
    Pending,
    Next { id: Uuid, expected: u64 },
    Complete,
}

impl Origin {
    fn attempt(&self) -> attempt_step::Attempt {
        use attempt_step::Attempt;
        match self {
            Self::Preparing { expected, .. } => Attempt::Preparing(*expected),
            Self::Withdrawn { expected } => Attempt::Withdrawn(*expected),
            Self::Closed => Attempt::Closed,
            Self::Sending { .. } | Self::Public | Self::Private { .. } | Self::Excluded { .. } => Attempt::Advanced,
        }
    }
}

impl Installation {
    /// Check the exact turn, pool and descending version before following a
    /// predecessor. The marked parked base is the only end of the chain.
    fn private_link(
        &self, db: &LogRef, id: Uuid, turn: &[u8], base: u64, version: u64,
    ) -> Result<Protection, RegisterError> {
        let Origin::Private { expected, turn: held, previous, .. } = &self.origin else { return Err(malformed()) };
        let own_roster = self.segment.clone().keepers(db, id).is_some_and(|roster| log_ref(&roster.db) == *db);
        let link = attempt_step::link(held.as_slice() == turn, own_roster, previous.is_some(), *expected, version, base);
        match (link, previous) {
            (Link::Before(expected), Some(id)) => Ok(Protection::Next { id: *id, expected }),
            (Link::Last, None) => Ok(Protection::Complete),
            (Link::Refused | Link::Before(_) | Link::Last, _) => Err(malformed()),
        }
    }

    /// The next link that the chain below this Park tip has to protect, or none once the whole chain is protected.
    fn frontier(
        &self, db: &LogRef, tip: Uuid, turn: &[u8], base: u64, version: u64,
    ) -> Result<Option<Protection>, RegisterError> {
        let first = self.private_link(db, tip, turn, base, version)?;
        let Origin::Private { protection, .. } = &self.origin else { return Err(malformed()) };
        match *protection {
            Protection::Complete => Ok(None),
            Protection::Pending => Ok(Some(first)),
            Protection::Next { expected, .. } if !attempt_step::resumes(expected, base, version) => Err(malformed()),
            next => Ok(Some(next)),
        }
    }
}

/// The Park tip of a restore, and the head version that its installation was admitted over.
fn restored_tip(db: &LogRef, working: &HeadRecord) -> Result<(Uuid, u64), RegisterError> {
    let checkpoint = working.head.checkpoint().ok_or_else(malformed)?;
    if checkpoint.log_ref != *db { return Err(malformed()); }
    let version = working.version.0.checked_sub(2).ok_or_else(malformed)?;
    Ok((Uuid::from_u128(checkpoint.genesis().id().0), version))
}

enum Update {
    Register(Origin),
    Admit { tag: String, expected: u64, origin: Origin },
    Preserve,
}

/// A census result schedules work. Only a fresh conditional transition
/// and Logkeeper's independent point read authorize exact exclusion.
#[derive(Debug)]
pub struct DepartingKeeper {
    roster: SegmentKeepers,
    candidate: Candidate,
}

#[derive(Clone, Copy, Debug)]
enum Candidate {
    Ordinary,
    Preparation { stale: bool },
    Attempt { stale: bool },
}

impl DepartingKeeper {
    pub fn roster(&self) -> &SegmentKeepers { &self.roster }

    pub(crate) fn is_preparation(&self) -> bool { matches!(self.candidate, Candidate::Preparation { .. }) }

    pub fn needs_walk(&self) -> bool { matches!(self.candidate, Candidate::Ordinary) }

    /// Age only schedules work. A delayed head CAS must lose its tag before
    /// admission can be excluded, even when the head version is unchanged.
    pub fn local_candidate(&self, issued_through: u64) -> bool {
        let stale = match self.candidate {
            Candidate::Preparation { stale } | Candidate::Attempt { stale } => Some(stale),
            Candidate::Ordinary => None,
        };
        attempt_step::is_due(stale, self.roster.issued_by_ms, issued_through)
    }
}

#[derive(Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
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

/// A database moves between the pools of one cell and domain, which its head's address names, so an entry adds its pool.
#[derive(Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledRoster {
    pool: String,
    /// When its genesis was issued.
    issued_ms: u64,
    members: Vec<InstalledMember>,
}

#[derive(Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledMember {
    keeper: Uuid,
    zone: String,
    store: Uuid,
}

impl InstalledRoster {
    fn of(genesis: &SegmentGenesis) -> Self {
        Self {
            pool: genesis.log_ref.owner.group.as_str().to_owned(), issued_ms: genesis.issued_ms(),
            members: genesis.members.iter().map(|member| InstalledMember {
                keeper: Uuid::from_u128(member.keeper.0), zone: member.zone.as_str().to_owned(),
                store: Uuid::from_u128(member.store.0),
            }).collect(),
        }
    }

    fn keepers(self, db: &LogRef, segment: Uuid) -> Option<SegmentKeepers> {
        let (mut db, issued_by_ms) = (log_address::database(db).ok()?, self.issued_ms);
        db.pool.name = self.pool.try_into().ok()?;
        let members = self.members.into_iter().map(|member| Some(Member {
            keeper: KeeperId(member.keeper.as_u128()), zone: Zone::new(member.zone)?,
            store: StoreIncarnation(member.store.as_u128()),
        })).collect::<Option<Vec<_>>>()?;
        keepers_step::names_keepers(members.len())
            .then_some(SegmentKeepers { db, segment: SegmentId(segment.as_u128()), members, issued_by_ms })
    }
}

impl InstalledSegment {
    fn open(bytes: &[u8], db: &LogRef, id: SegmentId) -> ReadResult<SegmentGenesis> {
        let genesis = SegmentGenesis::decode(bytes).ok_or(Refusal::Corrupted)?;
        if !keepers_step::open_genesis(genesis.id().0, id.0, genesis.log_ref.same_log(db)) {
            return Err(Refusal::Corrupted);
        }
        Ok(genesis)
    }

    fn keepers(self, db: &LogRef, segment: Uuid) -> Option<SegmentKeepers> {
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
            Update::Admit { tag, expected, origin } => {
                let entry = held.ok_or(RegisterError::Lost)?;
                if !matches!(&entry.origin, Origin::Preparing { tag: held_tag, expected: version }
                    if held_tag == tag && version == expected) { return Err(RegisterError::Lost); }
                if entry.segment != InstalledSegment::Roster(InstalledRoster::of(genesis)) { return Err(malformed()); }
                entry.origin = origin.clone();
                return Ok(true);
            }
            Update::Register(origin) => {
                if matches!(origin, Origin::Preparing { .. }) && held.is_some() { return Err(RegisterError::Lost); }
                if held.as_ref().is_some_and(|entry| &entry.origin != origin) { return Err(malformed()); }
                Form::Roster
            }
            Update::Preserve => {
                if held.as_ref().is_some_and(|entry| matches!(entry.origin, Origin::Preparing { .. } | Origin::Withdrawn { .. } | Origin::Closed | Origin::Excluded { .. })) {
                    return Err(RegisterError::Lost);
                }
                Form::Genesis
            }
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
    fn forget(&mut self, db: &LogRef, receipts: &[&KeeperJournaled<SegmentKeepers>]) -> Result<bool, RegisterError> {
        let before = self.segments.len();
        for receipt in receipts {
            let kept = receipt.roster();
            if !log_ref(&kept.db).same_log(db) { return Err(malformed()); }
            let id = Uuid::from_u128(kept.segment.0);
            if let Some(entry) = self.segments.remove(&id) {
                if matches!(entry.origin, Origin::Preparing { .. } | Origin::Withdrawn { .. }) { return Err(RegisterError::Busy); }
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
    async fn update_installed_keepers(
        &self, db: &LogRef, id: Uuid, update: impl Fn(&mut InstalledKeepers) -> Result<bool, RegisterError>,
    ) -> Result<(), RegisterError> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut directory, tag) = self.edit_directory(db).await?;
            directory.advance()?;
            match directory.change_page(self, db, id, &update).await {
                Err(RegisterError::Busy) => continue,
                other => other?,
            }
            if !directory.changed() || self.save_installed(db, directory, tag).await? { return Ok(()); }
        }
        Err(RegisterError::Busy)
    }

    pub(super) async fn matching_head(&self, key: &str, expected: &Tag) -> Result<HeadObject, RegisterError> {
        let object = self.head_object(key).await?.ok_or(RegisterError::Lost)?;
        if object.tag() != expected { return Err(RegisterError::Lost); }
        self.published(object).await
    }

    /// Take the directory tag before checking the head, also on retries. A departure
    /// fence after the head check then excludes even a delayed first reservation.
    async fn record_attempt(
        &self, genesis: &SegmentGenesis, expected: &Tag, update: impl Fn(&HeadObject) -> Result<Update, RegisterError>,
    ) -> Result<(), RegisterError> {
        let db = &genesis.log_ref;
        let head = head_key(db);
        let id = Uuid::from_u128(genesis.id().0);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut directory, tag) = self.edit_directory(db).await?;
            let object = self.matching_head(&head, expected).await?;
            let change = update(&object)?;
            directory.advance()?;
            match directory.change_page(self, db, id, |page| page.record(genesis, change)).await {
                Err(RegisterError::Busy) => continue,
                other => other?,
            }
            if self.save_installed(db, directory, tag).await? { return Ok(()); }
        }
        Err(RegisterError::Busy)
    }

    pub(super) async fn reserve_installation(
        &self, genesis: &SegmentGenesis, tag: &Tag, envelope: &SealEnvelope,
    ) -> Result<(), RegisterError> {
        if envelope.log_ref() != &genesis.log_ref { return Err(malformed()); }
        let turn = RestoreTurn::from_seal(envelope)?;
        self.record_attempt(genesis, tag, |object| {
            let (prior, ..) = visible(object.bytes(), HeadView::Current(turn.as_ref()))?;
            if prior.version != envelope.expected() || prior.log_ref != genesis.log_ref { return Err(RegisterError::Lost); }
            Ok(Update::Register(Origin::Preparing { tag: tag.0.clone(), expected: prior.version.0 }))
        }).await
    }

    /// The client abandoned this exact attempt. A later phase requires the
    /// usual proof of exclusion, even when the caller saw its own write lose.
    pub(super) async fn withdraw_installation(
        &self, genesis: &SegmentGenesis, envelope: &SealEnvelope,
    ) -> Result<(), RegisterError> {
        if envelope.log_ref() != &genesis.log_ref { return Err(malformed()); }
        let id = Uuid::from_u128(genesis.id().0);
        let expected = envelope.expected().0;
        self.update_installed_keepers(&genesis.log_ref, id, |page| {
            let Some(entry) = page.segments.get_mut(&id) else { return Ok(false) };
            if !attempt_step::withdrawal(entry.origin.attempt(), expected).ok_or(RegisterError::Busy)? {
                return Ok(false);
            }
            if entry.segment != InstalledSegment::Roster(InstalledRoster::of(genesis)) { return Err(malformed()); }
            entry.origin = Origin::Withdrawn { expected };
            Ok(true)
        }).await
    }

    /// Admission and withdrawal compete for the same Preparing row. Only admission
    /// permits a swap. Neither a withdrawn nor an absent row can be admitted.
    pub(super) async fn record_installed_keepers(
        &self, next: &HeadRecord, tag: &Tag, version: HeadVersion, private: Option<&PendingRestore<'_>>,
    ) -> Result<KeepersOnRecord, RegisterError> {
        let Head::Open { genesis, .. } = &next.head else { return Err(malformed()); };
        if genesis.log_ref != next.log_ref { return Err(malformed()); }
        self.record_attempt(genesis, tag, |object| {
            let origin = if let Some(pending) = private {
                let turn = restore::issue(pending).ok_or_else(malformed)?;
                let checked = RestoreTurn { db: next.log_ref.clone(), input: Bytes::copy_from_slice(&turn) };
                let (prior, ..) = visible(object.bytes(), HeadView::Current(Some(&checked)))?;
                if prior.version != version { return Err(RegisterError::Lost); }
                let previous = prior.head.segment().map(|segment| Uuid::from_u128(segment.id.0));
                Origin::Private { expected: version.0, turn: turn.to_vec(), previous, protection: Protection::Pending }
            } else {
                if restore::marked(object.bytes()) { return Err(RegisterError::Busy); }
                Origin::Sending { expected: version.0, tag: tag.0.clone() }
            };
            Ok(Update::Admit { tag: tag.0.clone(), expected: version.0, origin })
        }).await?;
        Ok(KeepersOnRecord(OnRecord::Segment { head: head_key(&next.log_ref), segment: genesis.id() }))
    }

    /// Before a public seal can displace the current open winner, make that
    /// winner ineligible for exclusion forever. Annex edits keep it named.
    pub(super) async fn protect_public(&self, before: &Head) -> Result<(), RegisterError> {
        let Head::Open { genesis, .. } = before else { return Ok(()) };
        let id = Uuid::from_u128(genesis.id().0);
        self.update_installed_keepers(&genesis.log_ref, id, |page| {
            let entry = page.segments.get_mut(&id).ok_or(RegisterError::Lost)?;
            match entry.origin {
                Origin::Public => Ok(false),
                Origin::Sending { .. } => {
                    entry.origin = Origin::Public;
                    Ok(true)
                }
                _ => Err(malformed()),
            }
        }).await
    }

    /// Protect at most one directory batch per exposure, including the Park
    /// tip. A durable partial batch answers Busy with the same Park hidden.
    /// A retry reads only that tip and the next batch of exact predecessors.
    pub(super) async fn protect_restore(
        &self, db: &LogRef, pending: &PendingRestore<'_>, base: HeadVersion, working: &HeadRecord,
    ) -> Result<(), RegisterError> {
        let turn = restore::issue(pending).ok_or_else(malformed)?;
        let (tip, version) = restored_tip(db, working)?;
        let (mut directory, tag) = self.edit_directory(db).await?;
        let (entries, _) = directory.entries(self, db, None, 1, Some(tip)).await?;
        let (_, selected) = entries.into_iter().next().ok_or(RegisterError::Lost)?;
        let Some(mut cursor) = selected.frontier(db, tip, &turn, base.0, version)? else { return Ok(()) };
        directory.advance()?;
        for _ in 1..pages::CAPACITY {
            let Protection::Next { id, expected } = cursor else { break };
            if id == tip { return Err(malformed()); }
            directory.change_page(self, db, id, |page| {
                let entry = page.segments.get_mut(&id).ok_or(RegisterError::Lost)?;
                cursor = entry.private_link(db, id, &turn, base.0, expected)?;
                let Origin::Private { protection, .. } = &mut entry.origin else { return Err(malformed()) };
                if *protection != Protection::Pending { return Err(malformed()); }
                *protection = Protection::Complete;
                Ok(true)
            }).await?;
        }
        self.publish_frontier(db, tip, &selected.origin, cursor, directory, tag).await
    }

    /// Move the cursor of the Park tip in the write that protects the links before it. `held` is the tip's entry as the
    /// batch read it. The restore stays hidden until the cursor has passed the whole chain.
    async fn publish_frontier(
        &self, db: &LogRef, tip: Uuid, held: &Origin, cursor: Protection, mut directory: pages::Directory, tag: Tag,
    ) -> Result<(), RegisterError> {
        directory.change_page(self, db, tip, |page| {
            let entry = page.segments.get_mut(&tip).ok_or(RegisterError::Lost)?;
            if entry.origin != *held { return Err(RegisterError::Lost); }
            let Origin::Private { protection, .. } = &mut entry.origin else { return Err(malformed()) };
            *protection = cursor;
            Ok(true)
        }).await?;
        if !self.save_installed(db, directory, tag).await? || cursor != Protection::Complete {
            return Err(RegisterError::Busy);
        }
        Ok(())
    }

    /// An admitted head write might still arrive. Close its exact physical
    /// tag first, then compare the roster again. A winner cannot disappear
    /// from a public head before protect_public or protect_restore wins this
    /// same directory comparison. An active restore refuses the public read.
    pub(crate) async fn exclude_attempt(
        &self, receipt: &KeeperJournaled<SegmentKeepers>,
    ) -> ReadResult<Option<HeadVersion>> {
        let kept = receipt.roster();
        let Some((origin, roster)) = self.installation(&log_ref(&kept.db), kept.segment).await? else { return Ok(None) };
        if !roster.names_the_same(kept) { return Err(Refusal::InvalidBasis); }
        if let Origin::Excluded { expected } = &origin { return Ok(Some(HeadVersion(*expected))); }
        let Some(expected) = self.excludable(kept, &origin).await? else { return Ok(None) };
        self.replace_origin(kept, &origin, Origin::Excluded { expected }, RegisterError::Lost).await?;
        Ok(Some(HeadVersion(expected)))
    }

    /// The version that an attempt was admitted over, once the public head shows that it can never arrive.
    async fn excludable(&self, kept: &SegmentKeepers, origin: &Origin) -> ReadResult<Option<u64>> {
        let db = &log_ref(&kept.db);
        let observed = self.read_log(db, None).await?;
        let (register, record) = observed.public_record()?;
        let current = record.head.segment().map(|segment| segment.id.0);
        if attempt_step::head_protects(matches!(record.head, Head::Ended { .. }), current, kept.segment.0) { return Ok(None); }
        match origin {
            Origin::Sending { expected, tag } => {
                self.close_attempt(&register.object, &record, db, tag, *expected).await?;
                Ok(Some(*expected))
            }
            Origin::Private { expected, turn, protection, .. } => {
                let base = turn.get(restore::TURN - HEADER_SIZE..).ok_or(Refusal::Corrupted)?;
                let revision = register.object.bytes().get(revision::PREFIX..revision::PREFIX + HEADER_SIZE).ok_or(Refusal::Corrupted)?;
                if !keepers_step::abandoned(base < revision, *protection != Protection::Pending) { return Ok(None); }
                Ok(Some(*expected))
            }
            _ => Ok(None),
        }
    }

    /// Stamp a new revision without changing logical head state.
    /// If the original swap wins instead, this comparison loses.
    async fn close_attempt(
        &self, object: &HeadObject, record: &HeadRecord, db: &LogRef, tag: &str, expected: u64,
    ) -> ReadResult<()> {
        match attempt_step::fences(object.tag().0 == tag, record.log_ref == *db, record.version.0, expected) {
            Some(true) => self.fence_attempt(object).await,
            Some(false) => Ok(()),
            None => Err(Refusal::Corrupted),
        }
    }

    /// Replace the origin of the very entry that was read. `moved` answers where the entry is gone or has another origin.
    async fn replace_origin(
        &self, kept: &SegmentKeepers, held: &Origin, next: Origin, moved: RegisterError,
    ) -> ReadResult<()> {
        let (db, id) = (&log_ref(&kept.db), Uuid::from_u128(kept.segment.0));
        self.update_installed_keepers(db, id, |page| {
            let entry = page.segments.get_mut(&id).ok_or_else(|| moved.clone())?;
            if entry.origin != *held { return Err(moved.clone()); }
            if !entry.segment.clone().keepers(db, id).is_some_and(|row| row.names_the_same(kept)) {
                return Err(malformed());
            }
            entry.origin = next.clone();
            Ok(true)
        }).await.map_err(read_error)
    }

    pub(super) async fn excluded(&self, db: &LogRef, segment: SegmentId, version: HeadVersion) -> Result<bool, RegisterError> {
        let held = match self.installation(db, segment).await.map_err(unreadable)? {
            Some((Origin::Excluded { expected }, _)) => Some(expected),
            _ => None,
        };
        Ok(attempt_step::names_version(held, version.0))
    }

    async fn installation(&self, db: &LogRef, segment: SegmentId) -> ReadResult<Option<(Origin, SegmentKeepers)>> {
        let id = Uuid::from_u128(segment.0);
        let (entries, _) = self.installation_entries(db, None, 1, Some(id)).await?;
        let Some((_, entry)) = entries.into_iter().next() else { return Ok(None) };
        let roster = entry.segment.keepers(db, id).ok_or(Refusal::Corrupted)?;
        if log_ref(&roster.db) != *db { return Err(Refusal::InvalidBasis); }
        Ok(Some((entry.origin, roster)))
    }

    pub(super) async fn withdrawn(&self, db: &LogRef, segment: SegmentId, version: HeadVersion) -> Result<bool, RegisterError> {
        let held = match self.installation(db, segment).await.map_err(unreadable)? {
            Some((Origin::Withdrawn { expected }, _)) => Some(expected),
            _ => None,
        };
        Ok(attempt_step::names_version(held, version.0))
    }

    pub(crate) async fn withdraw_preparation(&self, kept: &SegmentKeepers) -> ReadResult<Option<HeadVersion>> {
        let Some((origin, roster)) = self.installation(&log_ref(&kept.db), kept.segment).await? else { return Ok(None) };
        if !roster.names_the_same(kept) { return Err(Refusal::InvalidBasis); }
        let expected = match &origin {
            Origin::Preparing { expected, .. } => *expected,
            Origin::Withdrawn { expected } => return Ok(Some(HeadVersion(*expected))),
            Origin::Public | Origin::Private { .. } | Origin::Sending { .. } | Origin::Excluded { .. } | Origin::Closed => return Ok(None),
        };
        self.replace_origin(kept, &origin, Origin::Withdrawn { expected }, RegisterError::Busy).await?;
        Ok(Some(HeadVersion(expected)))
    }

    /// Keep a withdrawn reservation discoverable across a crash between
    /// tombstoning its key and handing the roster over to the journal.
    pub(crate) async fn close_preparation(
        &self, kept: &SegmentKeepers, version: HeadVersion, retired: &crate::database_scope::RegionalSegmentDrop,
    ) -> ReadResult<()> {
        if !retired.covers(&kept.db, kept.segment) { return Err(Refusal::InvalidBasis); }
        let (db, id) = (&log_ref(&kept.db), Uuid::from_u128(kept.segment.0));
        self.update_installed_keepers(db, id, |page| {
            let Some(entry) = page.segments.get_mut(&id) else { return Ok(false) };
            let withdrawn = entry.origin == (Origin::Withdrawn { expected: version.0 });
            let same_roster = entry.segment.clone().keepers(db, id).is_some_and(|row| row.names_the_same(kept));
            let changed = attempt_step::closes(entry.origin == Origin::Closed, withdrawn, same_roster).ok_or_else(malformed)?;
            entry.origin = Origin::Closed;
            Ok(changed)
        }).await.map_err(read_error)
    }

    /// After the public head has moved or ended, order its last possible old roster before the census.
    /// The same tagged write fences late installations and attests the pool counts.
    pub(crate) async fn installations_clear(&self, db: &LogRef) -> ReadResult<bool> {
        // The fence is a write, so an interrupted birth has to provision the directory first.
        self.finish_head(&head_key(db)).await.map_err(read_error)?;
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut directory, tag) = self.edit_directory(db).await.map_err(read_error)?;
            let clear = match directory.clear(self, db).await {
                Err(RegisterError::Busy) => continue,
                other => other.map_err(read_error)?,
            };
            directory.advance().map_err(read_error)?;
            if self.save_installed(db, directory, tag).await.map_err(read_error)? { return Ok(clear); }
        }
        Err(Refusal::Busy)
    }

    /// A roll, park or end can leave the position unchanged. Preserve that predecessor before the CAS,
    /// even for a private head. A lost comparison leaves the same immutable genesis for a retry.
    pub(super) async fn keep_empty_predecessor(&self, before: &Head, next: &Head) -> Result<(), RegisterError> {
        let Head::Open { segment, genesis, .. } = before else { return Ok(()) };
        let save = keepers_step::preserve(next.recorded().0, genesis.predecessor_end().0, segment.0, genesis.id().0)
            .map_err(|()| malformed())?;
        if !save { return Ok(()); }
        self.update_installed_keepers(&genesis.log_ref, Uuid::from_u128(segment.0), |page| page.record(genesis, Update::Preserve)).await
    }

    pub(crate) async fn empty_genesis(&self, db: &DbRef, id: SegmentId) -> ReadResult<Option<SegmentGenesis>> {
        let db = &log_ref(db);
        let (entries, _) = self.installation_entries(db, None, 1, Some(Uuid::from_u128(id.0))).await?;
        match entries.first().map(|(_, entry)| &entry.segment) {
            Some(InstalledSegment::Empty(bytes)) => InstalledSegment::open(bytes, db, id).map(Some),
            Some(InstalledSegment::Roster(_)) | None => Ok(None),
        }
    }

    /// Every segment that a head installed or tried to install, and that the collection ledger has not taken over.
    pub(crate) async fn installed_keepers(&self, db: &LogRef) -> ReadResult<Vec<SegmentKeepers>> {
        let (entries, _) = self.installation_entries(db, None, usize::MAX, None).await?;
        entries.into_iter()
            .map(|(segment, entry)| entry.segment.keepers(db, segment).ok_or(Refusal::Corrupted)).collect()
    }

    /// Reopen the public head after the roster page. A current open winner
    /// is still protected by the head itself. An unmarked departure can
    /// never prove exclusion from this observation alone.
    pub(crate) async fn departure_page(
        &self, db: &LogRef, after: Option<DepartureCursor>, limit: usize,
    ) -> ReadResult<(Vec<DepartingKeeper>, Option<DepartureCursor>)> {
        if limit == 0 { return Err(Refusal::InvalidBasis); }
        let (batch, next) = self.installation_entries(db, after, limit, None).await?;
        let mut current_tag = None;
        let mut current = None;
        let mut ended = false;
        if batch.iter().any(|(_, entry)| matches!(entry.origin,
            Origin::Preparing { .. } | Origin::Sending { .. } | Origin::Private { protection: Protection::Pending, .. } | Origin::Excluded { .. }))
        {
            let observed = self.read_log(db, None).await?;
            let (register, record) = observed.public_record()?;
            current_tag = Some(register.object.tag().0.clone());
            current = record.head.segment().map(|segment| segment.id);
            ended = matches!(record.head, Head::Ended { .. });
        }
        let mut selected = Vec::new();
        for (id, entry) in batch {
            let roster = entry.segment.keepers(db, id).ok_or(Refusal::Corrupted)?;
            if log_address::group_id(&roster.db.pool) != db.owner { continue; }
            let candidate = match entry.origin {
                Origin::Preparing { tag, .. } => Candidate::Preparation { stale: current_tag.as_ref() != Some(&tag) },
                Origin::Withdrawn { .. } | Origin::Closed => Candidate::Preparation { stale: true },
                Origin::Sending { tag, .. } if !ended && current != Some(roster.segment) =>
                    Candidate::Attempt { stale: current_tag.as_ref() != Some(&tag) },
                Origin::Private { protection: Protection::Pending, .. } | Origin::Excluded { .. } if !ended =>
                    Candidate::Attempt { stale: true },
                _ => Candidate::Ordinary,
            };
            selected.push(DepartingKeeper { roster, candidate });
        }
        Ok((selected, next))
    }

    /// One page across every pool after End. Advance the installation
    /// fence once, before reading the oldest remaining name.
    pub(crate) async fn terminal_roster_page(
        &self, db: &LogRef, after: Option<DepartureCursor>,
    ) -> ReadResult<(Vec<SegmentKeepers>, Option<DepartureCursor>)> {
        if after.is_none() { self.installations_clear(db).await?; }
        let (entries, next) = self.installation_entries(db, after, pages::CAPACITY, None).await?;
        let rosters = entries.into_iter()
            .map(|(segment, entry)| entry.segment.keepers(db, segment).ok_or(Refusal::Corrupted))
            .collect::<ReadResult<Vec<_>>>()?;
        Ok((rosters, next))
    }

    /// The full census follows the departure fence. An individual key only needs its own entry.
    pub(crate) async fn installed_for_handover(&self, db: &LogRef, only: Option<SegmentId>) -> ReadResult<Vec<SegmentKeepers>> {
        if only.is_none() { self.installations_clear(db).await?; }
        let id = only.map(|id| Uuid::from_u128(id.0));
        let (entries, _) = self.installation_entries(db, None, usize::MAX, id).await?;
        entries.into_iter().filter(|(segment, _)| draft_step::hand_over(only.map(|id| id.0), segment.as_u128()))
            .map(|(segment, entry)| entry.segment.keepers(db, segment).ok_or(Refusal::Corrupted)).collect()
    }

    /// Remove all accepted entries in one tagged update, rechecking each roster on conflict.
    pub(crate) async fn hand_over_installed(&self, db: &LogRef, receipts: &[KeeperJournaled<SegmentKeepers>]) -> ReadResult<()> {
        if keepers_step::keeps_all(receipts.len()) { return Ok(()); }
        if receipts.len() > pages::CAPACITY { return Err(Refusal::InvalidBasis); }
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut directory, tag) = self.edit_directory(db).await.map_err(read_error)?;
            directory.advance().map_err(read_error)?;
            match directory.forget(self, db, receipts).await {
                Err(RegisterError::Busy) => continue,
                other => other.map_err(read_error)?,
            }
            if !directory.changed() || self.save_installed(db, directory, tag).await.map_err(read_error)? { return Ok(()); }
        }
        Err(Refusal::Busy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::release_evidence::keeper_journaled;

    pub(super) fn segment(pool: &str, store: u128) -> Installation {
        let roster = InstalledRoster {
            pool: pool.into(), issued_ms: 5,
            members: vec![InstalledMember { keeper: Uuid::from_u128(1), zone: "z1".into(), store: Uuid::from_u128(store) }],
        };
        Installation { origin: Origin::Public, segment: InstalledSegment::Roster(roster) }
    }

    pub(super) fn db() -> LogRef {
        LogRef {
            cluster: logkeeper_contract::ClusterId::new("cell").unwrap(),
            owner: logkeeper_testkit::group_in(logkeeper_contract::ScopeId::new("d1").unwrap(), "p1"),
            log: logkeeper_contract::LogId(1),
        }
    }

    pub(super) async fn insert(registers: &ScopedHeadRegisters, db: &LogRef, id: u128, pool: &str) {
        let key = Uuid::from_u128(id);
        registers.update_installed_keepers(db, key, |held| {
            Ok(held.segments.insert(key, segment(pool, id)).is_none())
        }).await.unwrap();
    }

    #[tokio::test]
    async fn a_delayed_roster_cannot_follow_the_last_departure_inventory() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        let (mut delayed, tag) = registers.edit_directory(&db).await.unwrap();
        delayed.advance().unwrap();
        let id = Uuid::from_u128(7);
        delayed.change_page(&registers, &db, id, |page| {
            Ok(page.segments.insert(id, segment("p1", 7)).is_none())
        }).await.unwrap();
        assert!(registers.installed_for_handover(&db, None).await.unwrap().is_empty());
        assert!(!registers.save_installed(&db, delayed, tag).await.unwrap());
        assert!(registers.installed_keepers(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_receipt_must_match_the_entire_installed_roster() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        assert!(registers.installed_keepers(&db).await.is_err(), "an object that is gone is not an empty set");
        registers.provision_installed_keepers(&db).await.unwrap();
        let mut moved = db.clone();
        moved.owner.group = logkeeper_contract::OwnerGroup::new("p2").unwrap();
        for (id, pool) in [(7, "p1"), (8, "p2")] {
            insert(&registers, &db, id, pool).await;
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
        wrong.db.pool = log_address::database(&moved).unwrap().pool;
        assert!(registers.hand_over_installed(&db, &[keeper_journaled(wrong)]).await.is_err());
        let mut wrong = held[0].clone();
        wrong.db.db = Uuid::from_u128(2);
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
        for id in [2, 4] { insert(&registers, &db, id, "p1").await; }
        let (first, next) = registers.departure_page(&db, None, 1).await.unwrap();
        assert_eq!(first[0].roster().segment, SegmentId(2));
        registers.hand_over_installed(&db, &[keeper_journaled(first[0].roster().clone())]).await.unwrap();
        for id in [1, 3, 5] { insert(&registers, &db, id, "p2").await; }
        let (foreign, end) = registers.departure_page(&db, next, 32).await.unwrap();
        assert!(foreign.is_empty() && end.is_none());
        let fenced = registers.installed_for_handover(&db, None).await.unwrap();
        assert!(fenced.iter().any(|entry| log_ref(&entry.db) == db && entry.segment == SegmentId(4)));
        let (retry, _) = registers.departure_page(&db, None, 32).await.unwrap();
        assert_eq!(retry[0].roster().segment, SegmentId(4));
    }

    #[tokio::test]
    async fn a_batch_removes_only_the_selected_rosters_in_one_tagged_update() {
        let counted = logkeeper_testkit::CountingRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let registers = ScopedHeadRegisters::new(counted.clone());
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        for id in 1..=64 {
            insert(&registers, &db, id, if id == 17 { "p2" } else { "p1" }).await;
        }
        counted.counts.take();
        assert!(registers.departure_page(&db, None, 0).await.is_err());
        let (first, more) = registers.departure_page(&db, None, 16).await.unwrap();
        assert_eq!((first.len(), more.is_some()), (16, true));
        assert_eq!(counted.counts.take()["get"], 3, "directory, branch and first leaf");
        let (foreign, more) = registers.departure_page(&db, more, 1).await.unwrap();
        assert!(foreign.is_empty() && more.is_some());
        assert_eq!(counted.counts.take()["get"], 3, "directory, branch and next leaf");
        let (rest, more) = registers.departure_page(&db, more, 47).await.unwrap();
        assert_eq!((rest.len(), more.is_some()), (47, false));
        assert_eq!(counted.counts.take()["get"], 5, "directory and two leaf paths");
        assert_eq!(rest[0].roster().segment, SegmentId(18));
        assert!(rest.iter().all(|item| item.needs_walk()));
        let all = registers.installed_keepers(&db).await.unwrap();
        let mut wrong = all.last().unwrap().clone();
        wrong.issued_by_ms += 1;
        let mismatch = [keeper_journaled(all[0].clone()), keeper_journaled(wrong)];
        assert!(registers.hand_over_installed(&db, &mismatch).await.is_err());
        assert_eq!(registers.installed_keepers(&db).await.unwrap(), all);
        let batch: Vec<_> = all.into_iter().filter(|entry| log_address::group_id(&entry.db.pool) == db.owner).map(keeper_journaled).collect();
        assert_eq!(registers.hand_over_installed(&db, &batch).await, Err(Refusal::InvalidBasis));
        counted.counts.take();
        registers.hand_over_installed(&db, &batch[..pages::CAPACITY]).await.unwrap();
        let cost = counted.counts.take();
        assert_eq!(cost["get"], 6, "directory, branch, three leaves and pool counts");
        assert_eq!(cost.values().sum::<usize>(), 13, "one publication, five slot writes and a cleared directory");
        assert!(!registers.installations_clear(&db).await.unwrap());
        registers.hand_over_installed(&db, &batch[pages::CAPACITY..]).await.unwrap();
        counted.counts.take();
        assert!(registers.installations_clear(&db).await.unwrap());
        assert_eq!(counted.counts.take()["get"], 3, "head, directory and pool leaf");
        let mut moved = db.clone();
        moved.owner.group = logkeeper_contract::OwnerGroup::new("p2").unwrap();
        assert!(!registers.installations_clear(&moved).await.unwrap());
        let left = registers.installed_keepers(&db).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].segment, SegmentId(17));
    }

    #[test]
    fn only_a_matching_outstanding_reservation_can_cross_the_send_boundary() {
        let genesis = crate::sealed_frame::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[2; 32]), Lsn(1));
        let id = Uuid::from_u128(genesis.id().0);
        let mut page = InstalledKeepers::default();
        let admit = |tag: &str| Update::Admit { tag: tag.into(), expected: 2, origin: Origin::Public };
        assert_eq!(page.record(&genesis, admit("t")), Err(RegisterError::Lost));
        let reserve = Update::Register(Origin::Preparing { tag: "t".into(), expected: 2 });
        assert_eq!(page.record(&genesis, reserve), Ok(true));
        assert_eq!(page.record(&genesis, Update::Preserve), Err(RegisterError::Lost));
        assert_eq!(page.record(&genesis, admit("other")), Err(RegisterError::Lost));
        let mut withdrawn = page.clone();
        withdrawn.segments.get_mut(&id).unwrap().origin = Origin::Withdrawn { expected: 2 };
        assert_eq!(withdrawn.record(&genesis, admit("t")), Err(RegisterError::Lost));
        assert_eq!(page.record(&genesis, admit("t")), Ok(true));
        assert_eq!(page.record(&genesis, admit("t")), Err(RegisterError::Lost));
    }

    #[tokio::test]
    async fn two_empty_rolls_at_one_base_keep_their_own_genesis_through_retry_and_park() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let genesis = |seed| crate::sealed_frame::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[seed; 32]), Lsn(1));
        let (one, two) = (genesis(1), genesis(2));
        let db = &one.log_ref;
        let database = &log_address::database(db).unwrap();
        registers.provision_installed_keepers(db).await.unwrap();
        for entry in [&one, &two] {
            registers.update_installed_keepers(db, Uuid::from_u128(entry.id().0), |held| held.record(entry, Update::Register(Origin::Public))).await.unwrap();
            assert_eq!(registers.empty_genesis(database, entry.id()).await.unwrap(), None);
        }
        let open = Head::open(one.clone());
        let next = Head::open(two.clone());
        let parked = Head::Sealed { cut: SealedCut::empty([9; 32]), proof: DurablePoint::Empty };
        for _ in 0..2 {
            registers.keep_empty_predecessor(&open, &next).await.unwrap();
            registers.keep_empty_predecessor(&next, &parked).await.unwrap();
            registers.update_installed_keepers(db, Uuid::from_u128(one.id().0), |held| held.record(&one, Update::Register(Origin::Public))).await.unwrap();
            for entry in [&one, &two] {
                assert_eq!(registers.empty_genesis(database, entry.id()).await.unwrap().as_ref(), Some(entry));
            }
        }
        assert_eq!(InstalledSegment::open(&one.bytes(), db, two.id()), Err(Refusal::Corrupted));
        let mut installed = registers.installed_for_handover(db, Some(one.id())).await.unwrap();
        registers.hand_over_installed(db, &[keeper_journaled(installed.pop().unwrap())]).await.unwrap();
        assert_eq!(registers.empty_genesis(database, one.id()).await.unwrap(), None);
        assert_eq!(registers.keep_empty_predecessor(&open, &next).await, Err(RegisterError::Lost));
        assert_eq!(registers.empty_genesis(database, two.id()).await.unwrap(), Some(two));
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
        let private = |byte| Update::Register(Origin::Private {
            expected: 2, turn: vec![byte; restore::TURN], previous: None, protection: Protection::Pending,
        });
        assert_eq!(held.record(&genesis, private(1)), Err(malformed()));
        let mut hidden = InstalledKeepers::default();
        assert_eq!(hidden.record(&genesis, private(1)), Ok(true));
        assert_eq!(hidden.record(&genesis, Update::Preserve), Ok(true));
        assert_eq!(hidden.record(&genesis, private(1)), Ok(false));
        assert_eq!(hidden.record(&genesis, Update::Register(Origin::Public)), Err(malformed()));
        assert_eq!(hidden.record(&genesis, private(2)), Err(malformed()));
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
        let mut foreign = genesis.log_ref.clone();
        foreign.log = logkeeper_contract::LogId(foreign.log.0 ^ 1);
        assert_eq!(InstalledSegment::open(&genesis.bytes(), &foreign, genesis.id()), Err(Refusal::Corrupted));
        assert_eq!(keepers_step::preserve(8, 7, 2, 3), Ok(false));
        assert_eq!(keepers_step::preserve(7, 7, 2, 3), Err(()));
        assert_eq!(keepers_step::preserve(7, 7, u128::MAX, u128::MAX), Ok(true));
    }

    #[test]
    fn a_record_of_another_version_is_refused() {
        let current = tagged_json(INSTALLED, &pages::Directory::default()).unwrap();
        assert!(read_tagged_json::<pages::Directory>(INSTALLED, &current).is_ok());
        let untagged = &current[INSTALLED.len()..];
        for other in [untagged.to_vec(), [b"rtdb/installed-keepers/v7\0".as_slice(), untagged].concat()] {
            assert_eq!(read_tagged_json::<pages::Directory>(INSTALLED, &other).err(), Some(malformed()));
        }
    }
}
