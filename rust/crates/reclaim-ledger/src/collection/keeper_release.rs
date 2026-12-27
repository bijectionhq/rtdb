//! The keeper journal owns each genesis member's settlement, even after the last answer.
//! The keeper-release directory indexes outstanding rows by database, segment and pool.
//! Keeper-work routes retries by pool. Registration writes the journal and both indexes
//! before handing over the installation or requesting key retirement.
//! Settlement writes the final state before removing the index. A delayed handover can restore a name but never a debt.
//! Disposal and ended-node cleanup sweep the journal after closing keeper registration permanently.

use std::{collections::BTreeMap, convert::Infallible, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{
    CellId, DbId, DbRef, DomainId, KeeperId, Member, PoolId, PoolName, Refusal, SegmentId, StoreIncarnation, Zone,
};
use rtdb_blob::{BlobMeta, CreateOutcome, ListContinuation, ReplaceOutcome, Tag, key::ObjectKey};
use rtdb_effects::plan::drive;
use rtdb_log::{
    DatabaseLog, KeeperJournaled, database_scope::{DepartingKeeper, DepartureCursor, MemberReleased, RecordedStoreDestruction, SegmentKeepers},
};
use rtdb_unit_store::collection_kind::{CollectionKind, KeeperWork};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{CollectionKey, CollectionRecords, SegmentRetirement, bad_key, delete_missing_ok, release::{RowNext, settle_row}, release_row_run};
pub use super::release::{MemberBytes, MemberEvidence, drops_complete, journal_settles_log, release_complete, settle_member};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_release_w31_step;
mod parked_prefix;
use keeper_release_w31_step::PageEnd;
use owed_step::{Heard, Held};
use parked_prefix::ParkedPrefix;

const KEEPER_RELEASE_FORMAT: u8 = 3;

const OPEN: &[u8] = b"open";
const SEALED: &[u8] = b"sealed";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Registration {
    Open,
    Sealed,
}

/// An index is only a hint. The journal and its permanent registration
/// distinguish a paid roster (eligible for handover) from a closed database.
enum IndexedRelease {
    Unpaid(KeeperRelease),
    Paid(SegmentKeepers),
    Sealed,
}

impl IndexedRelease {
    fn receipt(self, expected: &SegmentKeepers) -> Result<Option<KeeperJournaled<SegmentKeepers>>> {
        let kept = match self {
            Self::Unpaid(row) => row.kept,
            Self::Paid(kept) => kept,
            Self::Sealed => return Ok(None),
        };
        if !kept.names_the_same(expected) { return Err(malformed_release()); }
        Ok(Some(rtdb_log_release::keeper_journaled(kept)))
    }
}

impl Registration {
    fn read(bytes: &[u8]) -> Result<Self> {
        match bytes {
            OPEN => Ok(Self::Open),
            SEALED => Ok(Self::Sealed),
            _ => Err(malformed_release()),
        }
    }
}

/// How often a node asks the keepers of its pool again for what they still owe.
pub const KEEPER_RELEASE_RETRY: Duration = Duration::from_secs(30);

/// Rows one pass of one node takes. A later pass starts where this one stopped.
pub const KEEPER_RELEASES_PER_PASS: usize = 256;

/// Rows one pass asks for at the same time.
pub const KEEPER_RELEASES_AT_ONCE: usize = 16;

const KEEPER_JOURNALS_PER_PASS: usize = 16;

/// Progress belongs to one held database. A caller drops it on any failed read,
/// lost hold or completed traversal. No cursor itself authorizes releasing a hold.
pub struct PoolDeparture {
    log: DatabaseLog,
    phase: DeparturePhase,
}

enum DeparturePhase {
    Installations { after: Option<DepartureCursor>, pass: InstallationPass, blocked: bool },
    Prefix { checkpoint: Box<logkeeper_contract::Checkpoint>, proof: ParkedPrefix },
    Pending(rtdb_blob::ListingWalk),
}

/// The first traversal attempts every installation without reading the retirement journal.
/// A second traversal can use the proof only for the exact checkpoint Logkeeper reopens.
enum InstallationPass {
    Independent { needs_prefix: bool },
    Covered(rtdb_log_release::RetiredParkedPrefix),
}

impl InstallationPass {
    /// A local pass considers only unresolved attempts. A successful public
    /// installation remains under the ordinary chain and retention rules.
    async fn page(
        &mut self, log: &DatabaseLog, ledger: &CollectionRecords<'_>, after: Option<DepartureCursor>, local: Option<u64>,
    ) -> Result<(Option<DepartureCursor>, bool)> {
        let database = log.database();
        let (entries, next) = log.departure_page(after, DEPARTURE_BATCH).await.map_err(rtdb_log::log_error)?;
        let mut blocked = false;
        let mut receipts = Vec::new();
        for entry in entries {
            if !keeper_release_w31_step::attempts(local.map(|cutoff| entry.local_candidate(cutoff))) { continue; }
            let segment = entry.roster().segment;
            match self.retire_entry(log, ledger, &entry).await {
                Ok(Some(receipt)) => receipts.push(receipt),
                Ok(None) => blocked = true,
                Err(error) => {
                    tracing::warn!(%database, ?segment, code = %error.code,
                        "Could not retire an installed segment or register its keeper release");
                    blocked = true;
                }
            }
        }
        // Keep at most one page of receipts. A later unreadable journal page
        // cannot strand an already confirmed cancellation or tombstone.
        log.hand_over_installed(&receipts).await.map_err(rtdb_log::log_error)?;
        Ok((next, blocked))
    }

    /// The receipt of one installation once its key is retired, or none where it still blocks the pool.
    async fn retire_entry(
        &mut self, log: &DatabaseLog, ledger: &CollectionRecords<'_>, entry: &DepartingKeeper,
    ) -> Result<Option<KeeperJournaled<SegmentKeepers>>> {
        let prefix = match &*self {
            Self::Independent { .. } => None,
            Self::Covered(prefix) => Some(prefix),
        };
        let Some(receipt) = ledger.journal_keeper_release(entry.roster().clone()).await? else { return Ok(None) };
        if log.retire_departing_orphan(entry, &receipt, prefix).await?.is_some() { return Ok(Some(receipt)); }
        if let Self::Independent { needs_prefix } = self {
            *needs_prefix = keeper_release_w31_step::needs_prefix(*needs_prefix, entry.needs_walk());
        }
        Ok(None)
    }
}

/// A route is only a discovery hint. Local progress can never authorize
/// releasing a pool hold, even when it finishes an entire prefix proof.
pub struct LocalReconciliation(PoolDeparture);

impl LocalReconciliation {
    pub fn new(log: DatabaseLog) -> Self { Self(PoolDeparture::new(log)) }

    /// True asks the worker to retain this cursor for another bounded page.
    pub async fn advance(&mut self, ledger: &CollectionRecords<'_>, issued_through: u64) -> Result<bool> {
        let log = &self.0.log;
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::Busy | Refusal::NotFound) => return Ok(false),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        if head.pool != log.db.pool || matches!(head.value, logkeeper_contract::Head::End { .. }) { return Ok(false); }
        Ok(self.0.advance_pass(ledger, Some(issued_through)).await? == DepartureProgress::More)
    }
}

impl DeparturePhase {
    fn first() -> Self {
        Self::Installations { after: None, pass: InstallationPass::Independent { needs_prefix: false }, blocked: false }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DepartureProgress { More, Waiting, Complete }

/// One hold gets at most this many installation attempts, including all refusals.
pub const DEPARTURE_BATCH: usize = 32;

impl PoolDeparture {
    pub fn new(log: DatabaseLog) -> Self {
        Self { log, phase: DeparturePhase::first() }
    }

    /// The caller checks the public chain before each pass. The final pending
    /// traversal begins only after the installation register fences delayed writes
    /// and finds no roster anywhere in the pool, including before the cursor.
    pub async fn advance(&mut self, ledger: &CollectionRecords<'_>) -> Result<DepartureProgress> {
        self.advance_pass(ledger, None).await
    }

    async fn advance_pass(&mut self, ledger: &CollectionRecords<'_>, local: Option<u64>) -> Result<DepartureProgress> {
        // Every failed read invalidates its cursor. Never resume past a pending name
        // that did not decode, or past a page whose handover was ambiguous.
        match std::mem::replace(&mut self.phase, DeparturePhase::first()) {
            DeparturePhase::Prefix { checkpoint, proof } => self.prefix_pass(ledger, local, checkpoint, proof).await,
            DeparturePhase::Installations { after, pass, blocked } =>
                self.installation_pass(ledger, local, after, pass, blocked).await,
            DeparturePhase::Pending(walk) => self.pending_pass(ledger, walk).await,
        }
    }

    async fn prefix_pass(
        &mut self, ledger: &CollectionRecords<'_>, local: Option<u64>,
        checkpoint: Box<logkeeper_contract::Checkpoint>, mut proof: ParkedPrefix,
    ) -> Result<DepartureProgress> {
        // A wake or a new park makes this proof obsolete. Give the worker
        // its slot back. Logkeeper checks the checkpoint at admission too.
        if ledger.parked_barrier(&self.log).await?.as_deref() != Some(checkpoint.as_ref()) {
            return Ok(DepartureProgress::Waiting);
        }
        match proof.advance(ledger, self.log.database()).await? {
            DepartureProgress::More => {
                self.phase = DeparturePhase::Prefix { checkpoint, proof };
                Ok(DepartureProgress::More)
            }
            DepartureProgress::Waiting => Ok(DepartureProgress::Waiting),
            DepartureProgress::Complete => {
                let covered = InstallationPass::Covered(rtdb_log_release::retired_parked_prefix(*checkpoint));
                self.installation_pass(ledger, local, None, covered, false).await
            }
        }
    }

    async fn installation_pass(
        &mut self, ledger: &CollectionRecords<'_>, local: Option<u64>,
        after: Option<DepartureCursor>, mut pass: InstallationPass, blocked: bool,
    ) -> Result<DepartureProgress> {
        let (next, stalled) = pass.page(&self.log, ledger, after, local).await?;
        let blocked = keeper_release_w31_step::stays_blocked(blocked, stalled);
        let needs_prefix = matches!(pass, InstallationPass::Independent { needs_prefix: true });
        match keeper_release_w31_step::page_end(next.is_some(), blocked, needs_prefix, local.is_some()) {
            PageEnd::NextPage => {
                self.phase = DeparturePhase::Installations { after: next, pass, blocked };
                Ok(DepartureProgress::More)
            }
            PageEnd::SeekPrefix => self.seek_prefix(ledger).await,
            PageEnd::Wait => Ok(DepartureProgress::Waiting),
            PageEnd::LocalDone => Ok(DepartureProgress::Complete),
            PageEnd::Fence => self.fence_pass(ledger).await,
        }
    }

    async fn seek_prefix(&mut self, ledger: &CollectionRecords<'_>) -> Result<DepartureProgress> {
        let Some(checkpoint) = ledger.parked_barrier(&self.log).await? else { return Ok(DepartureProgress::Waiting) };
        let tip = checkpoint.genesis();
        let proof = ParkedPrefix::new(tip.id().0, tip.base.0, checkpoint.through.0);
        self.phase = DeparturePhase::Prefix { checkpoint, proof };
        Ok(DepartureProgress::More)
    }

    async fn fence_pass(&mut self, ledger: &CollectionRecords<'_>) -> Result<DepartureProgress> {
        if !self.log.fence_departure().await.map_err(rtdb_log::log_error)? { return Ok(DepartureProgress::Waiting); }
        self.pending_pass(ledger, rtdb_blob::ListingWalk::begin()).await
    }

    async fn pending_pass(&mut self, ledger: &CollectionRecords<'_>, mut walk: rtdb_blob::ListingWalk) -> Result<DepartureProgress> {
        let progress = ledger.pending_pool_page(self.log.database(), self.log.db.pool.name.as_str(), &mut walk).await?;
        if progress == DepartureProgress::More { self.phase = DeparturePhase::Pending(walk); }
        Ok(progress)
    }
}

/// What one try at a journal entry came to.
enum Entered {
    /// The entry stands, and some member of it still owes.
    Owed,
    /// The entry stands, and every member of it has settled.
    Settled,
    /// The database takes no further entry.
    Sealed,
    /// Another writer was first.
    Occupied,
}

/// The two lists have independent owners and independent cleanup positions.
#[derive(Clone, Copy, Debug)]
pub enum KeeperIndex { Database, Pool }

fn work_key(database: Uuid, key: &ObjectKey) -> Result<ObjectKey> {
    let (segment, pool) = release_of(key, database)?;
    Ok(KeeperWork::key(&pool, database, segment)?)
}

fn work_index(key: &ObjectKey) -> Option<(&str, Uuid, ObjectKey)> {
    let (owner, database, segment) = KeeperWork::read(key)?;
    let pool = PoolName::new(owner)?.as_str().to_owned();
    if pool != owner { return None; }
    let index = CollectionKey::KeeperRelease { database, segment, pool }.encode().ok()?;
    Some((owner, database, index))
}

/// Passes to visit a fixed backlog once at full capacity. A visit can leave every duty open.
/// Only evidence for each store can settle a row. Checkpoint completion has no time bound here.
pub const fn keeper_release_passes(owed: usize) -> usize {
    owed_step::passes_for(owed, KEEPER_RELEASES_PER_PASS)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRelease {
    format: u8,
    pool: String,
    cell: String,
    domain: String,
    issued_by_ms: u64,
    members: Vec<StoredMember>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredMember {
    keeper: Uuid,
    zone: String,
    store: Uuid,
    bytes: MemberBytes,
}

/// A dropped segment whose bytes some keeper may still store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeeperRelease {
    kept: SegmentKeepers,
    /// One entry for each of `kept.members`, in genesis order.
    members: Vec<MemberBytes>,
}

fn malformed_release() -> Anomaly {
    Anomaly::from_code(crate::errors::RETIREMENT_RECORD, "The keeper release row is malformed")
}

/// Proof that nothing of an ended database is left on any keeper that its log names: every segment key is tombstoned in
/// both regions and every keeper gave up what it stored. Only [`CollectionRecords::drops_completed`] makes one, and the
/// record that forgets the database takes it.
pub struct DropsCompleted {
    database: Uuid,
}

impl DropsCompleted {
    pub fn database(&self) -> Uuid { self.database }
}

impl KeeperRelease {
    fn owed(kept: SegmentKeepers) -> Result<Self> {
        if kept.members.is_empty() {
            return Err(rtdb_log::log_error(Refusal::InvalidBasis));
        }
        Ok(Self { members: vec![MemberBytes::Owed; kept.members.len()], kept })
    }

    /// The segment and its genesis members.
    pub fn kept(&self) -> &SegmentKeepers { &self.kept }

    pub fn pool(&self) -> &str { self.kept.db.pool.name.as_str() }

    /// Only an admitted attempt can write a final member state. The journal keeps that
    /// evidence when the pending name is deleted, so no further key observation is needed.
    fn settled(&self) -> bool {
        release_complete(true, &self.members)
    }

    /// The members that have not settled.
    pub fn owing(&self) -> Vec<Member> {
        self.kept.members.iter().zip(&self.members)
            .filter(|(_, state)| matches!(state, MemberBytes::Owed)).map(|(member, _)| member.clone()).collect()
    }

    fn key(&self) -> CollectionKey {
        CollectionKey::KeeperRelease {
            database: Uuid::from_u128(self.kept.db.db.0), segment: Uuid::from_u128(self.kept.segment.0),
            pool: self.pool().to_owned(),
        }
    }

    fn encode(&self) -> Result<Bytes> {
        serde_json::to_vec(&StoredRelease {
            format: KEEPER_RELEASE_FORMAT, pool: self.pool().to_owned(), cell: self.kept.db.cell.as_str().to_owned(),
            domain: self.kept.db.pool.domain.as_str().to_owned(), issued_by_ms: self.kept.issued_by_ms,
            members: self.kept.members.iter().zip(&self.members).map(|(member, bytes)| StoredMember {
                keeper: Uuid::from_u128(member.keeper.0), zone: member.zone.as_str().to_owned(),
                store: Uuid::from_u128(member.store.0), bytes: *bytes,
            }).collect(),
        }).map(Bytes::from).map_err(|_| malformed_release())
    }

    /// The work index must name the same pool as the durable row.
    fn decode(key: &ObjectKey, database: Uuid, bytes: &[u8]) -> Result<Self> {
        let (segment, pool) = release_of(key, database)?;
        let stored: StoredRelease = serde_json::from_slice(bytes).map_err(|_| malformed_release())?;
        if stored.pool != pool || !owed_step::row_stands(stored.format, KEEPER_RELEASE_FORMAT, stored.members.len()) {
            return Err(malformed_release());
        }
        let place = CellId::new(stored.cell).zip(DomainId::new(stored.domain)).zip(PoolName::new(pool));
        let Some(((cell, domain), name)) = place else { return Err(malformed_release()) };
        let (mut chosen, mut members) = (Vec::new(), Vec::new());
        for member in stored.members {
            chosen.push(Member {
                keeper: KeeperId(member.keeper.as_u128()), zone: Zone::new(member.zone).ok_or_else(malformed_release)?,
                store: StoreIncarnation(member.store.as_u128()),
            });
            members.push(member.bytes);
        }
        let db = DbRef { cell, pool: PoolId { domain, name }, db: DbId(database.as_u128()) };
        let kept = SegmentKeepers { db, segment: SegmentId(segment.as_u128()), members: chosen, issued_by_ms: stored.issued_by_ms };
        Ok(Self { kept, members })
    }
}

/// The segment and the pool that a key under the keeper release prefix of `database` names.
fn release_of(key: &ObjectKey, database: Uuid) -> Result<(Uuid, String)> {
    let CollectionKey::KeeperRelease { segment, pool, .. } = CollectionKey::parse(key, database)? else {
        return Err(bad_key(key, "unexpected key under keeper release prefix"));
    };
    Ok((segment, pool))
}

fn journal_key(database: Uuid, index: &ObjectKey) -> Result<ObjectKey> {
    let (segment, _) = release_of(index, database)?;
    CollectionKey::KeeperJournal { database, segment }.encode()
}

/// What the members of a segment that is `kept` told a pass, one for each of them in genesis order.
fn evidence_of(kept: &SegmentKeepers, released: &[MemberReleased]) -> Vec<MemberEvidence> {
    let gone = |member: &Member| released.iter().find(|gone| gone.member() == member).map(MemberReleased::store_destroyed);
    kept.members.iter().map(|member| match owed_step::heard_of(gone(member)) {
        Heard::Destroyed => MemberEvidence::StoreDestroyed,
        Heard::Answer => MemberEvidence::Answered,
        Heard::Nothing => MemberEvidence::Silent,
    }).collect()
}

/// The journal entries of a page by the database that each of them names.
fn keeper_journals_of(entries: Vec<BlobMeta>) -> BTreeMap<Uuid, Vec<BlobMeta>> {
    let mut grouped = BTreeMap::new();
    for entry in entries {
        let named = CollectionKind::read(&entry.key).and_then(|(_, db, _)| CollectionKey::parse(&entry.key, db).ok());
        let Some(CollectionKey::KeeperJournal { database, .. }) = named else {
            tracing::error!(target: "rtdb::incident", key = %entry.key, "Invalid keeper journal key left in place");
            continue;
        };
        grouped.entry(database).or_insert_with(Vec::new).push(entry);
    }
    grouped
}

/// The database and the release index that a key of either list names.
fn indexed_key(index: KeeperIndex, key: &ObjectKey) -> Option<(Uuid, ObjectKey)> {
    match index {
        KeeperIndex::Pool => work_index(key).map(|(_, database, key)| (database, key)),
        KeeperIndex::Database => CollectionKind::read(key).and_then(|(_, database, _)| {
            release_of(key, database).ok().map(|_| (database, key.clone()))
        }),
    }
}

impl CollectionRecords<'_> {
    /// A sealed register cannot supply authority for another key deletion.
    pub(super) async fn require_keeper_journal(&self, kept: SegmentKeepers) -> Result<KeeperJournaled<SegmentKeepers>> {
        self.journal_keeper_release(kept).await?.ok_or_else(malformed_release)
    }

    /// Exercise individual log operations against an actual journal in integration tests.
    #[cfg(feature = "test-support")]
    pub async fn journal_fixture(&self, kept: SegmentKeepers) -> Result<KeeperJournaled<SegmentKeepers>> {
        self.require_keeper_journal(kept).await
    }

    /// Only a durable create or a matching journal entry can take over an installation.
    /// A sealed register supplies no receipt, even if a delayed create restored the row.
    async fn journal_keeper_release(&self, kept: SegmentKeepers) -> Result<Option<KeeperJournaled<SegmentKeepers>>> {
        let database = Uuid::from_u128(kept.db.db.0);
        let owed = KeeperRelease::owed(kept)?;
        let key = owed.key().encode()?;
        let journal = journal_key(database, &key)?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            match self.enter_journal(database, &journal, &key, &owed).await? {
                Entered::Owed => break,
                Entered::Settled => return self.indexed_release(database, &key).await?.receipt(&owed.kept),
                Entered::Sealed => return Ok(None),
                Entered::Occupied => {}
            }
        }
        // The name alone routes work. A concurrent settlement or disposal may have removed it
        // since our read. The same check repairs an interrupted index write on the next pass.
        self.index_keeper_release(database, &key).await?.receipt(&owed.kept)
    }

    async fn enter_journal(
        &self, database: Uuid, journal: &ObjectKey, key: &ObjectKey, owed: &KeeperRelease,
    ) -> Result<Entered> {
        let current = self.store.get_tagged(journal).await?
            .map(|(bytes, _)| KeeperRelease::decode(key, database, &bytes)).transpose()?;
        match owed_step::held_of(current.as_ref().map(|row| row.kept.names_the_same(&owed.kept))) {
            Held::Same if current.as_ref().is_some_and(KeeperRelease::settled) => return Ok(Entered::Settled),
            Held::Same => return Ok(Entered::Owed),
            Held::Other => return Err(malformed_release()),
            Held::Nothing => {}
        }
        if self.register_keeper_journal(database).await? == Registration::Sealed { return Ok(Entered::Sealed); }
        Ok(match self.store.create(journal, owed.encode()?).await? {
            CreateOutcome::Created(_) => Entered::Owed,
            CreateOutcome::Occupied => Entered::Occupied,
        })
    }

    /// An absent register is not permission to act. A delayed create can lose to a permanent seal.
    async fn register_keeper_journal(&self, database: Uuid) -> Result<Registration> {
        let key = CollectionKey::KeeperRegistration { database }.encode()?;
        if let Some((state, _)) = self.store.get_tagged(&key).await? {
            return Registration::read(&state);
        }
        match self.store.create(&key, Bytes::from_static(OPEN)).await? {
            CreateOutcome::Created(_) => Ok(Registration::Open),
            CreateOutcome::Occupied => self.registration(&key).await,
        }
    }

    async fn registration(&self, key: &ObjectKey) -> Result<Registration> {
        let (state, _) = self.store.get_tagged(key).await?.ok_or_else(malformed_release)?;
        Registration::read(&state)
    }

    async fn releases_sealed(&self, database: Uuid) -> Result<bool> {
        let key = CollectionKey::KeeperRegistration { database }.encode()?;
        Ok(self.registration(&key).await? == Registration::Sealed)
    }

    /// Both database disposal and ended-node cleanup reach this point only after key retirement
    /// and an empty pending index. No later registration can represent new work.
    pub(super) async fn seal_keeper_registration(&self, database: Uuid) -> Result<()> {
        let key = CollectionKey::KeeperRegistration { database }.encode()?;
        let current = self.store.get_tagged(&key).await?;
        let tag = match current {
            Some((state, tag)) => match Registration::read(&state)? {
                Registration::Sealed => return Ok(()),
                Registration::Open => Some(tag),
            },
            None => None,
        };
        if self.write_tagged_bytes(&key, tag.as_ref(), Bytes::from_static(SEALED)).await? || self.releases_sealed(database).await? {
            return Ok(());
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    /// Record the segment before forgetting its installation. A crash can leave both records.
    /// The retry reads the same journal and preserves the answers it already has.
    pub(super) async fn take_over_segment(&self, log: &DatabaseLog, kept: SegmentKeepers) -> Result<KeeperJournaled<SegmentKeepers>> {
        let receipt = self.require_keeper_journal(kept).await?;
        log.hand_over_installed(std::slice::from_ref(&receipt)).await.map_err(rtdb_log::log_error)?;
        Ok(receipt)
    }

    /// Does the same for every segment that `log` still records, before a sweep deletes keys that a listing found. Such a
    /// listing names no keeper. For an ended log nothing can be installed later, so the ledger then names every segment
    /// that ever held a record.
    pub(super) async fn take_over_installed(
        &self, log: &DatabaseLog, ended: rtdb_log::database_scope::EndedLog,
    ) -> Result<rtdb_log::JournaledEnd<rtdb_log::database_scope::EndedLog>> {
        let mut after = None;
        loop {
            let (entries, next) = log.terminal_roster_page(after).await.map_err(rtdb_log::log_error)?;
            let mut receipts = Vec::new();
            for kept in entries {
                let receipt = self.require_keeper_journal(kept).await?;
                log.close_uninstalled(&receipt).await?;
                receipts.push(receipt);
            }
            log.hand_over_installed(&receipts).await.map_err(rtdb_log::log_error)?;
            if next.is_none() { break; }
            after = next;
        }
        Ok(rtdb_log_release::journaled_end(ended))
    }

    /// Node logs have no database disposal. Their owner keeps the node record until the pool's
    /// release worker has cleared the last index. Only an ended served or probe log takes this path.
    pub async fn release_own_log(&self, log: &DatabaseLog, node: logkeeper_contract::NodeId) -> Result<bool> {
        use super::{COLLECTION_FORMAT, KeySweepCursor, KeySweepScope};
        use rtdb_log::database_scope::NodeKeySweep;

        let ended = log.ended_own_log(node).await?;
        let database = log.database();
        let observed = self.key_sweep_cursor(database).await?;
        let tag = observed.as_ref().map(|(_, tag)| tag);
        // A restart after sealing may still owe journal cleanup. Never restart
        // a long traversal of one log while waiting for the other log to end.
        if self.register_keeper_journal(database).await? == Registration::Open {
            let ended = self.take_over_installed(log, ended).await?;
            let scope = KeySweepScope::EndedNode { node: Uuid::from_u128(node.0) };
            let saved = observed.as_ref().map(|(cursor, _)| cursor).filter(|cursor| cursor.scope == scope);
            let after = saved.and_then(|cursor| cursor.after).map(|id| SegmentId(id.as_u128()));
            let prior_work = saved.is_some_and(|cursor| cursor.saw_work);
            let mut attempted = after;
            let progress = log.retire_remaining_keys(&ended, &mut attempted, prior_work).await;
            let cursor = |after: SegmentId, saw_work| KeySweepCursor {
                format: COLLECTION_FORMAT, scope, after: Some(Uuid::from_u128(after.0)), saw_work,
            };
            match progress {
                Err(error) => {
                    if let Some(id) = attempted.filter(|id| Some(*id) != after) {
                        self.save_key_sweep_cursor(database, tag, cursor(id, true)).await?;
                    }
                    return Err(error);
                }
                Ok(NodeKeySweep::Continue { after, saw_work }) => {
                    self.save_key_sweep_cursor(database, tag, cursor(after, saw_work)).await?;
                    return Ok(false);
                }
                Ok(NodeKeySweep::Restart) => {
                    self.clear_key_sweep_cursor(database, tag).await?;
                    return Ok(false);
                }
                Ok(NodeKeySweep::Clean) => {}
            }
        }
        if self.owes_keeper_releases(database).await? { return Ok(false); }
        self.sweep_keeper_journal(database).await?;
        self.clear_key_sweep_cursor(database, tag).await?;
        Ok(true)
    }

    /// A listing names no keeper. Copy the installed members into the ledger before sending a deletion.
    /// Keep any empty genesis until the pending lease sees both regions retire the key.
    pub async fn owe_listed(&self, log: &DatabaseLog, segment: SegmentId) -> Result<()> {
        for kept in log.installed_for_handover(Some(segment)).await.map_err(rtdb_log::log_error)? {
            self.require_keeper_journal(kept).await?;
        }
        Ok(())
    }

    /// Hand over the exact entry after a regional receipt, including a receipt recovered on retry.
    pub(super) async fn take_over_listed(&self, log: &DatabaseLog, segment: SegmentId) -> Result<()> {
        for kept in log.installed_for_handover(Some(segment)).await.map_err(rtdb_log::log_error)? {
            self.take_over_segment(log, kept).await?;
        }
        Ok(())
    }

    /// Whether a row of `database` names a segment outside `journal`.
    pub(super) async fn owes_outside_journal(&self, database: Uuid, journal: &[(Uuid, SegmentRetirement)]) -> Result<bool> {
        let prefix = CollectionKind::KeeperRelease.of(database)?.into_key();
        let named: Vec<u128> = journal.iter().map(|(segment, _)| segment.as_u128()).collect();
        for object in self.store.list(Some(&prefix)).await? {
            let (segment, _) = release_of(&object.key, database)?;
            if owed_step::is_outside(&named, segment.as_u128()) { return Ok(true); }
        }
        Ok(false)
    }

    /// Whether the keepers of the ended `database` gave up everything. `keys_settled` says that every segment key of its
    /// log is tombstoned in both regions. A delayed handover can restore a work index but no new debt.
    pub(super) async fn drops_completed(&self, database: Uuid, keys_settled: bool) -> Result<Option<DropsCompleted>> {
        let keepers_owe = self.owes_keeper_releases(database).await?;
        Ok(drops_complete(keys_settled, keepers_owe).then_some(DropsCompleted { database }))
    }

    /// Whether a keeper of any pool still owes bytes of `database`.
    pub async fn owes_keeper_releases(&self, database: Uuid) -> Result<bool> {
        let prefix = CollectionKind::KeeperRelease.of(database)?.into_key();
        for object in self.store.list(Some(&prefix)).await? {
            // A delayed handover can restore a settled name after its source pool has retired.
            // Any pool can remove that index from durable evidence. An invalid name still blocks disposal.
            if release_of(&object.key, database).is_err() || self.keeper_release(database, &object.key).await?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Only a local, regionally retired checkpoint can need a settled-prefix proof.
    async fn parked_barrier(&self, log: &DatabaseLog) -> Result<Option<Box<logkeeper_contract::Checkpoint>>> {
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        log.check_head(&head.value).map_err(rtdb_log::log_error)?;
        let logkeeper_contract::Head::Cold(image) = head.value else { return Ok(None) };
        let logkeeper_contract::RootBasis::Checkpoint(checkpoint) = image.basis else { return Ok(None) };
        if !checkpoint.db.same_database(&log.db) { return Ok(None); }
        let tip = checkpoint.genesis();
        if !log.segment_key_state(&tip.db, tip.id()).await.is_tombstoned() { return Ok(None); }
        Ok(Some(checkpoint))
    }

    /// The database index guards disposal even if its pool dispatch name was never written.
    async fn pending_pool_page(
        &self, database: Uuid, pool: &str, walk: &mut rtdb_blob::ListingWalk,
    ) -> Result<DepartureProgress> {
        let prefix = CollectionKind::KeeperRelease.of(database)?.into_key();
        let page = self.store.list_page(&prefix, walk.asks().flatten(), KEEPER_RELEASES_PER_PASS).await?;
        walk.advance(page.next, Some(&prefix))?;
        for object in page.entries {
            if release_of(&object.key, database)?.1 == pool { return Ok(DepartureProgress::Waiting); }
        }
        Ok(if walk.asks().is_some() { DepartureProgress::More } else { DepartureProgress::Complete })
    }

    /// A registration can land after the final sweep and stop before writing its index.
    /// Visit one page per pass. Only the permanent seal permits cleanup, never the state of an index.
    /// A failed listing keeps the cursor. An unreadable database or a changed entry waits for the next traversal.
    pub async fn sweep_late_keeper_journals(
        &self, after: Option<&rtdb_blob::ListContinuation>,
    ) -> Result<Option<rtdb_blob::ListContinuation>> {
        let directory = CollectionKind::KeeperJournal.directory()?;
        let mut walk = rtdb_blob::ListingWalk::resume(after.cloned()).map_err(|_| bad_key(&directory, "empty keeper journal continuation"))?;
        let page = self.store.list_page(&directory, after, KEEPER_JOURNALS_PER_PASS).await?;
        walk.advance(page.next.clone(), Some(&directory))?;
        for (database, entries) in keeper_journals_of(page.entries) {
            match self.releases_sealed(database).await {
                Ok(false) => {}
                Err(error) => tracing::warn!(%database, code = %error.code, "Could not read the keeper journal seal"),
                Ok(true) => self.remove_late_journals(database, &entries).await,
            }
        }
        Ok(page.next)
    }

    async fn remove_late_journals(&self, database: Uuid, entries: &[BlobMeta]) {
        for entry in entries {
            if let Err(error) = self.store.delete_tagged(&entry.key, &entry.tag).await {
                tracing::warn!(%database, key = %entry.key, %error, "Could not remove a late keeper journal entry");
            }
        }
    }

    /// One provider page from this pool only. A continuation is opaque and can name
    /// a non-final page even when every name on the page is malformed.
    pub async fn keeper_release_window(
        &self, pool: &str, after: Option<&ListContinuation>,
    ) -> Result<(Option<ListContinuation>, Vec<(Uuid, ObjectKey)>)> {
        let directory = KeeperWork::pool(pool)?;
        let mut walk = rtdb_blob::ListingWalk::resume(after.cloned()).map_err(|_| bad_key(&directory, "empty work continuation"))?;
        let page = self.store.list_page(&directory, after, KEEPER_RELEASES_PER_PASS).await?;
        walk.advance(page.next.clone(), Some(&directory))?;
        let mut selected = Vec::with_capacity(page.entries.len());
        for entry in page.entries {
            match work_index(&entry.key) {
                Some((owner, database, key)) if owner == pool => selected.push((database, key)),
                _ => tracing::error!(target: "rtdb::incident", key = %entry.key, "Invalid keeper work name left in place"),
            }
        }
        Ok((page.next, selected))
    }

    /// The database index guards disposal. The pool index only schedules work.
    async fn index_keeper_release(&self, database: Uuid, key: &ObjectKey) -> Result<IndexedRelease> {
        let work = work_key(database, key)?;
        let _ = self.store.create(key, Bytes::new()).await?;
        let _ = self.store.create(&work, Bytes::new()).await?;
        self.indexed_release(database, key).await
    }

    async fn remove_keeper_indexes(&self, database: Uuid, key: &ObjectKey) -> Result<()> {
        delete_missing_ok(self.store, &work_key(database, key)?).await?;
        delete_missing_ok(self.store, key).await
    }

    /// Each directory has its own continuation. Any node can clear a paid or sealed
    /// row without asking a keeper, including when its old pool has no nodes left.
    pub async fn sweep_keeper_indexes(
        &self, index: KeeperIndex, after: Option<&ListContinuation>,
    ) -> Result<Option<ListContinuation>> {
        let directory = match index {
            KeeperIndex::Database => CollectionKind::KeeperRelease.directory()?,
            KeeperIndex::Pool => KeeperWork::directory()?,
        };
        let mut walk = rtdb_blob::ListingWalk::resume(after.cloned()).map_err(|_| bad_key(&directory, "empty index continuation"))?;
        let page = self.store.list_page(&directory, after, KEEPER_JOURNALS_PER_PASS).await?;
        walk.advance(page.next.clone(), Some(&directory))?;
        for entry in page.entries {
            let Some((database, key)) = indexed_key(index, &entry.key) else {
                tracing::error!(target: "rtdb::incident", key = %entry.key, "Invalid keeper index left in place");
                continue;
            };
            if let Err(error) = self.reconcile_keeper_index(index, database, &key).await {
                tracing::warn!(%database, code = %error.code, "Could not reconcile a keeper index");
            }
        }
        Ok(page.next)
    }

    async fn reconcile_keeper_index(&self, index: KeeperIndex, database: Uuid, key: &ObjectKey) -> Result<()> {
        if self.keeper_release(database, key).await?.is_none() { return Ok(()); }
        // A crash between the two creates leaves the database index alone. Recheck
        // after repairing its routing name in case another worker settled the row.
        if matches!(index, KeeperIndex::Database) {
            let work = work_key(database, key)?;
            if self.store.get_tagged(&work).await?.is_none() {
                let _ = self.store.create(&work, Bytes::new()).await?;
                self.keeper_release(database, key).await?;
            }
        }
        Ok(())
    }

    /// Read the journal after the index. A stale name can survive a crash between the final
    /// journal write and the index delete, or be created by an earlier handover after both.
    pub async fn keeper_release(&self, database: Uuid, key: &ObjectKey) -> Result<Option<KeeperRelease>> {
        Ok(match self.indexed_release(database, key).await? {
            IndexedRelease::Unpaid(row) => Some(row),
            IndexedRelease::Paid(_) | IndexedRelease::Sealed => None,
        })
    }

    async fn indexed_release(&self, database: Uuid, key: &ObjectKey) -> Result<IndexedRelease> {
        let journal = journal_key(database, key)?;
        let stored = self.store.get_tagged(&journal).await?;
        if self.releases_sealed(database).await? {
            self.remove_keeper_indexes(database, key).await?;
            if stored.is_some() { delete_missing_ok(self.store, &journal).await?; }
            return Ok(IndexedRelease::Sealed);
        }
        let (bytes, _) = stored.ok_or_else(malformed_release)?;
        let row = KeeperRelease::decode(key, database, &bytes)?;
        if !row.settled() { return Ok(IndexedRelease::Unpaid(row)); }
        self.remove_keeper_indexes(database, key).await?;
        // Removing the final pending index can unblock disposal. Read the
        // permanent seal again before treating payment as a handover receipt.
        if self.releases_sealed(database).await? { return Ok(IndexedRelease::Sealed); }
        Ok(IndexedRelease::Paid(row.kept))
    }

    /// One attempt at every row of `log`'s database whose segment belongs to this node's own pool.
    pub async fn settle_database_releases(&self, log: &DatabaseLog) -> Result<()> {
        let prefix = CollectionKind::KeeperRelease.of(log.database())?.into_key();
        for object in self.store.list(Some(&prefix)).await? {
            if let Some(row) = self.keeper_release(log.database(), &object.key).await? && log.owns_keepers_of(row.kept()) {
                self.settle_keeper_release(log, &row, &[]).await?;
            }
        }
        Ok(())
    }

    /// One attempt to free the segment of `row` on every member that owes it, by a node of its own pool. `true` once the
    /// index is gone. `destroyed` holds the operator's durable records for the exact stores. A member that still
    /// answers owes until it signs. While the key is not tombstoned in both regions nothing is sent and nothing settles.
    pub async fn settle_keeper_release(
        &self, log: &DatabaseLog, row: &KeeperRelease, destroyed: &[RecordedStoreDestruction],
    ) -> Result<bool> {
        // KeeperRelease is opaque outside this module. Only rows read from the unpaid journal reach settlement.
        let receipt = rtdb_log_release::keeper_journaled(row.kept.clone());
        let Some(released) = log.release_members(&receipt, &row.owing(), destroyed).await.map_err(rtdb_log::log_error)? else {
            return Ok(false);
        };
        let evidence = evidence_of(&row.kept, &released);
        let key = row.key().encode()?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            if let Some(cleared) = self.settle_row_once(log.database(), &key, row, &evidence).await? { return Ok(cleared); }
        }
    }

    /// Writes `evidence` into the row at `key`, or answers `None` where the row moved meanwhile.
    async fn settle_row_once(
        &self, database: Uuid, key: &ObjectKey, row: &KeeperRelease, evidence: &[MemberEvidence],
    ) -> Result<Option<bool>> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.release_row_act(database, key, row, evidence, act).await.unwrap_or_else(release_row_run::Told::Failed))
        };
        let Ok(end) = drive(release_row_run::begin(), port).await;
        match end {
            Ok(cleared) => Ok(Some(cleared)),
            Err(release_row_run::Unfinished::Moved) => Ok(None),
            Err(release_row_run::Unfinished::Other | release_row_run::Unfinished::Mismatch) => Err(malformed_release()),
            Err(release_row_run::Unfinished::Failed(error)) => Err(error),
        }
    }

    /// Carries out one act of [`release_row_run`] on the row at `key`. `evidence` holds what each member of `asked` answered,
    /// after the segment's key was seen tombstoned in both regions. An error says nothing of whether a write landed.
    async fn release_row_act(
        &self, database: Uuid, key: &ObjectKey, asked: &KeeperRelease, evidence: &[MemberEvidence],
        act: release_row_run::Act<(KeeperRelease, Tag)>,
    ) -> Result<release_row_run::Told<(KeeperRelease, Tag), Anomaly>> {
        use release_row_run::{Act, Told};
        Ok(match act {
            Act::Read => self.read_release_row(database, key, asked, evidence).await?,
            Act::Delete((paid, tag)) => {
                // Only the durable transition authorizes removing the work index.
                let journal = journal_key(database, key)?;
                let saved = self.store.replace(&journal, &tag, paid.encode()?).await?;
                let settled = matches!(saved, ReplaceOutcome::Replaced(_));
                if settled { self.remove_keeper_indexes(database, key).await?; }
                Told::Written(settled)
            }
            Act::Store((next, tag)) => {
                let journal = journal_key(database, key)?;
                Told::Written(matches!(self.store.replace(&journal, &tag, next.encode()?).await?, ReplaceOutcome::Replaced(_)))
            }
        })
    }

    /// Reads the row at `key` and writes `evidence` into what was read.
    async fn read_release_row(
        &self, database: Uuid, key: &ObjectKey, asked: &KeeperRelease, evidence: &[MemberEvidence],
    ) -> Result<release_row_run::Told<(KeeperRelease, Tag), Anomaly>> {
        use release_row_run::Told;
        let journal = journal_key(database, key)?;
        let Some((bytes, tag)) = self.store.get_tagged(&journal).await? else {
            if self.releases_sealed(database).await? {
                self.remove_keeper_indexes(database, key).await?;
                return Ok(Told::Gone);
            }
            return Err(malformed_release());
        };
        let mut current = KeeperRelease::decode(key, database, &bytes)?;
        if current.kept != asked.kept { return Ok(Told::Other); }
        if current.settled() {
            self.remove_keeper_indexes(database, key).await?;
            return Ok(Told::Gone);
        }
        let (members, next) = settle_row(&current.members, evidence);
        current.members = members;
        Ok(match next {
            // The tombstone is permanent, so it still holds at the write.
            RowNext::Delete => Told::Paid((current, tag)),
            RowNext::Store => Told::Changed((current, tag)),
            RowNext::Keep => Told::Same,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_answer_or_a_destroyed_store_settles_a_member() {
        for silent in [MemberEvidence::Silent, MemberEvidence::KeyTombstoned] {
            assert_eq!(settle_member(MemberBytes::Owed, silent), MemberBytes::Owed);
            assert_eq!(settle_member(MemberBytes::Released, silent), MemberBytes::Released);
        }
        assert_eq!(settle_member(MemberBytes::Owed, MemberEvidence::Answered), MemberBytes::Released);
        assert_eq!(settle_member(MemberBytes::Owed, MemberEvidence::StoreDestroyed), MemberBytes::StoreDestroyed);
    }

    #[test]
    fn a_row_ends_only_with_a_dead_key_and_no_owing_member() {
        use MemberBytes::{Owed, Released, StoreDestroyed};
        assert!(release_complete(true, &[Released, StoreDestroyed, Released]));
        assert!(!release_complete(false, &[Released, Released, Released]));
        assert!(!release_complete(true, &[Released, Released, Owed]));
        assert!(!release_complete(true, &[]));
    }

    #[test]
    fn an_ended_database_is_forgotten_only_after_its_keys_and_its_keepers() {
        assert!(drops_complete(true, false));
        assert!(!drops_complete(true, true), "a keeper still stores a dropped segment");
        assert!(!drops_complete(false, false), "a live key can still leave a keeper owing");
    }

    #[test]
    fn a_journal_settles_a_log_only_without_a_segment_outside_it() {
        assert!(journal_settles_log(true, false, false));
        for (tiled, recorded, outside) in [(false, false, false), (true, true, false), (true, false, true)] {
            assert!(!journal_settles_log(tiled, recorded, outside));
        }
    }

    #[test]
    fn a_row_keeps_its_segment_and_each_members_state() {
        let database = Uuid::from_u128(7);
        let member = |id| Member { keeper: KeeperId(id), zone: Zone::new(format!("z{id}")).unwrap(), store: StoreIncarnation(id << 64) };
        let mut row = KeeperRelease::owed(SegmentKeepers {
            db: DbRef {
                cell: CellId::new("c1").unwrap(), db: DbId(7),
                pool: PoolId { domain: DomainId::new("d1").unwrap(), name: PoolName::new("p1").unwrap() },
            },
            segment: SegmentId(9), members: vec![member(1), member(2), member(3)], issued_by_ms: 5,
        }).unwrap();
        let inconsistent = SegmentKeepers { issued_by_ms: 4, ..row.kept.clone() };
        assert!(!row.kept.names_the_same(&inconsistent));
        row.members[1] = MemberBytes::Released;
        let key = row.key().encode().unwrap();
        assert_eq!(KeeperRelease::decode(&key, database, &row.encode().unwrap()).unwrap(), row);
        assert_eq!(row.owing(), [member(1), member(3)]);
        assert!(KeeperRelease::decode(&key, Uuid::from_u128(8), &row.encode().unwrap()).is_err());
    }

    #[test]
    fn passes_count_visits_including_the_last_partial_page() {
        let capacity = KEEPER_RELEASES_PER_PASS;
        assert_eq!(keeper_release_passes(0), 0);
        assert_eq!(keeper_release_passes(1), 1);
        assert_eq!(keeper_release_passes(capacity), 1);
        assert_eq!(keeper_release_passes(capacity + 1), 2);
        assert_eq!(keeper_release_passes(usize::MAX), usize::MAX.div_ceil(capacity));
    }

    #[tokio::test]
    async fn a_delayed_handover_cannot_make_a_paid_store_owe_again() {
        use MemberEvidence::{Answered, Silent, StoreDestroyed};
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let database = Uuid::from_u128(7);
        let kept = SegmentKeepers {
            db: DbRef {
                cell: CellId::new("c").unwrap(), db: DbId(7),
                pool: PoolId { domain: DomainId::new("d").unwrap(), name: PoolName::new("p").unwrap() },
            },
            segment: SegmentId(9), issued_by_ms: 5,
            members: (1..=3).map(|id| Member {
                keeper: KeeperId(id), zone: Zone::new(format!("z{id}")).unwrap(), store: StoreIncarnation(id),
            }).collect(),
        };
        let first = KeeperRelease::owed(kept.clone()).unwrap();
        let key = first.key().encode().unwrap();
        let journal = journal_key(database, &key).unwrap();
        // A crash before publishing the work index leaves the original installation to retry.
        ledger.register_keeper_journal(database).await.unwrap();
        store.create(&journal, first.encode().unwrap()).await.unwrap();
        let receipt = ledger.journal_keeper_release(kept.clone()).await.unwrap().unwrap();
        assert_eq!(receipt.roster(), &kept);
        let work = work_key(database, &key).unwrap();
        store.delete(&work).await.unwrap();
        ledger.sweep_keeper_indexes(KeeperIndex::Database, None).await.unwrap();
        assert!(store.get_tagged(&work).await.unwrap().is_some());
        assert_eq!(ledger.pending_pool_page(database, "p", &mut rtdb_blob::ListingWalk::begin()).await.unwrap(), DepartureProgress::Waiting);
        let partial = ledger.settle_row_once(database, &key, &first, &[Answered, Silent, StoreDestroyed]).await.unwrap();
        assert_eq!(partial, Some(false));
        ledger.require_keeper_journal(kept.clone()).await.unwrap();
        let row = ledger.keeper_release(database, &key).await.unwrap().unwrap();
        assert_eq!(row.owing(), [kept.members[1].clone()]);

        let cleared = ledger.settle_row_once(database, &key, &row, &[Silent, Answered, Silent]).await.unwrap();
        assert_eq!(cleared, Some(true));
        assert!(store.get_tagged(&work).await.unwrap().is_none());
        assert!(!ledger.owes_keeper_releases(database).await.unwrap());
        let reopened = CollectionRecords::new(&store);
        let paid_receipt = reopened.journal_keeper_release(kept.clone()).await.unwrap().unwrap();
        assert_eq!(paid_receipt.roster(), &kept);
        // A late registrar can reach indexing after the last answer but before
        // sealing. Only the exact paid roster authorizes this handover.
        let accepted = reopened.index_keeper_release(database, &key).await.unwrap();
        assert_eq!(accepted.receipt(&kept).unwrap().unwrap().roster(), &kept);
        assert!(store.get_tagged(&work).await.unwrap().is_none());
        assert!(!reopened.owes_keeper_releases(database).await.unwrap());
        let wrong = SegmentKeepers { issued_by_ms: 4, ..kept.clone() };
        assert!(reopened.indexed_release(database, &key).await.unwrap().receipt(&wrong).is_err());
        assert!(reopened.require_keeper_journal(wrong).await.is_err());

        // A crash before index removal and a delayed create of the same name look alike.
        store.create(&key, Bytes::new()).await.unwrap();
        assert!(reopened.keeper_release(database, &key).await.unwrap().is_none());
        assert!(!reopened.owes_keeper_releases(database).await.unwrap());
        let (bytes, _) = store.get_tagged(&journal).await.unwrap().unwrap();
        let paid = KeeperRelease::decode(&key, database, &bytes).unwrap();
        assert_eq!(paid.members, [MemberBytes::Released, MemberBytes::Released, MemberBytes::StoreDestroyed]);
        // Even if no worker of the old pool remains, disposal can recognize a paid index.
        store.create(&key, Bytes::new()).await.unwrap();
        assert!(reopened.drops_completed(database, true).await.unwrap().is_some());
        assert!(store.get_tagged(&key).await.unwrap().is_none());
        reopened.sweep_keeper_journal(database).await.unwrap();
        assert!(reopened.journal_keeper_release(kept.clone()).await.unwrap().is_none());
        // A registrar that read Open before sealing still holds permission to
        // attempt its conditional create. Resume exactly after that create.
        store.create(&journal, first.encode().unwrap()).await.unwrap();
        let late = reopened.index_keeper_release(database, &key).await.unwrap();
        assert!(late.receipt(&kept).unwrap().is_none());
        assert!(store.get_tagged(&journal).await.unwrap().is_none());
        assert!(store.get_tagged(&key).await.unwrap().is_none());
        assert!(store.get_tagged(&work).await.unwrap().is_none());
        // A paid row may also outlive sealing until the journal sweep runs.
        store.create(&journal, paid.encode().unwrap()).await.unwrap();
        assert!(reopened.journal_keeper_release(kept.clone()).await.unwrap().is_none());
        assert!(store.get_tagged(&journal).await.unwrap().is_none());
        assert!(reopened.require_keeper_journal(kept).await.is_err());
        assert!(store.get_tagged(&journal).await.unwrap().is_none());
        assert!(!reopened.owes_keeper_releases(database).await.unwrap());
    }

    #[tokio::test]
    async fn a_late_journal_without_an_index_is_swept_only_after_its_database_seals() {
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let (live, unreadable, ended) = (Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3));
        let journal = |database, id| CollectionKey::KeeperJournal { database, segment: Uuid::from_u128(id) }.encode().unwrap();
        let registration = |database| CollectionKey::KeeperRegistration { database }.encode().unwrap();
        ledger.register_keeper_journal(live).await.unwrap();
        for id in 0..KEEPER_JOURNALS_PER_PASS {
            store.create(&journal(live, id as u128), Bytes::new()).await.unwrap();
        }
        store.create(&registration(unreadable), Bytes::from_static(b"damaged")).await.unwrap();
        store.create(&journal(unreadable, 1), Bytes::new()).await.unwrap();
        ledger.sweep_keeper_journal(ended).await.unwrap();
        store.create(&journal(ended, 1), Bytes::new()).await.unwrap();
        let index = CollectionKey::KeeperRelease { database: ended, segment: Uuid::from_u128(2), pool: "pool".into() }.encode().unwrap();
        store.create(&journal(ended, 2), Bytes::new()).await.unwrap();
        store.create(&index, Bytes::new()).await.unwrap();

        let next = ledger.sweep_late_keeper_journals(None).await.unwrap().unwrap();
        assert!(store.get_tagged(&journal(ended, 1)).await.unwrap().is_some());
        assert!(ledger.sweep_late_keeper_journals(Some(&next)).await.unwrap().is_none());
        assert!(store.get_tagged(&journal(ended, 1)).await.unwrap().is_none());
        assert!(store.get_tagged(&journal(ended, 2)).await.unwrap().is_none());
        assert!(store.get_tagged(&index).await.unwrap().is_some());
        // A stopped registration may leave either index after the last pool node exits.
        ledger.sweep_keeper_indexes(KeeperIndex::Database, None).await.unwrap();
        assert!(store.get_tagged(&index).await.unwrap().is_none());
        let work = work_key(ended, &index).unwrap();
        store.create(&work, Bytes::new()).await.unwrap();
        ledger.sweep_keeper_indexes(KeeperIndex::Pool, None).await.unwrap();
        assert!(store.get_tagged(&work).await.unwrap().is_none());
        assert!(store.get_tagged(&journal(unreadable, 1)).await.unwrap().is_some());
        assert!(store.get_tagged(&journal(live, 0)).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn a_foreign_page_cannot_clear_a_pending_name_on_the_last_page() {
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let database = Uuid::from_u128(93);
        for i in 0..=KEEPER_RELEASES_PER_PASS {
            let pool = if i == KEEPER_RELEASES_PER_PASS { "source" } else { "other" };
            let key = CollectionKey::KeeperRelease {
                database, segment: Uuid::from_u128(i as u128), pool: pool.to_owned(),
            }.encode().unwrap();
            store.create(&key, Bytes::new()).await.unwrap();
        }
        let mut walk = rtdb_blob::ListingWalk::begin();
        assert_eq!(ledger.pending_pool_page(database, "source", &mut walk).await.unwrap(), DepartureProgress::More);
        assert_eq!(ledger.pending_pool_page(database, "source", &mut walk).await.unwrap(), DepartureProgress::Waiting);
    }

    #[tokio::test]
    async fn one_pool_page_resumes_across_insertions_and_deletions() {
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let database = Uuid::from_u128(7);
        let capacity = KEEPER_RELEASES_PER_PASS;
        let rows: Vec<_> = (0..capacity + 2).map(|id| {
            let key = CollectionKey::KeeperRelease {
                database, segment: Uuid::from_u128(id as u128), pool: "pool".into(),
            }.encode().unwrap();
            (database, key)
        }).collect();
        let work = |id: usize| work_key(database, &rows[id].1).unwrap();
        for id in 1..rows.len() {
            store.create(&work(id), Bytes::new()).await.unwrap();
        }
        let (after, first) = ledger.keeper_release_window("pool", None).await.unwrap();
        assert_eq!(first, rows[1..=capacity]);
        store.create(&work(0), Bytes::new()).await.unwrap();
        store.delete(&work(capacity)).await.unwrap();
        let (end, second) = ledger.keeper_release_window("pool", Some(&after.unwrap())).await.unwrap();
        assert!(end.is_none());
        assert_eq!(second, rows[capacity + 1..]);
        let (again, third) = ledger.keeper_release_window("pool", None).await.unwrap();
        assert!(again.is_some());
        assert_eq!(third, rows[..capacity]);
    }

    #[tokio::test]
    async fn malformed_names_do_not_block_other_retries_or_clear_their_own_database() {
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let damaged = Uuid::from_u128(1);
        let database = Uuid::from_u128(2);
        let invalid = CollectionKind::KeeperRelease.of(damaged).unwrap().object("invalid/pool").unwrap();
        let unnamed = CollectionKind::KeeperRelease.directory().unwrap().join(&ObjectKey::new("unknown").unwrap()).unwrap();
        let key = |pool: &str| CollectionKey::KeeperRelease {
            database, segment: Uuid::from_u128(7), pool: pool.to_owned(),
        }.encode().unwrap();
        for name in [invalid, unnamed.clone(), key("pool"), key("other")] {
            store.create(&name, Bytes::from_static(b"unread")).await.unwrap();
        }
        let bad_work = ObjectKey::new("collection/keeper-work/pool/broken").unwrap();
        for name in [bad_work.clone(), work_key(database, &key("pool")).unwrap(), work_key(database, &key("other")).unwrap()] {
            store.create(&name, Bytes::new()).await.unwrap();
        }
        assert_eq!(ledger.keeper_release_window("pool", None).await.unwrap(), (None, vec![(database, key("pool"))]));
        assert_eq!(ledger.keeper_release_window("other", None).await.unwrap(), (None, vec![(database, key("other"))]));
        assert_eq!(ledger.keeper_release_window("absent", None).await.unwrap(), (None, vec![]));
        assert!(store.get_tagged(&bad_work).await.unwrap().is_some());
        assert!(ledger.drops_completed(damaged, true).await.unwrap().is_none());
        assert!(ledger.pending_pool_page(damaged, "pool", &mut rtdb_blob::ListingWalk::begin()).await.is_err());
        assert!(store.get_tagged(&unnamed).await.unwrap().is_some());
    }
}
