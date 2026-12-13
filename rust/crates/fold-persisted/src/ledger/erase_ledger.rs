//! A database's erase ledger (IDEAL §6.2 step 1): one create-only entry per erase it admitted, naming the subjects'
//! `iid`s by table, each with the event ordinal its erase took, the admission time `t_e` and the legal deadline
//! `erase_by`, and the digests of the units an erase by unit closed. Its writer writes an entry before the erase is
//! acknowledged.
//!
//! The entries of a fork family's root are the family's one record of which units are closed: every database of the
//! family, a fork taken before the erase, one taken after it and every restore-chain incarnation alike, reads them
//! (`ErasureReader`) before it decides a write, so none lands a row carrying a closed unit once the erase is
//! acknowledged. The entry is written, and the masking mark raised past it, before the acknowledgement.
//!
//! Nothing copies an entry. The issuer's compaction masks its own entries; a descendant reads every ancestor's entries
//! by reference; the issuer's erase job reads its own to find what each erase reached in it and in every descendant.
//! What the erase job records of its own progress beside the ledger is `erase_progress`'s.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_log::terminal_register::Registers;
use rtdb_store::register::Db;
pub use super::masking_mark::MaskingMark;
pub use super::bulk::{BulkClosure, DigestSet};
use super::bulk::DigestPages;
use super::masking_mark::{MaskingMarkRegisters, MaskingRecord};
use super::retirement;
use rtdb_unit_store::unit_name::UnitName;
use rtdb_unit_store::keyrings::{L_KEY, LeaseClock};
use rtdb_seal::layout::FIXED;
use rtdb_fold_core::erasure::{
    EraseInflight, EraseMark, ErasedSubjects, LedgerMark, LineageErasures,
    PublicationAdmission, admit_publication,
};
use rtdb_blob::key::ObjectKey;
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, timestamp::Timestamp};
use crate::history::edep_cover::{EdepCoverSection, EdepCoverStamp};
use rtdb_value::schema::Schema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The subjects one ledger page holds, which bounds what a merge holds of each erase it masks.
pub const LEDGER_PAGE_SUBJECTS: usize = 4096;

/// What one erased iid costs a database's read of its chain's ledgers: the iid, its mark and the map's node share.
pub const SUBJECT_BYTES: u64 = 64;


pub fn overtaken_refusal() -> Anomaly {
    Anomaly::from_code(crate::errors::PUBLISH_LEDGER_OVERTAKEN,
        "An erase ledger of the lineage chain holds an entry newer than the job was planned against; it is planned again")
}

/// Refuses `Overloaded{erase}` once `subjects` erased iids cost more than `limit` bytes.
fn within(subjects: usize, limit: u64) -> Result<()> {
    let bytes = (subjects as u64).saturating_mul(SUBJECT_BYTES);
    if bytes > limit {
        return Err(Anomaly::overloaded(rtdb_value::error::Overload::Erase,
            format!("The lineage chain's erase ledgers hold {bytes} bytes of erased iids, above the {limit} a database holds")));
    }
    Ok(())
}

/// An owner database's durable witness that it holds the committed family mask of the erase at `erased_at` (SHARD-v2 R52,
/// R53): its writer fenced its writes and its flush against the closure read afresh at the family's publication boundary
/// after it applied the erase, so nothing it writes or flushes from here carries a closed unit. Recorded among the erase's
/// progress records, keyed by the erase and the owner's database; recording it again records the same witness.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OwnerFence {
    /// The database the owner's own stream lives in.
    pub database: [u8; 16],
    /// The version of the erase's record.
    pub erased_at: u64,
}

/// An owner database's log of the K11 completion of one purge pass of an erase (R60 RE5(a), N > 1 only): the pass `pass`
/// rewrote the owner's files, and the owner logged it at `at` of its own stream ([`crate::history::PurgeLogged`]), the purge
/// frontier every root of it cut at or above `at` records for each unit the erase closed. Recorded among the erase's progress
/// records twice: once logged, by the owner's own writer, and once a durable root of the owner records a frontier at or
/// above `at`, by the erase job that read that root.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PurgeMark {
    /// The database the owner's own stream lives in.
    pub database: [u8; 16],
    /// The purge pass whose completed rewrite claim named the owner holding.
    pub pass: [u8; 16],
    /// The version of the owner's own stream the completion was logged at.
    pub at: u64,
}

/// One erase: the tables it removed subjects from, each with how many pages of them the entry holds, and its scope:
/// the issuer and every descendant its lineage manifests named when the entry was written.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    pub tables: Vec<(TableRef, u32)>,
    pub t_e: Timestamp,
    pub erase_by: Timestamp,
    pub scope: Vec<[u8; 16]>,
    /// `T_INFLIGHT` when the erase was recorded, in microseconds: the bound its receipt states and every read of work
    /// opened before it is held to, whatever the cell's bound is later.
    pub inflight_micros: u64,
    /// The units an erase by unit closed, each by its domain-separated digest (`rtdb_value::unit_digest::UnitDigest`), so
    /// the ledger holds no plaintext unit: every database of the fork family refuses a later write of a row carrying
    /// one. Empty for an erase of whole subjects.
    pub units: Vec<[u8; 32]>,
    /// R97 bindings for the units a placed fork member must resolve at their anchors.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub anchors: BTreeSet<rtdb_value::unit_digest::UnitAnchorKey>,
    /// Highest exact generation purged per protection digest, for descendants' commit admission.
    #[serde(default, skip_serializing_if = "rtdb_value::unit_digest::PurgedGenerations::is_empty")]
    pub purged_generations: rtdb_value::unit_digest::PurgedGenerations,
    /// The lazy structured dependency in the authenticated mask.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edep_cover: Option<Vec<u8>>,
    /// A declared R106 closure lives on the erasure line independently of every database rewind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bulk_closure: Option<BulkClosure>,
    /// The complete digest set is sealed under each historical anchor publisher's partition.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub scoped_partitions: BTreeMap<u32, DigestSet>,
    /// The family erases this entry resolves, each by its issuer and its position in the issuer's log: an entry of a
    /// fork family member, not of the erase's issuer, naming the versions of the member's own history that carry one of
    /// the erase's units. Empty for an erase the database issued itself, which every other member of its family owes
    /// such a resolution once it closed a unit.
    pub resolves: Vec<([u8; 16], u64)>,
    /// The databases of the shard streams the entry's database owned when it wrote the entry (SHARD-v2 §2): each shard
    /// holds rows of its own that the erase or resolution reaches, so the erase is purged for the database only once
    /// every one of them is. Empty at N = 1, and absent from the bytes of every entry written there.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shards: Vec<[u8; 16]>,
    /// Identities of payload-free carries applied with this erase by its owner.
    #[serde(default)]
    pub kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    /// Owner-specific R28 confirmations from the durable copies of a scoped erase.
    /// These confirmations already name the owner that applied each carry.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub confirmed_kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
}

impl Entry {
    /// Reads this entry, `issuer`'s at `position`, into `erased`, the masks of `issuer`'s ledger: its subjects and exact
    /// versions, the units it closed, and, for an erase `issuer` issued itself, the family erase every other member
    /// owes a resolution; for a member's resolution, the family erases it resolves.
    async fn read_into(
        &self, store: &UnitStore, domain: &str, erased: &mut LineageErasures, issuer: Uuid,
        position: u64, subjects: &ErasedSubjects, limit: u64,
    ) -> Result<()> {
        let deadline = self.inflight()?.deadline(self.t_e);
        erased.record_boundaries(*issuer.as_bytes(), subjects);
        if let Some(cover) = &self.edep_cover {
            erased.record_edep_cover(*issuer.as_bytes(), position, EdepCoverSection::try_decode(cover)?.0);
        }
        erased.record_inflight_until(self.t_e, deadline);
        if let Some(bulk) = &self.bulk_closure {
            let pages = DigestPages::new(domain, issuer, position);
            let digests = pages.all(store, bulk.set, limit).await?;
            erased.close_bulk(*issuer.as_bytes(), position, bulk.set.root, digests.into(), deadline);
        }
        erased.close_units(self.units.iter().copied(), deadline);
        erased.close_generations(&self.purged_generations);
        erased.due_units(self.units.iter().copied(), self.erase_by);
        if self.resolves.is_empty() {
            erased.issue_family(*issuer.as_bytes(), position, self.units.iter().copied());
            erased.bind_family_anchors(*issuer.as_bytes(), position, self.anchors.iter().copied());
        }
        for (family, at) in &self.resolves { erased.resolve(*family, *at); }
        Ok(())
    }

    /// The exact unit selectors for an ordinary purge. Bulk entries are resolved through their pages.
    pub fn ordinary_purge_units(&self) -> Option<&[[u8; 32]]> {
        self.bulk_closure.is_none().then_some(self.units.as_slice())
    }

    pub fn scope(&self) -> Vec<Uuid> {
        self.scope.iter().copied().map(Uuid::from_bytes).collect()
    }

    /// The databases of the shard streams the entry's database owned when it wrote it.
    pub fn shards(&self) -> Vec<Uuid> {
        self.shards.iter().copied().map(Uuid::from_bytes).collect()
    }

    pub fn inflight(&self) -> Result<EraseInflight> {
        EraseInflight::recorded(Duration::from_micros(self.inflight_micros))
    }

    pub fn receipt_kept_totals(&self) -> impl Iterator<Item = &rtdb_index::kept_total::KeptTotalIdentity> {
        self.kept_totals.iter().chain(&self.confirmed_kept_totals)
    }
}

/// Up to [`LEDGER_PAGE_SUBJECTS`] of one table's erased `iid`s, ascending, every one above the page before, each with
/// the event ordinal of its erase at the entry's `t_e`: a version of it ordered after that, a put later in the erase's
/// own transaction, is new data. A page of an erase by unit names exact versions instead, each by its iid, its system
/// time in microseconds and its event ordinal, after every page of whole subjects.
#[derive(Serialize, Deserialize)]
struct Page {
    subjects: Vec<([u8; 16], u64)>,
    versions: Vec<([u8; 16], i64, u64, u64)>,
}

/// One page of an entry: its whole subjects, each with its erase's event ordinal, and its exact versions.
type PageSubjects = (Vec<(Iid, u64)>, Vec<(Iid, EraseMark)>);

/// The directory of `issuer`'s entries in `domain`.
fn entries(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/{}", issuer.simple())
}

/// Every prefix `issuer`'s ledger lives under in `domain`: its entries, their pages, and its puncture records.
pub fn prefixes(domain: &str, issuer: Uuid) -> [String; 3] {
    [entries(domain, issuer), format!("data/{domain}/erase-ledger/pages/{}", issuer.simple()),
        punctured_prefix(domain, issuer)]
}

/// How a refresh reads an ancestor's masking mark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AncestorMarks {
    /// As this node read it within [`L_KEY`]: a read's, a flush cut's or the mirror's.
    Leased,
    /// Afresh: a flush cut's and a root's, so no object written holds a version an acknowledged erase hides, and a pass a
    /// due item drives, which nothing re-arms if it misses the masking it was armed for.
    Fresh,
}

/// Passive: the masking marks of one domain's databases, in the directory's registers, each ancestor's held by this
/// node for at most [`L_KEY`] on its lease clock. Its clones share what they hold, and nobody waits on it.
#[derive(Clone)]
pub struct MaskingMarks {
    registers: Registers,
    domain: String,
    clock: Arc<dyn LeaseClock>,
    /// Each database's mark as last read, with the end of its lease.
    held: Arc<std::sync::Mutex<BTreeMap<Uuid, (MaskingMark, Duration)>>>,
}

impl MaskingMarks {
    pub fn new(registers: Registers, domain: String, clock: Arc<dyn LeaseClock>) -> Self {
        Self { registers, domain, clock, held: Arc::default() }
    }

    pub fn purge_archive(&self) -> super::purge_archive::PurgeArchive<'_> {
        super::purge_archive::PurgeArchive::new(self.registers.objects(), &self.domain)
    }

    /// `db`'s mark as read within [`L_KEY`], else read afresh: what a descendant reads of an ancestor's masking.
    pub async fn leased(&self, db: Uuid) -> Result<MaskingMark> {
        let held = self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&db).copied();
        match held.filter(|(_, until)| self.clock.now() < *until) {
            Some((mark, _)) => Ok(mark),
            None => self.fresh(db).await,
        }
    }

    /// `db`'s mark read afresh, which the leases of this node's later reads start from.
    pub async fn fresh(&self, db: Uuid) -> Result<MaskingMark> {
        let started = self.clock.now();
        let mark = self.read(db).await?;
        self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(db, (mark, started + L_KEY));
        Ok(mark)
    }

    /// `db`'s mark; a database whose mark was never written reads as having masked nothing.
    pub async fn read(&self, db: Uuid) -> Result<MaskingMark> {
        Ok(MaskingMarkRegisters::new(self.registers.objects()).masking_mark(&self.domain, Db(db)).await?.map(|mark| mark.value).unwrap_or_default())
    }

    /// Reads an erase status from the committed prefix, using the live mark before opening the entry.
    pub async fn committed_entry(&self, store: &UnitStore, issuer: Uuid, position: u64) -> Result<Option<Entry>> {
        retirement::require_entry(store, &self.domain, issuer, position).await?;
        match self.read(issuer).await?.erase {
            Some(through) if through == position => entry(store, &self.domain, issuer, position).await.map(Some),
            Some(through) if through > position => written_entry(store, &self.domain, issuer, position).await,
            _ => Ok(None),
        }
    }

    /// The positions a purge may act on and whether a prepared suffix still needs publication.
    /// Take the mark before listing, so a concurrent preparation cannot become a purge target.
    pub async fn purge_positions(&self, store: &UnitStore, issuer: Uuid) -> Result<(Vec<u64>, bool)> {
        let mark = self.read(issuer).await?;
        let (retired, positions) = retained_positions(store, &self.domain, issuer).await?;
        let count = positions.len();
        let positions = match mark.erase {
            Some(through) => committed_prefix(positions, issuer, through, retired)?,
            None => Vec::new(),
        };
        let prepared = positions.len() < count;
        Ok((positions, prepared))
    }

    async fn record(&self, db: Uuid) -> Result<MaskingRecord> {
        Ok(MaskingMarkRegisters::new(self.registers.objects()).record(&self.domain, Db(db)).await?
            .map(|record| record.value).unwrap_or_default())
    }

    async fn advance_partitions(&self, db: Uuid, position: u64, publishers: &BTreeSet<u32>) -> Result<()> {
        MaskingMarkRegisters::new(self.registers.objects())
            .advance_partitions(&self.domain, Db(db), MaskingMark { erase: Some(position) }, publishers).await
    }

    #[cfg(test)]
    async fn advance(&self, db: Uuid, to: MaskingMark) -> Result<()> {
        MaskingMarkRegisters::new(self.registers.objects()).advance_masking_mark(&self.domain, Db(db), to).await
    }

    /// Whether a live masking mark is past the entry captured for its database.
    async fn marked_past(&self, ledgers: &LedgerMark) -> Result<bool> {
        for (db, newest) in &ledgers.0 {
            let mark = self.read(Uuid::from_bytes(*db)).await?;
            if mark.erase > *newest { return Ok(true); }
        }
        Ok(false)
    }
}

fn parse_hex_position(segment: &str, key: &ObjectKey) -> Result<u64> {
    if segment.len() != 16 {
        return Err(corrupt(format!("Erase-ledger key {} has a malformed position segment", key.as_str())));
    }
    u64::from_str_radix(segment, 16)
        .map_err(|_| corrupt(format!("Erase-ledger key {} has a non-hex position segment", key.as_str())))
}

fn parse_simple_uuid(segment: &str, key: &ObjectKey) -> Result<Uuid> {
    if segment.len() != 32 || !segment.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(corrupt(format!("Erase-ledger key {} has a malformed database segment", key.as_str())));
    }
    Uuid::try_parse(segment)
        .map_err(|_| corrupt(format!("Erase-ledger key {} has an invalid database id", key.as_str())))
}

/// Where the erase job records, for each of `issuer`'s erases, that its keyring swap punctured, and under it each
/// database whose log has carried a `Punctured` for it.
fn punctured_prefix(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/punctured/{}", issuer.simple())
}

/// Records that the erase job's swap for `issuer`'s erase at `position` punctured; create-only.
pub async fn record_punctured(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<()> {
    put_once(store, &ObjectKey::new(format!("{}/{position:016x}", punctured_prefix(domain, issuer)))?).await
}

/// Records that `database`'s log carries a `Punctured` for `issuer`'s erase at `position`; create-only.
pub async fn record_logged_puncture(store: &UnitStore, domain: &str, issuer: Uuid, position: u64, database: Uuid) -> Result<()> {
    put_once(store, &ObjectKey::new(format!("{}/{position:016x}/{}", punctured_prefix(domain, issuer), database.simple()))?).await
}

/// The positions an issuer's erase pass punctured that the asking database's log does not yet carry,
/// built strictly from opened base units minus opened logged-sibling units for the asking database.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnloggedPunctures(BTreeSet<u64>);

impl UnloggedPunctures {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn len(&self) -> usize { self.0.len() }
    pub fn contains(&self, position: u64) -> bool { self.0.contains(&position) }
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ { self.0.iter().copied() }
}

impl IntoIterator for UnloggedPunctures {
    type Item = u64;
    type IntoIter = std::collections::btree_set::IntoIter<u64>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PunctureKey {
    Base { position: u64 },
    Logged { position: u64, database: Uuid },
}

impl PunctureKey {
    fn parse(prefix: &str, key: &ObjectKey) -> Result<Self> {
        let Some(tail) = key.as_str().strip_prefix(prefix).and_then(|rest| rest.strip_prefix('/')) else {
            return Err(corrupt(format!("Unexpected punctured key {}", key.as_str())));
        };
        let mut parts = tail.split('/');
        let position = parse_hex_position(parts.next().unwrap_or_default(), key)?;
        match (parts.next(), parts.next()) {
            (None, None) => Ok(Self::Base { position }),
            (Some(database), None) => Ok(Self::Logged { position, database: parse_simple_uuid(database, key)? }),
            _ => Err(corrupt(format!("Unexpected extra segment in punctured key {}", key.as_str()))),
        }
    }
}

/// The positions of `issuer`'s erases whose swap punctured and whose `Punctured` `database`'s log does not yet carry.
/// Lists `punctured/<issuer>/` only to nominate keys, decodes every key through the typed codec (aborting on any
/// malformed or extra-segment key), opens every base unit and every sibling unit naming `database` through the store's
/// opening read, passes over other databases' siblings unopened, and fails closed on any decode or opening error.
pub async fn unlogged_punctures(store: &UnitStore, domain: &str, issuer: Uuid, database: Uuid) -> Result<UnloggedPunctures> {
    let prefix = punctured_prefix(domain, issuer);
    let (mut punctured, mut logged) = (BTreeSet::new(), BTreeSet::new());
    for object in store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
        match PunctureKey::parse(&prefix, &object.key)? {
            PunctureKey::Base { position } => match store.read_object(&object.key, ObjectRead::Whole).await {
                Ok(bytes) => {
                    if !bytes.is_empty() {
                        return Err(corrupt(format!("Punctured base {} carries unexpected body bytes", object.key.as_str())));
                    }
                    punctured.insert(position);
                }
                Err(rtdb_blob::error::Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            },
            PunctureKey::Logged { position, database: logged_by } if logged_by == database => {
                match store.read_object(&object.key, ObjectRead::Whole).await {
                    Ok(bytes) => {
                        if !bytes.is_empty() {
                            return Err(corrupt(format!("Logged puncture {} carries unexpected body bytes", object.key.as_str())));
                        }
                        logged.insert(position);
                    }
                    Err(rtdb_blob::error::Error::MissingObject(_)) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            PunctureKey::Logged { .. } => {}
        }
    }
    Ok(UnloggedPunctures(punctured.difference(&logged).copied().collect()))
}

pub async fn put_once(sealing: &UnitStore, key: &ObjectKey) -> Result<()> {
    match put_unit(sealing, key.clone(), Bytes::new()).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Seals `bytes` through `sealing` as the unit at `key`; a retry of the same bytes is a completed write.
pub async fn put_unit(sealing: &UnitStore, key: ObjectKey, bytes: Bytes) -> rtdb_blob::error::Result<()> {
    sealing.put_unit(&UnitName::new(key)?, &FIXED, bytes).await.map(drop)
}

pub(super) fn entry_key(domain: &str, issuer: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{position:016x}", entries(domain, issuer)))?)
}

/// Pages live outside the entry directory, so that a listing of it names only entries.
pub fn page_key(domain: &str, issuer: Uuid, position: u64, table: usize, page: u32) -> Result<ObjectKey> {
    Ok(page_prefix(domain, issuer, position)?.join(&ObjectKey::new(format!("{table:08x}.{page:08x}"))?)?)
}

pub(super) fn page_prefix(domain: &str, issuer: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("data/{domain}/erase-ledger/pages/{}/{position:016x}", issuer.simple()))?)
}

pub(super) fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_LEDGER, error.to_string())
}

/// The physical entry objects still present, including objects whose retirement sweep may be interrupted.
pub async fn stored_positions(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
    let prefix = entries(domain, issuer);
    let mut listed = Vec::new();
    for object in store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
        let Some(tail) = object.key.as_str().strip_prefix(&prefix).and_then(|rest| rest.strip_prefix('/')) else {
            return Err(corrupt(format!("Unexpected erase-ledger key {}", object.key.as_str())));
        };
        if tail.contains('/') {
            return Err(corrupt(format!("Unexpected extra segment in erase-ledger key {}", object.key.as_str())));
        }
        listed.push(parse_hex_position(tail, &object.key)?);
    }
    listed.sort_unstable();
    Ok(listed)
}

/// The retained positions of `issuer`'s entries in `domain`, ascending.
pub async fn listed(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
    retained_positions(store, domain, issuer).await.map(|(_, positions)| positions)
}

async fn retained_positions(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<(Option<u64>, Vec<u64>)> {
    let before = retirement::frontier(store, domain, issuer).await?;
    let mut positions = stored_positions(store, domain, issuer).await?;
    let after = retirement::frontier(store, domain, issuer).await?;
    if before != after {
        return Err(retirement::erase_retired());
    }
    let retired = after.map(|record| record.through);
    positions.retain(|position| Some(*position) > retired);
    Ok((retired, positions))
}

fn committed_prefix(mut positions: Vec<u64>, issuer: Uuid, through: u64, retired: Option<u64>) -> Result<Vec<u64>> {
    positions.truncate(positions.partition_point(|position| *position <= through));
    if positions.last() != Some(&through) && retired != Some(through) {
        if retired.is_some_and(|retired| through < retired) {
            return Err(retirement::erase_retired());
        }
        return Err(corrupt(format!("The erase ledger of {issuer} is missing the entry at its masking mark {through}")));
    }
    Ok(positions)
}

pub async fn entry(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<Entry> {
    if let Some(entry) = written_entry(store, domain, issuer, position).await? {
        return Ok(entry);
    }
    Err(rtdb_blob::error::Error::MissingObject(entry_key(domain, issuer, position)?.to_string()).into())
}

async fn publish_entry_keys(
    units: &rtdb_unit_store::unit_store::UnitStore, domain: &str, issuer: Uuid, position: u64,
) -> Result<BTreeSet<u32>> {
    let written = entry(units, domain, issuer, position).await?;
    let mut keys = vec![entry_key(domain, issuer, position)?];
    for (table, (_, pages)) in written.tables.into_iter().enumerate() {
        for page in 0..pages {
            keys.push(page_key(domain, issuer, position, table, page)?);
        }
    }
    if let Some(bulk) = written.bulk_closure {
        let objects = DigestPages::new(domain, issuer, position);
        keys.extend(objects.keys(units, bulk.set).await?);
        if let Some(excluded) = bulk.excluded {
            keys.extend(objects.keys(units, excluded).await?);
        }
    }
    let publishers = written.scoped_partitions.keys().copied().collect();
    for (publisher, set) in written.scoped_partitions {
        keys.extend(DigestPages::new(domain, issuer, position).for_publisher(publisher).keys(units, set).await?);
    }
    units.publish_erase_closure(issuer, position, keys).await?;
    Ok(publishers)
}

/// The position of `member`'s entry that resolves the family erase `issuer` issued at `position`, where `member`'s
/// ledger holds one: the member's own erase of the versions of its own history that carry the erase's units.
pub async fn resolution(store: &UnitStore, domain: &str, member: Uuid, issuer: Uuid, position: u64) -> Result<Option<u64>> {
    retirement::require_entry(store, domain, issuer, position).await?;
    let erase = (*issuer.as_bytes(), position);
    for at in listed(store, domain, member).await? {
        if entry(store, domain, member, at).await?.resolves.contains(&erase) {
            return Ok(Some(at));
        }
    }
    retirement::require_entry(store, domain, issuer, position).await?;
    Ok(None)
}

/// `issuer`'s entry at `position`, where it is written yet.
pub async fn written_entry(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<Option<Entry>> {
    retirement::require_entry(store, domain, issuer, position).await?;
    let read = store.read_object(&entry_key(domain, issuer, position)?, ObjectRead::Whole).await;
    retirement::require_entry(store, domain, issuer, position).await?;
    match read {
        Ok(bytes) => ciborium::from_reader(bytes.as_ref()).map(Some).map_err(corrupt),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// One page of an entry's subjects, each with its erase's event ordinal, and its exact versions.
async fn page(store: &UnitStore, domain: &str, issuer: Uuid, position: u64, table: usize, page: u32) -> Result<PageSubjects> {
    let read = store.read_object(&page_key(domain, issuer, position, table, page)?, ObjectRead::Whole).await;
    retirement::require_entry(store, domain, issuer, position).await?;
    let bytes = read?;
    let Page { subjects, versions } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
    Ok((
        subjects.into_iter().map(|(iid, ordinal)| (Iid(iid), ordinal)).collect(),
        versions.into_iter().map(|(iid, time, version, ordinal)| (Iid(iid), EraseMark { time: Timestamp(time), version, ordinal })).collect(),
    ))
}

/// Every subject of `issuer`'s erase at `position`, with its admission time: the iids its entry names, each with its
/// erase's ordinal.
pub async fn subjects(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<(Entry, ErasedSubjects)> {
    let entry = entry(store, domain, issuer, position).await?;
    let mut tables: BTreeMap<TableRef, BTreeMap<Iid, u64>> = BTreeMap::new();
    let mut versions: BTreeMap<TableRef, BTreeMap<Iid, BTreeSet<EraseMark>>> = BTreeMap::new();
    for (index, (table, pages)) in entry.tables.iter().enumerate() {
        for number in 0..*pages {
            let (whole, exact) = page(store, domain, issuer, position, index, number).await?;
            if !whole.is_empty() { tables.entry(table.clone()).or_default().extend(whole); }
            for (iid, version) in exact {
                versions.entry(table.clone()).or_default().entry(iid).or_default().insert(version);
            }
        }
    }
    let subjects = ErasedSubjects { t_e: entry.t_e, version: position, tables, versions };
    Ok((entry, subjects))
}

/// Binds the committed closure and version selectors under the hold-and-generation attachment rule.
pub fn family_mask_digest(issuer: Uuid, units: &[[u8; 32]], subjects: &ErasedSubjects) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    fn table_name(hash: &mut Sha256, table: &TableRef) {
        for name in [&table.schema, &table.table] {
            hash.update((name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
        }
    }

    let mut hash = Sha256::new();
    hash.update(b"rtdb.family-mask.hold-attachments.v1\0");
    hash.update(issuer.as_bytes());
    hash.update(subjects.version.to_be_bytes());
    hash.update(subjects.t_e.0.to_be_bytes());
    let units: BTreeSet<_> = units.iter().collect();
    hash.update((units.len() as u64).to_be_bytes());
    for unit in units {
        hash.update(unit);
    }
    hash.update((subjects.tables.len() as u64).to_be_bytes());
    for (table, iids) in &subjects.tables {
        table_name(&mut hash, table);
        hash.update((iids.len() as u64).to_be_bytes());
        for (iid, ordinal) in iids {
            hash.update(iid.0);
            hash.update(ordinal.to_be_bytes());
        }
    }
    hash.update((subjects.versions.len() as u64).to_be_bytes());
    for (table, iids) in &subjects.versions {
        table_name(&mut hash, table);
        hash.update((iids.len() as u64).to_be_bytes());
        for (iid, versions) in iids {
            hash.update(iid.0);
            hash.update((versions.len() as u64).to_be_bytes());
            for version in versions {
                hash.update(version.time.0.to_be_bytes());
                hash.update(version.version.to_be_bytes());
                hash.update(version.ordinal.to_be_bytes());
            }
        }
    }
    hash.finalize().into()
}

/// Writes `issuer`'s entry for its erase at `position` through `sealing`, a writer under a publication keyring of the
/// issuer's fork family; the pages go first, so that a listed entry is complete. A retry rewrites the same bytes, and a
/// writer that races another to the entry adopts the one sealed first, its own bound and scope unwritten.
/// `erased` names each subject with its erase's event ordinal; a subject erased twice in the transaction keeps the
/// later. `versions` names each version an erase by unit erased exactly, by its system time and event ordinal.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn write(
    sealing: &UnitStore, domain: &str, issuer: Uuid, position: u64, t_e: Timestamp, erase_by: Timestamp,
    erased: &[(TableRef, Iid, u64)], versions: &[(TableRef, Iid, EraseMark)], units: &[[u8; 32]],
    resolves: &[([u8; 16], u64)], scope: &[Uuid], edep_cover: Option<&EdepCoverStamp>, inflight: EraseInflight,
) -> Result<()> {
    write_entry(
        sealing, domain, issuer, position, t_e, erase_by, erased, versions, units, BTreeSet::new(), resolves, scope, &[],
        inflight, BTreeSet::new(), BTreeSet::new(), Default::default(), edep_cover, BTreeMap::new(),
    ).await
}

/// [`write`] with the databases of the shard streams its database owns (SHARD-v2 §2).
#[allow(clippy::too_many_arguments)]
async fn write_entry(
    sealing: &UnitStore, domain: &str, issuer: Uuid, position: u64, t_e: Timestamp, erase_by: Timestamp,
    erased: &[(TableRef, Iid, u64)], versions: &[(TableRef, Iid, EraseMark)], units: &[[u8; 32]], anchors: BTreeSet<rtdb_value::unit_digest::UnitAnchorKey>,
    resolves: &[([u8; 16], u64)], scope: &[Uuid], shards: &[Uuid], inflight: EraseInflight,
    kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    confirmed_kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    purged_generations: rtdb_value::unit_digest::PurgedGenerations,
    edep_cover: Option<&EdepCoverStamp>,
    scoped_partitions: BTreeMap<u32, DigestSet>,
) -> Result<()> {
    type Subjects = (BTreeMap<Iid, u64>, BTreeSet<(Iid, EraseMark)>);
    let mut by_table: BTreeMap<TableRef, Subjects> = BTreeMap::new();
    for (table, iid, ordinal) in erased {
        let latest = by_table.entry(table.clone()).or_default().0.entry(*iid).or_insert(*ordinal);
        *latest = (*latest).max(*ordinal);
    }
    for (table, iid, version) in versions {
        by_table.entry(table.clone()).or_default().1.insert((*iid, *version));
    }
    let mut tables = Vec::new();
    for (index, (table, (subjects, exact))) in by_table.into_iter().enumerate() {
        let subjects: Vec<([u8; 16], u64)> = subjects.into_iter().map(|(iid, ordinal)| (iid.0, ordinal)).collect();
        let exact: Vec<([u8; 16], i64, u64, u64)> = exact.into_iter().map(|(iid, version)| (iid.0, version.time.0, version.version, version.ordinal)).collect();
        let pages: Vec<Page> = subjects.chunks(LEDGER_PAGE_SUBJECTS).map(|chunk| Page { subjects: chunk.to_vec(), versions: Vec::new() })
            .chain(exact.chunks(LEDGER_PAGE_SUBJECTS).map(|chunk| Page { subjects: Vec::new(), versions: chunk.to_vec() }))
            .collect();
        let count = u32::try_from(pages.len()).map_err(corrupt)?;
        for (number, page) in (0..count).zip(pages) {
            let mut bytes = Vec::new();
            ciborium::into_writer(&page, &mut bytes).map_err(corrupt)?;
            put_unit(sealing, page_key(domain, issuer, position, index, number)?, Bytes::from(bytes)).await?;
        }
        tables.push((table, count));
    }
    let mut bytes = Vec::new();
    let scope = scope.iter().map(|database| *database.as_bytes()).collect();
    let inflight_micros = u64::try_from(inflight.duration().as_micros()).map_err(corrupt)?;
    let units = units.iter().copied().collect::<BTreeSet<_>>().into_iter().collect();
    let resolves = resolves.iter().copied().collect::<BTreeSet<_>>().into_iter().collect();
    let shards = shards.iter().copied().collect::<BTreeSet<_>>().into_iter().map(|database| *database.as_bytes()).collect();
    let edep_cover = edep_cover.map(|cover| EdepCoverSection(cover.clone()).encode()).transpose()?;
    ciborium::into_writer(&Entry {
        tables, t_e, erase_by, scope, inflight_micros, units, anchors, resolves, shards,
        kept_totals, confirmed_kept_totals, purged_generations, edep_cover, bulk_closure: None, scoped_partitions,
    }, &mut bytes).map_err(corrupt)?;
    match put_unit(sealing, entry_key(domain, issuer, position)?, Bytes::from(bytes)).await {
        // The entry is create-only: one a racing writer sealed first stands, and every read takes its bound and scope.
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The entry an erase owes, as the committed record its writer folded names it: the ledger entry is a function of
/// that record (pass D §3.4).
pub struct OwedEntry<'a> {
    pub position: u64,
    pub t_e: Timestamp,
    pub erase_by: Timestamp,
    pub erased: &'a [(TableRef, Iid, u64)],
    pub versions: &'a [(TableRef, Iid, EraseMark)],
    /// The digests of the units an erase by unit closed.
    pub units: &'a [[u8; 32]],
    pub anchors: BTreeSet<rtdb_value::unit_digest::UnitAnchorKey>,
    /// The family erases a member's resolution resolves, each by issuer and position.
    pub resolves: &'a [([u8; 16], u64)],
    /// The issuer and every descendant its lineage manifests name now.
    pub scope: Vec<Uuid>,
    /// The databases of the shard streams the issuer owns now (SHARD-v2 §2); none at N = 1.
    pub shards: Vec<Uuid>,
    pub inflight: EraseInflight,
}

/// A fenced import of a set of closed units at a reserved ledger position.
pub struct BulkImport<'a> {
    pub position: u64,
    pub id: [u8; 32],
    pub t_e: Timestamp,
    pub erase_by: Timestamp,
    pub scope: Vec<Uuid>,
    pub shards: Vec<Uuid>,
    pub inflight: EraseInflight,
    pub digests: &'a [[u8; 32]],
    pub excluded: &'a [[u8; 32]],
    pub edep_cover: Option<&'a EdepCoverStamp>,
}

/// Passive: the single writer of one database's erase ledger (pass D §2 `EraseLedger`): its entries, their keys'
/// publication and its masking mark. Only the database's writer holds one, and it completes every call on the
/// caller's coroutine.
#[derive(Clone)]
pub struct EraseLedger {
    /// What the writer reads its ledger through.
    store: Arc<UnitStore>,
    /// What publishes the keys its entries were sealed under.
    units: rtdb_unit_store::unit_store::UnitStore,
    domain: String,
    database: Uuid,
    marks: Option<MaskingMarks>,
}

impl EraseLedger {
    pub fn new(
        store: Arc<UnitStore>, units: rtdb_unit_store::unit_store::UnitStore, domain: String, database: Uuid,
        marks: Option<MaskingMarks>,
    ) -> Self {
        Self { store, units, domain, database, marks }
    }

    /// The positions of the database's written entries, ascending.
    pub async fn listed(&self) -> Result<Vec<u64>> {
        listed(self.store.as_ref(), &self.domain, self.database).await
    }

    /// Writes `owed` through `sealing`, a writer under a publication keyring of the database's fork family; a retry
    /// rewrites the same entry, and one a racing writer sealed first stands.
    pub async fn write(&self, sealing: &UnitStore, owed: OwedEntry<'_>) -> Result<()> {
        self.write_with_kept_totals(sealing, owed, BTreeSet::new(), Default::default(), None).await
    }

    /// Seals the applied carry confirmations in the same entry as the erase.
    pub async fn write_with_kept_totals(
        &self, sealing: &UnitStore, owed: OwedEntry<'_>,
        kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
        purged_generations: rtdb_value::unit_digest::PurgedGenerations,
            edep_cover: Option<&EdepCoverStamp>,
    ) -> Result<()> {
        retirement::require_entry(&self.store, &self.domain, self.database, owed.position).await?;
        write_entry(
            sealing, &self.domain, self.database, owed.position, owed.t_e, owed.erase_by, owed.erased, owed.versions, owed.units, owed.anchors,
            owed.resolves, &owed.scope, &owed.shards, owed.inflight, kept_totals, BTreeSet::new(), purged_generations, edep_cover, BTreeMap::new(),
        ).await
    }

    /// Seals scoped evidence and every historical anchor publisher's copy before the common masking mark.
    pub async fn write_with_confirmed_kept_totals(
        &self, sealing: &UnitStore, owed: OwedEntry<'_>,
        confirmed_kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
        purged_generations: rtdb_value::unit_digest::PurgedGenerations,
        edep_cover: Option<&EdepCoverStamp>, publishers: BTreeSet<u32>,
    ) -> Result<()> {
        retirement::require_entry(&self.store, &self.domain, self.database, owed.position).await?;
        let digests: Vec<_> = owed.units.iter().copied().collect::<BTreeSet<_>>().into_iter().collect();
        let pages = DigestPages::new(&self.domain, self.database, owed.position);
        let mut partitions = BTreeMap::new();
        for publisher in publishers {
            let set = pages.for_publisher(publisher).write(sealing, &digests).await?;
            partitions.insert(publisher, set);
        }
        write_entry(
            sealing, &self.domain, self.database, owed.position, owed.t_e, owed.erase_by, owed.erased, owed.versions, owed.units, owed.anchors,
            owed.resolves, &owed.scope, &owed.shards, owed.inflight, BTreeSet::new(), confirmed_kept_totals, purged_generations,
            edep_cover, partitions,
        ).await
    }

    /// Reads the anchor on the issuer's placement at the read mark before opening its historical partition.
    pub async fn scoped_unit_closed<F, Fut>(
        &self, mark: &LedgerMark, trail: &crate::history::ShardPlacement, at: u64,
        anchor: rtdb_value::unit_digest::UnitAnchorKey, read_anchor: F,
    ) -> Result<bool>
    where
        F: FnOnce(crate::history::PlaceOwner, rtdb_value::unit_digest::UnitAnchorKey, u64) -> Fut,
        Fut: std::future::Future<Output = Result<Option<u64>>>,
    {
        let owner = trail.unit_anchor_owner_at(anchor, at)?;
        let Some(position) = read_anchor(owner, anchor, at).await? else { return Ok(false); };
        if position > at {
            return Err(corrupt("The anchor closure lies above its placement read mark"));
        }
        if mark.newest(*self.database.as_bytes()).is_none_or(|through| through < position) {
            return Ok(false);
        }
        let predecessor = position.checked_sub(1).ok_or_else(|| corrupt("A closing entry has no predecessor"))?;
        let publisher = trail.unit_anchor_owner_at(anchor, predecessor)?.shard.0;
        let entry = entry(&self.store, &self.domain, self.database, position).await?;
        if !entry.anchors.contains(&anchor) {
            return Ok(false);
        }
        if !entry.scoped_partitions.contains_key(&publisher) {
            return Err(corrupt("The scoped erase has no entry in its named publisher partition"));
        }
        let current = match &self.marks {
            Some(marks) => Some(marks.record(self.database).await?),
            None => None,
        };
        let publishers = std::iter::once(publisher).chain(entry.scoped_partitions.keys().copied().filter(|&other| other != publisher));
        let Some(published) = publishers.into_iter().find(|&publisher| {
            current.as_ref().is_none_or(|record| record.covers_publisher(publisher, position))
        }) else {
            return Err(corrupt("No publisher mark covers the anchor closure in the captured prefix"));
        };
        DigestPages::new(&self.domain, self.database, position)
            .for_publisher(published).contains(&self.store, entry.scoped_partitions[&published], &anchor.digest().0).await
    }

    /// Stages a bulk closure. Only publishing its keys and raising the masking mark makes it visible.
    pub async fn write_bulk(&self, sealing: &UnitStore, bulk: BulkImport<'_>) -> Result<BulkClosure> {
        retirement::require_entry(&self.store, &self.domain, self.database, bulk.position).await?;
        if bulk.position == 0 || bulk.erase_by <= bulk.t_e
            || bulk.excluded.iter().any(|unit| bulk.digests.binary_search(unit).is_err())
        {
            return Err(corrupt("Invalid bulk closure position, deadline or exclusions"));
        }
        let pages = DigestPages::new(&self.domain, self.database, bulk.position);
        let set = pages.write(sealing, bulk.digests).await?;
        let excluded = if bulk.excluded.is_empty() { None } else { Some(pages.write(sealing, bulk.excluded).await?) };
        let closure = BulkClosure { id: bulk.id, set, excluded };
        let edep_cover = bulk.edep_cover.map(|cover| EdepCoverSection(cover.clone()).encode()).transpose()?;
        let entry = Entry {
            tables: Vec::new(), t_e: bulk.t_e, erase_by: bulk.erase_by,
            scope: bulk.scope.into_iter().map(Uuid::into_bytes).collect(),
            inflight_micros: u64::try_from(bulk.inflight.duration().as_micros()).map_err(corrupt)?,
            units: Vec::new(), anchors: BTreeSet::new(), resolves: Vec::new(),
            shards: bulk.shards.into_iter().map(Uuid::into_bytes).collect(),
            kept_totals: BTreeSet::new(), confirmed_kept_totals: BTreeSet::new(), purged_generations: Default::default(),
            edep_cover: edep_cover.clone(), bulk_closure: Some(closure.clone()), scoped_partitions: BTreeMap::new(),
        };
        let mut bytes = Vec::new();
        ciborium::into_writer(&entry, &mut bytes).map_err(corrupt)?;
        let key = entry_key(&self.domain, self.database, bulk.position)?;
        match put_unit(sealing, key, Bytes::from(bytes)).await {
            Ok(()) => Ok(closure),
            Err(rtdb_blob::error::Error::ConflictingObject(_)) => {
                let prior = written_entry(sealing, &self.domain, self.database, bulk.position).await?;
                if prior.is_some_and(|prior| prior.bulk_closure.as_ref() == Some(&closure) && prior.edep_cover == edep_cover) {
                    Ok(closure)
                } else {
                    Err(corrupt("A different erase already occupies the bulk closure position"))
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Reads one bounded batch of digest cells for per-unit resolution, omitting held exclusions.
    pub async fn bulk_resolution_page(&self, position: u64, page: usize) -> Result<Option<Vec<[u8; 32]>>> {
        let entry = entry(&self.store, &self.domain, self.database, position).await?;
        let bulk = entry.bulk_closure.ok_or_else(|| corrupt("The entry is not a bulk closure"))?;
        let pages = DigestPages::new(&self.domain, self.database, position);
        let Some(mut units) = pages.page(&self.store, bulk.set, page).await? else { return Ok(None) };
        if let Some(excluded) = bulk.excluded {
            pages.exclude(&self.store, excluded, &mut units).await?;
        }
        Ok(Some(units))
    }

    /// Publishes the keys of the entry at `position`, then raises the database's masking mark to it and reads the mark
    /// back: the position the mark now names, at or past `position`. Without masking marks, `position`.
    pub async fn publish_and_mark(&self, position: u64) -> Result<u64> {
        let publishers = publish_entry_keys(&self.units, &self.domain, self.database, position).await?;
        if let Some(marks) = &self.marks {
            marks.advance_partitions(self.database, position, &publishers).await?;
            let recorded = marks.record(self.database).await?;
            return recorded.erase.filter(|&at| at >= position
                && publishers.iter().all(|&publisher| recorded.covers_publisher(publisher, position)))
                .ok_or_else(|| corrupt("The masking mark omitted the published erase or one of its anchor publishers"));
        }
        Ok(position)
    }

    /// Fresh evidence that no ledger of the captured chain has advanced, independent of any ancestor mark lease.
    /// Without masking marks, every ledger is listed again.
    pub fn exact_masking(&self, mark: LedgerMark) -> Arc<dyn crate::exact_mirror::ExactMasking> {
        Arc::new(ExactMaskWitness { ledger: self.clone(), mark })
    }
}

struct ExactMaskWitness {
    ledger: EraseLedger,
    mark: LedgerMark,
}

#[async_trait::async_trait]
impl crate::exact_mirror::ExactMasking for ExactMaskWitness {
    async fn ledgers_unchanged(&self) -> Result<bool> {
        let ledger = &self.ledger;
        if let Some(marks) = &ledger.marks {
            return Ok(!marks.marked_past(&self.mark).await?);
        }
        let chain = self.mark.0.iter().map(|(db, _)| Uuid::from_bytes(*db)).collect::<Vec<_>>();
        Ok(!overtaken(ledger.store.as_ref(), &ledger.domain, &chain, &self.mark).await?)
    }
}

#[derive(Debug, Default)]
struct LedgerCache {
    ledgers: BTreeMap<Uuid, CapturedLedger>,
    current: Option<Arc<LineageErasures>>,
}

#[derive(Debug)]
struct CapturedLedger {
    positions: Vec<u64>,
    retired: Option<u64>,
    masks: LineageErasures,
}

impl CapturedLedger {
    fn newest(&self) -> Option<u64> { self.positions.last().copied().max(self.retired) }
}

/// Passive: one database's reader over its lineage chain's erase ledgers (Pass D §4, N22).
/// Caches each ledger by its newest entry for incremental refreshes bounded by `erase_ledger_bytes`,
/// and re-reads ancestors' masking afresh past a captured [`LedgerMark`] when a read needs remasking.
pub struct ErasureReader {
    store: Arc<UnitStore>,
    domain: String,
    own: Uuid,
    marks: Option<MaskingMarks>,
    cache: std::sync::Mutex<LedgerCache>,
}

impl ErasureReader {
    pub fn new(store: Arc<UnitStore>, domain: String, own: Uuid, marks: Option<MaskingMarks>) -> Self {
        Self { store, domain, own, marks, cache: std::sync::Mutex::new(LedgerCache::default()) }
    }

    /// The erases of the chain as of the last refresh.
    pub fn current(&self) -> Arc<LineageErasures> {
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .current
            .clone()
            .unwrap_or_else(LineageErasures::none)
    }

    /// The newest entry of each ledger of the chain as of the last refresh.
    pub fn mark(&self) -> LedgerMark {
        let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        LedgerMark(cache.ledgers.iter().map(|(db, ledger)| (*db.as_bytes(), ledger.newest())).collect())
    }

    /// [`Self::mark`], once the ledgers have been read at all.
    pub fn read_mark(&self) -> Option<LedgerMark> {
        let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.current.as_ref().map(|_| {
            LedgerMark(cache.ledgers.iter().map(|(db, ledger)| (*db.as_bytes(), ledger.newest())).collect())
        })
    }

    /// Reads the exact subjects of a newly reflected ancestor suffix from the captured committed prefix.
    /// The upper bound must name an entry in that prefix, even if a later refresh has advanced the capture.
    pub async fn inherited_subjects(
        &self, issuer: Uuid, after: Option<u64>, through: u64,
    ) -> Result<Vec<ErasedSubjects>> {
        let positions = {
            let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let ledger = cache.ledgers.get(&issuer).filter(|_| issuer != self.own)
                .ok_or_else(|| corrupt("The inherited erase suffix names an uncaptured ancestor ledger"))?;
            if ledger.retired.is_some_and(|retired| Some(retired) > after) {
                return Err(retirement::erase_retired());
            }
            let end = ledger.positions.binary_search(&through)
                .map_err(|_| corrupt("The inherited erase suffix ends outside the captured ledger prefix"))? + 1;
            let start = ledger.positions[..end].partition_point(|position| Some(*position) <= after);
            ledger.positions[start..end].to_vec()
        };
        let mut suffix = Vec::with_capacity(positions.len());
        for position in positions {
            let (_, entry_subjects) = subjects(self.store.as_ref(), &self.domain, issuer, position).await?;
            suffix.push(entry_subjects);
        }
        Ok(suffix)
    }

    /// Checks known attachment digests at a fresh ledger boundary without reading subject pages or unrelated bulk pages.
    pub async fn closes_any(&self, issuer: Uuid, units: &BTreeSet<[u8; 32]>, limit: u64) -> Result<bool> {
        if units.is_empty() {
            return Ok(false);
        }
        within(units.len(), limit)?;
        let mark = match &self.marks {
            Some(marks) => Some(marks.record(issuer).await?),
            None => None,
        };
        let (retired, positions) = retained_positions(&self.store, &self.domain, issuer).await?;
        let positions = match mark.as_ref().map(|record| record.erase) {
            Some(Some(through)) => committed_prefix(positions, issuer, through.max(retired.unwrap_or(0)), retired)?,
            Some(None) => Vec::new(),
            None => positions,
        };
        for position in positions.into_iter().rev() {
            let entry = entry(&self.store, &self.domain, issuer, position).await?;
            let pages = DigestPages::new(&self.domain, issuer, position);
            let closed = if let Some(bulk) = entry.bulk_closure {
                pages.intersects(&self.store, bulk.set, units).await?
            } else if entry.scoped_partitions.is_empty() {
                entry.units.iter().any(|unit| units.contains(unit))
            } else {
                let (&publisher, &set) = entry.scoped_partitions.iter().find(|&(&publisher, _)| {
                    mark.as_ref().is_none_or(|record| record.covers_publisher(publisher, position))
                }).ok_or_else(|| corrupt("No publisher mark covers the scoped closure in the captured prefix"))?;
                pages.for_publisher(publisher).intersects(&self.store, set, units).await?
            };
            if closed {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Restores every recovery closure beyond the restored masking marks, then admits the
    /// entire lineage prefix through the ordinary ledger reader before the rebuild serves.
    /// This runs under the rebuild's closed admission, after fencing the source writer.
    pub async fn replay_recovery(&self, chain: &[Uuid], limit: u64) -> Result<Arc<LineageErasures>> {
        if self.store.has_recovery_history() {
            let marks = self.marks.as_ref().ok_or_else(|| corrupt("A rebuild requires masking marks"))?;
            for &issuer in chain {
                let retired = retirement::frontier(self.store.as_ref(), &self.domain, issuer).await?.map(|record| record.through);
                let marked = marks.read(issuer).await?.erase.max(retired);
                for position in self.store.recovery_closures_after(issuer, marked).await? {
                    let entry = entry_key(&self.domain, issuer, position)?;
                    let pages = page_prefix(&self.domain, issuer, position)?;
                    self.store.restore_recovery_closure(issuer, position, &entry, &pages).await?;
                    let (restored, subjects) = self::subjects(self.store.as_ref(), &self.domain, issuer, position).await?;
                    let mut verified = LineageErasures::default();
                    restored.read_into(self.store.as_ref(), &self.domain, &mut verified, issuer, position, &subjects, limit).await?;
                    within(verified.subjects(), limit)?;
                    let publishers = restored.scoped_partitions.keys().copied().collect();
                    marks.advance_partitions(issuer, position, &publishers).await?;
                }
            }
        }
        self.refresh(chain, limit, AncestorMarks::Fresh).await
    }

    /// Re-reads the ledgers of `chain`, the database and every database whose erase reaches it, every entry of each
    /// whether it was issued before or after the fork.
    /// Refuses `Overloaded{erase}`, keeping the erasures it last held, once the chain's erased iids cost more than
    /// `limit` bytes.
    /// With masking marks configured, a ledger is listed only once its database's masking mark is past what was last
    /// read of it: `own`'s mark read afresh, each other database's as `ancestors` says.
    pub async fn refresh(&self, chain: &[Uuid], limit: u64, ancestors: AncestorMarks) -> Result<Arc<LineageErasures>> {
        let cached_frontiers: BTreeMap<Uuid, (Option<u64>, Option<u64>)> = {
            let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            cache.ledgers.iter().map(|(db, ledger)| (*db, (ledger.newest(), ledger.retired))).collect()
        };
        let mut masked = BTreeMap::new();
        if let Some(marks) = &self.marks {
            for db in chain {
                let mark = match ancestors {
                    _ if *db == self.own => marks.read(*db).await?,
                    AncestorMarks::Leased => marks.leased(*db).await?,
                    AncestorMarks::Fresh => marks.fresh(*db).await?,
                };
                masked.insert(*db, mark);
            }
        }
        let store = self.store.as_ref();
        let domain = self.domain.as_str();
        let mut read = BTreeMap::new();
        for db in chain {
            let cached = cached_frontiers.get(db).copied();
            let retired = retirement::frontier(store, domain, *db).await?.map(|record| record.through);
            if let Some(mark) = masked.get(db)
                && cached.is_some_and(|(newest, old_retired)| mark.erase.max(retired) <= newest && retired == old_retired)
            {
                continue;
            }
            let (retired, positions) = retained_positions(store, domain, *db).await?;
            let positions = match masked.get(db) {
                Some(MaskingMark { erase: Some(through) }) => committed_prefix(positions, *db, (*through).max(retired.unwrap_or(0)), retired)?,
                Some(_) => Vec::new(),
                None => positions,
            };
            let newest = positions.last().copied().max(retired);
            if cached == Some((newest, retired)) { continue; }
            let mut erased = LineageErasures::default();
            if retired.is_some() {
                erased.close_generations(&retirement::generations(store, domain, *db).await?);
            }
            for &position in &positions {
                let (entry, subjects) = subjects(store, domain, *db, position).await?;
                entry.read_into(store, domain, &mut erased, *db, position, &subjects, limit).await?;
                within(erased.subjects(), limit)?;
            }
            read.insert(*db, CapturedLedger { positions, retired, masks: erased });
        }
        // Nothing changes until every ledger is read and the whole fits, so that `mark` never names an entry whose
        // erases `current` does not hold.
        let mut cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        read.retain(|db, ledger| cache.ledgers.get(db).is_none_or(|current| {
            ledger.retired >= current.retired && ledger.newest() >= current.newest()
                && (ledger.newest(), ledger.retired) != (current.newest(), current.retired)
        }));
        let dropped = cache.ledgers.keys().any(|db| !chain.contains(db));
        if let Some(current) = &cache.current && read.is_empty() && !dropped {
            return Ok(Arc::clone(current));
        }
        let held = |db: &Uuid| read.get(db).or_else(|| cache.ledgers.get(db)).map(|ledger| ledger.masks.subjects()).unwrap_or(0);
        within(chain.iter().map(held).sum(), limit)?;
        cache.ledgers.retain(|db, _| chain.contains(db));
        cache.ledgers.extend(read);
        let mut merged = LineageErasures::default();
        for (db, ledger) in &cache.ledgers {
            if *db == self.own {
                merged.extend(&ledger.masks);
                merged.read_own_through(ledger.newest());
            } else {
                merged.extend_inherited(&ledger.masks);
                merged.read_through(*db.as_bytes(), ledger.newest());
            }
        }
        let merged = Arc::new(merged);
        cache.current = Some(Arc::clone(&merged));
        Ok(merged)
    }

    /// Re-reads each ancestor's masking mark once afresh past `ledgers` and returns updated lineage erasures if any
    /// ancestor moved. Returns `Ok(None)` when no masking marks are configured or no ancestor moved.
    pub async fn remasked(
        &self, ledgers: &LedgerMark, current: &LineageErasures, limit: u64,
    ) -> Result<Option<Arc<LineageErasures>>> {
        let Some(marks) = &self.marks else { return Ok(None); };
        let domain = marks.domain.as_str();
        let store = self.store.as_ref();
        let mut delta = LineageErasures::default();
        let mut moved = false;
        for (db, newest) in &ledgers.0 {
            let db = Uuid::from_bytes(*db);
            if db == self.own { continue; }
            let mark = marks.fresh(db).await?;
            let (retired, positions) = retained_positions(store, domain, db).await?;
            if retired > *newest {
                return Err(retirement::erase_retired());
            }
            if mark.erase > *newest {
                moved = true;
                let through = mark.erase.unwrap_or_default();
                for position in committed_prefix(positions, db, through, retired)?.into_iter().filter(|position| Some(*position) > *newest) {
                    let (entry, subjects) = subjects(store, domain, db, position).await?;
                    entry.read_into(store, domain, &mut delta, db, position, &subjects, limit).await?;
                    within(delta.subjects(), limit)?;
                }
            }
        }
        if !moved { return Ok(None); }
        let mut remasked = current.clone();
        remasked.extend_inherited(&delta);
        Ok(Some(Arc::new(remasked)))
    }
}

/// The newest entry of each ledger of `chain` now.
pub async fn mark(store: &UnitStore, domain: &str, chain: &[Uuid]) -> Result<LedgerMark> {
    let mut mark = Vec::with_capacity(chain.len());
    for db in chain {
        let (retired, positions) = retained_positions(store, domain, *db).await?;
        mark.push((*db.as_bytes(), positions.last().copied().max(retired)));
    }
    mark.sort_unstable();
    Ok(LedgerMark(mark))
}

/// Whether some ledger of `chain` holds an entry newer than `planned` records.
pub async fn overtaken(store: &UnitStore, domain: &str, chain: &[Uuid], planned: &LedgerMark) -> Result<bool> {
    for db in chain {
        let retired = retirement::frontier(store, domain, *db).await?.map(|record| record.through);
        if retired > planned.newest(*db.as_bytes()) {
            return Err(retirement::erase_retired());
        }
    }
    let current = mark(store, domain, chain).await?;
    Ok(admit_publication(planned, &current) == PublicationAdmission::Overtaken)
}

/// The erases of every ledger of `chain`, read whole: what a job built against them applies.
/// Refuses `Overloaded{erase}` once they cost more than `limit` bytes.
pub async fn chain_erasures(store: &UnitStore, domain: &str, chain: &[Uuid], mark: &LedgerMark, limit: u64) -> Result<LineageErasures> {
    let mut erased = LineageErasures::default();
    for (index, db) in chain.iter().enumerate() {
        let through = mark.newest(*db.as_bytes());
        let (retired, positions) = retained_positions(store, domain, *db).await?;
        if retired > through {
            return Err(retirement::erase_retired());
        }
        if retired.is_some() {
            erased.close_generations(&retirement::generations(store, domain, *db).await?);
        }
        if index == 0 {
            erased.read_own_through(through);
        } else {
            erased.read_through(*db.as_bytes(), through);
        }
        for position in positions {
            if through.is_none_or(|through| position > through) { continue; }
            let (entry, subjects) = subjects(store, domain, *db, position).await?;
            let mut read = LineageErasures::default();
            entry.read_into(store, domain, &mut read, *db, position, &subjects, limit).await?;
            if index == 0 { erased.extend(&read); } else { erased.extend_inherited(&read); }
            within(erased.subjects(), limit)?;
        }
    }
    Ok(erased)
}

#[cfg(test)]
mod tests {
    fn cover(version: u64) -> EdepCoverStamp {
        use rtdb_history::edep::{EdepEntry, SurvivorPrefix};
        EdepCoverStamp::from_client(0, &[EdepEntry { prefix: SurvivorPrefix::ROOT, version }], None).unwrap()
    }

    #[test]
    fn a_family_mask_digest_binds_each_exact_generation_and_subject_coordinate() {
        let issuer = Uuid::from_bytes([1; 16]);
        let table = TableRef::new("sys", "held");
        let iid = Iid([2; 16]);
        let mark = EraseMark { time: Timestamp(10), version: 3, ordinal: 1 };
        let mut subjects = ErasedSubjects {
            t_e: Timestamp(20), version: 4, tables: BTreeMap::new(),
            versions: [(table.clone(), [(iid, [mark].into())].into())].into(),
        };
        let a = rtdb_value::unit_digest::GenerationUnit { protection: [8; 32], generation: 1 };
        let b = rtdb_value::unit_digest::GenerationUnit { protection: [9; 32], generation: 1 };
        let next = rtdb_value::unit_digest::GenerationUnit { generation: 2, ..b };
        let digest = |unit: rtdb_value::unit_digest::GenerationUnit| rtdb_value::unit_digest::UnitDigest::of(&unit.to_unit()).0;
        let bound = family_mask_digest(issuer, &[digest(a), digest(b)], &subjects);
        assert_eq!(bound, family_mask_digest(issuer, &[digest(b), digest(a)], &subjects));
        assert_ne!(bound, family_mask_digest(issuer, &[digest(a), digest(next)], &subjects));
        subjects.versions.get_mut(&table).unwrap().insert(iid, [EraseMark { ordinal: 2, ..mark }].into());
        assert_ne!(bound, family_mask_digest(issuer, &[digest(a), digest(b)], &subjects));
    }

    use super::*;

    #[tokio::test]
    async fn an_entry_records_each_subjects_erase_ordinal_and_one_whose_page_records_none_is_refused() {
        let store = rtdb_unit_store::memory::writer();
        let (docs, issuer) = (TableRef::new("public", "docs"), Uuid::from_u128(1));
        let erased = [(docs.clone(), Iid([1; 16]), 3), (docs.clone(), Iid([2; 16]), 0), (docs.clone(), Iid([1; 16]), 5)];
        write(store.as_ref(), "test", issuer, 7, Timestamp(10), Timestamp(20), &erased, &[], &[], &[], &[issuer], None, EraseInflight::default())
            .await.unwrap();
        let (_, recorded) = subjects(store.as_ref(), "test", issuer, 7).await.unwrap();
        assert_eq!(recorded.of(&docs), Some(&BTreeMap::from([(Iid([1; 16]), 5), (Iid([2; 16]), 0)])),
            "a subject its transaction erased twice keeps the later erase's ordinal");

        #[derive(Serialize)]
        struct Unordered {
            iids: Vec<[u8; 16]>,
        }
        let mut page = Vec::new();
        ciborium::into_writer(&Unordered { iids: vec![[1; 16]] }, &mut page).unwrap();
        put_unit(store.as_ref(), page_key("test", issuer, 8, 0, 0).unwrap(), Bytes::from(page)).await.unwrap();
        let entry = Entry {
            tables: vec![(docs, 1)], t_e: Timestamp(30), erase_by: Timestamp(40), scope: vec![*issuer.as_bytes()],
            inflight_micros: 3_600_000_000, units: Vec::new(), anchors: Default::default(), resolves: Vec::new(),
            shards: Vec::new(),
            kept_totals: BTreeSet::new(),
            confirmed_kept_totals: BTreeSet::new(), purged_generations: Default::default(),
            edep_cover: None, bulk_closure: None, scoped_partitions: BTreeMap::new(),
        };
        let mut bytes = Vec::new();
        ciborium::into_writer(&entry, &mut bytes).unwrap();
        put_unit(store.as_ref(), entry_key("test", issuer, 8).unwrap(), Bytes::from(bytes)).await.unwrap();
        assert_eq!(subjects(store.as_ref(), "test", issuer, 8).await.unwrap_err().code.name, "rtdb.multi/erase-ledger",
            "a page written before its subjects carried their ordinals is refused");
    }

    /// The provider leaf under a unit store opened at the storage root, planting and observing units past their
    /// sealing.
    struct Raw(Arc<rtdb_blob::memory::MemoryBlobStore>);

    impl Raw {
        fn at(key: &ObjectKey) -> ObjectKey { ObjectKey::new(rtdb_blob::UNIT_SPACE_PREFIX).unwrap().join(key).unwrap() }

        async fn read(&self, key: &ObjectKey) -> Bytes {
            use rtdb_blob::BlobStore as _;
            self.0.read(&Self::at(key), None, &rtdb_blob::ReadContext::foreground()).await.unwrap()
        }

        async fn plant(&self, key: &ObjectKey, bytes: Bytes) {
            use rtdb_blob::BlobStore as _;
            assert!(matches!(self.0.create(&Self::at(key), bytes).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
        }

        async fn remove(&self, key: &ObjectKey) {
            use rtdb_blob::BlobStore as _;
            let at = Self::at(key);
            let (_, tag) = self.0.get_tagged(&at, &rtdb_blob::ReadContext::foreground()).await.unwrap().expect("the unit is stored");
            assert!(self.0.delete_tagged(&at, &tag).await.unwrap());
        }
    }

    async fn sealed_store() -> (Raw, Arc<rtdb_unit_store::unit_store::UnitStore>) {
        let blob = rtdb_blob::memory::MemoryBlobStore::new("ns-erase-ledger");
        let (opened, _) = blob.open_with_retirement(&rtdb_blob::StorageRoot::root()).unwrap();
        let keyrings = rtdb_keys::memory::memory_keyrings(Arc::new(rtdb_keys::memory::ManualLeaseClock::default())).await.unwrap();
        let (units, _) = rtdb_unit_store::unit_store::UnitStore::open_provider(opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
        (Raw(blob), Arc::new(units))
    }

    async fn sealing_handle(
        units: &Arc<rtdb_unit_store::unit_store::UnitStore>,
        issuer: Uuid,
    ) -> (Arc<rtdb_unit_store::keyrings::PublicationKeys>, Arc<UnitStore>) {
        let lineage = rtdb_keys::names::LineageId(*issuer.as_bytes());
        let keys = Arc::new(rtdb_unit_store::keyrings::PublicationKeys::new(Arc::clone(units.keys()), lineage));
        let uploads = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(units) as Arc<UnitStore>, issuer, 0);
        let sealing = units.sealing(Arc::clone(&keys), uploads);
        (keys, sealing)
    }

    #[tokio::test]
    async fn a_bulk_closure_admits_every_page_and_keeps_held_units_masked() {
        let (_raw, units) = sealed_store().await;
        let (issuer, member) = (Uuid::from_u128(110), Uuid::from_u128(111));
        let (_, sealing) = sealing_handle(&units, issuer).await;
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let ledger = EraseLedger::new(Arc::clone(&units), units.as_ref().clone(), "test".into(), issuer, Some(marks.clone()));
        let read = ErasureReader::new(Arc::clone(&units), "test".into(), member, Some(marks));
        let digests: Vec<[u8; 32]> = (0..4098_u64).map(|number| {
            let mut digest = [0; 32];
            digest[..8].copy_from_slice(&number.to_be_bytes());
            digest
        }).collect();
        let held = [digests[2], digests[4096]];
        let position = 9;
        let limit = 8192 * SUBJECT_BYTES;
        let path = [member, issuer];
        let closure = ledger.write_bulk(sealing.as_ref(), BulkImport {
            position, id: [4; 32], t_e: Timestamp(60), erase_by: Timestamp(95),
            scope: path.to_vec(), shards: Vec::new(), inflight: EraseInflight::DEFAULT,
            digests: &digests, excluded: &held, edep_cover: Some(&cover(12)),
        }).await.unwrap();
        let before = read.refresh(&path, limit, AncestorMarks::Fresh).await.unwrap();
        assert!(!before.closes(&held[0]));

        assert_eq!(ledger.publish_and_mark(position).await.unwrap(), position);
        let after = read.refresh(&path, limit, AncestorMarks::Fresh).await.unwrap();
        assert!(digests.iter().all(|unit| after.closes(unit)));
        assert!(!after.closes(&[255; 32]));
        assert!(!after.closes_on_member(&held[0]));
        assert!(after.inherited_unit_masks_advanced_since(&before));
        assert_eq!(EdepCoverStamp::join_all(after.admitted_edep_covers()).unwrap(), Some(cover(12)));
        assert_eq!(ledger.bulk_resolution_page(position, 0).await.unwrap().unwrap().len(), 4095);
        assert_eq!(ledger.bulk_resolution_page(position, 1).await.unwrap(), Some(vec![digests[4097]]));
        assert_eq!(ledger.bulk_resolution_page(position, 2).await.unwrap(), None);
        let standing = entry(units.as_ref(), "test", issuer, position).await.unwrap();
        assert_eq!(standing.bulk_closure, Some(closure));
        assert!(standing.units.is_empty());
        assert!(standing.ordinary_purge_units().is_none());
    }

    #[tokio::test]
    async fn a_unit_marker_check_only_opens_bulk_pages_that_can_hold_its_units() {
        let (raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(112);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
        let ledger = EraseLedger::new(Arc::clone(&units), units.as_ref().clone(), "test".into(), issuer, Some(marks.clone()));
        let reader = ErasureReader::new(Arc::clone(&units), "test".into(), issuer, Some(marks));
        let digests: Vec<[u8; 32]> = (0..4097_u64).map(|number| {
            let mut digest = [0; 32];
            digest[..8].copy_from_slice(&number.to_be_bytes());
            digest
        }).collect();
        let held = [digests[2]];
        let position = 9;
        let closure = ledger.write_bulk(sealing.as_ref(), BulkImport {
            position, id: [4; 32], t_e: Timestamp(60), erase_by: Timestamp(95),
            scope: vec![issuer], shards: Vec::new(), inflight: EraseInflight::DEFAULT,
            digests: &digests, excluded: &held, edep_cover: None,
        }).await.unwrap();
        keys.publish().await.unwrap();
        let candidate = BTreeSet::from([held[0]]);
        assert!(!reader.closes_any(issuer, &candidate, SUBJECT_BYTES).await.unwrap());

        ledger.publish_and_mark(position).await.unwrap();
        let pages = DigestPages::new("test", issuer, position);
        let last = pages.keys(&units, closure.set).await.unwrap().pop().unwrap();
        raw.remove(&last).await;
        assert!(reader.closes_any(issuer, &candidate, SUBJECT_BYTES).await.unwrap());
        assert!(!reader.closes_any(issuer, &BTreeSet::from([[255; 32]]), SUBJECT_BYTES).await.unwrap());
        assert!(reader.closes_any(issuer, &BTreeSet::from([digests[4096]]), SUBJECT_BYTES).await.is_err());
    }

    #[tokio::test]
    async fn a_racing_entry_write_adopts_the_entry_sealed_first() {
        let (_raw, units) = sealed_store().await;
        let (issuer, forked) = (Uuid::from_u128(40), Uuid::from_u128(41));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let erased = [(TableRef::new("public", "docs"), Iid([1; 16]), 0)];
        let first = EraseInflight::DEFAULT;
        let racing = EraseInflight::recorded(Duration::from_secs(2 * 60 * 60)).unwrap();
        write(sealing.as_ref(), "test", issuer, 5, Timestamp(50), Timestamp(90), &erased, &[], &[], &[], &[issuer], None, first)
            .await.unwrap();
        keys.publish().await.unwrap();
        write(sealing.as_ref(), "test", issuer, 5, Timestamp(50), Timestamp(90), &erased, &[], &[], &[], &[issuer, forked], None, racing)
            .await.unwrap();

        let standing = entry(units.as_ref(), "test", issuer, 5).await.unwrap();
        assert_eq!(standing.scope(), vec![issuer]);
        assert_eq!(standing.inflight().unwrap(), first);
        assert_eq!((standing.t_e, standing.erase_by), (Timestamp(50), Timestamp(90)));
    }

    #[tokio::test]
    async fn the_one_ledger_writer_writes_the_owed_entry_and_publishes_it_before_naming_it() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(50);
        let (_, sealing) = sealing_handle(&units, issuer).await;
        let ledger = EraseLedger::new(Arc::clone(&units) as Arc<UnitStore>, units.as_ref().clone(), "test".into(), issuer, None);
        let erased = [(TableRef::new("public", "docs"), Iid([3; 16]), 2)];
        let shard_database = Uuid::from_u128(51);
        ledger.write(sealing.as_ref(), OwedEntry {
            position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &erased, versions: &[], units: &[[9; 32], [9; 32]], anchors: Default::default(), resolves: &[],
            scope: vec![issuer], shards: vec![shard_database, shard_database], inflight: EraseInflight::DEFAULT,
        }).await.unwrap();
        assert_eq!(ledger.publish_and_mark(9).await.unwrap(), 9, "without masking marks the published position is named");
        assert_eq!(ledger.listed().await.unwrap(), vec![9]);
        let (standing, subjects) = super::subjects(units.as_ref(), "test", issuer, 9).await.unwrap();
        assert_eq!((standing.t_e, standing.erase_by, standing.scope()), (Timestamp(60), Timestamp(95), vec![issuer]));
        assert_eq!(subjects.of(&TableRef::new("public", "docs")), Some(&BTreeMap::from([(Iid([3; 16]), 2)])));
        assert_eq!(standing.units, vec![[9; 32]], "the entry names each closed unit once, by digest");
        assert_eq!(standing.shards(), vec![shard_database], "the entry names each shard stream's database once");
        assert!(standing.confirmed_kept_totals.is_empty());
    }

    #[tokio::test]
    async fn scoped_erase_kept_totals_round_trip_under_the_confirming_owner() {
        let (_raw, units) = sealed_store().await;
        let (issuer, participant, unrelated) = (Uuid::from_u128(50), Uuid::from_u128(51), Uuid::from_u128(52));
        let (_, sealing) = sealing_handle(&units, issuer).await;
        let ledger = EraseLedger::new(Arc::clone(&units), units.as_ref().clone(), "test".into(), issuer, None);
        let confirmation = rtdb_index::kept_total::KeptTotalIdentity {
            database: *participant.as_bytes(), table: TableRef::new("public", "t"),
            index: "total".into(), generation: 1, projection: [3; 32],
        };
        ledger.write_with_confirmed_kept_totals(sealing.as_ref(), OwedEntry {
            position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &[], versions: &[],
            units: &[[9; 32]], anchors: Default::default(), resolves: &[], scope: vec![issuer], shards: vec![participant, unrelated],
            inflight: EraseInflight::DEFAULT,
        }, BTreeSet::from([confirmation.clone()]), Default::default(), Some(&cover(12)), BTreeSet::from([1, 2])).await.unwrap();
        ledger.publish_and_mark(9).await.unwrap();
        let standing = entry(units.as_ref(), "test", issuer, 9).await.unwrap();
        assert!(standing.kept_totals.is_empty());
        assert_eq!(standing.edep_cover, Some(EdepCoverSection(cover(12)).encode().unwrap()));
        assert_eq!(standing.ordinary_purge_units(), Some([[9; 32]].as_slice()));
        assert_eq!(standing.receipt_kept_totals().cloned().collect::<Vec<_>>(), vec![confirmation]);
    }

    #[tokio::test]
    async fn a_closed_anchor_reads_its_historical_partition_at_the_captured_mark() {
        use crate::history::{PlaceOwner, PlacedRange, ShardPlacement, UnitAnchor};
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
        use rtdb_value::unit_digest::{UnitAnchorKey, UnitDigest};

        let (raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(65);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
        let ledger = EraseLedger::new(Arc::clone(&units), units.as_ref().clone(), "test".into(), issuer, Some(marks.clone()));
        let key = UnitAnchorKey::from_parts(12, UnitDigest([3; 32]));
        let place = |shard, epoch| ShardRecord::Place {
            places: vec![PlaceRange::of_cells(10, 30)], shard, epoch, seat: None,
        };
        let before = ShardPlacement::default().fold_record(&place(ShardId(1), 1), 5).unwrap();
        let trail = before.fold_record(&place(ShardId::HOME, 0), 11).unwrap();
        let row = UnitAnchor { closed: Some(9), ..Default::default() };
        let giver = before.with_anchors(BTreeMap::from([(key, row)]));
        let receiver = trail.with_carried_scopes(&giver.moved_scopes(&[PlacedRange::of_cells(10, 30)]));

        ledger.write_with_confirmed_kept_totals(sealing.as_ref(), OwedEntry {
            position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &[], versions: &[],
            units: &[[3; 32], [4; 32]], anchors: BTreeSet::from([key]), resolves: &[], scope: vec![issuer],
            shards: Vec::new(), inflight: EraseInflight::DEFAULT,
        }, BTreeSet::new(), Default::default(), None, BTreeSet::from([1, 2])).await.unwrap();
        let captured = |through| LedgerMark(vec![(*issuer.as_bytes(), Some(through))]);
        let open = |owner: PlaceOwner, anchor, at| {
            assert_eq!((owner.shard, owner.epoch, anchor, at), (ShardId(1), Some(1), key, 8));
            std::future::ready(Ok(None))
        };
        assert!(!ledger.scoped_unit_closed(&captured(8), &trail, 8, key, open).await.unwrap());
        keys.publish().await.unwrap();
        ledger.publish_and_mark(9).await.unwrap();
        let reader = ErasureReader::new(Arc::clone(&units), "test".into(), issuer, Some(marks.clone()));
        let mark = marks.record(issuer).await.unwrap();
        assert!(mark.covers_publisher(1, 9) && mark.covers_publisher(2, 9));
        assert!(!mark.covers_publisher(0, 9));

        let standing = entry(units.as_ref(), "test", issuer, 9).await.unwrap();
        let pages = DigestPages::new("test", issuer, 9);
        let other = pages.for_publisher(2);
        let object = other.keys(units.as_ref(), standing.scoped_partitions[&2]).await.unwrap().pop().unwrap();
        raw.remove(&object).await;
        let moved = |owner: PlaceOwner, anchor, at| {
            assert_eq!((owner.shard, owner.epoch, anchor, at), (ShardId::HOME, None, key, 11));
            std::future::ready(Ok(receiver.unit_scopes().anchor(&anchor).and_then(|row| row.closed)))
        };
        assert!(ledger.scoped_unit_closed(&captured(9), &trail, 11, key, moved).await.unwrap());
        assert!(reader.closes_any(issuer, &BTreeSet::from([[4; 32]]), SUBJECT_BYTES).await.unwrap());
        assert!(!reader.closes_any(issuer, &BTreeSet::from([[5; 32]]), SUBJECT_BYTES).await.unwrap());
        assert_eq!(trail.unit_anchor_owner_at(key, 11).unwrap().shard, ShardId::HOME);

        let selected = pages.for_publisher(1).keys(&units, standing.scoped_partitions[&1]).await.unwrap().pop().unwrap();
        raw.remove(&selected).await;
        assert!(reader.closes_any(issuer, &BTreeSet::from([[4; 32]]), SUBJECT_BYTES).await.is_err());
    }

    #[tokio::test]
    async fn unlogged_punctures_rejects_a_plaintext_plant_at_the_asking_databases_sibling() {
        let (raw, units) = sealed_store().await;
        let (issuer, asking) = (Uuid::from_u128(10), Uuid::from_u128(11));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        record_punctured(sealing.as_ref(), "test", issuer, 7).await.unwrap();
        keys.publish().await.unwrap();

        let sibling = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer), 7u64, asking.simple())).unwrap();
        raw.plant(&sibling, Bytes::new()).await;

        let err = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap_err();
        assert!(matches!(err.code.name, "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{err:?}");
    }

    #[tokio::test]
    async fn unlogged_punctures_rejects_a_sealed_unit_copied_from_another_sibling_name() {
        let (raw, units) = sealed_store().await;
        let (issuer, other, asking) = (Uuid::from_u128(20), Uuid::from_u128(21), Uuid::from_u128(22));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        record_punctured(sealing.as_ref(), "test", issuer, 9).await.unwrap();
        record_logged_puncture(sealing.as_ref(), "test", issuer, 9, other).await.unwrap();
        keys.publish().await.unwrap();

        let src = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer), 9u64, other.simple())).unwrap();
        let dst = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer), 9u64, asking.simple())).unwrap();
        let ciphertext = raw.read(&src).await;
        raw.plant(&dst, ciphertext).await;

        let err = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap_err();
        assert!(matches!(err.code.name, "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{err:?}");
    }

    #[tokio::test]
    async fn unlogged_punctures_passes_over_another_databases_sibling_unopened() {
        let (raw, units) = sealed_store().await;
        let (issuer, other, asking) = (Uuid::from_u128(30), Uuid::from_u128(31), Uuid::from_u128(32));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        record_punctured(sealing.as_ref(), "test", issuer, 12).await.unwrap();
        keys.publish().await.unwrap();

        let other_sibling = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer), 12u64, other.simple())).unwrap();
        raw.plant(&other_sibling, Bytes::from_static(b"unopenable plant for another db")).await;

        let unlogged = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap();
        assert_eq!(unlogged.iter().collect::<Vec<_>>(), vec![12]);
    }

    #[tokio::test]
    async fn unlogged_punctures_omits_a_deleted_base_without_error() {
        let (raw, units) = sealed_store().await;
        let (issuer, asking) = (Uuid::from_u128(40), Uuid::from_u128(41));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        record_punctured(sealing.as_ref(), "test", issuer, 15).await.unwrap();
        keys.publish().await.unwrap();

        let base = ObjectKey::new(format!("{}/{:016x}", punctured_prefix("test", issuer), 15u64)).unwrap();
        raw.remove(&base).await;

        let unlogged = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap();
        assert!(unlogged.is_empty());
    }

    #[tokio::test]
    async fn unlogged_punctures_aborts_on_malformed_or_extra_segment_keys() {
        let (raw, units) = sealed_store().await;
        let (issuer, asking) = (Uuid::from_u128(50), Uuid::from_u128(51));
        let extra = ObjectKey::new(format!("{}/{:016x}/{}/extra", punctured_prefix("test", issuer), 1u64, asking.simple())).unwrap();
        raw.plant(&extra, Bytes::new()).await;

        let err = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap_err();
        assert_eq!(err.code.name, "rtdb.multi/erase-ledger");
    }

    #[tokio::test]
    async fn erasure_reader_refreshes_incrementally_and_remasks_moved_ancestors() {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let (parent, child) = (Uuid::from_u128(60), Uuid::from_u128(61));
        let docs = TableRef::new("public", "docs");
        let first = Iid([1; 16]);
        let second = Iid([2; 16]);
        write(store.as_ref(), "test", parent, 1, Timestamp(10), Timestamp(20), &[(docs.clone(), first, 0)], &[], &[], &[], &[parent, child], None, EraseInflight::default())
            .await.unwrap();
        marks.advance(parent, MaskingMark { erase: Some(1) }).await.unwrap();

        let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), child, Some(marks.clone()));
        let erasures = reader.refresh(&[child, parent], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await.unwrap();
        let captured = reader.read_mark().unwrap();
        assert!(erasures.erases(&docs, first, Timestamp(10), 0, 0));
        assert!(!erasures.erases(&docs, second, Timestamp(15), 0, 0));
        assert!(reader.remasked(&captured, &erasures, 1024 * SUBJECT_BYTES).await.unwrap().is_none());

        write(store.as_ref(), "test", parent, 2, Timestamp(15), Timestamp(25), &[(docs.clone(), second, 0)], &[], &[], &[], &[parent, child], None, EraseInflight::default())
            .await.unwrap();
        marks.advance(parent, MaskingMark { erase: Some(2) }).await.unwrap();

        let remasked = reader.remasked(&captured, &erasures, 1024 * SUBJECT_BYTES).await.unwrap().unwrap();
        assert!(remasked.erases(&docs, first, Timestamp(10), 0, 0));
        assert!(remasked.erases(&docs, second, Timestamp(15), 0, 0));
    }

    #[tokio::test]
    async fn exact_mirror_masking_observes_an_ancestor_commit_during_a_mark_lease() {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let (root, fork) = (Uuid::from_u128(20), Uuid::from_u128(21));
        let ledger = EraseLedger::new(Arc::clone(&store), (*store).clone(), "test".into(), fork, Some(marks.clone()));
        let captured = LedgerMark(vec![(root.into_bytes(), None), (fork.into_bytes(), None)]);
        let masking = ledger.exact_masking(captured);
        assert_eq!(marks.leased(root).await.unwrap().erase, None);
        assert!(masking.ledgers_unchanged().await.unwrap());

        write(store.as_ref(), "test", root, 3, Timestamp(10), Timestamp(20), &[], &[], &[[1; 32]], &[], &[root, fork], None, EraseInflight::default())
            .await.unwrap();
        assert!(masking.ledgers_unchanged().await.unwrap());
        marks.advance(root, MaskingMark { erase: Some(3) }).await.unwrap();

        assert_eq!(marks.leased(root).await.unwrap().erase, None);
        assert!(!masking.ledgers_unchanged().await.unwrap());
    }

    #[tokio::test]
    async fn a_purge_selects_only_the_committed_prefix_and_retries_a_prepared_suffix() {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let issuer = Uuid::from_u128(40);
        for position in [3, 5] {
            write(store.as_ref(), "test", issuer, position, Timestamp(10), Timestamp(20), &[], &[], &[[1; 32]], &[], &[issuer], None, EraseInflight::default())
                .await.unwrap();
        }
        assert_eq!(marks.purge_positions(store.as_ref(), issuer).await.unwrap(), (Vec::new(), true));
        marks.advance(issuer, MaskingMark { erase: Some(3) }).await.unwrap();
        assert_eq!(marks.purge_positions(store.as_ref(), issuer).await.unwrap(), (vec![3], true));
        marks.advance(issuer, MaskingMark { erase: Some(5) }).await.unwrap();
        assert_eq!(marks.purge_positions(store.as_ref(), issuer).await.unwrap(), (vec![3, 5], false));
        marks.advance(issuer, MaskingMark { erase: Some(7) }).await.unwrap();
        assert!(marks.purge_positions(store.as_ref(), issuer).await.is_err());
    }

    #[tokio::test]
    async fn erase_status_entries_are_visible_only_through_the_live_mark() {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let (issuer, member) = (Uuid::from_u128(42), Uuid::from_u128(43));
        for (database, position, resolves) in [(issuer, 3, Vec::new()), (member, 5, vec![(issuer.into_bytes(), 3)])] {
            write(store.as_ref(), "test", database, position, Timestamp(10), Timestamp(20), &[], &[], &[[1; 32]],
                &resolves, &[issuer, member], None, EraseInflight::default()).await.unwrap();
            assert!(marks.committed_entry(store.as_ref(), database, position).await.unwrap().is_none());
            assert_eq!(marks.leased(database).await.unwrap().erase, None);
            marks.advance(database, MaskingMark { erase: Some(position) }).await.unwrap();
            let committed = marks.committed_entry(store.as_ref(), database, position).await.unwrap().unwrap();
            assert_eq!(committed.resolves, resolves);
            assert_eq!(committed.erase_by, Timestamp(20));
            assert!(marks.committed_entry(store.as_ref(), database, position - 1).await.unwrap().is_none());
        }
        marks.advance(issuer, MaskingMark { erase: Some(7) }).await.unwrap();
        assert!(marks.committed_entry(store.as_ref(), issuer, 7).await.is_err());
        assert!(marks.committed_entry(store.as_ref(), issuer, 3).await.unwrap().is_some());
    }

    /// The fork family's closure: a unit the root's erase by unit closed is closed for a fork taken before the erase, a
    /// fork taken after it and a restore-chain incarnation alike, each reading the root's ledger; an unrelated unit is
    /// closed for none.
    #[tokio::test]
    async fn every_reader_of_the_roots_ledger_holds_its_closed_units_whenever_it_was_forked() {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let (root, before, after, restored) = (Uuid::from_u128(70), Uuid::from_u128(71), Uuid::from_u128(72), Uuid::from_u128(73));
        let (gone, kept) = ([0xaa; 32], [0xbb; 32]);
        let early = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), before, Some(marks.clone()));
        assert!(!early.refresh(&[before, root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await.unwrap().closes(&gone));

        write(store.as_ref(), "test", root, 4, Timestamp(40), Timestamp(80), &[], &[], &[gone], &[], &[root, before], None, EraseInflight::default())
            .await.unwrap();
        marks.advance(root, MaskingMark { erase: Some(4) }).await.unwrap();

        let forked_before = early.refresh(&[before, root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await.unwrap();
        assert!(forked_before.closes(&gone), "a fork taken before the erase learns the closure from the root's entry");
        assert!(!forked_before.closes(&kept));
        let late = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), after, Some(marks.clone()));
        assert!(late.refresh(&[after, root], 1024 * SUBJECT_BYTES, AncestorMarks::Leased).await.unwrap().closes(&gone));
        let incarnation = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), restored, Some(marks.clone()));
        let chain = incarnation.refresh(&[restored, root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await.unwrap();
        assert!(chain.closes(&gone), "a restore-chain incarnation reads the lost id's ledger");
        assert!(!chain.closes(&kept));
        let own = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), root, Some(marks.clone()));
        assert!(own.refresh(&[root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await.unwrap().closes(&gone));
        let planned = mark(store.as_ref(), "test", &[root]).await.unwrap();
        assert!(chain_erasures(store.as_ref(), "test", &[root], &planned, 1024 * SUBJECT_BYTES).await.unwrap().closes(&gone));
    }

    /// The order an erase acknowledgement follows: entry, then masking mark, then the acknowledgement. Before the mark
    /// is raised, a family member reading its marks afresh may still accept the unit, and the erase is not acknowledged:
    /// a crash there leaves the entry owed, and the restarted writer raises the mark before it acknowledges or opens
    /// writes. Once the mark is raised, every fresh read holds the closure.
    #[tokio::test]
    async fn a_family_member_holds_the_closure_from_the_mark_raise_that_precedes_the_acknowledgement() {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let (root, fork) = (Uuid::from_u128(80), Uuid::from_u128(81));
        let gone = [0xcc; 32];
        let member = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), fork, Some(marks.clone()));
        member.refresh(&[fork, root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await.unwrap();

        let recorded = EraseInflight::recorded(Duration::from_secs(60 * 60)).unwrap();
        let deadline = recorded.deadline(Timestamp(60));
        let captured = member.mark();
        write(store.as_ref(), "test", root, 6, Timestamp(60), Timestamp(90), &[], &[], &[gone], &[], &[root, fork], None, recorded)
            .await.unwrap();
        let unraised = member.refresh(&[fork, root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await.unwrap();
        assert!(!unraised.closes(&gone), "the entry alone, its mark unraised, is not yet the family's closure");

        marks.advance(root, MaskingMark { erase: Some(6) }).await.unwrap();
        let remasked = member.remasked(&captured, &unraised, 1024 * SUBJECT_BYTES).await.unwrap().unwrap();
        let raised = member.refresh(&[fork, root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await.unwrap();
        assert!(raised.closes(&gone), "once the mark is raised, ahead of the acknowledgement, the member refuses the unit");
        let unrecorded = |_| panic!("the erase's entry supplies the in-flight deadline");
        assert_eq!(unraised.earliest_unheld_deadline(&unraised, unrecorded), None);
        assert_eq!(raised.earliest_unheld_deadline(&unraised, unrecorded), Some(deadline));
        assert_eq!(remasked.earliest_unheld_deadline(&unraised, unrecorded), Some(deadline));
    }

    #[tokio::test]
    async fn inherited_subjects_hold_the_reflected_suffix_after_a_later_capture() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let (root, fork) = (Uuid::from_u128(83), Uuid::from_u128(84));
        let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), fork, Some(marks.clone()));
        let table = TableRef::new("public", "docs");
        let iid = Iid([4; 16]);
        let exact = EraseMark { time: Timestamp(10), version: 0, ordinal: 3 };
        write(store.as_ref(), "test", root, 6, Timestamp(20), Timestamp(90), &[(table.clone(), iid, 5)],
            &[], &[], &[], &[root, fork], None, EraseInflight::DEFAULT).await?;
        write(store.as_ref(), "test", root, 8, Timestamp(30), Timestamp(90), &[],
            &[(table.clone(), iid, exact)], &[], &[], &[root, fork], None, EraseInflight::DEFAULT).await?;
        write(store.as_ref(), "test", root, 11, Timestamp(40), Timestamp(90), &[(table.clone(), iid, 8)],
            &[], &[], &[], &[root, fork], None, EraseInflight::DEFAULT).await?;

        marks.advance(root, MaskingMark { erase: Some(8) }).await?;
        reader.refresh(&[fork, root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await?;
        assert!(reader.inherited_subjects(root, Some(6), 11).await.is_err());
        assert!(reader.inherited_subjects(root, Some(6), 7).await.is_err());

        marks.advance(root, MaskingMark { erase: Some(11) }).await?;
        reader.refresh(&[fork, root], 1024 * SUBJECT_BYTES, AncestorMarks::Fresh).await?;
        let suffix = reader.inherited_subjects(root, Some(6), 8).await?;
        assert_eq!(suffix.len(), 1);
        assert_eq!(suffix[0].t_e, Timestamp(30));
        assert!(suffix[0].of(&table).is_none());
        assert_eq!(suffix[0].versions_of(&table), Some(&BTreeMap::from([(iid, BTreeSet::from([exact]))])));
        Ok(())
    }

    #[tokio::test]
    async fn family_mask_admission_stops_at_the_observed_mark_even_with_a_prepared_suffix() {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let (root, fork) = (Uuid::from_u128(83), Uuid::from_u128(84));
        let (committed, prepared) = ([1; 32], [2; 32]);
        let member = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), fork, Some(marks.clone()));
        let limit = 1024 * SUBJECT_BYTES;
        let before = member.refresh(&[fork, root], limit, AncestorMarks::Fresh).await.unwrap();
        let held = member.read_mark().unwrap();
        assert_eq!(EdepCoverStamp::join_all(before.admitted_edep_covers()).unwrap(), None);
        for (position, digest, stamp) in [(6, committed, 800), (9, prepared, 901)] {
            write(store.as_ref(), "test", root, position, Timestamp(10), Timestamp(90), &[], &[], &[digest], &[], &[root, fork], Some(&cover(stamp)), EraseInflight::default())
                .await.unwrap();
        }
        marks.advance(root, MaskingMark { erase: Some(6) }).await.unwrap();

        for masks in [member.refresh(&[fork, root], limit, AncestorMarks::Fresh).await.unwrap(),
            member.remasked(&held, &before, limit).await.unwrap().unwrap()] {
            assert!(masks.closes(&committed));
            assert!(!masks.closes(&prepared));
            assert_eq!(EdepCoverStamp::join_all(masks.admitted_edep_covers()).unwrap(), Some(cover(800)));
            assert_eq!(masks.edep_cover(*root.as_bytes(), 6).unwrap(), Some(cover(800)));
        }
        marks.advance(root, MaskingMark { erase: Some(9) }).await.unwrap();
        let current = member.refresh(&[fork, root], limit, AncestorMarks::Fresh).await.unwrap();
        assert!(current.closes(&prepared));
        assert_eq!(EdepCoverStamp::join_all(current.admitted_edep_covers()).unwrap(), Some(cover(901)));
        marks.advance(root, MaskingMark { erase: Some(10) }).await.unwrap();
        assert!(member.refresh(&[fork, root], limit, AncestorMarks::Fresh).await.is_err());
    }

    /// R5c: every other member of the family owes the root's erase by unit a resolution of its own history until its own
    /// ledger holds an entry naming that erase; the root owes none, and a member's resolution is no resolution for its
    /// own forks, which read it as an ancestor's ledger.
    #[tokio::test]
    async fn a_member_owes_the_roots_erase_by_unit_a_resolution_until_its_own_ledger_names_it() {
        let store = rtdb_unit_store::memory::writer();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(Registers::in_memory(), "test".into(), clock);
        let (root, member, grandchild) = (Uuid::from_u128(90), Uuid::from_u128(91), Uuid::from_u128(92));
        let gone = [0xdd; 32];
        let limit = 1024 * SUBJECT_BYTES;
        write(store.as_ref(), "test", root, 3, Timestamp(30), Timestamp(60), &[], &[], &[gone], &[], &[root, member], None, EraseInflight::default())
            .await.unwrap();
        marks.advance(root, MaskingMark { erase: Some(3) }).await.unwrap();

        let issuer = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), root, Some(marks.clone()));
        assert!(issuer.refresh(&[root], limit, AncestorMarks::Fresh).await.unwrap().unresolved().is_empty(), "the issuer owes no resolution");
        let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), member, Some(marks.clone()));
        let owed = reader.refresh(&[member, root], limit, AncestorMarks::Fresh).await.unwrap().unresolved();
        assert_eq!(owed, vec![rtdb_fold_core::erasure::FamilyErase { issuer: *root.as_bytes(), position: 3, units: BTreeSet::from([gone]), anchors: BTreeSet::new() }]);
        assert_eq!(resolution(store.as_ref(), "test", member, root, 3).await.unwrap(), None);

        let version = EraseMark { time: Timestamp(20), version: 0, ordinal: 1 };
        let docs = TableRef::new("public", "docs");
        write(store.as_ref(), "test", member, 7, Timestamp(70), Timestamp(99), &[], &[(docs.clone(), Iid([5; 16]), version)], &[gone],
            &[(*root.as_bytes(), 3)], &[member, grandchild], None, EraseInflight::default()).await.unwrap();
        marks.advance(member, MaskingMark { erase: Some(7) }).await.unwrap();
        let resolved = reader.refresh(&[member, root], limit, AncestorMarks::Fresh).await.unwrap();
        assert!(resolved.unresolved().is_empty(), "the member's own entry resolves the erase");
        assert_eq!(resolved.slot(&docs, Iid([5; 16]), version.time, version.version, version.ordinal), Some(rtdb_fold_core::erasure::Slot::Tombstone),
            "the member's own version carrying the unit reads as a tombstone");
        assert_eq!(resolution(store.as_ref(), "test", member, root, 3).await.unwrap(), Some(7));

        let below = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), grandchild, Some(marks.clone()));
        let inherited = below.refresh(&[grandchild, member, root], limit, AncestorMarks::Fresh).await.unwrap();
        assert_eq!(inherited.unresolved().len(), 1, "a member's resolution is no resolution of its fork's own history");
        assert!(inherited.erases(&docs, Iid([5; 16]), version.time, version.version, version.ordinal), "the fork reads its parent's version as erased");
    }
}
