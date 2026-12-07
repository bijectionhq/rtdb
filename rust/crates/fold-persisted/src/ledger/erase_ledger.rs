//! A database's erase ledger (IDEAL §6.2 step 1): one create-only entry per erase it admitted, naming the subjects'
//! `iid`s by table, each with the event ordinal its erase took, the admission time `t_e` and the legal deadline
//! `erase_by`. Its writer writes an entry before the erase is acknowledged.
//!
//! Nothing copies an entry. The issuer's compaction masks its own entries; a descendant reads every ancestor's entries
//! by reference; the issuer's erase job reads its own to find what each erase reached in it and in every descendant.
//! What the erase job records of its own progress beside the ledger is `erase_progress`'s.

use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_store::directory::{Db, Registers};
use rtdb_store::directory::registers::masking_mark::MaskingMark;
use rtdb_unit_store::unit_name::UnitName;
use rtdb_unit_store::keyrings::{L_KEY, LeaseClock};
use rtdb_columnar::page_layout::ObjectForm;
use crate::meta::erase_inflight::EraseInflight;
use rtdb_format::source::SourceCursor;
use rtdb_fold_core::erase_mask::{LineageErasures, ErasedSubjects};
use rtdb_fold_core::erase_mask::LedgerMark;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use {rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, timestamp::Timestamp, coord::Version}, crate::erase_predicate::ErasePredicate};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_fold_core::erase_mask::erase_predicate::{PredicateErase, ReadResolve, Resolutions, Resolver};
use rtdb_observe::reclaim::erasure_incidents::{PREDICATE_SPENT_TOTAL, record_predicate_spent};

/// The subjects one ledger page holds, which bounds what a merge holds of each erase it masks.
pub const LEDGER_PAGE_SUBJECTS: usize = 4096;

/// What one erased iid costs a database's read of its chain's ledgers: the iid, its mark and the map's node share.
pub const SUBJECT_BYTES: u64 = 64;

/// The code a writer refuses a job's output with once a ledger of its chain holds an entry newer than the job was
/// planned against.
pub const OVERTAKEN: &str = "rtdb/publish-ledger-overtaken";

pub fn overtaken_refusal() -> Anomaly {
    Anomaly::new(rtdb_value::error::AnomalyCategory::Conflict, OVERTAKEN,
        "An erase ledger of the lineage chain holds an entry newer than the job was planned against; it is planned again")
}

pub const OVERLOADED_ERASE: &str = "rtdb/overloaded-erase";

/// Refuses `Overloaded{erase}` once `subjects` erased iids cost more than `limit` bytes.
fn within(subjects: usize, limit: u64) -> Result<()> {
    let bytes = (subjects as u64).saturating_mul(SUBJECT_BYTES);
    if bytes > limit {
        return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Busy, OVERLOADED_ERASE,
            format!("The lineage chain's erase ledgers hold {bytes} bytes of erased iids, above the {limit} a database holds")));
    }
    Ok(())
}

/// One erase: the tables it removed subjects from, each with how many pages of them the entry holds, and its scope:
/// the issuer and every descendant its lineage manifests named when the entry was written. An erase by predicate that
/// removed no row of the issuer names its table with no pages.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    pub tables: Vec<(TableRef, u32)>,
    pub t_e: Timestamp,
    pub erase_by: Timestamp,
    pub scope: Vec<[u8; 16]>,
    /// For an erase by predicate, the digest of the request's key, which names its sealed predicate.
    pub predicate: Option<[u8; 32]>,
    /// The issuer's external source cursor at the erase: an ingest that reads a row below it again drops the row the
    /// erase matched, so a replay resurrects nothing the erase removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_cursor: Option<SourceCursor>,
    /// `T_INFLIGHT` when the erase was recorded, in microseconds: the bound its receipt states and every read of work
    /// opened before it is held to, whatever the cell's bound is later.
    pub inflight_micros: u64,
}

impl Entry {
    pub fn scope(&self) -> Vec<Uuid> {
        self.scope.iter().copied().map(Uuid::from_bytes).collect()
    }

    pub fn inflight(&self) -> Result<EraseInflight> {
        EraseInflight::recorded(Duration::from_micros(self.inflight_micros))
    }
}

/// Up to [`LEDGER_PAGE_SUBJECTS`] of one table's erased `iid`s, ascending, every one above the page before, each with
/// the event ordinal of its erase at the entry's `t_e`: a version of it ordered after that, a put later in the erase's
/// own transaction, is new data.
#[derive(Serialize, Deserialize)]
struct Page {
    subjects: Vec<([u8; 16], u64)>,
}

/// The directory of `issuer`'s entries in `domain`.
fn entries(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/{}", issuer.simple())
}

/// Every prefix `issuer`'s ledger lives under in `domain`: its entries and their pages, its revocation, predicate,
/// resolution and puncture records.
pub fn prefixes(domain: &str, issuer: Uuid) -> [String; 6] {
    [entries(domain, issuer), revocations(domain, issuer), format!("data/{domain}/erase-ledger/pages/{}", issuer.simple()),
        predicates(domain, issuer), resolved(domain, issuer), punctured_prefix(domain, issuer)]
}

/// The directory of `issuer`'s custody revocations in `domain`: one create-only record per position of its log that
/// revoked a group, which a descendant reads by reference as it reads an entry.
fn revocations(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/revoked/{}", issuer.simple())
}

/// The custody groups one record of `issuer`'s log revoked.
#[derive(Serialize, Deserialize)]
struct Revocation {
    groups: Vec<[u8; 16]>,
}

fn revocation_key(domain: &str, issuer: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{position:016x}", revocations(domain, issuer)))?)
}

/// Passive: one read's re-read of its ancestors' masking past the marks its lineage erasures were read under. Each
/// call reads every ancestor's mark once afresh and re-reads only the ledgers whose mark moved.
pub struct AncestorRemask {
    pub store: Arc<dyn ObjectStore>,
    pub marks: MaskingMarks,
    pub own: Uuid,
    pub ledgers: LedgerMark,
    pub revocations: RevocationMark,
    pub limit: u64,
}

#[async_trait::async_trait]
impl rtdb_fold_core::erase_mask::Remask for AncestorRemask {
    async fn remasked(&self, current: &LineageErasures) -> Result<Option<Arc<LineageErasures>>> {
        let domain = self.marks.domain.as_str();
        let store = self.store.as_ref();
        let mut delta = LineageErasures::default();
        let mut moved = false;
        for (db, newest) in &self.ledgers.0 {
            let db = Uuid::from_bytes(*db);
            if db == self.own { continue; }
            let mark = self.marks.fresh(db).await?;
            if mark.erase > *newest {
                moved = true;
                for position in listed(store, domain, db).await?.into_iter().filter(|position| Some(*position) > *newest) {
                    delta.add(&subjects(store, domain, db, position).await?.1);
                    within(delta.subjects(), self.limit)?;
                }
            }
            let revoked = self.revocations.newest(db);
            if mark.revocation > revoked {
                moved = true;
                let positions: Vec<u64> = revocations_listed(store, domain, db).await?.into_iter()
                    .filter(|position| Some(*position) > revoked).collect();
                for group in revoked_groups(store, domain, db, &positions).await? {
                    delta.mask_revoked_group(group);
                }
            }
        }
        if !moved { return Ok(None); }
        let mut remasked = current.clone();
        remasked.extend_inherited(&delta);
        for group in delta.revoked_groups() {
            remasked.mask_revoked_group(*group);
        }
        Ok(Some(Arc::new(remasked)))
    }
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

/// Proof that `origin`'s custody revocations through `revocation` are recorded and visible to every reader: made only
/// from a fresh read of `origin`'s masking mark, or, in a domain without marks, from its revocation records as listed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaskedThrough {
    origin: Uuid,
    revocation: Option<u64>,
}

impl MaskedThrough {
    pub fn origin(&self) -> Uuid { self.origin }

    /// Whether a reader that meets a key `origin`'s revocation at `position` destroyed finds the revocation explaining it.
    pub fn covers(&self, origin: Uuid, position: u64) -> bool {
        self.origin == origin && self.revocation.is_some_and(|through| through >= position)
    }

    /// `origin`'s revocations as its masking mark names them, read afresh, or as its records list them where `marks` is
    /// `None`.
    pub async fn of(marks: Option<&MaskingMarks>, store: &dyn ObjectStore, domain: &str, origin: Uuid) -> Result<Self> {
        let revocation = match marks {
            Some(marks) => marks.fresh(origin).await?.revocation,
            None => revocations_listed(store, domain, origin).await?.into_iter().max(),
        };
        Ok(Self { origin, revocation })
    }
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

        Ok(self.registers.masking_marks().masking_mark(&self.domain, Db(db)).await?.map(|mark| mark.value).unwrap_or_default())
    }

    pub async fn advance(&self, db: Uuid, to: MaskingMark) -> Result<()> {
        self.registers.masking_marks().advance_masking_mark(&self.domain, Db(db), to).await
    }

    pub async fn repair_revocations(&self, store: &dyn ObjectStore, db: Uuid) -> Result<()> {
        let revocation = revocations_listed(store, &self.domain, db).await?.last().copied();
        self.advance(db, MaskingMark { erase: None, revocation }).await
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

/// The positions of `issuer`'s revocation records in `domain`, ascending.
pub async fn revocations_listed(store: &dyn ObjectStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
    let prefix = revocations(domain, issuer);
    let mut listed = Vec::new();
    for object in store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
        let Some(tail) = object.key.as_str().strip_prefix(&prefix).and_then(|rest| rest.strip_prefix('/')) else {
            return Err(corrupt(format!("Unexpected revocation key {}", object.key.as_str())));
        };
        if tail.contains('/') {
            return Err(corrupt(format!("Unexpected extra segment in revocation key {}", object.key.as_str())));
        }
        listed.push(parse_hex_position(tail, &object.key)?);
    }
    listed.sort_unstable();
    Ok(listed)
}

/// Records, through `sealing`, that `issuer`'s record at `position` revoked `groups`; create-only, so a retry, or a
/// racing writer's record of the same fold, stands.
pub async fn write_revocation(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, groups: Vec<[u8; 16]>) -> Result<()> {
    let mut bytes = Vec::new();
    ciborium::into_writer(&Revocation { groups }, &mut bytes).map_err(corrupt)?;
    match put_unit(sealing, revocation_key(domain, issuer, position)?, Bytes::from(bytes)).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Every custody group `issuer`'s revocation records at `positions` name.
async fn revoked_groups(store: &dyn ObjectStore, domain: &str, issuer: Uuid, positions: &[u64]) -> Result<BTreeSet<[u8; 16]>> {
    let mut groups = BTreeSet::new();
    for position in positions {
        let bytes = store.read_object(&revocation_key(domain, issuer, *position)?, ObjectRead::Whole).await?;
        let Revocation { groups: revoked } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
        groups.extend(revoked);
    }
    Ok(groups)
}

/// Where the erase job records, for each of `issuer`'s erases, that its keyring swap punctured, and under it each
/// database whose log has carried a `Punctured` for it.
fn punctured_prefix(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/punctured/{}", issuer.simple())
}

/// Records that the erase job's swap for `issuer`'s erase at `position` punctured; create-only.
pub async fn record_punctured(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<()> {
    put_once(store, &ObjectKey::new(format!("{}/{position:016x}", punctured_prefix(domain, issuer)))?).await
}

/// Records that `database`'s log carries a `Punctured` for `issuer`'s erase at `position`; create-only.
pub async fn record_logged_puncture(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, database: Uuid) -> Result<()> {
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
pub async fn unlogged_punctures(store: &dyn ObjectStore, domain: &str, issuer: Uuid, database: Uuid) -> Result<UnloggedPunctures> {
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

pub async fn put_once(sealing: &dyn ObjectStore, key: &ObjectKey) -> Result<()> {
    match put_unit(sealing, key.clone(), Bytes::new()).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Seals `bytes` through `sealing` as the unit at `key`; a retry of the same bytes is a completed write.
pub async fn put_unit(sealing: &dyn ObjectStore, key: ObjectKey, bytes: Bytes) -> rtdb_blob::error::Result<()> {
    sealing.put_unit(&UnitName::new(key)?, ObjectForm::Opaque, bytes).await.map(drop)
}

fn predicates(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/predicates/{}", issuer.simple())
}

/// Where `issuer` records the sealed predicate of its erase request whose key digests to `request`.
fn predicate_key(domain: &str, issuer: Uuid, request: [u8; 32]) -> Result<ObjectKey> {
    let digest: String = request.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(ObjectKey::new(format!("{}/{digest}", predicates(domain, issuer)))?)
}

/// Records, through `sealing`, the predicate of `issuer`'s erase request `request` sealed under its predicate key;
/// create-only, so a retry's sealing of the same predicate leaves the first standing.
pub async fn record_predicate(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, request: [u8; 32], sealed: Bytes) -> Result<()> {
    match put_unit(sealing, predicate_key(domain, issuer, request)?, sealed).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The sealed predicate of `issuer`'s erase request `request`, or `None` for a request that named none.
pub async fn sealed_predicate(store: &dyn ObjectStore, domain: &str, issuer: Uuid, request: [u8; 32]) -> Result<Option<Bytes>> {
    match store.read_object(&predicate_key(domain, issuer, request)?, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn resolved(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/resolved/{}", issuer.simple())
}

/// Where a resolution of `issuer`'s predicate erase at `position` for `database` is recorded: `<database>` for its
/// writer's, `<database>/<through>` for the erase job's from the root at `through`.
fn resolution_key(domain: &str, issuer: Uuid, position: u64, database: Uuid, resolver: Resolver) -> Result<ObjectKey> {
    let base = format!("{}/{position:016x}/{}", resolved(domain, issuer), database.simple());
    Ok(ObjectKey::new(match resolver {
        Resolver::Writer => base,
        Resolver::Root { through, .. } => format!("{base}/{through:016x}"),
    })?)
}

/// One recorded resolution: the keyed iids of one table, and for the job's, the cut time of the root it read.
#[derive(Serialize, Deserialize)]
struct Resolution {
    iids: Vec<[u8; 16]>,
    cut: Option<Timestamp>,
}

/// Records, through `sealing`, what `resolver` resolved `issuer`'s predicate erase at `position` to for `database`;
/// create-only, so the first resolution recorded under a name is the one every reader applies.
pub async fn record_resolution(
    sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, database: Uuid, resolver: Resolver, iids: &BTreeSet<Iid>,
) -> Result<()> {
    let cut = match resolver {
        Resolver::Writer => None,
        Resolver::Root { cut, .. } => Some(cut),
    };
    let mut bytes = Vec::new();
    ciborium::into_writer(&Resolution { iids: iids.iter().map(|iid| iid.0).collect(), cut }, &mut bytes).map_err(corrupt)?;
    match put_unit(sealing, resolution_key(domain, issuer, position, database, resolver)?, Bytes::from(bytes)).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Every resolution recorded for `issuer`'s predicate erase at `position`.
pub async fn resolutions(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<Resolutions> {
    let prefix = format!("{}/{position:016x}", resolved(domain, issuer));
    let mut resolutions = Resolutions::default();
    for object in store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
        let Some(tail) = object.key.as_str().strip_prefix(&prefix).and_then(|rest| rest.strip_prefix('/')) else {
            return Err(corrupt(format!("Unexpected resolution key {}", object.key.as_str())));
        };
        let mut parts = tail.split('/');
        let database = parse_simple_uuid(parts.next().unwrap_or_default(), &object.key)?;
        let through = match (parts.next(), parts.next()) {
            (None, None) => None,
            (Some(text), None) => Some(parse_hex_position(text, &object.key)?),
            _ => return Err(corrupt(format!("Unexpected extra segment in resolution key {}", object.key.as_str()))),
        };
        let bytes = store.read_object(&object.key, ObjectRead::Whole).await?;
        let Resolution { iids, cut } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
        let resolver = match (through, cut) {
            (None, None) => Resolver::Writer,
            (Some(through), Some(cut)) => Resolver::Root { through, cut },
            _ => return Err(corrupt(format!("The resolution {} names its resolver inconsistently", object.key.as_str()))),
        };
        resolutions.insert(database, resolver, iids.into_iter().map(Iid).collect());
    }
    Ok(resolutions)
}

fn entry_key(domain: &str, issuer: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{position:016x}", entries(domain, issuer)))?)
}

/// Pages live outside the entry directory, so that a listing of it names only entries.
pub fn page_key(domain: &str, issuer: Uuid, position: u64, table: usize, page: u32) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("data/{domain}/erase-ledger/pages/{}/{position:016x}/{table:08x}.{page:08x}", issuer.simple()))?)
}

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.multi/erase-ledger", error.to_string())
}

/// The positions of `issuer`'s entries in `domain`, ascending.
pub async fn listed(store: &dyn ObjectStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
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

pub async fn entry(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<Entry> {
    let bytes = store.read_object(&entry_key(domain, issuer, position)?, ObjectRead::Whole).await?;
    ciborium::from_reader(bytes.as_ref()).map_err(corrupt)
}

pub async fn publish_entry_keys(
    units: &rtdb_unit_store::unit_store::UnitStore, domain: &str, issuer: Uuid, position: u64,
) -> Result<()> {
    let written = entry(units, domain, issuer, position).await?;
    let mut keys = vec![entry_key(domain, issuer, position)?];
    for (table, (_, pages)) in written.tables.into_iter().enumerate() {
        for page in 0..pages {
            keys.push(page_key(domain, issuer, position, table, page)?);
        }
    }
    units.publish_stored_names(keys).await?;
    Ok(())
}

/// `issuer`'s entry at `position`, where it is written yet.
pub async fn written_entry(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<Option<Entry>> {
    match store.read_object(&entry_key(domain, issuer, position)?, ObjectRead::Whole).await {
        Ok(bytes) => ciborium::from_reader(bytes.as_ref()).map(Some).map_err(corrupt),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// One page of an entry's subjects, each with its erase's event ordinal.
async fn page(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, table: usize, page: u32) -> Result<Vec<(Iid, u64)>> {
    let bytes = store.read_object(&page_key(domain, issuer, position, table, page)?, ObjectRead::Whole).await?;
    let Page { subjects } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
    Ok(subjects.into_iter().map(|(iid, ordinal)| (Iid(iid), ordinal)).collect())
}

/// The ordinal a subject another database resolved is erased through: no order relates that database's versions at the
/// issuer's `t_e` to the erase, so every one of them there is covered.
const RESOLVED_ORDINAL: u64 = u64::MAX;

/// Every subject of `issuer`'s erase at `position`, with its admission time: the iids its entry names, each with its
/// erase's ordinal, and, for an erase by predicate, those of every resolution recorded for it, each of which names an
/// entity the predicate holds.
pub async fn subjects(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<(Entry, ErasedSubjects)> {
    let entry = entry(store, domain, issuer, position).await?;
    let mut tables: BTreeMap<TableRef, BTreeMap<Iid, u64>> = BTreeMap::new();
    for (index, (table, pages)) in entry.tables.iter().enumerate() {
        for number in 0..*pages {
            tables.entry(table.clone()).or_default().extend(page(store, domain, issuer, position, index, number).await?);
        }
    }
    if entry.predicate.is_some() {
        let table = predicate_table(&entry)?;
        let subjects = tables.entry(table.clone()).or_default();
        for iid in resolutions(store, domain, issuer, position).await?.all() {
            subjects.insert(iid, RESOLVED_ORDINAL);
        }
    }
    let subjects = ErasedSubjects { t_e: entry.t_e, tables };
    Ok((entry, subjects))
}

/// The one table an erase by predicate names.
pub fn predicate_table(entry: &Entry) -> Result<&TableRef> {
    match entry.tables.as_slice() {
        [(table, _)] => Ok(table),
        _ => Err(corrupt("An erase by predicate names other than one table")),
    }
}

/// Writes `issuer`'s entry for its erase at `position` through `sealing`, a writer under a publication keyring of the
/// issuer's fork family; the pages go first, so that a listed entry is complete. A retry rewrites the same bytes.
/// `erased` names each subject with its erase's event ordinal; a subject erased twice in the transaction keeps the
/// later.
#[allow(clippy::too_many_arguments)]
pub async fn write(
    sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, t_e: Timestamp, erase_by: Timestamp,
    erased: &[(TableRef, Iid, u64)], scoped: &[TableRef], scope: &[Uuid], predicate: Option<[u8; 32]>,
    source_cursor: Option<SourceCursor>, inflight: EraseInflight,
) -> Result<()> {
    let mut by_table: BTreeMap<TableRef, BTreeMap<Iid, u64>> = scoped.iter().map(|table| (table.clone(), BTreeMap::new())).collect();
    for (table, iid, ordinal) in erased {
        let latest = by_table.entry(table.clone()).or_default().entry(*iid).or_insert(*ordinal);
        *latest = (*latest).max(*ordinal);
    }
    let mut tables = Vec::new();
    for (index, (table, subjects)) in by_table.into_iter().enumerate() {
        let subjects: Vec<([u8; 16], u64)> = subjects.into_iter().map(|(iid, ordinal)| (iid.0, ordinal)).collect();
        let chunks = subjects.chunks(LEDGER_PAGE_SUBJECTS);
        let count = u32::try_from(chunks.len()).map_err(corrupt)?;
        for (number, chunk) in (0..count).zip(chunks) {
            let mut bytes = Vec::new();
            ciborium::into_writer(&Page { subjects: chunk.to_vec() }, &mut bytes).map_err(corrupt)?;
            put_unit(sealing, page_key(domain, issuer, position, index, number)?, Bytes::from(bytes)).await?;
        }
        tables.push((table, count));
    }
    let mut bytes = Vec::new();
    let scope = scope.iter().map(|database| *database.as_bytes()).collect();
    let inflight_micros = u64::try_from(inflight.duration().as_micros()).map_err(corrupt)?;
    ciborium::into_writer(&Entry { tables, t_e, erase_by, scope, predicate, source_cursor, inflight_micros }, &mut bytes).map_err(corrupt)?;
    put_unit(sealing, entry_key(domain, issuer, position)?, Bytes::from(bytes)).await?;
    Ok(())
}

/// Passive: one database's read of its lineage chain's erase ledgers (IDEAL §4), each ledger's erases cached by its
/// newest entry so that a refresh re-reads only a ledger that gained one, and bounded by `erase_ledger_bytes`. Its
/// database owns it and nobody waits on it.
#[derive(Debug, Default)]
pub struct LedgerReads {
    ledgers: BTreeMap<Uuid, (Option<u64>, LineageErasures)>,
    /// Each ancestor's custody revocations, by its newest record: groups its rows of every fork read as absent.
    revocations: BTreeMap<Uuid, (Option<u64>, BTreeSet<[u8; 16]>)>,
    current: Option<Arc<LineageErasures>>,
}

impl LedgerReads {
    /// The erases of the chain as of the last refresh.
    pub fn current(&self) -> Arc<LineageErasures> {
        self.current.clone().unwrap_or_else(LineageErasures::none)
    }

    /// The newest entry of each ledger of the chain as of the last refresh.
    pub fn mark(&self) -> LedgerMark {
        LedgerMark(self.ledgers.iter().map(|(db, (newest, _))| (*db.as_bytes(), *newest)).collect())
    }

    /// [`Self::mark`], once the ledgers have been read at all.
    pub fn read_mark(&self) -> Option<LedgerMark> {
        self.current.as_ref().map(|_| self.mark())
    }

    /// The newest revocation record of each ancestor of the chain as of the last refresh, once the ledgers have been
    /// read at all: a head masked under it has every ancestor revocation up to there.
    pub fn revocation_mark(&self) -> Option<RevocationMark> {
        self.current.as_ref().map(|_| RevocationMark(self.revocations.iter().map(|(db, (newest, _))| (*db, *newest)).collect()))
    }

    /// Re-reads the ledgers of `chain`, the database and every database whose erase reaches it, every entry of each
    /// whether it was issued before or after the fork, and the custody revocations of every database of `chain` but
    /// `own`, whose own revocations its fold holds.
    /// Refuses `Overloaded{erase}`, keeping the erasures it last held, once the chain's erased iids cost more than
    /// `limit` bytes.
    /// `own` is the reading database, whose erases its own log folds; every other ledger's are inherited.
    /// With `marks`, a ledger is listed only once its database's masking mark is past what was last read of it: `own`'s
    /// mark read afresh, each other database's as `ancestors` says.
    /// With `resolver`, an ancestor's predicate erase this database has to resolve is resolved at its head, and
    /// recorded where the resolver is its writer.
    pub async fn refresh(
        &mut self, store: &dyn ObjectStore, domain: &str, own: Uuid, chain: &[Uuid], limit: u64, marks: Option<&MaskingMarks>,
        ancestors: AncestorMarks, resolver: Option<&dyn PredicateResolver>,
    ) -> Result<Arc<LineageErasures>> {
        // Nothing changes until every ledger is read and the whole fits, so that `mark` never names an entry whose
        // erases `current` does not hold.
        let mut masked = BTreeMap::new();
        if let Some(marks) = marks {
            for db in chain {
                let mark = match ancestors {
                    _ if *db == own => marks.read(*db).await?,
                    AncestorMarks::Leased => marks.leased(*db).await?,
                    AncestorMarks::Fresh => marks.fresh(*db).await?,
                };
                masked.insert(*db, mark);
            }
        }
        let mut read = BTreeMap::new();
        for db in chain {
            let cached = self.ledgers.get(db).map(|(newest, _)| *newest);
            if cached.is_some_and(|cached| masked.get(db).is_some_and(|mark| mark.erase <= cached)) { continue; }
            let positions = listed(store, domain, *db).await?;
            let newest = positions.last().copied();
            if self.ledgers.get(db).is_some_and(|(cached, _)| *cached == newest) { continue; }
            let mut erased = LineageErasures::default();
            for position in positions {
                let (entry, subjects) = subjects(store, domain, *db, position).await?;
                erased.add(&subjects);
                erased.record_inflight_until(entry.t_e, entry.inflight()?.deadline(entry.t_e));
                if let (Some(request), Some(resolver)) = (entry.predicate, resolver) && *db != own {
                    let ancestors: Vec<Uuid> = chain.iter().copied().filter(|database| *database != own).collect();
                    erased.add(&resolve_predicate(store, domain, *db, position, &entry, request, own, &ancestors, resolver).await?);
                }
                within(erased.subjects(), limit)?;
            }
            read.insert(*db, (newest, erased));
        }
        let mut revoked = BTreeMap::new();
        for db in chain.iter().filter(|db| **db != own) {
            let cached = self.revocations.get(db).map(|(newest, _)| *newest);
            if cached.is_some_and(|cached| masked.get(db).is_some_and(|mark| mark.revocation <= cached)) { continue; }
            let positions = revocations_listed(store, domain, *db).await?;
            let newest = positions.last().copied();
            if self.revocations.get(db).is_some_and(|(cached, _)| *cached == newest) { continue; }
            revoked.insert(*db, (newest, revoked_groups(store, domain, *db, &positions).await?));
        }
        let dropped = self.ledgers.keys().chain(self.revocations.keys()).any(|db| !chain.contains(db));
        if self.current.is_some() && read.is_empty() && revoked.is_empty() && !dropped {
            return Ok(self.current());
        }
        let held = |db: &Uuid| read.get(db).or_else(|| self.ledgers.get(db)).map(|(_, erased)| erased.subjects()).unwrap_or(0);
        within(chain.iter().map(held).sum(), limit)?;
        self.ledgers.retain(|db, _| chain.contains(db));
        self.ledgers.extend(read);
        self.revocations.retain(|db, _| chain.contains(db));
        self.revocations.extend(revoked);
        let mut merged = LineageErasures::default();
        for group in self.revocations.values().flat_map(|(_, groups)| groups) {
            merged.mask_revoked_group(*group);
        }
        for (db, (newest, erased)) in &self.ledgers {
            if *db == own {
                merged.extend(erased);
                merged.read_own_through(*newest);
            } else {
                merged.extend_inherited(erased);
                merged.read_through(*db.as_bytes(), *newest);
            }
        }
        self.current = Some(Arc::new(merged));
        Ok(self.current())
    }
}

/// Passive: how one database resolves an ancestor's erase by predicate at its own head (rtdb-multi
/// `PredicateEraseReachesDescendants`).
#[async_trait::async_trait]
pub trait PredicateResolver: Send + Sync {
    /// Whether this is the database's writer, the one resolver of it whose resolution is recorded.
    fn writer(&self) -> bool;

    /// `issuer`'s predicate sealed under the request `request` as `sealed`, opened; `None` once its key is destroyed.
    async fn open(&self, issuer: Uuid, request: [u8; 32], sealed: &[u8]) -> Result<Option<ErasePredicate>>;

    /// The keyed iids of every entity of `table` whose id `predicate` holds in some version this database reads.
    async fn resolve(&self, table: &TableRef, predicate: &ErasePredicate) -> Result<BTreeSet<Iid>>;

    /// Records `iids` as this database's writer's resolution of `issuer`'s predicate erase at `position`.
    async fn record(&self, issuer: Uuid, position: u64, iids: &BTreeSet<Iid>) -> Result<()>;
}

/// What `own`, whose ancestors are `ancestors`, masks for `issuer`'s erase by predicate at `position` beyond what its
/// recorded resolutions name: its own resolution, where it has to make one.
#[allow(clippy::too_many_arguments)]
async fn resolve_predicate(
    store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, entry: &Entry, request: [u8; 32], own: Uuid,
    ancestors: &[Uuid], resolver: &dyn PredicateResolver,
) -> Result<ErasedSubjects> {
    let resolutions = resolutions(store, domain, issuer, position).await?;
    let scope = entry.scope();
    let erase = PredicateErase { issuer, t_e: entry.t_e, scope: &scope, resolutions: &resolutions };
    let ReadResolve::Resolve { record } = erase.read_resolve(own, ancestors, resolver.writer()) else {
        return Ok(ErasedSubjects { t_e: entry.t_e, tables: BTreeMap::new() });
    };
    let sealed = sealed_predicate(store, domain, issuer, request).await?
        .ok_or_else(|| corrupt(format!("The erase at {position} names a sealed predicate its ledger does not hold")))?;
    let Some(predicate) = resolver.open(issuer, request, &sealed).await? else {
        record_predicate_spent();
        tracing::error!(metric = PREDICATE_SPENT_TOTAL, reader = %own, %issuer, position,
            "A read had to resolve a predicate whose key was destroyed before its chain resolved it, and was refused");
        return Err(Anomaly::fault(PREDICATE_SPENT,
            format!("The predicate key of the erase at {position} was destroyed before every database of its scope resolved it")));
    };
    let table = predicate_table(entry)?;
    let iids = resolver.resolve(table, &predicate).await?;
    if record {
        resolver.record(issuer, position, &iids).await?;
    }
    let subjects = iids.into_iter().map(|iid| (iid, RESOLVED_ORDINAL)).collect();
    Ok(ErasedSubjects { t_e: entry.t_e, tables: BTreeMap::from([(table.clone(), subjects)]) })
}

/// The fault of a database that has to resolve a predicate whose key is already destroyed.
pub const PREDICATE_SPENT: &str = "rtdb.multi/erase-predicate-spent";

/// The newest custody revocation record of each ancestor of a chain, apart from [`LedgerMark`], which marks erase
/// entries for the jobs planned against them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RevocationMark(Vec<(Uuid, Option<u64>)>);

impl RevocationMark {
    /// The newest revocation record of `db` this mark records.
    pub fn newest(&self, db: Uuid) -> Option<u64> {
        self.0.iter().find(|(issuer, _)| *issuer == db).and_then(|(_, newest)| *newest)
    }

    /// Each ancestor database id recorded in this revocation mark.
    pub fn databases(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.0.iter().map(|(issuer, _)| *issuer)
    }

    /// Whether some database of `ledgers` has a masking mark past the entry `ledgers` records of it, or past the
    /// revocation record `self` records of it: `own`'s mark read afresh, each other's as leased.
    pub async fn marked_past(&self, marks: &MaskingMarks, own: Uuid, ledgers: &LedgerMark) -> Result<bool> {
        for (db, newest) in &ledgers.0 {
            let db = Uuid::from_bytes(*db);
            let mark = if db == own { marks.read(db).await? } else { marks.leased(db).await? };
            let revoked = self.0.iter().find(|(issuer, _)| *issuer == db).map(|(_, newest)| *newest);
            if mark.erase > *newest || revoked.is_some_and(|revoked| mark.revocation > revoked) { return Ok(true); }
        }
        Ok(false)
    }

    /// Whether some ancestor this mark names holds a revocation record newer than the mark records.
    pub async fn overtaken(&self, store: &dyn ObjectStore, domain: &str) -> Result<bool> {
        for (db, newest) in &self.0 {
            if revocations_listed(store, domain, *db).await?.last().copied() > *newest { return Ok(true); }
        }
        Ok(false)
    }
}

/// The newest entry of each ledger of `chain` now.
pub async fn mark(store: &dyn ObjectStore, domain: &str, chain: &[Uuid]) -> Result<LedgerMark> {
    let mut mark = Vec::with_capacity(chain.len());
    for db in chain {
        mark.push((*db.as_bytes(), listed(store, domain, *db).await?.last().copied()));
    }
    mark.sort_unstable();
    Ok(LedgerMark(mark))
}

/// Whether some ledger of `chain` holds an entry newer than `mark` records.
pub async fn overtaken(store: &dyn ObjectStore, domain: &str, chain: &[Uuid], mark: &LedgerMark) -> Result<bool> {
    for db in chain {
        let newest = listed(store, domain, *db).await?.last().copied();
        if newest > mark.newest(*db.as_bytes()) { return Ok(true); }
    }
    Ok(false)
}

/// The erases of every ledger of `chain`, read whole: what a job built against them applies.
/// Refuses `Overloaded{erase}` once they cost more than `limit` bytes.
pub async fn chain_erasures(store: &dyn ObjectStore, domain: &str, chain: &[Uuid], mark: &LedgerMark, limit: u64) -> Result<LineageErasures> {
    let mut erased = LineageErasures::default();
    for (index, db) in chain.iter().enumerate() {
        let through = mark.newest(*db.as_bytes());
        if index == 0 {
            erased.read_own_through(through);
        } else {
            erased.read_through(*db.as_bytes(), through);
        }
        for position in listed(store, domain, *db).await? {
            if through.is_none_or(|through| position > through) { continue; }
            erased.add(&subjects(store, domain, *db, position).await?.1);
            within(erased.subjects(), limit)?;
        }
    }
    Ok(erased)
}

/// The ordered erase source of one database: its own entries, then each ancestor's through the position its history
/// is this database's, read in place.
pub struct LedgerErasures {
    pub store: Arc<dyn ObjectStore>,
    pub domain: String,
    pub database: Uuid,
    pub ancestors: Vec<rtdb_fold_core::ancestry::Ancestor>,
}

impl LedgerErasures {
    /// The database whose entry the shared position `at` names.
    fn owner(&self, at: Version) -> Uuid {
        let mut owner = self.database;
        for ancestor in &self.ancestors {
            if at.0 > ancestor.forked_at { break; }
            owner = Uuid::from_bytes(ancestor.database_id);
        }
        owner
    }

    /// Each database of the chain, with the highest of its positions this database shares.
    fn chain(&self) -> impl Iterator<Item = (Uuid, u64)> + '_ {
        std::iter::once((self.database, u64::MAX))
            .chain(self.ancestors.iter().map(|ancestor| (Uuid::from_bytes(ancestor.database_id), ancestor.forked_at)))
    }
}

#[async_trait::async_trait]
impl rtdb_fold_core::erase_mask::ErasedSource for LedgerErasures {
    async fn erases(&self, table: &TableRef, since: Version, through: Version) -> Result<Option<Vec<rtdb_fold_core::erase_mask::Erased>>> {
        let mut erases = Vec::new();
        for (database, shared) in self.chain() {
            for position in listed(self.store.as_ref(), &self.domain, database).await? {
                if position <= since.0 || position > through.0.min(shared) { continue; }
                let Entry { tables, predicate, .. } = entry(self.store.as_ref(), &self.domain, database, position).await?;
                if let Some((_, pages)) = tables.into_iter().find(|(erased, _)| erased == table) {
                    // An erase by predicate's recorded resolutions read as one page past the entry's own.
                    let pages = pages + u32::from(predicate.is_some());
                    erases.push(rtdb_fold_core::erase_mask::Erased { at: Version(position), pages });
                }
            }
        }
        erases.sort_unstable_by_key(|erased| erased.at);
        Ok(Some(erases))
    }

    async fn subjects(&self, table: &TableRef, at: Version, number: u32) -> Result<Vec<Iid>> {
        let owner = self.owner(at);
        let Entry { tables, predicate, .. } = entry(self.store.as_ref(), &self.domain, owner, at.0).await?;
        let index = tables.iter().position(|(erased, _)| erased == table)
            .ok_or_else(|| corrupt(format!("The erase ledger entry at {} names no {table}", at.0)))?;
        if predicate.is_some() && number == tables[index].1 {
            return Ok(resolutions(self.store.as_ref(), &self.domain, owner, at.0).await?.all().into_iter().collect());
        }
        Ok(page(self.store.as_ref(), &self.domain, owner, at.0, index, number).await?.into_iter().map(|(iid, _)| iid).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_entry_records_each_subjects_erase_ordinal_and_one_whose_page_records_none_is_refused() {
        let store = rtdb_testkit::memory_store::MemoryStore::default();
        let (docs, issuer) = (TableRef::new("public", "docs"), Uuid::from_u128(1));
        let erased = [(docs.clone(), Iid([1; 16]), 3), (docs.clone(), Iid([2; 16]), 0), (docs.clone(), Iid([1; 16]), 5)];
        write(&store, "test", issuer, 7, Timestamp(10), Timestamp(20), &erased, &[], &[issuer], None, None, EraseInflight::default())
            .await.unwrap();
        let (_, recorded) = subjects(&store, "test", issuer, 7).await.unwrap();
        assert_eq!(recorded.of(&docs), Some(&BTreeMap::from([(Iid([1; 16]), 5), (Iid([2; 16]), 0)])),
            "a subject its transaction erased twice keeps the later erase's ordinal");

        #[derive(Serialize)]
        struct Unordered {
            iids: Vec<[u8; 16]>,
        }
        let mut page = Vec::new();
        ciborium::into_writer(&Unordered { iids: vec![[1; 16]] }, &mut page).unwrap();
        put_unit(&store, page_key("test", issuer, 8, 0, 0).unwrap(), Bytes::from(page)).await.unwrap();
        let entry = Entry {
            tables: vec![(docs, 1)], t_e: Timestamp(30), erase_by: Timestamp(40), scope: vec![*issuer.as_bytes()], predicate: None,
            source_cursor: None, inflight_micros: 3_600_000_000,
        };
        let mut bytes = Vec::new();
        ciborium::into_writer(&entry, &mut bytes).unwrap();
        put_unit(&store, entry_key("test", issuer, 8).unwrap(), Bytes::from(bytes)).await.unwrap();
        assert_eq!(subjects(&store, "test", issuer, 8).await.unwrap_err().code, "rtdb.multi/erase-ledger",
            "a page written before its subjects carried their ordinals is refused");
    }

    async fn sealed_store() -> (Arc<rtdb_testkit::memory_store::MemoryStore>, Arc<rtdb_unit_store::unit_store::UnitStore>) {
        let raw = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let keyrings = rtdb_testkit::keyrings::memory_keyrings(Arc::new(rtdb_testkit::keyrings::ManualClock::default())).await.unwrap();
        let units = Arc::new(rtdb_unit_store::unit_store::UnitStore::new(Arc::clone(&raw) as Arc<dyn ObjectStore>, keyrings));
        (raw, units)
    }

    async fn sealing_handle(
        raw: &Arc<rtdb_testkit::memory_store::MemoryStore>,
        units: &Arc<rtdb_unit_store::unit_store::UnitStore>,
        issuer: Uuid,
    ) -> (Arc<rtdb_unit_store::keyrings::PublicationKeys>, Arc<dyn ObjectStore>) {
        let lineage = rtdb_budget::kernel::LineageId(*issuer.as_bytes());
        let keys = Arc::new(rtdb_unit_store::keyrings::PublicationKeys::new(Arc::clone(units.keys()), lineage));
        let uploads: Arc<dyn rtdb_unit_store::upload_tags::UploadTag> =
            rtdb_unit_store::upload_tags::EraseUploads::new(Arc::clone(raw) as Arc<dyn ObjectStore>, issuer);
        let sealing = units.sealing(Arc::clone(&keys), uploads);
        (keys, sealing)
    }

    #[tokio::test]
    async fn unlogged_punctures_rejects_a_plaintext_plant_at_the_asking_databases_sibling() {
        use rtdb_store::ObjectStore as _;
        let (raw, units) = sealed_store().await;
        let (issuer, asking) = (Uuid::from_u128(10), Uuid::from_u128(11));
        let (keys, sealing) = sealing_handle(&raw, &units, issuer).await;
        record_punctured(sealing.as_ref(), "test", issuer, 7).await.unwrap();
        keys.publish().await.unwrap();

        let sibling = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer), 7u64, asking.simple())).unwrap();
        raw.put(&sibling, Bytes::new()).await.unwrap();

        let err = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap_err();
        assert!(matches!(err.code.as_str(), "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{err:?}");
    }

    #[tokio::test]
    async fn unlogged_punctures_rejects_a_sealed_unit_copied_from_another_sibling_name() {
        use rtdb_store::ObjectStore as _;
        let (raw, units) = sealed_store().await;
        let (issuer, other, asking) = (Uuid::from_u128(20), Uuid::from_u128(21), Uuid::from_u128(22));
        let (keys, sealing) = sealing_handle(&raw, &units, issuer).await;
        record_punctured(sealing.as_ref(), "test", issuer, 9).await.unwrap();
        record_logged_puncture(sealing.as_ref(), "test", issuer, 9, other).await.unwrap();
        keys.publish().await.unwrap();

        let src = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer), 9u64, other.simple())).unwrap();
        let dst = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer), 9u64, asking.simple())).unwrap();
        let ciphertext = raw.read_object(&src, ObjectRead::Whole).await.unwrap();
        raw.put(&dst, ciphertext).await.unwrap();

        let err = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap_err();
        assert!(matches!(err.code.as_str(), "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{err:?}");
    }

    #[tokio::test]
    async fn unlogged_punctures_passes_over_another_databases_sibling_unopened() {
        use rtdb_store::ObjectStore as _;
        let (raw, units) = sealed_store().await;
        let (issuer, other, asking) = (Uuid::from_u128(30), Uuid::from_u128(31), Uuid::from_u128(32));
        let (keys, sealing) = sealing_handle(&raw, &units, issuer).await;
        record_punctured(sealing.as_ref(), "test", issuer, 12).await.unwrap();
        keys.publish().await.unwrap();

        let other_sibling = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer), 12u64, other.simple())).unwrap();
        raw.put(&other_sibling, Bytes::from_static(b"unopenable plant for another db")).await.unwrap();

        let unlogged = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap();
        assert_eq!(unlogged.iter().collect::<Vec<_>>(), vec![12]);
    }

    #[tokio::test]
    async fn unlogged_punctures_omits_a_deleted_base_without_error() {
        use rtdb_store::ObjectStore as _;
        let (raw, units) = sealed_store().await;
        let (issuer, asking) = (Uuid::from_u128(40), Uuid::from_u128(41));
        let (keys, sealing) = sealing_handle(&raw, &units, issuer).await;
        record_punctured(sealing.as_ref(), "test", issuer, 15).await.unwrap();
        keys.publish().await.unwrap();

        let base = ObjectKey::new(format!("{}/{:016x}", punctured_prefix("test", issuer), 15u64)).unwrap();
        raw.delete(&base).await.unwrap();

        let unlogged = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap();
        assert!(unlogged.is_empty());
    }

    #[tokio::test]
    async fn unlogged_punctures_aborts_on_malformed_or_extra_segment_keys() {
        use rtdb_store::ObjectStore as _;
        let (raw, units) = sealed_store().await;
        let (issuer, asking) = (Uuid::from_u128(50), Uuid::from_u128(51));
        let extra = ObjectKey::new(format!("{}/{:016x}/{}/extra", punctured_prefix("test", issuer), 1u64, asking.simple())).unwrap();
        raw.put(&extra, Bytes::new()).await.unwrap();

        let err = unlogged_punctures(units.as_ref(), "test", issuer, asking).await.unwrap_err();
        assert_eq!(err.code, "rtdb.multi/erase-ledger");
    }
}
