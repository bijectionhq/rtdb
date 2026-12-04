//! A database's erase ledger (IDEAL §6.2 step 1): one create-only entry per erase it admitted, naming the subjects'
//! `iid`s by table, the admission time `t_e` and the legal deadline `erase_by`. Its writer writes an entry before the
//! erase is acknowledged.
//!
//! Nothing copies an entry. The issuer's compaction masks its own entries; a descendant reads every ancestor's entries
//! by reference; the issuer's erase job reads its own to find what each erase reached in it and in every descendant.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_directory::{Db, MaskingMark, Registers};
use rtdb_storage::sealing::keyrings::{L_KEY, LeaseClock};
use rtdb_index::{LineageErasures, fold_meta::SourceCursor, footprint::ErasedSubjects};
use rtdb_maintenance::jobs::LedgerMark;
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, ErasePredicate, Iid, Result, TableRef, Timestamp, kernel::Pos};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::erase_predicate::{PredicateErase, ReadResolve, Resolutions, Resolver};

/// The subjects one ledger page holds, which bounds what a merge holds of each erase it masks.
pub(crate) const LEDGER_PAGE_SUBJECTS: usize = 4096;

/// What one erased iid costs a database's read of its chain's ledgers: the iid, its `t_e` and the map's node share.
pub const SUBJECT_BYTES: u64 = 64;

/// The code a writer refuses a job's output with once a ledger of its chain holds an entry newer than the job was
/// planned against.
pub(crate) const OVERTAKEN: &str = "rtdb/publish-ledger-overtaken";

pub(crate) fn overtaken_refusal() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::Conflict, OVERTAKEN,
        "An erase ledger of the lineage chain holds an entry newer than the job was planned against; it is planned again")
}

/// Refuses `Overloaded{erase}` once `subjects` erased iids cost more than `limit` bytes.
fn within(subjects: usize, limit: u64) -> Result<()> {
    let bytes = (subjects as u64).saturating_mul(SUBJECT_BYTES);
    if bytes > limit {
        return Err(Anomaly::overloaded_with(rtdb_types::OverloadCause::Erase,
            format!("The lineage chain's erase ledgers hold {bytes} bytes of erased iids, above the {limit} a database holds")));
    }
    Ok(())
}

/// One erase: the tables it removed subjects from, each with how many pages of them the entry holds, and its scope:
/// the issuer and every descendant its lineage manifests named when the entry was written.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub(crate) tables: Vec<(TableRef, u32)>,
    pub(crate) t_e: Timestamp,
    pub(crate) erase_by: Timestamp,
    pub(crate) scope: Vec<[u8; 16]>,
    /// For an erase by predicate, the digest of the request's key, which names its sealed predicate.
    pub(crate) predicate: Option<[u8; 32]>,
    /// The issuer's external source cursor at the erase: an ingest that reads a row below it again drops the row the
    /// erase matched, so a replay resurrects nothing the erase removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) source_cursor: Option<SourceCursor>,
}

impl Entry {
    pub(crate) fn scope(&self) -> Vec<Uuid> {
        self.scope.iter().copied().map(Uuid::from_bytes).collect()
    }
}

/// Up to [`LEDGER_PAGE_SUBJECTS`] of one table's erased `iid`s, ascending, every one above the page before.
#[derive(Serialize, Deserialize)]
struct Page {
    iids: Vec<[u8; 16]>,
}

/// The directory of `issuer`'s entries in `domain`.
fn entries(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/{}", issuer.simple())
}

/// Every prefix `issuer`'s ledger lives under in `domain`, which its disposal sweeps once no descendant reads it.
pub(crate) fn prefixes(domain: &str, issuer: Uuid) -> [String; 13] {
    [entries(domain, issuer), revocations(domain, issuer), format!("data/{domain}/erase-ledger/pages/{}", issuer.simple()),
        format!("data/{domain}/erase-ledger/covered/{}", issuer.simple()), selectors(domain, issuer), selections(domain, issuer),
        frames(domain, issuer), attempts(domain, issuer), predicates(domain, issuer), resolved(domain, issuer),
        format!("data/{domain}/erase-ledger/audited/{}", issuer.simple()), punctured_prefix(domain, issuer), unjudged_prefix(domain, issuer)]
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

#[cfg(test)]
thread_local! {
    /// The LISTs of an erase ledger's entries or revocation records on this thread, which a current-thread test counts
    /// as its own.
    pub(crate) static LEDGER_LISTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The masking marks read on this thread.
    pub(crate) static MARK_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn counted(counter: &'static std::thread::LocalKey<std::cell::Cell<u64>>) {
    counter.with(|count| count.set(count.get() + 1));
}

/// Passive: one read's re-read of its ancestors' masking past the marks its lineage erasures were read under. Each
/// call reads every ancestor's mark once afresh and re-reads only the ledgers whose mark moved.
pub(crate) struct AncestorRemask {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) marks: MaskingMarks,
    pub(crate) own: Uuid,
    pub(crate) ledgers: LedgerMark,
    pub(crate) revocations: RevocationMark,
    pub(crate) limit: u64,
}

#[async_trait::async_trait]
impl rtdb_index::lineage_erasures::Remask for AncestorRemask {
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
pub(crate) enum AncestorMarks {
    /// As this node read it within [`L_KEY`]: a read's, a flush cut's or the mirror's.
    Leased,
    /// Afresh: a flush cut's and a root's, so no object written holds a version an acknowledged erase hides, and a pass a
    /// due item drives, which nothing re-arms if it misses the masking it was armed for.
    Fresh,
}

/// Proof that `origin`'s custody revocations through `revocation` are recorded and visible to every reader: made only
/// from a fresh read of `origin`'s masking mark, or, in a domain without marks, from its revocation records as listed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MaskedThrough {
    origin: Uuid,
    revocation: Option<u64>,
}

impl MaskedThrough {
    pub(crate) fn origin(&self) -> Uuid { self.origin }

    /// Whether a reader that meets a key `origin`'s revocation at `position` destroyed finds the revocation explaining it.
    pub(crate) fn covers(&self, origin: Uuid, position: u64) -> bool {
        self.origin == origin && self.revocation.is_some_and(|through| through >= position)
    }

    /// `origin`'s revocations as its masking mark names them, read afresh, or as its records list them where `marks` is
    /// `None`.
    pub(crate) async fn of(marks: Option<&MaskingMarks>, store: &dyn ObjectStore, domain: &str, origin: Uuid) -> Result<Self> {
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
pub(crate) struct MaskingMarks {
    registers: Registers,
    domain: String,
    clock: Arc<dyn LeaseClock>,
    /// Each database's mark as last read, with the end of its lease.
    held: Arc<std::sync::Mutex<BTreeMap<Uuid, (MaskingMark, Duration)>>>,
}

impl MaskingMarks {
    pub(crate) fn new(registers: Registers, domain: String, clock: Arc<dyn LeaseClock>) -> Self {
        Self { registers, domain, clock, held: Arc::default() }
    }

    /// `db`'s mark as read within [`L_KEY`], else read afresh: what a descendant reads of an ancestor's masking.
    pub(crate) async fn leased(&self, db: Uuid) -> Result<MaskingMark> {
        let held = self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&db).copied();
        match held.filter(|(_, until)| self.clock.now() < *until) {
            Some((mark, _)) => Ok(mark),
            None => self.fresh(db).await,
        }
    }

    /// `db`'s mark read afresh, which the leases of this node's later reads start from.
    pub(crate) async fn fresh(&self, db: Uuid) -> Result<MaskingMark> {
        let started = self.clock.now();
        let mark = self.read(db).await?;
        self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(db, (mark, started + L_KEY));
        Ok(mark)
    }

    /// `db`'s mark; a database whose mark was never written reads as having masked nothing.
    pub(crate) async fn read(&self, db: Uuid) -> Result<MaskingMark> {
        #[cfg(test)]
        counted(&MARK_READS);
        Ok(self.registers.masking_mark(&self.domain, Db(db)).await?.map(|mark| mark.value).unwrap_or_default())
    }

    pub(crate) async fn advance(&self, db: Uuid, to: MaskingMark) -> Result<()> {
        self.registers.advance_masking_mark(&self.domain, Db(db), to).await
    }

    /// Advances `db`'s mark to the newest entry and record its ledgers hold, for a writer that may have stopped between
    /// writing one and advancing the mark.
    pub(crate) async fn repair(&self, store: &dyn ObjectStore, db: Uuid) -> Result<()> {
        let erase = listed(store, &self.domain, db).await?.last().copied();
        let revocation = revocations_listed(store, &self.domain, db).await?.last().copied();
        self.advance(db, MaskingMark { erase, revocation }).await
    }
}

/// The positions of `issuer`'s revocation records in `domain`, ascending.
pub(crate) async fn revocations_listed(store: &dyn ObjectStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
    rtdb_maintenance::storage_requests::record_ledger_list();
    #[cfg(test)]
    counted(&LEDGER_LISTS);
    let mut listed: Vec<u64> = store.list(Some(&ObjectKey::new(revocations(domain, issuer))?)).await?.into_iter()
        .filter_map(|object| u64::from_str_radix(object.key.as_str().rsplit('/').next()?, 16).ok())
        .collect();
    listed.sort_unstable();
    Ok(listed)
}

/// Records, through `sealing`, that `issuer`'s record at `position` revoked `groups`; create-only, so a retry, or a
/// racing writer's record of the same fold, stands.
pub(crate) async fn write_revocation(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, groups: Vec<[u8; 16]>) -> Result<()> {
    let mut bytes = Vec::new();
    ciborium::into_writer(&Revocation { groups }, &mut bytes).map_err(corrupt)?;
    match sealing.put(&revocation_key(domain, issuer, position)?, Bytes::from(bytes)).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Every custody group `issuer`'s revocation records at `positions` name.
async fn revoked_groups(store: &dyn ObjectStore, domain: &str, issuer: Uuid, positions: &[u64]) -> Result<BTreeSet<[u8; 16]>> {
    let mut groups = BTreeSet::new();
    for position in positions {
        let bytes = store.get(&revocation_key(domain, issuer, *position)?).await?;
        let Revocation { groups: revoked } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
        groups.extend(revoked);
    }
    Ok(groups)
}

/// Where the erase job records each landing of punctures for one of `issuer`'s erases that no keeper witness judged
/// against its deadline, `<position>/<landing>`, and beside it `<position>/<landing>.judged` once a later pass's
/// witness has.
fn unjudged_prefix(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/unjudged/{}", issuer.simple())
}

/// Records a landing of punctures for `issuer`'s erase at `position` that no witness judged; create-only.
pub(crate) async fn record_unjudged(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, landing: &str) -> Result<()> {
    put_once(store, &ObjectKey::new(format!("{}/{position:016x}/{landing}", unjudged_prefix(domain, issuer)))?).await
}

/// Records that a witness judged the landing `landing` of `issuer`'s erase at `position`; create-only.
pub(crate) async fn record_judged(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, landing: &str) -> Result<()> {
    put_once(store, &ObjectKey::new(format!("{}/{position:016x}/{landing}.judged", unjudged_prefix(domain, issuer)))?).await
}

/// The landings of punctures for `issuer`'s erase at `position` that no witness has judged yet.
pub(crate) async fn unjudged(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<Vec<String>> {
    let prefix = format!("{}/{position:016x}", unjudged_prefix(domain, issuer));
    let names: BTreeSet<String> = store.list(Some(&ObjectKey::new(prefix.clone())?)).await?.into_iter()
        .filter_map(|object| object.key.as_str().strip_prefix(&prefix)?.strip_prefix('/').map(str::to_owned)).collect();
    Ok(names.iter().filter(|name| !name.ends_with(".judged") && !names.contains(&format!("{name}.judged"))).cloned().collect())
}

/// Where the erase job records, for each of `issuer`'s erases, that its keyring swap punctured, and under it each
/// database whose log has carried a `Punctured` for it.
fn punctured_prefix(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/punctured/{}", issuer.simple())
}

/// Records that the erase job's swap for `issuer`'s erase at `position` punctured; create-only.
pub(crate) async fn record_punctured(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<()> {
    put_once(store, &ObjectKey::new(format!("{}/{position:016x}", punctured_prefix(domain, issuer)))?).await
}

/// Records that `database`'s log carries a `Punctured` for `issuer`'s erase at `position`; create-only.
pub(crate) async fn record_logged_puncture(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, database: Uuid) -> Result<()> {
    put_once(store, &ObjectKey::new(format!("{}/{position:016x}/{}", punctured_prefix(domain, issuer), database.simple()))?).await
}

/// The positions of `issuer`'s erases whose swap punctured and whose `Punctured` `database`'s log does not yet carry:
/// one listing of the issuer's puncture records.
pub(crate) async fn unlogged_punctures(store: &dyn ObjectStore, domain: &str, issuer: Uuid, database: Uuid) -> Result<Vec<u64>> {
    let prefix = punctured_prefix(domain, issuer);
    let (mut punctured, mut logged) = (BTreeSet::new(), BTreeSet::new());
    for object in store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
        let mut parts = object.key.as_str().strip_prefix(&prefix).unwrap_or_default().trim_start_matches('/').split('/');
        let Some(Ok(position)) = parts.next().map(|text| u64::from_str_radix(text, 16)) else { continue };
        match parts.next().map(Uuid::try_parse) {
            None => { punctured.insert(position); }
            Some(Ok(logged_by)) if logged_by == database => { logged.insert(position); }
            Some(_) => {}
        }
    }
    Ok(punctured.difference(&logged).copied().collect())
}

async fn put_once(store: &dyn ObjectStore, key: &ObjectKey) -> Result<()> {
    match store.put(key, Bytes::new()).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn selectors(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/selectors/{}", issuer.simple())
}

/// Where `issuer` records the selector digest of the erase request under the transaction key `key`: one object per
/// key, named by the key's digest so that no name holds the key, and holding the selector's digest.
fn selector_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", selectors(domain, issuer), super::tags::hex(&Sha256::digest(key))))?)
}

/// Claims `key` for the erase request whose selector digest is `digest`, create-only: of two requests racing under
/// one key, the second finds the first's record and refuses `rtdb/idempotency-key` unless it names the same rows.
pub(crate) async fn claim_selector(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], digest: [u8; 32]) -> Result<()> {
    let object = selector_key(domain, issuer, key)?;
    match store.put(&object, Bytes::copy_from_slice(&digest)).await {
        Ok(()) => Ok(()),
        Err(rtdb_storage::Error::ConflictingObject(_)) if store.get(&object).await?.as_ref() == digest => Ok(()),
        Err(rtdb_storage::Error::ConflictingObject(_)) => Err(Anomaly::new(rtdb_types::AnomalyCategory::Conflict,
            "rtdb/idempotency-key", "The key belongs to an erase of other rows")),
        Err(error) => Err(error.into()),
    }
}

/// Where `issuer` records what the erase request under `key` resolved to, beside its selector claim.
pub(crate) fn selection_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", selections(domain, issuer), super::tags::hex(&Sha256::digest(key))))?)
}

fn selections(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/selections/{}", issuer.simple())
}

/// Records `selection` for the erase request under `key` through `sealing`, create-only: a racing attempt's record
/// stands.
pub(crate) async fn record_selection(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], selection: Bytes) -> Result<()> {
    match sealing.put(&selection_key(domain, issuer, key)?, selection).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// What the erase request under `key` resolved to, or `None` while nothing is recorded.
pub(crate) async fn selection(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<Bytes>> {
    match store.get(&selection_key(domain, issuer, key)?).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn attempts(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/attempts/{}", issuer.simple())
}

fn attempt_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", attempts(domain, issuer), super::tags::hex(&Sha256::digest(key))))?)
}

/// Records, through `sealing` and before the erase request under `key` transacts, the head position `from` it commits
/// above, create-only: the first attempt's record stands, so a retry looks for a commit from the earliest attempt on.
pub(crate) async fn record_attempt(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], from: u64) -> Result<()> {
    match sealing.put(&attempt_key(domain, issuer, key)?, Bytes::copy_from_slice(&from.to_be_bytes())).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The head position the first attempt of the erase request under `key` recorded, or `None` where none transacted.
pub(crate) async fn attempt(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<u64>> {
    match store.get(&attempt_key(domain, issuer, key)?).await {
        Ok(bytes) => <[u8; 8]>::try_from(bytes.as_ref()).map(|from| Some(u64::from_be_bytes(from)))
            .map_err(|_| Anomaly::fault("rtdb/erase-attempt", "An erase attempt's recorded position is not 8 bytes")),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn frames(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/frames/{}", issuer.simple())
}

/// Where `issuer` records the frame digest of the cut the erase request under `key` answered, beside its selection.
fn frame_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", frames(domain, issuer), super::tags::hex(&Sha256::digest(key))))?)
}

/// Records `frame`, the digest of the frame at the cut the erase request under `key` answered (empty at position zero),
/// through `sealing`, create-only: a racing attempt's record stands.
pub(crate) async fn record_frame(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], frame: Bytes) -> Result<()> {
    match sealing.put(&frame_key(domain, issuer, key)?, frame).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The frame digest [`record_frame`] recorded for the erase request under `key`, or `None` while it has not answered.
pub(crate) async fn frame(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<Bytes>> {
    match store.get(&frame_key(domain, issuer, key)?).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn predicates(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/predicates/{}", issuer.simple())
}

/// Where `issuer` records the sealed predicate of its erase request whose key digests to `request`.
fn predicate_key(domain: &str, issuer: Uuid, request: [u8; 32]) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{}", predicates(domain, issuer), super::tags::hex(&request)))?)
}

/// Records, through `sealing`, the predicate of `issuer`'s erase request `request` sealed under its predicate key;
/// create-only, so a retry's sealing of the same predicate leaves the first standing.
pub(crate) async fn record_predicate(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, request: [u8; 32], sealed: Bytes) -> Result<()> {
    match sealing.put(&predicate_key(domain, issuer, request)?, sealed).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The sealed predicate of `issuer`'s erase request `request`, or `None` for a request that named none.
pub(crate) async fn sealed_predicate(store: &dyn ObjectStore, domain: &str, issuer: Uuid, request: [u8; 32]) -> Result<Option<Bytes>> {
    match store.get(&predicate_key(domain, issuer, request)?).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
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
pub(crate) async fn record_resolution(
    sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, database: Uuid, resolver: Resolver, iids: &BTreeSet<Iid>,
) -> Result<()> {
    let cut = match resolver {
        Resolver::Writer => None,
        Resolver::Root { cut, .. } => Some(cut),
    };
    let mut bytes = Vec::new();
    ciborium::into_writer(&Resolution { iids: iids.iter().map(|iid| iid.0).collect(), cut }, &mut bytes).map_err(corrupt)?;
    match sealing.put(&resolution_key(domain, issuer, position, database, resolver)?, Bytes::from(bytes)).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Every resolution recorded for `issuer`'s predicate erase at `position`.
pub(crate) async fn resolutions(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<Resolutions> {
    let prefix = format!("{}/{position:016x}", resolved(domain, issuer));
    let mut resolutions = Resolutions::default();
    for object in store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
        let mut parts = object.key.as_str().strip_prefix(&prefix).unwrap_or_default().trim_start_matches('/').split('/');
        let Some(Ok(database)) = parts.next().map(Uuid::try_parse) else { continue };
        let through = match parts.next().map(|text| u64::from_str_radix(text, 16)) {
            None => None,
            Some(Ok(through)) => Some(through),
            Some(Err(_)) => continue,
        };
        let bytes = store.get(&object.key).await?;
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

/// Where the erase job records, for `issuer`'s erase at `position`, each database it covered and through which root.
/// Coverage is per database and per root: a database whose newer root the job has not yet walked is not covered by an
/// older record, so a flush of rows at or below `t_e` that lands after a pass is walked by the next one.
fn covered_prefix(domain: &str, issuer: Uuid, position: u64) -> String {
    format!("data/{domain}/erase-ledger/covered/{}/{position:016x}", issuer.simple())
}

/// The newest root through which the erase job covered each database for `issuer`'s erase at `position`.
pub(crate) async fn covered(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<BTreeMap<Uuid, u64>> {
    let prefix = covered_prefix(domain, issuer, position);
    let mut covered: BTreeMap<Uuid, u64> = BTreeMap::new();
    for object in store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
        let mut parts = object.key.as_str().strip_prefix(&prefix).unwrap_or_default().trim_start_matches('/').split('/');
        let (Some(Ok(database)), Some(Ok(through))) = (parts.next().map(Uuid::try_parse), parts.next().map(|text| u64::from_str_radix(text, 16)))
        else { continue };
        let newest = covered.entry(database).or_default();
        *newest = (*newest).max(through);
    }
    Ok(covered)
}

/// Records, through `sealing`, that the erase job covered `database` through its root at `through`.
pub(crate) async fn record_covered(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, database: Uuid, through: u64) -> Result<()> {
    let key = ObjectKey::new(format!("{}/{}/{through:016x}", covered_prefix(domain, issuer, position), database.simple()))?;
    match sealing.put(&key, Bytes::new()).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Where the audit records, for `issuer`'s erase at `position`, each object it read and found no subject version at or
/// below `t_e` in. An object is immutable, so the record holds for good and a later pass of the audit resumes past it.
fn audited_prefix(domain: &str, issuer: Uuid, position: u64) -> String {
    format!("data/{domain}/erase-ledger/audited/{}/{position:016x}", issuer.simple())
}

/// The name an audited object is recorded under: its key's digest, so that no record name holds an object key.
pub(crate) fn audited_name(object: &ObjectKey) -> String {
    use sha2::{Digest as _, Sha256};
    super::tags::hex(&Sha256::digest(object.as_str().as_bytes()))
}

/// Every object the audit of `issuer`'s erase at `position` has read clean, by [`audited_name`].
pub(crate) async fn audited(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<BTreeSet<String>> {
    let prefix = audited_prefix(domain, issuer, position);
    Ok(store.list(Some(&ObjectKey::new(prefix.clone())?)).await?.into_iter()
        .filter_map(|object| object.key.as_str().strip_prefix(&prefix).map(|name| name.trim_start_matches('/').to_owned()))
        .collect())
}

/// Records, through `sealing`, that the audit of `issuer`'s erase at `position` read the object `name` clean.
pub(crate) async fn record_audited(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, name: &str) -> Result<()> {
    let key = ObjectKey::new(format!("{}/{name}", audited_prefix(domain, issuer, position)))?;
    match sealing.put(&key, Bytes::new()).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Pages live outside the entry directory, so that a listing of it names only entries.
fn page_key(domain: &str, issuer: Uuid, position: u64, table: usize, page: u32) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("data/{domain}/erase-ledger/pages/{}/{position:016x}/{table:08x}.{page:08x}", issuer.simple()))?)
}

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.multi/erase-ledger", error.to_string())
}

/// The positions of `issuer`'s entries in `domain`, ascending.
pub(crate) async fn listed(store: &dyn ObjectStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
    rtdb_maintenance::storage_requests::record_ledger_list();
    #[cfg(test)]
    counted(&LEDGER_LISTS);
    let mut listed: Vec<u64> = store.list(Some(&ObjectKey::new(entries(domain, issuer))?)).await?.into_iter()
        .filter_map(|object| u64::from_str_radix(object.key.as_str().rsplit('/').next()?, 16).ok())
        .collect();
    listed.sort_unstable();
    Ok(listed)
}

pub(crate) async fn entry(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<Entry> {
    let bytes = store.get(&entry_key(domain, issuer, position)?).await?;
    ciborium::from_reader(bytes.as_ref()).map_err(corrupt)
}

async fn page(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, table: usize, page: u32) -> Result<Vec<Iid>> {
    let bytes = store.get(&page_key(domain, issuer, position, table, page)?).await?;
    let Page { iids } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
    Ok(iids.into_iter().map(Iid).collect())
}

/// Every subject of `issuer`'s erase at `position`, with its admission time: the iids its entry names and, for an erase
/// by predicate, those of every resolution recorded for it, each of which names an entity the predicate holds.
pub(crate) async fn subjects(store: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64) -> Result<(Entry, ErasedSubjects)> {
    let entry = entry(store, domain, issuer, position).await?;
    let mut tables: BTreeMap<TableRef, BTreeSet<Iid>> = BTreeMap::new();
    for (index, (table, pages)) in entry.tables.iter().enumerate() {
        for number in 0..*pages {
            tables.entry(table.clone()).or_default().extend(page(store, domain, issuer, position, index, number).await?);
        }
    }
    if entry.predicate.is_some() {
        let table = predicate_table(&entry)?;
        tables.entry(table.clone()).or_default().extend(resolutions(store, domain, issuer, position).await?.all());
    }
    let subjects = ErasedSubjects { t_e: entry.t_e, tables };
    Ok((entry, subjects))
}

/// The one table an erase by predicate names.
pub(crate) fn predicate_table(entry: &Entry) -> Result<&TableRef> {
    match entry.tables.as_slice() {
        [(table, _)] => Ok(table),
        _ => Err(corrupt("An erase by predicate names other than one table")),
    }
}

/// Writes `issuer`'s entry for its erase at `position` through `sealing`, a writer under a publication keyring of the
/// issuer's fork family; the pages go first, so that a listed entry is complete. A retry rewrites the same bytes.
pub(crate) async fn write(
    sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, t_e: Timestamp, erase_by: Timestamp,
    erased: &[(TableRef, Iid)], scope: &[Uuid], predicate: Option<[u8; 32]>, source_cursor: Option<SourceCursor>,
) -> Result<()> {
    let mut by_table: BTreeMap<TableRef, Vec<Iid>> = BTreeMap::new();
    for (table, iid) in erased {
        by_table.entry(table.clone()).or_default().push(*iid);
    }
    let mut tables = Vec::new();
    for (index, (table, mut iids)) in by_table.into_iter().enumerate() {
        iids.sort_unstable();
        iids.dedup();
        let chunks = iids.chunks(LEDGER_PAGE_SUBJECTS);
        let count = u32::try_from(chunks.len()).map_err(corrupt)?;
        for (number, chunk) in (0..count).zip(chunks) {
            let mut bytes = Vec::new();
            ciborium::into_writer(&Page { iids: chunk.iter().map(|iid| iid.0).collect() }, &mut bytes).map_err(corrupt)?;
            sealing.put(&page_key(domain, issuer, position, index, number)?, Bytes::from(bytes)).await?;
        }
        tables.push((table, count));
    }
    let mut bytes = Vec::new();
    let scope = scope.iter().map(|database| *database.as_bytes()).collect();
    ciborium::into_writer(&Entry { tables, t_e, erase_by, scope, predicate, source_cursor }, &mut bytes).map_err(corrupt)?;
    sealing.put(&entry_key(domain, issuer, position)?, Bytes::from(bytes)).await?;
    Ok(())
}

/// Passive: one database's read of its lineage chain's erase ledgers (IDEAL §4), each ledger's erases cached by its
/// newest entry so that a refresh re-reads only a ledger that gained one, and bounded by `erase_ledger_bytes`. Its
/// database owns it and nobody waits on it.
#[derive(Debug, Default)]
pub(crate) struct LedgerReads {
    ledgers: BTreeMap<Uuid, (Option<u64>, LineageErasures)>,
    /// Each ancestor's custody revocations, by its newest record: groups its rows of every fork read as absent.
    revocations: BTreeMap<Uuid, (Option<u64>, BTreeSet<[u8; 16]>)>,
    current: Option<Arc<LineageErasures>>,
}

impl LedgerReads {
    /// The erases of the chain as of the last refresh.
    pub(crate) fn current(&self) -> Arc<LineageErasures> {
        self.current.clone().unwrap_or_else(LineageErasures::none)
    }

    /// The newest entry of each ledger of the chain as of the last refresh.
    pub(crate) fn mark(&self) -> LedgerMark {
        LedgerMark(self.ledgers.iter().map(|(db, (newest, _))| (*db.as_bytes(), *newest)).collect())
    }

    /// [`Self::mark`], once the ledgers have been read at all.
    pub(crate) fn read_mark(&self) -> Option<LedgerMark> {
        self.current.as_ref().map(|_| self.mark())
    }

    /// The newest revocation record of each ancestor of the chain as of the last refresh, once the ledgers have been
    /// read at all: a head masked under it has every ancestor revocation up to there.
    pub(crate) fn revocation_mark(&self) -> Option<RevocationMark> {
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
    pub(crate) async fn refresh(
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
pub(crate) trait PredicateResolver: Send + Sync {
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
    let predicate = resolver.open(issuer, request, &sealed).await?.ok_or_else(|| Anomaly::fault(PREDICATE_SPENT,
        format!("The predicate key of the erase at {position} was destroyed before every database of its scope resolved it")))?;
    let table = predicate_table(entry)?;
    let iids = resolver.resolve(table, &predicate).await?;
    if record {
        resolver.record(issuer, position, &iids).await?;
    }
    Ok(ErasedSubjects { t_e: entry.t_e, tables: BTreeMap::from([(table.clone(), iids)]) })
}

/// The fault of a database that has to resolve a predicate whose key is already destroyed.
pub(crate) const PREDICATE_SPENT: &str = "rtdb.multi/erase-predicate-spent";

/// The newest custody revocation record of each ancestor of a chain, apart from [`LedgerMark`], which marks erase
/// entries for the jobs planned against them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RevocationMark(Vec<(Uuid, Option<u64>)>);

impl RevocationMark {
    /// The newest revocation record of `db` this mark records.
    fn newest(&self, db: Uuid) -> Option<u64> {
        self.0.iter().find(|(issuer, _)| *issuer == db).and_then(|(_, newest)| *newest)
    }

    /// Whether some database of `ledgers` has a masking mark past the entry `ledgers` records of it, or past the
    /// revocation record `self` records of it: `own`'s mark read afresh, each other's as leased.
    pub(crate) async fn marked_past(&self, marks: &MaskingMarks, own: Uuid, ledgers: &LedgerMark) -> Result<bool> {
        for (db, newest) in &ledgers.0 {
            let db = Uuid::from_bytes(*db);
            let mark = if db == own { marks.read(db).await? } else { marks.leased(db).await? };
            let revoked = self.0.iter().find(|(issuer, _)| *issuer == db).map(|(_, newest)| *newest);
            if mark.erase > *newest || revoked.is_some_and(|revoked| mark.revocation > revoked) { return Ok(true); }
        }
        Ok(false)
    }

    /// Whether some ancestor this mark names holds a revocation record newer than the mark records.
    pub(crate) async fn overtaken(&self, store: &dyn ObjectStore, domain: &str) -> Result<bool> {
        for (db, newest) in &self.0 {
            if revocations_listed(store, domain, *db).await?.last().copied() > *newest { return Ok(true); }
        }
        Ok(false)
    }
}

/// The newest entry of each ledger of `chain` now.
pub(crate) async fn mark(store: &dyn ObjectStore, domain: &str, chain: &[Uuid]) -> Result<LedgerMark> {
    let mut mark = Vec::with_capacity(chain.len());
    for db in chain {
        mark.push((*db.as_bytes(), listed(store, domain, *db).await?.last().copied()));
    }
    mark.sort_unstable();
    Ok(LedgerMark(mark))
}

/// Whether some ledger of `chain` holds an entry newer than `mark` records.
pub(crate) async fn overtaken(store: &dyn ObjectStore, domain: &str, chain: &[Uuid], mark: &LedgerMark) -> Result<bool> {
    for db in chain {
        let newest = listed(store, domain, *db).await?.last().copied();
        if newest > mark.newest(*db.as_bytes()) { return Ok(true); }
    }
    Ok(false)
}

/// The erases of every ledger of `chain`, read whole: what a job built against them applies.
/// Refuses `Overloaded{erase}` once they cost more than `limit` bytes.
pub(crate) async fn chain_erasures(store: &dyn ObjectStore, domain: &str, chain: &[Uuid], mark: &LedgerMark, limit: u64) -> Result<LineageErasures> {
    let mut erased = LineageErasures::default();
    for db in chain {
        let through = mark.newest(*db.as_bytes());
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
pub(crate) struct LedgerErasures {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) domain: String,
    pub(crate) database: Uuid,
    pub(crate) ancestors: Vec<rtdb_index::fold_meta::Ancestor>,
}

impl LedgerErasures {
    /// The database whose entry the shared position `at` names.
    fn owner(&self, at: Pos) -> Uuid {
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
impl rtdb_maintenance::ErasedSource for LedgerErasures {
    async fn erases(&self, table: &TableRef, since: Pos, through: Pos) -> Result<Option<Vec<rtdb_maintenance::Erased>>> {
        let mut erases = Vec::new();
        for (database, shared) in self.chain() {
            for position in listed(self.store.as_ref(), &self.domain, database).await? {
                if position <= since.0 || position > through.0.min(shared) { continue; }
                let Entry { tables, predicate, .. } = entry(self.store.as_ref(), &self.domain, database, position).await?;
                if let Some((_, pages)) = tables.into_iter().find(|(erased, _)| erased == table) {
                    // An erase by predicate's recorded resolutions read as one page past the entry's own.
                    let pages = pages + u32::from(predicate.is_some());
                    erases.push(rtdb_maintenance::Erased { at: Pos(position), pages });
                }
            }
        }
        erases.sort_unstable_by_key(|erased| erased.at);
        Ok(Some(erases))
    }

    async fn subjects(&self, table: &TableRef, at: Pos, number: u32) -> Result<Vec<Iid>> {
        let owner = self.owner(at);
        let Entry { tables, predicate, .. } = entry(self.store.as_ref(), &self.domain, owner, at.0).await?;
        let index = tables.iter().position(|(erased, _)| erased == table)
            .ok_or_else(|| corrupt(format!("The erase ledger entry at {} names no {table}", at.0)))?;
        if predicate.is_some() && number == tables[index].1 {
            return Ok(resolutions(self.store.as_ref(), &self.domain, owner, at.0).await?.all().into_iter().collect());
        }
        page(self.store.as_ref(), &self.domain, owner, at.0, index, number).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn of_two_requests_racing_under_one_key_only_the_first_selector_claims_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(rtdb_store::MemoryStore::default());
        let issuer = Uuid::from_u128(7);
        let (first, second) = tokio::join!(
            claim_selector(store.as_ref(), "domain", issuer, b"key", [1; 32]),
            claim_selector(store.as_ref(), "domain", issuer, b"key", [2; 32]),
        );
        let refused = match (first, second) {
            (Ok(()), Err(refused)) | (Err(refused), Ok(())) => refused,
            outcomes => panic!("exactly one racing request claims the key, got {outcomes:?}"),
        };
        assert_eq!((refused.category, refused.code.as_str()), (rtdb_types::AnomalyCategory::Conflict, "rtdb/idempotency-key"));

        let winner = store.get(&selector_key("domain", issuer, b"key").unwrap()).await.unwrap();
        claim_selector(store.as_ref(), "domain", issuer, b"key", winner.as_ref().try_into().unwrap()).await
            .expect("a retry of the claiming request names the same rows");
        claim_selector(store.as_ref(), "domain", issuer, b"other key", [2; 32]).await.expect("another key is unclaimed");
    }
}
