//! The erase job (IDEAL §6.2 steps 2–5): for each erase in a database's ledger, the issuer's pool nodes patch every
//! page a version at or below the erase's `t_e` reached, in the issuer and in every descendant, and puncture what no
//! database outside the issuer's subtree still reads. No database wakes: the job reads roots, catalogs and keyrings,
//! and writes only objects and keyrings under the domain.
//!
//! A reached page is re-encoded with each erased version replaced by an erase slot, at its original's length, into a
//! page patch; a successor scoped to the issuer names that patch page on the page it replaces, which is punctured. The
//! file's metadata, rebuilt over the patched pages without its column sketches, is published under a fresh name and
//! named by a successor on the first page of the metadata it replaces, which with the file's derived files is punctured
//! whole. The issuer and its descendants read the file through [`LineageSuccessors`], every other database reads it as
//! stored, and every page no erase reached reads as stored for all of them.

pub(crate) mod audit;
pub(crate) mod patch;
pub(crate) mod plan;
mod page_values;
mod swap;

use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_store::ObjectStore as _;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::log::proto::publication;
use rtdb_columnar::object_keys::{TableSlug, published_object_key};
use rtdb_fold_persisted::inventory::CatalogTrie;
use rtdb_fold_persisted::pages::Successors;
use rtdb_store::{key::ObjectKey, error::SUCCESSOR_MOVED};
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_unit_store::page_view::{PageView, PatchPage};
use rtdb_unit_store::keyrings::{KeyringRead, PublicationKeys, Successor};
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp}, rtdb_budget::kernel::{ObjectName, UnitSeal}};
use rtdb_log::WitnessSource as _;
use uuid::Uuid;

use self::audit::{AuditRecord, EraseAudit, ErasureAudit, record_coverage};
use self::patch::{PatchKind, read_metadata_patch};
use self::plan::{ErasePlan, Erased, family};
use self::swap::EraseSwap;
use super::{collector::Collector, erase_progress};
use rtdb_fold_persisted::ledger::erase_ledger;

/// The most successors a read follows from one page: each erase of a lineage adds at most one link per database.
const SUCCESSOR_CHAIN: usize = 64;

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.multi/erasure-patch", error.to_string())
}

/// The issuer and ledger position of the erase whose patch is `patch`.
pub(crate) fn condemned_by(patch: &str) -> Option<(Uuid, u64)> {
    let (_, rest) = patch.split_once("/patches/")?;
    let (issuer, name) = rest.split_once('/')?;
    let (position, _) = name.split_once('-')?;
    Some((Uuid::try_parse(issuer).ok()?, u64::from_str_radix(position, 16).ok()?))
}

/// The earliest `erase_by` of the erases that condemned `file`, a sealed object: those whose successors any of its
/// pages names in its keyring, read fresh. `None` for an object no erase patched.
pub(crate) async fn condemned_until(store: &dyn ObjectStore, units: &UnitStore, domain: &str, file: &ObjectKey) -> Result<Option<Timestamp>> {
    let header = units.header_of(file).await?;
    let mut until = None;
    for (_, successor) in units.keys().fresh_object_successors(file, header.seal, header.page_count()).await? {
        let Some((issuer, position)) = condemned_by(&successor.patch) else { continue };
        let erase_by = erase_ledger::entry(store, domain, issuer, position).await?.erase_by;
        until = Some(until.map_or(erase_by, |until: Timestamp| until.min(erase_by)));
    }
    Ok(until)
}

/// Every prefix `issuer`'s patches live under in `domain`.
pub(crate) fn patch_prefix(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/patches/{}", issuer.simple())
}

/// `object` as its key and seal, where it is sealed.
fn sealed_object(object: Option<&publication::PhysicalObject>) -> Result<Option<(ObjectKey, UnitSeal, u32)>> {
    let Some(object) = object else { return Ok(None) };
    let Some(sealed) = object.sealed.as_ref() else { return Ok(None) };
    let Some(seal) = sealed.seal() else { return Ok(None) };
    let name: ObjectName = object.name.clone().ok_or_else(|| corrupt("an object without a name"))?.try_into()?;
    Ok(Some((ObjectKey::new(published_object_key(name)?)?, seal, sealed.page_count())))
}

/// The data object of `file` an erase or its audit reaches, as its key, seal and page count; `None` for a file with no
/// data object. A data object stored unsealed refuses and raises [`ErasureIncident::Unsealed`].
pub(crate) fn data_object(file: &publication::File) -> Result<Option<(ObjectKey, UnitSeal, u32)>> {
    let Some(data) = &file.data else { return Ok(None) };
    match sealed_object(Some(data))? {
        Some(sealed) => Ok(Some(sealed)),
        None => Err(unsealed(data)),
    }
}

/// The refusal of an erase or audit that reaches `object` stored unsealed: no puncture can make it unreadable, so the
/// erase cannot complete. Raised as [`ErasureIncident::Unsealed`].
fn unsealed(object: &publication::PhysicalObject) -> Anomaly {
    let object = object.name.clone().and_then(|name| ObjectName::try_from(name).ok())
        .and_then(|name| published_object_key(name).ok()).unwrap_or_else(|| "an unnamed object".to_owned());
    let incident = ErasureIncident::Unsealed { object };
    incident.raise();
    ErasureIncident::failure(&[incident])
}

/// The successors one database follows: those scoped to it, to any of its ancestors, or to a lost database id's
/// successor it descends from through a declared loss, nearest first.
pub(crate) struct LineageSuccessors {
    store: Arc<dyn ObjectStore>,
    units: UnitStore,
    database: Uuid,
    ancestors: Vec<Uuid>,
    /// The reading database, then its lineage chain through losses, read from the declared losses on first follow.
    lineage: tokio::sync::OnceCell<Vec<[u8; 16]>>,
    read: KeyringRead,
}

impl LineageSuccessors {
    /// The successors `database` follows, whose ancestors `meta`, its fold metadata, records: a pre-loss sibling fork
    /// of a lost database follows the successors its declared successor's erases scope to it.
    pub(crate) fn of(store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid, meta: &rtdb_fold_persisted::meta::FoldMeta) -> Self {
        let ancestors = meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        Self { store, units, database, ancestors, lineage: tokio::sync::OnceCell::new(), read: KeyringRead::Leased }
    }

    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved, read
    /// from the key home past every lease: the erase job and its audit decide which leaf a patch replaces from them.
    pub(crate) fn resolved(store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Self {
        Self {
            store, units, database, ancestors: chain.to_vec(), lineage: tokio::sync::OnceCell::new_with(Some(follows(database, chain))),
            read: KeyringRead::Fresh,
        }
    }

    async fn lineage(&self) -> Result<&[[u8; 16]]> {
        self.lineage.get_or_try_init(|| async {
            let seeds = std::iter::once(self.database).chain(self.ancestors.iter().copied());
            let lost = rtdb_unit_store::crypt::lineage::loss_links(self.store.as_ref(), seeds).await?;
            let chain = rtdb_unit_store::crypt::lineage::through_losses(self.database, self.ancestors.clone(), &lost);
            Ok::<_, Anomaly>(std::iter::once(self.database).chain(chain).map(|db| *db.as_bytes()).collect())
        }).await.map(Vec::as_slice)
    }

    /// `found`, a leased read of `object`'s keyring. Collection punctures what it deletes, so a reader still on a
    /// collected root meets the puncture first; the object's absence is what lets that read restart.
    async fn leased<T>(&self, object: &ObjectKey, found: rtdb_store::error::Result<T>) -> Result<T> {
        match found {
            Err(punctured @ rtdb_store::error::Error::KeyPunctured { .. }) => match self.store.head(object).await {
                Err(missing @ rtdb_store::error::Error::MissingObject(_)) => Err(missing.into()),
                _ => Err(punctured.into()),
            },
            found => Ok(found?),
        }
    }

    /// The successor the reading database follows on page `page` of `object`.
    async fn successor(&self, object: &ObjectKey, seal: UnitSeal, page: u32) -> Result<Option<Successor>> {
        let lineage = self.lineage().await?;
        self.leased(object, self.units.keys().successor(object, seal, page, lineage, self.read).await).await
    }

    /// Each page of `object` the reading database reads from a patch, with the patch page it reads in its place:
    /// the page its successor names, followed through every successor recorded on that patch page in turn.
    async fn overlay(&self, object: &ObjectKey, seal: UnitSeal, pages: u32) -> Result<BTreeMap<u32, PatchPage>> {
        let lineage = self.lineage().await?;
        let mut seals: BTreeMap<ObjectKey, UnitSeal> = BTreeMap::new();
        let mut overlay = BTreeMap::new();
        for (page, successor) in self.leased(object, self.units.keys().page_successors(object, seal, pages, lineage, self.read).await).await? {
            let mut at = patch_page(&successor)?;
            for link in 0.. {
                if link == SUCCESSOR_CHAIN {
                    return Err(corrupt(format!("Page {page} of {object} links more than {SUCCESSOR_CHAIN} successors")));
                }
                let seal = match seals.get(&at.patch).copied() {
                    Some(seal) => seal,
                    None => {
                        let seal = self.units.seal_of(&at.patch).await?;
                        seals.insert(at.patch.clone(), seal);
                        seal
                    }
                };
                match self.successor(&at.patch, seal, at.page).await? {
                    Some(next) => at = patch_page(&next)?,
                    None => break,
                }
            }
            overlay.insert(page, at);
        }
        Ok(overlay)
    }
}

/// The scopes `database` follows a successor of, nearest first: itself, then `chain`, its lineage chain through losses.
fn follows(database: Uuid, chain: &[Uuid]) -> Vec<[u8; 16]> {
    std::iter::once(database).chain(chain.iter().copied()).map(|db| *db.as_bytes()).collect()
}

/// The patch page `successor` names, refusing one that names no page patch.
fn patch_page(successor: &Successor) -> Result<PatchPage> {
    let patch = ObjectKey::new(successor.patch.clone())?;
    if PatchKind::of(patch.as_str())? != PatchKind::Pages {
        return Err(corrupt(format!("A data page's successor names {patch}, no page patch")));
    }
    Ok(PatchPage { patch, page: successor.page })
}

/// The successors one database's heads follow, whichever fold metadata they are at.
pub(crate) struct LineageScope {
    store: Arc<dyn ObjectStore>,
    units: UnitStore,
    database: Uuid,
}

impl LineageScope {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid) -> Self {
        Self { store, units, database }
    }
}

impl rtdb_fold_persisted::catalog::roots::FollowedSuccessors for LineageScope {
    fn of(&self, meta: &rtdb_fold_persisted::meta::FoldMeta) -> Arc<dyn Successors> {
        Arc::new(LineageSuccessors::of(Arc::clone(&self.store), self.units.clone(), self.database, meta))
    }
}

impl std::fmt::Debug for LineageSuccessors {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LineageSuccessors").field("database", &self.database).field("ancestors", &self.ancestors).finish()
    }
}

#[async_trait::async_trait]
impl Successors for LineageSuccessors {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<Arc<publication::File>> {
        let mut followed: Option<publication::File> = None;
        let mut metadata = sealed_object(file.metadata.as_ref())?;
        let mut links = 0;
        while let Some((key, seal, _)) = metadata {
            let Some(successor) = self.successor(&key, seal, 0).await? else { break };
            links += 1;
            if links > SUCCESSOR_CHAIN {
                return Err(corrupt(format!("{} links more than {SUCCESSOR_CHAIN} successors", file.trie_key.as_deref().unwrap_or("a file"))));
            }
            let patch = read_metadata_patch(self.store.as_ref(), &successor).await?;
            let replaced = followed.get_or_insert_with(|| file.as_ref().clone());
            replaced.metadata = patch.file.metadata;
            replaced.run_index = patch.file.run_index;
            replaced.artefacts.retain(|artefact| !patch.dropped.contains(artefact));
            metadata = sealed_object(replaced.metadata.as_ref())?;
            if metadata.is_none() { return Err(corrupt(format!("{} names an unsealed metadata object", successor.patch))) }
        }
        if let Some((key, seal, pages)) = sealed_object(file.data.as_ref())? {
            let overlay = self.overlay(&key, seal, pages).await?;
            if !overlay.is_empty() {
                let view = PageView::new(key, overlay)?;
                let replaced = followed.get_or_insert_with(|| file.as_ref().clone());
                let sealed = replaced.data.as_mut().and_then(|data| data.sealed.as_mut()).ok_or_else(|| corrupt("a patched data object is unsealed"))?;
                sealed.overlay = Some(rtdb_fold_persisted::inventory::page_overlay(&view));
            }
        }
        Ok(followed.map_or_else(|| Arc::clone(file), Arc::new))
    }
}

/// Every object a successor of `file` keeps reachable, including successive replacements.
pub(crate) async fn successor_objects(
    store: &dyn ObjectStore, units: &UnitStore, file: &publication::File, historical: bool,
) -> Result<Vec<ObjectKey>> {
    let objects: Vec<ObjectKey> = [file.data.as_ref(), file.metadata.as_ref()].into_iter()
        .map(sealed_object).filter_map(Result::transpose).map(|object| object.map(|(key, _, _)| key)).collect::<Result<_>>()?;
    let count = objects.len();
    Ok(follow_successors(store, units, objects, historical).await?.split_off(count))
}

/// `keys` and every patch and replacement they lead to, read fresh.
pub(crate) async fn with_successors(store: &dyn ObjectStore, units: &UnitStore, keys: Vec<ObjectKey>) -> Result<Vec<ObjectKey>> {
    follow_successors(store, units, keys, false).await
}

async fn follow_successors(store: &dyn ObjectStore, units: &UnitStore, keys: Vec<ObjectKey>, historical: bool) -> Result<Vec<ObjectKey>> {
    let mut seen: BTreeSet<ObjectKey> = keys.iter().cloned().collect();
    let mut all = keys.clone();
    let mut pending = keys;
    while let Some(key) = pending.pop() {
        if !rtdb_unit_store::unit_name::is_unit(&key) { continue; }
        let header = match units.header_of(&key).await {
            Ok(header) => header,
            Err(rtdb_store::error::Error::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        let successors = match units.keys().fresh_object_successors(&key, header.seal, header.page_count()).await {
            Err(rtdb_store::error::Error::UnitKeyMissing { .. }) if historical => continue,
            result => result?,
        };
        for (_, successor) in successors {
            let patch = ObjectKey::new(successor.patch.clone())?;
            if !seen.insert(patch.clone()) { continue; }
            all.push(patch.clone());
            match PatchKind::of(patch.as_str())? {
                PatchKind::Pages => pending.push(patch),
                PatchKind::Metadata => {
                    let replacement = match read_metadata_patch(store, &successor).await {
                        // A birth snapshot can still route original objects through the edge after its old patches have retired.
                        Err(error) if historical && matches!(error.code.as_str(),
                            "rtdb.storage/missing-object" | "rtdb/unit-unreadable" | "rtdb/unit-key-missing") => continue,
                        result => result?,
                    };
                    for name in replacement.file.object_names() {
                        let object = ObjectKey::new(published_object_key(name)?)?;
                        if seen.insert(object.clone()) {
                            all.push(object.clone());
                            pending.push(object);
                        }
                    }
                }
            }
        }
    }
    Ok(all)
}

/// What an erase job did for one erase.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseOutcome {
    /// The databases whose roots it walked: the issuer and every descendant with a root.
    pub reached: BTreeSet<Uuid>,
    /// The files it patched.
    pub patched: usize,
    /// The objects it punctured.
    pub punctured: usize,
    /// The sketch pages of an erased table it punctured.
    pub sketch_pages: usize,
    /// When the punctures landed, where that was after `erase_by − L_KEY`.
    pub late: Option<Timestamp>,
    /// What the audit after the pass found, where the pass reached a database.
    pub audit: Option<EraseAudit>,
    /// The files it refused to patch, by data object: the reached pages of each punctured with no successor, whose rows
    /// a patch cannot read.
    pub lost: BTreeMap<ObjectKey, BTreeSet<u32>>,
}

/// An erase whose deadline the domain missed (IDEAL §6.2 step 5, §7 Disposal). Each is counted
/// (`rtdb_maintenance::gc::erasure_incidents`) and raised as the error of the pass that found it, so the cell's timer
/// that ran the pass logs it and fires again; the work it reports is already done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErasureIncident {
    /// The erase job's punctures for the erase at `position` of `issuer` landed at `landed`, after `erase_by − L_KEY`.
    PunctureLate { issuer: Uuid, position: u64, erase_by: Timestamp, landed: Timestamp },
    /// A disposed database's object, condemned by an erase due at `erase_by`, is still reached by the live database
    /// `reader` past that deadline.
    ReachedPastDeadline { object: ObjectKey, erase_by: Timestamp, reader: Uuid },
    /// The erase at `position` of `issuer` cannot patch `object`, a data object holding an erased version, before
    /// `erase_by`: its reached `pages` are punctured with no successor, so their rows cannot be read to re-encode.
    LostPage { issuer: Uuid, position: u64, object: ObjectKey, pages: BTreeSet<u32>, erase_by: Timestamp },
    /// An erase job or its audit reached `object`, a file's object stored unsealed. No puncture makes it unreadable,
    /// so the job refuses rather than skip it.
    Unsealed { object: String },
    /// `issuer`, disposed, has no root to scope the erases at `positions` by, while a fork child or an open fork edge
    /// still reads its files. The job refuses rather than report them done.
    IssuerUnresolved { issuer: Uuid, positions: Vec<u64> },
    /// The disposal of `database` is still deferred within [`DEADLINE_MARGIN`] of `erase_by`, the deadline of
    /// `issuer`'s predicate erase at `position`, which it has not resolved.
    DisposalUnresolved { database: Uuid, issuer: Uuid, position: u64, erase_by: Timestamp },
    /// A pass of the erase at `position` of `issuer`, within [`DEADLINE_MARGIN`] of `erase_by`, lost its swap to another
    /// pass's successor ([`SUCCESSOR_MOVED`]) after `rebuilds` rebuilds, and failed without landing. `erase_by` is
    /// `None` where the erase's ledger entry could not be read, which pages as if it were within the margin.
    PassContended { issuer: Uuid, position: u64, erase_by: Option<Timestamp>, rebuilds: usize },
    /// A pass that still owed the erase at `position` of `issuer` failed with `code` within [`DEADLINE_MARGIN`] of
    /// `erase_by`, for any reason but a lost swap or another incident; `erase_by` is `None` as for
    /// [`Self::PassContended`].
    PassFailedNearDeadline { issuer: Uuid, position: u64, erase_by: Option<Timestamp>, code: String },
    /// The disposal of `database` is still deferred within [`DEADLINE_MARGIN`] of `deadline`, by which its fork family
    /// owes the destroy of `origin`'s custody key for `group`, which no pass has executed yet.
    DisposalAwaitsDestroy { database: Uuid, origin: Uuid, group: [u8; 16], deadline: Timestamp },
    /// The disposal of the dropped `database` is still unfinished within [`DEADLINE_MARGIN`] of `unreadable_by`, its
    /// drop's legal deadline, or with that deadline unread (`None`).
    DropUnreadableLate { database: Uuid, unreadable_by: Option<Timestamp> },
    /// A suspended `database` has still not read its segment ending at `end`, so has not dropped it, within
    /// [`DEADLINE_MARGIN`] of `erase_by`, the earliest deadline of the erases it holds open.
    SuspendedSegmentUnread { database: Uuid, end: u64, erase_by: Timestamp },
}

pub const ERASURE_INCIDENT: &str = "rtdb.multi/erasure-incident";

/// Retryable: a disposal waits for the disposed database's resolution of a predicate erase whose scope names it.
pub const DISPOSAL_AWAITS_RESOLUTION: &str = "rtdb.multi/disposal-awaits-resolution";

/// Retryable: a disposal deletes nothing while the disposed database's fork family owes a custody key destroy.
pub const DISPOSAL_AWAITS_DESTROY: &str = "rtdb.multi/disposal-awaits-destroy";

/// How long before an erase's deadline work still owed to it raises an incident: a disposal waiting for its
/// resolution, [`ErasureIncident::DisposalUnresolved`], or an owed custody key destroy,
/// [`ErasureIncident::DisposalAwaitsDestroy`], or a dropped database's unfinished disposal,
/// [`ErasureIncident::DropUnreadableLate`], or a pass that fails,
/// [`ErasureIncident::PassContended`] and [`ErasureIncident::PassFailedNearDeadline`].
pub const DEADLINE_MARGIN: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);

impl ErasureIncident {
    /// Counts the incident and logs it, once, where it is found.
    pub(crate) fn raise(&self) {
        use rtdb_maintenance::gc::erasure_incidents;
        match self {
            Self::PunctureLate { issuer, position, erase_by, landed } => {
                erasure_incidents::record_puncture_late();
                tracing::error!(metric = erasure_incidents::PUNCTURE_LATE_TOTAL, %issuer, position, erase_by = erase_by.0,
                    landed = landed.0, "An erase's punctures landed after erase_by - L_KEY");
            }
            Self::ReachedPastDeadline { object, erase_by, reader } => {
                erasure_incidents::record_reached_past_deadline();
                tracing::error!(metric = erasure_incidents::REACHED_PAST_DEADLINE_TOTAL, %object, erase_by = erase_by.0, %reader,
                    "A live database still reaches a file an erase condemned, past the erase's deadline");
            }
            Self::LostPage { issuer, position, object, pages, erase_by } => {
                erasure_incidents::record_lost_page();
                tracing::error!(metric = erasure_incidents::LOST_PAGE_TOTAL, %issuer, position, %object, ?pages, erase_by = erase_by.0,
                    "An erase job cannot patch a file holding an erased version: pages of it are punctured with no successor");
            }
            Self::Unsealed { object } => {
                erasure_incidents::record_unsealed();
                tracing::error!(metric = erasure_incidents::UNSEALED_TOTAL, %object,
                    "An erase job or its audit reached an object stored unsealed, which no puncture can make unreadable");
            }
            Self::IssuerUnresolved { issuer, positions } => {
                erasure_incidents::record_issuer_unresolved();
                tracing::error!(metric = erasure_incidents::ISSUER_UNRESOLVED_TOTAL, %issuer, ?positions,
                    "An erase job cannot scope a disposed issuer's erases while a descendant still reads its files");
            }
            Self::DisposalUnresolved { database, issuer, position, erase_by } => {
                erasure_incidents::record_disposal_unresolved();
                tracing::error!(metric = erasure_incidents::DISPOSAL_UNRESOLVED_TOTAL, %database, %issuer, position, erase_by = erase_by.0,
                    "A disposal deferred for want of a predicate erase's resolution is within the margin of the erase's deadline");
            }
            Self::PassContended { issuer, position, erase_by, rebuilds } => {
                erasure_incidents::record_pass_contended();
                tracing::error!(metric = erasure_incidents::PASS_CONTENDED_TOTAL, %issuer, position, erase_by = ?erase_by.map(|at| at.0), rebuilds,
                    "An erase pass within the margin of its deadline lost every swap to another pass and landed nothing");
            }
            Self::PassFailedNearDeadline { issuer, position, erase_by, code } => {
                erasure_incidents::record_pass_failed_near_deadline();
                tracing::error!(metric = erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, %issuer, position, erase_by = ?erase_by.map(|at| at.0), %code,
                    "An erase pass within the margin of its deadline failed before completing the erase");
            }
            Self::DisposalAwaitsDestroy { database, origin, group, deadline } => {
                erasure_incidents::record_disposal_awaits_destroy();
                tracing::error!(metric = erasure_incidents::DISPOSAL_AWAITS_DESTROY_TOTAL, %database, %origin, ?group, deadline = deadline.0,
                    "A disposal deferred while its fork family owes a custody key destroy is within the margin of the destroy's deadline");
            }
            Self::DropUnreadableLate { database, unreadable_by } => {
                erasure_incidents::record_drop_unreadable_late();
                tracing::error!(metric = erasure_incidents::DROP_UNREADABLE_LATE_TOTAL, %database, unreadable_by = ?unreadable_by.map(|at| at.0),
                    "A dropped database's disposal is unfinished within the margin of the drop's legal deadline");
            }
            Self::SuspendedSegmentUnread { database, end, erase_by } => {
                erasure_incidents::record_suspended_segment_unread();
                tracing::error!(metric = erasure_incidents::SUSPENDED_SEGMENT_UNREAD_TOTAL, %database, end, erase_by = erase_by.0,
                    "A suspended database's segment is still unread, so undropped, within the margin of an open erase's deadline");
            }
        }
    }

    /// The error a pass that found `incidents` fails with.
    pub(crate) fn failure(incidents: &[Self]) -> Anomaly {
        Anomaly::fault(ERASURE_INCIDENT, format!("Erasure deadlines were missed: {incidents:?}"))
    }
}

/// The key `file`'s data object is read under, where it has one.
fn data_key(file: &publication::File, slug: &TableSlug) -> Result<Option<ObjectKey>> {
    if file.data.is_none() { return Ok(None) }
    Ok(Some(CatalogTrie::published(file)?.data_key(slug)?))
}

/// The erases a pass that stops now still owes: those it finished without a passing audit, each with its deadline, and
/// those it has not finished, `rest`, whose deadlines it has not read.
fn still_owed(settled: &[(u64, Timestamp)], rest: &[u64]) -> Vec<(u64, Option<Timestamp>)> {
    settled.iter().map(|(position, erase_by)| (*position, Some(*erase_by))).chain(rest.iter().map(|position| (*position, None))).collect()
}

/// Whether `erase_by` is within [`DEADLINE_MARGIN`] by the upper bound of a keeper-witnessed bound on now, reused
/// within Logkeeper's `witness_reuse`. Unwitnessed, it cannot tell it is clear of the margin, so it pages rather than
/// wait silently.
pub(super) async fn within_margin(storage: &crate::erasure_writer::domain::DomainStorage, erase_by: Timestamp) -> bool {
    let margin = i64::try_from(DEADLINE_MARGIN.as_micros()).unwrap_or(i64::MAX);
    let paging_from = Timestamp(erase_by.0.saturating_sub(margin));
    match storage.collection_clock() {
        Some(witnesses) => witnesses.bounded_time().await.map_or(true, |now| now.upper >= paging_from),
        None => true,
    }
}

/// Raises [`ErasureIncident::SuspendedSegmentUnread`] where the suspended `database`'s segment ending at `end`, still
/// unread and so undropped, waits within [`DEADLINE_MARGIN`] of `erase_by`, the earliest deadline of the erases it holds
/// open: its drop, which destroys its key, is what makes their erased plaintext unreadable. Answers whether it raised it.
pub(super) async fn raise_if_suspended_segment_late(storage: &crate::erasure_writer::domain::DomainStorage, database: Uuid, end: u64, erase_by: Timestamp) -> bool {
    if !within_margin(storage, erase_by).await { return false; }
    ErasureIncident::SuspendedSegmentUnread { database, end, erase_by }.raise();
    true
}

impl Collector {
    /// Runs `issuer`'s erase job for every erase in its ledger: what an Erasure timer of `issuer` fires, on a node of
    /// its pool. Each pass walks only the databases whose newest root it has not covered for that erase, so a pass
    /// after a descendant's later flush covers that flush. Returns, per erase position, what the job did.
    ///
    /// Its uploads are tagged pending ([`rtdb_unit_store::upload_tags::EraseUploads`]), whatever the issuer's writer epoch: collection deletes
    /// none of them until the pass's keyring compare-and-swap has named it, so no successor it records can name a
    /// replacement collection has taken. A pass that fails before its swaps leaves its uploads to the issuer's disposal.
    ///
    /// A swap refused because a leaf gained a successor since the pass read it ([`SUCCESSOR_MOVED`]) is rebuilt over the
    /// leaves as they stand, up to [`MOVED_REBUILDS`](swap::MOVED_REBUILDS) times, and past that fails the pass.
    ///
    /// A pass that fails within [`DEADLINE_MARGIN`] of the deadline of an erase it still owes raises, for that erase,
    /// [`ErasureIncident::PassContended`] where it lost its swaps and [`ErasureIncident::PassFailedNearDeadline`]
    /// otherwise, and fails with the same error. It still owes every erase whose audit failed or did not finish, the
    /// one it was on and every later one; an erase whose ledger entry it cannot read pages whatever its deadline. A
    /// failure that already carries an incident raises nothing more.
    pub async fn run_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseOutcome>> {
        let domain = self.storage.domain_name();
        let positions = erase_ledger::listed(self.storage.store().as_ref(), domain, issuer).await?;
        if positions.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut owed = None;
        let error = match self.erase_positions(issuer, positions.clone(), &mut owed).await {
            Err(error) if error.code != ERASURE_INCIDENT => error,
            done => return done,
        };
        let owed = owed.unwrap_or_else(|| still_owed(&[], &positions));
        for (position, erase_by) in owed {
            let erase_by = match erase_by {
                Some(erase_by) => Some(erase_by),
                None => erase_ledger::entry(self.storage.store().as_ref(), domain, issuer, position).await.ok().map(|entry| entry.erase_by),
            };
            let paged = match erase_by {
                Some(erase_by) => within_margin(&self.storage, erase_by).await,
                None => true,
            };
            if paged {
                let incident = if error.code == SUCCESSOR_MOVED {
                    ErasureIncident::PassContended { issuer, position, erase_by, rebuilds: swap::MOVED_REBUILDS }
                } else {
                    ErasureIncident::PassFailedNearDeadline { issuer, position, erase_by, code: error.code.clone() }
                };
                incident.raise();
            }
        }
        Err(error)
    }

    /// The erase job of `issuer` over its ledger's `positions`. Keeps in `owed` the erases, by position and deadline
    /// where the pass read it, that a failure leaves undone: `None` until the pass reaches its first erase, every erase
    /// then being owed.
    async fn erase_positions(
        &self, issuer: Uuid, positions: Vec<u64>, owed: &mut Option<Vec<(u64, Option<Timestamp>)>>,
    ) -> Result<BTreeMap<u64, EraseOutcome>> {
        let plan = ErasePlan::over(&self.storage);
        let auditor = ErasureAudit::over(&self.storage);
        let swap = EraseSwap::over(&self.storage);
        let domain = self.storage.domain_name().to_owned();
        let mut outcomes = BTreeMap::new();
        let authority = self.storage.placed_reclaim(issuer)?.history().await?;
        // The successors record it as provenance; it fences nothing, since collection spares the uploads until named.
        let writer_epoch = rtdb_unit_store::root_registry::registered_epoch(self.storage.store().as_ref(), issuer).await?;
        let members = plan.members(issuer).await?;
        let resolved = match members.iter().find(|member| member.database == issuer) {
            Some(own) => own.catalog.fold_meta::<rtdb_fold_persisted::meta::FoldMeta>()?.map(|meta| (own, meta)),
            None => None,
        };
        let Some((own, own_meta)) = resolved else {
            return plan.unresolved_issuer(issuer, positions).await.map(|()| outcomes);
        };
        // The ledger's marks are units of the issuer's fork family like its entries, published once per erase.
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units().keys()), own_meta.lineage_id()));
        let marking = self.storage.units().sealing(Arc::clone(&marks),
            rtdb_unit_store::upload_tags::EraseUploads::new(Arc::clone(self.storage.store()), issuer) as Arc<dyn rtdb_unit_store::upload_tags::UploadTag>);
        // The issuer's predecessors through losses are among its own chain, so its chain's losses are all `family` reads.
        let lost = rtdb_unit_store::crypt::lineage::loss_links(self.storage.store().as_ref(), std::iter::once(issuer).chain(own.chain.iter().copied())).await?;
        let family = family(issuer, &lost);
        let (mut failed, mut unfinished): (Vec<(u64, Timestamp)>, Vec<(u64, Timestamp)>) = (Vec::new(), Vec::new());
        let mut incidents = Vec::new();
        for (index, &position) in positions.iter().enumerate() {
            let settled = [failed.as_slice(), unfinished.as_slice()].concat();
            *owed = Some(still_owed(&settled, &positions[index..]));
            let (mut entry, mut subjects) = erase_ledger::subjects(self.storage.store().as_ref(), &domain, issuer, position).await?;
            *owed = Some(still_owed(&[settled, vec![(position, entry.erase_by)]].concat(), &positions[index + 1..]));
            if !authority.as_ref().is_some_and(|history| history.authorizes_ledger_entry(position)) {
                return Err(rtdb_reclaim::collection::placed::uncertified());
            }
            let covered = erase_progress::covered(self.storage.store().as_ref(), &domain, issuer, position).await?;
            if let Some(request) = entry.predicate
                && plan.resolve_predicate_roots(issuer, position, &entry, request, &members, marking.as_ref()).await?
            {
                (entry, subjects) = erase_ledger::subjects(self.storage.store().as_ref(), &domain, issuer, position).await?;
            }
            let clean = erase_progress::audited(self.storage.store().as_ref(), &domain, issuer, position).await?;
            let record = AuditRecord { store: Arc::clone(&marking), domain: &domain, issuer, position };
            let mut content = auditor.content_audit(&subjects, clean, Some(record));
            let erased = Erased { issuer, position, subjects: &subjects };
            let mut outcome = swap.rebuild(&erased, &family, writer_epoch, &members, &covered, entry.erase_by, &mut content).await?;
            if outcome.punctured > 0 {
                erase_ledger::record_punctured(marking.as_ref(), &domain, issuer, position).await?;
            }
            swap.judge_punctures(marking.as_ref(), &domain, issuer, position, entry.erase_by, &mut outcome).await?;
            for (object, pages) in &outcome.lost {
                let incident = ErasureIncident::LostPage { issuer, position, object: object.clone(), pages: pages.clone(), erase_by: entry.erase_by };
                incident.raise();
                incidents.push(incident);
            }
            if let Some(landed) = outcome.late {
                let incident = ErasureIncident::PunctureLate { issuer, position, erase_by: entry.erase_by, landed };
                incident.raise();
                incidents.push(incident);
            }
            if !outcome.reached.is_empty() {
                content.after_swap(self.storage.unshared_buffers(self.storage.options().buffer_bytes));
                let audit = auditor.audit_erased_content(&erased, &family, &mut content).await?;
                if audit.failed() {
                    tracing::error!(metric = "rtdb_erasure_audit_failed", %issuer, position, ?audit,
                        "An erased iid is still reachable after its erase job's pass; the job runs again");
                    failed.push((position, entry.erase_by));
                } else if audit.unfinished {
                    unfinished.push((position, entry.erase_by));
                }
                outcome.audit = Some(audit);
            }
            if outcome.audit.as_ref().is_none_or(EraseAudit::passed) {
                record_coverage(marking.as_ref(), &domain, &erased, &members, &outcome.reached).await?;
                if let Some(request) = entry.predicate {
                    plan.spend_predicate_key(issuer, position, &entry, request, &members).await?;
                }
            }
            marks.publish().await?;
            outcomes.insert(position, outcome);
        }
        *owed = Some(still_owed(&[failed.as_slice(), unfinished.as_slice()].concat(), &[]));
        if !incidents.is_empty() {
            return Err(ErasureIncident::failure(&incidents));
        }
        // The timer that ran this pass stays armed, and coverage was not recorded, so the next pass walks them again.
        if !failed.is_empty() {
            let positions: Vec<u64> = failed.iter().map(|(position, _)| *position).collect();
            return Err(Anomaly::fault("rtdb.multi/erase-audit-failed",
                format!("The audit after {issuer}'s erase job found erased iids still reachable for the erases at {positions:?}")));
        }
        if !unfinished.is_empty() {
            let positions: Vec<u64> = unfinished.iter().map(|(position, _)| *position).collect();
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/erase-audit-unfinished",
                format!("The audit after {issuer}'s erase job read its page budget before finishing the erases at {positions:?}")));
        }
        Ok(outcomes)
    }
}
