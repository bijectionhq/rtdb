//! The erase job (IDEAL §6.2 steps 2–5): for each erase in a database's ledger, the issuer's pool nodes replace every
//! file a version at or below the erase's `t_e` reached, in the issuer and in every descendant, and puncture what no
//! database outside the issuer's subtree still reads. No database wakes: the job reads roots, catalogs and keyrings,
//! and writes only objects and keyrings under the domain.
//!
//! A file's replacement is a patch object holding its new descriptor, named by a successor recorded on the first page
//! of the file's data object, scoped to the issuer: the issuer and its descendants read the replacement through
//! [`LineageSuccessors`], which resolves it across every page before any is opened, and every other database reads the
//! file itself. Every object of a replaced file that only the subtree reads is punctured whole, however few of its pages
//! the footprint reached.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use rtdb_format::{keys::{TableSlug, published_object_key}, log::proto::publication};
use rtdb_index::{
    CatalogTrie,
    catalog::{BoundedCatalog, NoSuccessors, Successors},
    footprint::{ErasedSubjects, PageIndex, PageKind, Site, footprint},
};
use rtdb_maintenance::{CompactionExecutor as _, MergeConfig, Replacement, ScopedErase, SegmentCompactor, successor_job};
use rtdb_storage::sealing::{keyrings::{L_KEY, ObjectErasure, PublicationKeys, Puncture, Successor, UnitKeyrings}, unit_store::UnitStore};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_storage::cache::BufferPool;
use rtdb_types::{
    Anomaly, AnomalyCategory, MemoryBudget, Result, TableRef, Timestamp,
    kernel::{KeyringId, ObjectName, Pos, UnitSeal},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{collection::Collector, erase_ledger, erase_predicate::{PredicateErase, Resolver, key_id}, erase_progress};
use crate::multi::roots::{ColdRoot, newest_cold};

/// The most successors a read follows from one file: each erase of a lineage adds at most one link per database.
const SUCCESSOR_CHAIN: usize = 64;

/// A patch object: the replacement descriptor of each file an erase replaced, by successor page. `None` replaces a
/// file every version of which the erase removed.
#[derive(Serialize, Deserialize)]
struct Patch {
    files: Vec<Option<Vec<u8>>>,
}

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.multi/erasure-patch", error.to_string())
}

/// A patch of `issuer`'s erase at ledger position `position`, which names the erase that condemned the files it replaces.
fn patch_key(domain: &str, issuer: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("data/{domain}/patches/{}/{position:016x}-{}", issuer.simple(), Uuid::new_v4().simple()))?)
}

/// A patch written and its keyring published: the only source of a [`Successor`] naming it, so a keyring swap that
/// punctures what the patch replaces cannot be built before the patch is durable.
pub(crate) struct PublishedPatch {
    key: ObjectKey,
    scope: [u8; 16],
    segment: u64,
}

impl PublishedPatch {
    async fn publish(sealing: &dyn ObjectStore, keys: &PublicationKeys, key: ObjectKey, patch: &Patch, scope: Uuid, segment: u64) -> Result<Self> {
        let mut bytes = Vec::new();
        ciborium::into_writer(patch, &mut bytes).map_err(corrupt)?;
        super::erase_ledger::put_unit(sealing, key.clone(), Bytes::from(bytes)).await?;
        keys.publish().await?;
        Ok(Self { key, scope: *scope.as_bytes(), segment })
    }

    /// A patch at `key` taken as published, for a test of the keyring edits alone.
    #[cfg(test)]
    pub(crate) fn assumed(key: ObjectKey, scope: Uuid, segment: u64) -> Self {
        Self { key, scope: *scope.as_bytes(), segment }
    }

    fn successor(&self, entry: u32) -> Successor {
        Successor { patch: self.key.as_str().to_owned(), page: entry, scope: self.scope, segment: self.segment }
    }
}

/// The issuer and ledger position of the erase whose patch is `patch`.
pub(crate) fn condemned_by(patch: &str) -> Option<(Uuid, u64)> {
    let (_, rest) = patch.split_once("/patches/")?;
    let (issuer, name) = rest.split_once('/')?;
    let (position, _) = name.split_once('-')?;
    Some((Uuid::try_parse(issuer).ok()?, u64::from_str_radix(position, 16).ok()?))
}

/// The earliest `erase_by` of the erases that condemned `file`, a sealed data object: those whose successors any of
/// its pages names in its keyring, read fresh. `None` for a file no erase replaced.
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

/// The data object of `file`, as its key, seal and page count, where it is sealed.
fn sealed_data_object(file: &publication::File) -> Result<Option<(ObjectKey, UnitSeal, u32)>> {
    let Some(data) = &file.data else { return Ok(None) };
    let Some(sealed) = data.sealed.as_ref() else { return Ok(None) };
    let Some(seal) = sealed.seal() else { return Ok(None) };
    let name: ObjectName = data.name.clone().ok_or_else(|| corrupt("a data object without a name"))?.try_into()?;
    Ok(Some((ObjectKey::new(published_object_key(name)?)?, seal, sealed.page_count())))
}

/// The data object of `file` an erase or its audit reaches, as its key, seal and page count; `None` for a file with no
/// data object. A data object stored unsealed refuses and raises [`ErasureIncident::Unsealed`].
fn data_object(file: &publication::File) -> Result<Option<(ObjectKey, UnitSeal, u32)>> {
    let Some(data) = &file.data else { return Ok(None) };
    match sealed_data_object(file)? {
        Some(sealed) => Ok(Some(sealed)),
        None => Err(unsealed(data)),
    }
}

/// Every object of `file`, as its key and seal. An object stored unsealed refuses and raises
/// [`ErasureIncident::Unsealed`].
fn sealed_objects(file: &publication::File) -> Result<Vec<(ObjectKey, ObjectName, UnitSeal)>> {
    let objects = [file.data.as_ref(), file.metadata.as_ref()].into_iter().flatten()
        .chain(file.artefacts.iter().filter_map(|artefact| artefact.object.as_ref()));
    objects.map(|object| {
        let seal = object.sealed.as_ref().and_then(publication::SealedUnder::seal).ok_or_else(|| unsealed(object))?;
        let name: ObjectName = object.name.clone().ok_or_else(|| corrupt("an object without a name"))?.try_into()?;
        Ok((ObjectKey::new(published_object_key(name)?)?, name, seal))
    }).collect()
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

/// The keyring edits that retire `old`, a file `successor` replaces whole: the successor on its data object's first
/// page, and a whole puncture of every object in `old`'s own object table that no root in `outside` reaches, whatever
/// the locators reached of it.
pub(crate) fn replaced_erasures(
    old: &publication::File, patch: &PublishedPatch, entry: u32, outside: &BTreeSet<ObjectKey>,
) -> Result<Vec<ObjectErasure>> {
    let (data, _, _) = data_object(old)?.ok_or_else(|| corrupt("a replaced file without a sealed data object"))?;
    let mut edits = Vec::new();
    for (object, _, seal) in sealed_objects(old)? {
        let successors = if object == data { vec![(0, patch.successor(entry))] } else { Vec::new() };
        // Reachability decides, not who wrote the object: no root outside the subtree reaches it.
        let puncture = if outside.contains(&object) { Puncture::Keep } else { Puncture::Whole };
        if successors.is_empty() && puncture == Puncture::Keep { continue; }
        edits.push(ObjectErasure { object, seal, successors, puncture });
    }
    Ok(edits)
}

async fn read_patch(store: &dyn ObjectStore, successor: &Successor) -> Result<Option<publication::File>> {
    let bytes = store.get(&ObjectKey::new(successor.patch.clone())?).await?;
    let Patch { files } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
    let entry = files.into_iter().nth(usize::try_from(successor.page).map_err(corrupt)?)
        .ok_or_else(|| corrupt(format!("{} holds no file {}", successor.patch, successor.page)))?;
    entry.map(|bytes| publication::File::decode_descriptor_body(&bytes)).transpose()
}

/// The successors one database follows: those scoped to it, to any of its ancestors, or to a lost database id's
/// successor it descends from through a declared loss, nearest first.
pub(crate) struct LineageSuccessors {
    store: Arc<dyn ObjectStore>,
    keys: Arc<UnitKeyrings>,
    database: Uuid,
    ancestors: Vec<Uuid>,
    /// The reading database, then its lineage chain through losses, read from the declared losses on first follow.
    lineage: tokio::sync::OnceCell<Vec<[u8; 16]>>,
}

impl LineageSuccessors {
    /// The successors `database` follows, whose ancestors `meta`, its fold metadata, records: a pre-loss sibling fork
    /// of a lost database follows the successors its declared successor's erases scope to it.
    pub(crate) fn of(store: Arc<dyn ObjectStore>, keys: Arc<UnitKeyrings>, database: Uuid, meta: &rtdb_index::fold_meta::FoldMeta) -> Self {
        let ancestors = meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        Self { store, keys, database, ancestors, lineage: tokio::sync::OnceCell::new() }
    }

    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved.
    pub(crate) fn resolved(store: Arc<dyn ObjectStore>, keys: Arc<UnitKeyrings>, database: Uuid, chain: &[Uuid]) -> Self {
        let lineage = std::iter::once(database).chain(chain.iter().copied()).map(|db| *db.as_bytes()).collect();
        Self { store, keys, database, ancestors: chain.to_vec(), lineage: tokio::sync::OnceCell::new_with(Some(lineage)) }
    }

    async fn lineage(&self) -> Result<&[[u8; 16]]> {
        self.lineage.get_or_try_init(|| async {
            let seeds = std::iter::once(self.database).chain(self.ancestors.iter().copied());
            let lost = super::loss_links(self.store.as_ref(), seeds).await?;
            let chain = super::lineage::through_losses(self.database, self.ancestors.clone(), &lost);
            Ok::<_, Anomaly>(std::iter::once(self.database).chain(chain).map(|db| *db.as_bytes()).collect())
        }).await.map(Vec::as_slice)
    }
}

/// The successors one database's heads follow, whichever fold metadata they are at.
pub(crate) struct LineageScope {
    store: Arc<dyn ObjectStore>,
    keys: Arc<UnitKeyrings>,
    database: Uuid,
}

impl LineageScope {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, keys: Arc<UnitKeyrings>, database: Uuid) -> Self {
        Self { store, keys, database }
    }
}

impl crate::head::FollowedSuccessors for LineageScope {
    fn of(&self, meta: &rtdb_index::fold_meta::FoldMeta) -> Arc<dyn Successors> {
        Arc::new(LineageSuccessors::of(Arc::clone(&self.store), Arc::clone(&self.keys), self.database, meta))
    }
}

impl std::fmt::Debug for LineageSuccessors {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LineageSuccessors").field("database", &self.database).field("ancestors", &self.ancestors).finish()
    }
}

#[async_trait::async_trait]
impl Successors for LineageSuccessors {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<Option<Arc<publication::File>>> {
        let mut current = Arc::clone(file);
        for _ in 0..SUCCESSOR_CHAIN {
            let Some((key, seal, pages)) = sealed_data_object(&current)? else { return Ok(Some(current)) };
            let found = match self.keys.object_successor(&key, seal, pages, self.lineage().await?).await {
                // Collection punctures what it deletes, so a reader still on a collected root meets the puncture
                // first; the file's absence is what lets that read restart.
                Err(punctured @ rtdb_storage::Error::KeyPunctured { .. }) => match self.store.head(&key).await {
                    Err(missing @ rtdb_storage::Error::MissingObject(_)) => return Err(missing.into()),
                    _ => return Err(punctured.into()),
                },
                found => found?,
            };
            let Some((_, successor)) = found else { return Ok(Some(current)) };
            match read_patch(self.store.as_ref(), &successor).await? {
                Some(next) => current = Arc::new(next),
                None => return Ok(None),
            }
        }
        Err(corrupt(format!("{} links more than {SUCCESSOR_CHAIN} successors", file.trie_key.as_deref().unwrap_or("a file"))))
    }
}

/// Every object a successor of `file`, in any scope, keeps reachable: each patch and each object of the descriptors it
/// holds, transitively. Collection keeps them while the file they replace is reachable, so the keyrings are read fresh:
/// a leased copy can miss a successor named since, and collection would delete its patch.
pub(crate) async fn successor_objects(store: &dyn ObjectStore, keyrings: &UnitKeyrings, file: &publication::File) -> Result<Vec<ObjectKey>> {
    let mut reached = Vec::new();
    let mut pending = vec![file.clone()];
    while let Some(file) = pending.pop() {
        let Some((key, seal, pages)) = sealed_data_object(&file)? else { continue };
        for (_, successor) in keyrings.fresh_object_successors(&key, seal, pages).await? {
            reached.push(ObjectKey::new(successor.patch.clone())?);
            if let Some(next) = read_patch(store, &successor).await? {
                for name in next.object_names() {
                    reached.push(ObjectKey::new(published_object_key(name)?)?);
                }
                pending.push(next);
            }
        }
    }
    Ok(reached)
}

/// `keys`, then every patch and replacement object the successors an erase named for any of them lead to, read fresh.
/// A key already gone, or stored under no keyring, names none.
pub(crate) async fn with_successors(store: &dyn ObjectStore, units: &UnitStore, keys: Vec<ObjectKey>) -> Result<Vec<ObjectKey>> {
    let mut seen: BTreeSet<ObjectKey> = keys.iter().cloned().collect();
    let mut all = keys.clone();
    let mut pending = keys;
    while let Some(key) = pending.pop() {
        if !rtdb_storage::sealing::unit_store::is_unit(&key) { continue; }
        let header = match units.header_of(&key).await {
            Ok(header) => header,
            Err(rtdb_storage::Error::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        for (_, successor) in units.keys().fresh_object_successors(&key, header.seal, header.page_count()).await? {
            let patch = ObjectKey::new(successor.patch.clone())?;
            if seen.insert(patch.clone()) { all.push(patch); }
            if let Some(next) = read_patch(store, &successor).await? {
                for name in next.object_names() {
                    let object = ObjectKey::new(published_object_key(name)?)?;
                    if seen.insert(object.clone()) {
                        all.push(object.clone());
                        pending.push(object);
                    }
                }
            }
        }
    }
    Ok(all)
}

/// One database of the domain the erase job may reach: its newest root, and its lineage chain nearest first.
struct Member {
    database: Uuid,
    /// The newest root, which `catalog` installs.
    root: rtdb_types::kernel::ObjectRef,
    catalog: Arc<BoundedCatalog>,
    /// The through of the root `catalog` installs, which coverage is recorded against.
    through: u64,
    /// Every database whose erase reaches this one: the fold's ancestors, each preceded by the lost database ids whose
    /// declared successor it, or this database, is.
    chain: Vec<Uuid>,
}

/// One erase of the job: its issuer, its position in the issuer's log, and its subjects.
struct Erased<'a> {
    issuer: Uuid,
    position: u64,
    subjects: &'a ErasedSubjects,
}

impl Erased<'_> {
    fn tables(&self) -> Vec<TableRef> { self.subjects.tables.keys().cloned().collect() }

    /// The sketch pages `catalog` names that may hold an erased value, as the [`rtdb_index::footprint::SketchLocator`]
    /// finds them.
    async fn sketch_pages(&self, catalog: &BoundedCatalog) -> Result<BTreeSet<ObjectKey>> {
        let mut pages = BTreeSet::new();
        for table in self.subjects.tables.keys() {
            let site = Site::Catalog { table, catalog, issuer: crate::head::database_id(self.issuer), position: Pos(self.position) };
            let reached = footprint(&site, self.subjects, &Unrouted).await?;
            pages.extend(reached.into_iter().filter(|object| object.kind == PageKind::Sketch).map(|object| object.object));
        }
        Ok(pages)
    }
}

/// A page index that routes nothing: what a locator of table-level pages, which reads none, is given.
pub(crate) struct Unrouted;

#[async_trait::async_trait]
impl PageIndex for Unrouted {
    async fn data_pages(&self, _: &TableRef, _: &publication::File, _: &ErasedSubjects) -> Result<Option<BTreeSet<u32>>> { Ok(None) }
}

/// The page index of the files one database's root names: each data file's subjects routed through its metadata and
/// read, and the pages that hold one found in its unit's header.
struct RootPages<'a> {
    catalog: &'a BoundedCatalog,
    units: &'a UnitStore,
    buffers: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
}

#[async_trait::async_trait]
impl PageIndex for RootPages<'_> {
    async fn data_pages(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Option<BTreeSet<u32>>> {
        let Some(subjects) = erased.of(table) else { return Ok(Some(BTreeSet::new())) };
        let Some(slug) = self.catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { return Ok(None) };
        let Some(key) = data_key(file, &slug)? else { return Ok(None) };
        let trie = CatalogTrie::published(file)?;
        let found = rtdb_query::erased_pages_of(&self.buffers, &self.memory, &CancellationToken::new(), &slug, &trie, subjects, erased.t_e, true).await?;
        let ranges: Vec<_> = found.holding.into_values().collect();
        Ok(Some(self.units.header_of(&key).await?.pages_covering(&key, &ranges)?))
    }
}

/// What an erase job did for one erase.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseOutcome {
    /// The databases whose roots it walked: the issuer and every descendant with a root.
    pub reached: BTreeSet<Uuid>,
    /// The files it replaced.
    pub replaced: usize,
    /// The objects it punctured.
    pub punctured: usize,
    /// The sketch pages of an erased table it punctured.
    pub sketch_pages: usize,
    /// When the punctures landed, where that was after `erase_by − L_KEY`.
    pub late: Option<Timestamp>,
    /// What the audit after the pass found, where the pass reached a database.
    pub audit: Option<EraseAudit>,
    /// The files it refused to rewrite, by data object: the pages of each punctured with no successor, whose rows a
    /// rewrite cannot read.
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
    /// The erase at `position` of `issuer` cannot rewrite `object`, a data object holding an erased version, before
    /// `erase_by`: its `pages` are punctured with no successor. The job refuses rather than puncture the file whole,
    /// which would destroy the rows on those pages nobody erased.
    LostPage { issuer: Uuid, position: u64, object: ObjectKey, pages: BTreeSet<u32>, erase_by: Timestamp },
    /// An erase job or its audit reached `object`, a file's object stored unsealed. No puncture makes it unreadable,
    /// so the job refuses rather than skip it.
    Unsealed { object: String },
    /// `issuer`, disposed, has no root to scope the erases at `positions` by, while a fork child or an open fork edge
    /// still reads its files. The job refuses rather than report them done.
    IssuerUnresolved { issuer: Uuid, positions: Vec<u64> },
    /// The disposal of `database` is still deferred within [`DISPOSAL_RESOLUTION_MARGIN`] of `erase_by`, the deadline of
    /// `issuer`'s predicate erase at `position`, which it has not resolved.
    DisposalUnresolved { database: Uuid, issuer: Uuid, position: u64, erase_by: Timestamp },
    /// A read of `reader` had to resolve `issuer`'s predicate erase at `position` after its key was destroyed, and was
    /// refused rather than read unmasked.
    PredicateSpent { reader: Uuid, issuer: Uuid, position: u64 },
}

pub const ERASURE_INCIDENT: &str = "rtdb.multi/erasure-incident";

/// Retryable: a disposal waits for the disposed database's resolution of a predicate erase whose scope names it.
pub const DISPOSAL_AWAITS_RESOLUTION: &str = "rtdb.multi/disposal-awaits-resolution";

/// How long before a predicate erase's deadline a disposal still waiting for its resolution raises
/// [`ErasureIncident::DisposalUnresolved`].
pub const DISPOSAL_RESOLUTION_MARGIN: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);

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
                    "An erase job cannot rewrite a file holding an erased version: pages of it are punctured with no successor");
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
            Self::PredicateSpent { reader, issuer, position } => {
                erasure_incidents::record_predicate_spent();
                tracing::error!(metric = erasure_incidents::PREDICATE_SPENT_TOTAL, %reader, %issuer, position,
                    "A read had to resolve a predicate whose key was destroyed before its chain resolved it, and was refused");
            }
        }
    }

    /// The error a pass that found `incidents` fails with.
    pub(crate) fn failure(incidents: &[Self]) -> Anomaly {
        Anomaly::fault(ERASURE_INCIDENT, format!("Erasure deadlines were missed: {incidents:?}"))
    }
}

/// What the audit after an erase pass (IDEAL §6.2 "Audit") found still read by the issuer or a descendant. Each
/// retained root is walked as its database reads it, through its successors, and every file of an erased table it
/// reaches is read: the data pages its page index routes a subject to, and every document of each search run it
/// carries. Each original file only the subtree reads is read as stored too, page by page, so a page holding an erased
/// version that still opens fails the audit. No file summary or locator is trusted. The erase counts as complete only
/// once the audit passes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseAudit {
    /// Data files read whose pages hold a version at or below `t_e` of an erased iid.
    pub data_files: usize,
    /// Search runs read that hold a document of such a version.
    pub search_runs: usize,
    /// Objects of an original whose data object an erase punctured, which still open where no root outside the subtree
    /// reaches them: the file's metadata and derived files, built over the rows its replacement erased.
    pub replaced_objects: usize,
    /// Sketch pages that still open and may hold an erased value, which no root outside the subtree names.
    pub sketch_pages: usize,
    /// Files of an erased table whose catalog record, which no puncture reaches, carries bytes a value derives outside
    /// the file's sealed units: valid-time bounds finer than the catalog's grain, or a search record naming more than its
    /// root's position or finer lifespan sections.
    pub value_bearing_records: usize,
    /// Whether the pass's page budget ran out before the audit read every object it had to.
    pub unfinished: bool,
}

impl EraseAudit {
    pub fn passed(&self) -> bool { *self == Self::default() }

    /// Whether the audit found an erased version still reachable, rather than only running out of budget.
    pub fn failed(&self) -> bool {
        self.data_files > 0 || self.search_runs > 0 || self.replaced_objects > 0 || self.sketch_pages > 0
            || self.value_bearing_records > 0
    }
}

/// What reading one object for an erase's subjects found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Read {
    Clean,
    Holds,
    /// The pass's page budget ran out before the object was read.
    Unread,
}

/// Where a [`ContentAudit`] records the objects it read clean.
struct AuditRecord<'a> {
    store: Arc<dyn ObjectStore>,
    domain: &'a str,
    issuer: Uuid,
    position: u64,
}

/// Passive: one erase's content-level reads over one pass, owned by the pass. An object it reads clean is recorded
/// through `record`, and objects are immutable, so a later pass of the same erase resumes past it.
pub(crate) struct ContentAudit<'a> {
    subjects: &'a ErasedSubjects,
    buffers: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    /// Each object read clean, by [`erase_progress::audited_name`]: by an earlier pass, or by this one.
    clean: BTreeSet<String>,
    /// Each object this pass found holding a subject, so that it is read once.
    held: BTreeSet<String>,
    record: Option<AuditRecord<'a>>,
    remaining: usize,
    unfinished: bool,
}

impl<'a> ContentAudit<'a> {
    /// Whether budget is left to read another object; where none is, the pass is unfinished.
    fn admit(&mut self) -> bool {
        if self.remaining == 0 { self.unfinished = true; }
        self.remaining > 0
    }

    /// Charges one page read to the pass's budget, where any is left.
    fn charge(&mut self) -> bool {
        let admitted = self.admit();
        self.remaining = self.remaining.saturating_sub(1);
        admitted
    }

    async fn settle(&mut self, name: String, holds: bool, pages: usize) -> Result<Read> {
        self.remaining = self.remaining.saturating_sub(pages.max(1));
        if holds {
            self.held.insert(name);
            return Ok(Read::Holds);
        }
        if let Some(record) = &self.record {
            erase_progress::record_audited(record.store.as_ref(), record.domain, record.issuer, record.position, &name).await?;
        }
        self.clean.insert(name);
        Ok(Read::Clean)
    }

    /// Forgets what the pass read before its keyring swap, the pages it cached included: a page that held a subject
    /// then may be punctured now. What it read clean stays clean, since an object never changes.
    fn after_swap(&mut self, buffers: Arc<BufferPool>) {
        self.buffers = buffers;
        self.held.clear();
    }

    fn known(&self, name: &str) -> Option<Read> {
        if self.clean.contains(name) { return Some(Read::Clean) }
        self.held.contains(name).then_some(Read::Holds)
    }

    /// Whether `file`'s data object holds a version at or below `t_e` of a subject of `table` on a page that still
    /// opens, read from the pages its page index routes a subject to, or from every page where its metadata no longer
    /// opens. A punctured page opens for no reader, so nothing on it is held.
    pub(crate) async fn data_file(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<Read> {
        let erased: &'a ErasedSubjects = self.subjects;
        let Some(subjects) = erased.tables.get(table).filter(|subjects| !subjects.is_empty()) else { return Ok(Read::Clean) };
        let Some(key) = data_key(file, slug)? else { return Ok(Read::Clean) };
        let name = erase_progress::audited_name(&key);
        if let Some(known) = self.known(&name) { return Ok(known) }
        if !self.admit() { return Ok(Read::Unread) }
        let trie = CatalogTrie::published(file)?;
        let cancellation = CancellationToken::new();
        let read = |routed| rtdb_query::erased_pages_of(&self.buffers, &self.memory, &cancellation, slug, &trie,
            subjects, erased.t_e, routed);
        let found = match read(true).await {
            Err(error) if error.code == "rtdb/unit-unreadable" => read(false).await?,
            found => found?,
        };
        self.settle(name, !found.holding.is_empty(), found.read + found.sealed_off).await
    }

    /// The search runs `file` carries that hold a document of a version at or below `t_e` of a subject of `table`.
    pub(crate) async fn holding_runs(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<Vec<ObjectKey>> {
        Ok(self.runs(table, slug, file).await?.into_iter().filter(|(_, read)| *read == Read::Holds).map(|(key, _)| key).collect())
    }

    /// Whether `file` was read whole and holds no version at or below `t_e` of a subject of `table`: neither in the data
    /// pages its page index routes a subject to, nor in any search run it carries.
    pub(crate) async fn file_clean(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<bool> {
        if self.data_file(table, slug, file).await? != Read::Clean { return Ok(false) }
        Ok(self.runs(table, slug, file).await?.iter().all(|(_, read)| *read == Read::Clean))
    }

    /// Each search run `file` carries, with what reading it for a subject of `table` found.
    async fn runs(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<Vec<(ObjectKey, Read)>> {
        let mut read_runs = Vec::new();
        let erased: &'a ErasedSubjects = self.subjects;
        let Some(subjects) = erased.tables.get(table).filter(|subjects| !subjects.is_empty()) else { return Ok(read_runs) };
        for artefact in &file.artefacts {
            let Some(record) = artefact.metadata.as_ref() else { continue };
            if record.kind() != rtdb_format::search_manifest::RECORD_KIND { continue }
            let Some(mut run) = rtdb_format::log::proto::SearchRunChange::from_artefact(record)?.run else { continue };
            // A run published as a derived file names its object on the artefact, as the footprint reaches it.
            if run.object.is_none() {
                run.object = artefact.object.as_ref().and_then(|object| object.name.clone());
            }
            if run.object.is_none() {
                return Err(corrupt("a search run the audit must read names no object"));
            }
            let key = ObjectKey::new(run.object_key()?)?;
            let name = erase_progress::audited_name(&key);
            let found = match self.known(&name) {
                Some(known) => known,
                None if !self.admit() => Read::Unread,
                None => {
                    let t_e = erased.t_e;
                    let mut holds = false;
                    let read = rtdb_search::visit_run_versions(&self.buffers, &self.memory, slug, &run,
                        |iid, system_from| { holds |= system_from <= t_e && subjects.contains(&iid); Ok(()) }).await;
                    match read {
                        Ok(pages) => self.settle(name, holds, pages).await?,
                        Err(error) if error.code == "rtdb/unit-unreadable" => Read::Clean,
                        Err(error) => return Err(error),
                    }
                }
            };
            read_runs.push((key, found));
        }
        Ok(read_runs)
    }
}

/// Whether `file`'s catalog record carries bytes a value derives outside the sealed units an erase punctures: valid-time
/// bounds finer than `rtdb_format::catalog_time`'s grain, or a derived file's record that reveals a value.
fn value_bearing(file: &publication::File) -> bool {
    let temporal = file.summary.as_ref().and_then(|summary| summary.metadata.as_ref()).and_then(|metadata| metadata.temporal_metadata.as_ref());
    temporal.is_some_and(|temporal| !rtdb_format::catalog_time::is_coarsened(temporal))
        || file.artefacts.iter().filter_map(|artefact| artefact.metadata.as_ref()).any(rtdb_search::record_reveals_values)
}

/// The key `file`'s data object is read under, where it has one.
fn data_key(file: &publication::File, slug: &TableSlug) -> Result<Option<ObjectKey>> {
    if file.data.is_none() { return Ok(None) }
    Ok(Some(CatalogTrie::published(file)?.data_key(slug)?))
}

/// The databases whose descendants `issuer`'s erase reaches: `issuer`, and every database id declared lost whose chain
/// of successors leads to it, so that the forks taken of a lost database before its loss are its successor's family.
fn family(issuer: Uuid, lost: &super::LossLinks) -> BTreeSet<Uuid> {
    let mut family = BTreeSet::from([issuer]);
    while let Some(predecessor) = lost.iter()
        .find(|(predecessor, successor)| family.contains(successor) && !family.contains(predecessor))
        .map(|(predecessor, _)| *predecessor)
    {
        family.insert(predecessor);
    }
    family
}

/// Whether `member` is in the subtree of the databases `family` holds: one of them, or a descendant of one.
fn in_subtree(family: &BTreeSet<Uuid>, member: &Member) -> bool {
    family.contains(&member.database) || member.chain.iter().any(|db| family.contains(db))
}

impl Collector {
    /// Every database of `of`'s lineage tree with a root, read through the lineage manifests (L9), each with its newest
    /// root installed. Only a member of the tree shares a file with `of`'s subtree. A fork child that cut no root of
    /// its own reads the parent's root it was born on, so that root stands for it. A declared loss's successor is the
    /// lost database id's child, so it and its forks count as the lost database id's descendants.
    async fn members(&self, of: Uuid) -> Result<Vec<Member>> {
        let databases: Vec<Uuid> = super::lineage::tree(self.storage.store.as_ref(), of).await?.into_iter().map(|(db, _)| db).collect();
        let cache = crate::multi::page_cache(self.storage.options.cache_bytes, &self.storage.options.memory);
        let mut members = Vec::new();
        for database in databases {
            let (root, through, born_of) = match newest_cold(self.storage.store.as_ref(), database).await? {
                Some(ColdRoot::Root(root)) => (rtdb_types::kernel::ObjectRef {
                    name: rtdb_index::catalog::root_name(crate::head::database_id(database), root.root_publish.through),
                    digest: root.root_publish.root,
                }, root.root_publish.through.0, None),
                Some(ColdRoot::Fork(fork)) => (rtdb_types::kernel::ObjectRef {
                    name: rtdb_index::catalog::root_name(crate::head::database_id(fork.parent), Pos(fork.at)),
                    digest: fork.root,
                }, fork.at, Some(fork.parent)),
                Some(ColdRoot::Empty { .. }) | None => continue,
            };
            let catalog = BoundedCatalog::install(root, &self.storage.store, self.storage.object_names(database).await?, Arc::clone(&cache)).await?;
            let recorded: Vec<Uuid> = catalog.fold_meta()?.map(|meta| meta.ancestors().iter()
                .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
            // A child born on its parent's root reads the parent's fold, whose ancestors are the parent's.
            let ancestors = match born_of {
                Some(parent) => std::iter::once(parent).chain(recorded).collect(),
                None => recorded,
            };
            let lost = super::loss_links(self.storage.store.as_ref(), std::iter::once(database).chain(ancestors.iter().copied())).await?;
            let chain = super::lineage::through_losses(database, ancestors, &lost);
            let successors = LineageSuccessors::resolved(Arc::clone(&self.storage.store), Arc::clone(self.storage.units.keys()), database, &chain);
            let catalog = catalog.with_successors(Arc::new(successors));
            members.push(Member { database, root, catalog: Arc::new(catalog), through, chain });
        }
        Ok(members)
    }

    /// Runs `issuer`'s erase job for every erase in its ledger: what an Erasure timer of `issuer` fires, on a node of
    /// its pool. Each pass walks only the databases whose newest root it has not covered for that erase, so a pass
    /// after a descendant's later flush covers that flush. Returns, per erase position, what the job did.
    ///
    /// Its uploads are tagged pending ([`super::tags::EraseUploads`]), whatever the issuer's writer epoch: collection deletes
    /// none of them until the pass's keyring compare-and-swap has named it, so no successor it records can name a
    /// replacement collection has taken. A pass that fails before its swap leaves its uploads to the issuer's disposal.
    pub async fn run_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseOutcome>> {
        let domain = self.storage.domain.as_str().to_owned();
        let mut outcomes = BTreeMap::new();
        let positions = erase_ledger::listed(self.storage.store.as_ref(), &domain, issuer).await?;
        if positions.is_empty() {
            return Ok(outcomes);
        }
        // The successors record it as provenance; it fences nothing, since collection spares the uploads until named.
        let writer_epoch = super::registered_epoch(self.storage.store.as_ref(), issuer).await?;
        let members = self.members(issuer).await?;
        let resolved = match members.iter().find(|member| member.database == issuer) {
            Some(own) => own.catalog.fold_meta()?.map(|meta| (own, meta)),
            None => None,
        };
        let Some((own, own_meta)) = resolved else {
            return self.unresolved_issuer(issuer, positions).await.map(|()| outcomes);
        };
        // The ledger's marks are units of the issuer's fork family like its entries, published once per erase.
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units.keys()), own_meta.lineage()));
        let marking = self.storage.units.sealing(Arc::clone(&marks),
            super::tags::EraseUploads::new(Arc::clone(&self.storage.store), issuer) as Arc<dyn rtdb_storage::sealing::unit_store::UploadTag>);
        // The issuer's predecessors through losses are among its own chain, so its chain's losses are all `family` reads.
        let lost = super::loss_links(self.storage.store.as_ref(), std::iter::once(issuer).chain(own.chain.iter().copied())).await?;
        let family = family(issuer, &lost);
        let (mut failed, mut unfinished, mut incidents) = (Vec::new(), Vec::new(), Vec::new());
        for position in positions {
            let covered = erase_progress::covered(self.storage.store.as_ref(), &domain, issuer, position).await?;
            let (mut entry, mut subjects) = erase_ledger::subjects(self.storage.store.as_ref(), &domain, issuer, position).await?;
            if let Some(request) = entry.predicate
                && self.resolve_predicate_roots(issuer, position, &entry, request, &members, marking.as_ref()).await?
            {
                (entry, subjects) = erase_ledger::subjects(self.storage.store.as_ref(), &domain, issuer, position).await?;
            }
            let clean = erase_progress::audited(self.storage.store.as_ref(), &domain, issuer, position).await?;
            let record = AuditRecord { store: Arc::clone(&marking), domain: &domain, issuer, position };
            let mut content = self.content_audit(&subjects, clean, Some(record));
            let erased = Erased { issuer, position, subjects: &subjects };
            let mut outcome = self.erase(&erased, &family, writer_epoch, &members, &covered, entry.erase_by, &mut content).await?;
            if outcome.punctured > 0 {
                erase_ledger::record_punctured(marking.as_ref(), &domain, issuer, position).await?;
            }
            self.judge_punctures(marking.as_ref(), &domain, issuer, position, entry.erase_by, &mut outcome).await?;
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
                content.after_swap(self.storage.unshared_buffers(self.storage.options.buffer_bytes));
                let audit = self.audit_erased_content(&erased, &family, &mut content).await?;
                if audit.failed() {
                    tracing::error!(metric = "rtdb_erasure_audit_failed", %issuer, position, ?audit,
                        "An erased iid is still reachable after its erase job's pass; the job runs again");
                    failed.push(position);
                } else if audit.unfinished {
                    unfinished.push(position);
                }
                outcome.audit = Some(audit);
            }
            if outcome.audit.as_ref().is_none_or(EraseAudit::passed) {
                for member in members.iter().filter(|member| outcome.reached.contains(&member.database)) {
                    erase_progress::record_covered(marking.as_ref(), &domain, issuer, position, member.database, member.through).await?;
                }
                if let Some(request) = entry.predicate {
                    self.spend_predicate_key(issuer, position, &entry, request, &members).await?;
                }
            }
            marks.publish().await?;
            outcomes.insert(position, outcome);
        }
        if !incidents.is_empty() {
            return Err(ErasureIncident::failure(&incidents));
        }
        // The timer that ran this pass stays armed, and coverage was not recorded, so the next pass walks them again.
        if !failed.is_empty() {
            return Err(Anomaly::fault("rtdb.multi/erase-audit-failed",
                format!("The audit after {issuer}'s erase job found erased iids still reachable for the erases at {failed:?}")));
        }
        if !unfinished.is_empty() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/erase-audit-unfinished",
                format!("The audit after {issuer}'s erase job read its page budget before finishing the erases at {unfinished:?}")));
        }
        Ok(outcomes)
    }

    /// Resolves `issuer`'s predicate erase at `position` for every member of its scope with no complete resolution,
    /// from the newest root and every named root of it the pass walks, and records each resolution; nothing wakes, so
    /// a parked member is resolved here or by its writer once it wakes. Answers whether it recorded any.
    async fn resolve_predicate_roots(
        &self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, request: [u8; 32], members: &[Member], sealing: &dyn ObjectStore,
    ) -> Result<bool> {
        let domain = self.storage.domain.as_str();
        let resolutions = erase_ledger::resolutions(self.storage.store.as_ref(), domain, issuer, position).await?;
        let scope = entry.scope();
        let erase = PredicateErase { issuer, t_e: entry.t_e, scope: &scope, resolutions: &resolutions };
        let due: Vec<&Member> = members.iter().filter(|member| erase.job_resolves(member.database)).collect();
        if due.is_empty() { return Ok(false); }
        let predicate = self.open_predicate(issuer, position, request).await?;
        let table = erase_ledger::predicate_table(entry)?;
        for member in due {
            let cut = member.catalog.fold_meta()?.map(|meta| meta.head().system_time)
                .ok_or_else(|| Anomaly::fault("rtdb.multi/erase-job", "A root records no fold metadata"))?;
            let iids = self.predicate_iids(member, table, &predicate, entry.t_e).await?;
            let resolver = Resolver::Root { through: member.through, cut };
            erase_ledger::record_resolution(sealing, domain, issuer, position, member.database, resolver, &iids).await?;
        }
        Ok(true)
    }

    /// The keyed iids of every entity of `table` a put at or below `t_e` holds under `predicate`, in `member`'s newest
    /// root and every named root of it.
    async fn predicate_iids(
        &self, member: &Member, table: &rtdb_types::TableRef, predicate: &rtdb_types::ErasePredicate, t_e: Timestamp,
    ) -> Result<BTreeSet<rtdb_types::Iid>> {
        let buffers = self.storage.unshared_buffers(self.storage.options.buffer_bytes);
        let cancellation = CancellationToken::new();
        let mut iids = BTreeSet::new();
        for catalog in self.retained_catalogs(member).await? {
            let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { continue };
            for descriptor in catalog.tries(table).await?.descriptors() {
                if descriptor.data.is_none() { continue; }
                let trie = CatalogTrie::published(descriptor)?;
                match rtdb_query::predicate_iids_of(&buffers, &self.storage.options.memory, &cancellation, &slug, &trie, predicate, t_e).await {
                    Ok(found) => iids.extend(found),
                    // A punctured page holds only what an erase already names.
                    Err(error) if error.code == "rtdb/unit-unreadable" => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(iids)
    }

    /// Records, before `database` is disposed, its resolution of every predicate erase of its chain whose scope names it
    /// and that it has not completely resolved, so that the predicate key is never destroyed past a database no
    /// resolution covers. Its log has ended, so the root its head is held at holds every version it will ever hold, and
    /// a resolution from it is complete; with no root it holds nothing. Refuses [`DISPOSAL_AWAITS_RESOLUTION`] while one
    /// cannot be resolved, raising [`ErasureIncident::DisposalUnresolved`] once that erase's deadline is within
    /// [`DISPOSAL_RESOLUTION_MARGIN`].
    pub(crate) async fn resolve_before_disposal(&self, database: Uuid) -> Result<()> {
        let store = self.storage.store.as_ref();
        let domain = self.storage.domain.as_str();
        let mut issuer = database;
        while let Some(parent) = super::lineage::lineage(store, issuer).await?.born_of {
            issuer = parent.database;
            for position in erase_ledger::listed(store, domain, issuer).await? {
                let entry = erase_ledger::entry(store, domain, issuer, position).await?;
                let Some(request) = entry.predicate else { continue };
                if !entry.scope().contains(&database)
                    || erase_ledger::resolutions(store, domain, issuer, position).await?.complete(database, entry.t_e)
                {
                    continue;
                }
                if let Err(error) = self.resolve_ended(issuer, position, &entry, request, database).await {
                    let margin = i64::try_from(DISPOSAL_RESOLUTION_MARGIN.as_micros()).unwrap_or(i64::MAX);
                    let paging_from = Timestamp(entry.erase_by.0.saturating_sub(margin));
                    // Unwitnessed, it cannot tell it is clear of the margin, so it pages rather than wait silently.
                    let within = match self.storage.collection_witnesses.as_ref().or(self.storage.time_witnesses.as_ref()) {
                        Some(witnesses) => rtdb_log::signed_time::fresh(witnesses.as_ref()).await.map_or(true, |now| now.upper >= paging_from),
                        None => true,
                    };
                    if within {
                        ErasureIncident::DisposalUnresolved { database, issuer, position, erase_by: entry.erase_by }.raise();
                    }
                    return Err(Anomaly::new(AnomalyCategory::Busy, DISPOSAL_AWAITS_RESOLUTION, format!(
                        "{database} is not disposed until it resolves the predicate erase at {position} of {issuer} ({})", error.code)));
                }
            }
        }
        Ok(())
    }

    /// Records the ended `database`'s resolution of `issuer`'s predicate erase at `position`, at its head.
    async fn resolve_ended(&self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, request: [u8; 32], database: Uuid) -> Result<()> {
        let members = self.members(issuer).await?;
        let own_meta = members.iter().find(|member| member.database == issuer)
            .and_then(|own| own.catalog.fold_meta().transpose())
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/erase-job", format!("{issuer} has no root to publish through")))??;
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units.keys()), own_meta.lineage()));
        let sealing = self.storage.units.sealing(Arc::clone(&marks),
            super::tags::EraseUploads::new(Arc::clone(&self.storage.store), issuer) as Arc<dyn rtdb_storage::sealing::unit_store::UploadTag>);
        let predicate = self.open_predicate(issuer, position, request).await?;
        let iids = match members.iter().find(|member| member.database == database) {
            Some(member) => self.predicate_iids(member, erase_ledger::predicate_table(entry)?, &predicate, entry.t_e).await?,
            None => BTreeSet::new(),
        };
        let domain = self.storage.domain.as_str();
        erase_ledger::record_resolution(sealing.as_ref(), domain, issuer, position, database, Resolver::Writer, &iids).await?;
        marks.publish().await?;
        Ok(())
    }

    /// `issuer`'s predicate of its erase under `request`, opened under its predicate key; a fault once the key is gone,
    /// since the job only opens it for a member that still has to resolve it.
    async fn open_predicate(&self, issuer: Uuid, position: u64, request: [u8; 32]) -> Result<rtdb_types::ErasePredicate> {
        let sealed = erase_ledger::sealed_predicate(self.storage.store.as_ref(), self.storage.domain.as_str(), issuer, request).await?
            .ok_or_else(|| corrupt(format!("The erase at {position} names a sealed predicate its ledger does not hold")))?;
        let (vault, group) = (self.predicate_vault(issuer), key_id(issuer, request));
        if vault.destroyed(group).await? {
            return Err(Anomaly::fault(erase_ledger::PREDICATE_SPENT,
                format!("The predicate key of the erase at {position} was destroyed before every database of its scope resolved it")));
        }
        ciborium::from_reader(vault.open(group, request, &sealed).await?.bytes.as_slice()).map_err(corrupt)
    }

    pub(crate) fn predicate_vault(&self, issuer: Uuid) -> rtdb_crypt::CustodyVault {
        rtdb_crypt::CustodyVault::in_home(issuer, self.storage.families.custody_keys(issuer))
    }

    /// Destroys the predicate key of `issuer`'s erase at `position` once it is spent: every rooted member of its scope
    /// covered by the job at its newest root, and every database of its scope but the issuer, disposed ones included,
    /// with a complete resolution recorded. A complete resolution reads every root a fork can still be cut from, so after
    /// it the keyed iids it recorded stand in for the predicate. Repeatable.
    async fn spend_predicate_key(&self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, request: [u8; 32], members: &[Member]) -> Result<()> {
        let domain = self.storage.domain.as_str();
        let recorded = erase_progress::covered(self.storage.store.as_ref(), domain, issuer, position).await?;
        let covered: BTreeSet<Uuid> = members.iter()
            .filter(|member| recorded.get(&member.database).is_some_and(|through| *through >= member.through))
            .map(|member| member.database).collect();
        let rooted: BTreeSet<Uuid> = members.iter().map(|member| member.database).collect();
        let resolutions = erase_ledger::resolutions(self.storage.store.as_ref(), domain, issuer, position).await?;
        let scope = entry.scope();
        let erase = PredicateErase { issuer, t_e: entry.t_e, scope: &scope, resolutions: &resolutions };
        if !erase.key_spent(&rooted, &covered) { return Ok(()); }
        self.predicate_vault(issuer).revoke(key_id(issuer, request)).await
    }

    /// Answers a pass over `issuer`'s erases at `positions` where `issuer` has no root: done only for a disposed
    /// issuer that nothing reads any more, whose ledger its sweep removes. An issuer still to cut its first root is
    /// retried; a disposed one a fork child or an open fork edge still reads raises
    /// [`ErasureIncident::IssuerUnresolved`]. Either error leaves the Erasure timer armed.
    async fn unresolved_issuer(&self, issuer: Uuid, positions: Vec<u64>) -> Result<()> {
        let store = self.storage.store.as_ref();
        if !super::disposed(store, issuer).await? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/erase-issuer-unrooted",
                format!("{issuer} has cut no root its erases at {positions:?} can be scoped by yet")));
        }
        let lineage = super::lineage::lineage(store, issuer).await?;
        if lineage.children.is_empty() && lineage.edges.is_empty() {
            return Ok(());
        }
        let incident = ErasureIncident::IssuerUnresolved { issuer, positions };
        incident.raise();
        Err(ErasureIncident::failure(&[incident]))
    }

    /// A content-level audit of the erase of `subjects` for one pass, past the objects `clean` names.
    fn content_audit<'a>(&self, subjects: &'a ErasedSubjects, clean: BTreeSet<String>, record: Option<AuditRecord<'a>>) -> ContentAudit<'a> {
        ContentAudit {
            subjects, buffers: self.storage.unshared_buffers(self.storage.options.buffer_bytes), memory: Arc::clone(&self.storage.options.memory),
            clean, held: BTreeSet::new(), record, remaining: self.storage.options.erase_audit_pages, unfinished: false,
        }
    }

    /// Whether `file` of `table` holds a version at or below `t_e` of a subject of `subjects`, read whatever its
    /// summary says.
    #[cfg(test)]
    pub(crate) async fn content_holds(&self, table: &TableRef, slug: &TableSlug, file: &publication::File, subjects: &ErasedSubjects) -> Result<bool> {
        let mut content = self.content_audit(subjects, BTreeSet::new(), None);
        content.remaining = usize::MAX;
        Ok(content.data_file(table, slug, file).await? == Read::Holds)
    }

    /// The pages of `file`'s data object that hold a version at or below `t_e` of a subject of `subjects`, as the
    /// erase job's [`PageIndex`] for `catalog` finds them.
    #[cfg(test)]
    pub(crate) async fn erased_data_pages(
        &self, catalog: &BoundedCatalog, table: &TableRef, file: &publication::File, subjects: &ErasedSubjects,
    ) -> Result<Option<BTreeSet<u32>>> {
        let index = RootPages {
            catalog, units: &self.storage.units, buffers: self.storage.unshared_buffers(self.storage.options.buffer_bytes), memory: Arc::clone(&self.storage.options.memory),
        };
        index.data_pages(table, file, subjects).await
    }

    /// Whether `file` of `table` was read whole within `budget` pages and holds no version at or below `t_e` of a
    /// subject of `subjects`: what leaves an original the locators reach unrewritten.
    #[cfg(test)]
    pub(crate) async fn content_file_clean(
        &self, table: &TableRef, slug: &TableSlug, file: &publication::File, subjects: &ErasedSubjects, budget: usize,
    ) -> Result<bool> {
        let mut content = self.content_audit(subjects, BTreeSet::new(), None);
        content.remaining = budget;
        content.file_clean(table, slug, file).await
    }

    /// The audit of each erase in `issuer`'s ledger as the domain stands now, by ledger position, past what earlier
    /// passes read clean; it records nothing.
    #[cfg(test)]
    pub(crate) async fn audit_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseAudit>> {
        let domain = self.storage.domain.as_str();
        let members = self.members(issuer).await?;
        let Some(own) = members.iter().find(|member| member.database == issuer) else { return Ok(BTreeMap::new()) };
        let lost = super::loss_links(self.storage.store.as_ref(), std::iter::once(issuer).chain(own.chain.iter().copied())).await?;
        let family = family(issuer, &lost);
        let mut audits = BTreeMap::new();
        for position in erase_ledger::listed(self.storage.store.as_ref(), domain, issuer).await? {
            let (_, subjects) = erase_ledger::subjects(self.storage.store.as_ref(), domain, issuer, position).await?;
            let clean = erase_progress::audited(self.storage.store.as_ref(), domain, issuer, position).await?;
            let mut content = self.content_audit(&subjects, clean, None);
            audits.insert(position, self.audit_erased_content(&Erased { issuer, position, subjects: &subjects }, &family, &mut content).await?);
        }
        Ok(audits)
    }

    /// The audit after an erase pass, over every database of the issuer's subtree with a root, each read as it is
    /// now: see [`EraseAudit`].
    async fn audit_erased_content(&self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, content: &mut ContentAudit<'_>) -> Result<EraseAudit> {
        let mut audit = EraseAudit::default();
        let (mut files, mut runs, mut bearing) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        let (mut replaced, mut leftover) = (BTreeSet::new(), BTreeSet::new());
        let tables = erased.tables();
        let members = self.members(erased.issuer).await?;
        let subtree: BTreeSet<Uuid> = members.iter().filter(|member| in_subtree(family, member)).map(|member| member.database).collect();
        let outside = self.outside_reach(erased.issuer, &members, &subtree, &tables).await?;
        let mut sketches = BTreeSet::new();
        for member in members.iter().filter(|member| subtree.contains(&member.database)) {
            for catalog in self.retained_catalogs(member).await? {
                for page in erased.sketch_pages(&catalog).await? {
                    if outside.contains(&page) || !sketches.insert(page.clone()) { continue; }
                    match self.storage.store.get(&page).await {
                        Ok(_) => audit.sketch_pages += 1,
                        Err(rtdb_storage::Error::KeyPunctured { .. }) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                for table in &tables {
                    let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { continue };
                    // An original only the subtree reads is read as it is stored, past its successors: a page of it
                    // holding an erased version must no longer open.
                    let originals = catalog.with_successors(Arc::new(NoSuccessors)).tries(table).await?;
                    for descriptor in originals.descriptors() {
                        let Some((key, _, _)) = data_object(descriptor)? else { continue };
                        if outside.contains(&key) { continue; }
                        if content.data_file(table, &slug, descriptor).await? == Read::Holds {
                            files.insert(key.clone());
                        }
                        if !replaced.insert(key.clone()) || !content.charge() || self.opens(&key).await? { continue; }
                        for (object, _, _) in sealed_objects(descriptor)? {
                            if object == key || outside.contains(&object) || leftover.contains(&object) { continue; }
                            if !content.charge() { break; }
                            if self.opens(&object).await? { leftover.insert(object); }
                        }
                    }
                    for descriptor in catalog.tries(table).await?.descriptors() {
                        if content.data_file(table, &slug, descriptor).await? == Read::Holds {
                            files.extend(data_key(descriptor, &slug)?);
                        }
                        runs.extend(content.holding_runs(table, &slug, descriptor).await?);
                        if value_bearing(descriptor) {
                            bearing.insert((table.clone(), descriptor.trie_key().to_owned()));
                        }
                    }
                }
            }
        }
        audit.data_files = files.len();
        audit.search_runs = runs.len();
        audit.replaced_objects = leftover.len();
        audit.value_bearing_records = bearing.len();
        audit.unfinished = content.unfinished;
        Ok(audit)
    }

    /// Whether `object` opens to a reader, read from its first byte: a punctured object opens for none, and one that is
    /// absent refuses the audit rather than pass for punctured.
    async fn opens(&self, object: &ObjectKey) -> Result<bool> {
        match self.storage.store.get_range(object, 0..1).await {
            Ok(_) => Ok(true),
            Err(rtdb_storage::Error::KeyPunctured { .. }) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// `member`'s newest root and every root its registry names, the roots its fork children pin included, each read
    /// through its own successors.
    async fn retained_catalogs(&self, member: &Member) -> Result<Vec<Arc<BoundedCatalog>>> {
        let cache = crate::multi::page_cache(self.storage.options.cache_bytes, &self.storage.options.memory);
        let mut catalogs = vec![Arc::clone(&member.catalog)];
        for root in super::named_roots(self.storage.store.as_ref(), member.database).await? {
            if root == member.root { continue; }
            let installed = BoundedCatalog::install(root, &self.storage.store, self.storage.object_names(member.database).await?, Arc::clone(&cache)).await?;
            let successors = Arc::new(LineageSuccessors::resolved(Arc::clone(&self.storage.store), Arc::clone(self.storage.units.keys()), member.database, &member.chain));
            catalogs.push(Arc::new(installed.with_successors(successors)));
        }
        Ok(catalogs)
    }

    /// Every object a root outside `subtree` reaches among the files of `tables`, and every sketch page of `tables` such
    /// a root names: the newest root of each database outside it, and every root its registry names, each read through
    /// its own successors.
    ///
    /// An ended ancestor of `issuer` counts as inside (IDEAL §6.2 step 4): what of its objects only the subtree reads,
    /// through a root a child pins, is punctured, and a live database outside that reads one is a member of its own.
    async fn outside_reach(&self, issuer: Uuid, members: &[Member], subtree: &BTreeSet<Uuid>, tables: &[rtdb_types::TableRef]) -> Result<BTreeSet<ObjectKey>> {
        let mut inside = subtree.clone();
        if let Some(own) = members.iter().find(|member| member.database == issuer) {
            for ancestor in &own.chain {
                if super::disposed(self.storage.store.as_ref(), *ancestor).await? {
                    inside.insert(*ancestor);
                }
            }
        }
        let mut reached = BTreeSet::new();
        for member in members.iter().filter(|member| !inside.contains(&member.database)) {
            for catalog in self.retained_catalogs(member).await? {
                for table in tables {
                    let oid = catalog.table_catalog().entry(table).map(|entry| entry.oid);
                    reached.extend(oid.map(|oid| catalog.sketch_page_key(oid)).transpose()?.flatten());
                    for descriptor in catalog.tries(table).await?.descriptors() {
                        for name in descriptor.object_names() {
                            reached.insert(ObjectKey::new(published_object_key(name)?)?);
                        }
                    }
                }
            }
        }
        Ok(reached)
    }

    /// One erase of `issuer`'s, admitted at `subjects.t_e`, across the issuer and every descendant of it in `members`
    /// whose newest root `covered` does not already reach.
    ///
    /// A file a database already reads through a successor is a replacement an earlier pass wrote, which a pass after
    /// a failed or unfinished audit reaches again: `content` reads it first, and it is left as it is only where it was
    /// read whole and holds none. One whose read the budget leaves undone is rewritten.
    #[allow(clippy::too_many_arguments)]
    async fn erase(
        &self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, writer_epoch: u64, members: &[Member], covered: &BTreeMap<Uuid, u64>,
        erase_by: Timestamp, content: &mut ContentAudit<'_>,
    ) -> Result<EraseOutcome> {
        let (issuer, subjects) = (erased.issuer, erased.subjects);
        let subtree: BTreeSet<Uuid> = members.iter().filter(|member| in_subtree(family, member)).map(|member| member.database).collect();
        let due: Vec<&Member> = members.iter()
            .filter(|member| subtree.contains(&member.database))
            .filter(|member| covered.get(&member.database).is_none_or(|through| *through < member.through))
            .collect();
        let mut outcome = EraseOutcome { reached: due.iter().map(|member| member.database).collect(), ..EraseOutcome::default() };
        if due.is_empty() { return Ok(outcome); }
        let tables: Vec<_> = subjects.tables.keys().cloned().collect();
        let outside = self.outside_reach(issuer, members, &subtree, &tables).await?;
        // A replacement is scoped to the issuer, so it masks only the erases the issuer's whole subtree reads: those of
        // the issuer's chain, never a descendant's own.
        let own = members.iter().find(|member| member.database == issuer)
            .ok_or_else(|| Anomaly::fault("rtdb.multi/erase-job", "The erase job's members hold no root of its issuer"))?;
        let scope_erasures = self.storage.chain_erasures_now(issuer, &own.catalog).await?;
        let scoped = ScopedErase {
            t_e: subjects.t_e,
            iids: Arc::new(subjects.tables.values().flatten().copied().collect()),
        };
        // Each keyring's edits, applied in one compare-and-swap per keyring once every patch is written.
        let mut edits: BTreeMap<KeyringId, Vec<ObjectErasure>> = BTreeMap::new();
        let mut seen: BTreeSet<ObjectKey> = BTreeSet::new();
        let uploads = super::tags::EraseUploads::new(Arc::clone(&self.storage.store), issuer);
        let reading: Vec<&Member> = members.iter().filter(|member| subtree.contains(&member.database)).collect();
        self.erase_sketch_pages(erased, &reading, &outside, &mut edits, &mut outcome).await?;
        for member in due {
            let lineage = member.catalog.fold_meta()?.map(|meta| meta.lineage())
                .ok_or_else(|| Anomaly::fault("rtdb.multi/erase-job", "A root records no fold metadata"))?;
            let keys = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units.keys()), lineage));
            let sealing = self.storage.units.sealing(Arc::clone(&keys), Arc::clone(&uploads) as Arc<dyn rtdb_storage::sealing::unit_store::UploadTag>);
            let mut files: Vec<Option<Vec<u8>>> = Vec::new();
            let mut replaced: Vec<(publication::File, u32)> = Vec::new();
            let catalogs = self.retained_catalogs(member).await?;
            for catalog in &catalogs {
                for table in &tables {
                    let tries = catalog.tries(table).await?;
                    let mut published = BTreeSet::new();
                    for descriptor in catalog.with_successors(Arc::new(NoSuccessors)).tries(table).await?.descriptors() {
                        published.extend(data_object(descriptor)?.map(|(key, _, _)| key));
                    }
                    let slug = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone());
                    let index = RootPages {
                        catalog, units: &self.storage.units, buffers: self.storage.unshared_buffers(self.storage.options.buffer_bytes),
                        memory: Arc::clone(&self.storage.options.memory),
                    };
                    for (position, descriptor) in tries.descriptors().iter().enumerate() {
                        let Some((key, _, _)) = data_object(descriptor)? else { continue };
                        if seen.contains(&key) { continue; }
                        let reached = footprint(&Site::File { table, file: descriptor }, subjects, &index).await?;
                        if reached.is_empty() { continue; }
                        seen.insert(key.clone());
                        let runs_only = reached.iter().all(|object| object.kind == PageKind::SearchRun);
                        // A run over blocks beyond its writer's is one object, so it is kept or replaced whole: the
                        // writer is left as it is only where every run it carries was read whole and holds none.
                        if runs_only && let Some(slug) = &slug
                            && content.runs(table, slug, descriptor).await?.iter().all(|(_, read)| *read == Read::Clean)
                        {
                            continue;
                        }
                        // A file the locators reach, an original or a replacement an earlier pass wrote, is left as it
                        // is only where it was read whole and holds none.
                        if let Some(slug) = &slug {
                            let skip = if published.contains(&key) {
                                content.file_clean(table, slug, descriptor).await?
                            } else {
                                content.data_file(table, slug, descriptor).await? == Read::Clean
                            };
                            if skip { continue; }
                        }
                        let (_, seal, pages) = data_object(descriptor)?.ok_or_else(|| corrupt("a reached file without a sealed data object"))?;
                        let lost = self.storage.units.keys().lost_pages(&key, seal, pages).await?;
                        if !lost.is_empty() {
                            outcome.lost.insert(key, lost);
                            continue;
                        }
                        let job = successor_job(&tries, position, catalog.at(), scoped.clone())?;
                        let value = super::jobs::partition_of(
                            catalog, catalog.at().0, Some(std::slice::from_ref(table)), self.storage.lineage_keys(member.database).await?,
                            Arc::clone(&scope_erasures),
                        ).await?;
                        let compactor = SegmentCompactor::new(Arc::clone(&sealing), Arc::new(super::jobs::AtRoot(value)),
                            Arc::clone(&self.storage.options.memory), rtdb_format::keys::CURRENT_STORAGE_VERSION,
                            rtdb_types::StorageEpoch(0), MergeConfig::default())?;
                        let record = compactor.execute(job.job(), &CancellationToken::new()).await?;
                        files.push(match Replacement::of(&record)? {
                            Replacement::Emptied => None,
                            // A replacement names no derived files: a query reads it by exact scan until an artefact job
                            // builds its own, so no artefact built over the erased rows is ever served for it.
                            Replacement::File(mut file) => {
                                file.artefacts.clear();
                                Some(file.descriptor_body())
                            }
                        });
                        replaced.push((descriptor.as_ref().clone(), u32::try_from(files.len() - 1).map_err(corrupt)?));
                    }
                }
            }
            if files.is_empty() {
                keys.publish().await?;
                continue;
            }
            let key = patch_key(self.storage.domain.as_str(), issuer, erased.position)?;
            // TODO(wp3-keyhome-d23ae830): keyhome names the issuer's segment ordinal here; the registered writer epoch stands in for it.
            let patch = PublishedPatch::publish(sealing.as_ref(), &keys, key, &Patch { files }, issuer, writer_epoch).await?;
            for (old, entry) in replaced {
                for edit in replaced_erasures(&old, &patch, entry, &outside)? {
                    outcome.punctured += usize::from(edit.puncture != Puncture::Keep);
                    edits.entry(edit.seal.ring()).or_default().push(edit);
                }
                outcome.replaced += 1;
            }
        }
        for (ring, edits) in edits {
            self.storage.units.erase(ring, &edits).await?;
        }
        uploads.name_all().await?;
        Ok(outcome)
    }

    /// Judges the punctures of the erase at `position`: those this pass landed, and every earlier landing no witness
    /// judged. Each is late where a keeper-witnessed lower bound on now, over a fresh challenge drawn after it landed,
    /// is past `erase_by − L_KEY`. With no witness this pass's landing is recorded unjudged, never judged on the node's
    /// clock, and a later pass that gets one judges it.
    async fn judge_punctures(
        &self, marking: &dyn ObjectStore, domain: &str, issuer: Uuid, position: u64, erase_by: Timestamp, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        let unjudged = erase_progress::unjudged(self.storage.store.as_ref(), domain, issuer, position).await?;
        if outcome.punctured == 0 && unjudged.is_empty() { return Ok(()); }
        let witnessed = match self.storage.collection_witnesses.as_ref().or(self.storage.time_witnesses.as_ref()) {
            Some(witnesses) => rtdb_log::signed_time::fresh(witnesses.as_ref()).await,
            None => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.clock/unwitnessed", "No keeper witness is wired")),
        };
        match witnessed {
            Ok(witnessed) => {
                let deadline = Timestamp(erase_by.0.saturating_sub(i64::try_from(L_KEY.as_micros()).unwrap_or(i64::MAX)));
                outcome.late = (witnessed.lower > deadline).then_some(witnessed.lower);
                for landing in &unjudged {
                    erase_progress::record_judged(marking, domain, issuer, position, landing).await?;
                }
            }
            Err(error) if outcome.punctured > 0 => {
                let landing = format!("{:032x}", u128::from_be_bytes(rand_landing()?));
                erase_progress::record_unjudged(marking, domain, issuer, position, &landing).await?;
                rtdb_maintenance::gc::erasure_incidents::record_puncture_unjudged();
                tracing::error!(metric = rtdb_maintenance::gc::erasure_incidents::PUNCTURE_UNJUDGED_TOTAL, %issuer, position,
                    code = %error.code, "No keeper witness judges whether an erase's punctures landed by erase_by - L_KEY; a later pass judges them");
            }
            Err(_) => {}
        }
        Ok(())
    }

    /// Punctures each sketch page a current root of the subtree names that may hold an erased value, where no root
    /// outside the subtree names it.
    /// Nothing else a root names changes: the root commits to the page by its digest alone, so a replica installing the
    /// root still reaches its published digest, holding no sketch for the table, and one replaying from it takes each
    /// later page its writer named from the root that names it.
    async fn erase_sketch_pages(
        &self, erased: &Erased<'_>, members: &[&Member], outside: &BTreeSet<ObjectKey>,
        edits: &mut BTreeMap<KeyringId, Vec<ObjectErasure>>, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        let mut pages = BTreeSet::new();
        for member in members {
            for catalog in self.retained_catalogs(member).await? {
                pages.extend(erased.sketch_pages(&catalog).await?);
            }
        }
        for object in pages {
            if outside.contains(&object) || !rtdb_storage::sealing::unit_store::is_unit(&object) { continue; }
            match self.storage.store.get(&object).await {
                Ok(_) => {}
                Err(rtdb_storage::Error::KeyPunctured { .. }) => continue,
                Err(error) => return Err(error.into()),
            }
            let seal = self.storage.units.seal_of(&object).await?;
            edits.entry(seal.ring()).or_default().push(ObjectErasure { object, seal, successors: Vec::new(), puncture: Puncture::Whole });
            outcome.punctured += 1;
            outcome.sketch_pages += 1;
        }
        Ok(())
    }
}

/// A name for one landing of an erase's punctures, unique among its landings.
fn rand_landing() -> Result<[u8; 16]> {
    let mut landing = [0; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut landing)
        .map_err(|_| Anomaly::fault("rtdb.multi/erase-job", "Could not draw a landing name"))?;
    Ok(landing)
}
