//! The erase job (IDEAL §6.2 steps 2–5): for each erase in a database's ledger, the issuer's pool nodes replace every
//! file a version at or below the erase's `t_e` reached, in the issuer and in every descendant, and puncture what no
//! database outside the issuer's subtree still reads. No database wakes: the job reads roots, catalogs and keyrings,
//! and writes only objects and keyrings under the domain.
//!
//! A file's replacement is a patch object holding its new descriptor, named by a successor recorded on page 0 of the
//! file's data object, scoped to the issuer: the issuer and its descendants read the replacement through
//! [`LineageSuccessors`], every other database reads the file itself.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use rtdb_format::{keys::{TableSlug, published_object_key}, log::proto::publication};
use rtdb_index::{
    CatalogTrie,
    catalog::{BoundedCatalog, NoSuccessors, Successors},
    footprint::{ErasedSubjects, PageKind, locators},
};
use rtdb_maintenance::{CompactionExecutor as _, MergeConfig, Replacement, ScopedErase, SegmentCompactor, successor_job};
use rtdb_storage::sealing::{keyrings::{L_KEY, ObjectErasure, PublicationKeys, Successor, UnitKeyrings}, unit_store::UnitStore};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_storage::cache::BufferPool;
use rtdb_types::{
    Anomaly, AnomalyCategory, MemoryBudget, Result, TableRef, Timestamp,
    kernel::{KeyringId, ObjectName, Pos, UnitSeal},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{DomainStorage, erase_ledger};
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

fn patch_key(domain: &str, issuer: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("data/{domain}/patches/{}/{}", issuer.simple(), Uuid::new_v4().simple()))?)
}

/// Every prefix `issuer`'s patches live under in `domain`.
pub(crate) fn patch_prefix(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/patches/{}", issuer.simple())
}

/// The data object of `file`, as its key and seal, where it is sealed.
fn data_object(file: &publication::File) -> Result<Option<(ObjectKey, UnitSeal)>> {
    let Some(data) = &file.data else { return Ok(None) };
    let Some(seal) = data.sealed.as_ref().and_then(publication::SealedUnder::seal) else { return Ok(None) };
    let name: ObjectName = data.name.clone().ok_or_else(|| corrupt("a data object without a name"))?.try_into()?;
    Ok(Some((ObjectKey::new(published_object_key(name)?)?, seal)))
}

/// Every sealed object of `file`, as its key and seal.
fn sealed_objects(file: &publication::File) -> Result<Vec<(ObjectKey, ObjectName, UnitSeal)>> {
    file.sealed_objects()
        .filter_map(|(name, seal)| seal.map(|seal| (name, seal)))
        .map(|(name, seal)| Ok((ObjectKey::new(published_object_key(name)?)?, name, seal)))
        .collect()
}

async fn read_patch(store: &dyn ObjectStore, successor: &Successor) -> Result<Option<publication::File>> {
    let bytes = store.get(&ObjectKey::new(successor.patch.clone())?).await?;
    let Patch { files } = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
    let entry = files.into_iter().nth(usize::try_from(successor.page).map_err(corrupt)?)
        .ok_or_else(|| corrupt(format!("{} holds no file {}", successor.patch, successor.page)))?;
    entry.map(|bytes| publication::File::decode_descriptor_body(&bytes)).transpose()
}

/// The successors one database follows: those scoped to it, to any of its ancestors, or to a lost incarnation's
/// successor it descends from through a declared loss, nearest first.
pub(crate) struct LineageSuccessors {
    store: Arc<dyn ObjectStore>,
    units: UnitStore,
    database: Uuid,
    ancestors: Vec<Uuid>,
    /// The reading database, then its lineage chain through losses, read from the declared losses on first follow.
    lineage: tokio::sync::OnceCell<Vec<[u8; 16]>>,
}

impl LineageSuccessors {
    /// The successors `database` follows, whose ancestors `meta`, its fold metadata, records: a pre-loss sibling fork
    /// of a lost database follows the successors its declared successor's erases scope to it.
    pub(crate) fn of(store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid, meta: &rtdb_index::fold_meta::FoldMeta) -> Self {
        let ancestors = meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.incarnation)).collect();
        Self { store, units, database, ancestors, lineage: tokio::sync::OnceCell::new() }
    }

    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved.
    pub(crate) fn resolved(store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Self {
        let lineage = std::iter::once(database).chain(chain.iter().copied()).map(|db| *db.as_bytes()).collect();
        Self { store, units, database, ancestors: chain.to_vec(), lineage: tokio::sync::OnceCell::new_with(Some(lineage)) }
    }

    /// The object a reader opens in place of the catalog page `page`: the patch its nearest successor names, followed
    /// patch after patch, or `page` itself. A page's successor is recorded on its own leaf, and each patch is a unit
    /// of its own, so a later erase of the same issuer chains from the patch rather than naming the page twice.
    pub(crate) async fn follow_page(&self, page: &ObjectKey) -> Result<ObjectKey> {
        let mut chain = self.page_chain(page).await?;
        Ok(chain.pop().unwrap_or_else(|| page.clone()))
    }

    /// `page`, then each patch its successors lead to, ending at the object a reader opens in its place.
    pub(crate) async fn page_chain(&self, page: &ObjectKey) -> Result<Vec<ObjectKey>> {
        let mut chain = vec![page.clone()];
        for _ in 0..SUCCESSOR_CHAIN {
            let current = chain.last().expect("the chain starts at the page");
            if !rtdb_storage::sealing::unit_store::is_unit(current) { return Ok(chain) }
            let seal = self.units.seal_of(current).await?;
            let Some(successor) = self.units.keys().successor(current, seal, 0, self.lineage().await?).await? else { return Ok(chain) };
            chain.push(ObjectKey::new(successor.patch)?);
        }
        Err(corrupt(format!("{page} links more than {SUCCESSOR_CHAIN} successors")))
    }

    async fn lineage(&self) -> Result<&[[u8; 16]]> {
        self.lineage.get_or_try_init(|| async {
            let seeds = std::iter::once(self.database).chain(self.ancestors.iter().copied());
            let lost = super::loss_links(self.store.as_ref(), seeds).await?;
            let chain = through_losses(self.database, self.ancestors.clone(), &lost);
            Ok::<_, Anomaly>(std::iter::once(self.database).chain(chain).map(|db| *db.as_bytes()).collect())
        }).await.map(Vec::as_slice)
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
            let Some((key, seal)) = data_object(&current)? else { return Ok(Some(current)) };
            let Some(successor) = self.units.keys().successor(&key, seal, 0, self.lineage().await?).await? else { return Ok(Some(current)) };
            match read_patch(self.store.as_ref(), &successor).await? {
                Some(next) => current = Arc::new(next),
                None => return Ok(None),
            }
        }
        Err(corrupt(format!("{} links more than {SUCCESSOR_CHAIN} successors", file.trie_key.as_deref().unwrap_or("a file"))))
    }

    async fn stats_page(&self, page: &ObjectKey) -> Result<Option<Bytes>> {
        let opened = self.follow_page(page).await?;
        if &opened == page { return Ok(None) }
        Ok(Some(self.store.get(&opened).await?))
    }
}

/// Every object a successor of `file`, in any scope, keeps reachable: each patch and each object of the descriptors it
/// holds, transitively. Collection keeps them while the file they replace is reachable, so the keyrings are read fresh:
/// a leased copy can miss a successor named since, and collection would delete its patch.
pub(crate) async fn successor_objects(store: &dyn ObjectStore, keyrings: &UnitKeyrings, file: &publication::File) -> Result<Vec<ObjectKey>> {
    let mut reached = Vec::new();
    let mut pending = vec![file.clone()];
    while let Some(file) = pending.pop() {
        let Some((key, seal)) = data_object(&file)? else { continue };
        for successor in keyrings.fresh_successors(&key, seal, 0).await? {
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

/// One database of the domain the erase job may reach: its newest root, and its lineage chain nearest first.
struct Member {
    database: Uuid,
    /// The newest root, which `catalog` installs.
    root: rtdb_types::kernel::ObjectRef,
    catalog: Arc<BoundedCatalog>,
    /// The through of the root `catalog` installs, which coverage is recorded against.
    through: u64,
    /// Every database whose erase reaches this one: the fold's ancestors, each preceded by the lost incarnations whose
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

    /// The oids of the erased tables whose sketches the stats page `catalog` names may hold an erased value in. A
    /// root the issuer cut has dropped them once it folds the erase, and any other database's root once it folds the
    /// `SketchesDropped` its writer appends for it; a fork child born on a root reads that root's image.
    fn undropped(&self, catalog: &BoundedCatalog) -> BTreeSet<u32> {
        let tables = self.tables();
        if catalog.incarnation() != crate::head::incarnation(self.issuer) { return catalog.undropped_oids(&tables, self.subjects.t_e) }
        if catalog.at().0 >= self.position { return BTreeSet::new() }
        tables.iter().filter_map(|table| catalog.table_catalog().entry(table)).map(|entry| entry.oid).collect()
    }
}

/// One object of a stats page's successor chain, as the subtree's retained roots reach it.
struct StatsLink {
    /// The erased tables' oids whose sketches a root naming it had not yet dropped.
    oids: BTreeSet<u32>,
    /// Whether some database opens this object itself, no successor leading past it.
    opened: bool,
    /// Whether every root naming it may stop reading it: see [`DomainStorage::erase_stats_pages`].
    releasable: bool,
    /// The fork family a patch replacing it is sealed under.
    lineage: rtdb_types::kernel::LineageId,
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
    /// The catalog stats pages it replaced with pages holding no sketch of an erased table.
    pub stats_pages: usize,
    /// Whether every puncture landed after `erase_by − L_KEY`.
    pub late: bool,
    /// Whether a later tenure of the issuer registered roots while the pass ran, so that it recorded nothing: the next
    /// pass, tagged under that tenure, redoes it.
    pub fenced: bool,
    /// What the audit after the pass found, where the pass reached a database and was not fenced.
    pub audit: Option<EraseAudit>,
}

/// What the audit after an erase pass (IDEAL §6.2 "Audit") found still read by the issuer or a descendant. Each
/// retained root is walked as its database reads it, through its successors, and every file of an erased table it
/// reaches is read: the data pages its page index routes a subject to, and every document of each search run it
/// carries. No file summary or locator is trusted. The erase counts as complete only once the audit passes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseAudit {
    /// Data files read whose pages hold a version at or below `t_e` of an erased iid.
    pub data_files: usize,
    /// Search runs read that hold a document of such a version.
    pub search_runs: usize,
    /// Stats pages read with a sketch of an erased table, or punctured with no successor for a reader.
    pub stats_pages: usize,
    /// Whether the pass's page budget ran out before the audit read every object it had to.
    pub unfinished: bool,
}

impl EraseAudit {
    pub fn passed(&self) -> bool { *self == Self::default() }

    /// Whether the audit found an erased version still reachable, rather than only running out of budget.
    pub fn failed(&self) -> bool { self.data_files > 0 || self.search_runs > 0 || self.stats_pages > 0 }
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
    sealing: Arc<dyn ObjectStore>,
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
    /// Each object read clean, by [`erase_ledger::audited_name`]: by an earlier pass, or by this one.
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

    async fn settle(&mut self, name: String, holds: bool, pages: usize) -> Result<Read> {
        self.remaining = self.remaining.saturating_sub(pages.max(1));
        if holds {
            self.held.insert(name);
            return Ok(Read::Holds);
        }
        if let Some(record) = &self.record {
            erase_ledger::record_audited(record.sealing.as_ref(), record.domain, record.issuer, record.position, &name).await?;
        }
        self.clean.insert(name);
        Ok(Read::Clean)
    }

    fn known(&self, name: &str) -> Option<Read> {
        if self.clean.contains(name) { return Some(Read::Clean) }
        self.held.contains(name).then_some(Read::Holds)
    }

    /// Whether `file`'s data object holds a version at or below `t_e` of a subject of `table`, read from the pages its
    /// page index routes a subject to. A punctured object opens for no reader, so nothing of it is held.
    pub(crate) async fn data_file(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<Read> {
        let erased: &'a ErasedSubjects = self.subjects;
        let Some(subjects) = erased.tables.get(table).filter(|subjects| !subjects.is_empty()) else { return Ok(Read::Clean) };
        let Some(key) = data_key(file, slug)? else { return Ok(Read::Clean) };
        let name = erase_ledger::audited_name(&key);
        if let Some(known) = self.known(&name) { return Ok(known) }
        if !self.admit() { return Ok(Read::Unread) }
        let trie = CatalogTrie::published(file)?;
        let t_e = erased.t_e;
        let mut holds = false;
        let read = rtdb_query::visit_trie_headers_of(&self.buffers, &self.memory, &CancellationToken::new(), slug, &trie, subjects,
            |header| { holds |= header.system_from <= t_e; Ok(()) }).await;
        match read {
            Ok(pages) => self.settle(name, holds, pages).await,
            Err(error) if error.code == "rtdb/unit-erased" => Ok(Read::Clean),
            Err(error) => Err(error),
        }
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
        for record in file.artefacts.iter().filter_map(|artefact| artefact.metadata.as_ref()) {
            if record.kind() != rtdb_format::search_manifest::RECORD_KIND { continue }
            let Some(run) = rtdb_format::log::proto::SearchRunChange::from_artefact(record)?.run else { continue };
            if run.object.is_none() { continue }
            let key = ObjectKey::new(run.object_key()?)?;
            let name = erase_ledger::audited_name(&key);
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
                        Err(error) if error.code == "rtdb/unit-erased" => Read::Clean,
                        Err(error) => return Err(error),
                    }
                }
            };
            read_runs.push((key, found));
        }
        Ok(read_runs)
    }
}

/// The key `file`'s data object is read under, where it has one.
fn data_key(file: &publication::File, slug: &TableSlug) -> Result<Option<ObjectKey>> {
    if file.data.is_none() { return Ok(None) }
    Ok(Some(CatalogTrie::published(file)?.data_key(slug)?))
}

/// The lineage chain of `database` whose fold records `ancestors`: the ancestors nearest first, each followed by the
/// lost incarnations whose declared successor it is and by the successors of any it lost, transitively, so that a
/// declared loss's successor and the forks taken of the lost database before the loss read each other's erases.
pub(crate) fn through_losses(database: Uuid, ancestors: Vec<Uuid>, lost: &super::LossLinks) -> Vec<Uuid> {
    let mut chain: Vec<Uuid> = Vec::new();
    let mut pending: Vec<Uuid> = std::iter::once(database).chain(ancestors).collect();
    pending.reverse();
    while let Some(db) = pending.pop() {
        if db != database {
            if chain.contains(&db) { continue; }
            chain.push(db);
        }
        let linked = lost.iter().filter(|(_, successor)| *successor == db).map(|(predecessor, _)| *predecessor)
            .chain(lost.iter().filter(|(predecessor, _)| *predecessor == db).map(|(_, successor)| *successor));
        for next in linked.collect::<Vec<_>>().into_iter().rev() {
            if next != database && !chain.contains(&next) { pending.push(next); }
        }
    }
    chain
}

/// The databases whose descendants `issuer`'s erase reaches: `issuer`, and every incarnation declared lost whose chain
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

impl DomainStorage {
    /// Every database of the domain with a root, by listing `db/*/roots`, each with its newest root installed. A fork
    /// child that cut no root of its own reads the parent's root it was born on, so that root stands for it. A
    /// declared loss's successor counts as a descendant of the lost incarnation, and so do the successor's forks.
    async fn members(&self) -> Result<Vec<Member>> {
        let mut databases = BTreeSet::new();
        for object in self.store.list(Some(&ObjectKey::new("db")?)).await? {
            let mut parts = object.key.as_str().split('/');
            if let (Some("db"), Some(db), Some("roots")) = (parts.next(), parts.next(), parts.next())
                && let Ok(db) = Uuid::try_parse(db)
            {
                databases.insert(db);
            }
        }
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        let mut members = Vec::new();
        for database in databases {
            let (root, through, born_of) = match newest_cold(self.store.as_ref(), database).await? {
                Some(ColdRoot::Root(root)) => (rtdb_types::kernel::ObjectRef {
                    name: rtdb_index::catalog::root_name(crate::head::incarnation(database), root.announce.through),
                    digest: root.announce.root,
                }, root.announce.through.0, None),
                Some(ColdRoot::Fork(fork)) => (rtdb_types::kernel::ObjectRef {
                    name: rtdb_index::catalog::root_name(crate::head::incarnation(fork.parent), Pos(fork.at)),
                    digest: fork.root,
                }, fork.at, Some(fork.parent)),
                Some(ColdRoot::Empty) | None => continue,
            };
            let catalog = BoundedCatalog::install(root, &self.store, self.object_names(database).await?, Arc::clone(&cache)).await?;
            let recorded: Vec<Uuid> = catalog.fold_meta()?.map(|meta| meta.ancestors().iter()
                .map(|ancestor| Uuid::from_bytes(ancestor.incarnation)).collect()).unwrap_or_default();
            // A child born on its parent's root reads the parent's fold, whose ancestors are the parent's.
            let ancestors = match born_of {
                Some(parent) => std::iter::once(parent).chain(recorded).collect(),
                None => recorded,
            };
            let lost = super::loss_links(self.store.as_ref(), std::iter::once(database).chain(ancestors.iter().copied())).await?;
            let chain = through_losses(database, ancestors, &lost);
            let successors = LineageSuccessors::resolved(Arc::clone(&self.store), self.units.clone(), database, &chain);
            let catalog = catalog.with_successors(Arc::new(successors)).with_punctured_stats().await?;
            members.push(Member { database, root, catalog: Arc::new(catalog), through, chain });
        }
        Ok(members)
    }

    /// Runs `issuer`'s erase job for every erase in its ledger: what an Erasure timer of `issuer` fires, on a node of
    /// its pool. Each pass walks only the databases whose newest root it has not covered for that erase, so a pass
    /// after a descendant's later flush covers that flush. Returns, per erase position, what the job did.
    ///
    /// Its uploads are tagged under the issuer's registered tenure, read when the pass starts. Collection keeps them
    /// while that tenure may still be the issuer's, and afterwards exactly while a successor naming them is reachable.
    /// A pass that finds a later tenure registered before it records successors abandons its uploads to collection.
    pub async fn run_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseOutcome>> {
        let domain = self.domain.as_str().to_owned();
        let mut outcomes = BTreeMap::new();
        let positions = erase_ledger::listed(self.store.as_ref(), &domain, issuer).await?;
        if positions.is_empty() {
            return Ok(outcomes);
        }
        let tenure = super::registered_tenure(self.store.as_ref(), issuer).await?;
        let members = self.members().await?;
        let Some(own) = members.iter().find(|member| member.database == issuer) else { return Ok(outcomes) };
        let Some(lineage) = own.catalog.fold_meta()?.map(|meta| meta.lineage()) else { return Ok(outcomes) };
        // The issuer's predecessors through losses are among its own chain, so its chain's losses are all `family` reads.
        let lost = super::loss_links(self.store.as_ref(), std::iter::once(issuer).chain(own.chain.iter().copied())).await?;
        let family = family(issuer, &lost);
        let (mut failed, mut unfinished) = (Vec::new(), Vec::new());
        for position in positions {
            let covered = erase_ledger::covered(self.store.as_ref(), &domain, issuer, position).await?;
            let (entry, subjects) = erase_ledger::subjects(self.store.as_ref(), &domain, issuer, position).await?;
            let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), lineage));
            let sealing = self.units.sealing(Arc::clone(&keys), super::tags::TenureTag::new(Arc::clone(&self.store), issuer, Some(tenure)));
            let clean = erase_ledger::audited(self.store.as_ref(), &domain, issuer, position).await?;
            let record = AuditRecord { sealing: Arc::clone(&sealing), domain: &domain, issuer, position };
            let mut content = self.content_audit(&subjects, clean, Some(record));
            let erased = Erased { issuer, position, subjects: &subjects };
            let mut outcome = self.erase(&erased, &family, tenure, &members, &covered, entry.erase_by, &mut content).await?;
            if !outcome.fenced && !outcome.reached.is_empty() {
                let audit = self.audit(&erased, &family, &mut content).await?;
                if audit.failed() {
                    tracing::error!(metric = "rtdb_erasure_audit_failed", %issuer, position, ?audit,
                        "An erased iid is still reachable after its erase job's pass; the job runs again");
                    failed.push(position);
                } else if audit.unfinished {
                    unfinished.push(position);
                }
                outcome.audit = Some(audit);
            }
            if !outcome.fenced && outcome.audit.as_ref().is_none_or(EraseAudit::passed) {
                for member in members.iter().filter(|member| outcome.reached.contains(&member.database)) {
                    erase_ledger::record_covered(sealing.as_ref(), &domain, issuer, position, member.database, member.through).await?;
                }
            }
            keys.publish().await?;
            outcomes.insert(position, outcome);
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

    /// A content-level audit of the erase of `subjects` for one pass, past the objects `clean` names.
    fn content_audit<'a>(&self, subjects: &'a ErasedSubjects, clean: BTreeSet<String>, record: Option<AuditRecord<'a>>) -> ContentAudit<'a> {
        ContentAudit {
            subjects, buffers: self.unshared_buffers(self.options.buffer_bytes), memory: Arc::clone(&self.options.memory),
            clean, held: BTreeSet::new(), record, remaining: self.options.erase_audit_pages, unfinished: false,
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
    pub(crate) async fn audit_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseAudit>> {
        let domain = self.domain.as_str();
        let members = self.members().await?;
        let Some(own) = members.iter().find(|member| member.database == issuer) else { return Ok(BTreeMap::new()) };
        let lost = super::loss_links(self.store.as_ref(), std::iter::once(issuer).chain(own.chain.iter().copied())).await?;
        let family = family(issuer, &lost);
        let mut audits = BTreeMap::new();
        for position in erase_ledger::listed(self.store.as_ref(), domain, issuer).await? {
            let (_, subjects) = erase_ledger::subjects(self.store.as_ref(), domain, issuer, position).await?;
            let clean = erase_ledger::audited(self.store.as_ref(), domain, issuer, position).await?;
            let mut content = self.content_audit(&subjects, clean, None);
            audits.insert(position, self.audit(&Erased { issuer, position, subjects: &subjects }, &family, &mut content).await?);
        }
        Ok(audits)
    }

    /// The audit after an erase pass, over every database of the issuer's subtree with a root, each read as it is
    /// now: see [`EraseAudit`].
    async fn audit(&self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, content: &mut ContentAudit<'_>) -> Result<EraseAudit> {
        let mut audit = EraseAudit::default();
        let (mut files, mut runs) = (BTreeSet::new(), BTreeSet::new());
        let tables = erased.tables();
        let members = self.members().await?;
        for member in members.iter().filter(|member| in_subtree(family, member)) {
            let successors = LineageSuccessors::resolved(Arc::clone(&self.store), self.units.clone(), member.database, &member.chain);
            for catalog in self.retained_catalogs(member).await? {
                if let Some(page) = catalog.stats_page_key()? {
                    let opened = successors.follow_page(&page).await?;
                    let oids = erased.undropped(&catalog);
                    match self.store.get(&opened).await {
                        Ok(bytes) => audit.stats_pages += usize::from(BoundedCatalog::stats_hold_sketches(&bytes, &oids)?),
                        Err(rtdb_storage::Error::UnitErased { .. }) => audit.stats_pages += 1,
                        Err(error) => return Err(error.into()),
                    }
                }
                for table in &tables {
                    let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { continue };
                    for descriptor in catalog.tries(table).await?.descriptors() {
                        if content.data_file(table, &slug, descriptor).await? == Read::Holds {
                            files.extend(data_key(descriptor, &slug)?);
                        }
                        runs.extend(content.holding_runs(table, &slug, descriptor).await?);
                    }
                }
            }
        }
        audit.data_files = files.len();
        audit.search_runs = runs.len();
        audit.unfinished = content.unfinished;
        Ok(audit)
    }

    /// `member`'s newest root and every root its registry names, each read through its own successors: what still
    /// reaches a file of the database, a dropped table's generation or a compaction's input that an older retained
    /// root holds live included.
    async fn retained_catalogs(&self, member: &Member) -> Result<Vec<Arc<BoundedCatalog>>> {
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        let mut catalogs = vec![Arc::clone(&member.catalog)];
        for root in super::named_roots(self.store.as_ref(), member.database).await? {
            if root == member.root { continue; }
            let installed = BoundedCatalog::install(root, &self.store, self.object_names(member.database).await?, Arc::clone(&cache)).await?;
            let successors = Arc::new(LineageSuccessors::resolved(Arc::clone(&self.store), self.units.clone(), member.database, &member.chain));
            catalogs.push(Arc::new(installed.with_successors(successors).with_punctured_stats().await?));
        }
        Ok(catalogs)
    }

    /// Every object a root outside `subtree` reaches among the files of `tables`, and every stats page such a root
    /// names: the newest root of each database outside it, and every root its registry names, each read through its
    /// own successors.
    async fn outside_reach(&self, members: &[Member], subtree: &BTreeSet<Uuid>, tables: &[rtdb_types::TableRef]) -> Result<BTreeSet<ObjectKey>> {
        let mut reached = BTreeSet::new();
        for member in members.iter().filter(|member| !subtree.contains(&member.database)) {
            for catalog in self.retained_catalogs(member).await? {
                if let Some(page) = catalog.stats_page_key()? {
                    reached.insert(page);
                }
                for table in tables {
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
    /// a failed or unfinished audit reaches again: `content` reads it first, and it is rewritten only if it holds a
    /// subject version. One whose read the budget leaves for a later pass is left as it is, and the audit is unfinished.
    #[allow(clippy::too_many_arguments)]
    async fn erase(
        &self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, tenure: u64, members: &[Member], covered: &BTreeMap<Uuid, u64>,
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
        let outside = self.outside_reach(members, &subtree, &tables).await?;
        let scoped = ScopedErase {
            t_e: subjects.t_e,
            iids: Arc::new(subjects.tables.values().flatten().copied().collect()),
        };
        // Each keyring's edits, applied in one compare-and-swap per keyring once every patch is written.
        let mut edits: BTreeMap<KeyringId, Vec<ObjectErasure>> = BTreeMap::new();
        let mut seen: BTreeSet<ObjectKey> = BTreeSet::new();
        let tag = super::tags::TenureTag::new(Arc::clone(&self.store), issuer, Some(tenure));
        let reading: Vec<&Member> = members.iter().filter(|member| subtree.contains(&member.database)).collect();
        self.erase_stats_pages(erased, tenure, &reading, &outside, &tag, &mut edits, &mut outcome).await?;
        for member in due {
            let lineage = member.catalog.fold_meta()?.map(|meta| meta.lineage())
                .ok_or_else(|| Anomaly::fault("rtdb.multi/erase-job", "A root records no fold metadata"))?;
            let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), lineage));
            let sealing = self.units.sealing(Arc::clone(&keys), Arc::clone(&tag));
            let mut files: Vec<Option<Vec<u8>>> = Vec::new();
            let mut replaced: Vec<(publication::File, u32)> = Vec::new();
            let catalogs = self.retained_catalogs(member).await?;
            for catalog in &catalogs {
                for table in &tables {
                    let tries = catalog.tries(table).await?;
                    let mut published = BTreeSet::new();
                    for descriptor in catalog.with_successors(Arc::new(NoSuccessors)).tries(table).await?.descriptors() {
                        published.extend(data_object(descriptor)?.map(|(key, _)| key));
                    }
                    let slug = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone());
                    for (index, descriptor) in tries.descriptors().iter().enumerate() {
                        let reaches = locators().iter()
                            .map(|locator| Ok((locator.kind(), locator.reach(table, descriptor, subjects)?.touched())))
                            .collect::<Result<Vec<_>>>()?;
                        let reached = reaches.iter().any(|(_, touched)| *touched);
                        let runs_only = reaches.iter().all(|(kind, touched)| !*touched || *kind == PageKind::SearchRun);
                        let Some((key, _)) = data_object(descriptor)? else { continue };
                        if !reached || !seen.insert(key.clone()) { continue; }
                        // A run over blocks beyond its holder's is one object, so it is kept or replaced whole: the
                        // holder is rewritten only where a run it carries holds a subject version, or is left for a
                        // later pass where the budget leaves a run unread.
                        if runs_only && let Some(slug) = &slug
                            && content.holding_runs(table, slug, descriptor).await?.is_empty()
                        {
                            continue;
                        }
                        // A replacement an earlier pass wrote is rewritten only where it holds a subject version, and an
                        // original the locators reach is left as it is only where it was read whole and holds none.
                        if let Some(slug) = &slug {
                            let skip = if published.contains(&key) {
                                content.file_clean(table, slug, descriptor).await?
                            } else {
                                content.data_file(table, slug, descriptor).await? != Read::Holds
                            };
                            if skip { continue; }
                        }
                        let fold = catalog.fold_meta()?;
                        let job = successor_job(&tries, index, catalog.at(), fold.as_ref(), scoped.clone())?;
                        let value = super::jobs::partition_of(
                            catalog, catalog.at().0, Some(std::slice::from_ref(table)), self.lineage_keys(member.database).await?,
                        ).await?;
                        let compactor = SegmentCompactor::new(Arc::clone(&sealing), Arc::new(super::jobs::AtRoot(value)),
                            Arc::clone(&self.options.memory), rtdb_format::keys::CURRENT_STORAGE_VERSION,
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
            let patch = patch_key(self.domain.as_str(), issuer)?;
            let mut bytes = Vec::new();
            ciborium::into_writer(&Patch { files }, &mut bytes).map_err(corrupt)?;
            sealing.put(&patch, Bytes::from(bytes)).await?;
            keys.publish().await?;
            for (old, page) in replaced {
                let successor = Successor { patch: patch.as_str().to_owned(), page, scope: *issuer.as_bytes(), tenure };
                let (data, _) = data_object(&old)?.ok_or_else(|| corrupt("a replaced file without a sealed data object"))?;
                for (object, _, seal) in sealed_objects(&old)? {
                    // Reachability decides, not who wrote the object: no root outside the subtree reaches it.
                    let puncture = !outside.contains(&object);
                    outcome.punctured += usize::from(puncture);
                    let successors = if object == data { vec![(0, successor.clone())] } else { Vec::new() };
                    if successors.is_empty() && !puncture { continue; }
                    edits.entry(seal.ring()).or_default().push(ObjectErasure { object, seal, successors, puncture });
                }
                outcome.replaced += 1;
            }
        }
        if super::registered_tenure(self.store.as_ref(), issuer).await? != tenure {
            outcome.fenced = true;
            return Ok(outcome);
        }
        for (ring, edits) in edits {
            self.units.keys().erase(ring, &edits).await?;
        }
        let now = (self.options.clock)();
        let deadline = Timestamp(erase_by.0.saturating_sub(i64::try_from(L_KEY.as_micros()).unwrap_or(i64::MAX)));
        if outcome.punctured > 0 && now > deadline {
            outcome.late = true;
            tracing::error!(metric = "rtdb_erasure_puncture_late", %issuer, erase_by = erase_by.0, now = now.0,
                "An erase's punctures landed after erase_by - L_KEY");
        }
        Ok(outcome)
    }

    /// Replaces, for the issuer and its descendants, each stats page a retained root of the subtree names whose
    /// sketches of an erased table its database had not yet dropped: the object a reader opens for the page gets a
    /// successor naming a patch that holds the page without those sketches. Row counts stay, since no value derives them.
    ///
    /// A reader reads a page through its successor only once it is punctured, and what it reads there is what it folds
    /// forward from, where a replica that installed the root earlier folds forward from the page. So a page, and each
    /// patch before the one a reader opens, is punctured only where no root outside the subtree names it, and every
    /// retained root of the subtree naming it holds sketches its database has yet to drop, with every newer retained
    /// root of that database having dropped them, or none newer: the database's writer drops them before it announces
    /// another root, and every replica folds the drop before it compares that root. A page held back is punctured by
    /// a pass after a newer root drops them.
    #[allow(clippy::too_many_arguments)]
    async fn erase_stats_pages(
        &self, erased: &Erased<'_>, tenure: u64, members: &[&Member], outside: &BTreeSet<ObjectKey>,
        tag: &Arc<super::tags::TenureTag>, edits: &mut BTreeMap<KeyringId, Vec<ObjectErasure>>, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        let mut links: BTreeMap<ObjectKey, StatsLink> = BTreeMap::new();
        for member in members {
            let lineage = member.catalog.fold_meta()?.map(|meta| meta.lineage())
                .ok_or_else(|| Anomaly::fault("rtdb.multi/erase-job", "A root records no fold metadata"))?;
            let successors = LineageSuccessors::resolved(Arc::clone(&self.store), self.units.clone(), member.database, &member.chain);
            let mut catalogs = self.retained_catalogs(member).await?;
            catalogs.sort_by_key(|catalog| catalog.at());
            for (index, catalog) in catalogs.iter().enumerate() {
                let Some(page) = catalog.stats_page_key()? else { continue };
                let oids = erased.undropped(catalog);
                // A root that dropped the sketches, or never took any before the erase, reads the ones it holds.
                let releasable = !oids.is_empty()
                    && catalogs[index + 1..].iter().all(|newer| erased.undropped(newer).is_disjoint(&oids));
                let chain = successors.page_chain(&page).await?;
                let opened = chain.len() - 1;
                for (position, object) in chain.into_iter().enumerate() {
                    let link = links.entry(object).or_insert_with(|| StatsLink { oids: BTreeSet::new(), opened: false, releasable: true, lineage });
                    link.oids.extend(oids.iter().copied());
                    link.opened |= position == opened;
                    link.releasable &= releasable;
                }
            }
        }
        for (object, link) in links {
            if !rtdb_storage::sealing::unit_store::is_unit(&object) { continue; }
            let bytes = match self.store.get(&object).await {
                Ok(bytes) => bytes,
                Err(rtdb_storage::Error::UnitErased { .. }) => continue,
                Err(error) => return Err(error.into()),
            };
            let Some(stripped) = BoundedCatalog::stats_without_sketches(&bytes, &link.oids)? else { continue };
            let mut successors = Vec::new();
            if link.opened {
                let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), link.lineage));
                let sealing = self.units.sealing(Arc::clone(&keys), Arc::clone(tag));
                let patch = patch_key(self.domain.as_str(), erased.issuer)?;
                sealing.put(&patch, stripped).await?;
                keys.publish().await?;
                successors.push((0, Successor { patch: patch.as_str().to_owned(), page: 0, scope: *erased.issuer.as_bytes(), tenure }));
                outcome.stats_pages += 1;
            }
            let puncture = link.releasable && !outside.contains(&object);
            if successors.is_empty() && !puncture { continue; }
            outcome.punctured += usize::from(puncture);
            let seal = self.units.seal_of(&object).await?;
            edits.entry(seal.ring()).or_default().push(ObjectErasure { object, seal, successors, puncture });
        }
        Ok(())
    }
}
