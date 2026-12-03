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
use rtdb_format::{keys::published_object_key, log::proto::publication};
use rtdb_index::{
    catalog::{BoundedCatalog, Successors},
    footprint::{ArtefactLocator, DataLocator, ErasedSubjects, Locator as _, MetadataLocator, Reach, SearchRunLocator, locators},
};
use rtdb_maintenance::{CompactionExecutor as _, MergeConfig, Replacement, ScopedErase, SegmentCompactor, successor_job};
use rtdb_storage::sealing::{keyrings::{L_KEY, ObjectErasure, PublicationKeys, Successor, UnitKeyrings}, unit_store::UnitStore};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{
    Anomaly, Result, Timestamp,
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
        let mut current = page.clone();
        for _ in 0..SUCCESSOR_CHAIN {
            if !rtdb_storage::sealing::unit_store::is_unit(&current) { return Ok(current) }
            let seal = self.units.seal_of(&current).await?;
            let Some(successor) = self.units.keys().successor(&current, seal, 0, self.lineage().await?).await? else { return Ok(current) };
            current = ObjectKey::new(successor.patch)?;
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

/// What the audit after an erase pass (IDEAL §6.2 "Audit") found still read by the issuer or a descendant: each
/// retained root is walked unfollowed, and every object a locator says an erased version may be in must be read
/// through a successor. The erase counts as complete only once every count is zero.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseAudit {
    /// Data files read as they were published although a version at or below `t_e` of an erased iid may be in them.
    pub data_files: usize,
    /// Files read as they were published although they hold a search run over blocks beyond their own.
    pub search_runs: usize,
    /// Stats pages read with a sketch of an erased table, or punctured with no successor for a reader.
    pub stats_pages: usize,
}

impl EraseAudit {
    pub fn passed(&self) -> bool { *self == Self::default() }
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
            members.push(Member { database, root, catalog: Arc::new(catalog.with_successors(Arc::new(successors))), through, chain });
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
        let mut failed = Vec::new();
        for position in positions {
            let covered = erase_ledger::covered(self.store.as_ref(), &domain, issuer, position).await?;
            let (entry, subjects) = erase_ledger::subjects(self.store.as_ref(), &domain, issuer, position).await?;
            let mut outcome = self.erase(issuer, &family, tenure, &members, &covered, &subjects, entry.erase_by).await?;
            if !outcome.fenced && !outcome.reached.is_empty() {
                let audit = self.audit(&family, &subjects).await?;
                if !audit.passed() {
                    tracing::error!(metric = "rtdb_erasure_audit_failed", %issuer, position, ?audit,
                        "An erased iid is still reachable after its erase job's pass; the job runs again");
                    failed.push(position);
                }
                outcome.audit = Some(audit);
            }
            if !outcome.fenced && outcome.audit.as_ref().is_none_or(EraseAudit::passed) {
                let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), lineage));
                let sealing = self.units.sealing(Arc::clone(&keys), super::tags::TenureTag::new(Arc::clone(&self.store), issuer, Some(tenure)));
                for member in members.iter().filter(|member| outcome.reached.contains(&member.database)) {
                    erase_ledger::record_covered(sealing.as_ref(), &domain, issuer, position, member.database, member.through).await?;
                }
                keys.publish().await?;
            }
            outcomes.insert(position, outcome);
        }
        if !failed.is_empty() {
            // The timer that ran this pass stays armed, and coverage was not recorded, so the next pass walks them again.
            return Err(Anomaly::fault("rtdb.multi/erase-audit-failed",
                format!("The audit after {issuer}'s erase job found erased iids still reachable for the erases at {failed:?}")));
        }
        Ok(outcomes)
    }

    /// The audit of each erase in `issuer`'s ledger as the domain stands now, by ledger position.
    pub(crate) async fn audit_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseAudit>> {
        let domain = self.domain.as_str();
        let members = self.members().await?;
        let Some(own) = members.iter().find(|member| member.database == issuer) else { return Ok(BTreeMap::new()) };
        let lost = super::loss_links(self.store.as_ref(), std::iter::once(issuer).chain(own.chain.iter().copied())).await?;
        let family = family(issuer, &lost);
        let mut audits = BTreeMap::new();
        for position in erase_ledger::listed(self.store.as_ref(), domain, issuer).await? {
            let (_, subjects) = erase_ledger::subjects(self.store.as_ref(), domain, issuer, position).await?;
            audits.insert(position, self.audit(&family, &subjects).await?);
        }
        Ok(audits)
    }

    /// The audit after an erase pass, over every database of the issuer's subtree with a root, each read as it is
    /// now: see [`EraseAudit`].
    async fn audit(&self, family: &BTreeSet<Uuid>, subjects: &ErasedSubjects) -> Result<EraseAudit> {
        let mut audit = EraseAudit::default();
        let tables: Vec<_> = subjects.tables.keys().cloned().collect();
        let members = self.members().await?;
        for member in members.iter().filter(|member| in_subtree(family, member)) {
            let successors = LineageSuccessors::resolved(Arc::clone(&self.store), self.units.clone(), member.database, &member.chain);
            for catalog in self.retained_catalogs(member).await? {
                if let Some(page) = catalog.stats_page_key()? {
                    let opened = successors.follow_page(&page).await?;
                    let oids: BTreeSet<u32> = tables.iter().filter_map(|table| catalog.table_catalog().entry(table)).map(|entry| entry.oid).collect();
                    match self.store.get(&opened).await {
                        Ok(bytes) => audit.stats_pages += usize::from(BoundedCatalog::stats_hold_sketches(&bytes, &oids)?),
                        Err(rtdb_storage::Error::UnitErased { .. }) => audit.stats_pages += 1,
                        Err(error) => return Err(error.into()),
                    }
                }
                let published = catalog.with_successors(Arc::new(rtdb_index::catalog::NoSuccessors));
                for table in &tables {
                    for descriptor in published.tries(table).await?.descriptors() {
                        let Some((data, _)) = data_object(descriptor)? else { continue };
                        let held = DataLocator.reach(table, descriptor, subjects)?.touched()
                            || MetadataLocator.reach(table, descriptor, subjects)?.touched()
                            || ArtefactLocator.reach(table, descriptor, subjects)?.touched();
                        let runs = SearchRunLocator.reach(table, descriptor, subjects)?.touched();
                        if !held && !runs { continue; }
                        let unreplaced = match successors.follow(descriptor).await? {
                            Some(served) => data_object(&served)?.is_some_and(|(served, _)| served == data),
                            None => false,
                        };
                        if unreplaced {
                            audit.data_files += usize::from(held);
                            audit.search_runs += usize::from(runs);
                        }
                    }
                }
            }
        }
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
            catalogs.push(Arc::new(installed.with_successors(Arc::new(LineageSuccessors::resolved(
                Arc::clone(&self.store), self.units.clone(), member.database, &member.chain,
            )))));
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
    async fn erase(
        &self, issuer: Uuid, family: &BTreeSet<Uuid>, tenure: u64, members: &[Member], covered: &BTreeMap<Uuid, u64>,
        subjects: &ErasedSubjects, erase_by: Timestamp,
    ) -> Result<EraseOutcome> {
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
        for member in due {
            let lineage = member.catalog.fold_meta()?.map(|meta| meta.lineage())
                .ok_or_else(|| Anomaly::fault("rtdb.multi/erase-job", "A root records no fold metadata"))?;
            let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), lineage));
            let sealing = self.units.sealing(Arc::clone(&keys), Arc::clone(&tag));
            let mut files: Vec<Option<Vec<u8>>> = Vec::new();
            let mut replaced: Vec<(publication::File, u32)> = Vec::new();
            let catalogs = self.retained_catalogs(member).await?;
            self.erase_stats_pages(issuer, tenure, member, &catalogs, &tables, &outside, &sealing, &mut seen, &mut edits, &mut outcome).await?;
            for catalog in &catalogs {
                for table in &tables {
                    let tries = catalog.tries(table).await?;
                    for (index, descriptor) in tries.descriptors().iter().enumerate() {
                        let reached = locators().iter().map(|locator| locator.reach(table, descriptor, subjects))
                            .collect::<Result<Vec<_>>>()?.iter().any(Reach::touched);
                        let Some((key, _)) = data_object(descriptor)? else { continue };
                        if !reached || !seen.insert(key) { continue; }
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

    /// Replaces, for `issuer` and its descendants, each stats page `member`'s retained `catalogs` name that holds a
    /// sketch of an erased table: the page as `member` reads it, through its successors, gets a successor naming a
    /// patch that holds the page without those sketches, and is punctured where no root outside the subtree names it.
    /// A reader rebuilds its sketches from the patch. Row counts stay, since no value derives them.
    #[allow(clippy::too_many_arguments)]
    async fn erase_stats_pages(
        &self, issuer: Uuid, tenure: u64, member: &Member, catalogs: &[Arc<BoundedCatalog>], tables: &[rtdb_types::TableRef],
        outside: &BTreeSet<ObjectKey>, sealing: &Arc<dyn ObjectStore>, seen: &mut BTreeSet<ObjectKey>,
        edits: &mut BTreeMap<KeyringId, Vec<ObjectErasure>>, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        let successors = LineageSuccessors::resolved(Arc::clone(&self.store), self.units.clone(), member.database, &member.chain);
        for catalog in catalogs {
            let Some(page) = catalog.stats_page_key()? else { continue };
            let opened = successors.follow_page(&page).await?;
            if !rtdb_storage::sealing::unit_store::is_unit(&opened) || !seen.insert(opened.clone()) { continue; }
            let oids: BTreeSet<u32> = tables.iter().filter_map(|table| catalog.table_catalog().entry(table)).map(|entry| entry.oid).collect();
            let bytes = self.store.get(&opened).await?;
            let Some(stripped) = BoundedCatalog::stats_without_sketches(&bytes, &oids)? else { continue };
            let patch = patch_key(self.domain.as_str(), issuer)?;
            sealing.put(&patch, stripped).await?;
            let seal = self.units.seal_of(&opened).await?;
            let successor = Successor { patch: patch.as_str().to_owned(), page: 0, scope: *issuer.as_bytes(), tenure };
            let puncture = !outside.contains(&opened);
            outcome.punctured += usize::from(puncture);
            edits.entry(seal.ring()).or_default().push(ObjectErasure { object: opened, seal, successors: vec![(0, successor)], puncture });
            outcome.stats_pages += 1;
        }
        Ok(())
    }
}
