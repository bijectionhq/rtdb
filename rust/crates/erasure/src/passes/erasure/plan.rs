use super::super::{collection::Disposal, reach::BranchWalk};
use rtdb_fold_persisted::durable_roots::{ColdRoot, newest_cold};
use rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth;
use rtdb_unit_store::reclaim_ledger::{CollectionRecords, RegisteredRoot};
use rtdb_fold_persisted::catalog::root_ref;
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex}};

use rtdb_unit_store::crypt::lineage::{self, lineage};
use rtdb_fold_persisted::catalog::proto::publication;
use rtdb_value::object::published_object_key;
use rtdb_fold_persisted::catalog::CatalogTrie;
use rtdb_fold_persisted::catalog::{BoundedCatalog, NoSuccessors, database_id};
use crate::footprint::{ObjectReach, PageIndex, PageKind, Site, footprint};
use rtdb_fold_core::erasure::ErasedSubjects;
use rtdb_index::generation::{router_models_table, router_section_identity};
use rtdb_value::unit_digest::UnitDigest;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::cache::BufferPool;
use {
    rtdb_value::{error::{Anomaly, Result}, id::TableRef, coord::{Lsn, SpaceId, Version}},
    rtdb_value::object::{ObjectName, ObjectRef},
};
#[cfg(test)]
use rtdb_value::timestamp::Timestamp;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{ErasureIncident, LineageSuccessors, data_key};
use crate::ErasureStorage;
use super::super::collection;

/// One database of the domain the erase job may reach: its newest root, and its lineage chain nearest first.
#[derive(Clone)]
pub(super) struct Member {
    pub(super) database: Uuid,
    /// The database whose lineage keys name and key this member's objects: `database` itself, or for the catalog of a
    /// shard stream's database (SHARD-v2 R5c) the database of shards that published it, which owns the lineage.
    pub(super) keys: Uuid,
    /// The newest root, which `catalog` installs.
    root: rtdb_value::object::ObjectRef,
    pub(super) catalog: Arc<BoundedCatalog>,
    /// The through of the root `catalog` installs, which coverage is recorded against.
    pub(super) through: Lsn,
    /// Every database whose erase reaches this one: the fold's ancestors, each preceded by the lost database ids whose
    /// declared successor it, or this database, is.
    pub(super) chain: Vec<Uuid>,
}

impl Member {
    /// The member a successor's inherited root makes (R60 RE5(b)): `database`, the successor, reading `root`, whose
    /// objects `keys` names and keys, installed as `catalog`, which every database of `chain` reaches with its erases.
    pub(super) fn inherited(inherited: &crate::repurge::InheritedRoot, catalog: Arc<BoundedCatalog>, chain: Vec<Uuid>) -> Self {
        Self {
            database: inherited.successor, keys: inherited.keys, root: inherited.root.clone(),
            catalog, through: inherited.root_lsn, chain,
        }
    }
}

/// One erase of the job: its issuer, its position in the issuer's log, and its subjects.
pub(super) struct Erased<'a> {
    pub(super) issuer: Uuid,
    pub(super) position: u64,
    pub(super) subjects: &'a ErasedSubjects,
    pub(super) closed_units: &'a [[u8; 32]],
}

/// One issuer's common-prefix evidence, read from the durable birth manifests of the family.
pub(super) struct SourceCuts {
    through: BTreeMap<SpaceId, u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct SourceCut {
    line: SpaceId,
    through: u64,
}

impl SourceCut {
    #[cfg(any(test, feature = "test-support"))]
    pub(super) const SAME_LINE_FIXTURE: Self = Self { line: SpaceId([0; 32]), through: u64::MAX };

    pub(super) fn subjects<'a>(self, subjects: &'a ErasedSubjects) -> std::borrow::Cow<'a, ErasedSubjects> {
        subjects.within_source_prefix(self.through)
    }

    pub(super) fn audit_name(self, object: &ObjectKey) -> String {
        format!("source-cut:{}:{:016x}:{}", rtdb_value::ordered_hex::hex_bytes(&self.line.0), self.through, crate::progress::audited_name(object))
    }
}

impl SourceCuts {
    pub(super) async fn read(store: &rtdb_unit_store::unit_store::UnitStore, issuer: Uuid, members: &[Member]) -> Result<Self> {
        let mut parents = BTreeMap::new();
        let mut pending = vec![issuer];
        pending.extend(members.iter().flat_map(|member| std::iter::once(member.keys).chain(member.chain.iter().copied())));
        while let Some(database) = pending.pop() {
            if parents.contains_key(&database) { continue; }
            let parent = lineage(store, database).await?.born_of;
            if let Some(parent) = parent { pending.push(parent.database); }
            parents.insert(database, parent);
        }
        let path = |mut database| {
            let mut path = BTreeMap::new();
            let mut through = u64::MAX;
            loop {
                if path.insert(database, through).is_some() {
                    return Err(Anomaly::from_code(rtdb_unit_store::errors::LINEAGE_CYCLE, "A database's lineage contains a parent cycle"));
                }
                let Some(Some(parent)) = parents.get(&database) else { break };
                through = through.min(parent.source_through);
                database = parent.database;
            }
            Ok(path)
        };
        let issuer_path = path(issuer)?;
        let mut through = BTreeMap::new();
        for &source in parents.keys() {
            let shared = path(source)?.into_iter().filter_map(|(ancestor, cut)| {
                issuer_path.get(&ancestor).map(|bound| cut.min(*bound))
            }).max();
            if let Some(shared) = shared { through.insert(database_id(source), shared); }
        }
        Ok(Self { through })
    }

    pub(super) fn bind(&self, line: SpaceId) -> Result<SourceCut> {
        let through = *self.through.get(&line).ok_or_else(|| {
            super::corrupt("A retained source version line has no authenticated common cut with the erase issuer")
        })?;
        Ok(SourceCut { line, through })
    }

}

impl Erased<'_> {
    /// Includes every table that could carry a tainted generation, even if its own row versions all survive.
    pub(super) async fn tables(&self, plan: &ErasePlan<'_>, members: &[&Member]) -> Result<Vec<TableRef>> {
        let mut tables = self.subjects.table_refs();
        if !self.closed_units.is_empty() {
            let held = rtdb_typed::model::legal_hold_definition().table;
            tables.insert(held.table_ref());
            tables.insert(rtdb_typed::seek::Index::Units.of(&held));
        }
        let routers = retired_router_sections(self.subjects);
        if !routers.is_empty() {
            for member in members {
                for catalog in plan.retained_catalogs(member).await? {
                    for table in catalog.table_catalog().tables().keys() {
                        if tables.contains(table) { continue; }
                        let tries = catalog.with_successors(Arc::new(NoSuccessors)).tries(table).await?;
                        let followed = catalog.tries(table).await?;
                        if tries.files().iter().chain(followed.files()).map(|file| &file.descriptor).any(|file| {
                            file.sections.iter().any(|held| retired_router_section(held, &routers))
                        }) {
                            tables.insert(table.clone());
                        }
                    }
                }
            }
        }
        Ok(tables.into_iter().collect())
    }

    /// The sketch pages `catalog` names that may hold an erased value, as the [`crate::footprint::SketchLocator`]
    /// finds them.
    pub(super) async fn sketch_pages(&self, catalog: &BoundedCatalog) -> Result<BTreeSet<ObjectKey>> {
        let mut pages = BTreeSet::new();
        for table in &self.subjects.table_refs() {
            let site = Site::Catalog { table, catalog, issuer: rtdb_fold_persisted::catalog::database_id(self.issuer), position: Version(self.position) };
            let reached = footprint(&site, self.subjects, &Unrouted).await?;
            pages.extend(reached.into_iter().filter(|object| object.kind == PageKind::Sketch).map(|object| object.object));
        }
        Ok(pages)
    }

    /// The objects of `file`'s derived files that `reached`, its footprint, reaches and whose builds were planned before
    /// this erase, of any kind: versions it hides may be in them whatever the file's content reads, so the pass drops
    /// and punctures them and the audit fails while a reader's view still shows one.
    pub(super) fn held(&self, file: &publication::File, reached: &[ObjectReach]) -> Result<BTreeSet<ObjectKey>> {
        let derived: BTreeSet<&ObjectKey> = reached.iter()
            .filter(|object| matches!(object.kind, PageKind::WriteHistory | PageKind::Artefact))
            .map(|object| &object.object).collect();
        let mut held = BTreeSet::new();
        for artefact in file.artefacts.iter().filter(|artefact| artefact.planned_before(*self.issuer.as_bytes(), self.position)) {
            held.extend(artefact_objects(artefact)?.into_iter().filter(|object| derived.contains(object)));
        }
        Ok(held)
    }

    /// [`Self::held`] of `file`, a file of `table`, over its footprint.
    pub(super) async fn held_artefacts(&self, table: &TableRef, file: &publication::File) -> Result<BTreeSet<ObjectKey>> {
        let reached = footprint(&Site::File { table, file }, self.subjects, &Unrouted).await?;
        self.held(file, &reached)
    }
}

pub(super) fn retired_router_sections(subjects: &ErasedSubjects) -> BTreeSet<[u8; 32]> {
    subjects.reach(&router_models_table()).into_iter().flat_map(|models| models.into_keys().map(router_section_identity)).collect()
}

pub(super) fn retired_router_section(held: &publication::IndexSection, identities: &BTreeSet<[u8; 32]>) -> bool {
    held.identity.as_deref().and_then(|bytes| <&[u8; 32]>::try_from(bytes).ok()).is_some_and(|identity| identities.contains(identity))
}

/// The object a derived file names.
fn artefact_objects(artefact: &publication::DerivedFile) -> Result<Vec<ObjectKey>> {
    let mut objects = Vec::new();
    if let Some(name) = artefact.object.as_ref().and_then(|object| object.name.clone()) {
        objects.push(ObjectKey::new(published_object_key(name.try_into()?)?)?);
    }
    Ok(objects)
}

/// A page index that routes nothing: what a locator of table-level pages, which reads none, is given.
pub struct Unrouted;

#[async_trait::async_trait]
impl PageIndex for Unrouted {
    async fn data_pages(&self, _: &TableRef, _: &publication::File, _: &ErasedSubjects) -> Result<Option<BTreeSet<u32>>> { Ok(None) }
}

/// Exact data-page lookups for one erase attempt, shared by every retained root.
/// The physical data view names the original and its selected overlay; a fork referencing that same
/// view uses its result, while a different overlay needs its own lookup.
pub(super) struct SegmentPages<'a> {
    storage: &'a ErasureStorage,
    buffers: Arc<BufferPool>,
    closed_units: &'a [[u8; 32]],
    located: Mutex<BTreeMap<(SourceCut, TableRef, ObjectKey), BTreeSet<u32>>>,
}

impl<'a> SegmentPages<'a> {
    pub(super) fn new(storage: &'a ErasureStorage, closed_units: &'a [[u8; 32]]) -> Self {
        Self {
            storage,
            buffers: storage.unshared_buffers(storage.options().buffer_bytes),
            closed_units,
            located: Mutex::default(),
        }
    }

    pub(super) fn at<'b>(&'b self, catalog: &'b BoundedCatalog, source: SourceCut) -> RootPages<'a, 'b> {
        RootPages { catalog, segments: self, source }
    }

    pub(super) async fn held_versions(
        &self, table: &TableRef, slug: &rtdb_format::table_keys::TableSlug, file: &publication::File, trie: &CatalogTrie,
    ) -> Result<Option<rtdb_fold_persisted::persisted::HeldVersions>> {
        if !may_hold_attachment_versions(table, file, self.closed_units)? { return Ok(None); }
        let found = rtdb_fold_persisted::persisted::held_versions_of(
            &self.buffers, &self.storage.options().memory, slug, trie, table, self.closed_units,
        ).await?;
        Ok((!found.versions.is_empty()).then_some(found))
    }
}

/// Resolves each catalog's table slug for the erase attempt's shared segment lookup.
pub(super) struct RootPages<'storage, 'root> {
    catalog: &'root BoundedCatalog,
    segments: &'root SegmentPages<'storage>,
    source: SourceCut,
}

#[async_trait::async_trait]
impl PageIndex for RootPages<'_, '_> {
    async fn data_pages(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Option<BTreeSet<u32>>> {
        if erased.reach(table).is_none() { return Ok(Some(BTreeSet::new())) }
        let segments = self.segments;
        if !may_hold_unit_versions(table, file, erased, segments.closed_units)? { return Ok(Some(BTreeSet::new())) }
        let Some(slug) = self.catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { return Ok(None) };
        let Some(key) = data_key(file, &slug)? else { return Ok(None) };
        let identity = (self.source, table.clone(), key);
        if let Some(pages) = segments.located.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&identity).cloned() {
            return Ok(Some(pages));
        }
        let trie = CatalogTrie::published(file)?;
        let found = rtdb_fold_persisted::persisted::erased_pages_of(
            &segments.buffers, &segments.storage.options().memory, &CancellationToken::new(), &slug, &trie, erased, table, true,
        ).await?;
        let ranges: Vec<_> = found.holding.into_values().collect();
        let key = &identity.2;
        let pages = segments.storage.units().header_of(key).await?.pages_covering(key, &ranges)?;
        segments.located.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(identity, pages.clone());
        Ok(Some(pages))
    }
}

/// A typed version target is selected by its attached units. A whole-row erase or a derived model target can reach
/// versions independently of their attachments, so only the exact typed targets can use the segment's negative proof.
fn may_hold_unit_versions(table: &TableRef, file: &publication::File, erased: &ErasedSubjects, closed_units: &[[u8; 32]]) -> Result<bool> {
    if closed_units.is_empty() || erased.of(table).is_some() || !rtdb_typed::model::typed_table(&table.schema, &table.table) {
        return Ok(true);
    }
    file.require_held_unit_evidence(table)?;
    file.may_contain_units(closed_units.iter().copied().map(UnitDigest))
}

pub(super) fn may_hold_attachment_versions(table: &TableRef, file: &publication::File, closed_units: &[[u8; 32]]) -> Result<bool> {
    if closed_units.is_empty() || !(table.is_legal_hold() || rtdb_typed::seek::is_held_units(table)) {
        return Ok(false);
    }
    file.require_held_unit_evidence(table)?;
    file.may_contain_units(closed_units.iter().copied().map(UnitDigest))
}

/// Extend the ledger's selection for this file view alone.
pub(super) fn held_subjects(
    subjects: &ErasedSubjects, table: &TableRef, versions: &BTreeMap<rtdb_value::id::Iid, BTreeSet<rtdb_fold_core::erasure::EraseMark>>,
) -> ErasedSubjects {
    let mut table_versions = subjects.versions_of(table).cloned().unwrap_or_default();
    for (iid, versions) in versions {
        table_versions.entry(*iid).or_default().extend(versions.iter().copied());
    }
    ErasedSubjects {
        t_e: subjects.t_e,
        version: subjects.version,
        tables: subjects.of(table).map(|iids| (table.clone(), iids.clone())).into_iter().collect(),
        versions: BTreeMap::from([(table.clone(), table_versions)]),
    }
}

/// The databases whose descendants `issuer`'s erase reaches: `issuer`, and every database id declared lost whose chain
/// of successors leads to it, so that the forks taken of a lost database before its loss are its successor's family.
pub(super) fn family(issuer: Uuid, lost: &rtdb_unit_store::crypt::lineage::LossLinks) -> BTreeSet<Uuid> {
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
pub(super) fn in_subtree(family: &BTreeSet<Uuid>, member: &Member) -> bool {
    family.contains(&member.database) || member.chain.iter().any(|db| family.contains(db))
}

pub struct ErasePlan<'a> {
    storage: &'a ErasureStorage,
}

impl<'a> ErasePlan<'a> {
    pub fn over(storage: &'a ErasureStorage) -> Self {
        Self { storage }
    }

    /// The issuer's scope, following each child edge from the issuer and its loss predecessors.
    pub(super) async fn members(&self, issuer: Uuid) -> Result<Vec<Member>> {
        let store = self.storage.store().as_ref();
        let mut pending = vec![issuer];
        let mut predecessor = issuer;
        while let Some(parent) = lineage(store, predecessor).await?.born_of
            && parent.birth == lineage::Birth::DeclaredLoss
        {
            if pending.contains(&parent.database) {
                return Err(Anomaly::from_code(rtdb_unit_store::errors::LINEAGE_CYCLE, "A database's lineage contains a parent cycle"));
            }
            predecessor = parent.database;
            pending.push(predecessor);
        }
        let mut seen = BTreeSet::new();
        let mut seen_shards = BTreeSet::new();
        let mut members = Vec::new();
        while let Some(database) = pending.pop() {
            if !seen.insert(database) { continue; }
            pending.extend(lineage::children(store, database).await?);
            let Some(member) = self.member(database).await? else { continue };
            let shards = self.shard_members(&member, &seen_shards).await?;
            seen_shards.extend(shards.iter().map(|shard| shard.database));
            members.push(member);
            members.extend(shards);
        }
        Ok(members)
    }

    /// The members for the shard streams' databases a database of shards seats in its newest root (SHARD-v2 R5c): each
    /// shard flushes its rows into a catalog of its own, which home's root of roots lists, so the erase reaches the
    /// shard's files through that root, covered under the shard stream's database id as the erase ledger names it.
    /// A shard merged back into home folded its files into home's catalog (so home's member covers them), and a
    /// disposed giver's database holds none. Neither is placed in the root, so each uses its settled disposal receipt
    /// for log coverage. A shard whose root home does not list yet has flushed no file to erase.
    /// `seen` holds the shard databases an earlier member already named: one is a member once.
    async fn shard_members(&self, home: &Member, seen: &BTreeSet<Uuid>) -> Result<Vec<Member>> {
        let Some(head) = home.catalog.head_image()? else { return Ok(Vec::new()) };
        let store = self.storage.store();
        let cache = crate::storage::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        let mut members: Vec<Member> = Vec::new();
        for (shard, stream) in head.shard_placement().own_streams() {
            let database = stream.database();
            let Some(listed) = home.catalog.shard_roots().iter().find(|listed| listed.shard == shard) else { continue };
            if seen.contains(&database) || members.iter().any(|member| member.database == database) { continue; }
            // The shard's catalog is published under home's keys and read through home's successors, as home's flush
            // wrote it; its chain is home's, then home's own, so the erase of any database of home's family reaches it.
            let catalog = BoundedCatalog::install(listed.root.clone(), store.clone(), self.storage.object_names(home.database).await?, Arc::clone(&cache)).await?;
            let chain: Vec<Uuid> = std::iter::once(home.database).chain(home.chain.iter().copied()).collect();
            let successors = LineageSuccessors::resolved(Arc::clone(store), self.storage.units().clone(), home.database, &home.chain);
            let catalog = catalog.with_successors(Arc::new(successors));
            members.push(Member { database, keys: home.database, root: listed.root.clone(), catalog: Arc::new(catalog), through: listed.through, chain });
        }
        Ok(members)
    }

    async fn member(&self, database: Uuid) -> Result<Option<Member>> {
        let store = self.storage.store();
        let cache = crate::storage::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        let (root, through, born_of) = match newest_cold(store.as_ref(), database).await? {
            Some(ColdRoot::Root(root)) => (root_ref(database, root.root_publish.through, root.root_publish.root), root.root_publish.through, None),
            Some(ColdRoot::Fork(fork)) => (fork.catalog_root(), Lsn(fork.at), (fork.catalog_owner() == fork.parent).then_some(fork.parent)),
            Some(ColdRoot::Empty { .. }) | None => return Ok(None),
        };
        let catalog = BoundedCatalog::install(root, store.clone(), self.storage.object_names(database).await?, cache).await?;
        let recorded: Vec<Uuid> = catalog.head_image()?.map(|meta| meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
        let ancestors: Vec<_> = born_of.into_iter().chain(recorded).collect();
        let lost = lineage::loss_links(store.as_ref(), std::iter::once(database).chain(ancestors.iter().copied())).await?;
        let chain = lineage::through_losses(database, ancestors, &lost);
        let successors = LineageSuccessors::resolved(Arc::clone(store), self.storage.units().clone(), database, &chain);
        let catalog = catalog.with_successors(Arc::new(successors));
        Ok(Some(Member { database, keys: database, root, catalog: Arc::new(catalog), through, chain }))
    }

    async fn retained_roots(&self, database: Uuid) -> Result<Vec<ObjectRef>> {
        let store = self.storage.store().as_ref();
        let mut named: BTreeSet<RegisteredRoot> = BTreeSet::new();
        if let Some(registry) = CollectionRecords::new(store).read_root_register(database).await? {
            named.extend(registry.walked().copied());
        }
        // A fork can transfer a root from the register to an edge before the next publication replaces it.
        named.extend(lineage(store, database).await?.edges.values().flat_map(|edge| edge.pinned().copied()));
        Ok(named.into_iter().map(|(through, digest)| root_ref(database, Lsn(through), digest)).collect())
    }

    /// The member's newest root, its current registered fork birth, the roots its registry names, and the roots its
    /// open fork edges pin, together with the shard catalogs they name. Reads each root through its own successors.
    pub(super) async fn retained_catalogs(&self, member: &Member) -> Result<Vec<Arc<BoundedCatalog>>> {
        // The separate shard member tracks log coverage for the currently listed shard root.
        // All of its historical catalog views are reached through the home member, which published them.
        if member.keys != member.database { return Ok(vec![Arc::clone(&member.catalog)]); }
        let cache = crate::storage::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        let mut catalogs = vec![Arc::clone(&member.catalog)];
        let birth = RegisteredForkBirth::current(self.storage.store().as_ref(), member.database).await?;
        let published = self.retained_roots(member.database).await?;
        for root in birth.iter().map(|birth| birth.fork().catalog_root()).chain(published) {
            if root == member.root { continue; }
            let installed = BoundedCatalog::install(root, self.storage.store().clone(), self.storage.object_names(member.database).await?, Arc::clone(&cache)).await?;
            let successors = Arc::new(LineageSuccessors::resolved(Arc::clone(self.storage.store()), self.storage.units().clone(), member.database, &member.chain));
            catalogs.push(Arc::new(installed.with_successors(successors)));
        }
        include_listed_shards(catalogs).await
    }

    /// Which of the objects the erase might change are read outside its scope.
    pub(super) async fn outside_reach(&self, issuer: Uuid, members: &[Member], subtree: &BTreeSet<Uuid>, tables: &[TableRef]) -> Result<BTreeSet<ObjectKey>> {
        let store = self.storage.store().as_ref();
        let mut inside = subtree.clone();
        if let Some(own) = members.iter().find(|member| member.database == issuer) {
            for ancestor in &own.chain {
                if CollectionRecords::new(store).is_disposed(*ancestor).await? {
                    inside.insert(*ancestor);
                }
            }
        }

        let mut candidates = BTreeSet::new();
        for member in members.iter().filter(|member| subtree.contains(&member.database)) {
            for catalog in self.retained_catalogs(member).await? {
                reach_tables(&catalog, tables, &mut candidates).await?;
                reach_tables(&catalog.with_successors(Arc::new(NoSuccessors)), tables, &mut candidates).await?;
            }
        }

        if candidates.is_empty() { return Ok(candidates); }
        let candidates_with_patches = super::with_successors(store, self.storage.units(), candidates.into_iter().collect()).await?;
        let mut candidates: BTreeSet<_> = candidates_with_patches.into_iter().collect();

        let mut probes = collection::BranchProbes::new(self.storage);
        let mut walk = BranchWalk::from_members(inside.iter().copied());
        let mut reached = BTreeSet::new();
        while let Some(database) = walk.next_member() {
            if !inside.contains(&database)
                && let Some(member) = self.member(database).await?
            {
                for catalog in self.retained_catalogs(&member).await? {
                    reach_tables(&catalog, tables, &mut reached).await?;
                }
                candidates.retain(|key| !reached.contains(key));
                if candidates.is_empty() { break; }
            }
            walk.follow(&mut probes, database, &candidates).await?;
        }
        Ok(reached)
    }

    /// Answers a pass over `issuer`'s erases at `positions` where `issuer` has no root: done only for a disposed
    /// issuer that nothing reads any more, whose ledger its sweep removes, or one whose disposal finished. An issuer
    /// still to cut its first root is retried; a disposed one a fork child or an open fork edge still reads raises
    /// [`ErasureIncident::IssuerUnresolved`]. Either error leaves the Erasure timer armed.
    pub(super) async fn unresolved_issuer(&self, issuer: Uuid, positions: Vec<u64>) -> Result<()> {
        let store = self.storage.store().as_ref();
        match collection::disposal(store, issuer).await? {
            Disposal::Undisposed => return Err(Anomaly::from_code(crate::errors::ERASE_ISSUER_UNROOTED,
                format!("{issuer} has cut no root its erases at {positions:?} can be scoped by yet"))),
            Disposal::Absent => return Ok(()),
            Disposal::Disposing => {}
        }
        let lineage = rtdb_unit_store::crypt::lineage::lineage(store, issuer).await?;
        if !lineage.has_live_children() && lineage.edges.is_empty() {
            return Ok(());
        }
        let incident = ErasureIncident::IssuerUnresolved { issuer, positions };
        incident.raise(self.storage.incidents());
        Err(ErasureIncident::failure(&[incident]))
    }

    /// The pages of `file`'s data object that hold a version at or below `t_e` of a subject of `subjects`, as the
    /// erase job's [`PageIndex`] for `catalog` finds them.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn erased_data_pages(
        &self, catalog: &BoundedCatalog, table: &TableRef, file: &publication::File, subjects: &ErasedSubjects,
    ) -> Result<Option<BTreeSet<u32>>> {
        SegmentPages::new(self.storage, &[]).at(catalog, SourceCut::SAME_LINE_FIXTURE).data_pages(table, file, subjects).await
    }
}

/// Follow the immutable root references from each retained home image.
/// A retired or reused shard id does not change the catalog an earlier image names.
async fn include_listed_shards(mut catalogs: Vec<Arc<BoundedCatalog>>) -> Result<Vec<Arc<BoundedCatalog>>> {
    let mut seen = BTreeSet::new();
    let mut shards = Vec::new();
    for home in &catalogs {
        for listed in home.shard_roots() {
            if seen.insert((listed.root.name, listed.root.digest)) {
                shards.push(Arc::new(home.install_listed(listed.root).await?));
            }
        }
    }
    catalogs.extend(shards);
    Ok(catalogs)
}

async fn reach_tables(catalog: &BoundedCatalog, tables: &[TableRef], reached: &mut BTreeSet<ObjectKey>) -> Result<()> {
    for table in tables {
        let oid = catalog.table_catalog().entry(table).map(|entry| entry.oid);
        reached.extend(oid.map(|oid| catalog.sketch_page_key(oid)).transpose()?.flatten());
        for descriptor in catalog.tries(table).await?.files().iter().map(|entry| &entry.descriptor) {
            for name in descriptor.object_names() {
                reached.insert(ObjectKey::new(published_object_key(name)?)?);
            }
            let overlay = descriptor.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|sealed| sealed.overlay.as_ref());
            for page in overlay.iter().flat_map(|overlay| &overlay.pages) {
                reached.extend(page.patch.clone().map(ObjectKey::new).transpose()?);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_format::trie::proto::{ArtefactRecord, TemporalMetadata, TrieMetadata};
    use {rtdb_value::id::Iid, rtdb_value::object::ObjectName};

    use super::*;

    #[tokio::test]
    async fn a_loss_successor_cannot_purge_an_aliased_suffix_of_the_shared_source_line() {
        use rtdb_fold_core::erasure::{EraseMark, Slot};

        let store = rtdb_unit_store::memory::units();
        let [ancestor, lost, successor] = [11, 12, 13].map(Uuid::from_u128);
        lineage::record_child(&store, ancestor, lost, lineage::Birth::Fork { at: 5, as_of: Some(100) }, None).await.unwrap();
        lineage::record_loss(&store, lost, successor, 7, None).await.unwrap();
        let sources = SourceCuts::read(&store, successor, &[]).await.unwrap();
        let source = sources.bind(database_id(ancestor)).unwrap();
        let own = sources.bind(database_id(successor)).unwrap();
        let table = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let time = Timestamp(100);
        let mark = |version| EraseMark { time, version, ordinal: 0 };
        let subjects = ErasedSubjects {
            t_e: time, version: 10, tables: BTreeMap::new(),
            versions: BTreeMap::from([(table.clone(), BTreeMap::from([(iid, BTreeSet::from([mark(5), mark(8)]))]))]),
        };
        let inherited = source.subjects(&subjects);
        assert_eq!(inherited.slot(&table, iid, time, 5, 0), Some(Slot::Tombstone));
        assert_eq!(inherited.slot(&table, iid, time, 8, 0), None);
        assert_eq!(own.subjects(&subjects).slot(&table, iid, time, 8, 0), Some(Slot::Tombstone));
        let physical = ObjectKey::new("data/object").unwrap();
        assert_ne!(source.audit_name(&physical), own.audit_name(&physical));
        assert!(sources.bind(database_id(Uuid::from_u128(99))).is_err());
    }

    const ISSUER: Uuid = Uuid::from_u128(5);

    #[tokio::test]
    async fn retained_home_images_keep_retired_shard_catalogs_once_per_physical_root() {
        use rtdb_fold_persisted::catalog::{PageCache, ShardRoot, TableCatalog, database_id, shard_catalog_id};
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        use rtdb_value::coord::Lsn;

        let store = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let home_id = database_id(ISSUER);
        let shard_id = shard_catalog_id(home_id, ShardId(1));
        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
        let empty_shard = BoundedCatalog::empty(shard_id, TableCatalog::default(), Arc::clone(&store), names.clone(), Arc::clone(&cache));
        let mut roots = Vec::new();
        for (frontier, through) in [(Version(40), Lsn(3)), (Version(50), Lsn(4))] {
            let image = empty_shard.with_places(Some(places.clone())).unwrap().with_frontier(frontier, through);
            let delta = image.write_delta(&empty_shard, through).unwrap();
            for (key, bytes) in delta.objects().unwrap() {
                let name = rtdb_unit_store::unit_name::UnitName::new(key).unwrap();
                store.put_unit(&name, &rtdb_seal::layout::FIXED, bytes).await.unwrap();
            }
            let root = delta.root().unwrap();
            let inherited = crate::repurge::InheritedRoot {
                predecessor: ISSUER, successor: Uuid::from_u128(6), root: root.clone(),
                root_lsn: through, keys: ISSUER, chain: Vec::new(), placed: true,
            };
            let member = Member::inherited(&inherited, Arc::new(image), Vec::new());
            assert_eq!(member.through, through);
            assert_eq!(member.catalog.frontier(), frontier);
            assert_ne!(Version(member.through.0), member.catalog.at());
            roots.push(ShardRoot { shard: ShardId(1), places: places.clone(), root, frontier, through });
        }
        let newest = BoundedCatalog::empty(home_id, TableCatalog::default(), store, names, cache);
        assert!(newest.shard_roots().is_empty());
        let older = Arc::new(newest.with_shard_roots(vec![roots[0].clone()]).unwrap());
        let recent = Arc::new(newest.with_shard_roots(vec![roots[1].clone()]).unwrap());
        let catalogs = include_listed_shards(vec![Arc::new(newest), Arc::clone(&recent), older, recent]).await.unwrap();
        let frontiers: BTreeSet<_> = catalogs.iter().filter(|catalog| catalog.database_id() == shard_id)
            .map(|catalog| catalog.frontier()).collect();
        assert_eq!(frontiers, BTreeSet::from([Version(40), Version(50)]));
        assert_eq!(catalogs.iter().filter(|catalog| catalog.database_id() == shard_id).count(), 2);
    }

    #[test]
    fn a_negative_segment_filter_only_excludes_exact_typed_data_targets() {
        use rtdb_fold_core::erasure::EraseMark;
        use rtdb_fold_persisted::catalog::SegmentUnits;
        use std::collections::BTreeMap;

        let rows = TableRef::new("app", "rows");
        let model = router_models_table();
        let iid = Iid([4; 16]);
        let version = EraseMark { time: Timestamp(10), version: 0, ordinal: 1 };
        let mut subjects = ErasedSubjects {
            t_e: Timestamp(20), version: 0, tables: BTreeMap::new(), versions: BTreeMap::from([
                (rows.clone(), BTreeMap::from([(iid, BTreeSet::from([version]))])),
                (model.clone(), BTreeMap::from([(iid, BTreeSet::from([version]))])),
            ]),
        };
        let units = [UnitDigest::of(b"closed").0];
        let empty = publication::File { unit_filter: Some(SegmentUnits::default().finish().unwrap().filter), ..Default::default() };
        assert!(!may_hold_unit_versions(&rows, &empty, &subjects, &units).unwrap());
        assert!(may_hold_unit_versions(&rows, &publication::File::default(), &subjects, &units).unwrap());
        assert!(may_hold_unit_versions(&model, &empty, &subjects, &units).unwrap());
        assert!(may_hold_unit_versions(&rows, &empty, &subjects, &[]).unwrap());
        subjects.tables.insert(rows.clone(), BTreeMap::from([(iid, 4)]));
        assert!(may_hold_unit_versions(&rows, &empty, &subjects, &units).unwrap());
    }

    #[test]
    fn held_purge_does_not_transfer_an_exact_match_to_another_file_view() {
        use rtdb_fold_core::erasure::{EraseMark, Slot};

        let table = TableRef::new("sys", "held");
        let iid = Iid([4; 16]);
        let version = EraseMark { time: Timestamp(11), version: 4, ordinal: 1 };
        let subjects = ErasedSubjects { t_e: Timestamp(10), version: 3, tables: BTreeMap::new(), versions: BTreeMap::new() };
        let found = BTreeMap::from([(iid, BTreeSet::from([version]))]);
        let selected = held_subjects(&subjects, &table, &found);
        assert_eq!(selected.slot(&table, iid, version.time, version.version, version.ordinal), Some(Slot::Tombstone));
        assert_eq!(subjects.slot(&table, iid, version.time, version.version, version.ordinal), None);
        let units = [UnitDigest::of(b"closed").0];
        let old = rtdb_fold_persisted::catalog::SegmentUnits::default().finish().unwrap();
        let file = publication::File { unit_filter: Some(old.filter), ..Default::default() };
        assert!(may_hold_attachment_versions(&table, &file, &units).is_err());
        assert!(!may_hold_attachment_versions(&TableRef::new("app", "rows"), &file, &units).unwrap());
    }

    #[test]
    fn a_model_erasure_names_all_its_routed_sections_even_when_their_table_rows_survive() {
        use rtdb_fold_core::erasure::EraseMark;
        use std::collections::BTreeMap;

        let starting = rtdb_value::timestamp::Timestamp(1);
        let model = Iid([4; 16]);
        let subjects = ErasedSubjects {
            t_e: rtdb_value::timestamp::Timestamp(2),
            version: 2,
            tables: BTreeMap::new(),
            versions: BTreeMap::from([(router_models_table(), BTreeMap::from([(
                model, BTreeSet::from([EraseMark { time: starting, version: 0, ordinal: 0 }]),
            )]))]),
        };
        let vectors = TableRef::new("app", "vectors");
        let descriptor = |identity: [u8; 32]| publication::IndexSection { identity: Some(identity.to_vec()), ..Default::default() };
        let routed = retired_router_sections(&subjects);
        assert!(subjects.reach(&vectors).is_none());
        assert!(retired_router_section(&descriptor(router_section_identity(model)), &routed));
        assert!(!retired_router_section(&descriptor(router_section_identity(Iid([5; 16]))), &routed));
        assert!(!retired_router_section(&descriptor([0; 32]), &routed));
    }

    fn object_name(seq: u64) -> ObjectName {
        ObjectName {
            space: rtdb_value::object::ObjectSpace::producer(Uuid::from_u128(0x00000000_0000_4000_8000_000000000001)),
            seq,
        }
    }

    fn object(seq: u64) -> publication::PhysicalObject {
        publication::PhysicalObject { name: Some(object_name(seq).into()), ..Default::default() }
    }

    fn key(seq: u64) -> ObjectKey {
        ObjectKey::new(published_object_key(object_name(seq)).unwrap()).unwrap()
    }

    /// A derived file of object `seq`, recorded as `record`, planned when the issuer's ledger's newest entry was `newest`.
    fn derived(seq: u64, record: ArtefactRecord, newest: Option<u64>) -> publication::DerivedFile {
        let planned = publication::PlannedMark { ledgers: vec![publication::PlannedLedger { issuer: Some(ISSUER.as_bytes().to_vec()), newest }] };
        publication::DerivedFile { object: Some(object(seq)), metadata: Some(record), planned: Some(planned) }
    }

    fn history() -> ArtefactRecord {
        ArtefactRecord { kind: Some(rtdb_fold_persisted::derived::entity_history::DESCRIPTOR.id.to_string()), ..Default::default() }
    }

    fn search() -> ArtefactRecord {
        ArtefactRecord { kind: Some("search".into()), definition_ordinal: Some(16_390), encoding: Some("body".into()), definition_version: Some(1), ..Default::default() }
    }

    /// The level-0 file through position 4 carrying `artefacts`, whose summary bounds its iids to `first..=last`.
    fn file(first: u8, last: u8, artefacts: Vec<publication::DerivedFile>) -> publication::File {
        publication::File {
            trie_key: Some(rtdb_format::table_keys::TrieKey::l0(Version(4)).unwrap().to_string()),
            summary: Some(publication::Summary {
                metadata: Some(TrieMetadata {
                    temporal_metadata: Some(TemporalMetadata { min_system_from: Some(50), ..Default::default() }),
                    ..Default::default()
                }),
                ..Default::default()
            }.with_iid_prefixes(Some(rtdb_format::IidPrefixRange::covering(Iid([first; 16]), Iid([last; 16]))))),
            artefacts,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn every_derived_file_the_footprint_reaches_that_was_planned_before_the_erase_is_held_whatever_its_kind() {
        let table = TableRef::new("public", "docs");
        let subjects = ErasedSubjects { t_e: Timestamp(100), version: 0, tables: [(table.clone(), [(Iid([7; 16]), 0)].into())].into(), versions: Default::default() };
        let erased = Erased { issuer: ISSUER, position: 6, subjects: &subjects, closed_units: &[] };

        let reached = file(7, 7, vec![
            derived(1, history(), Some(5)), derived(2, search(), None), derived(3, history(), Some(6)), derived(4, search(), Some(9)),
        ]);
        assert_eq!(erased.held_artefacts(&table, &reached).await.unwrap(), BTreeSet::from([key(1), key(2)]),
            "a history and a search artefact planned before the erase are held, unread, and those planned at or after it are not");

        let unplanned = file(7, 7, vec![publication::DerivedFile { planned: None, ..derived(5, history(), Some(9)) }]);
        assert_eq!(erased.held_artefacts(&table, &unplanned).await.unwrap(), BTreeSet::from([key(5)]), "a derived file with no mark is held");

        let elsewhere = file(8, 9, vec![derived(6, history(), None), derived(7, search(), None)]);
        assert!(erased.held_artefacts(&table, &elsewhere).await.unwrap().is_empty(),
            "on a file that cannot hold the subject, per-owner derived artefacts are untouched");
    }
}
