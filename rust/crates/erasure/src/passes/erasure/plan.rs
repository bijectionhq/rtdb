use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_reclaim::collection::{BirthPages, BranchWalk, disposal::Disposal};
use rtdb_fold_persisted::ledger::erase_ledger;
use rtdb_store::ObjectStore as _;
use rtdb_fold_persisted::placed_roots::{ColdRoot, newest_cold};
use rtdb_unit_store::root_registry::{RegisteredRoot, read_registry};
use rtdb_fold_persisted::pages::root_ref;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_unit_store::crypt::lineage::{self, lineage};
use rtdb_format::log::proto::publication;
use rtdb_columnar::object_keys::published_object_key;
use rtdb_fold_persisted::inventory::CatalogTrie;
use rtdb_fold_persisted::pages::{BoundedCatalog, NoSuccessors};
use crate::footprint::{ObjectReach, PageIndex, PageKind, Site, footprint};
use rtdb_fold_core::erase_mask::{ErasedSubjects, erase_predicate::{PredicateErase, Resolver, key_id}};
use rtdb_blob::key::ObjectKey;
use rtdb_store::directory::log_ended::{EndKind, Ended};
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_unit_store::keyrings::PublicationKeys;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, timestamp::Timestamp, coord::Version},
    rtdb_budget::{memory::MemoryBudget, kernel::ObjectRef},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{DISPOSAL_AWAITS_RESOLUTION, ErasureIncident, LineageSuccessors, corrupt, data_key, within_margin};
use crate::erasure_writer::{
    domain::{self, DomainStorage},
};
use super::super::collection;

/// One database of the domain the erase job may reach: its newest root, and its lineage chain nearest first.
pub(super) struct Member {
    pub(super) database: Uuid,
    /// The newest root, which `catalog` installs.
    root: rtdb_budget::kernel::ObjectRef,
    pub(super) catalog: Arc<BoundedCatalog>,
    /// The through of the root `catalog` installs, which coverage is recorded against.
    pub(super) through: u64,
    /// Every database whose erase reaches this one: the fold's ancestors, each preceded by the lost database ids whose
    /// declared successor it, or this database, is.
    pub(super) chain: Vec<Uuid>,
}

/// One erase of the job: its issuer, its position in the issuer's log, and its subjects.
pub(super) struct Erased<'a> {
    pub(super) issuer: Uuid,
    pub(super) position: u64,
    pub(super) subjects: &'a ErasedSubjects,
}

impl Erased<'_> {
    pub(super) fn tables(&self) -> Vec<TableRef> { self.subjects.tables.keys().cloned().collect() }

    /// The sketch pages `catalog` names that may hold an erased value, as the [`crate::footprint::SketchLocator`]
    /// finds them.
    pub(super) async fn sketch_pages(&self, catalog: &BoundedCatalog) -> Result<BTreeSet<ObjectKey>> {
        let mut pages = BTreeSet::new();
        for table in self.subjects.tables.keys() {
            let site = Site::Catalog { table, catalog, issuer: rtdb_fold_persisted::pages::database_id(self.issuer), position: Version(self.position) };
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
            .filter(|object| matches!(object.kind, PageKind::WriteHistory | PageKind::Artefact | PageKind::SearchRun))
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

/// The objects a derived file names: its own, and a search run's where the run names one of its own.
fn artefact_objects(artefact: &publication::DerivedFile) -> Result<Vec<ObjectKey>> {
    let mut objects = Vec::new();
    if let Some(name) = artefact.object.as_ref().and_then(|object| object.name.clone()) {
        objects.push(ObjectKey::new(published_object_key(name.try_into()?)?)?);
    }
    if let Some(record) = artefact.metadata.as_ref().filter(|record| record.kind() == rtdb_format::search_manifest::RECORD_KIND)
        && let Some(run) = rtdb_format::log::proto::SearchRunChange::from_artefact(record)?.run.filter(|run| run.object.is_some())
    {
        objects.push(ObjectKey::new(run.object_key()?)?);
    }
    Ok(objects)
}

/// A page index that routes nothing: what a locator of table-level pages, which reads none, is given.
pub(crate) struct Unrouted;

#[async_trait::async_trait]
impl PageIndex for Unrouted {
    async fn data_pages(&self, _: &TableRef, _: &publication::File, _: &ErasedSubjects) -> Result<Option<BTreeSet<u32>>> { Ok(None) }
}

/// The page index of the files one database's root names: each data file's subjects routed through its metadata and
/// read, and the pages that hold one found in its unit's header.
pub(super) struct RootPages<'a> {
    pub(super) catalog: &'a BoundedCatalog,
    pub(super) units: &'a UnitStore,
    pub(super) buffers: Arc<BufferPool>,
    pub(super) memory: Arc<MemoryBudget>,
}

#[async_trait::async_trait]
impl PageIndex for RootPages<'_> {
    async fn data_pages(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Option<BTreeSet<u32>>> {
        let Some(subjects) = erased.of(table) else { return Ok(Some(BTreeSet::new())) };
        let Some(slug) = self.catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { return Ok(None) };
        let Some(key) = data_key(file, &slug)? else { return Ok(None) };
        let trie = CatalogTrie::published(file)?;
        let found = rtdb_fold_persisted::persisted::erased_pages_of(&self.buffers, &self.memory, &CancellationToken::new(), &slug, &trie, subjects, erased.t_e, true).await?;
        let ranges: Vec<_> = found.holding.into_values().collect();
        Ok(Some(self.units.header_of(&key).await?.pages_covering(&key, &ranges)?))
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

pub(crate) struct ErasePlan<'a> {
    storage: &'a DomainStorage,
}

impl<'a> ErasePlan<'a> {
    pub(crate) fn over(storage: &'a DomainStorage) -> Self {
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
                return Err(Anomaly::fault("rtdb/lineage-cycle", "A database's lineage contains a parent cycle"));
            }
            predecessor = parent.database;
            pending.push(predecessor);
        }
        let mut seen = BTreeSet::new();
        let mut members = Vec::new();
        while let Some(database) = pending.pop() {
            if !seen.insert(database) { continue; }
            pending.extend(lineage::children(store, database).await?);
            members.extend(self.member(database).await?);
        }
        Ok(members)
    }

    async fn member(&self, database: Uuid) -> Result<Option<Member>> {
        let store = self.storage.store();
        let cache = crate::erasure_writer::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        let (root, through, born_of) = match newest_cold(store.as_ref(), database).await? {
            Some(ColdRoot::Root(root)) => (root_ref(database, root.root_publish.through.0, root.root_publish.root), root.root_publish.through.0, None),
            Some(ColdRoot::Fork(fork)) => (fork.catalog_root(), fork.at, (fork.catalog_owner() == fork.parent).then_some(fork.parent)),
            Some(ColdRoot::Empty { .. }) | None => return Ok(None),
        };
        let catalog = BoundedCatalog::install(root, store.clone(), self.storage.object_names(database).await?, cache).await?;
        let recorded: Vec<Uuid> = catalog.fold_meta::<rtdb_fold_persisted::meta::FoldMeta>()?.map(|meta| meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
        let ancestors: Vec<_> = born_of.into_iter().chain(recorded).collect();
        let lost = lineage::loss_links(store.as_ref(), std::iter::once(database).chain(ancestors.iter().copied())).await?;
        let chain = lineage::through_losses(database, ancestors, &lost);
        let successors = LineageSuccessors::resolved(Arc::clone(store), self.storage.units().clone(), database, &chain);
        let catalog = catalog.with_successors(Arc::new(successors));
        Ok(Some(Member { database, root, catalog: Arc::new(catalog), through, chain }))
    }

    async fn retained_roots(&self, database: Uuid) -> Result<Vec<ObjectRef>> {
        let store = self.storage.store().as_ref();
        let mut named: BTreeSet<RegisteredRoot> = lineage(store, database).await?
            .edges.values().flat_map(|edge| edge.pinned().copied()).collect();
        if let Some(registry) = read_registry(store, database).await? {
            named.extend(registry.walked().copied());
        }
        Ok(named.into_iter().map(|(through, digest)| root_ref(database, through, digest)).collect())
    }

    /// The member's newest root, the roots its registry names and the roots its open fork edges pin.
    /// Reads each root through its own successors.
    pub(super) async fn retained_catalogs(&self, member: &Member) -> Result<Vec<Arc<BoundedCatalog>>> {
        let cache = crate::erasure_writer::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        let mut catalogs = vec![Arc::clone(&member.catalog)];
        for root in self.retained_roots(member.database).await? {
            if root == member.root { continue; }
            let installed = BoundedCatalog::install(root, self.storage.store().clone(), self.storage.object_names(member.database).await?, Arc::clone(&cache)).await?;
            let successors = Arc::new(LineageSuccessors::resolved(Arc::clone(self.storage.store()), self.storage.units().clone(), member.database, &member.chain));
            catalogs.push(Arc::new(installed.with_successors(successors)));
        }
        Ok(catalogs)
    }

    /// Which of the objects the erase might change are read outside its scope.
    pub(super) async fn outside_reach(&self, issuer: Uuid, members: &[Member], subtree: &BTreeSet<Uuid>, tables: &[TableRef]) -> Result<BTreeSet<ObjectKey>> {
        let store = self.storage.store().as_ref();
        let mut inside = subtree.clone();
        if let Some(own) = members.iter().find(|member| member.database == issuer) {
            for ancestor in &own.chain {
                if rtdb_unit_store::disposal::disposed(store, *ancestor).await? {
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
            walk.follow(&mut probes, database, &candidates, BirthPages::FollowReferences).await?;
        }
        Ok(reached)
    }

    /// Resolves `issuer`'s predicate erase at `position` for every member of its scope with no complete resolution,
    /// from the newest root and every named root of it the pass walks, and records each resolution; nothing wakes, so
    /// a parked member is resolved here or by its writer once it wakes. Answers whether it recorded any.
    pub(super) async fn resolve_predicate_roots(
        &self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, request: [u8; 32], members: &[Member], sealing: &dyn ObjectStore,
    ) -> Result<bool> {
        let domain = self.storage.domain_name();
        let resolutions = erase_ledger::resolutions(self.storage.store().as_ref(), domain, issuer, position).await?;
        let scope = entry.scope();
        let erase = PredicateErase { issuer, t_e: entry.t_e, scope: &scope, resolutions: &resolutions };
        let due: Vec<&Member> = members.iter().filter(|member| erase.job_resolves(member.database)).collect();
        if due.is_empty() { return Ok(false); }
        let predicate = self.open_predicate(issuer, position, request).await?;
        let table = erase_ledger::predicate_table(entry)?;
        for member in due {
            let cut = member.catalog.fold_meta::<rtdb_fold_persisted::meta::FoldMeta>()?.map(|meta| meta.head().system_time)
                .ok_or_else(|| Anomaly::fault("rtdb.multi/erase-job", "A root records no fold metadata"))?;
            let iids = self.predicate_iids(member, table, &predicate, entry.t_e).await?;
            let resolver = if cut < entry.t_e && self.storage.retains_terminal_root(member.database, member.through).await? {
                // The exact terminal root covers everything the ended writer could have added through the erase.
                Resolver::Writer
            } else {
                Resolver::Root { through: member.through, cut }
            };
            erase_ledger::record_resolution(sealing, domain, issuer, position, member.database, resolver, &iids).await?;
        }
        Ok(true)
    }

    /// The keyed iids of every entity of `table` a put at or below `t_e` holds under `predicate`, in `member`'s newest
    /// root and every named root of it.
    async fn predicate_iids(
        &self, member: &Member, table: &rtdb_value::id::TableRef, predicate: &rtdb_fold_persisted::erase_predicate::ErasePredicate, t_e: Timestamp,
    ) -> Result<BTreeSet<rtdb_value::id::Iid>> {
        let buffers = self.storage.unshared_buffers(self.storage.options().buffer_bytes);
        let cancellation = CancellationToken::new();
        let mut iids = BTreeSet::new();
        for catalog in self.retained_catalogs(member).await? {
            let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { continue };
            for descriptor in catalog.tries(table).await?.descriptors() {
                if descriptor.data.is_none() { continue; }
                let trie = CatalogTrie::published(descriptor)?;
                match rtdb_fold_persisted::persisted::predicate_iids_of(&buffers, &self.storage.options().memory, &cancellation, &slug, &trie, predicate, t_e).await {
                    Ok(found) => iids.extend(found),
                    // A punctured page holds only what an erase already names.
                    Err(error) if error.code == "rtdb/unit-unreadable" => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(iids)
    }

    /// Records, before the database whose log `ended` is disposed or its roots released, its resolution of every predicate erase of its chain
    /// whose scope names it and that it has not completely resolved, so that the predicate key is never destroyed past a
    /// database no resolution covers. Its ended head holds every version it will ever hold. An unborn child can enter
    /// the scope through its birth root alone, so it owes an empty resolution. Refuses
    /// [`DISPOSAL_AWAITS_RESOLUTION`] while one cannot be resolved, raising [`ErasureIncident::DisposalUnresolved`] once that erase's deadline is within
    /// [`DEADLINE_MARGIN`](super::DEADLINE_MARGIN).
    pub(crate) async fn resolve_before_disposal(&self, ended: Ended) -> Result<()> {
        let database = ended.db();
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let mut issuer = database;
        while let Some(parent) = rtdb_unit_store::crypt::lineage::lineage(store, issuer).await?.born_of {
            issuer = parent.database;
            for position in erase_ledger::listed(store, domain, issuer).await? {
                let entry = erase_ledger::entry(store, domain, issuer, position).await?;
                let Some(request) = entry.predicate else { continue };
                if !entry.scope().contains(&database)
                    || erase_ledger::resolutions(store, domain, issuer, position).await?.complete(database, entry.t_e)
                {
                    continue;
                }
                if let Err(error) = self.resolve_ended(issuer, position, &entry, request, ended).await {
                    if within_margin(self.storage, entry.erase_by).await {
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
    async fn resolve_ended(&self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, request: [u8; 32], ended: Ended) -> Result<()> {
        let database = ended.db();
        let own = self.member(issuer).await?;
        let own_meta = own.as_ref().and_then(|own| own.catalog.fold_meta::<rtdb_fold_persisted::meta::FoldMeta>().transpose())
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/erase-job", format!("{issuer} has no root to publish through")))??;
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units().keys()), own_meta.lineage_id()));
        let sealing = self.storage.units().sealing(Arc::clone(&marks),
            rtdb_unit_store::upload_tags::EraseUploads::new(Arc::clone(self.storage.store()), issuer) as Arc<dyn rtdb_unit_store::upload_tags::UploadTag>);
        let iids = match ended {
            Ended::Dropped(drop) if drop.kind() == EndKind::Unborn => BTreeSet::new(),
            _ => {
                let predicate = self.open_predicate(issuer, position, request).await?;
                match self.member(database).await? {
                    Some(member) => self.predicate_iids(&member, erase_ledger::predicate_table(entry)?, &predicate, entry.t_e).await?,
                    None => BTreeSet::new(),
                }
            }
        };
        let domain = self.storage.domain_name();
        erase_ledger::record_resolution(sealing.as_ref(), domain, issuer, position, database, Resolver::Writer, &iids).await?;
        marks.publish().await?;
        Ok(())
    }

    /// `issuer`'s predicate of its erase under `request`, opened under its predicate key; a fault once the key is gone,
    /// since the job only opens it for a member that still has to resolve it.
    async fn open_predicate(&self, issuer: Uuid, position: u64, request: [u8; 32]) -> Result<rtdb_fold_persisted::erase_predicate::ErasePredicate> {
        let sealed = erase_ledger::sealed_predicate(self.storage.store().as_ref(), self.storage.domain_name(), issuer, request).await?
            .ok_or_else(|| corrupt(format!("The erase at {position} names a sealed predicate its ledger does not hold")))?;
        let (vault, group) = (self.predicate_vault(issuer), key_id(issuer, request));
        if vault.destroyed(group).await? {
            return Err(Anomaly::fault(erase_ledger::PREDICATE_SPENT,
                format!("The predicate key of the erase at {position} was destroyed before every database of its scope resolved it")));
        }
        ciborium::from_reader(vault.open(group, request, &sealed).await?.bytes.as_slice()).map_err(corrupt)
    }

    pub(crate) fn predicate_vault(&self, issuer: Uuid) -> rtdb_unit_store::crypt::CustodyVault {
        rtdb_unit_store::crypt::CustodyVault::in_home(issuer, self.storage.families().custody_keys(issuer))
    }

    /// Destroys the predicate key of `issuer`'s erase at `position` once it is spent: every rooted member of its scope
    /// covered by the job at its newest root, and every database of its scope but the issuer, disposed ones included,
    /// with a complete resolution recorded. A complete resolution reads every root a fork can still be cut from, so after
    /// it the keyed iids it recorded stand in for the predicate. Repeatable.
    pub(super) async fn spend_predicate_key(&self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, request: [u8; 32], members: &[Member]) -> Result<()> {
        let domain = self.storage.domain_name();
        let recorded = crate::progress::EraseProgressRecords::new(self.storage.store().as_ref(), domain).covered(issuer, position).await?;
        let covered: BTreeSet<Uuid> = members.iter()
            .filter(|member| recorded.get(&member.database).is_some_and(|through| *through >= member.through))
            .map(|member| member.database).collect();
        let rooted: BTreeSet<Uuid> = members.iter().map(|member| member.database).collect();
        let resolutions = erase_ledger::resolutions(self.storage.store().as_ref(), domain, issuer, position).await?;
        let scope = entry.scope();
        let erase = PredicateErase { issuer, t_e: entry.t_e, scope: &scope, resolutions: &resolutions };
        if !erase.key_spent(&rooted, &covered) { return Ok(()); }
        self.predicate_vault(issuer).revoke(key_id(issuer, request)).await
    }

    /// Answers a pass over `issuer`'s erases at `positions` where `issuer` has no root: done only for a disposed
    /// issuer that nothing reads any more, whose ledger its sweep removes, or one whose disposal finished. An issuer
    /// still to cut its first root is retried; a disposed one a fork child or an open fork edge still reads raises
    /// [`ErasureIncident::IssuerUnresolved`]. Either error leaves the Erasure timer armed.
    pub(super) async fn unresolved_issuer(&self, issuer: Uuid, positions: Vec<u64>) -> Result<()> {
        let store = self.storage.store().as_ref();
        match collection::disposal(store, issuer).await? {
            Disposal::Undisposed => return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/erase-issuer-unrooted",
                format!("{issuer} has cut no root its erases at {positions:?} can be scoped by yet"))),
            Disposal::Absent => return Ok(()),
            Disposal::Disposing => {}
        }
        let lineage = rtdb_unit_store::crypt::lineage::lineage(store, issuer).await?;
        if !lineage.has_live_children() && lineage.edges.is_empty() {
            return Ok(());
        }
        let incident = ErasureIncident::IssuerUnresolved { issuer, positions };
        incident.raise();
        Err(ErasureIncident::failure(&[incident]))
    }

    /// The pages of `file`'s data object that hold a version at or below `t_e` of a subject of `subjects`, as the
    /// erase job's [`PageIndex`] for `catalog` finds them.
    #[cfg(test)]
    pub(crate) async fn erased_data_pages(
        &self, catalog: &BoundedCatalog, table: &TableRef, file: &publication::File, subjects: &ErasedSubjects,
    ) -> Result<Option<BTreeSet<u32>>> {
        let index = RootPages {
            catalog, units: self.storage.units(), buffers: self.storage.unshared_buffers(self.storage.options().buffer_bytes), memory: Arc::clone(&self.storage.options().memory),
        };
        index.data_pages(table, file, subjects).await
    }
}

async fn reach_tables(catalog: &BoundedCatalog, tables: &[TableRef], reached: &mut BTreeSet<ObjectKey>) -> Result<()> {
    for table in tables {
        let oid = catalog.table_catalog().entry(table).map(|entry| entry.oid);
        reached.extend(oid.map(|oid| catalog.sketch_page_key(oid)).transpose()?.flatten());
        for descriptor in catalog.tries(table).await?.descriptors() {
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
    use rtdb_format::log::proto::{ArtefactRecord, SearchRun, SearchRunChange, TemporalMetadata, TrieMetadata};
    use {rtdb_value::id::Iid, rtdb_budget::kernel::{DatabaseId, ObjectName}};

    use super::*;

    const ISSUER: Uuid = Uuid::from_u128(5);

    fn object(seq: u64) -> publication::PhysicalObject {
        publication::PhysicalObject { name: Some(ObjectName { database_id: DatabaseId([1; 32]), seq }.into()), ..Default::default() }
    }

    fn key(seq: u64) -> ObjectKey {
        ObjectKey::new(published_object_key(ObjectName { database_id: DatabaseId([1; 32]), seq }).unwrap()).unwrap()
    }

    /// A derived file of object `seq`, recorded as `record`, planned when the issuer's ledger's newest entry was `newest`.
    fn derived(seq: u64, record: ArtefactRecord, newest: Option<u64>) -> publication::DerivedFile {
        let planned = publication::PlannedMark { ledgers: vec![publication::PlannedLedger { issuer: Some(ISSUER.as_bytes().to_vec()), newest }] };
        publication::DerivedFile { object: Some(object(seq)), metadata: Some(record), planned: Some(planned) }
    }

    fn history() -> ArtefactRecord {
        ArtefactRecord { kind: Some(rtdb_columnar::object_keys::ENTITY_HISTORY_KIND.into()), ..Default::default() }
    }

    fn run(blocks: Vec<i64>) -> ArtefactRecord {
        let run = SearchRun {
            definition_ordinal: Some(16_390), encoding: Some("body".into()), definition_version: Some(1), blocks,
            digest: Some(vec![1; 32]), locator: Some(vec![1]), file_size: Some(8), source_rows: Some(1), ..Default::default()
        };
        SearchRunChange { run: Some(run), ..Default::default() }.to_artefact().unwrap()
    }

    /// The level-0 file through position 4 carrying `artefacts`, whose summary bounds its iids to `first..=last`.
    fn file(first: u8, last: u8, artefacts: Vec<publication::DerivedFile>) -> publication::File {
        publication::File {
            trie_key: Some(rtdb_columnar::object_keys::TrieKey::l0(Version(4)).unwrap().to_string()),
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
        let subjects = ErasedSubjects { t_e: Timestamp(100), tables: [(table.clone(), [(Iid([7; 16]), 0)].into())].into() };
        let erased = Erased { issuer: ISSUER, position: 6, subjects: &subjects };

        let reached = file(7, 7, vec![
            derived(1, history(), Some(5)), derived(2, run(vec![4]), None), derived(3, history(), Some(6)), derived(4, run(vec![4]), Some(9)),
        ]);
        assert_eq!(erased.held_artefacts(&table, &reached).await.unwrap(), BTreeSet::from([key(1), key(2)]),
            "a history and a search run planned before the erase are held, unread, and those planned at or after it are not");

        let unplanned = file(7, 7, vec![publication::DerivedFile { planned: None, ..derived(5, history(), Some(9)) }]);
        assert_eq!(erased.held_artefacts(&table, &unplanned).await.unwrap(), BTreeSet::from([key(5)]), "a derived file with no mark is held");

        let elsewhere = file(8, 9, vec![derived(6, history(), None), derived(7, run(vec![4]), None), derived(8, run(vec![2, 4]), None)]);
        assert_eq!(erased.held_artefacts(&table, &elsewhere).await.unwrap(), BTreeSet::from([key(8)]),
            "on a file that cannot hold the subject, only a run over blocks beyond its own is reached, and so held");
    }
}
