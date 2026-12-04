use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::{keys::published_object_key, log::proto::publication};
use rtdb_index::{
    CatalogTrie,
    catalog::BoundedCatalog,
    footprint::{ErasedSubjects, PageIndex, PageKind, Site, footprint},
};
use rtdb_storage::{ObjectKey, ObjectStore, cache::BufferPool, sealing::{keyrings::PublicationKeys, unit_store::UnitStore}};
use rtdb_types::{Anomaly, AnomalyCategory, MemoryBudget, Result, TableRef, Timestamp, kernel::Pos};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{DISPOSAL_AWAITS_RESOLUTION, DISPOSAL_RESOLUTION_MARGIN, ErasureIncident, LineageSuccessors, corrupt, data_key};
use crate::{
    domain::{self, DomainStorage, erase_ledger, erase_predicate::{PredicateErase, Resolver, key_id}, erase_progress},
    multi::roots::{ColdRoot, newest_cold},
};

/// One database of the domain the erase job may reach: its newest root, and its lineage chain nearest first.
pub(super) struct Member {
    pub(super) database: Uuid,
    /// The newest root, which `catalog` installs.
    root: rtdb_types::kernel::ObjectRef,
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

    /// The sketch pages `catalog` names that may hold an erased value, as the [`rtdb_index::footprint::SketchLocator`]
    /// finds them.
    pub(super) async fn sketch_pages(&self, catalog: &BoundedCatalog) -> Result<BTreeSet<ObjectKey>> {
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
        let found = rtdb_query::erased_pages_of(&self.buffers, &self.memory, &CancellationToken::new(), &slug, &trie, subjects, erased.t_e, true).await?;
        let ranges: Vec<_> = found.holding.into_values().collect();
        Ok(Some(self.units.header_of(&key).await?.pages_covering(&key, &ranges)?))
    }
}

/// The databases whose descendants `issuer`'s erase reaches: `issuer`, and every database id declared lost whose chain
/// of successors leads to it, so that the forks taken of a lost database before its loss are its successor's family.
pub(super) fn family(issuer: Uuid, lost: &domain::LossLinks) -> BTreeSet<Uuid> {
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

    /// Every database of `of`'s lineage tree with a root, read through the lineage manifests (L9), each with its newest
    /// root installed. Only a member of the tree shares a file with `of`'s subtree. A fork child that cut no root of
    /// its own reads the parent's root it was born on, so that root stands for it. A declared loss's successor is the
    /// lost database id's child, so it and its forks count as the lost database id's descendants.
    pub(super) async fn members(&self, of: Uuid) -> Result<Vec<Member>> {
        let databases: Vec<Uuid> = domain::lineage::tree(self.storage.store.as_ref(), of).await?.into_iter().map(|(db, _)| db).collect();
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
            let recorded: Vec<Uuid> = catalog.fold_meta()?.map(|meta| meta.lineage().ancestors().iter()
                .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
            // A child born on its parent's root reads the parent's fold, whose ancestors are the parent's.
            let ancestors = match born_of {
                Some(parent) => std::iter::once(parent).chain(recorded).collect(),
                None => recorded,
            };
            let lost = domain::loss_links(self.storage.store.as_ref(), std::iter::once(database).chain(ancestors.iter().copied())).await?;
            let chain = domain::lineage::through_losses(database, ancestors, &lost);
            let successors = LineageSuccessors::resolved(Arc::clone(&self.storage.store), self.storage.units.clone(), database, &chain);
            let catalog = catalog.with_successors(Arc::new(successors));
            members.push(Member { database, root, catalog: Arc::new(catalog), through, chain });
        }
        Ok(members)
    }

    /// `member`'s newest root and every root its registry names, the roots its fork children pin included, each read
    /// through its own successors.
    pub(super) async fn retained_catalogs(&self, member: &Member) -> Result<Vec<Arc<BoundedCatalog>>> {
        let cache = crate::multi::page_cache(self.storage.options.cache_bytes, &self.storage.options.memory);
        let mut catalogs = vec![Arc::clone(&member.catalog)];
        for root in domain::named_roots(self.storage.store.as_ref(), member.database).await? {
            if root == member.root { continue; }
            let installed = BoundedCatalog::install(root, &self.storage.store, self.storage.object_names(member.database).await?, Arc::clone(&cache)).await?;
            let successors = Arc::new(LineageSuccessors::resolved(Arc::clone(&self.storage.store), self.storage.units.clone(), member.database, &member.chain));
            catalogs.push(Arc::new(installed.with_successors(successors)));
        }
        Ok(catalogs)
    }

    /// Every object a root outside `subtree` reaches among the files of `tables`, the patches it reads pages of included,
    /// and every sketch page of `tables` such a root names: the newest root of each database outside it, and every root
    /// its registry names, each read through its own successors.
    ///
    /// An ended ancestor of `issuer` counts as inside (IDEAL §6.2 step 4): what of its objects only the subtree reads,
    /// through a root a child pins, is punctured, and a live database outside that reads one is a member of its own.
    pub(super) async fn outside_reach(&self, issuer: Uuid, members: &[Member], subtree: &BTreeSet<Uuid>, tables: &[rtdb_types::TableRef]) -> Result<BTreeSet<ObjectKey>> {
        let mut inside = subtree.clone();
        if let Some(own) = members.iter().find(|member| member.database == issuer) {
            for ancestor in &own.chain {
                if domain::disposed(self.storage.store.as_ref(), *ancestor).await? {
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
                        let overlay = descriptor.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|sealed| sealed.overlay.as_ref());
                        for page in overlay.iter().flat_map(|overlay| &overlay.pages) {
                            reached.extend(page.patch.clone().map(ObjectKey::new).transpose()?);
                        }
                    }
                }
            }
        }
        Ok(reached)
    }

    /// Resolves `issuer`'s predicate erase at `position` for every member of its scope with no complete resolution,
    /// from the newest root and every named root of it the pass walks, and records each resolution; nothing wakes, so
    /// a parked member is resolved here or by its writer once it wakes. Answers whether it recorded any.
    pub(super) async fn resolve_predicate_roots(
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

    /// Records, before the database whose log `ended` is disposed, its resolution of every predicate erase of its chain
    /// whose scope names it and that it has not completely resolved, so that the predicate key is never destroyed past a
    /// database no resolution covers. Its log has ended, so the root its head is held at holds every version it will
    /// ever hold, and a resolution from it is complete; with no root it holds nothing. Refuses
    /// [`DISPOSAL_AWAITS_RESOLUTION`] while one cannot be resolved, raising [`ErasureIncident::DisposalUnresolved`] once that erase's deadline is within
    /// [`DISPOSAL_RESOLUTION_MARGIN`].
    pub(crate) async fn resolve_before_disposal(&self, ended: crate::LogEnded) -> Result<()> {
        let database = ended.db();
        let store = self.storage.store.as_ref();
        let domain = self.storage.domain.as_str();
        let mut issuer = database;
        while let Some(parent) = domain::lineage::lineage(store, issuer).await?.born_of {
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
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units.keys()), own_meta.lineage().id()));
        let sealing = self.storage.units.sealing(Arc::clone(&marks),
            domain::tags::EraseUploads::new(Arc::clone(&self.storage.store), issuer) as Arc<dyn rtdb_storage::sealing::unit_store::UploadTag>);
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
    pub(super) async fn spend_predicate_key(&self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, request: [u8; 32], members: &[Member]) -> Result<()> {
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
    pub(super) async fn unresolved_issuer(&self, issuer: Uuid, positions: Vec<u64>) -> Result<()> {
        let store = self.storage.store.as_ref();
        if !domain::disposed(store, issuer).await? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/erase-issuer-unrooted",
                format!("{issuer} has cut no root its erases at {positions:?} can be scoped by yet")));
        }
        let lineage = domain::lineage::lineage(store, issuer).await?;
        if lineage.children.is_empty() && lineage.edges.is_empty() {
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
            catalog, units: &self.storage.units, buffers: self.storage.unshared_buffers(self.storage.options.buffer_bytes), memory: Arc::clone(&self.storage.options.memory),
        };
        index.data_pages(table, file, subjects).await
    }
}
