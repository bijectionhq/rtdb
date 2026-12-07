use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::log::proto::publication;
use rtdb_columnar::object_keys::TableSlug;
use rtdb_fold_persisted::inventory::CatalogTrie;
use rtdb_fold_persisted::pages::NoSuccessors;
use rtdb_fold_persisted::io::SearchAudit;
use rtdb_fold_core::erase_mask::ErasedSubjects;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_budget::{memory::MemoryBudget, kernel::UnitSeal}, rtdb_value::{error::Result, id::TableRef}};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    SUCCESSOR_CHAIN, condemned_by, corrupt, data_key, data_object, sealed_object,
    patch::read_metadata_patch,
    plan::{ErasePlan, Erased, Member, in_subtree},
};
use crate::erasure_writer::domain::DomainStorage;
use crate::progress::{EraseProgress, EraseProgressRecords, audited_name};
#[cfg(test)]
use super::plan::family;
#[cfg(test)]
use crate::erasure_writer::domain;
use rtdb_fold_persisted::ledger::erase_ledger;

/// What the audit after an erase pass (IDEAL §6.2 "Audit") found still read by the issuer or a descendant. Each
/// retained root is walked as its database reads it, through its successors, and every file of an erased table it
/// reaches is read: the data pages its page index routes a subject to, and every document of each search run it
/// carries. Each original file only the subtree reads is read as stored too, page by page, so a page holding an erased
/// version that still opens fails the audit, and so does the metadata or a derived file of one the issuer's erases
/// patched. No file summary or locator is trusted to find what a file holds; a derived file the erase's footprint
/// reaches whose build was planned before the erase fails the audit while a database reads it, whatever it holds. The
/// erase counts as complete only once the audit passes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseAudit {
    /// Data files read whose pages hold a version at or below `t_e` of an erased iid.
    pub data_files: usize,
    /// Search runs read that hold a document of such a version.
    pub search_runs: usize,
    /// Derived files a database of the subtree still reads that the erase's footprint reaches and whose builds were
    /// planned before it, whatever their content: the erase pass drops and punctures each of them.
    pub held_artefacts: usize,
    /// Objects of an original whose metadata an erase of the issuer's replaced, which still open where no root outside
    /// the subtree reaches them: the file's metadata and derived files, built over the rows its patches erased.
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
        self.data_files > 0 || self.search_runs > 0 || self.held_artefacts > 0 || self.replaced_objects > 0 || self.sketch_pages > 0
            || self.value_bearing_records > 0
    }
}

/// What reading one object for an erase's subjects found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Read {
    Clean,
    Holds,
    /// The pass's page budget ran out before the object was read.
    Unread,
}

/// Where a [`ContentAudit`] records the objects it read clean.
pub(super) struct AuditRecord<'a> {
    pub(super) store: Arc<dyn ObjectStore>,
    pub(super) domain: &'a str,
    pub(super) issuer: Uuid,
    pub(super) position: u64,
}

/// Passive: one erase's content-level reads over one pass, owned by the pass. An object it reads clean is recorded
/// through `record`, and objects are immutable, so a later pass of the same erase resumes past it.
pub(super) struct ContentAudit<'a> {
    subjects: &'a ErasedSubjects,
    buffers: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    search: Arc<dyn SearchAudit>,
    /// Each object read clean, by [`audited_name`]: by an earlier pass, or by this one.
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
            EraseProgressRecords::new(record.store.as_ref(), record.domain)
                .write(record.issuer, record.position, &EraseProgress::Audited { object: name.clone() }).await?;
        }
        self.clean.insert(name);
        Ok(Read::Clean)
    }

    /// Forgets what the pass read before its keyring swap, the pages it cached included: a page that held a subject
    /// then may be punctured now. What it read clean stays clean, since an object never changes.
    pub(super) fn after_swap(&mut self, buffers: Arc<BufferPool>) {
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
    pub(super) async fn data_file(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<Read> {
        let erased: &'a ErasedSubjects = self.subjects;
        let Some(subjects) = erased.tables.get(table).filter(|subjects| !subjects.is_empty()) else { return Ok(Read::Clean) };
        let Some(key) = data_key(file, slug)? else { return Ok(Read::Clean) };
        let name = audited_name(&key);
        if let Some(known) = self.known(&name) { return Ok(known) }
        if !self.admit() { return Ok(Read::Unread) }
        let trie = CatalogTrie::published(file)?;
        let cancellation = CancellationToken::new();
        let read = |routed| rtdb_fold_persisted::persisted::erased_pages_of(&self.buffers, &self.memory, &cancellation, slug, &trie,
            subjects, erased.t_e, routed);
        let found = match read(true).await {
            Err(error) if error.code == "rtdb/unit-unreadable" => read(false).await?,
            found => found?,
        };
        self.settle(name, !found.holding.is_empty(), found.read + found.sealed_off).await
    }

    /// The search runs `file` carries that hold a document of a version at or below `t_e` of a subject of `table`.
    pub(super) async fn holding_runs(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<Vec<ObjectKey>> {
        Ok(self.runs(table, slug, file).await?.into_iter().filter(|(_, read)| *read == Read::Holds).map(|(key, _)| key).collect())
    }

    /// Whether `file` was read whole and holds no version at or below `t_e` of a subject of `table`: neither in the data
    /// pages its page index routes a subject to, nor in any search run it carries.
    pub(super) async fn file_clean(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<bool> {
        if self.data_file(table, slug, file).await? != Read::Clean { return Ok(false) }
        Ok(self.runs(table, slug, file).await?.iter().all(|(_, read)| *read == Read::Clean))
    }

    /// Each search run `file` carries, with what reading it for a subject of `table` found.
    pub(super) async fn runs(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<Vec<(ObjectKey, Read)>> {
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
            let name = audited_name(&key);
            let found = match self.known(&name) {
                Some(known) => known,
                None if !self.admit() => Read::Unread,
                None => {
                    let t_e = erased.t_e;
                    let mut holds = false;
                    let read = self.search.visit_run_versions(&self.buffers, &self.memory, slug, &run,
                        &mut |iid, system_from, ordinal| {
                            holds |= subjects.get(&iid).is_some_and(|through| (system_from, ordinal) <= (t_e, *through));
                            Ok(())
                        }).await;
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
fn value_bearing(file: &publication::File, search: &dyn SearchAudit) -> bool {
    let temporal = file.summary.as_ref().and_then(|summary| summary.metadata.as_ref()).and_then(|metadata| metadata.temporal_metadata.as_ref());
    temporal.is_some_and(|temporal| !rtdb_format::catalog_time::is_coarsened(temporal))
        || file.artefacts.iter().filter_map(|artefact| artefact.metadata.as_ref()).any(|record| search.record_reveals_values(record))
}

pub(crate) struct ErasureAudit<'a> {
    storage: &'a DomainStorage,
}

impl<'a> ErasureAudit<'a> {
    pub(crate) fn over(storage: &'a DomainStorage) -> Self {
        Self { storage }
    }

    /// A content-level audit of the erase of `subjects` for one pass, past the objects `clean` names.
    pub(super) fn content_audit<'content>(
        &self, subjects: &'content ErasedSubjects, clean: BTreeSet<String>, record: Option<AuditRecord<'content>>,
    ) -> ContentAudit<'content> {
        ContentAudit {
            subjects, buffers: self.storage.unshared_buffers(self.storage.options().buffer_bytes), memory: Arc::clone(&self.storage.options().memory),
            search: Arc::clone(&self.storage.options().search_audit), clean, held: BTreeSet::new(), record, remaining: self.storage.options().erase_audit_pages, unfinished: false,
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
    #[cfg(test)]
    pub(crate) async fn audit_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseAudit>> {
        let domain = self.storage.domain_name();
        let members = ErasePlan::over(&self.storage).members(issuer).await?;
        let Some(own) = members.iter().find(|member| member.database == issuer) else { return Ok(BTreeMap::new()) };
        let lost = rtdb_unit_store::crypt::lineage::loss_links(self.storage.store().as_ref(), std::iter::once(issuer).chain(own.chain.iter().copied())).await?;
        let family = family(issuer, &lost);
        let mut audits = BTreeMap::new();
        for position in erase_ledger::listed(self.storage.store().as_ref(), domain, issuer).await? {
            let (_, subjects) = erase_ledger::subjects(self.storage.store().as_ref(), domain, issuer, position).await?;
            let clean = EraseProgressRecords::new(self.storage.store().as_ref(), domain).audited(issuer, position).await?;
            let mut content = self.content_audit(&subjects, clean, None);
            audits.insert(position, self.audit_erased_content(&Erased { issuer, position, subjects: &subjects }, &family, &mut content).await?);
        }
        Ok(audits)
    }

    /// The audit after an erase pass, over every database of the issuer's subtree with a root, each read as it is
    /// now: see [`EraseAudit`].
    pub(super) async fn audit_erased_content(&self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, content: &mut ContentAudit<'_>) -> Result<EraseAudit> {
        let mut audit = EraseAudit::default();
        let (mut files, mut runs, mut held, mut bearing) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        let (mut replaced, mut leftover) = (BTreeSet::new(), BTreeSet::new());
        let tables = erased.tables();
        let plan = ErasePlan::over(&self.storage);
        let members = plan.members(erased.issuer).await?;
        let subtree: BTreeSet<Uuid> = members.iter().filter(|member| in_subtree(family, member)).map(|member| member.database).collect();
        let outside = plan.outside_reach(erased.issuer, &members, &subtree, &tables).await?;
        let mut sketches = BTreeSet::new();
        for member in members.iter().filter(|member| subtree.contains(&member.database)) {
            for catalog in plan.retained_catalogs(member).await? {
                for page in erased.sketch_pages(&catalog).await? {
                    if outside.contains(&page) || !sketches.insert(page.clone()) { continue; }
                    match self.storage.store().read_object(&page, ObjectRead::Whole).await {
                        Ok(_) => audit.sketch_pages += 1,
                        Err(rtdb_blob::error::Error::KeyPunctured { .. }) => {}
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
                        if !replaced.insert(key.clone()) || !content.charge() { continue; }
                        for object in self.replaced_by(erased.issuer, descriptor).await? {
                            if outside.contains(&object) || leftover.contains(&object) { continue; }
                            if !content.charge() { break; }
                            if self.opens(&object).await? { leftover.insert(object); }
                        }
                    }
                    for descriptor in catalog.tries(table).await?.descriptors() {
                        if content.data_file(table, &slug, descriptor).await? == Read::Holds {
                            files.extend(data_key(descriptor, &slug)?);
                        }
                        runs.extend(content.holding_runs(table, &slug, descriptor).await?);
                        held.extend(erased.held_artefacts(table, descriptor).await?);
                        if value_bearing(descriptor, self.storage.options().search_audit.as_ref()) {
                            bearing.insert((table.clone(), descriptor.trie_key().to_owned()));
                        }
                    }
                }
            }
        }
        audit.data_files = files.len();
        audit.search_runs = runs.len();
        audit.held_artefacts = held.len();
        audit.replaced_objects = leftover.len();
        audit.value_bearing_records = bearing.len();
        audit.unfinished = content.unfinished;
        Ok(audit)
    }

    /// What the metadata patches of `issuer`'s erases took out of the views of `file`, an original: walking every
    /// successor recorded on the first page of its metadata and of each metadata a patch put in its place, in any scope
    /// and read fresh, each metadata object such a patch replaced and each derived object in the catalog built over the
    /// replaced view before that erase.
    async fn replaced_by(&self, issuer: Uuid, file: &publication::File) -> Result<BTreeSet<ObjectKey>> {
        let mut replaced = BTreeSet::new();
        let mut pending: Vec<(ObjectKey, UnitSeal)> = sealed_object(file.metadata.as_ref())?.map(|(key, seal, _)| (key, seal)).into_iter().collect();
        let mut seen = BTreeSet::new();
        while let Some((metadata, seal)) = pending.pop() {
            if !seen.insert(metadata.clone()) { continue; }
            if seen.len() > SUCCESSOR_CHAIN * SUCCESSOR_CHAIN {
                return Err(corrupt(format!("{} links more than {} metadata successors", file.trie_key(), SUCCESSOR_CHAIN * SUCCESSOR_CHAIN)));
            }
            for successor in self.storage.units().keys().fresh_successors(&metadata, seal, 0).await? {
                let patch = read_metadata_patch(self.storage.store().as_ref(), &successor).await?;
                if let Some((by, position)) = condemned_by(&successor.patch) && by == issuer {
                    replaced.insert(metadata.clone());
                    for artefact in file.artefacts.iter().filter(|artefact| artefact.planned_before(*issuer.as_bytes(), position)) {
                        if let Some((object, _, _)) = sealed_object(artefact.object.as_ref())? {
                            replaced.insert(object);
                        }
                    }
                }
                pending.extend(sealed_object(patch.file.metadata.as_ref())?.map(|(key, seal, _)| (key, seal)));
            }
        }
        Ok(replaced)
    }

    /// Whether `object` opens to a reader, read from its first byte: a punctured object opens for none, and one that is
    /// absent refuses the audit rather than pass for punctured.
    async fn opens(&self, object: &ObjectKey) -> Result<bool> {
        match self.storage.store().read_object(object, ObjectRead::Range(0..1)).await {
            Ok(_) => Ok(true),
            Err(rtdb_blob::error::Error::KeyPunctured { .. }) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}

pub(super) async fn record_coverage(
    marking: &dyn ObjectStore, domain: &str, erased: &Erased<'_>, members: &[Member], reached: &BTreeSet<Uuid>,
) -> Result<()> {
    let progress = EraseProgressRecords::new(marking, domain);
    for member in members.iter().filter(|member| reached.contains(&member.database)) {
        progress.write(erased.issuer, erased.position, &EraseProgress::Covered { db: *member.database.as_bytes(), through: member.through }).await?;
    }
    Ok(())
}
