use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::proto::publication;
use rtdb_format::table_keys::TableSlug;
use rtdb_catalog::CatalogTrie;
use rtdb_catalog::NoSuccessors;
use rtdb_format::derived::OwnerView;
use rtdb_fold_core::erasure::ErasedSubjects;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::keyrings::PublicationKeys;
use rtdb_fold_persisted::catalog::TableTries;
use sha2::{Digest, Sha256};
use {rtdb_budget::memory::MemoryBudget, rtdb_value::{error::Result, id::TableRef}};
use uuid::Uuid;

use super::{
    SUCCESSOR_CHAIN, condemned_by, corrupt, data_key, data_object, sealed_object,
    content::FileContent,
    patch::{SectionKeys, read_metadata_patch},
    retractions::{Unseen, ViewVersions, section_objects},
    plan::{ErasePlan, Erased, Member, RootsRead, SourceCut, SourceCuts, in_subtree},
};
use crate::ErasureStorage;
use crate::progress::{EraseProgress, EraseProgressRecords};
#[cfg(any(test, feature = "test-support"))]
use super::plan::family;
use rtdb_erase_ledger::erase_ledger;

/// What the audit after an erase pass (IDEAL §6.2 "Audit") found still read by the issuer or a descendant. Each
/// retained root is walked as its database reads it, through its successors, and every file of an erased table it
/// reaches is read: the data pages its page index routes a subject to, and every document of each search run it
/// carries. Each original file only the subtree reads is read as stored too, page by page, so a page holding an erased
/// version that still opens fails the audit, and so does the metadata or a derived file of one the issuer's erases
/// patched. No file summary or locator is trusted to find what a file holds; a derived file the erase's footprint
/// reaches whose build was planned before the erase fails the audit while a database reads it, whatever it holds. The
/// erase counts as complete only once the audit passes.
///
/// A punctured page opens for nobody, so the audit takes it for clean and cannot tell a page that a reader outside the
/// subtree still needed. It proves nothing about databases that a version before 228de0ecb8 erased in.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseAudit {
    /// Data files read whose pages hold a version at or below `t_e` of an erased iid.
    pub data_files: usize,
    /// Derived files planned before this erase that remain in a reader's view or still open after the view hides them.
    pub held_artefacts: usize,
    /// Objects of an original whose metadata an erase of the issuer's replaced, which still open where no root outside
    /// the subtree reaches them: the file's metadata and derived files, built over the rows its patches erased.
    pub replaced_objects: usize,
    /// Sketch pages that still open and may hold an erased value, which no root outside the subtree names.
    pub sketch_pages: usize,
    /// Index sections a database of the subtree reads beside a file that still hold an entry or retraction naming an
    /// erased version, a version whose row holds no image in the same view, or one that no retained root shows.
    pub index_sections: usize,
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
        self.data_files > 0 || self.held_artefacts > 0 || self.replaced_objects > 0 || self.sketch_pages > 0
            || self.index_sections > 0 || self.value_bearing_records > 0
    }
}

/// The roots whose files a passed audit read, of each database. Only [`ErasureAudit::audit_erased_content`] makes one, and
/// only where it passed, so a list of roots that was read before the audit cannot be recorded as judged.
#[derive(Debug)]
pub(super) struct AuditedRoots(BTreeMap<Uuid, RootsRead>);

impl AuditedRoots {
    /// The roots of `owed`, roots of `database` that hold a decision, that the audit judged.
    pub(super) fn judged(&self, database: Uuid, owed: &BTreeSet<(u64, [u8; 32])>) -> BTreeSet<(u64, [u8; 32])> {
        let Some(read) = self.0.get(&database) else { return BTreeSet::new() };
        owed.iter().copied()
            .filter(|root| super::joins::audit_judged(read.opened.contains(root), root.0, read.newest)).collect()
    }

    /// The pending roots of `database` that the audit judged.
    pub(super) fn judged_pending(&self, database: Uuid) -> BTreeSet<(u64, [u8; 32])> {
        self.0.get(&database).map(|read| self.judged(database, &read.pending)).unwrap_or_default()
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
    pub(super) store: Arc<UnitStore>,
    pub(super) keys: &'a PublicationKeys,
    pub(super) domain: &'a str,
    pub(super) issuer: Uuid,
    pub(super) position: u64,
}

/// Passive: one erase's content-level reads over one pass, owned by the pass. An object it reads clean is recorded
/// through `record`, and objects are immutable, so a later pass of the same erase resumes past it.
pub(super) struct ContentAudit<'a> {
    subjects: &'a ErasedSubjects,
    closed_units: &'a [[u8; 32]],
    dependencies: super::plan::ReceiptDependencies,
    buffers: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    /// Each object read clean, by source view and role: by an earlier pass, or by this one.
    clean: BTreeSet<String>,
    /// Clean verdicts read since the last checkpoint.
    pending: BTreeSet<String>,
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

    fn settle(&mut self, name: String, holds: bool, pages: usize) -> Read {
        self.remaining = self.remaining.saturating_sub(pages.max(1));
        if holds {
            self.held.insert(name);
            return Read::Holds;
        }
        self.pending.insert(name);
        Read::Clean
    }

    /// Publishes one sealed batch for this phase's clean reads so the next pass can resume from them.
    pub(super) async fn checkpoint(&mut self) -> Result<()> {
        let Some(record) = &self.record else { return Ok(()) };
        if self.pending.is_empty() { return Ok(()) }
        let batch = EraseProgress::AuditedBatch { objects: std::mem::take(&mut self.pending) };
        EraseProgressRecords::new(record.store.as_ref(), record.domain)
            .write(record.issuer, record.position, &batch).await?;
        record.keys.publish().await?;
        if let EraseProgress::AuditedBatch { objects } = batch {
            self.clean.extend(objects);
        }
        Ok(())
    }

    /// Forgets what the pass read before its keyring swap, the pages it cached included: a page that held a subject
    /// then may be punctured now. What it read clean stays clean, since an object never changes.
    pub(super) fn after_swap(&mut self, storage: &ErasureStorage) {
        self.buffers = storage.unshared_buffers(storage.options().buffer_bytes);
        self.held.clear();
    }

    fn known(&self, name: &str) -> Option<Read> {
        if self.clean.contains(name) || self.pending.contains(name) { return Some(Read::Clean) }
        self.held.contains(name).then_some(Read::Holds)
    }

    /// Whether `object` still opens, read from its first byte. A punctured object opens for no reader again, so its verdict
    /// is kept like any clean read, and a later pass resumes past it. An object that is absent refuses the audit rather
    /// than pass for punctured.
    async fn opens(&mut self, store: &UnitStore, object: &ObjectKey) -> Result<Read> {
        let name = format!("punctured:{}", rtdb_value::ordered_hex::hex_bytes(&rtdb_store::sha256(object.as_str().as_bytes())));
        if let Some(known) = self.known(&name) { return Ok(known) }
        if !self.admit() { return Ok(Read::Unread) }
        match store.read_object(object, ObjectRead::Range(0..1)).await {
            Ok(_) => Ok(self.settle(name, true, 1)),
            Err(rtdb_blob::error::Error::KeyPunctured { .. }) => Ok(self.settle(name, false, 1)),
            Err(error) => Err(error.into()),
        }
    }

    /// Whether `file`'s data object holds a version at or below `t_e` of a subject of `table` on a page that still
    /// opens, read from the pages its page index routes a subject to, or from every page where its metadata no longer
    /// opens. A punctured page opens for no reader, so nothing on it is held. An `unnamed` file, one that
    /// [`super::plan::Visited::unnamed`] names, is searched by unit too, below the version that it says.
    pub(super) async fn data_file(
        &mut self, table: &TableRef, slug: &TableSlug, file: &publication::File, source: SourceCut, unnamed: Option<u64>,
    ) -> Result<Read> {
        let erased = source.subjects(self.subjects);
        let attached = self.dependencies.may_hold(table, file, self.closed_units)?;
        let held = attached || unnamed.is_some();
        // A bound can rise between two passes, so the record of a clean search names it.
        let bound = unnamed.filter(|below| !attached && *below != u64::MAX);
        if !held && erased.reach(table).is_none() { return Ok(Read::Clean) }
        let Some(key) = data_key(file)? else { return Ok(Read::Clean) };
        let name = source.audit_name(table, &key);
        let name = match bound {
            Some(below) => format!("held-below-{below}:{name}"),
            None if held => format!("held-attachment:{name}"),
            None => name,
        };
        if let Some(known) = self.known(&name) { return Ok(known) }
        if !self.admit() { return Ok(Read::Unread) }
        let trie = CatalogTrie::published(file)?;
        let content = FileContent::new(&self.buffers, &self.memory, slug, &trie, table);
        let held_pages = if held {
            let mut found = self.dependencies.held_versions(&content, table, self.closed_units, source).await?;
            if let Some(below) = bound { super::plan::keep_below(&mut found, below); }
            if !found.versions.is_empty() {
                return Ok(self.settle(name, true, found.pages));
            }
            found.pages
        } else { 0 };
        let found = content.audit(&erased).await?;
        Ok(self.settle(name, !found.holding.is_empty(), held_pages + found.read + found.sealed_off))
    }

    /// Whether an index section beside `file`, read through `store`, holds an entry or a retraction naming a version of a
    /// subject of `table` at or below `t_e`; each section read clean is recorded like a data object.
    pub(super) async fn index_sections(
        &mut self, store: &UnitStore, table: &TableRef, file: &publication::File, source: SourceCut, erased: &ErasedSubjects,
    ) -> Result<Read> {
        let routers = super::plan::retired_router_sections(self.subjects);
        if file.sections.iter().any(|held| super::plan::retired_router_section(held, &routers)) {
            return Ok(Read::Holds);
        }
        if erased.reach(table).is_none() { return Ok(Read::Clean) }
        let mut read = Read::Clean;
        for held in &file.sections {
            let Some((key, _, _)) = super::sealed_object(held.object.as_ref())? else { continue };
            let name = format!("section:{}", source.audit_name(table, &key));
            let found = match self.known(&name) {
                Some(known) => known,
                None if !self.admit() => Read::Unread,
                None => match store.read_object(&key, ObjectRead::Whole).await {
                    Ok(bytes) => {
                        let section = rtdb_index::section::Section::decode(&bytes)?;
                        let holds = section.entries().iter().any(|entry| {
                            erased.slot(table, rtdb_value::id::Iid(entry.version.iid), rtdb_value::timestamp::Timestamp(entry.version.system_from), entry.version.version, entry.version.ordinal).is_some()
                        });
                        self.settle(name, holds, 1)
                    }
                    Err(rtdb_blob::error::Error::KeyPunctured { .. }) => self.settle(name, false, 1),
                    Err(error) => return Err(error.into()),
                },
            };
            read = match (read, found) {
                (Read::Holds, _) | (_, Read::Holds) => Read::Holds,
                (Read::Unread, _) | (_, Read::Unread) => Read::Unread,
                _ => Read::Clean,
            };
        }
        Ok(read)
    }

    /// The files of this view of `table` beside which an index section still names a version whose row holds no image.
    ///
    /// It asks the rows as they are stored, and neither the ledger nor a unit: a version that only its unit named, or that a
    /// restore undid, has no other name once its row was emptied. The files read are those whose unit filter admits a closed
    /// unit. One that an older merge already dropped has no row left to ask, and [`Self::named_unseen`] asks for it. Each
    /// file is recorded clean with the exact sections that it was held against, so a view with another section is read again.
    pub(super) async fn named_without_image(
        &mut self, store: &UnitStore, table: &TableRef, slug: &TableSlug, tries: &TableTries, sources: &SourceCuts,
    ) -> Result<BTreeSet<String>> {
        if self.closed_units.is_empty() || tries.files().iter().all(|file| section_objects(&file.descriptor).next().is_none()) {
            return Ok(BTreeSet::new());
        }
        let sections = sections_digest(tries.files().iter().map(|file| file.descriptor.as_ref()))?;
        let mut emptied = ViewVersions::over(sources);
        let mut read = Vec::new();
        for file in tries.files() {
            if data_key(&file.descriptor)?.is_none() || !super::plan::may_hold_emptied(&file.descriptor, self.closed_units)? { continue; }
            let (source, trie) = (sources.bind(file.source_catalog)?, CatalogTrie::published(&file.descriptor)?);
            let name = format!("emptied:{}:{sections}", source.audit_name(table, &trie.metadata_key()));
            if self.known(&name) == Some(Read::Clean) { continue; }
            if !self.admit() { break; }
            let found = FileContent::new(&self.buffers, &self.memory, slug, &trie, table).emptied_versions().await?;
            self.remaining = self.remaining.saturating_sub(found.pages.max(1));
            emptied.add(source, Arc::new(found));
            read.push(name);
        }
        let mut naming = BTreeSet::new();
        for file in tries.files() {
            if emptied.beside(&[]).named_beside(store, &file.descriptor, sources.bind(file.source_catalog)?).await? {
                naming.insert(file.descriptor.trie_key().to_owned());
            }
        }
        if naming.is_empty() { self.pending.extend(read); }
        Ok(naming)
    }

    /// The files of this view of `table` beside which an index section names a version that no retained root shows. It needs
    /// no stored row, so it finds what is left of a row that a merge left out. A file is recorded clean with its sections and
    /// with what the roots show of it.
    pub(super) async fn named_unseen(
        &mut self, store: &UnitStore, table: &TableRef, tries: &TableTries, sources: &SourceCuts, unseen: &Unseen,
    ) -> Result<BTreeSet<String>> {
        let none = ViewVersions::over(sources);
        let mut naming = BTreeSet::new();
        for file in tries.files() {
            let shown = unseen.of(table, file.meta.object.name);
            if shown.is_empty() { continue; }
            let (source, trie) = (sources.bind(file.source_catalog)?, CatalogTrie::published(&file.descriptor)?);
            let mut roots = Sha256::new();
            for root in shown {
                roots.update(root.from.to_be_bytes());
                roots.update(root.to.to_be_bytes());
                roots.update(root.until.to_be_bytes());
            }
            let name = format!("unseen:{}:{}:{}", source.audit_name(table, &trie.metadata_key()),
                sections_digest(std::iter::once(file.descriptor.as_ref()))?, rtdb_value::ordered_hex::hex_bytes(&roots.finalize()));
            let read = match self.known(&name) {
                Some(known) => known,
                None if !self.admit() => break,
                None => {
                    let holds = none.beside(shown).named_beside(store, &file.descriptor, source).await?;
                    self.settle(name, holds, section_objects(&file.descriptor).count())
                }
            };
            if read == Read::Holds { naming.insert(file.descriptor.trie_key().to_owned()); }
        }
        Ok(naming)
    }

    /// Whether `file` was read whole and holds no version at or below `t_e` of a subject of `table`.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn file_clean(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<bool> {
        Ok(self.data_file(table, slug, file, SourceCut::same_line_fixture(self.subjects.version), None).await? == Read::Clean)
    }
}

/// One name for the exact index sections beside `files`.
fn sections_digest<'f>(files: impl Iterator<Item = &'f publication::File>) -> Result<String> {
    let mut sections = Sha256::new();
    for object in files.flat_map(section_objects) {
        let Some((key, _, _)) = super::sealed_object(Some(object))? else { continue };
        sections.update(rtdb_store::sha256(key.as_str().as_bytes()));
    }
    Ok(rtdb_value::ordered_hex::hex_bytes(&sections.finalize()))
}

/// Whether `file`'s catalog record carries bytes a value derives outside the sealed units an erase punctures: valid-time
/// bounds finer than `rtdb_format::catalog_time`'s grain. Derived records carry opaque receipts with no values (K-34).
fn value_bearing(file: &publication::File) -> bool {
    let temporal = file.summary.as_ref().and_then(|summary| summary.metadata.as_ref()).and_then(|metadata| metadata.temporal_metadata.as_ref());
    temporal.is_some_and(|temporal| !rtdb_format::catalog_time::is_coarsened(temporal, rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS))
}

pub struct ErasureAudit<'a> {
    storage: &'a ErasureStorage,
}

/// A retry must follow the metadata revisions that made these objects obsolete
/// before it can finish a puncture on a different ring.
#[derive(Default)]
pub(super) struct Replaced {
    pub(super) objects: BTreeSet<ObjectKey>,
    pub(super) publishers: BTreeSet<rtdb_keys::names::KeyringId>,
}

impl<'a> ErasureAudit<'a> {
    pub fn over(storage: &'a ErasureStorage) -> Self {
        Self { storage }
    }

    /// A content-level audit of the erase of `subjects` for one pass, past the objects `clean` names.
    pub(super) fn content_audit<'content>(
        &self, subjects: &'content ErasedSubjects, closed_units: &'content [[u8; 32]],
        clean: BTreeSet<String>, record: Option<AuditRecord<'content>>,
    ) -> ContentAudit<'content> {
        ContentAudit {
            subjects, closed_units, dependencies: super::plan::ReceiptDependencies::of(subjects), buffers: self.storage.unshared_buffers(self.storage.options().buffer_bytes), memory: Arc::clone(&self.storage.options().memory),
            clean, pending: BTreeSet::new(), held: BTreeSet::new(), record,
            remaining: self.storage.options().erase_audit_pages, unfinished: false,
        }
    }

    /// Whether `file` of `table` holds a version at or below `t_e` of a subject of `subjects`, read whatever its
    /// summary says.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn content_holds(&self, table: &TableRef, slug: &TableSlug, file: &publication::File, subjects: &ErasedSubjects) -> Result<bool> {
        let mut content = self.content_audit(subjects, &[], BTreeSet::new(), None);
        content.remaining = usize::MAX;
        Ok(content.data_file(table, slug, file, SourceCut::same_line_fixture(subjects.version), None).await? == Read::Holds)
    }

    /// Whether `file` of `table` was read whole within `budget` pages and holds no version at or below `t_e` of a
    /// subject of `subjects`: what leaves an original the locators reach unrewritten.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn content_file_clean(
        &self, table: &TableRef, slug: &TableSlug, file: &publication::File, subjects: &ErasedSubjects, budget: usize,
    ) -> Result<bool> {
        let mut content = self.content_audit(subjects, &[], BTreeSet::new(), None);
        content.remaining = budget;
        content.file_clean(table, slug, file).await
    }

    /// The audit of each erase in `issuer`'s ledger as the domain stands now, by ledger position, past what earlier
    /// passes read clean; it records nothing.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn audit_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseAudit>> {
        let domain = self.storage.domain_name();
        let plan = ErasePlan::over(&self.storage);
        let scope = plan.scope(issuer).await?;
        let members = plan.members(issuer, &scope).await?;
        let Some(own) = members.iter().find(|member| member.database == issuer) else { return Ok(BTreeMap::new()) };
        let lost = own.losses(self.storage.store().as_ref()).await?;
        let family = family(issuer, &lost);
        let mut audits = BTreeMap::new();
        let (positions, _) = self.storage.purge_positions(issuer).await?;
        for position in positions {
            let (entry, subjects) = erase_ledger::subjects(self.storage.store().as_ref(), domain, issuer, position).await?;
            let closed_units = entry.units.as_slice();
            let clean = EraseProgressRecords::new(self.storage.store().as_ref(), domain).audited(issuer, position).await?;
            let mut content = self.content_audit(&subjects, closed_units, clean, None);
            let erased = Erased { issuer, position, subjects: &subjects, closed_units };
            audits.insert(position, self.audit_erased_content(&erased, &family, &mut content).await?.0);
        }
        Ok(audits)
    }

    /// The audit after an erase pass, over every database of the issuer's subtree with a root, each read as it is
    /// now: see [`EraseAudit`]. Where it passed it names the roots that each of its readings opened.
    pub(super) async fn audit_erased_content(
        &self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, content: &mut ContentAudit<'_>,
    ) -> Result<(EraseAudit, Option<AuditedRoots>)> {
        let mut audit = EraseAudit::default();
        let (mut files, mut held, mut bearing) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        let (mut replaced, mut leftover, mut sectioned) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        let plan = ErasePlan::over(&self.storage);
        let scope = plan.scope(erased.issuer).await?;
        let members = plan.members(erased.issuer, &scope).await?;
        let sources = SourceCuts::read(self.storage.store().as_ref(), erased.issuer, &members).await?
            .ordering(&self.storage, erased.issuer, erased.position, &members, family)?;
        let subtree: BTreeSet<Uuid> = members.iter().filter(|member| in_subtree(family, member)).map(|member| member.database).collect();
        let reading: Vec<_> = members.iter().filter(|member| subtree.contains(&member.database)).collect();
        let super::plan::Visited { tables, unnamed, unseen } = erased.tables(&plan, &reading).await?;
        let routers = super::plan::retired_router_sections(erased.subjects);
        let scope = plan.outside_reach(erased.issuer, &members, &subtree, &tables).await?;
        let mut sketches = BTreeSet::new();
        for member in members.iter().filter(|member| subtree.contains(&member.database)) {
            let head = plan.newest_head(member)?;
            for catalog in plan.retained_catalogs(member).await? {
                for page in erased.sketch_pages(&catalog, head.as_ref()).await? {
                    if !scope.may_puncture(&page) || !sketches.insert(page.clone()) { continue; }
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
                    let originals = catalog.with_successors(Arc::new(NoSuccessors)).erasure_tries(table).await?;
                    let tries = catalog.erasure_tries(table).await?;
                    let followed: BTreeMap<_, _> = tries.files().iter().map(|file| (file.meta.object.name, &file.descriptor)).collect();
                    for file in originals.files() {
                        let descriptor = &file.descriptor;
                        if let Some(view) = followed.get(&file.meta.object.name) {
                            for (object, _) in erased.hidden_artefacts(table, descriptor, view)? {
                                if scope.may_puncture(&object) && !held.contains(&object)
                                    && content.opens(self.storage.store(), &object).await? == Read::Holds
                                {
                                    held.insert(object);
                                }
                            }
                        }
                        for held in descriptor.sections.iter().filter(|held| super::plan::retired_router_section(held, &routers)) {
                            let (object, _, _) = super::sealed_object(held.object.as_ref())?
                                .ok_or_else(|| corrupt("A retired router section has no sealed object"))?;
                            if !scope.may_puncture(&object) || leftover.contains(&object) { continue; }
                            if content.opens(self.storage.store(), &object).await? == Read::Holds { leftover.insert(object); }
                        }
                        let Some((key, _, _)) = data_object(descriptor, self.storage.incidents())? else { continue };
                        if scope.may_puncture(&key) {
                            let source = sources.bind(file.source_catalog)?;
                            if content.data_file(table, &slug, descriptor, source, unnamed.get(&file.meta.object.name).copied()).await? == Read::Holds {
                                files.insert(key.clone());
                            }
                        }
                        // The walk of the links is not charged: no pass can skip it, because a later erase adds links.
                        if !replaced.insert((key, file.meta.object.name)) { continue; }
                        for object in self.replaced_by(erased.issuer, descriptor).await?.objects {
                            if !scope.may_puncture(&object) || leftover.contains(&object) { continue; }
                            if content.opens(self.storage.store(), &object).await? == Read::Holds { leftover.insert(object); }
                        }
                    }
                    for file in tries.files() {
                        let descriptor = &file.descriptor;
                        let source = sources.bind(file.source_catalog)?;
                        if content.data_file(table, &slug, descriptor, source, unnamed.get(&file.meta.object.name).copied()).await? == Read::Holds {
                            files.extend(data_key(descriptor)?);
                        }
                        held.extend(erased.held_artefacts(table, descriptor).await?);
                        let subjects = source.subjects(erased.subjects);
                        if content.index_sections(self.storage.store().as_ref(), table, descriptor, source, &subjects).await? == Read::Holds {
                            sectioned.insert((table.clone(), descriptor.trie_key().to_owned()));
                        }
                        if value_bearing(descriptor) {
                            bearing.insert((table.clone(), descriptor.trie_key().to_owned()));
                        }
                    }
                    let naming = content.named_without_image(self.storage.store().as_ref(), table, &slug, &tries, &sources).await?;
                    sectioned.extend(naming.into_iter().map(|trie_key| (table.clone(), trie_key)));
                    let naming = content.named_unseen(self.storage.store().as_ref(), table, &tries, &sources, &unseen).await?;
                    sectioned.extend(naming.into_iter().map(|trie_key| (table.clone(), trie_key)));
                }
            }
        }
        audit.data_files = files.len();
        audit.held_artefacts = held.len();
        audit.index_sections = sectioned.len();
        audit.replaced_objects = leftover.len();
        audit.value_bearing_records = bearing.len();
        audit.unfinished = content.unfinished;
        // The search for readers outside the subtree opened catalogs too, and the audit read none of their files.
        let mut read = plan.into_readings();
        read.retain(|database, _| subtree.contains(database));
        let roots = audit.passed().then_some(AuditedRoots(read));
        Ok((audit, roots))
    }

    /// What the metadata patches of `issuer`'s erases took out of the views of `file`, an original: walking every
    /// successor recorded on the first page of its metadata and of each metadata a patch put in its place, in any scope
    /// and read from the key home's primary, each metadata object such a patch replaced and each derived object in the catalog built over the
    /// replaced [`OwnerView`] (X8''', X8'''').
    pub(super) async fn replaced_by(&self, issuer: Uuid, file: &publication::File) -> Result<Replaced> {
        let mut replaced = Replaced::default();
        let base_data = sealed_object(file.data.as_ref())?.map(|(key, _, _)| key);
        let Some((key, seal, _)) = sealed_object(file.metadata.as_ref())? else { return Ok(replaced) };
        let base_metadata = key.clone();
        let mut pending = vec![(key, seal, base_data, SectionKeys::of(file)?)];
        let mut seen = BTreeSet::new();
        while let Some((metadata, seal, data, sections)) = pending.pop() {
            if !seen.insert(metadata.clone()) { continue; }
            if seen.len() > SUCCESSOR_CHAIN * SUCCESSOR_CHAIN {
                return Err(corrupt(format!("{} links more than {} metadata successors", file.trie_key(), SUCCESSOR_CHAIN * SUCCESSOR_CHAIN)));
            }
            let replaced_view = if base_metadata == metadata {
                OwnerView::Stored
            } else {
                OwnerView::Patched { metadata_key: metadata.to_string() }
            };
            for successor in self.storage.units().keys().primary_keyring(&metadata, seal).await?.successors(0) {
                let patch = read_metadata_patch(self.storage.store().as_ref(), &successor).await?;
                let next = sealed_object(patch.file.data.as_ref())?.map(|(key, _, _)| key);
                let next_sections = SectionKeys::of(&patch.file)?;
                if let Some((by, _position)) = condemned_by(&successor.patch) && by == issuer {
                    replaced.publishers.insert(seal.ring());
                    replaced.objects.extend(sections.removed_by(&next_sections));
                    if next.is_some() {
                        replaced.objects.insert(data.clone().ok_or_else(|| corrupt("A Parquet successor has no prior data"))?);
                    }
                    replaced.objects.insert(metadata.clone());
                    if replaced_view == OwnerView::Stored {
                        for object in file.unit_set.iter().chain(file.index_backfills.iter().flat_map(publication::IndexBackfill::objects)) {
                            if let Some((key, _, _)) = sealed_object(Some(object))? { replaced.objects.insert(key); }
                        }
                    }
                    for artefact in file.artefacts.iter().filter(|artefact| artefact.metadata.as_ref().map_or(OwnerView::Stored, |record| record.typed_owner_view()) == replaced_view) {
                        if let Some((object, _, _)) = sealed_object(artefact.object.as_ref())? {
                            replaced.objects.insert(object);
                        }
                    }
                }
                pending.extend(sealed_object(patch.file.metadata.as_ref())?.map(|(key, seal, _)| (key, seal, next.or_else(|| data.clone()), next_sections)));
            }
        }
        Ok(replaced)
    }
}

pub(super) async fn record_coverage(
    marking: &UnitStore, domain: &str, erased: &Erased<'_>, members: &[Member], reached: &BTreeSet<Uuid>, retired: &BTreeMap<Uuid, u64>,
) -> Result<()> {
    let progress = EraseProgressRecords::new(marking, domain);
    // The disposal receipt discharges the departed member and supplies its own terminal log position.
    for (database, through) in retired {
        progress.write(erased.issuer, erased.position, &EraseProgress::Covered { db: *database.as_bytes(), through: *through }).await?;
        progress.write(erased.issuer, erased.position, &EraseProgress::Disposed { db: *database.as_bytes(), end: *through }).await?;
    }
    for member in members.iter().filter(|member| reached.contains(&member.database)) {
        progress.write(erased.issuer, erased.position, &EraseProgress::Covered { db: *member.database.as_bytes(), through: member.through.0 }).await?;
    }
    Ok(())
}
