#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod audit_w50_step;

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use rtdb_reclaim::PunctureScope;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::proto::publication;
use rtdb_format_keys::table_keys::TableSlug;
use rtdb_catalog::CatalogTrie;
use rtdb_catalog::NoSuccessors;
use rtdb_format_keys::derived::OwnerView;
use rtdb_fold_core::erasure::{ErasedSubjects, LineageErasures};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::cache::BufferPool;
use rtdb_keys::keyrings::PublicationKeys;
use rtdb_fold_persisted::{catalog::{BoundedCatalog, CatalogFile, TableTries}, history::DbHead, persisted::UnreadRow};
use sha2::{Digest, Sha256};
use {
    rtdb_budget::memory::MemoryBudget,
    rtdb_storage_encoding::coord::Cut as Basis,
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::id::TableRef,
    rtdb_reclaim::unit_evidence::{of_rows, settles},
};
use uuid::Uuid;

use super::{
    SUCCESSOR_CHAIN, condemned_by, corrupt, data_key, data_object, sealed_object,
    content::FileContent,
    patch::{SectionKeys, read_metadata_patch},
    retractions::{IndexedVersions, Unseen, ViewVersions, section_objects},
    plan::{ErasePlan, Erased, Member, RootsRead, SourceCut, SourceCuts, in_subtree},
    unseen::Shown,
};
use crate::ErasureStorage;
use crate::progress::{EraseProgress, EraseProgressRecords};
#[cfg(any(test, feature = "test-support"))]
use super::plan::family;
use super::searched_step;
use rtdb_erase_ledger::erase_ledger;
use unnamed_step::CarryingRow;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod content_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unnamed_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verdict;

pub(super) use content_step::{Read, require_lost_route};
use content_step::ReadRole;
pub use verdict::EraseAudit;
use verdict::Budget;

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
    /// Router retirement follows the erase's model subjects across every file of the pass.
    routers: BTreeSet<[u8; 32]>,
    buffers: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    /// Each object read clean, by source view and role: by an earlier pass, or by this one.
    clean: BTreeSet<String>,
    /// Clean verdicts read since the last checkpoint.
    pending: BTreeSet<String>,
    /// Each object this pass found holding a subject, so that it is read once.
    held: BTreeSet<String>,
    /// The table and the data file of each object with rows whose units cannot be read, and those rows.
    unread: BTreeMap<String, (TableRef, ObjectKey, BTreeSet<UnreadRow>)>,
    record: Option<AuditRecord<'a>>,
    budget: Budget,
    /// The newest root of the issuer, at or past the erase, whose files the search by unit was asked over. It counts only once
    /// the audit passed, which it does not while a file stayed unread.
    searched: Option<u64>,
}

impl<'a> ContentAudit<'a> {
    pub(super) fn searched(&self) -> Option<u64> { self.searched }

    /// The rows that keep the erase open because nobody can read their units, by table and data file.
    pub(super) fn unread(&self) -> BTreeMap<(&TableRef, &ObjectKey), BTreeSet<UnreadRow>> {
        let mut files = BTreeMap::<_, BTreeSet<UnreadRow>>::new();
        for (table, file, rows) in self.unread.values() { files.entry((table, file)).or_default().extend(rows); }
        files
    }

    /// Leaves the object `name` unread for `rows`, so that the audit does not pass and no later pass takes the object for clean.
    fn leave_unread(&mut self, name: String, table: &TableRef, file: ObjectKey, rows: BTreeSet<UnreadRow>, pages: usize) -> Read {
        self.budget.leave_unread(pages);
        self.unread.insert(name, (table.clone(), file, rows));
        Read::Unread
    }

    fn settle(&mut self, name: String, holds: bool, pages: usize) -> Read {
        self.budget.spend(pages);
        if holds { self.held.insert(name); } else { self.pending.insert(name); }
        content_step::verdict(holds)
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
        content_step::remembered(
            self.clean.contains(name) || self.pending.contains(name), self.unread.contains_key(name), self.held.contains(name),
        )
    }

    /// Whether `object` still opens, read from its first byte. A punctured object opens for no reader again, so its verdict
    /// is kept like any clean read, and a later pass resumes past it. An object that is absent refuses the audit rather
    /// than pass for punctured.
    async fn opens(&mut self, store: &UnitStore, object: &ObjectKey) -> Result<Read> {
        let name = format!("punctured:{}", rtdb_storage_encoding::ordered_hex::hex_bytes(&rtdb_store::sha256(object.as_str().as_bytes())));
        if let Some(answer) = self.before_read(&name) { return Ok(answer); }
        match store.read_object(object, ObjectRead::Range(0..1)).await {
            Ok(_) => Ok(self.settle(name, true, 1)),
            Err(rtdb_unit_contract::error::Error::KeyPunctured { .. }) => Ok(self.settle(name, false, 1)),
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
        let role = content_step::read_role(attached, unnamed);
        let held = content_step::searches_units(attached, unnamed);
        if content_step::out_of_reach(held, erased.reach(table).is_some()) { return Ok(Read::Clean) }
        let Some(key) = data_key(file)? else { return Ok(Read::Clean) };
        // A later pass may owe unread rows beyond the local erase order even for the same object and cut.
        let name = source.audit_name(table, &key);
        let name = Self::data_name(role, name);
        if let Some(answer) = self.before_read(&name) { return Ok(answer); }
        let (holds, unread, pages) = self.read_data(table, slug, file, source, role, &erased).await?;
        Ok(self.finish_rows(name, table, key, holds, unread, pages))
    }

    fn before_read(&mut self, name: &str) -> Option<Read> {
        if let Some(known) = self.known(name) { return Some(known); }
        if !self.budget.admit() { return Some(Read::Unread); }
        None
    }

    fn finish_rows(
        &mut self, name: String, table: &TableRef, key: ObjectKey, holds: bool, unread: BTreeSet<UnreadRow>, pages: usize,
    ) -> Read {
        if content_step::leave_open(holds, settles(of_rows(unread.len()))) {
            return self.leave_unread(name, table, key, unread, pages);
        }
        self.settle(name, holds, pages)
    }

    fn data_name(role: ReadRole, name: String) -> String {
        match role {
            ReadRole::Below(below) => format!("held-below-{below}:{name}"),
            ReadRole::Attachment => format!("held-attachment:{name}"),
            ReadRole::Whole => format!("held-whole:{name}"),
            ReadRole::Subjects => name,
        }
    }

    async fn read_data(
        &self, table: &TableRef, slug: &TableSlug, file: &publication::File, source: SourceCut, role: ReadRole, erased: &ErasedSubjects,
    ) -> Result<(bool, BTreeSet<UnreadRow>, usize)> {
        let trie = CatalogTrie::published(file)?;
        let content = FileContent::new(&self.buffers, &self.memory, slug, &trie, table);
        let mut unread = BTreeSet::new();
        let held_pages = if !matches!(role, ReadRole::Subjects) {
            let found = self.held_in_view(&content, table, source, role).await?;
            if !found.versions.is_empty() {
                return Ok((true, unread, found.pages));
            }
            // The rows of a file that is searched whole can be of a history that a restore undid, which has an order of its own.
            unread = Self::owed_rows(found.unread, role, source, table, erased);
            found.pages
        } else { 0 };
        let found = content.audit(erased).await?;
        let (holds, pages) = (!found.holding.is_empty(), held_pages + found.read + found.sealed_off);
        Ok((holds, unread, pages))
    }

    async fn held_in_view(
        &self, content: &FileContent<'_>, table: &TableRef, source: SourceCut, role: ReadRole,
    ) -> Result<rtdb_fold_persisted::persisted::HeldVersions> {
        let mut found = self.dependencies.held_versions(content, table, self.closed_units, source).await?;
        if let ReadRole::Below(below) = role { super::plan::keep_below(&mut found, below); }
        Ok(found)
    }

    fn owed_rows(
        mut unread: BTreeSet<UnreadRow>, role: ReadRole, source: SourceCut, table: &TableRef, erased: &ErasedSubjects,
    ) -> BTreeSet<UnreadRow> {
        let whole = matches!(role, ReadRole::Whole);
        unread.retain(|row| content_step::owes_reading(whole, source.precedes_erase(&row.version),
            erased.slot(table, row.iid, row.version.time, row.version.version, row.version.ordinal).is_some()));
        unread
    }

    /// Whether `file`, as the root of `head` reads it, holds a row of a closed unit that no entry of `ledgers` names. The
    /// decision of the erase finds rows through the unit index alone, and this reads the rows themselves. A verdict holds for
    /// one cap of the file, and it stays true, since a ledger only grows.
    async fn unnamed_rows(
        &mut self, table: &TableRef, slug: &TableSlug, file: &CatalogFile, source: SourceCut, head: &DbHead, ledgers: &mut ReadLedgers<'_>,
    ) -> Result<Read> {
        let Some(key) = data_key(&file.descriptor)? else { return Ok(Read::Clean) };
        let cap = head.inherited_file_cap(table, file.capped_at);
        let shown = cap.map_or_else(String::new, |cap| {
            format!("{}-{}-{}:", cap.position, cap.system_time.0, content_step::shown_through(cap.valid_time.map(|last| last.0)))
        });
        let name = format!("unnamed:{shown}{}", source.audit_name(table, &key));
        if let Some(answer) = self.before_read(&name) { return Ok(answer); }
        let trie = CatalogTrie::published(&file.descriptor)?;
        let found = FileContent::new(&self.buffers, &self.memory, slug, &trie, table).shown_versions(self.closed_units, cap).await?;
        let pages = found.pages;
        let (missed, unread) = Self::missed_rows(table, source, head, ledgers, found).await?;
        Ok(self.finish_rows(name, table, key, missed, unread, pages))
    }

    async fn missed_rows(
        table: &TableRef, source: SourceCut, head: &DbHead, ledgers: &mut ReadLedgers<'_>, found: rtdb_fold_persisted::persisted::HeldVersions,
    ) -> Result<(bool, BTreeSet<UnreadRow>)> {
        let (mut missed, mut unread) = (false, found.unread);
        if content_step::needs_ledger(found.versions.len(), unread.len()) {
            let named = head.source_erasures(ledgers.read().await?);
            let carrying = |iid, mark: &rtdb_fold_core::erasure::EraseMark| CarryingRow {
                version: mark.version,
                shared_through: source.shared_through(),
                named: named.erases(table, iid, mark.time, mark.version, mark.ordinal),
            };
            let rows: Vec<_> = found.versions.iter().flat_map(|(iid, marks)| marks.iter().map(|mark| carrying(*iid, mark))).collect();
            missed = unnamed_step::any_missed(&rows);
            // A row whose units cannot be read counts only where it would be missed if it carried a closed unit.
            unread.retain(|row| source.precedes_erase(&row.version) && unnamed_step::any_missed(&[carrying(row.iid, &row.version)]));
        }
        Ok((missed, unread))
    }

    /// Whether an index section beside `file`, read through `store`, holds an entry or a retraction naming a version of a
    /// subject of `table` at or below `t_e`; each section read clean is recorded like a data object.
    pub(super) async fn index_sections(
        &mut self, store: &UnitStore, table: &TableRef, file: &publication::File, source: SourceCut, erased: &ErasedSubjects,
    ) -> Result<Read> {
        if super::plan::routes_retired(file, &self.routers) {
            return Ok(Read::Holds);
        }
        if !crate::footprint::names_table(table, erased) { return Ok(Read::Clean) }
        self.read_sections(store, table, file, source, erased).await
    }

    async fn read_sections(
        &mut self, store: &UnitStore, table: &TableRef, file: &publication::File, source: SourceCut, erased: &ErasedSubjects,
    ) -> Result<Read> {
        let mut read = Read::Clean;
        for held in &file.sections {
            let Some((key, _, _)) = super::sealed_object(held.object.as_ref())? else { continue };
            read = content_step::joined(read, self.index_section(store, table, key, source, erased).await?);
        }
        Ok(read)
    }

    async fn index_section(
        &mut self, store: &UnitStore, table: &TableRef, key: ObjectKey, source: SourceCut, erased: &ErasedSubjects,
    ) -> Result<Read> {
        let name = format!("section:{}", source.audit_name(table, &key));
        if let Some(answer) = self.before_read(&name) { return Ok(answer); }
        let holds = match store.read_object(&key, ObjectRead::Whole).await {
            Ok(bytes) => names_subject(&rtdb_index::section::Section::decode(&bytes)?, table, erased),
            Err(rtdb_unit_contract::error::Error::KeyPunctured { .. }) => false,
            Err(error) => return Err(error.into()),
        };
        Ok(self.settle(name, holds, 1))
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
        let sections = tries.files().iter().any(|file| section_objects(&file.descriptor).next().is_some());
        if !audit_w50_step::check_emptied(self.closed_units.len(), sections) {
            return Ok(BTreeSet::new());
        }
        let (mut emptied, read) = self.emptied_versions(table, slug, tries, sources).await?;
        let emptied = emptied.indexed(&self.memory)?;
        let naming = Self::naming_sections(store, tries, sources, &emptied).await?;
        if naming.is_empty() { self.pending.extend(read); }
        Ok(naming)
    }

    async fn naming_sections(
        store: &UnitStore, tries: &TableTries, sources: &SourceCuts, emptied: &IndexedVersions<'_>,
    ) -> Result<BTreeSet<String>> {
        let mut naming = BTreeSet::new();
        for file in tries.files() {
            if emptied.beside(&[]).named_beside(store, &file.descriptor, sources.bind(file.source_catalog)?).await? {
                naming.insert(file.descriptor.trie_key().to_owned());
            }
        }
        Ok(naming)
    }

    /// The versions without an image in the files of this view that the budget admits, and the names of the readings.
    async fn emptied_versions<'s>(
        &mut self, table: &TableRef, slug: &TableSlug, tries: &TableTries, sources: &'s SourceCuts,
    ) -> Result<(ViewVersions<'s>, Vec<String>)> {
        let sections = sections_digest(tries.files().iter().map(|file| file.descriptor.as_ref()))?;
        let mut emptied = ViewVersions::over(sources);
        let mut read = Vec::new();
        for file in tries.files() {
            let Some((source, trie, name)) = self.emptied_candidate(file, table, sources, &sections)? else { continue };
            if !self.budget.admit() { break; }
            let found = FileContent::new(&self.buffers, &self.memory, slug, &trie, table).emptied_versions().await?;
            self.budget.spend(found.pages);
            emptied.add(source, Arc::new(found));
            read.push(name);
        }
        Ok((emptied, read))
    }

    fn emptied_candidate(
        &self, file: &CatalogFile, table: &TableRef, sources: &SourceCuts, sections: &str,
    ) -> Result<Option<(SourceCut, CatalogTrie, String)>> {
        if data_key(&file.descriptor)?.is_none() || !super::plan::may_hold_emptied(&file.descriptor, self.closed_units)? { return Ok(None); }
        let (source, trie) = (sources.bind(file.source_catalog)?, CatalogTrie::published(&file.descriptor)?);
        let name = format!("emptied:{}:{sections}", source.audit_name(table, &trie.metadata_key()));
        if self.known(&name) == Some(Read::Clean) { return Ok(None); }
        Ok(Some((source, trie, name)))
    }

    /// The files of this view of `table` beside which an index section names a version that no retained root shows. It needs
    /// no stored row, so it finds what is left of a row that a merge left out. A file is recorded clean with its sections and
    /// with what the roots show of it.
    pub(super) async fn named_unseen(
        &mut self, store: &UnitStore, table: &TableRef, tries: &TableTries, sources: &SourceCuts, unseen: &Unseen,
    ) -> Result<BTreeSet<String>> {
        let mut none = ViewVersions::over(sources);
        let none = none.indexed(&self.memory)?;
        let mut naming = BTreeSet::new();
        let visible = tries.files().iter().map(|file| (file, unseen.of(table, file.meta.object.name)));
        for (file, shown) in visible.filter(|(_, shown)| !shown.is_empty()) {
            let Some(read) = self.unseen_sections(store, &none, shown, file, table, sources).await? else { break };
            if read == Read::Holds { naming.insert(file.descriptor.trie_key().to_owned()); }
        }
        Ok(naming)
    }

    fn unseen_name(
        file: &CatalogFile, table: &TableRef, shown: &[Shown], sources: &SourceCuts,
    ) -> Result<(SourceCut, String)> {
        let (source, trie) = (sources.bind(file.source_catalog)?, CatalogTrie::published(&file.descriptor)?);
        let name = format!("unseen:{}:{}:{}", source.audit_name(table, &trie.metadata_key()),
            sections_digest(std::iter::once(file.descriptor.as_ref()))?, roots_digest(shown));
        Ok((source, name))
    }

    async fn unseen_sections(
        &mut self, store: &UnitStore, none: &IndexedVersions<'_>, shown: &[Shown], file: &CatalogFile, table: &TableRef, sources: &SourceCuts,
    ) -> Result<Option<Read>> {
        let (source, name) = Self::unseen_name(file, table, shown, sources)?;
        let file = &file.descriptor;
        let read = match self.known(&name) {
            Some(known) => known,
            None if !self.budget.admit() => return Ok(None),
            None => {
                let holds = none.beside(shown).named_beside(store, file, source).await?;
                self.settle(name, holds, section_objects(file).count())
            }
        };
        Ok(Some(read))
    }

    /// Whether `file` was read whole and holds no version at or below `t_e` of a subject of `table`.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn file_clean(&mut self, table: &TableRef, slug: &TableSlug, file: &publication::File) -> Result<bool> {
        Ok(self.data_file(table, slug, file, SourceCut::same_line_fixture(self.subjects.version), None).await? == Read::Clean)
    }
}

/// Whether `section` holds an entry or a retraction of a version that `erased` names.
fn names_subject(section: &rtdb_index::section::Section, table: &TableRef, erased: &ErasedSubjects) -> bool {
    section.entries().iter().any(|entry| {
        erased.slot(table, rtdb_storage_encoding::id::Iid(entry.version.iid), rtdb_value::timestamp::Timestamp(entry.version.system_from), entry.version.version, entry.version.ordinal).is_some()
    })
}

/// One name for what the retained roots show of a file.
fn roots_digest(shown: &[Shown]) -> String {
    let mut roots = Sha256::new();
    for root in shown {
        roots.update(root.from.to_be_bytes());
        roots.update(root.to.to_be_bytes());
        roots.update(root.until.to_be_bytes());
    }
    rtdb_storage_encoding::ordered_hex::hex_bytes(&roots.finalize())
}

/// One name for the exact index sections beside `files`.
fn sections_digest<'f>(files: impl Iterator<Item = &'f publication::File>) -> Result<String> {
    let mut sections = Sha256::new();
    for object in files.flat_map(section_objects) {
        let Some((key, _, _)) = super::sealed_object(Some(object))? else { continue };
        sections.update(rtdb_store::sha256(key.as_str().as_bytes()));
    }
    Ok(rtdb_storage_encoding::ordered_hex::hex_bytes(&sections.finalize()))
}

/// Whether `file`'s catalog record carries bytes a value derives outside the sealed units an erase punctures: valid-time
/// bounds finer than `rtdb_format::catalog_time`'s grain. Derived records carry opaque receipts with no values (K-34).
fn value_bearing(file: &publication::File) -> bool {
    let temporal = file.summary.as_ref().and_then(|summary| summary.metadata.as_ref()).and_then(|metadata| metadata.temporal_metadata.as_ref());
    content_step::bears_value(temporal.map(|temporal| {
        rtdb_format::catalog_time::is_coarsened(temporal, rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)
    }))
}

/// The ledgers of the issuer and of every database that it descends from, read whole when a first row asks for them.
struct ReadLedgers<'a> {
    storage: &'a ErasureStorage,
    chain: Vec<Uuid>,
    masks: Option<LineageErasures>,
}

impl ReadLedgers<'_> {
    async fn read(&mut self) -> Result<&LineageErasures> {
        let masks = match self.masks.take() {
            Some(masks) => masks,
            None => {
                let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
                let mark = erase_ledger::mark(store, domain, self.storage.masking_marks(), &self.chain).await?;
                erase_ledger::chain_erasures(store, domain, &self.chain, &mark).await?
            }
        };
        Ok(self.masks.insert(masks))
    }
}

struct AuditSearch {
    sources: SourceCuts,
    visited: super::plan::Visited,
    routers: BTreeSet<[u8; 32]>,
    scope: PunctureScope,
}

#[derive(Default)]
struct AuditFindings {
    files: BTreeSet<ObjectKey>,
    held: BTreeSet<ObjectKey>,
    bearing: BTreeSet<(TableRef, String)>,
    replaced: BTreeSet<(ObjectKey, rtdb_storage_encoding::object::ObjectName)>,
    leftover: BTreeSet<ObjectKey>,
    sectioned: BTreeSet<(TableRef, String)>,
    sketches: BTreeSet<ObjectKey>,
    unnamed_files: BTreeSet<(TableRef, String)>,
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

impl AuditFindings {
    fn summarize(self, audit: &mut EraseAudit) {
        let AuditFindings { files, held, sectioned, leftover, bearing, unnamed_files, .. } = self;
        audit.data_files = files.len();
        audit.held_artefacts = held.len();
        audit.index_sections = sectioned.len();
        audit.replaced_objects = leftover.len();
        audit.value_bearing_records = bearing.len();
        audit.unnamed_files = unnamed_files.len();
    }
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
            subjects, closed_units, dependencies: super::plan::ReceiptDependencies::of(subjects),
            routers: super::plan::retired_router_sections(subjects),
            buffers: self.storage.unshared_buffers(self.storage.options().buffer_bytes), memory: Arc::clone(&self.storage.options().memory),
            clean, pending: BTreeSet::new(), held: BTreeSet::new(), unread: BTreeMap::new(), record,
            budget: Budget::of(self.storage.options().erase_audit_pages), searched: None,
        }
    }

    /// Whether `file` of `table` holds a version at or below `t_e` of a subject of `subjects`, read whatever its
    /// summary says.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn content_holds(&self, table: &TableRef, slug: &TableSlug, file: &publication::File, subjects: &ErasedSubjects) -> Result<bool> {
        let mut content = self.content_audit(subjects, &[], BTreeSet::new(), None);
        content.budget = Budget::of(usize::MAX);
        Ok(content.data_file(table, slug, file, SourceCut::same_line_fixture(subjects.version), None).await? == Read::Holds)
    }

    /// Whether `file` of `table` was read whole within `budget` pages and holds no version at or below `t_e` of a
    /// subject of `subjects`: what leaves an original the locators reach unrewritten.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn content_file_clean(
        &self, table: &TableRef, slug: &TableSlug, file: &publication::File, subjects: &ErasedSubjects, budget: usize,
    ) -> Result<bool> {
        let mut content = self.content_audit(subjects, &[], BTreeSet::new(), None);
        content.budget = Budget::of(budget);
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
            let erased = Erased { issuer, position, subjects: &subjects, closed_units, rows_owed: entry.rows_owed, leaves_postings: false };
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
        let mut findings = AuditFindings::default();
        let plan = ErasePlan::over(&self.storage);
        let scope = plan.scope(erased.issuer).await?;
        let members = plan.members(erased.issuer, &scope).await?;
        let (search, reading, subtree) = self.audit_search(erased, &plan, &members, family).await?;
        self.audit_catalogs(erased, &plan, &members, reading, &search, content, &mut findings, &mut audit).await?;
        findings.summarize(&mut audit);
        let audit = content.budget.conclude(audit);
        // The search for readers outside the subtree opened catalogs too, and the audit read none of their files.
        let mut read = plan.into_readings();
        read.retain(|database, _| subtree.contains(database));
        let roots = audit.passed().then_some(AuditedRoots(read));
        Ok((audit, roots))
    }

    async fn audit_search<'m>(
        &self, erased: &Erased<'_>, plan: &ErasePlan<'_>, members: &'m [Member], family: &BTreeSet<Uuid>,
    ) -> Result<(AuditSearch, Vec<&'m Member>, BTreeSet<Uuid>)> {
        let sources = SourceCuts::read(self.storage.store().as_ref(), erased.issuer, members).await?
            .ordering(&self.storage, erased.issuer, erased.position, members, family)?;
        let subtree: BTreeSet<Uuid> = members.iter().filter(|member| in_subtree(family, member)).map(|member| member.database).collect();
        let reading: Vec<_> = members.iter().filter(|member| subtree.contains(&member.database)).collect();
        let visited = erased.tables(plan, &reading).await?;
        let routers = super::plan::retired_router_sections(erased.subjects);
        let scope = plan.outside_reach(erased.issuer, members, &subtree, &visited.tables).await?;
        let search = AuditSearch { sources, visited, routers, scope };
        Ok((search, reading, subtree))
    }

    fn issuer_ledgers(&self, erased: &Erased<'_>, members: &[Member]) -> ReadLedgers<'_> {
        let ancestors = members.iter().filter(|member| member.database == erased.issuer).flat_map(|own| own.chain.iter().copied())
            .filter(|ancestor| *ancestor != erased.issuer);
        let chain = std::iter::once(erased.issuer).chain(ancestors).collect();
        ReadLedgers { storage: self.storage, chain, masks: None }
    }

    async fn audit_catalogs(
        &self, erased: &Erased<'_>, plan: &ErasePlan<'_>, members: &[Member], reading: Vec<&Member>, search: &AuditSearch,
        content: &mut ContentAudit<'_>, findings: &mut AuditFindings, audit: &mut EraseAudit,
    ) -> Result<()> {
        let mut ledgers = self.issuer_ledgers(erased, members);
        for member in reading {
            let head = plan.newest_head(member)?;
            for catalog in plan.retained_catalogs(member).await? {
                self.audit_sketches(erased, &catalog, head.as_ref(), &search.scope, &mut findings.sketches, audit).await?;
                self.audit_catalog_files(erased, member, &catalog, search, content, findings, &mut ledgers).await?;
            }
        }
        Ok(())
    }

    async fn audit_catalog_files(
        &self, erased: &Erased<'_>, member: &Member, catalog: &BoundedCatalog, search: &AuditSearch,
        content: &mut ContentAudit<'_>, findings: &mut AuditFindings, ledgers: &mut ReadLedgers<'_>,
    ) -> Result<()> {
        if member.database == erased.issuer {
            findings.unnamed_files.extend(self.unnamed_files(erased, catalog, &search.sources, content, ledgers).await?);
        }
        for table in &search.visited.tables {
            self.audit_table(erased, catalog, table, search, content, findings).await?;
        }
        Ok(())
    }

    async fn audit_sketches(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, head: Option<&DbHead>, scope: &PunctureScope,
        sketches: &mut BTreeSet<ObjectKey>, audit: &mut EraseAudit,
    ) -> Result<()> {
        for page in erased.sketch_pages(catalog, head).await? {
            if !audit_w50_step::read_sketch(scope.may_puncture(&page), sketches.contains(&page)) { continue; }
            sketches.insert(page.clone());
            self.read_sketch_page(&page, audit).await?;
        }
        Ok(())
    }

    async fn read_sketch_page(&self, page: &ObjectKey, audit: &mut EraseAudit) -> Result<()> {
        match self.storage.store().read_object(page, ObjectRead::Whole).await {
            Ok(_) => audit.sketch_pages += 1,
            Err(rtdb_unit_contract::error::Error::KeyPunctured { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    async fn audit_table(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, table: &TableRef, search: &AuditSearch,
        content: &mut ContentAudit<'_>, findings: &mut AuditFindings,
    ) -> Result<()> {
        let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { return Ok(()) };
        // An original only the subtree reads is read as it is stored, past its successors: a page of it
        // holding an erased version must no longer open.
        let originals = catalog.with_successors(Arc::new(NoSuccessors)).erasure_tries(table).await?;
        let tries = catalog.erasure_tries(table).await?;
        let followed: BTreeMap<_, _> = tries.files().iter().map(|file| (file.meta.object.name, file.descriptor.as_ref())).collect();
        for file in originals.files() {
            let descriptor = &file.descriptor;
            let view = followed.get(&file.meta.object.name).copied();
            self.audit_hidden(erased, table, descriptor, view, search, content, findings).await?;
            self.audit_original(erased, table, &slug, file, search, content, findings).await?;
        }
        self.audit_views(erased, table, &slug, &tries, search, content, findings).await
    }

    async fn audit_hidden(
        &self, erased: &Erased<'_>, table: &TableRef, descriptor: &publication::File, view: Option<&publication::File>,
        search: &AuditSearch, content: &mut ContentAudit<'_>, findings: &mut AuditFindings,
    ) -> Result<()> {
        let AuditSearch { scope, routers, .. } = search;
        let AuditFindings { held, leftover, .. } = findings;
        if let Some(view) = view {
            for (object, _) in erased.hidden_artefacts(table, descriptor, view)? {
                self.check_object(object, scope, content, held).await?;
            }
        }
        self.audit_routers(descriptor, routers, scope, content, leftover).await
    }

    async fn check_object(
        &self, object: ObjectKey, scope: &PunctureScope, content: &mut ContentAudit<'_>, held: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        if content_step::needs_open(scope.may_puncture(&object), held.contains(&object))
            && content.opens(self.storage.store(), &object).await? == Read::Holds
        {
            held.insert(object);
        }
        Ok(())
    }

    async fn audit_routers(
        &self, descriptor: &publication::File, routers: &BTreeSet<[u8; 32]>, scope: &PunctureScope,
        content: &mut ContentAudit<'_>, leftover: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        if routers.is_empty() { return Ok(()); }
        for held in descriptor.sections.iter().filter(|held| super::plan::retired_router_section(held, routers)) {
            let (object, _, _) = super::sealed_object(held.object.as_ref())?
                .ok_or_else(|| corrupt("A retired router section has no sealed object"))?;
            if !content_step::needs_open(scope.may_puncture(&object), leftover.contains(&object)) { continue; }
            if content.opens(self.storage.store(), &object).await? == Read::Holds { leftover.insert(object); }
        }
        Ok(())
    }

    async fn audit_original(
        &self, erased: &Erased<'_>, table: &TableRef, slug: &TableSlug, file: &CatalogFile, search: &AuditSearch,
        content: &mut ContentAudit<'_>, findings: &mut AuditFindings,
    ) -> Result<()> {
        let scope = &search.scope;
        let AuditFindings { files, replaced, leftover, .. } = findings;
        let descriptor = &file.descriptor;
        let Some((key, _, _)) = data_object(descriptor, self.storage.incidents())? else { return Ok(()) };
        if scope.may_puncture(&key) {
            Self::audit_base(table, slug, file, search, content, files, &key).await?;
        }
        // The walk of the links is not charged: no pass can skip it, because a later erase adds links.
        if !replaced.insert((key, file.meta.object.name)) { return Ok(()); }
        self.audit_replaced(erased.issuer, descriptor, scope, content, leftover).await
    }

    async fn audit_base(
        table: &TableRef, slug: &TableSlug, file: &CatalogFile, search: &AuditSearch, content: &mut ContentAudit<'_>,
        files: &mut BTreeSet<ObjectKey>, key: &ObjectKey,
    ) -> Result<()> {
        let source = search.sources.bind(file.source_catalog)?;
        let unnamed = search.visited.unnamed.get(&file.meta.object.name).copied();
        if content.data_file(table, slug, &file.descriptor, source, unnamed).await? == Read::Holds {
            files.insert(key.clone());
        }
        Ok(())
    }

    async fn audit_replaced(
        &self, issuer: Uuid, descriptor: &publication::File, scope: &PunctureScope,
        content: &mut ContentAudit<'_>, leftover: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        for object in self.replaced_by(issuer, descriptor).await?.objects {
            self.check_object(object, scope, content, leftover).await?;
        }
        Ok(())
    }

    async fn audit_views(
        &self, erased: &Erased<'_>, table: &TableRef, slug: &TableSlug, tries: &TableTries, search: &AuditSearch,
        content: &mut ContentAudit<'_>, findings: &mut AuditFindings,
    ) -> Result<()> {
        for file in tries.files() {
            self.audit_view(erased, table, slug, file, search, content, findings).await?;
        }
        let sources = &search.sources;
        let unseen = &search.visited.unseen;
        let sectioned = &mut findings.sectioned;
        let naming = content.named_without_image(self.storage.store().as_ref(), table, slug, tries, sources).await?;
        sectioned.extend(naming.into_iter().map(|trie_key| (table.clone(), trie_key)));
        let naming = content.named_unseen(self.storage.store().as_ref(), table, tries, sources, unseen).await?;
        sectioned.extend(naming.into_iter().map(|trie_key| (table.clone(), trie_key)));
        Ok(())
    }

    async fn audit_view(
        &self, erased: &Erased<'_>, table: &TableRef, slug: &TableSlug, file: &CatalogFile, search: &AuditSearch,
        content: &mut ContentAudit<'_>, findings: &mut AuditFindings,
    ) -> Result<()> {
        let sources = &search.sources;
        let unnamed = &search.visited.unnamed;
        let AuditFindings { files, held, sectioned, bearing, .. } = findings;
        let descriptor = &file.descriptor;
        let source = sources.bind(file.source_catalog)?;
        if content.data_file(table, slug, descriptor, source, unnamed.get(&file.meta.object.name).copied()).await? == Read::Holds {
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
        Ok(())
    }

    /// The files of `catalog`, a root that the issuer retains, that hold a row of a closed unit which no ledger entry
    /// names ([`ContentAudit::unnamed_rows`]). A descendant answers for the rows of its own history with the entry that
    /// resolves the erase there, which closes the same units and has an audit of its own.
    ///
    /// A root from before the erase is left out, and so is one of another database, which an open fork pins: that one does
    /// not say what the issuer shows of its files.
    async fn unnamed_files(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, sources: &SourceCuts, content: &mut ContentAudit<'_>,
        ledgers: &mut ReadLedgers<'_>,
    ) -> Result<BTreeSet<(TableRef, String)>> {
        if !searched_step::answers_for_rows(erased.closed_units.len(), erased.rows_owed) { return Ok(BTreeSet::new()); }
        let head = self.storage.open_head(catalog)?
            .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "A root records no fold metadata"))?;
        let basis = head.head().basis;
        if basis.database_id() != erased.issuer.into_bytes() || !searched_step::is_asked(basis.version().0, erased.position) {
            return Ok(BTreeSet::new());
        }
        let missed = self.unnamed_in(erased, catalog, &head, sources, content, ledgers).await?;
        content.searched = searched_step::read_through(content.searched, basis.version().0, erased.position);
        Ok(missed)
    }

    /// The files of `catalog`, a root with `head` whose history holds the erase, that hold a row of a closed unit which no
    /// entry of `ledgers` names.
    async fn unnamed_in(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, head: &DbHead, sources: &SourceCuts, content: &mut ContentAudit<'_>,
        ledgers: &mut ReadLedgers<'_>,
    ) -> Result<BTreeSet<(TableRef, String)>> {
        let mut missed = BTreeSet::new();
        for entry in catalog.table_catalog().entries() {
            let table = &entry.table;
            let posted = rtdb_bounds::client_write::posts_units(table);
            let attached = super::plan::searched_by_attachment(table);
            if !unnamed_step::is_read(posted, attached, true) { continue; }
            self.unnamed_table(erased, catalog, table, &entry.slug, (posted, attached), head, sources, content, ledgers, &mut missed).await?;
        }
        Ok(missed)
    }

    async fn unnamed_table(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, table: &TableRef, slug: &TableSlug, (posted, attached): (bool, bool),
        head: &DbHead, sources: &SourceCuts, content: &mut ContentAudit<'_>, ledgers: &mut ReadLedgers<'_>,
        missed: &mut BTreeSet<(TableRef, String)>,
    ) -> Result<()> {
        for file in catalog.erasure_tries(table).await?.files() {
            if !unnamed_step::is_read(posted, attached, super::plan::may_hold_emptied(&file.descriptor, erased.closed_units)?) { continue; }
            let source = sources.bind(file.source_catalog)?;
            if content.unnamed_rows(table, slug, file, source, head, ledgers).await? == Read::Holds {
                missed.insert((table.clone(), file.descriptor.trie_key().to_owned()));
            }
        }
        Ok(())
    }

    /// Searches the files of `reader` for rows of the closed units that no ledger entry names, as a search of the issuer's own
    /// root does. `reader` was born or continued behind the erase, so its history holds the erase and it owes no entry of its
    /// own. A miss already found fails the audit even if a later root does not hold the erase.
    /// Without a finding, an incomplete search returns `None`.
    pub(super) async fn search_shared(
        &self, erased: &Erased<'_>, plan: &ErasePlan<'_>, reader: &Member, content: &mut ContentAudit<'_>,
    ) -> Result<Option<usize>> {
        let (database, members) = (reader.database, std::slice::from_ref(reader));
        let sources = SourceCuts::read(self.storage.store().as_ref(), database, members).await?
            .ordering(&self.storage, erased.issuer, erased.position, members, &BTreeSet::from([database]))?;
        let chain = std::iter::once(database).chain(reader.chain.iter().copied().filter(|ancestor| *ancestor != database)).collect();
        let mut ledgers = ReadLedgers { storage: self.storage, chain, masks: None };
        let mut missed = BTreeSet::new();
        for catalog in plan.retained_catalogs(reader).await? {
            let head = self.storage.open_head(&catalog)?
                .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "A root records no fold metadata"))?;
            if !head.contains_origin(Basis::new(erased.issuer.into_bytes(), erased.position)) {
                return Ok(searched_step::shared_findings(missed.len(), true));
            }
            missed.extend(self.unnamed_in(erased, &catalog, &head, &sources, content, &mut ledgers).await?);
        }
        Ok(searched_step::shared_findings(missed.len(), content.budget.unfinished))
    }

    /// What the metadata patches of `issuer`'s erases took out of the views of `file`, an original: walking every
    /// successor recorded on the first page of its metadata and of each metadata a patch put in its place, in any scope
    /// and read from the key home's primary, each metadata object such a patch replaced and each derived object in the catalog built over the
    /// replaced [`OwnerView`] (X8''', X8'''').
    pub(super) async fn replaced_by(&self, issuer: Uuid, file: &publication::File) -> Result<Replaced> {
        let mut replaced = Replaced::default();
        let base_data = sealed_object(file.data.as_ref())?.map(|(key, _, _)| key);
        let Some((key, seal, _)) = sealed_object(file.metadata.as_ref())? else { return Ok(replaced) };
        let first = MetadataView { key, seal, data: base_data, sections: SectionKeys::of(file)? };
        self.walk_patches(issuer, file, first, &mut replaced).await?;
        Ok(replaced)
    }

    async fn walk_patches(&self, issuer: Uuid, file: &publication::File, first: MetadataView, replaced: &mut Replaced) -> Result<()> {
        let base_metadata = first.key.clone();
        let mut pending = vec![first];
        let mut seen = BTreeSet::new();
        while let Some(view) = pending.pop() {
            if !seen.insert(view.key.clone()) { continue; }
            if content_step::walk_exceeded(seen.len(), SUCCESSOR_CHAIN) {
                return Err(corrupt(format!("{} links more than {} metadata successors", file.trie_key(), SUCCESSOR_CHAIN * SUCCESSOR_CHAIN)));
            }
            self.follow_patches(issuer, file, &base_metadata, view, replaced, &mut pending).await?;
        }
        Ok(())
    }

    async fn follow_patches(
        &self, issuer: Uuid, file: &publication::File, base_metadata: &ObjectKey, view: MetadataView,
        replaced: &mut Replaced, pending: &mut Vec<MetadataView>,
    ) -> Result<()> {
        for successor in self.storage.units().keys().primary_keyring(&view.key, view.seal).await?.successors(0) {
            let patch = read_metadata_patch(self.storage.store().as_ref(), successor).await?;
            let next = sealed_object(patch.file.data.as_ref())?.map(|(key, _, _)| key);
            let next_sections = SectionKeys::of(&patch.file)?;
            let author = condemned_by(&successor.patch).map(|(by, _)| by.as_u128());
            if content_step::own_patch(issuer.as_u128(), author) {
                replaced.record_patch(file, base_metadata, &view, next.is_some(), &next_sections)?;
            }
            if let Some((key, seal, _)) = sealed_object(patch.file.metadata.as_ref())? {
                pending.push(MetadataView { key, seal, data: audit_w50_step::successor_data(next, view.data.clone()), sections: next_sections });
            }
        }
        Ok(())
    }
}

struct MetadataView {
    key: ObjectKey,
    seal: rtdb_keys::names::UnitSeal,
    data: Option<ObjectKey>,
    sections: SectionKeys,
}

impl Replaced {
    fn record_patch(
        &mut self, file: &publication::File, base_metadata: &ObjectKey, view: &MetadataView, writes: bool, next_sections: &SectionKeys,
    ) -> Result<()> {
        let prior = content_step::prior_data(writes, view.data.as_ref())
            .map_err(|()| corrupt("A Parquet successor has no prior data"))?;
        self.publishers.insert(view.seal.ring());
        self.objects.extend(view.sections.removed_by(next_sections));
        self.objects.extend(prior.cloned());
        self.objects.insert(view.key.clone());
        self.record_derived(file, base_metadata, &view.key)
    }

    fn record_derived(&mut self, file: &publication::File, base_metadata: &ObjectKey, metadata: &ObjectKey) -> Result<()> {
        let replaced_view = if base_metadata == metadata {
            OwnerView::Stored
        } else {
            OwnerView::Patched { metadata_key: metadata.to_string() }
        };
        if replaced_view == OwnerView::Stored { self.record_stored(file)?; }
        self.record_artefacts(file, replaced_view)
    }

    fn record_artefacts(&mut self, file: &publication::File, replaced_view: OwnerView) -> Result<()> {
        for artefact in file.artefacts.iter().filter(|artefact| artefact.metadata.as_ref().map_or(OwnerView::Stored, |record| record.typed_owner_view()) == replaced_view) {
            if let Some((object, _, _)) = sealed_object(artefact.object.as_ref())? {
                self.objects.insert(object);
            }
        }
        Ok(())
    }

    fn record_stored(&mut self, file: &publication::File) -> Result<()> {
        for object in file.unit_set.iter().chain(file.index_backfills.iter().flat_map(publication::IndexBackfill::objects)) {
            if let Some((key, _, _)) = sealed_object(Some(object))? { self.objects.insert(key); }
        }
        Ok(())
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
