use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, OnceLock}};

use bytes::Bytes;
use imbl::OrdMap;
use {
    rtdb_storage_encoding::coord::Version,
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_storage_encoding::object::ObjectName,
};
use serde::{Deserialize, Serialize};

use super::{
    BoundedCatalog, BoundedCatalogDecision, CatalogRefusal, LeafPage, PageCache, PageRef, RootImage, TableCat, TablePage,
    PageStore, TableTries, corrupt, encode, encode_table, kept_page::kept_or_named, tables_step,
};
use rtdb_catalog::{TableCatalog, publish::LiveFile};
use rtdb_keys::names::UnitSeal;
use crate::catalog_image::decision::PageAllocation;

/// The lifetimes of taken files that a table holds before a root forgets any. A small table is left alone, or each root of a
/// quiet database would cost a record.
const FORGOTTEN_FROM: u64 = 64;

/// The most tables of which one root forgets lifetimes.
const FORGETTING_TABLES: usize = 8;

/// The most files that one `Removed` names, about 200 KB. More of them wait for the next root.
const FORGOTTEN_NAMES: usize = 4096;

/// What the top page says of a table's leaves, so that no leaf is loaded to answer it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct LeafCounts {
    l0: u32,
    retiring: u64,
}

impl LeafCounts {
    fn of(cat: &TableCat) -> Self {
        Self { l0: cat.l0_count(), retiring: cat.retiring() as u64 }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Scalars {
    pub(super) flushed: Version,
    pub(super) last_erase: Option<Version>,
    pub(super) counts: LeafCounts,
    pub(super) pruned_through: Option<Timestamp>,
    pub(super) forgotten: Version,
}

/// A table's resident leaves: the fold state and the page each leaf is stored as.
#[derive(Debug)]
pub(super) struct TableBody {
    pub(super) cat: TableCat,
    pub(super) counts: LeafCounts,
    /// Occurrences across live descriptors. Only the first and last change reachability.
    pub(super) objects: OrdMap<ObjectName, usize>,
    pub(super) leaves: OrdMap<Vec<u8>, PageRef>,
}

/// Hands `changed` each live file that `old` and `new` do not share, as the one has it and as the other does.
fn changed_files(old: &TableCat, new: &TableCat, mut changed: impl FnMut(Option<&LiveFile>, Option<&LiveFile>)) {
    use imbl::ordmap::DiffItem;
    let absent = OrdMap::new();
    for leaf in old.leaves.by_prefix().diff(new.leaves.by_prefix()) {
        let (from, to) = match leaf {
            DiffItem::Add(_, leaf) => (&absent, &leaf.live),
            DiffItem::Remove(_, leaf) => (&leaf.live, &absent),
            DiffItem::Update { old: (_, before), new: (_, after) } => (&before.live, &after.live),
        };
        for change in from.diff(to) {
            match change {
                DiffItem::Add(_, file) => changed(None, Some(file)),
                DiffItem::Remove(_, file) => changed(Some(file), None),
                DiffItem::Update { old: (_, before), new: (_, after) } => changed(Some(before), Some(after)),
            }
        }
    }
}

impl TableBody {
    /// The seals that this body's files record of those of `retired` that `next` names no more. A stored object says its seal
    /// itself, but the store can lose it.
    pub(super) fn retired_seals(&self, next: Option<&Self>, retired: &BTreeSet<ObjectName>) -> BTreeMap<ObjectName, UnitSeal> {
        let empty = TableCat::default();
        let mut seals = BTreeMap::new();
        changed_files(&self.cat, next.map_or(&empty, |body| &body.cat), |removed, _| {
            for object in removed.into_iter().flat_map(|file| file.descriptor().objects()) {
                let name = object.name.clone().and_then(|name| ObjectName::try_from(name).ok()).filter(|name| retired.contains(name));
                let seal = object.sealed.as_ref().and_then(|sealed| sealed.seal());
                if let (Some(name), Some(seal)) = (name, seal) { seals.insert(name, seal); }
            }
        });
        seals
    }

    /// Share the previous index and visit only changed live entries, including backfills.
    pub(super) fn indexed(
        cat: TableCat, leaves: OrdMap<Vec<u8>, PageRef>, previous: Option<&Self>,
    ) -> Self {
        let mut objects = previous.map(|body| body.objects.clone()).unwrap_or_default();
        let empty = TableCat::default();
        changed_files(previous.map_or(&empty, |body| &body.cat), &cat, |removed, added| {
            apply_object_delta(&mut objects, removed, added);
        });
        Self { counts: LeafCounts::of(&cat), cat, objects, leaves }
    }
}

#[allow(clippy::expect_used, reason = "The index counts every object name of each live descriptor, and only a descriptor of the previous body is removed.")]
fn apply_object_delta(
    objects: &mut OrdMap<ObjectName, usize>,
    removed: Option<&LiveFile>,
    added: Option<&LiveFile>,
) {
    if let Some(file) = removed {
        for name in file.descriptor().object_names() {
            let count = objects.get_mut(&name).expect("a live descriptor was indexed");
            *count = tables_step::refcount_decrement(*count);
            if tables_step::refcount_is_zero(*count) { objects.remove(&name); }
        }
    }
    if let Some(file) = added {
        for name in file.descriptor().object_names() { *objects.entry(name).or_default() += 1; }
    }
}

#[derive(Clone, Debug)]
pub(super) struct TableSlot {
    pub(super) scalars: Scalars,
    pub(super) page: PageRef,
    pub(super) body: Option<Arc<TableBody>>,
}

// Residency is transient. A table's identity in a checkpoint consists of the
// stored page and top-level scalars, even when its body has been evicted.
impl PartialEq for TableSlot {
    fn eq(&self, other: &Self) -> bool {
        tables_step::table_slot_equal(self.scalars == other.scalars, self.page == other.page)
    }
}

enum ResidentTable<'a> {
    Absent,
    Hit(Arc<TableBody>),
    Miss(&'a TableSlot),
}

#[derive(Clone, Debug, Default)]
pub(super) struct TopTables {
    slots: OrdMap<TableRef, TableSlot>,
    /// Writer status asks on each publication, even when the file catalog is unchanged.
    /// No slots and a slot with zero files differ at a limit of zero.
    max_l0: OnceLock<Option<u32>>,
    /// Clean bodies borrowed by the next synchronous fold, separate from the dirty bodies written by a delta.
    prepared: OrdMap<TableRef, Arc<TableBody>>,
}

impl TopTables {
    fn slots_mut(&mut self) -> &mut OrdMap<TableRef, TableSlot> {
        self.max_l0.take();
        &mut self.slots
    }

    fn max_l0_count(&self) -> Option<u32> {
        *self.max_l0.get_or_init(|| self.slots.values().map(|slot| slot.scalars.counts.l0).max())
    }

    /// Only changes to the table page affect reachability. Scalar
    /// edits such as a raised floor are encoded on the top page.
    pub(super) fn changed_pages<'a>(&'a self, next: &'a Self) -> impl Iterator<Item = &'a TableRef> {
        use imbl::ordmap::DiffItem;
        self.slots.diff(&next.slots).filter_map(|change| match change {
            DiffItem::Add(table, _) | DiffItem::Remove(table, _) => Some(table),
            DiffItem::Update { old: (_, old), new: (table, new) } =>
                tables_step::table_page_changed(old.page == new.page).then_some(table),
        })
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &TableRef> { self.slots.keys() }

    pub(super) fn get(&self, table: &TableRef) -> Option<&TableSlot> { self.slots.get(table) }

    pub(super) fn get_mut(&mut self, table: &TableRef) -> Option<&mut TableSlot> { self.slots_mut().get_mut(table) }

    #[cfg(test)]
    pub(super) fn remove(&mut self, table: &TableRef) { self.slots_mut().remove(table); }

    pub(super) fn from_wire(entries: Vec<TopTable>, by_oid: &BTreeMap<u32, TableRef>) -> Result<Self> {
        let tables = entries.into_iter().map(|wire| {
            let table = by_oid.get(&wire.oid).cloned().ok_or_else(|| corrupt("A catalog table's oid is not in its schema page"))?;
            let scalars = Scalars {
                flushed: Version(wire.flushed), last_erase: wire.last_erase.map(Version),
                counts: LeafCounts { l0: wire.l0, retiring: wire.retiring }, pruned_through: None,
                forgotten: Version(wire.forgotten),
            };
            Ok((table, TableSlot { scalars, page: wire.page, body: None }))
        }).collect::<Result<_>>()?;
        Ok(Self { slots: tables, ..Self::default() })
    }

    pub(super) fn top(&self, schema: &TableCatalog) -> Result<Vec<TopTable>> {
        self.slots.iter().map(|(table, slot)| Ok(TopTable {
            oid: schema.entry(table).map(|entry| entry.oid)
                .ok_or_else(|| Anomaly::from_code(crate::errors::UNREGISTERED_TABLE, format!("The catalog table {table} has no oid")))?,
            flushed: slot.scalars.flushed.0,
            last_erase: slot.scalars.last_erase.map(|pos| pos.0),
            l0: slot.scalars.counts.l0, retiring: slot.scalars.counts.retiring,
            page: slot.page, forgotten: slot.scalars.forgotten.0,
        })).collect()
    }

    pub(super) fn pruning_frontiers(&self, schema: &TableCatalog) -> Vec<(u32, Timestamp)> {
        let mut frontiers: Vec<_> = self.slots.iter().filter_map(|(table, slot)| {
            Some((schema.entry(table)?.oid, slot.scalars.pruned_through?))
        }).collect();
        frontiers.sort_unstable_by_key(|(oid, _)| *oid);
        frontiers
    }

    pub(super) fn restore_pruning_frontiers(
        &mut self, frontiers: Vec<(u32, Timestamp)>, tables_by_oid: &BTreeMap<u32, TableRef>,
    ) -> Result<()> {
        for (oid, frontier) in frontiers {
            let slot = tables_by_oid.get(&oid).and_then(|table| self.get_mut(table))
                .ok_or_else(|| corrupt("A pruning frontier names no catalog table"))?;
            slot.scalars.pruned_through = Some(frontier);
        }
        Ok(())
    }

    pub(super) fn clear_pruning_frontiers(&mut self) {
        let pruned: Vec<_> = self.slots.iter().filter_map(|(table, slot)| {
            slot.scalars.pruned_through.map(|_| table.clone())
        }).collect();
        for table in pruned {
            self.edit_scalars(&table, |scalars| Scalars { pruned_through: None, ..scalars });
        }
    }

    pub(super) fn clear_prepared(&mut self) { self.prepared.clear(); }

    pub(super) fn release_stored_bodies(&mut self) {
        self.clear_prepared();
        let resident: Vec<_> = self.slots.iter().filter(|(_, slot)| slot.body.is_some()).map(|(table, _)| table.clone()).collect();
        for table in resident {
            if let Some(slot) = self.slots_mut().get_mut(&table) { slot.body = None; }
        }
    }

    pub(super) fn write_pages(&self, since: &Self, fresh: impl Fn(&PageRef) -> bool, pages: &mut Vec<(ObjectName, Bytes)>) -> Result<()> {
        for table in since.changed_pages(self) {
            let Some(slot) = self.slots.get(table) else { continue };
            if !fresh(&slot.page) { continue; }
            let body = slot.body.as_ref().ok_or_else(|| Anomaly::from_code(crate::errors::DELTA, "A changed table's leaves are not resident"))?;
            for (prefix, page) in body.leaves.iter().filter(|(_, page)| fresh(page)) {
                let leaf = body.cat.leaves.by_prefix().get(prefix).ok_or_else(|| Anomaly::from_code(crate::errors::DELTA, "A leaf page has no leaf"))?;
                pages.push((page.name, encode(&LeafPage::of(leaf))?));
            }
            pages.push((slot.page.name, encode_table(&TablePage::of(&body.leaves))));
        }
        Ok(())
    }

    pub(super) fn shift_fresh(
        &mut self,
        is_fresh: &impl Fn(&ObjectName) -> bool,
        shift_name: &impl Fn(ObjectName) -> Result<ObjectName>,
    ) -> Result<()> {
        let tables: Vec<TableRef> = self.slots.iter()
            .filter(|(_, slot)| is_fresh(&slot.page.name))
            .map(|(table, _)| table.clone())
            .collect();
        for table in tables {
            let slot = self.slots_mut().get_mut(&table)
                .ok_or_else(|| Anomaly::from_code(crate::errors::DELTA, "A changed table has no slot"))?;
            let body = slot.body.as_ref().ok_or_else(|| {
                Anomaly::from_code(crate::errors::DELTA, "A changed table's leaves are not resident")
            })?;
            let mut leaves = OrdMap::new();
            for (prefix, page) in body.leaves.iter() {
                let shifted = if is_fresh(&page.name) {
                    PageRef { name: shift_name(page.name)?, digest: page.digest }
                } else {
                    *page
                };
                leaves.insert(prefix.clone(), shifted);
            }
            let table_bytes = encode_table(&TablePage::of(&leaves));
            slot.page = PageRef { name: shift_name(slot.page.name)?, digest: super::sha256(&table_bytes) };
            slot.body = Some(Arc::new(TableBody {
                objects: body.objects.clone(),
                counts: body.counts,
                cat: body.cat.clone(),
                leaves,
            }));
        }
        Ok(())
    }

    fn lookup_resident(&self, table: &TableRef, store: &PageStore, cache: &PageCache) -> ResidentTable<'_> {
        let Some(slot) = self.slots.get(table) else { return ResidentTable::Absent; };
        if let Some(body) = slot.body.as_ref().or_else(|| self.prepared.get(table)) { return ResidentTable::Hit(Arc::clone(body)); }
        match cache.table(&store.cache_key(slot.page)).filter(|body| body.counts == slot.scalars.counts) {
            Some(body) => ResidentTable::Hit(body),
            None => ResidentTable::Miss(slot),
        }
    }

    fn resident(&self, table: &TableRef, store: &PageStore, cache: &PageCache) -> std::result::Result<Option<Arc<TableBody>>, CatalogRefusal> {
        match self.lookup_resident(table, store, cache) {
            ResidentTable::Absent => Ok(None),
            ResidentTable::Hit(body) => Ok(Some(body)),
            ResidentTable::Miss(_) => Err(CatalogRefusal(BoundedCatalogDecision::NotResident(table.clone()))),
        }
    }

    /// The table's fold state: its resident leaves under its current scalars.
    pub(super) fn table_cat(&self, table: &TableRef, store: &PageStore, cache: &PageCache) -> std::result::Result<TableCat, CatalogRefusal> {
        let Some(slot) = self.slots.get(table) else { return Ok(TableCat::default()); };
        let leaves = self.resident(table, store, cache)?.map(|body| body.cat.leaves.clone()).unwrap_or_default();
        let Scalars { flushed, last_erase, forgotten, .. } = slot.scalars;
        Ok(TableCat { leaves, flushed, last_erase, forgotten })
    }

    pub(super) fn ensure_table(&mut self, table: &TableRef, root: &mut RootImage) -> PageAllocation<()> {
        if self.slots.contains_key(table) { return Ok(()); }
        let body = TableBody { objects: OrdMap::new(), counts: LeafCounts::default(), cat: TableCat::default(), leaves: OrdMap::new() };
        let page = root.name_bytes(&encode_table(&TablePage::of(&body.leaves)))?;
        self.slots_mut().insert(table.clone(), TableSlot { scalars: Scalars::default(), page, body: Some(Arc::new(body)) });
        Ok(())
    }

    pub(super) fn edit_scalars(&mut self, table: &TableRef, edit: impl FnOnce(Scalars) -> Scalars) {
        if let Some(slot) = self.slots_mut().get_mut(table) { slot.scalars = edit(slot.scalars); }
    }

    /// Installs a table's new fold state, naming a fresh page for every leaf that changed and, when any child reference
    /// changed, for the table page. A publication that changes no leaf, as a cold manifest's successor, keeps the page.
    pub(super) fn put_table(
        &mut self, table: &TableRef, cat: TableCat, root: &mut RootImage, store: &PageStore, cache: &PageCache,
    ) -> PageAllocation<()> {
        let previous = match self.lookup_resident(table, store, cache) {
            ResidentTable::Hit(body) => Some(body),
            ResidentTable::Absent | ResidentTable::Miss(_) => None,
        };
        let mut leaves = OrdMap::new();
        for (prefix, leaf) in cat.leaves.by_prefix().iter() {
            let old = previous.as_ref().and_then(|body| Some((body, body.cat.leaves.by_prefix().get(prefix)?)));
            // A leaf whose files and lifetimes are the ones stored keeps its page.
            let same = old.is_some_and(|(_, old)| {
                tables_step::leaf_unchanged(
                    Arc::ptr_eq(old, leaf),
                    old.live.ptr_eq(&leaf.live),
                    old.life.ptr_eq(&leaf.life),
                )
            });
            let stored = old.and_then(|(body, _)| body.leaves.get(prefix).copied());
            leaves.insert(prefix.clone(), kept_or_named(same, stored, || root.name_page(&LeafPage::of(leaf)))?);
        }
        let same = previous.as_ref().is_some_and(|body| body.leaves == leaves);
        let stored = self.slots.get(table).map(|slot| slot.page);
        let page = kept_or_named(same, stored, || root.name_bytes(&encode_table(&TablePage::of(&leaves))))?;
        // On first publication only the final table page is addressable.
        let pruned_through = self.slots.get(table).and_then(|slot| slot.scalars.pruned_through);
        let body = Arc::new(TableBody::indexed(cat, leaves, previous.as_deref()));
        let TableCat { flushed, last_erase, forgotten, .. } = body.cat;
        let scalars = Scalars { flushed, last_erase, counts: body.counts, pruned_through, forgotten };
        self.slots_mut().insert(table.clone(), TableSlot { scalars, page, body: Some(body) });
        Ok(())
    }
}

/// A short-lived pin of one authenticated body, separate from the current table scalars.
struct PublicationBody {
    key: super::cache_key::CacheKey,
    body: Arc<TableBody>,
}

/// Only the immutable pages needed by a pending publication survive the worker's snapshot.
pub struct PublicationPages {
    database: rtdb_storage_encoding::coord::SpaceId,
    entry: Option<rtdb_format::catalog::entry::TableEntry>,
    body: Option<PublicationBody>,
    absorbed: Option<Arc<super::AbsorbedSketches>>,
}

impl PublicationPages {
    /// Keep a replacement made by the cut before its RootPublish releases the dirty body.
    /// The ordering point still compares its authenticated identity with the actual slot.
    pub fn hold_replacement(&mut self, catalog: &BoundedCatalog) {
        let Some(entry) = &self.entry else { return };
        if tables_step::replacement_matches_catalog(
            catalog.database_id() == self.database,
            catalog.schema.entry(&entry.table) == Some(entry),
        ) && let Some(body) = catalog.publication_body(&entry.table)
        {
            self.body = Some(body);
        }
    }
}

impl BoundedCatalog {
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> { self.tables.keys() }
    pub fn contains_table(&self, table: &TableRef) -> bool { self.tables.get(table).is_some() }
    pub fn flushed(&self, table: &TableRef) -> Option<Version> { self.tables.get(table).map(|slot| slot.scalars.flushed) }
    pub fn last_erase(&self, table: &TableRef) -> Option<Version> { self.tables.get(table)?.scalars.last_erase }

    /// The last erase of each table, in the order of the tables. An erase steps a table only together with its ledger entry, so
    /// each of these had one. A dropped table keeps its place in the catalog, and a table defined again under its name takes
    /// that place over, so neither forgets an erase.
    pub fn last_erases(&self) -> impl Iterator<Item = Version> {
        self.tables.keys().filter_map(|table| self.last_erase(table))
    }

    /// The confirmed horizon of a pruning publication that replaced every live file of `table` in this image. The
    /// table's archived runs, and the versions a pruned file shares a row with there, can still hold older versions.
    pub fn pruned_through(&self, table: &TableRef) -> Option<Timestamp> {
        self.tables.get(table)?.scalars.pruned_through
    }

    /// Certifies the live files of the complete local image, including a table that has no retained files to prune.
    /// It is no evidence that an older version is gone where the head names an archived run.
    pub async fn history_pruned_through(&self, horizon: Timestamp) -> Result<bool> {
        if !tables_step::history_floor_covers_horizon(
            self.fold().read_floor().0,
            horizon.0,
            self.image_complete(self.frontier()),
        ) {
            return Ok(false);
        }
        for table in self.tables() {
            if tables_step::table_needs_pruning_check(self.pruned_through(table).map(|t| t.0), horizon.0)
                && !self.tries(table).await?.files().is_empty()
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// `image_complete` (FL-3(a)): no table is flushed past `frontier`, the version the root covers. That no row at or
    /// below it is in no file is not read off the catalog, which holds no row: the root's own admission says so
    /// (`live::coverage::Covered`).
    pub fn image_complete(&self, frontier: Version) -> bool {
        self.tables.slots.values().all(|slot| slot.scalars.flushed <= frontier)
    }

    /// Largest level-zero file count in this catalog, absent only for an empty catalog.
    pub fn max_l0_count(&self) -> Option<u32> { self.tables.max_l0_count() }

    pub fn l0_count(&self, table: &TableRef) -> u32 { self.tables.get(table).map_or(0, |slot| slot.scalars.counts.l0) }

    fn publication_body(&self, table: &TableRef) -> Option<PublicationBody> {
        let slot = self.tables.get(table)?;
        let body = slot.body.as_ref().or_else(|| self.tables.prepared.get(table))?;
        Some(PublicationBody {
            key: self.store.cache_key(slot.page), body: Arc::clone(body),
        })
    }

    /// Take a publication's pins after making its event resident on the worker.
    pub fn publication_pages(&self, record: &rtdb_catalog::PublishRecord) -> PublicationPages {
        let entry = self.schema.table_of(record.publication().table_oid).and_then(|table| self.schema.entry(table));
        PublicationPages {
            database: self.database_id(),
            entry: entry.cloned(),
            body: entry.and_then(|entry| self.publication_body(&entry.table)),
            absorbed: self.absorbed_sketches(record).and(self.absorbed.clone()),
        }
    }

    /// Borrow only authenticated leaves and output sketches into the current catalog.
    /// The current scalars, registry, successors and allocation sequence always win.
    pub fn publication_resident(&self, record: &rtdb_catalog::PublishRecord, pages: &PublicationPages) -> Option<Self> {
        let table = self.schema.table_of(record.publication().table_oid);
        if !tables_step::replacement_matches_catalog(
            self.database_id() == pages.database,
            table.and_then(|table| self.schema.entry(table)) == pages.entry.as_ref(),
        ) {
            return None;
        }
        let mut next = self.clone();
        let Some(table) = table else { return Some(next) };
        if let Some(slot) = self.tables.get(table) && slot.body.is_none() {
            let body = self.resolve_publication_body(table, slot, pages)?;
            next.tables.clear_prepared();
            next.tables.prepared.insert(table.clone(), body);
        }
        if record.absorbs_erase_rewrite() { next.absorbed = pages.absorbed.clone(); }
        Some(next)
    }

    fn resolve_publication_body(
        &self,
        table: &TableRef,
        slot: &TableSlot,
        pages: &PublicationPages,
    ) -> Option<Arc<TableBody>> {
        match self.tables.lookup_resident(table, &self.store, &self.cache) {
            ResidentTable::Hit(body) => Some(body),
            ResidentTable::Absent | ResidentTable::Miss(_) => {
                let held = pages.body.as_ref()?;
                if !tables_step::publication_pin_matches(
                    held.key == self.store.cache_key(slot.page),
                    held.body.counts == slot.scalars.counts,
                ) {
                    return None;
                }
                Some(Arc::clone(&held.body))
            }
        }
    }

    pub(crate) async fn prepare_tables(&self, tables: &[TableRef]) -> Result<Self> {
        let mut next = self.clone();
        next.tables.clear_prepared();
        for table in tables {
            if self.tables.get(table).is_some_and(|slot| slot.body.is_none())
                && let Some(body) = self.load_resident(table).await?
            {
                next.tables.prepared.insert(table.clone(), body);
            }
        }
        Ok(next)
    }

    /// For each of the tables that hold the most lifetimes of taken files, its oid and the files that it may forget now that a
    /// published root covers `covered`. The rest waits for the next root.
    pub async fn forgettable(&self, covered: Version) -> Result<Vec<(u32, Vec<ObjectName>)>> {
        let mut full: Vec<_> = self.tables.slots.iter()
            .filter(|(_, slot)| tables_step::table_retiring_eligible(slot.scalars.counts.retiring, FORGOTTEN_FROM))
            .map(|(table, slot)| (std::cmp::Reverse(slot.scalars.counts.retiring), table)).collect();
        full.sort_unstable();
        let mut found = Vec::new();
        for (_, table) in full.into_iter().take(FORGETTING_TABLES) {
            let Some(oid) = self.schema.entry(table).map(|entry| entry.oid) else { continue };
            let Some(body) = self.load_resident(table).await? else { continue };
            let names = body.cat.forgettable(covered, FORGOTTEN_NAMES);
            if !names.is_empty() { found.push((oid, names)); }
        }
        Ok(found)
    }

    pub(super) async fn load_resident(&self, table: &TableRef) -> Result<Option<Arc<TableBody>>> {
        match self.tables.lookup_resident(table, &self.store, &self.cache) {
            ResidentTable::Absent => Ok(None),
            ResidentTable::Hit(body) => Ok(Some(body)),
            ResidentTable::Miss(slot) => self.store.load_table(table, slot, &self.cache).await.map(Some),
        }
    }

    /// The table's fold state, its leaves loaded into the cache if absent. A table the catalog does not hold has none.
    #[cfg(test)]
    pub(super) async fn loaded_cat(&self, table: &TableRef) -> Result<TableCat> {
        let Some(slot) = self.tables.get(table) else { return Ok(TableCat::default()) };
        let leaves = self.load_resident(table).await?.map(|body| body.cat.leaves.clone()).unwrap_or_default();
        let Scalars { flushed, last_erase, forgotten, .. } = slot.scalars;
        Ok(TableCat { leaves, flushed, last_erase, forgotten })
    }

    /// Physical erase walks include the original source of each offloaded file.
    /// The caller selects original or lineage-followed views exactly as for hot leaves.
    pub async fn erasure_tries(&self, table: &TableRef) -> Result<Arc<TableTries>> {
        let hot = self.tries(table).await?;
        let codec = self.head_codec();
        let Some(head) = self.head_image_with(codec, &codec.inventory()?)? else { return Ok(hot) };
        let Some(archive) = head.cold_archive(table) else { return Ok(hot) };
        let mut all = Arc::try_unwrap(hot).map_err(|_| corrupt("Unexpected shared table projection"))?;
        for summary in &archive.manifests {
            self.append_cold_manifest_entries(table, summary, &mut all).await?;
        }
        Ok(Arc::new(all))
    }

    async fn append_cold_manifest_entries(
        &self,
        table: &TableRef,
        summary: &rtdb_catalog::ColdManifestSummary,
        all: &mut TableTries,
    ) -> Result<()> {
        let manifest = rtdb_catalog::read_cold_manifest(&self.store.objects, &summary.manifest_key, &self.cache.reads).await?;
        if manifest.summary(summary.manifest_key.clone())? != *summary {
            return Err(corrupt("Cold erasure source differs from root"));
        }
        for entry in manifest.entries {
            let source = entry.source.ok_or_else(|| corrupt("Missing cold erasure source"))?;
            let original = Arc::new(source.file()?);
            let rtdb_catalog::FollowedFile { file: followed, patched_by } = self.successors.follow(&original).await?;
            let descriptor = source.read_through(followed)?;
            let admitted = Version(tables_step::cold_admitted_version(
                source.producer == self.root.database_id,
                source.admitted.0,
            ));
            all.files.push(super::CatalogFile {
                meta: rtdb_catalog::file_meta(&original)?,
                metadata_followed: descriptor.metadata != original.metadata,
                patched_by,
                descriptor,
                first: entry.first.ok_or_else(|| corrupt("Missing cold first version"))?,
                admitted,
                producer: source.producer,
                source_catalog: source.source_catalog,
                capped_at: entry.trie_key.through(),
                tainted: true,
            });
        }
        Ok(())
    }

    /// Loads the table's leaf pages into the cache if absent; the TrieCatalog view for scans and point reads.
    pub async fn tries(&self, table: &TableRef) -> Result<Arc<TableTries>> {
        let Some(slot) = self.tables.get(table) else { return Ok(Arc::new(TableTries::of(table, None, None, self.root.database_id))); };
        let body = self.load_resident(table).await?;
        Ok(Arc::new(TableTries::of(table, body.as_deref(), slot.scalars.last_erase, self.root.database_id).follow(self.successors.as_ref()).await?))
    }

    /// Whether `decide` and `step` can fold an event of `table` without loading its leaves first.
    pub fn is_resident(&self, table: &TableRef) -> bool {
        matches!(self.tables.lookup_resident(table, &self.store, &self.cache), ResidentTable::Absent | ResidentTable::Hit(_))
    }

    /// The table's file view if its leaves are resident now, without loading them; a table the catalog does not hold
    /// has no files.
    /// Following successors reads keyrings, which this cannot wait on, so a catalog whose reader follows any answers
    /// only for a table it does not hold: every other view goes through [`Self::tries`], and no sync path ever shows a
    /// descriptor an erase replaced.
    pub fn resident_tries(&self, table: &TableRef) -> Option<Arc<TableTries>> {
        if !tables_step::resident_tries_allowed(self.tables.get(table).is_some(), self.successors.none_apply()) {
            return None;
        }
        self.tries_as_published(table)
    }

    /// The files of `table` as they were published, whatever successors the reader follows. No read may use them where one
    /// applies: they only say whether the table opens. `None` where the table's leaves are not resident.
    pub(crate) fn tries_as_published(&self, table: &TableRef) -> Option<Arc<TableTries>> {
        let Some(slot) = self.tables.get(table) else { return Some(Arc::new(TableTries::of(table, None, None, self.root.database_id))); };
        let ResidentTable::Hit(body) = self.tables.lookup_resident(table, &self.store, &self.cache) else { return None; };
        Some(Arc::new(TableTries::of(table, Some(body.as_ref()), slot.scalars.last_erase, self.root.database_id)))
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct TopTable {
    pub(super) oid: u32,
    flushed: u64,
    last_erase: Option<u64>,
    pub(super) l0: u32,
    pub(super) retiring: u64,
    pub(super) page: PageRef,
    forgotten: u64,
}
