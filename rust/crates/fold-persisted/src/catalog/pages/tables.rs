use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use imbl::OrdMap;
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Version}, rtdb_value::object::{ObjectName, ObjectRef}};
use serde::{Deserialize, Serialize};

use super::{
    BoundedCatalog, BoundedCatalogDecision, CatalogRefusal, LeafPage, PageCache, PageRef, RootImage, TableCat, TablePage,
    PageStore, TableRetirement, TableTries, corrupt, encode, encode_table, kept_page::kept_or_named, masks::MaskPage,
};
use rtdb_catalog::TableCatalog;
use crate::catalog::decision::PageAllocation;

/// What the top page says of a table's leaves, so that no leaf is loaded to answer it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct LeafCounts {
    l0: u32,
    retiring: u64,
    /// How many live files the table reads masked (SHARD-v2 R60 P1 §5): zero at N = 1, and zero again once
    /// materialization rewrote every one.
    pub(super) masked: u64,
}

impl LeafCounts {
    fn of(cat: &TableCat) -> Self {
        Self { l0: cat.l0_count(), retiring: cat.retiring() as u64, masked: cat.masked_files() as u64 }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Scalars {
    pub(super) flushed: Version,
    pub(super) last_erase: Option<Version>,
    pub(super) floor: Version,
    pub(super) retired: Option<TableRetirement>,
    pub(super) counts: LeafCounts,
    pub(super) pruned_through: Option<Timestamp>,
}

/// A table's resident leaves: the fold state, the page each leaf is stored as, and the mask page of each leaf that masks
/// a file (SHARD-v2 R60 P1 §5).
#[derive(Debug)]
pub(super) struct TableBody {
    pub(super) cat: TableCat,
    pub(super) counts: LeafCounts,
    /// Occurrences across live descriptors. Only the first and last change reachability.
    pub(super) objects: OrdMap<ObjectName, usize>,
    pub(super) leaves: OrdMap<Vec<u8>, PageRef>,
    pub(super) masks: OrdMap<Vec<u8>, PageRef>,
}

impl TableBody {
    /// Share the previous index and visit only changed live entries, including backfills.
    #[allow(clippy::expect_used, reason = "The index counts every object name of each live descriptor, and only a descriptor of the previous body is removed.")]
    pub(super) fn indexed(
        cat: TableCat, leaves: OrdMap<Vec<u8>, PageRef>, masks: OrdMap<Vec<u8>, PageRef>, previous: Option<&Self>,
    ) -> Self {
        use imbl::ordmap::DiffItem;
        let mut objects = previous.map(|body| body.objects.clone()).unwrap_or_default();
        let empty = TableCat::default();
        let old = previous.map_or(&empty, |body| &body.cat).leaves.by_prefix();
        let new = cat.leaves.by_prefix();
        let absent = OrdMap::new();
        for leaf in old.diff(new) {
            let (from, to) = match leaf {
                DiffItem::Add(_, leaf) => (&absent, &leaf.live),
                DiffItem::Remove(_, leaf) => (&leaf.live, &absent),
                DiffItem::Update { old: (_, before), new: (_, after) } => (&before.live, &after.live),
            };
            for change in from.diff(to) {
                let (removed, added) = match change {
                    DiffItem::Add(_, file) => (None, Some(file)),
                    DiffItem::Remove(_, file) => (Some(file), None),
                    DiffItem::Update { old: (_, before), new: (_, after) } => (Some(before), Some(after)),
                };
                if let Some(file) = removed {
                    for name in file.descriptor().object_names() {
                        let count = objects.get_mut(&name).expect("a live descriptor was indexed");
                        *count -= 1;
                        if *count == 0 { objects.remove(&name); }
                    }
                }
                if let Some(file) = added {
                    for name in file.descriptor().object_names() { *objects.entry(name).or_default() += 1; }
                }
            }
        }
        Self { counts: LeafCounts::of(&cat), cat, objects, leaves, masks }
    }
}

#[derive(Clone, Debug)]
pub(super) struct TableSlot {
    pub(super) scalars: Scalars,
    pub(super) page: PageRef,
    pub(super) masks: Arc<BTreeMap<Vec<u8>, ObjectRef>>,
    pub(super) body: Option<Arc<TableBody>>,
}

// Residency is transient. A table's identity in a checkpoint consists of the
// stored page, masks and top-level scalars, even when its body has been evicted.
impl PartialEq for TableSlot {
    fn eq(&self, other: &Self) -> bool {
        self.scalars == other.scalars && self.page == other.page && self.masks == other.masks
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
    /// Clean bodies borrowed by the next synchronous fold, separate from the dirty bodies written by a delta.
    prepared: OrdMap<TableRef, Arc<TableBody>>,
}

impl TopTables {
    /// Only changes to the table and mask pages affect reachability. Scalar
    /// edits such as a raised floor are encoded on the top page.
    pub(super) fn changed_pages<'a>(&'a self, next: &'a Self) -> impl Iterator<Item = &'a TableRef> {
        use imbl::ordmap::DiffItem;
        self.slots.diff(&next.slots).filter_map(|change| match change {
            DiffItem::Add(table, _) | DiffItem::Remove(table, _) => Some(table),
            DiffItem::Update { old: (_, old), new: (table, new) } =>
                (old.page != new.page || old.masks != new.masks).then_some(table),
        })
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &TableRef> { self.slots.keys() }

    pub(super) fn get(&self, table: &TableRef) -> Option<&TableSlot> { self.slots.get(table) }

    pub(super) fn get_mut(&mut self, table: &TableRef) -> Option<&mut TableSlot> { self.slots.get_mut(table) }

    #[cfg(test)]
    pub(super) fn remove(&mut self, table: &TableRef) { self.slots.remove(table); }

    pub(super) fn from_wire(entries: Vec<TopTable>, by_oid: &BTreeMap<u32, TableRef>) -> Result<Self> {
        let tables = entries.into_iter().map(|wire| {
            let table = by_oid.get(&wire.oid).cloned().ok_or_else(|| corrupt("A catalog table's oid is not in its schema page"))?;
            let scalars = Scalars {
                flushed: Version(wire.flushed), last_erase: wire.last_erase.map(Version),
                floor: Version(wire.floor), retired: wire.retired.map(|(at, as_of)| TableRetirement { at: Version(at), as_of }),
                counts: LeafCounts { l0: wire.l0, retiring: wire.retiring, masked: 0 }, pruned_through: None,
            };
            Ok((table, TableSlot { scalars, page: wire.page, masks: Arc::default(), body: None }))
        }).collect::<Result<_>>()?;
        Ok(Self { slots: tables, ..Self::default() })
    }

    pub(super) fn top(&self, schema: &TableCatalog) -> Result<Vec<TopTable>> {
        self.slots.iter().map(|(table, slot)| Ok(TopTable {
            oid: schema.entry(table).map(|entry| entry.oid)
                .ok_or_else(|| Anomaly::from_code(crate::errors::UNREGISTERED_TABLE, format!("The catalog table {table} has no oid")))?,
            flushed: slot.scalars.flushed.0,
            last_erase: slot.scalars.last_erase.map(|pos| pos.0), floor: slot.scalars.floor.0,
            retired: slot.scalars.retired.map(|retirement| (retirement.at.0, retirement.as_of)),
            l0: slot.scalars.counts.l0, retiring: slot.scalars.counts.retiring,
            page: slot.page,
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
            if let Some(slot) = self.slots.get_mut(&table) { slot.body = None; }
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
            for (prefix, page) in body.masks.iter().filter(|(_, page)| fresh(page)) {
                let mask = body.cat.leaves.by_prefix().get(prefix).and_then(|leaf| MaskPage::of(leaf))
                    .ok_or_else(|| Anomaly::from_code(crate::errors::DELTA, "A mask page has no masked leaf"))?;
                pages.push((page.name, encode(&mask)?));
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
            let slot = self.slots.get_mut(&table)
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
            let mut masks = OrdMap::new();
            for (prefix, page) in body.masks.iter() {
                let shifted = if is_fresh(&page.name) {
                    PageRef { name: shift_name(page.name)?, digest: page.digest }
                } else {
                    *page
                };
                masks.insert(prefix.clone(), shifted);
            }
            let table_bytes = encode_table(&TablePage::of(&leaves));
            slot.page = PageRef { name: shift_name(slot.page.name)?, digest: super::sha256(&table_bytes) };
            slot.masks = Arc::new(masks.iter().map(|(prefix, page)| (prefix.clone(), page.edge())).collect());
            slot.body = Some(Arc::new(TableBody {
                objects: body.objects.clone(),
                counts: body.counts,
                cat: body.cat.clone(),
                leaves,
                masks,
            }));
        }
        Ok(())
    }

    fn lookup_resident(&self, table: &TableRef, store: &PageStore, cache: &PageCache) -> ResidentTable<'_> {
        let Some(slot) = self.slots.get(table) else { return ResidentTable::Absent; };
        if let Some(body) = slot.body.as_ref().or_else(|| self.prepared.get(table)) { return ResidentTable::Hit(Arc::clone(body)); }
        match cache.table(&store.cache_key(slot.page)).filter(|body| {
            body.counts == slot.scalars.counts
                && body.masks.iter().map(|(prefix, page)| (prefix, page.edge())).eq(slot.masks.iter().map(|(prefix, page)| (prefix, *page)))
        }) {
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
        let Scalars { flushed, last_erase, floor, retired, .. } = slot.scalars;
        Ok(TableCat { leaves, flushed, last_erase, floor, retired })
    }

    pub(super) fn ensure_table(&mut self, table: &TableRef, root: &mut RootImage) -> PageAllocation<()> {
        if self.slots.contains_key(table) { return Ok(()); }
        let body = TableBody { objects: OrdMap::new(), counts: LeafCounts::default(), cat: TableCat::default(), leaves: OrdMap::new(), masks: OrdMap::new() };
        let page = root.name_bytes(&encode_table(&TablePage::of(&body.leaves)))?;
        self.slots.insert(table.clone(), TableSlot { scalars: Scalars::default(), page, masks: Arc::default(), body: Some(Arc::new(body)) });
        Ok(())
    }

    pub(super) fn edit_scalars(&mut self, table: &TableRef, edit: impl FnOnce(Scalars) -> Scalars) {
        if let Some(slot) = self.slots.get_mut(table) { slot.scalars = edit(slot.scalars); }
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
        let mut masks = OrdMap::new();
        for (prefix, leaf) in cat.leaves.by_prefix().iter() {
            let old = previous.as_ref().and_then(|body| Some((body, body.cat.leaves.by_prefix().get(prefix)?)));
            // A leaf whose files and lifetimes are the ones stored keeps its page, though its masks changed (SHARD-v2 R60 P1).
            let same = old.is_some_and(|(_, old)| {
                Arc::ptr_eq(old, leaf) || (old.live.ptr_eq(&leaf.live) && old.life.ptr_eq(&leaf.life))
            });
            let stored = old.and_then(|(body, _)| body.leaves.get(prefix).copied());
            leaves.insert(prefix.clone(), kept_or_named(same, stored, || root.name_page(&LeafPage::of(leaf)))?);
            let Some(mask) = MaskPage::of(leaf) else { continue };
            let same = old.is_some_and(|(_, old)| Arc::ptr_eq(old, leaf) || old.masks.ptr_eq(&leaf.masks));
            let stored = old.and_then(|(body, _)| body.masks.get(prefix).copied());
            masks.insert(prefix.clone(), kept_or_named(same, stored, || root.name_page(&mask))?);
        }
        let same = previous.as_ref().is_some_and(|body| body.leaves == leaves && body.masks == masks);
        let stored = self.slots.get(table).map(|slot| slot.page);
        let page = kept_or_named(same, stored, || root.name_bytes(&encode_table(&TablePage::of(&leaves))))?;
        // On first publication only the final table page is addressable.
        let pruned_through = self.slots.get(table).and_then(|slot| slot.scalars.pruned_through);
        let references = Arc::new(masks.iter().map(|(prefix, page)| (prefix.clone(), page.edge())).collect());
        let body = Arc::new(TableBody::indexed(cat, leaves, masks, previous.as_deref()));
        let TableCat { flushed, last_erase, floor, retired, .. } = body.cat;
        let scalars = Scalars { flushed, last_erase, floor, retired, counts: body.counts, pruned_through };
        self.slots.insert(table.clone(), TableSlot { scalars, page, masks: references, body: Some(body) });
        Ok(())
    }
}

/// A short-lived pin of one authenticated body, separate from the current table scalars.
struct PublicationBody {
    key: super::read::CacheKey,
    masks: Arc<BTreeMap<Vec<u8>, ObjectRef>>,
    body: Arc<TableBody>,
}

/// Only the immutable pages needed by a pending publication survive the worker's snapshot.
pub struct PublicationPages {
    database: rtdb_value::coord::SpaceId,
    entry: Option<rtdb_format::catalog::entry::TableEntry>,
    body: Option<PublicationBody>,
    absorbed: Option<Arc<super::AbsorbedSketches>>,
}

impl PublicationPages {
    /// Keep a replacement made by the cut before its RootPublish releases the dirty body.
    /// The ordering point still compares its authenticated identity with the actual slot.
    pub fn hold_replacement(&mut self, catalog: &BoundedCatalog) {
        let Some(entry) = &self.entry else { return };
        if catalog.database_id() == self.database && catalog.schema.entry(&entry.table) == Some(entry)
            && let Some(body) = catalog.publication_body(&entry.table)
        {
            self.body = Some(body);
        }
    }
}

impl BoundedCatalog {
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> { self.tables.keys() }
    pub fn flushed(&self, table: &TableRef) -> Option<Version> { self.tables.get(table).map(|slot| slot.scalars.flushed) }
    pub fn last_erase(&self, table: &TableRef) -> Option<Version> { self.tables.get(table)?.scalars.last_erase }

    /// The last erase of each table, in the order of the tables. An erase steps a table only together with its ledger entry, so
    /// each of these had one. A dropped table keeps its place in the catalog, and a table defined again under its name takes
    /// that place over, so neither forgets an erase.
    pub fn last_erases(&self) -> impl Iterator<Item = Version> {
        self.tables.keys().filter_map(|table| self.last_erase(table))
    }

    pub fn history_floor(&self, table: &TableRef) -> Option<Version> {
        self.tables.get(table).map(|slot| slot.scalars.floor)
    }

    /// The confirmed horizon of a pruning publication that replaced every live file of `table` in this image. The
    /// table's archived runs, and the versions a pruned file shares a row with there, can still hold older versions.
    pub fn pruned_through(&self, table: &TableRef) -> Option<Timestamp> {
        self.tables.get(table)?.scalars.pruned_through
    }

    /// Certifies the live files of the complete local image, including a table that has no retained files to prune.
    /// It is no evidence that an older version is gone where the head names an archived run.
    pub async fn history_pruned_through(&self, horizon: Timestamp) -> Result<bool> {
        if self.fold().read_floor() < horizon || !self.image_complete(self.frontier()) {
            return Ok(false);
        }
        for table in self.tables() {
            if self.pruned_through(table).is_none_or(|pruned| pruned < horizon)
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

    pub fn l0_count(&self, table: &TableRef) -> u32 { self.tables.get(table).map_or(0, |slot| slot.scalars.counts.l0) }

    /// How many live files of `table` are read at fewer cells than their span (SHARD-v2 R60 P1 §5): the files materialization
    /// still has to rewrite. Read off the table's scalars, so no leaf is loaded; zero at N = 1.
    pub fn masked_files(&self, table: &TableRef) -> u64 { self.tables.get(table).map_or(0, |slot| slot.scalars.counts.masked) }

    /// Whether any live file of any table is read masked: what `ForkMaterialized` waits on beside the fork's caps
    /// (SHARD-v2 R60 P1 §5). Never at N = 1.
    pub fn holds_masked_files(&self) -> bool { self.tables.slots.values().any(|slot| slot.scalars.counts.masked > 0) }

    pub fn retirement(&self, table: &TableRef) -> Option<TableRetirement> {
        self.tables.get(table)?.scalars.retired
    }

    pub fn retired_tables(&self) -> impl Iterator<Item = (&TableRef, Timestamp)> {
        self.tables.slots.iter().filter_map(|(table, slot)| Some((table, slot.scalars.retired?.as_of)))
    }

    fn publication_body(&self, table: &TableRef) -> Option<PublicationBody> {
        let slot = self.tables.get(table)?;
        let body = slot.body.as_ref().or_else(|| self.tables.prepared.get(table))?;
        Some(PublicationBody {
            key: self.store.cache_key(slot.page), masks: Arc::clone(&slot.masks), body: Arc::clone(body),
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
        if self.database_id() != pages.database || table.and_then(|table| self.schema.entry(table)) != pages.entry.as_ref() {
            return None;
        }
        let mut next = self.clone();
        let Some(table) = table else { return Some(next) };
        if let Some(slot) = self.tables.get(table) && slot.body.is_none() {
            let body = match self.tables.lookup_resident(table, &self.store, &self.cache) {
                ResidentTable::Hit(body) => body,
                ResidentTable::Absent | ResidentTable::Miss(_) => {
                    let held = pages.body.as_ref()?;
                    if held.key != self.store.cache_key(slot.page)
                        || held.body.counts != slot.scalars.counts || held.masks != slot.masks
                    {
                        return None;
                    }
                    Arc::clone(&held.body)
                }
            };
            next.tables.clear_prepared();
            next.tables.prepared.insert(table.clone(), body);
        }
        if record.absorbs_erase_rewrite() { next.absorbed = pages.absorbed.clone(); }
        Some(next)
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

    pub(super) async fn load_resident(&self, table: &TableRef) -> Result<Option<Arc<TableBody>>> {
        match self.tables.lookup_resident(table, &self.store, &self.cache) {
            ResidentTable::Absent => Ok(None),
            ResidentTable::Hit(body) => Ok(Some(body)),
            ResidentTable::Miss(slot) => self.store.load_table(table, slot, &self.cache).await.map(Some),
        }
    }

    /// The table's fold state, its leaves loaded into the cache if absent: what a composition reads of a catalog whose tables
    /// it does not hold resident ([`BoundedCatalog::compose_birth`]). A table the catalog does not hold has none.
    pub(super) async fn loaded_cat(&self, table: &TableRef) -> Result<TableCat> {
        let Some(slot) = self.tables.get(table) else { return Ok(TableCat::default()) };
        let leaves = self.load_resident(table).await?.map(|body| body.cat.leaves.clone()).unwrap_or_default();
        let Scalars { flushed, last_erase, floor, retired, .. } = slot.scalars;
        Ok(TableCat { leaves, flushed, last_erase, floor, retired })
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
            let manifest = rtdb_catalog::read_cold_manifest(&self.store.objects, &summary.manifest_key, &self.cache.reads).await?;
            if manifest.summary(summary.manifest_key.clone())? != *summary {
                return Err(corrupt("Cold erasure source differs from root"));
            }
            for entry in manifest.entries {
                let source = entry.source.ok_or_else(|| corrupt("Missing cold erasure source"))?;
                let original = Arc::new(source.file()?);
                let rtdb_catalog::FollowedFile { file: followed, patched_by } = self.successors.follow(&original).await?;
                let descriptor = source.read_through(followed)?;
                descriptor.require_held_unit_evidence(table)?;
                all.files.push(super::CatalogFile {
                    meta: rtdb_catalog::file_meta(&original)?,
                    metadata_followed: descriptor.metadata != original.metadata,
                    patched_by,
                    descriptor,
                    first: entry.first.ok_or_else(|| corrupt("Missing cold first version"))?,
                    admitted: if source.producer == self.root.database_id { source.admitted } else { Version(0) },
                    producer: source.producer,
                    source_catalog: source.source_catalog,
                    capped_at: entry.trie_key.through(),
                    serving_cells: None,
                    tainted: true,
                });
            }
        }
        Ok(Arc::new(all))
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
        let Some(slot) = self.tables.get(table) else { return Some(Arc::new(TableTries::of(table, None, None, self.root.database_id))); };
        if !self.successors.none_apply() { return None; }
        let ResidentTable::Hit(body) = self.tables.lookup_resident(table, &self.store, &self.cache) else { return None; };
        Some(Arc::new(TableTries::of(table, Some(body.as_ref()), slot.scalars.last_erase, self.root.database_id)))
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct TopTable {
    pub(super) oid: u32,
    flushed: u64,
    last_erase: Option<u64>,
    floor: u64,
    retired: Option<(u64, Timestamp)>,
    pub(super) l0: u32,
    pub(super) retiring: u64,
    pub(super) page: PageRef,
}
