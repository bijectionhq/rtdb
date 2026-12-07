use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use imbl::OrdMap;
use rtdb_format::{CustodyGroup, CustodyIndex};
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Version}, rtdb_budget::kernel::ObjectName};
use serde::{Deserialize, Serialize};

use super::{
    BoundedCatalog, CatalogRefusal, Decision, LeafPage, PageCache, PageRef, Revocation, RootImage, TableCat, TablePage,
    PageStore, TableRetirement, TableTries, WireRef, corrupt, encode,
};
use crate::table_catalog::TableCatalog;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Scalars {
    pub(super) flushed: Version,
    pub(super) last_write: Version,
    pub(super) last_erase: Option<Version>,
    pub(super) floor: Version,
    pub(super) retired: Option<TableRetirement>,
    pub(super) l0: u32,
    pub(super) retiring: u64,
}

/// A table's resident leaves: the fold state and the page each leaf is stored as.
#[derive(Debug)]
pub(super) struct TableBody {
    pub(super) cat: TableCat,
    pub(super) leaves: OrdMap<Vec<u8>, PageRef>,
}

#[derive(Clone, Debug)]
pub(super) struct TableSlot {
    pub(super) scalars: Scalars,
    /// The join of the custody indexes of the table's live files, which [`TopTables::put_table`] recomputes from
    /// its leaves, so that a revocation finds the tables that may hold a group's rows without loading any leaf.
    pub(super) custody: CustodyIndex,
    /// The custody revocations that still taint a live file of the table, which [`TopTables::put_table`] takes
    /// from its fold state.
    pub(super) revocations: Vec<Revocation>,
    pub(super) page: PageRef,
    pub(super) body: Option<Arc<TableBody>>,
}

enum ResidentTable {
    Absent,
    Hit(Arc<TableBody>),
    Miss,
}

#[derive(Clone, Debug, Default)]
pub(super) struct TopTables(OrdMap<TableRef, TableSlot>);

impl TopTables {
    pub(super) fn keys(&self) -> impl Iterator<Item = &TableRef> { self.0.keys() }

    pub(super) fn get(&self, table: &TableRef) -> Option<&TableSlot> { self.0.get(table) }

    pub(super) fn get_mut(&mut self, table: &TableRef) -> Option<&mut TableSlot> { self.0.get_mut(table) }

    pub(super) fn from_wire(entries: Vec<TopTable>, by_oid: &BTreeMap<u32, TableRef>) -> Result<Self> {
        let tables = entries.into_iter().map(|wire| {
            let table = by_oid.get(&wire.oid).cloned().ok_or_else(|| corrupt("A catalog table's oid is not in its schema page"))?;
            let scalars = Scalars {
                flushed: Version(wire.flushed), last_write: Version(wire.last_write), last_erase: wire.last_erase.map(Version),
                floor: Version(wire.floor), retired: wire.retired.map(|(at, as_of)| TableRetirement { at: Version(at), as_of }),
                l0: wire.l0, retiring: wire.retiring,
            };
            let custody = custody_of_wire(wire.custody, wire.custody_excluding)?;
            let revocations = revocations_of_wire(wire.revocations)?;
            Ok((table, TableSlot { scalars, custody, revocations, page: wire.page.into_ref(), body: None }))
        }).collect::<Result<_>>()?;
        Ok(Self(tables))
    }

    pub(super) fn top(&self, schema: &TableCatalog) -> Result<Vec<TopTable>> {
        self.0.iter().map(|(table, slot)| Ok(TopTable {
            oid: schema.entry(table).map(|entry| entry.oid)
                .ok_or_else(|| Anomaly::fault("rtdb.catalog/unregistered-table", format!("The catalog table {table} has no oid")))?,
            flushed: slot.scalars.flushed.0, last_write: slot.scalars.last_write.0,
            last_erase: slot.scalars.last_erase.map(|pos| pos.0), floor: slot.scalars.floor.0,
            retired: slot.scalars.retired.map(|retirement| (retirement.at.0, retirement.as_of)),
            l0: slot.scalars.l0, retiring: slot.scalars.retiring,
            custody: slot.custody.listed().map(|groups| groups.iter().copied().collect()),
            custody_excluding: slot.custody.excluded().map(|groups| groups.iter().copied().collect()).unwrap_or_default(),
            revocations: slot.revocations.iter().map(|revocation| (revocation.at().0, *revocation.group())).collect(),
            page: WireRef::of(slot.page),
        })).collect()
    }

    pub(super) fn release_stored_bodies(&mut self) {
        let resident: Vec<_> = self.0.iter().filter(|(_, slot)| slot.body.is_some()).map(|(table, _)| table.clone()).collect();
        for table in resident {
            self.0.get_mut(&table).expect("a resident table belongs to this image").body = None;
        }
    }

    pub(super) fn write_pages(&self, fresh: impl Fn(&PageRef) -> bool, pages: &mut Vec<(ObjectName, Bytes)>) -> Result<()> {
        for slot in self.0.values() {
            if !fresh(&slot.page) { continue; }
            let body = slot.body.as_ref().ok_or_else(|| Anomaly::fault("rtdb.catalog/delta", "A changed table's leaves are not resident"))?;
            for (prefix, page) in body.leaves.iter().filter(|(_, page)| fresh(page)) {
                let leaf = body.cat.leaves.get(prefix).ok_or_else(|| Anomaly::fault("rtdb.catalog/delta", "A leaf page has no leaf"))?;
                pages.push((page.name, encode(&LeafPage::of(leaf))?));
            }
            pages.push((slot.page.name, encode(&TablePage::of(&body.leaves))?));
        }
        Ok(())
    }

    fn lookup_resident(&self, table: &TableRef, store: &PageStore, cache: &PageCache) -> ResidentTable {
        let Some(slot) = self.0.get(table) else { return ResidentTable::Absent; };
        if let Some(body) = &slot.body { return ResidentTable::Hit(Arc::clone(body)); }
        match cache.table(&store.cache_key(slot.page)) {
            Some(body) => ResidentTable::Hit(body),
            None => ResidentTable::Miss,
        }
    }

    fn resident(&self, table: &TableRef, store: &PageStore, cache: &PageCache) -> std::result::Result<Option<Arc<TableBody>>, CatalogRefusal> {
        match self.lookup_resident(table, store, cache) {
            ResidentTable::Absent => Ok(None),
            ResidentTable::Hit(body) => Ok(Some(body)),
            ResidentTable::Miss => Err(CatalogRefusal(Decision::NotResident(table.clone()))),
        }
    }

    /// The table's fold state: its resident leaves under its current scalars.
    pub(super) fn table_cat(&self, table: &TableRef, store: &PageStore, cache: &PageCache) -> std::result::Result<TableCat, CatalogRefusal> {
        let Some(slot) = self.0.get(table) else { return Ok(TableCat::default()); };
        let leaves = self.resident(table, store, cache)?.map(|body| body.cat.leaves.clone()).unwrap_or_default();
        let Scalars { flushed, last_write, last_erase, floor, retired, .. } = slot.scalars;
        Ok(TableCat { leaves, flushed, last_write, last_erase, revocations: slot.revocations.clone(), floor, retired })
    }

    pub(super) fn ensure_table(&mut self, table: &TableRef, root: &mut RootImage) {
        if self.0.contains_key(table) { return; }
        let body = TableBody { cat: TableCat::default(), leaves: OrdMap::new() };
        let page = root.name_page(&TablePage::of(&body.leaves));
        self.0.insert(table.clone(), TableSlot { scalars: Scalars::default(), custody: CustodyIndex::none(), revocations: Vec::new(), page, body: Some(Arc::new(body)) });
    }

    pub(super) fn edit_scalars(&mut self, table: &TableRef, edit: impl FnOnce(Scalars) -> Scalars) {
        if let Some(slot) = self.0.get_mut(table) { slot.scalars = edit(slot.scalars); }
    }

    /// Installs a table's new fold state, naming a fresh page for every leaf that changed and for the table page.
    pub(super) fn put_table(&mut self, table: &TableRef, cat: TableCat, root: &mut RootImage, store: &PageStore, cache: &PageCache) {
        self.ensure_table(table, root);
        let previous = match self.lookup_resident(table, store, cache) {
            ResidentTable::Hit(body) => Some(body),
            ResidentTable::Absent | ResidentTable::Miss => None,
        };
        let mut leaves = OrdMap::new();
        for (prefix, leaf) in cat.leaves.iter() {
            let unchanged = previous.as_ref().and_then(|body| {
                let old = body.cat.leaves.get(prefix)?;
                Arc::ptr_eq(old, leaf).then(|| body.leaves.get(prefix).copied()).flatten()
            });
            let page = match unchanged {
                Some(page) => page,
                None => root.name_page(&LeafPage::of(leaf)),
            };
            leaves.insert(prefix.clone(), page);
        }
        let page = root.name_page(&TablePage::of(&leaves));
        let slot = self.0.get_mut(table).expect("ensured table");
        slot.scalars = Scalars {
            flushed: cat.flushed, last_write: cat.last_write, last_erase: cat.last_erase, floor: cat.floor, retired: cat.retired,
            l0: cat.l0_count(), retiring: cat.retiring() as u64,
        };
        slot.custody = cat.custody();
        slot.revocations = cat.revocations.clone();
        slot.page = page;
        slot.body = Some(Arc::new(TableBody { cat, leaves }));
    }
}

impl BoundedCatalog {
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> { self.tables.keys() }
    pub fn flushed(&self, table: &TableRef) -> Option<Version> { self.tables.get(table).map(|slot| slot.scalars.flushed) }
    pub fn last_write(&self, table: &TableRef) -> Option<Version> { self.tables.get(table).map(|slot| slot.scalars.last_write) }
    pub fn last_erase(&self, table: &TableRef) -> Option<Version> { self.tables.get(table)?.scalars.last_erase }

    pub fn history_floor(&self, table: &TableRef) -> Option<Version> {
        self.tables.get(table).map(|slot| slot.scalars.floor)
    }

    /// `image_complete` (FL-3(a)): every table's last write is flushed, and nothing is flushed past `frontier`, the
    /// version the root covers.
    pub fn image_complete(&self, frontier: Version) -> bool {
        self.tables.0.values().all(|slot| slot.scalars.last_write <= slot.scalars.flushed && slot.scalars.flushed <= frontier)
    }

    pub fn l0_count(&self, table: &TableRef) -> u32 { self.tables.get(table).map_or(0, |slot| slot.scalars.l0) }

    /// The tables whose live files may hold rows of custody `group`, from the join of their files' custody indexes,
    /// without loading any leaf: never fewer than hold one.
    pub fn custody_tables(&self, group: &CustodyGroup) -> impl Iterator<Item = &TableRef> + '_ {
        let group = *group;
        self.tables.0.iter().filter(move |(_, slot)| slot.custody.may_hold(&group)).map(|(table, _)| table)
    }

    pub fn retirement(&self, table: &TableRef) -> Option<TableRetirement> {
        self.tables.get(table)?.scalars.retired
    }

    pub fn retired_tables(&self) -> impl Iterator<Item = (&TableRef, Timestamp)> {
        self.tables.0.iter().filter_map(|(table, slot)| Some((table, slot.scalars.retired?.as_of)))
    }

    pub(super) async fn load_resident(&self, table: &TableRef) -> Result<Option<Arc<TableBody>>> {
        match self.tables.lookup_resident(table, &self.store, &self.cache) {
            ResidentTable::Absent => Ok(None),
            ResidentTable::Hit(body) => Ok(Some(body)),
            ResidentTable::Miss => self.store.load_table(&self.tables.0[table], &self.cache).await.map(Some),
        }
    }

    /// Loads the table's leaf pages into the cache if absent; the TrieCatalog view for scans and point reads.
    pub async fn tries(&self, table: &TableRef) -> Result<Arc<TableTries>> {
        let Some(slot) = self.tables.get(table) else { return Ok(Arc::new(TableTries::of(table, None, (None, &[]), self.root.database_id))); };
        let body = match self.tables.lookup_resident(table, &self.store, &self.cache) {
            ResidentTable::Hit(body) => body,
            ResidentTable::Miss => self.store.load_table(slot, &self.cache).await?,
            ResidentTable::Absent => unreachable!("table slot was just found"),
        };
        Ok(Arc::new(TableTries::of(table, Some(body.as_ref()), (slot.scalars.last_erase, &slot.revocations), self.root.database_id).follow(self.successors.as_ref()).await?))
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
        let Some(slot) = self.tables.get(table) else { return Some(Arc::new(TableTries::of(table, None, (None, &[]), self.root.database_id))); };
        if !self.successors.none_apply() { return None; }
        let ResidentTable::Hit(body) = self.tables.lookup_resident(table, &self.store, &self.cache) else { return None; };
        Some(Arc::new(TableTries::of(table, Some(body.as_ref()), (slot.scalars.last_erase, &slot.revocations), self.root.database_id)))
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct TopTable {
    oid: u32,
    flushed: u64,
    last_write: u64,
    last_erase: Option<u64>,
    floor: u64,
    retired: Option<(u64, Timestamp)>,
    l0: u32,
    retiring: u64,
    /// The table's custody index: its groups ascending, `None` for any group but `custody_excluding`'s.
    custody: Option<Vec<CustodyGroup>>,
    /// Empty where `custody` lists the groups: the groups ascending that every live file of the table excludes.
    custody_excluding: Vec<CustodyGroup>,
    /// The revocations that still taint a live file, by position ascending.
    revocations: Vec<(u64, CustodyGroup)>,
    pub(super) page: WireRef,
}

/// The revocations a top page records for a table: by position strictly ascending.
fn revocations_of_wire(revocations: Vec<(u64, CustodyGroup)>) -> Result<Vec<Revocation>> {
    if revocations.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
        return Err(corrupt("A catalog table's custody revocations are not in position order"));
    }
    Ok(revocations.into_iter().map(|(at, group)| Revocation::recorded(Version(at), group)).collect())
}

/// The custody index a top page records for a table: its listed or excluded groups strictly ascending and within the
/// listed bound, and never both.
fn custody_of_wire(groups: Option<Vec<CustodyGroup>>, excluding: Vec<CustodyGroup>) -> Result<CustodyIndex> {
    let bounded = |groups: &[CustodyGroup]| groups.len() <= rtdb_format::CUSTODY_INDEX_GROUPS && groups.windows(2).all(|pair| pair[0] < pair[1]);
    if !bounded(&excluding) || groups.as_deref().is_some_and(|groups| !bounded(groups) || !excluding.is_empty()) {
        return Err(corrupt("A catalog table's custody index is unordered, past its bound, or both lists and excludes"));
    }
    Ok(match groups {
        Some(groups) => CustodyIndex::of(groups),
        None => CustodyIndex::any_excluding(excluding.into_iter().collect()),
    })
}
