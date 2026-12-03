//! The paged Merkle catalog (3-storage-engine §2.7). A top page holds the fold image, the schema and, per table, the
//! `TableCat` scalars and the reference of its table page; a table page lists its leaf pages by IID partition prefix; a
//! leaf page holds that prefix's `live` and `life` entries. Every reference carries its page's digest, so `σ_cat` is the
//! top page's digest.
//!
//! Page names come from a counter in the top page, so a delta is exactly the pages named since the previous image.
//! Leaf and table pages use `LEAF_PAGE_SEQ`'s subspace of the incarnation's names and top pages `TOP_PAGE_SEQ`'s, keyed
//! by the `through` of the `Announce` that names them ([`root_name`]); data files must not be named in either.

use std::{collections::{BTreeMap, HashMap}, sync::{Arc, Weak}};

use bytes::Bytes;
use imbl::OrdMap;
use parking_lot::Mutex;
use rtdb_fold::{digest::{CatalogMetadata, sigma_cat}, intake::Watermarks};
use rtdb_format::{PublishRecord, catalog::TableEntry, keys::TableSlug, log::proto::publication};
use rtdb_storage::{ObjectKey, ObjectStore, reclaim::kernel::{Edge, Name}};
use rtdb_trie::{ClassMask, FileMeta, select_point};
use rtdb_types::{
    Anomaly, Iid, MemoryBudget, MemoryReservation, Result, TableRef, Timestamp,
    kernel::{Coord, Digest, Incarnation, KeyName, ObjectName, ObjectRef, Pos, Src},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::publish::{CatalogEvent, CatalogRefusal, Decision, Leaf, Life, LiveFile, TableCat, TableRetirement};
use crate::{TableCatalog, TableMeta, fold_meta::FoldMeta};

pub const LEAF_PAGE_SEQ: u64 = 1 << 63;
pub const TOP_PAGE_SEQ: u64 = 3 << 62;
const PAGE_FORMAT: u32 = 2;

/// The object key a catalog page is stored under.
pub fn page_key(name: &ObjectName) -> Result<ObjectKey> {
    let incarnation: String = name.incarnation.0.iter().map(|byte| format!("{byte:02x}")).collect();
    ObjectKey::new(format!("catalog/{incarnation}/{:016x}", name.seq))
        .map_err(|error| Anomaly::fault("rtdb.catalog/page-key", error.to_string()))
}

/// The name of the top page an `Announce` with `through` names: the root's transaction id is its cut.
pub fn root_name(incarnation: Incarnation, through: Pos) -> ObjectName { ObjectName { incarnation, seq: TOP_PAGE_SEQ | through.0 } }

/// The pages written since an earlier catalog image, ending with the new top page, and `σ_cat`.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogDelta {
    pub pages: Vec<(ObjectName, Bytes)>,
    pub top: Digest,
}

impl CatalogDelta {
    /// The reference an `Announce` names as its root.
    pub fn root(&self) -> Option<ObjectRef> { self.pages.last().map(|(name, _)| ObjectRef { name: *name, digest: self.top }) }

    /// Direct edges of the pages written by this delta, authenticated by their recorded parent references.
    pub fn life_edges(&self) -> Result<BTreeMap<ObjectName, Vec<Edge>>> {
        let Some(root) = self.root() else { return Ok(BTreeMap::new()) };
        let pages: BTreeMap<_, _> = self.pages.iter().map(|(name, bytes)| (*name, bytes)).collect();
        if pages.len() != self.pages.len() {
            return Err(corrupt("A catalog delta repeats a page name"));
        }
        let top: TopPage = delta_page(&pages, PageRef { name: root.name, digest: root.digest })?
            .ok_or_else(|| corrupt("A catalog delta does not contain its root"))?;
        let mut edges = BTreeMap::new();
        let tables: Vec<_> = top.tables.into_iter().map(|table| table.page.into_ref()).collect();
        let meta_pages = match top.fold_meta {
            TopMeta::Inline(_) => Vec::new(),
            TopMeta::Paged(pages) => pages.into_iter().map(WireRef::into_ref).collect(),
        };
        let root_children = tables.iter().chain(&meta_pages).copied().map(PageRef::edge).collect();
        edges.insert(root.name, root_children);
        for page in meta_pages {
            if delta_page::<MetaPage>(&pages, page)?.is_some() {
                edges.insert(page.name, Vec::new());
            }
        }
        for table in tables {
            let Some(page): Option<TablePage> = delta_page(&pages, table)? else { continue };
            let leaves: Vec<_> = page.leaves.into_iter().map(|(_, leaf)| leaf.into_ref()).collect();
            edges.insert(table.name, leaves.iter().copied().map(PageRef::edge).collect());
            for leaf in leaves {
                let Some(page): Option<LeafPage> = delta_page(&pages, leaf)? else { continue };
                edges.insert(leaf.name, page.life_edges()?);
            }
        }
        if edges.len() != pages.len() {
            return Err(corrupt("A catalog delta contains a page outside its root"));
        }
        Ok(edges)
    }
}

/// Fold metadata the top page carries beside the per-table catalog, and which `σ_cat` binds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldImage {
    /// The position of the last source batch folded.
    pub intake_hw: u64,
    pub history_floor: u64,
    /// The system time of the last source batch folded.
    pub t_through: i64,
    /// The high-water coordinate `(t, ord)` of each external intake source, by its id.
    pub external_intake: BTreeMap<String, (i64, u64)>,
    /// The reference digest of each armed key, by `(domain, generation)`.
    pub armed: BTreeMap<(Digest, u64), Digest>,
    /// How many live objects are sealed under each incarnation key generation, by `(incarnation, generation)`: the
    /// image names a generation for its files exactly when it counts one here. One entry per generation not yet drained.
    pub sealed: BTreeMap<(Digest, u64), u64>,
    /// The generations the image's pages may be sealed under, by `(incarnation, generation)`.
    pub pages: std::collections::BTreeSet<(Digest, u64)>,
}

impl FoldImage {
    /// The intake high-water marks: the source's at `(t_through, intake_hw)`, then each external source's.
    pub fn intake(&self) -> Watermarks {
        let source = (Src::Source, Coord { t: Timestamp(self.t_through), ord: self.intake_hw });
        let external = self.external_intake.iter()
            .map(|(id, (t, ord))| (Src::External(id.clone()), Coord { t: Timestamp(*t), ord: *ord }));
        Watermarks::from_checkpoint(std::iter::once(source).chain(external).collect())
    }

    /// The generations the image's live files are sealed under.
    pub fn sealed_keys(&self) -> impl Iterator<Item = KeyName> + '_ {
        self.sealed.keys().map(|(domain, generation)| KeyName { domain: Incarnation(*domain), generation: *generation })
    }

    /// The generations the image's pages may be sealed under.
    pub fn page_keys(&self) -> impl Iterator<Item = KeyName> + '_ {
        self.pages.iter().map(|(domain, generation)| KeyName { domain: Incarnation(*domain), generation: *generation })
    }

    fn count_sealed(&mut self, changes: BTreeMap<(Digest, u64), i64>) {
        for (key, change) in changes {
            let count = self.sealed.get(&key).copied().unwrap_or(0).saturating_add_signed(change);
            if count == 0 { self.sealed.remove(&key); } else { self.sealed.insert(key, count); }
        }
    }

    pub fn armed_keys(&self) -> BTreeMap<KeyName, Digest> {
        self.armed.iter().map(|((domain, generation), reference)| (KeyName { domain: Incarnation(*domain), generation: *generation }, *reference))
            .collect()
    }
}

/// The serialized `FoldMeta`: inline in the top page while it is small, otherwise split over pages the top page names.
#[derive(Clone, Debug, Default)]
struct MetaImage {
    bytes: Arc<Vec<u8>>,
    pages: Vec<PageRef>,
}

const INLINE_META_BYTES: usize = if cfg!(test) { 16 } else { 64 << 10 };
const META_PAGE_BYTES: usize = if cfg!(test) { 32 } else { 256 << 10 };

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct PageRef { name: ObjectName, digest: Digest }

impl PageRef {
    fn edge(self) -> Edge {
        Edge { name: Name::Obj(self.name), digest: self.digest }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Scalars {
    flushed: Pos,
    last_write: Pos,
    last_erase: Option<Pos>,
    floor: Pos,
    retired: Option<TableRetirement>,
    l0: u32,
    retiring: u64,
}

/// A table's resident leaves: the fold state and the page each leaf is stored as.
#[derive(Debug)]
struct TableBody {
    cat: TableCat,
    leaves: OrdMap<Vec<u8>, PageRef>,
}

#[derive(Clone, Debug)]
struct TableSlot {
    scalars: Scalars,
    page: PageRef,
    body: Option<Arc<TableBody>>,
}

#[derive(Clone)]
struct PageStore(Arc<dyn ObjectStore>);

impl std::fmt::Debug for PageStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("PageStore") }
}

/// The catalog root a holder installs, folds and announces. Scalars stay in memory for every table; leaves are resident
/// only for tables changed since install or loaded through [`BoundedCatalog::tries`], and are otherwise read through the
/// [`PageCache`].
#[derive(Clone, Debug)]
pub struct BoundedCatalog {
    store: PageStore,
    incarnation: Incarnation,
    at: Pos,
    next_page: u64,
    fold: FoldImage,
    fold_meta: MetaImage,
    schema: Arc<TableCatalog>,
    tables: OrdMap<TableRef, TableSlot>,
    cache: Arc<PageCache>,
}

/// The per-table file view handed to scans and point reads: the table's live files.
#[derive(Debug)]
pub struct TableTries {
    table: TableRef,
    files: Vec<FileMeta>,
    /// The descriptor each of `files` was published with, in the same order.
    descriptors: Vec<Arc<publication::File>>,
    /// The lowest position each of `files` holds rows of, in the same order.
    firsts: Vec<Pos>,
    /// The position each of `files` was admitted at, in the same order.
    admitted: Vec<Pos>,
    last_erase: Option<Pos>,
}

impl TableTries {
    fn of(table: &TableRef, body: Option<&TableBody>) -> Self {
        let live = || body.into_iter().flat_map(|body| body.cat.live_files());
        let life = |file: &LiveFile| body.and_then(|body| body.cat.life_of(&file.meta().object.name));
        Self { table: table.clone(), files: live().map(|file| file.meta().clone()).collect(),
            descriptors: live().map(|file| Arc::clone(file.descriptor())).collect(),
            firsts: live().map(|file| life(file).map_or(Pos(0), |life| life.first)).collect(),
            admitted: live().map(|file| life(file).map_or(Pos(0), |life| life.admitted)).collect(),
            last_erase: body.and_then(|body| body.cat.last_erase) }
    }
    pub fn table(&self) -> &TableRef { &self.table }
    pub fn files(&self) -> &[FileMeta] { &self.files }
    /// The descriptor of each of [`TableTries::files`], in the same order.
    pub fn descriptors(&self) -> &[Arc<publication::File>] { &self.descriptors }
    /// The lowest position each of [`TableTries::files`] holds rows of, in the same order.
    pub fn firsts(&self) -> &[Pos] { &self.firsts }
    /// Whether each of [`TableTries::files`] was admitted before the table's last erase, and so may still hold rows it
    /// erased (DEC-E8, with every file's summary opaque), in the same order.
    pub fn tainted(&self) -> impl Iterator<Item = bool> + '_ {
        self.admitted.iter().map(|admitted| self.last_erase.is_some_and(|erase| *admitted < erase))
    }
    /// The files a point read of `iid` probes under `class`.
    pub fn select_point(&self, iid: Iid, class: ClassMask) -> Vec<&FileMeta> { select_point(&self.files, iid, class) }
}

impl BoundedCatalog {
    pub fn empty(incarnation: Incarnation, schema: TableCatalog, store: &Arc<dyn ObjectStore>, cache: Arc<PageCache>) -> Self {
        Self { store: PageStore(Arc::clone(store)), incarnation, at: Pos(0), next_page: 0, fold: FoldImage::default(), fold_meta: MetaImage::default(),
            schema: Arc::new(schema), tables: OrdMap::new(), cache }
    }

    /// Installs the image an `Announce` names: `root` is `root_name(incarnation, announce.through)` and the announced digest.
    pub async fn install(root: ObjectRef, store: &Arc<dyn ObjectStore>, cache: Arc<PageCache>) -> Result<Self> {
        if root.name.seq & TOP_PAGE_SEQ != TOP_PAGE_SEQ {
            return Err(Anomaly::incorrect("rtdb.catalog/root-name", "A catalog root is named in the top-page subspace"));
        }
        let bytes = fetch(store, PageRef { name: root.name, digest: root.digest }).await?;
        let top: TopPage = decode(&bytes)?;
        if top.format != PAGE_FORMAT || top.incarnation != root.name.incarnation.0 {
            return Err(corrupt("The catalog root belongs to another incarnation or page format"));
        }
        let entries = top.entries.into_iter()
            .map(|(oid, table, slug)| Ok(TableEntry { oid, table, slug: TableSlug::recorded(slug)? }))
            .collect::<Result<Vec<_>>>()?;
        let schema = TableCatalog::from_schema(entries, top.stats.into_iter().collect())?;
        let tables = top.tables.into_iter().map(|wire| {
            let scalars = Scalars {
                flushed: Pos(wire.flushed), last_write: Pos(wire.last_write), last_erase: wire.last_erase.map(Pos),
                floor: Pos(wire.floor), retired: wire.retired.map(|(at, as_of)| TableRetirement { at: Pos(at), as_of }),
                l0: wire.l0, retiring: wire.retiring,
            };
            (wire.table, TableSlot { scalars, page: wire.page.into_ref(), body: None })
        }).collect();
        let fold_meta = match top.fold_meta {
            TopMeta::Inline(bytes) => MetaImage { bytes: Arc::new(bytes), pages: Vec::new() },
            TopMeta::Paged(pages) => {
                let pages: Vec<PageRef> = pages.into_iter().map(WireRef::into_ref).collect();
                let mut bytes = Vec::new();
                for page in &pages {
                    let MetaPage { bytes: chunk } = decode(&fetch(store, *page).await?)?;
                    bytes.extend_from_slice(&chunk);
                }
                MetaImage { bytes: Arc::new(bytes), pages }
            }
        };
        Ok(Self { store: PageStore(Arc::clone(store)), incarnation: root.name.incarnation, at: Pos(top.at), next_page: top.next_page, fold: top.fold,
            fold_meta, schema: Arc::new(schema), tables, cache })
    }

    /// Every page `root` reaches: the top page, its fold-metadata pages, and each table page with its leaf pages.
    /// Leaf pages are named by their table page and never fetched, and a table page is read from `cache` when resident,
    /// so the walk holds one table page's references at a time.
    pub fn reachable_pages(root: ObjectRef, store: &Arc<dyn ObjectStore>, cache: Arc<PageCache>)
        -> impl futures::Stream<Item = Result<ObjectName>> + Send + 'static
    {
        let store = Arc::clone(store);
        let walk = ReachWalk { root: Some(root), ready: Vec::new(), tables: Vec::new().into_iter() };
        futures::stream::try_unfold(walk, move |walk| {
            let (store, cache) = (Arc::clone(&store), Arc::clone(&cache));
            async move { walk.step(&store, &cache).await }
        })
    }

    /// The image a fork child writes under `child`: pages it names from here on are `child`'s, and every page it leaves
    /// untouched keeps naming the stored page of the image it was forked from.
    /// So the child's first `write_delta`, from this image, writes only the pages changed since the fork and its top page.
    /// The image must be one whose pages are all stored, as an installed one's are.
    pub fn reincarnate(&self, child: Incarnation) -> Self {
        Self { incarnation: child, next_page: 0, ..self.clone() }
    }

    /// The image an `Announce` journalled under `key` names, its pages sealed under `key` when written.
    /// Pages are create-only, so moving them to a new generation takes new names: the first announce under a later
    /// generation of an incarnation the image's pages are already sealed under renames every page, loading each table,
    /// and the image then counts only `key` for its pages. Any other announce adds `key` to the generations it counts.
    /// Holder and replay both derive the announced image through this, so it is a function of the image and `key`.
    pub async fn sealed_under(&self, key: KeyName) -> Result<Self> {
        let entry = (key.domain.0, key.generation);
        let mut next = self.clone();
        if !self.fold.pages.iter().any(|(domain, generation)| *domain == entry.0 && *generation < entry.1) {
            next.fold.pages.insert(entry);
            return Ok(next);
        }
        for table in self.tables.keys() {
            let body = match self.resident(table) {
                Ok(Some(body)) => body,
                _ => self.load(table).await?,
            };
            let mut leaves = OrdMap::new();
            for (prefix, leaf) in body.cat.leaves.iter() {
                leaves.insert(prefix.clone(), next.name_page(&LeafPage::of(leaf)));
            }
            let page = next.name_page(&TablePage::of(&leaves));
            let slot = next.tables.get_mut(table).expect("a table of the image");
            slot.page = page;
            slot.body = Some(Arc::new(TableBody { cat: body.cat.clone(), leaves }));
        }
        let chunks: Vec<Vec<u8>> = self.fold_meta.bytes.chunks(META_PAGE_BYTES).take(self.fold_meta.pages.len()).map(<[u8]>::to_vec).collect();
        let pages = chunks.into_iter().map(|bytes| next.name_page(&MetaPage { bytes })).collect();
        next.fold_meta = MetaImage { bytes: Arc::clone(&self.fold_meta.bytes), pages };
        next.fold.pages = [entry].into();
        Ok(next)
    }

    pub fn incarnation(&self) -> Incarnation { self.incarnation }
    /// The position of the last event folded.
    pub fn at(&self) -> Pos { self.at }
    pub fn fold(&self) -> &FoldImage { &self.fold }
    pub fn table_catalog(&self) -> &Arc<TableCatalog> { &self.schema }
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> { self.tables.keys() }
    pub fn flushed(&self, table: &TableRef) -> Option<Pos> { self.tables.get(table).map(|slot| slot.scalars.flushed) }
    pub fn last_write(&self, table: &TableRef) -> Option<Pos> { self.tables.get(table).map(|slot| slot.scalars.last_write) }
    pub fn last_erase(&self, table: &TableRef) -> Option<Pos> { self.tables.get(table)?.scalars.last_erase }

    pub fn history_floor(&self, table: &TableRef) -> Option<Pos> {
        self.tables.get(table).map(|slot| slot.scalars.floor)
    }

    /// `image_complete` (FL-3(a)): every table's last write is flushed, and nothing is flushed past `through`.
    pub fn image_complete(&self, through: Pos) -> bool {
        self.tables.values().all(|slot| slot.scalars.last_write <= slot.scalars.flushed && slot.scalars.flushed <= through)
    }

    pub fn with_fold(&self, fold: FoldImage) -> Self { Self { fold, ..self.clone() } }
    pub fn with_table_catalog(&self, schema: Arc<TableCatalog>) -> Self { Self { schema, ..self.clone() } }
    /// The catalog recording `meta` as its fold metadata; past `INLINE_META_BYTES` it is written as pages under the top page.
    pub fn with_fold_meta(&self, meta: &FoldMeta) -> Result<Self> {
        // Self-describing, so the fields `FoldMeta` skips while empty decode as their defaults.
        let mut bytes = Vec::new();
        ciborium::into_writer(meta, &mut bytes).map_err(|error| Anomaly::fault("rtdb.catalog/fold-meta", error.to_string()))?;
        if *self.fold_meta.bytes == bytes { return Ok(self.clone()); }
        let mut next = self.clone();
        let pages = if bytes.len() <= INLINE_META_BYTES { Vec::new() } else {
            bytes.chunks(META_PAGE_BYTES).map(|chunk| next.name_page(&MetaPage { bytes: chunk.to_vec() })).collect()
        };
        next.fold_meta = MetaImage { bytes: Arc::new(bytes), pages };
        Ok(next)
    }
    /// The fold metadata of the installed image, if one was recorded.
    pub fn fold_meta(&self) -> Result<Option<FoldMeta>> {
        if self.fold_meta.bytes.is_empty() { return Ok(None); }
        ciborium::from_reader(self.fold_meta.bytes.as_slice()).map(Some).map_err(|error| corrupt(error.to_string()))
    }

    /// `σ_cat`: what an `Announce` names as `fold`, binding the top page with the intake high-water marks, the history
    /// floor and the armed keys the top page carries, so replay to the same position reproduces it.
    pub fn fold_digest(&self) -> Digest {
        sigma_cat(&CatalogMetadata {
            catalog: self.top_digest(), intake: &self.fold.intake(), history_floor: Pos(self.fold.history_floor),
            armed: &self.fold.armed_keys(),
        })
    }

    pub fn l0_count(&self, table: &TableRef) -> u32 { self.tables.get(table).map_or(0, |slot| slot.scalars.l0) }

    pub fn decide(&self, at: Pos, record: &PublishRecord) -> Decision {
        match self.table_cat(&record.publication().table) {
            Ok(cat) => cat.decide(at, record),
            Err(refusal) => refusal.0,
        }
    }

    pub fn step(&self, at: Pos, e: &CatalogEvent) -> std::result::Result<Self, CatalogRefusal> {
        let mut next = self.clone();
        next.at = at;
        match e {
            CatalogEvent::Publish(record) => {
                let table = &record.publication().table;
                let cat = self.table_cat(table)?.publish(at, record)?;
                next.put_table(table, cat);
            }
            CatalogEvent::Removed(names) => {
                let mut changed = Vec::new();
                for (table, _) in self.tables.iter() {
                    let cat = self.table_cat(table)?;
                    if let Some(name) = names.iter().find(|name| cat.live_file(name).is_some()) {
                        return Err(CatalogRefusal(Decision::RemovedLive(*name)));
                    }
                    if names.iter().any(|name| cat.life_of(name).is_some()) { changed.push((table.clone(), cat)); }
                }
                for (table, cat) in changed {
                    let cat = cat.remove(names)?;
                    next.put_table(&table, cat);
                }
            }
            CatalogEvent::BatchTouch { tables, at } => {
                for table in tables {
                    next.ensure_table(table);
                    next.edit_scalars(table, |scalars| Scalars { last_write: (*at).max(scalars.last_write), ..scalars });
                }
            }
            CatalogEvent::Erase { scope, at } => {
                next.ensure_table(&scope.table);
                next.edit_scalars(&scope.table, |scalars| Scalars { last_erase: Some(*at), ..scalars });
            }
            CatalogEvent::Advance => {}
            CatalogEvent::Floor(floor) => {
                for table in self.tables.keys() {
                    next.edit_scalars(table, |scalars| Scalars {
                        floor: scalars.floor.max(*floor),
                        ..scalars
                    });
                }
            }
            CatalogEvent::TableFloor { table, through } => {
                if *through > at {
                    return Err(CatalogRefusal(Decision::FloorBeyondCut { floor: *through, at }));
                }
                next.ensure_table(table);
                next.edit_scalars(table, |scalars| Scalars {
                    floor: scalars.floor.max(*through),
                    ..scalars
                });
            }
            CatalogEvent::RetireTables(batch) => {
                let retirement = TableRetirement { at, as_of: batch.as_of() };
                for table in batch.tables() { next.retire_table(table, retirement)?; }
            }
        }
        Ok(next)
    }

    pub(crate) async fn step_loaded(
        &self,
        at: Pos,
        event: &CatalogEvent,
    ) -> Result<std::result::Result<Self, CatalogRefusal>> {
        let table = match event {
            CatalogEvent::Publish(record) => &record.publication().table,
            CatalogEvent::RetireTables(batch) => {
                let retirement = TableRetirement { at, as_of: batch.as_of() };
                let mut next = self.clone();
                for table in batch.tables() {
                    if next.retirement(table).is_some() { continue; }
                    if let Some(body) = self.load_resident(table).await? {
                        next.tables.get_mut(table).expect("loaded table").body = Some(body);
                    }
                    if let Err(refusal) = next.retire_table(table, retirement) {
                        return Ok(Err(refusal));
                    }
                }
                next.at = at;
                return Ok(Ok(next));
            }
            CatalogEvent::Removed(names) => return self.remove_loaded(at, names).await,
            _ => return Ok(self.step(at, event)),
        };
        let mut candidate = self.clone();
        if let Some(body) = self.load_resident(table).await? {
            candidate.tables.get_mut(table).expect("loaded table").body = Some(body);
        }
        Ok(candidate.step(at, event))
    }

    /// The table's first ordered retirement, available without reading its file pages.
    pub fn retirement(&self, table: &TableRef) -> Option<TableRetirement> {
        self.tables.get(table)?.scalars.retired
    }

    pub(crate) fn retired_tables(&self) -> impl Iterator<Item = (&TableRef, Timestamp)> {
        self.tables.iter().filter_map(|(table, slot)| Some((table, slot.scalars.retired?.as_of)))
    }

    fn retire_table(&mut self, table: &TableRef, retirement: TableRetirement) -> std::result::Result<(), CatalogRefusal> {
        if self.retirement(table).is_none() {
            let cat = self.table_cat(table)?.retire(retirement);
            self.put_table(table, cat);
        }
        Ok(())
    }

    async fn remove_loaded(
        &self,
        at: Pos,
        names: &[ObjectName],
    ) -> Result<std::result::Result<Self, CatalogRefusal>> {
        let mut next = self.clone();
        for table in self.tables.keys() {
            let Some(body) = self.load_resident(table).await? else { continue };
            if !names.iter().any(|name| {
                body.cat.life_of(name).is_some() || body.cat.live_file(name).is_some()
            }) {
                continue;
            }
            let cat = match body.cat.remove(names) {
                Ok(cat) => cat,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let slot = next.tables.get_mut(table).expect("loaded table");
            let Scalars { flushed, last_write, last_erase, floor, retired, .. } = slot.scalars;
            slot.body = Some(body);
            next.put_table(table, TableCat { flushed, last_write, last_erase, floor, retired, ..cat });
        }
        next.at = at;
        Ok(Ok(next))
    }

    async fn load_resident(&self, table: &TableRef) -> Result<Option<Arc<TableBody>>> {
        match self.resident(table) {
            Ok(body) => Ok(body),
            Err(_) => self.load(table).await.map(Some),
        }
    }

    /// Loads the table's leaf pages into the cache if absent; the TrieCatalog view for scans and point reads.
    pub async fn tries(&self, table: &TableRef) -> Result<Arc<TableTries>> {
        if !self.tables.contains_key(table) { return Ok(Arc::new(TableTries::of(table, None))); }
        let body = match self.resident(table) {
            Ok(Some(body)) => body,
            _ => self.load(table).await?,
        };
        Ok(Arc::new(TableTries::of(table, Some(body.as_ref()))))
    }

    /// Whether `decide` and `step` can fold an event of `table` without loading its leaves first.
    pub fn is_resident(&self, table: &TableRef) -> bool {
        !self.tables.contains_key(table) || matches!(self.resident(table), Ok(Some(_)))
    }

    /// The table's file view if its leaves are resident now, without loading them; a table the catalog does not hold
    /// has no files.
    pub fn resident_tries(&self, table: &TableRef) -> Option<Arc<TableTries>> {
        if !self.tables.contains_key(table) { return Some(Arc::new(TableTries::of(table, None))); }
        let body = self.resident(table).ok().flatten()?;
        Some(Arc::new(TableTries::of(table, Some(body.as_ref()))))
    }

    /// The pages named since `since`, ending with the top page named for the transaction cut `through` an `Announce`
    /// will name. A flush's own `Publish` records lie above its cut, so `at()` may exceed `through`.
    pub fn write_delta(&self, since: &BoundedCatalog, through: Pos) -> Result<CatalogDelta> {
        if since.incarnation != self.incarnation || since.next_page > self.next_page {
            return Err(Anomaly::incorrect("rtdb.catalog/delta-base", "A catalog delta must start from an earlier image of the same catalog"));
        }
        if through.0 & TOP_PAGE_SEQ != 0 {
            return Err(Anomaly::incorrect("rtdb.catalog/root-cut", "A catalog root's cut exceeds the top-page name space"));
        }
        let fresh = |page: &PageRef| page.name.incarnation == self.incarnation && page.name.seq & !LEAF_PAGE_SEQ >= since.next_page;
        let mut pages = Vec::new();
        for slot in self.tables.values() {
            if !fresh(&slot.page) { continue; }
            let body = slot.body.as_ref().ok_or_else(|| Anomaly::fault("rtdb.catalog/delta", "A changed table's leaves are not resident"))?;
            for (prefix, page) in body.leaves.iter().filter(|(_, page)| fresh(page)) {
                let leaf = body.cat.leaves.get(prefix).ok_or_else(|| Anomaly::fault("rtdb.catalog/delta", "A leaf page has no leaf"))?;
                pages.push((page.name, encode(&LeafPage::of(leaf))?));
            }
            pages.push((slot.page.name, encode(&TablePage::of(&body.leaves))?));
        }
        for (chunk, page) in self.fold_meta.bytes.chunks(META_PAGE_BYTES).zip(&self.fold_meta.pages).filter(|(_, page)| fresh(page)) {
            pages.push((page.name, encode(&MetaPage { bytes: chunk.to_vec() })?));
        }
        let (top, digest) = self.top_page()?;
        pages.push((root_name(self.incarnation, through), top));
        Ok(CatalogDelta { pages, top: digest })
    }

    pub fn top_digest(&self) -> Digest { self.top_page().map_or([0; 32], |(_, digest)| digest) }

    fn top_page(&self) -> Result<(Bytes, Digest)> {
        let top = TopPage {
            format: PAGE_FORMAT, incarnation: self.incarnation.0, at: self.at.0, next_page: self.next_page,
            fold: self.fold.clone(),
            fold_meta: if self.fold_meta.pages.is_empty() { TopMeta::Inline(self.fold_meta.bytes.as_ref().clone()) }
                else { TopMeta::Paged(self.fold_meta.pages.iter().copied().map(WireRef::of).collect()) },
            entries: self.schema.entries().map(|entry| (entry.oid, entry.table.clone(), entry.slug.as_str().to_owned())).collect(),
            stats: self.schema.tables().iter().map(|(table, meta)| (table.clone(), meta.clone())).collect(),
            tables: self.tables.iter().map(|(table, slot)| TopTable {
                table: table.clone(), flushed: slot.scalars.flushed.0, last_write: slot.scalars.last_write.0,
                last_erase: slot.scalars.last_erase.map(|pos| pos.0), floor: slot.scalars.floor.0,
                retired: slot.scalars.retired.map(|retirement| (retirement.at.0, retirement.as_of)),
                l0: slot.scalars.l0, retiring: slot.scalars.retiring,
                page: WireRef::of(slot.page),
            }).collect(),
        };
        let bytes = encode(&top)?;
        let digest = sha256(&bytes);
        Ok((bytes, digest))
    }

    fn resident(&self, table: &TableRef) -> std::result::Result<Option<Arc<TableBody>>, CatalogRefusal> {
        let Some(slot) = self.tables.get(table) else { return Ok(None); };
        if let Some(body) = &slot.body { return Ok(Some(Arc::clone(body))); }
        self.cache.table(&slot.page).map(Some).ok_or_else(|| CatalogRefusal(Decision::NotResident(table.clone())))
    }

    /// The table's fold state: its resident leaves under its current scalars.
    fn table_cat(&self, table: &TableRef) -> std::result::Result<TableCat, CatalogRefusal> {
        let Some(slot) = self.tables.get(table) else { return Ok(TableCat::default()); };
        let leaves = self.resident(table)?.map(|body| body.cat.leaves.clone()).unwrap_or_default();
        let Scalars { flushed, last_write, last_erase, floor, retired, .. } = slot.scalars;
        Ok(TableCat { leaves, flushed, last_write, last_erase, floor, retired })
    }

    async fn load(&self, table: &TableRef) -> Result<Arc<TableBody>> {
        let store = &self.store.0;
        let slot = &self.tables[table];
        let page: TablePage = decode(&fetch(store, slot.page).await?)?;
        let mut cat = TableCat {
            leaves: OrdMap::new(), flushed: slot.scalars.flushed, last_write: slot.scalars.last_write,
            last_erase: slot.scalars.last_erase, floor: slot.scalars.floor, retired: slot.scalars.retired,
        };
        let mut leaves = OrdMap::new();
        let mut bytes = 0usize;
        for (prefix, wire) in page.leaves {
            let reference = wire.into_ref();
            let raw = fetch(store, reference).await?;
            bytes = bytes.saturating_add(raw.len());
            let leaf: LeafPage = decode(&raw)?;
            cat.leaves.insert(prefix.clone(), Arc::new(leaf.into_leaf()?));
            leaves.insert(prefix, reference);
        }
        let body = Arc::new(TableBody { cat, leaves });
        self.cache.insert_table(slot.page, &body, bytes);
        Ok(body)
    }

    fn ensure_table(&mut self, table: &TableRef) {
        if self.tables.contains_key(table) { return; }
        let body = TableBody { cat: TableCat::default(), leaves: OrdMap::new() };
        let page = self.name_page(&TablePage::of(&body.leaves));
        self.tables.insert(table.clone(), TableSlot { scalars: Scalars::default(), page, body: Some(Arc::new(body)) });
    }

    fn edit_scalars(&mut self, table: &TableRef, edit: impl FnOnce(Scalars) -> Scalars) {
        if let Some(slot) = self.tables.get_mut(table) { slot.scalars = edit(slot.scalars); }
    }

    /// Installs a table's new fold state, naming a fresh page for every leaf that changed and for the table page.
    fn put_table(&mut self, table: &TableRef, cat: TableCat) {
        self.ensure_table(table);
        let previous = self.resident(table).ok().flatten();
        let mut leaves = OrdMap::new();
        for (prefix, leaf) in cat.leaves.iter() {
            let unchanged = previous.as_ref().and_then(|body| {
                let old = body.cat.leaves.get(prefix)?;
                Arc::ptr_eq(old, leaf).then(|| body.leaves.get(prefix).copied()).flatten()
            });
            let page = match unchanged {
                Some(page) => page,
                None => self.name_page(&LeafPage::of(leaf)),
            };
            leaves.insert(prefix.clone(), page);
        }
        self.fold.count_sealed(cat.sealed_changes(previous.as_ref().map(|body| &body.cat)));
        let page = self.name_page(&TablePage::of(&leaves));
        let slot = self.tables.get_mut(table).expect("ensured table");
        slot.scalars = Scalars {
            flushed: cat.flushed, last_write: cat.last_write, last_erase: cat.last_erase, floor: cat.floor, retired: cat.retired,
            l0: cat.l0_count(), retiring: cat.retiring() as u64,
        };
        slot.page = page;
        slot.body = Some(Arc::new(TableBody { cat, leaves }));
    }

    fn name_page<T: Serialize>(&mut self, page: &T) -> PageRef {
        let name = ObjectName { incarnation: self.incarnation, seq: LEAF_PAGE_SEQ | self.next_page };
        self.next_page += 1;
        let digest = sha256(&encode(page).expect("catalog pages are plain data and always encode"));
        PageRef { name, digest }
    }
}

struct ReachWalk {
    root: Option<ObjectRef>,
    ready: Vec<ObjectName>,
    tables: std::vec::IntoIter<PageRef>,
}

impl ReachWalk {
    async fn step(mut self, store: &Arc<dyn ObjectStore>, cache: &PageCache) -> Result<Option<(ObjectName, Self)>> {
        loop {
            if let Some(name) = self.ready.pop() { return Ok(Some((name, self))); }
            if let Some(root) = self.root.take() {
                if root.name.seq & TOP_PAGE_SEQ != TOP_PAGE_SEQ {
                    return Err(Anomaly::incorrect("rtdb.catalog/root-name", "A catalog root is named in the top-page subspace"));
                }
                let top: TopPage = decode(&fetch(store, PageRef { name: root.name, digest: root.digest }).await?)?;
                if top.format != PAGE_FORMAT || top.incarnation != root.name.incarnation.0 {
                    return Err(corrupt("The catalog root belongs to another incarnation or page format"));
                }
                if let TopMeta::Paged(pages) = top.fold_meta {
                    self.ready.extend(pages.into_iter().map(|page| page.into_ref().name));
                }
                self.ready.push(root.name);
                self.tables = top.tables.into_iter().map(|table| table.page.into_ref()).collect::<Vec<_>>().into_iter();
                continue;
            }
            let Some(table) = self.tables.next() else { return Ok(None); };
            self.ready = match cache.table(&table) {
                Some(body) => body.leaves.values().map(|page| page.name).collect(),
                None => {
                    let page: TablePage = decode(&fetch(store, table).await?)?;
                    page.leaves.into_iter().map(|(_, leaf)| leaf.into_ref().name).collect()
                }
            };
            self.ready.push(table.name);
        }
    }
}

/// An LRU of decoded table leaves, bounded in the bytes of the pages they were decoded from. A table whose leaves a
/// caller still holds stays reachable after eviction, so a view taken by `tries` keeps deciding against the same state.
/// Each cached page holds a reservation on the cache's share of the holder's memory budget; when the budget has no
/// room, the cache evicts, and a page it still cannot fit is left uncached rather than refused.
#[derive(Debug)]
pub struct PageCache {
    share: Arc<MemoryBudget>,
    inner: Mutex<CacheInner>,
}

#[derive(Debug, Default)]
struct CacheInner {
    bytes: usize,
    tick: u64,
    entries: HashMap<PageRef, CachedTable>,
    order: BTreeMap<u64, PageRef>,
    held: HashMap<PageRef, Weak<TableBody>>,
}

#[derive(Debug)]
struct CachedTable { body: Arc<TableBody>, _charge: Arc<MemoryReservation>, bytes: usize, last: u64 }

impl CacheInner {
    fn evict_oldest(&mut self) -> bool {
        let Some((_, oldest)) = self.order.pop_first() else { return false; };
        if let Some(evicted) = self.entries.remove(&oldest) { self.bytes -= evicted.bytes; }
        true
    }
}

impl PageCache {
    /// `share` is the cache's scope of the holder's budget; its limit is the cache's size.
    pub fn new(share: Arc<MemoryBudget>) -> Arc<Self> { Arc::new(Self { share, inner: Mutex::default() }) }
    pub fn retained_bytes(&self) -> usize { self.inner.lock().bytes }

    fn table(&self, reference: &PageRef) -> Option<Arc<TableBody>> {
        let mut inner = self.inner.lock();
        inner.tick += 1;
        let tick = inner.tick;
        if let Some(entry) = inner.entries.get_mut(reference) {
            let body = Arc::clone(&entry.body);
            let previous = std::mem::replace(&mut entry.last, tick);
            inner.order.remove(&previous);
            inner.order.insert(tick, *reference);
            return Some(body);
        }
        inner.held.get(reference).and_then(Weak::upgrade)
    }

    fn insert_table(&self, reference: PageRef, body: &Arc<TableBody>, bytes: usize) {
        let mut inner = self.inner.lock();
        inner.held.retain(|_, weak| weak.strong_count() > 0);
        inner.held.insert(reference, Arc::downgrade(body));
        if bytes > self.share.limit_bytes() || inner.entries.contains_key(&reference) { return; }
        while inner.bytes + bytes > self.share.limit_bytes() {
            if !inner.evict_oldest() { break; }
        }
        let charge = loop {
            if let Some(charge) = self.share.try_reserve(bytes) { break charge; }
            if !inner.evict_oldest() { return; }
        };
        inner.tick += 1;
        let tick = inner.tick;
        inner.order.insert(tick, reference);
        inner.entries.insert(reference, CachedTable { body: Arc::clone(body), _charge: charge, bytes, last: tick });
        inner.bytes += bytes;
    }
}

#[derive(Serialize, Deserialize)]
struct WireRef { incarnation: Digest, seq: u64, digest: Digest }

impl WireRef {
    fn of(page: PageRef) -> Self { Self { incarnation: page.name.incarnation.0, seq: page.name.seq, digest: page.digest } }
    fn into_ref(self) -> PageRef {
        PageRef { name: ObjectName { incarnation: Incarnation(self.incarnation), seq: self.seq }, digest: self.digest }
    }
}

#[derive(Serialize, Deserialize)]
struct TopTable {
    table: TableRef,
    flushed: u64,
    last_write: u64,
    last_erase: Option<u64>,
    floor: u64,
    retired: Option<(u64, Timestamp)>,
    l0: u32,
    retiring: u64,
    page: WireRef,
}

#[derive(Serialize, Deserialize)]
struct TopPage {
    format: u32,
    incarnation: Digest,
    at: u64,
    next_page: u64,
    fold: FoldImage,
    fold_meta: TopMeta,
    entries: Vec<(u32, TableRef, String)>,
    stats: Vec<(TableRef, TableMeta)>,
    tables: Vec<TopTable>,
}

#[derive(Serialize, Deserialize)]
enum TopMeta { Inline(Vec<u8>), Paged(Vec<WireRef>) }

#[derive(Serialize, Deserialize)]
struct MetaPage { bytes: Vec<u8> }

#[derive(Serialize, Deserialize)]
struct TablePage { leaves: Vec<(Vec<u8>, WireRef)> }

impl TablePage {
    fn of(leaves: &OrdMap<Vec<u8>, PageRef>) -> Self {
        Self { leaves: leaves.iter().map(|(prefix, page)| (prefix.clone(), WireRef::of(*page))).collect() }
    }
}

#[derive(Serialize, Deserialize)]
struct WireLife { incarnation: Digest, seq: u64, admitted: u64, removed: Option<u64>, first: u64 }

#[derive(Serialize, Deserialize)]
struct LeafPage {
    /// The canonical descriptor body of each live file; its `FileMeta` is projected from it on load.
    live: Vec<Vec<u8>>,
    life: Vec<WireLife>,
}

impl LeafPage {
    fn life_edges(&self) -> Result<Vec<Edge>> {
        let mut edges = BTreeMap::new();
        for body in &self.live {
            let descriptor = publication::File::decode_descriptor_body(body)?;
            for object in [descriptor.data.as_ref(), descriptor.metadata.as_ref()].into_iter()
                .chain(descriptor.artefacts.iter().map(|file| file.object.as_ref()))
            {
                let object = object.ok_or_else(|| corrupt("A live catalog descriptor lacks an object"))?;
                let name: ObjectName = object.name.clone()
                    .ok_or_else(|| corrupt("A live catalog object lacks its name"))?.try_into()?;
                let digest: Digest = object.sha256.as_deref().and_then(|bytes| bytes.try_into().ok())
                    .ok_or_else(|| corrupt("A live catalog object lacks its full digest"))?;
                if edges.insert(name, digest).is_some_and(|existing| existing != digest) {
                    return Err(corrupt("One catalog object has conflicting digests"));
                }
            }
        }
        Ok(edges.into_iter().map(|(name, digest)| Edge { name: Name::Obj(name), digest }).collect())
    }

    fn of(leaf: &Leaf) -> Self {
        Self {
            live: leaf.live.values().map(|file| file.descriptor().descriptor_body()).collect(),
            life: leaf.life.iter().map(|(name, life)| WireLife {
                incarnation: name.incarnation.0, seq: name.seq, admitted: life.admitted.0, removed: life.removed.map(|pos| pos.0),
                first: life.first.0,
            }).collect(),
        }
    }

    fn into_leaf(self) -> Result<Leaf> {
        let mut leaf = Leaf::default();
        for body in self.live {
            let file = LiveFile::new(publication::File::decode_descriptor_body(&body)?)
                .map_err(|error| corrupt(format!("A catalog leaf holds an invalid file descriptor: {error}")))?;
            leaf.live.insert(file.meta().object.name, file);
        }
        for life in self.life {
            leaf.life.insert(ObjectName { incarnation: Incarnation(life.incarnation), seq: life.seq },
                Life { admitted: Pos(life.admitted), removed: life.removed.map(Pos), first: Pos(life.first) });
        }
        Ok(leaf)
    }
}

fn delta_page<T: for<'de> Deserialize<'de>>(
    pages: &BTreeMap<ObjectName, &Bytes>,
    page: PageRef,
) -> Result<Option<T>> {
    let Some(bytes) = pages.get(&page.name) else { return Ok(None) };
    if sha256(bytes) != page.digest {
        return Err(corrupt("A catalog delta page does not match its parent digest"));
    }
    decode(bytes).map(Some)
}

async fn fetch(store: &Arc<dyn ObjectStore>, page: PageRef) -> Result<Bytes> {
    let bytes = store.get(&page_key(&page.name)?).await?;
    if sha256(&bytes) != page.digest { return Err(corrupt("A catalog page does not match the digest its parent records")); }
    Ok(bytes)
}

fn encode<T: Serialize>(value: &T) -> Result<Bytes> {
    bincode::serialize(value).map(Bytes::from).map_err(|error| Anomaly::fault("rtdb.catalog/page-encode", error.to_string()))
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    bincode::deserialize(bytes).map_err(|error| corrupt(error.to_string()))
}

fn sha256(bytes: &[u8]) -> Digest { Sha256::digest(bytes).into() }

fn corrupt(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.catalog/corrupt-page", message.to_string()).with_kind(rtdb_types::AnomalyKind::CorruptObject)
}

#[cfg(test)]
mod tests {
    use rtdb_format::envelope::chained::DropTableBatch;
    use rtdb_storage::MemoryStore;
    use rtdb_types::kernel::Publication;

    use super::*;

    fn incarnation() -> Incarnation { Incarnation([3; 32]) }
    fn table() -> TableRef { TableRef::new("public", "docs") }
    fn output(seq: u64) -> ObjectRef { ObjectRef { name: ObjectName { incarnation: incarnation(), seq }, digest: [seq as u8; 32] } }
    fn l0(seq: u64) -> publication::File {
        publication::File {
            data: Some(publication::PhysicalObject { sealed: None,
                name: Some(output(seq).name.into()), sha256: Some(output(seq).digest.to_vec()), length: Some(1), version: None,
            }),
            trie_key: Some(rtdb_format::keys::TrieKey::l0(rtdb_types::kernel::Pos(seq)).unwrap().to_string()),
            ..Default::default()
        }
    }
    fn flush(lo: u64, hi: u64, out: u64) -> CatalogEvent {
        let publication = Publication { table: table(), base: Pos(hi), inputs: vec![], tail: Some((Pos(lo), Pos(hi))),
            outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None };
        CatalogEvent::Publish(rtdb_format::PublishRecord::new(&publication, vec![l0(out)]).unwrap())
    }

    async fn written(catalog: &BoundedCatalog, since: &BoundedCatalog, store: &Arc<dyn ObjectStore>) -> ObjectRef {
        let delta = catalog.write_delta(since, catalog.at()).unwrap();
        for (name, bytes) in &delta.pages { store.put(&page_key(name).unwrap(), bytes.clone()).await.unwrap(); }
        assert_eq!(delta.top, catalog.top_digest());
        assert_eq!(delta.root().unwrap().name, root_name(catalog.incarnation(), catalog.at()));
        delta.root().unwrap()
    }

    #[tokio::test]
    async fn retire_batch_with_a_missing_later_table_page_leaves_the_first_table_live() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(0)));
        let later = TableRef::new("public", "later");
        let publication = Publication {
            table: later.clone(), base: Pos(1), inputs: vec![], tail: Some((Pos(0), Pos(1))),
            outputs: vec![output(200)], drop_markers_below: None, absorbs_erase: None,
        };
        let record = rtdb_format::PublishRecord::new(&publication, vec![l0(200)]).unwrap();
        let catalog = empty.step(Pos(2), &flush(0, 1, 100)).unwrap()
            .step(Pos(3), &CatalogEvent::Publish(record)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let cold = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(0))).await.unwrap();
        let missing_page = cold.tables[&later].page;
        store.delete(&page_key(&missing_page.name).unwrap()).await.unwrap();

        let event = CatalogEvent::RetireTables(DropTableBatch::new(vec![table(), later.clone()], Timestamp(0)).unwrap());
        let error = cold.step_loaded(Pos(4), &event).await.unwrap_err();
        assert!(error.is(rtdb_types::AnomalyKind::MissingObject));
        assert_eq!(cold.top_digest(), root.digest);
        assert!(cold.retirement(&table()).is_none());
        assert!(cold.retirement(&later).is_none());
        assert_eq!(cold.tries(&table()).await.unwrap().files(), &[rtdb_format::file_meta(&l0(100)).unwrap()]);
    }

    #[test]
    fn cached_pages_are_charged_to_the_budget_and_a_full_budget_evicts_instead_of_refusing() {
        let budget = MemoryBudget::new(10);
        let cache = PageCache::new(budget.scope_with_limit(8));
        let page = |seq| { let page = output(seq); PageRef { name: page.name, digest: page.digest } };
        let body = || Arc::new(TableBody { cat: TableCat::default(), leaves: OrdMap::new() });
        cache.insert_table(page(1), &body(), 4);
        assert_eq!((cache.retained_bytes(), budget.used_bytes()), (4, 4), "the cache's bytes are the budget's");

        let _other = budget.reserve(4).unwrap();
        cache.insert_table(page(2), &body(), 4);
        assert_eq!((cache.retained_bytes(), budget.used_bytes()), (4, 8), "the cache evicted to fit beside the other reservation");
        assert!(cache.table(&page(1)).is_none());
        assert!(cache.table(&page(2)).is_some());

        let _rest = budget.reserve(2).unwrap();
        cache.insert_table(page(3), &body(), 5);
        assert_eq!((cache.retained_bytes(), budget.used_bytes()), (0, 6), "a page that cannot fit even after eviction stays uncached");
    }

    #[test]
    fn page_cache_entries_match_the_complete_page_reference() {
        let cache = PageCache::new(MemoryBudget::new(1));
        let table_page = output(7);
        let original = PageRef {
            name: table_page.name,
            digest: table_page.digest,
        };
        let other = PageRef {
            digest: [9; 32],
            ..original
        };
        let body = Arc::new(TableBody {
            cat: TableCat::default(),
            leaves: OrdMap::new(),
        });
        cache.insert_table(original, &body, 1);

        assert!(Arc::ptr_eq(&cache.table(&original).unwrap(), &body));
        assert!(cache.table(&other).is_none());

        let replacement = output(8);
        let replacement_body = Arc::new(TableBody {
            cat: TableCat::default(),
            leaves: OrdMap::new(),
        });
        cache.insert_table(
            PageRef {
                name: replacement.name,
                digest: replacement.digest,
            },
            &replacement_body,
            1,
        );
        assert!(Arc::ptr_eq(&cache.table(&original).unwrap(), &body));
        assert!(cache.table(&other).is_none());
    }

    #[tokio::test]
    async fn catalog_delta_life_edges_follow_each_captured_roots_live_descriptors() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(1 << 20)));
        let publish = |sequence: u64, base: Pos, tail, inputs| {
            let mut file = l0(sequence);
            let metadata = output(sequence + 1_000);
            file.metadata = Some(publication::PhysicalObject { sealed: None,
                name: Some(metadata.name.into()),
                sha256: Some(metadata.digest.to_vec()),
                length: Some(32),
                version: None,
            });
            let publication = Publication {
                table: table(), base, inputs, tail, outputs: vec![output(sequence)],
                drop_markers_below: None, absorbs_erase: None,
            };
            CatalogEvent::Publish(rtdb_format::PublishRecord::new(&publication, vec![file]).unwrap())
        };
        let first = empty.step(Pos(2), &publish(100, Pos(1), Some((Pos(0), Pos(1))), vec![])).unwrap();
        let replaced = first.step(Pos(3), &publish(101, Pos(2), None, vec![output(100).name])).unwrap();
        for (delta, sequence) in [
            (first.write_delta(&empty, Pos(1)).unwrap(), 100),
            (replaced.write_delta(&first, Pos(2)).unwrap(), 101),
        ] {
            let root = delta.root().unwrap();
            let graph = delta.life_edges().unwrap();
            let Name::Obj(table) = &graph[&root.name][0].name else { unreachable!() };
            let Name::Obj(leaf) = &graph[table][0].name else { unreachable!() };
            assert_eq!(graph[leaf], [
                PageRef { name: output(sequence).name, digest: output(sequence).digest }.edge(),
                PageRef { name: output(sequence + 1_000).name, digest: output(sequence + 1_000).digest }.edge(),
            ]);
        }
    }

    #[test]
    fn catalog_delta_life_edges_retain_fold_metadata_pages_across_deltas() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(0)));
        let catalog = empty.with_fold_meta(&FoldMeta::new([1; 16])).unwrap();
        let first = catalog.write_delta(&empty, Pos(1)).unwrap();
        let second = catalog.write_delta(&catalog, Pos(2)).unwrap();
        let first_edges = first.life_edges().unwrap();
        let second_edges = second.life_edges().unwrap();
        let children = &first_edges[&first.root().unwrap().name];
        assert!(!children.is_empty());
        assert_eq!(&second_edges[&second.root().unwrap().name], children);
        assert_eq!(first_edges.len(), 1 + children.len());
        assert_eq!(second_edges.len(), 1);
    }

    #[tokio::test]
    async fn publish_counts_sealed_objects_per_generation_and_retire_drains_them_after_reopen() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(
            incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(0)),
        );
        let mut catalog = empty.clone();
        let sealed = |seq: u64, generation: u64| {
            let mut file = l0(seq);
            file.data.as_mut().unwrap().sealed =
                Some(publication::SealedUnder { incarnation: Some(incarnation().0.to_vec()), generation: Some(generation) });
            file
        };
        for seq in 1..=200u64 {
            let publication = Publication { table: table(), base: Pos(seq), inputs: vec![], tail: Some((Pos(seq - 1), Pos(seq))),
                outputs: vec![output(seq)], drop_markers_below: None, absorbs_erase: None };
            let record = rtdb_format::PublishRecord::new(&publication, vec![sealed(seq, 1 + seq / 101)]).unwrap();
            catalog = catalog.step(Pos(seq + 1), &CatalogEvent::Publish(record)).unwrap();
        }
        let expected = BTreeMap::from([((incarnation().0, 1), 100), ((incarnation().0, 2), 100)]);
        assert_eq!(catalog.fold().sealed, expected);

        let root = written(&catalog, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(0))).await.unwrap();
        assert_eq!(reopened.fold().sealed, expected);
        assert!(!reopened.is_resident(&table()));
        let retire = CatalogEvent::RetireTables(DropTableBatch::new(vec![table()], Timestamp(0)).unwrap());
        let retired = reopened.step_loaded(Pos(202), &retire).await.unwrap().unwrap();
        assert!(retired.fold().sealed.is_empty());
    }

    #[tokio::test]
    async fn catalog_history_floor_is_monotone_and_scoped_to_its_table() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(
            incarnation(),
            TableCatalog::default(),
            &store,
            PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let retained = table();
        let other = TableRef::new("public", "archive");
        let catalog = empty
            .step(
                Pos(1),
                &CatalogEvent::BatchTouch {
                    tables: vec![other.clone()],
                    at: Pos(1),
                },
            )
            .unwrap()
            .step(
                Pos(3),
                &CatalogEvent::TableFloor {
                    table: retained.clone(),
                    through: Pos(2),
                },
            )
            .unwrap()
            .step(
                Pos(4),
                &CatalogEvent::TableFloor {
                    table: retained.clone(),
                    through: Pos(1),
                },
            )
            .unwrap();

        let future_cut = CatalogEvent::TableFloor { table: retained.clone(), through: Pos(6) };
        assert_eq!(catalog.step(Pos(5), &future_cut).unwrap_err(),
            CatalogRefusal(Decision::FloorBeyondCut { floor: Pos(6), at: Pos(5) }));
        let catalog = catalog.step(Pos(5), &CatalogEvent::Advance).unwrap();
        assert_eq!(catalog.at(), Pos(5));
        let root = written(&catalog, &empty, &store).await;
        let restored = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(1 << 20)))
            .await
            .unwrap();
        for view in [&catalog, &restored] {
            assert_eq!(view.history_floor(&retained), Some(Pos(2)));
            assert_eq!(view.history_floor(&other), Some(Pos(0)));
        }
    }

    #[tokio::test]
    async fn removal_checks_cold_tables_and_preserves_every_lifetime_on_refusal() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(0)));
        let live_table = TableRef::new("public", "still_live");
        let live = Publication {
            table: live_table.clone(),
            base: Pos(1),
            inputs: vec![],
            tail: Some((Pos(0), Pos(1))),
            outputs: vec![output(200)],
            drop_markers_below: None,
            absorbs_erase: None,
        };
        let live = CatalogEvent::Publish(rtdb_format::PublishRecord::new(&live, vec![l0(200)]).unwrap());
        let catalog = empty
            .step(Pos(2), &flush(0, 1, 100)).unwrap()
            .step(Pos(3), &live).unwrap()
            .step(Pos(4), &CatalogEvent::RetireTables(DropTableBatch::new(vec![table()], Timestamp(0)).unwrap())).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(0))).await.unwrap();
        assert!(!installed.is_resident(&table()));
        assert!(!installed.is_resident(&live_table));
        let retired = output(100).name;
        let visible = output(200).name;

        let names = CatalogEvent::Removed(vec![retired, visible]);
        let refused = installed.step_loaded(Pos(5), &names).await.unwrap().unwrap_err();
        assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(visible)));
        assert_eq!(installed.top_digest(), root.digest);
        let prior = installed.load_resident(&table()).await.unwrap().unwrap();
        assert!(prior.cat.life_of(&retired).is_some());

        let names = CatalogEvent::Removed(vec![retired]);
        let removed = installed.step_loaded(Pos(5), &names).await.unwrap().unwrap();
        let current = removed.load_resident(&table()).await.unwrap().unwrap();
        assert!(current.cat.life_of(&retired).is_none());
        assert!(!removed.is_resident(&live_table));
        assert_eq!(removed.at(), Pos(5));
    }

    #[tokio::test]
    async fn an_installed_root_restores_the_catalog_and_a_delta_rewrites_only_changed_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, Arc::clone(&cache));
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.top_digest(), first.top_digest(), "PR-1: the image round-trips");
        assert_eq!(installed.l0_count(&table()), 1);
        let CatalogEvent::Publish(next) = flush(1, 2, 101) else { unreachable!() };
        assert_eq!(installed.decide(Pos(3), &next), Decision::NotResident(table()));
        assert!(installed.resident_tries(&table()).is_none(), "an installed table's leaves are read only on demand");
        let tries = installed.tries(&table()).await.unwrap();
        assert_eq!(tries.files().len(), 1);
        assert_eq!(tries.descriptors()[0].as_ref(), &l0(100), "a leaf page keeps the descriptor a file was published with");

        let second = installed.step(Pos(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(3) }).unwrap()
            .step(Pos(4), &flush(1, 3, 101)).unwrap();
        let delta = second.write_delta(&installed, Pos(4)).unwrap();
        assert_eq!(delta.pages.len(), 3, "one changed leaf, its table page and the top page");
        assert!(second.image_complete(Pos(4)));
        assert!(!second.step(Pos(5), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(5) }).unwrap().image_complete(Pos(5)));
    }

    #[tokio::test]
    async fn a_fork_child_writes_only_the_pages_changed_since_the_fork_under_its_own_incarnation() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(1 << 20)));
        let other = TableRef::new("public", "other");
        let parent = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table(), other.clone()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&parent, &empty, &store).await;

        let child = Incarnation([4; 32]);
        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let forked = installed.reincarnate(child);
        installed.tries(&table()).await.unwrap();
        let unchanged = forked.write_delta(&forked, Pos(2)).unwrap();
        assert_eq!(unchanged.pages.iter().map(|(name, _)| *name).collect::<Vec<_>>(), [root_name(child, Pos(2))],
            "an untouched fork writes only its top page");

        let loaded = BoundedCatalog { cache: Arc::clone(&installed.cache), ..forked.clone() };
        let next = loaded.step(Pos(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(3) }).unwrap()
            .step(Pos(4), &flush(1, 3, 101)).unwrap();
        let delta = next.write_delta(&forked, Pos(4)).unwrap();
        assert_eq!(delta.pages.len(), 3, "the changed leaf, its table page and the top page");
        assert!(delta.pages.iter().all(|(name, _)| name.incarnation == child), "the child names every page it writes");
        for (name, bytes) in &delta.pages { store.put(&page_key(name).unwrap(), bytes.clone()).await.unwrap(); }

        let reopened = BoundedCatalog::install(delta.root().unwrap(), &store, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(reopened.incarnation(), child);
        assert_eq!(reopened.top_digest(), next.top_digest());
        assert_eq!(reopened.tries(&table()).await.unwrap().files().len(), 2);
        assert!(reopened.tries(&other).await.unwrap().files().is_empty(), "an untouched table reads the parent's page");
        let reached = BoundedCatalog::reachable_pages(delta.root().unwrap(), &store, PageCache::new(MemoryBudget::new(0)));
        let reached: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(reached).await.unwrap();
        assert!(reached.iter().any(|name| name.incarnation == incarnation()), "the child still reaches the parent's pages");
    }

    #[tokio::test]
    async fn the_first_announce_under_a_later_generation_renames_every_page_and_counts_only_that_generation() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = || PageCache::new(MemoryBudget::new(1 << 20));
        let (first, second) = (KeyName { domain: incarnation(), generation: 1 }, KeyName { domain: incarnation(), generation: 2 });
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, cache());
        let flushed = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap()
            .sealed_under(first).await.unwrap();
        assert_eq!(flushed.fold().page_keys().collect::<Vec<_>>(), [first]);
        let root = written(&flushed, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(0))).await.unwrap();
        assert_eq!(installed.sealed_under(first).await.unwrap().top_digest(), installed.top_digest(),
            "an announce under a generation the pages already count changes nothing");

        let next = installed.step(Pos(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(3) }).unwrap()
            .step(Pos(4), &flush(1, 3, 101)).unwrap();
        let rotated = next.sealed_under(second).await.unwrap();
        assert_eq!(rotated.fold().page_keys().collect::<Vec<_>>(), [second]);
        assert_eq!(rotated.top_digest(), next.sealed_under(second).await.unwrap().top_digest(), "holder and replay derive one image");
        assert_eq!(rotated.sealed_under(second).await.unwrap().top_digest(), rotated.top_digest());
        let reached: std::collections::BTreeSet<_> = BoundedCatalog::reachable_pages(written(&rotated, &installed, &store).await, &store, cache())
            .try_collect().await.unwrap();
        let before: std::collections::BTreeSet<_> = BoundedCatalog::reachable_pages(root, &store, cache()).try_collect().await.unwrap();
        assert!(reached.is_disjoint(&before), "no page of the rotated root keeps a name written under the earlier generation");
        assert_eq!(rotated.tries(&table()).await.unwrap().files().len(), 2);

        let child = Incarnation([4; 32]);
        let forked = rotated.reincarnate(child).sealed_under(KeyName { domain: child, generation: 1 }).await.unwrap();
        assert_eq!(forked.fold().page_keys().collect::<Vec<_>>(), [second, KeyName { domain: child, generation: 1 }],
            "a fork child's pages keep counting the parent's generation until the child's own rotation");
    }

    #[tokio::test]
    async fn reachable_pages_name_every_page_of_a_root_and_none_of_a_superseded_top() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(1 << 20)));
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let first_delta = first.write_delta(&empty, first.at()).unwrap();
        let root = written(&first, &empty, &store).await;
        let reach = |root, cache| BoundedCatalog::reachable_pages(root, &store, cache).try_collect::<std::collections::BTreeSet<_>>();
        let pages: std::collections::BTreeSet<_> = first_delta.pages.iter().map(|(name, _)| *name).collect();
        assert_eq!(reach(root, PageCache::new(MemoryBudget::new(0))).await.unwrap(), pages, "a fresh walk reads table pages from the store");

        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let installed = BoundedCatalog { cache: Arc::clone(&cache), ..installed };
        installed.tries(&table()).await.unwrap();
        let second = installed.step(Pos(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(3) }).unwrap()
            .step(Pos(4), &flush(1, 3, 101)).unwrap();
        let next = written(&second, &installed, &store).await;
        let reached = reach(next, cache).await.unwrap();
        assert!(reached.contains(&next.name) && !reached.contains(&root.name), "a superseded top page is not reached");
        for name in &reached { assert!(store.get(&page_key(name).unwrap()).await.is_ok(), "every reached page is stored"); }
    }

    #[test]
    fn removed_refuses_a_live_name_and_leaves_the_catalog_unchanged() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(1 << 20)))
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let refused = catalog.step(Pos(3), &CatalogEvent::Removed(vec![output(100).name])).unwrap_err();
        assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(output(100).name)));
    }

    #[tokio::test]
    async fn fold_metadata_and_sigma_cat_are_restored_by_install() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(1 << 20)));
        let meta = FoldMeta::new([1; 16]);
        let fold = FoldImage { intake_hw: 2, history_floor: 0, t_through: 5, external_intake: BTreeMap::from([("pg".into(), (4, 2))]),
            armed: BTreeMap::from([(([9; 32], 1), [8; 32])]), sealed: BTreeMap::from([(([7; 32], 2), 3)]),
            pages: std::collections::BTreeSet::from([([6; 32], 3)]) };
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap()
            .with_fold(fold).with_fold_meta(&meta).unwrap();
        assert!(first.fold_meta.pages.len() > 1, "metadata past the inline bound is a subtree of pages");
        assert_eq!(first.with_fold_meta(&meta).unwrap().write_delta(&first, first.at()).unwrap().pages.len(), 1,
            "recording the same metadata again writes only the top page");
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let encode = |meta: &FoldMeta| { let mut bytes = Vec::new(); ciborium::into_writer(meta, &mut bytes).unwrap(); bytes };
        assert_eq!(encode(&installed.fold_meta().unwrap().unwrap()), encode(&meta));
        assert_eq!(installed.fold(), first.fold());
        assert_eq!(installed.fold_digest(), first.fold_digest(), "replay to the same image reproduces sigma_cat");
        assert_ne!(first.fold_digest(), first.top_digest());
        let raised = first.with_fold(FoldImage { history_floor: 1, ..first.fold().clone() });
        assert_ne!(raised.fold_digest(), first.fold_digest());
    }

    #[tokio::test]
    async fn attached_databases_are_restored_by_install_and_covered_by_sigma_cat() {
        use crate::fold_meta::{AttachedConfig, FoldMetaEffect};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(1 << 20)));
        let bare = FoldMeta::new([1; 16]);
        let attached = bare.apply(FoldMetaEffect::AttachDatabase {
            name: "secondary".into(), config: AttachedConfig(rtdb_format::database::proto::DatabaseConfig::default()),
        }).unwrap();
        let stepped = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let without = stepped.with_fold_meta(&bare).unwrap();
        let with = stepped.with_fold_meta(&attached).unwrap();
        assert_ne!(with.fold_digest(), without.fold_digest());

        let root = written(&with, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let restored = installed.fold_meta().unwrap().unwrap();
        assert_eq!(restored.attached_databases().map(|(name, _)| name).collect::<Vec<_>>(), ["secondary"]);
        assert_eq!(installed.fold_digest(), with.fold_digest());
    }

    #[tokio::test]
    async fn the_format_floor_is_restored_by_install_and_covered_by_sigma_cat() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(1 << 20)));
        let bare = FoldMeta::new([1; 16]);
        let stepped = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let without = stepped.with_fold_meta(&bare).unwrap();
        let with = stepped.with_fold_meta(&bare.raise_format_floor(2)).unwrap();
        assert_ne!(with.fold_digest(), without.fold_digest());
        assert_eq!(stepped.with_fold_meta(&bare.raise_format_floor(0)).unwrap().fold_digest(), without.fold_digest(),
            "the first format has one encoding");

        let root = written(&with, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.fold_meta().unwrap().unwrap().format_floor(), 2);
        assert_eq!(installed.fold_digest(), with.fold_digest());
    }

    #[tokio::test]
    async fn a_root_is_named_by_the_cut_its_announce_names() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, PageCache::new(MemoryBudget::new(1 << 20)));
        let catalog = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        assert!(catalog.write_delta(&empty, Pos(TOP_PAGE_SEQ)).is_err());
        let delta = catalog.write_delta(&empty, Pos(1)).unwrap();
        for (name, bytes) in &delta.pages { store.put(&page_key(name).unwrap(), bytes.clone()).await.unwrap(); }
        let root = delta.root().unwrap();
        assert_eq!(root.name, root_name(incarnation(), Pos(1)), "the flush's cut names the root, below its own Publish");
        let installed = BoundedCatalog::install(root, &store, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.at(), Pos(2));
        assert_eq!(installed.top_digest(), catalog.top_digest(), "the cut names the page without changing its digest");
    }
}
