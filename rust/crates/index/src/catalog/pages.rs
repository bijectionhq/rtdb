//! The paged Merkle catalog (3-storage-engine §2.7). A top page holds the fold image, the value-free fold metadata, the
//! references of the schema and stats pages and, per table oid, the `TableCat` scalars and the reference of its table
//! page; a table page lists its leaf pages by IID partition prefix; a leaf page holds that prefix's `live` and `life`
//! entries. Every reference carries its page's digest, so `σ_cat` is the top page's digest.
//!
//! Names are values (a schemaless document's keys become column names), so the top, table and leaf pages hold none:
//! table, column and index names, column types, table definitions, attached databases and pin names live only in the
//! schema page, a catalog page sealed like any other.
//! Statistics derived from values live only in the stats page, sealed the same way: each table's row count and its
//! per-column HLL sketches. They change with every flush and the schema page seldom does, so each is renamed alone.
//!
//! Page names come from a counter in the top page, so a delta is exactly the pages named since the previous image.
//! Leaf and table pages use `LEAF_PAGE_SEQ`'s subspace of the incarnation's names and top pages `TOP_PAGE_SEQ`'s, keyed
//! by the `through` of the `Announce` that names them ([`root_name`]); data files must not be named in either.
//! A top page is stored under its digest as well ([`root_key`]), since a catalog-only announce names a second root at
//! the same `through`; the name carries the digest keyed by the lineage's [`ObjectNameKey`], so it confirms no guess at
//! the page's plaintext.
//!
//! Each table records the key generations its pages may be sealed under. When an announce moves to a later generation,
//! the pages still sealed under an earlier one are re-sealed under new names a bounded number of bytes per root
//! ([`RESEAL_BYTES`]), until no page names an earlier generation.

use std::{collections::{BTreeMap, BTreeSet, HashMap, HashSet}, sync::{Arc, Weak}};

use bytes::Bytes;
use imbl::OrdMap;
use parking_lot::Mutex;
use rtdb_fold::{digest::{CatalogMetadata, sigma_cat}, intake::Watermarks};
use rtdb_format::{PublishRecord, catalog::TableEntry, keys::TableSlug, log::proto::publication};
use rtdb_storage::{ObjectKey, ObjectStore, reclaim::kernel::{Edge, Name}};
use rtdb_trie::FileMeta;
use rtdb_types::{
    Anomaly, LogicalType, MemoryBudget, MemoryReservation, Result, StructFields, TableRef, Timestamp,
    ObjectNameKey, kernel::{Coord, Digest, Incarnation, KeyName, ObjectName, ObjectRef, Pos, Src},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::publish::{CatalogEvent, CatalogRefusal, Decision, Leaf, Life, LiveFile, TableCat, TableRetirement};
use super::publish_step::{accepts_erase_position, covers_cut};
use crate::{TableCatalog, TableMeta, fold_meta::FoldMeta};

pub const LEAF_PAGE_SEQ: u64 = 1 << 63;
pub const TOP_PAGE_SEQ: u64 = 3 << 62;
const PAGE_FORMAT: u32 = 5;

/// The most page bytes one announce re-seals under its generation.
pub const RESEAL_BYTES: usize = if cfg!(test) { 256 } else { 8 << 20 };

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

fn is_top(name: &ObjectName) -> bool { name.seq & TOP_PAGE_SEQ == TOP_PAGE_SEQ }

/// The object key a leaf, table or fold-metadata page is stored under; a top page's is [`root_key`].
pub fn page_key(name: &ObjectName) -> Result<ObjectKey> {
    if is_top(name) {
        return Err(Anomaly::incorrect("rtdb.catalog/page-key", "A top page is stored under its digest"));
    }
    ObjectKey::new(format!("catalog/{}/{:016x}", hex(&name.incarnation.0), name.seq))
        .map_err(|error| Anomaly::fault("rtdb.catalog/page-key", error.to_string()))
}

/// The object key the top page `root` names is stored under, in the lineage `names` keys.
pub fn root_key(root: &ObjectRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if !is_top(&root.name) {
        return Err(Anomaly::incorrect("rtdb.catalog/root-name", "A catalog root is named in the top-page subspace"));
    }
    ObjectKey::new(format!("catalog/{}/{:016x}-{}", hex(&root.name.incarnation.0), root.name.seq, hex(&names.name(&root.digest))))
        .map_err(|error| Anomaly::fault("rtdb.catalog/page-key", error.to_string()))
}

fn stored_key(page: PageRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if is_top(&page.name) { root_key(&ObjectRef { name: page.name, digest: page.digest }, names) } else { page_key(&page.name) }
}

/// The name of the top page an `Announce` with `through` names: the root's transaction id is its cut.
pub fn root_name(incarnation: Incarnation, through: Pos) -> ObjectName { ObjectName { incarnation, seq: TOP_PAGE_SEQ | through.0 } }

/// What one catalog image reaches that a later one does not (`retired_*`), and the reverse (`added_*`), from
/// [`BoundedCatalog::changes_to`]. Pages are named by their stored keys, published objects by their names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogChanges {
    pub retired_pages: BTreeSet<ObjectKey>,
    pub retired_objects: BTreeSet<ObjectName>,
    pub retired_generations: BTreeSet<KeyName>,
    pub added_pages: BTreeSet<ObjectKey>,
    pub added_objects: BTreeSet<ObjectName>,
}

/// A table's page and its leaf pages.
fn table_pages(slot: Option<&TableSlot>, body: Option<&TableBody>) -> HashSet<PageRef> {
    slot.map(|slot| slot.page).into_iter().chain(body.into_iter().flat_map(|body| body.leaves.values().copied())).collect()
}

/// Every object a live file of the table's leaves names: its data, its metadata and each derived file.
fn table_objects(body: Option<&TableBody>) -> BTreeSet<ObjectName> {
    body.into_iter()
        .flat_map(|body| body.cat.leaves.values())
        .flat_map(|leaf| leaf.live.values())
        .flat_map(|file| file.descriptor().object_names().collect::<Vec<_>>())
        .collect()
}

/// The pages written since an earlier catalog image, ending with the new top page, and `σ_cat`.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogDelta {
    pub pages: Vec<(ObjectName, Bytes)>,
    pub top: Digest,
    names: ObjectNameKey,
}

impl CatalogDelta {
    /// The reference an `Announce` names as its root.
    pub fn root(&self) -> Option<ObjectRef> { self.pages.last().map(|(name, _)| ObjectRef { name: *name, digest: self.top }) }

    /// Each page with the object key it is stored under.
    pub fn objects(&self) -> Result<Vec<(ObjectKey, Bytes)>> {
        self.pages.iter().map(|(name, bytes)| Ok((stored_key(PageRef { name: *name, digest: sha256(bytes) }, &self.names)?, bytes.clone()))).collect()
    }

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
        let schema = top.schema.map(WireRef::into_ref);
        let stats = top.stats.map(WireRef::into_ref);
        let root_children = tables.iter().chain(&meta_pages).chain(&schema).chain(&stats).copied().map(PageRef::edge).collect();
        edges.insert(root.name, root_children);
        for page in meta_pages {
            if delta_page::<MetaPage>(&pages, page)?.is_some() {
                edges.insert(page.name, Vec::new());
            }
        }
        if let Some(page) = schema && delta_page::<SchemaPage>(&pages, page)?.is_some() {
            edges.insert(page.name, Vec::new());
        }
        if let Some(page) = stats && delta_page::<StatsPage>(&pages, page)?.is_some() {
            edges.insert(page.name, Vec::new());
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
    pub pages: BTreeSet<(Digest, u64)>,
    /// The generation the image's newest pages were sealed under: the one its last announce named.
    pub sealing: Option<(Digest, u64)>,
    /// Set while some pages are still sealed under a generation other than `sealing`.
    pub resealing: Option<Resealing>,
    /// The history floor folded from the roots announced before this image, in microseconds; `None` before any.
    /// See [`FoldImage::read_floor`].
    #[serde(default)]
    pub readable_from: Option<i64>,
}

/// Pages moving to the generation `(domain, generation)`. A page of the image's own incarnation named at or after `from`
/// is already sealed under that generation; any other page may still be sealed under an earlier one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resealing {
    pub domain: Digest,
    pub generation: u64,
    pub from: u64,
}

impl FoldImage {
    /// The history floor: the earliest system time from which the database's files still hold every version, and so
    /// the earliest a read below the head is served at and the earliest a definition may still be resolved at.
    /// This is the only place the floor is read, and [`FoldImage::fold_announce`] the only place it moves.
    /// It is a function of `Announce` and `HistoryWindow` records alone, never of a clock or a replica's retained
    /// journal, so holder, followers and roots agree on it. Compaction's drop test is to read it too.
    pub fn read_floor(&self) -> Timestamp { self.readable_from.map_or(Timestamp::MIN, Timestamp) }

    /// Folds the `Announce` of a root through `t_through` under the history window `window` and the oldest pin `pin`
    /// then in force: the floor rises to `t_through - window`, or to the pin when that is lower, and never falls, so
    /// widening the window cannot reach back below a definition already evicted, and a pin stops it rising past the
    /// pin's time.
    pub fn fold_announce(&mut self, t_through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>) {
        let window = i64::try_from(window.as_micros()).unwrap_or(i64::MAX);
        let floor = t_through.0.saturating_sub(window).min(pin.map_or(i64::MAX, |pin| pin.0));
        self.readable_from = Some(self.readable_from.map_or(floor, |previous| previous.max(floor)));
    }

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
    /// The generations `pages` are sealed under.
    sealed: BTreeSet<(Digest, u64)>,
}

/// The encoded stats page and the page it is stored as, `None` while no table has counted anything.
#[derive(Clone, Debug, Default)]
struct StatsImage {
    bytes: Bytes,
    page: Option<PageRef>,
    /// The generations `page` may be sealed under.
    sealed: BTreeSet<(Digest, u64)>,
}

/// The encoded schema page and the page it is stored as, `None` while there is no table and no name to record.
#[derive(Clone, Debug, Default)]
struct SchemaImage {
    bytes: Bytes,
    page: Option<PageRef>,
    /// The fold metadata's name-bearing part, CBOR-encoded; empty while it records nothing.
    names: Arc<Vec<u8>>,
    /// The generations `page` may be sealed under.
    sealed: BTreeSet<(Digest, u64)>,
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
    /// The generations the table page and its leaf pages may be sealed under; a page named since the last announce
    /// joins them at the next.
    sealed: BTreeSet<(Digest, u64)>,
}

/// The pages a re-sealing named whose tables are not resident, held until the root naming them is written, with the
/// memory they are charged to.
#[derive(Debug, Default)]
struct Rewrites {
    pages: Vec<(ObjectName, Bytes)>,
    #[allow(dead_code)]
    charges: Vec<Arc<MemoryReservation>>,
}

/// The store pages are read from, with the key of the lineage whose top pages it names.
#[derive(Clone)]
struct PageStore {
    objects: Arc<dyn ObjectStore>,
    names: ObjectNameKey,
}

impl PageStore {
    fn key(&self, page: PageRef) -> Result<ObjectKey> { stored_key(page, &self.names) }

    /// A page by the digest its parent records, which lets the store read it from a zone peer and verify any copy.
    async fn fetch(&self, page: PageRef) -> Result<Bytes> {
        Ok(self.objects.get_expecting(&self.key(page)?, &page.digest).await?)
    }
}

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
    schema_page: SchemaImage,
    stats_page: StatsImage,
    tables: OrdMap<TableRef, TableSlot>,
    cache: Arc<PageCache>,
    /// `next_page` when the last announce sealed the image: pages named from here on are its next announce's.
    announced: u64,
    rewrites: Arc<Rewrites>,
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
    fn of(table: &TableRef, body: Option<&TableBody>, last_erase: Option<Pos>) -> Self {
        let live = || body.into_iter().flat_map(|body| body.cat.live_files());
        let life = |file: &LiveFile| body.and_then(|body| body.cat.life_of(&file.meta().object.name));
        Self { table: table.clone(), files: live().map(|file| file.meta().clone()).collect(),
            descriptors: live().map(|file| Arc::clone(file.descriptor())).collect(),
            firsts: live().map(|file| life(file).map_or(Pos(0), |life| life.first)).collect(),
            admitted: live().map(|file| life(file).map_or(Pos(0), |life| life.admitted)).collect(),
            last_erase }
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
    /// The position each of [`TableTries::files`] was admitted at, in the same order.
    pub fn admitted(&self) -> &[Pos] { &self.admitted }
    /// The table's latest erase, the witness a publication consuming a tainted file names.
    pub fn last_erase(&self) -> Option<Pos> { self.last_erase }
}

impl BoundedCatalog {
    /// `names` keys the names of the top pages this catalog writes: its lineage's [`ObjectNameKey`].
    pub fn empty(incarnation: Incarnation, schema: TableCatalog, store: &Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>) -> Self {
        // A seeded schema's page is named by the first step or fold metadata, so a delta from this image writes it.
        Self { store: PageStore { objects: Arc::clone(store), names }, incarnation, at: Pos(0), next_page: 0, fold: FoldImage::default(),
            fold_meta: MetaImage::default(), schema: Arc::new(schema), schema_page: SchemaImage::default(),
            stats_page: StatsImage::default(), tables: OrdMap::new(), cache,
            announced: 0, rewrites: Arc::default() }
    }

    /// Installs the image an `Announce` names: `root` is `root_name(incarnation, announce.through)` and the announced digest.
    /// `names` is the key of the lineage `root` belongs to.
    pub async fn install(root: ObjectRef, store: &Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>) -> Result<Self> {
        let store = PageStore { objects: Arc::clone(store), names };
        let bytes = store.fetch(PageRef { name: root.name, digest: root.digest }).await?;
        let top: TopPage = decode(&bytes)?;
        if top.format != PAGE_FORMAT || top.incarnation != root.name.incarnation.0 {
            return Err(corrupt("The catalog root belongs to another incarnation or page format"));
        }
        let schema_ref = top.schema.map(WireRef::into_ref);
        let (schema_bytes, page) = match schema_ref {
            Some(reference) => {
                let bytes = store.fetch(reference).await?;
                let page: SchemaPage = decode(&bytes)?;
                (bytes, page)
            }
            None => (Bytes::new(), SchemaPage::default()),
        };
        let stats_ref = top.stats.map(WireRef::into_ref);
        let (stats_bytes, counted) = match stats_ref {
            Some(reference) => {
                let bytes = store.fetch(reference).await?;
                let page: StatsPage = decode(&bytes)?;
                (bytes, page)
            }
            None => (Bytes::new(), StatsPage::default()),
        };
        let mut counts: BTreeMap<u32, StatsTable> = BTreeMap::new();
        for table in counted.tables {
            if let Some(repeated) = counts.insert(table.oid, table) {
                return Err(corrupt(format!("The stats page counts table oid {} twice", repeated.oid)));
            }
        }
        let mut entries = Vec::with_capacity(page.tables.len());
        let mut stats = BTreeMap::new();
        for wire in page.tables {
            if let Some(types) = wire.types {
                let StatsTable { row_count, hlls, .. } = counts.remove(&wire.oid).unwrap_or_default();
                stats.insert(wire.table.clone(), TableMeta {
                    column_types: types.column_types, declared_columns: types.declared_columns, row_count, hlls,
                });
            }
            entries.push(TableEntry { oid: wire.oid, table: wire.table, slug: TableSlug::recorded(wire.slug)? });
        }
        if !counts.is_empty() {
            return Err(corrupt("The stats page counts a table the schema page records no column types for"));
        }
        let by_oid: BTreeMap<u32, TableRef> = entries.iter().map(|entry| (entry.oid, entry.table.clone())).collect();
        if by_oid.len() != entries.len() {
            return Err(corrupt("The schema page names one table oid twice"));
        }
        let schema = TableCatalog::from_schema(entries, stats)?.with_next_oid(page.next_oid);
        let tables = top.tables.into_iter().map(|wire| {
            let table = by_oid.get(&wire.oid).cloned().ok_or_else(|| corrupt("A catalog table's oid is not in its schema page"))?;
            let scalars = Scalars {
                flushed: Pos(wire.flushed), last_write: Pos(wire.last_write), last_erase: wire.last_erase.map(Pos),
                floor: Pos(wire.floor), retired: wire.retired.map(|(at, as_of)| TableRetirement { at: Pos(at), as_of }),
                l0: wire.l0, retiring: wire.retiring,
            };
            Ok((table, TableSlot { scalars, page: wire.page.into_ref(), body: None, sealed: wire.sealed.into_iter().collect() }))
        }).collect::<Result<_>>()?;
        let schema_page = SchemaImage {
            bytes: schema_bytes, page: schema_ref, names: Arc::new(page.names), sealed: top.schema_sealed.into_iter().collect(),
        };
        let stats_page = StatsImage { bytes: stats_bytes, page: stats_ref, sealed: top.stats_sealed.into_iter().collect() };
        let meta_sealed: BTreeSet<_> = top.fold_meta_sealed.into_iter().collect();
        let fold_meta = match top.fold_meta {
            TopMeta::Inline(bytes) => MetaImage { bytes: Arc::new(bytes), pages: Vec::new(), sealed: meta_sealed },
            TopMeta::Paged(pages) => {
                let pages: Vec<PageRef> = pages.into_iter().map(WireRef::into_ref).collect();
                let mut bytes = Vec::new();
                for page in &pages {
                    let MetaPage { bytes: chunk } = decode(&store.fetch(*page).await?)?;
                    bytes.extend_from_slice(&chunk);
                }
                MetaImage { bytes: Arc::new(bytes), pages, sealed: meta_sealed }
            }
        };
        Ok(Self { store, incarnation: root.name.incarnation, at: Pos(top.at), next_page: top.next_page, fold: top.fold,
            fold_meta, schema: Arc::new(schema), schema_page, stats_page, tables, cache, announced: top.next_page,
            rewrites: Arc::default() })
    }

    /// The object key of every page `root` reaches: the top page, its fold-metadata, schema and stats pages, and each
    /// table page with its
    /// leaf pages. Leaf pages are named by their table page and never fetched, and a table page is read from `cache` when
    /// resident, so the walk holds one table page's references at a time.
    /// `names` is the key of the lineage `root` belongs to.
    pub fn reachable_pages(root: ObjectRef, store: &Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>)
        -> impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static
    {
        let store = PageStore { objects: Arc::clone(store), names };
        let walk = ReachWalk { root: Some(root), ready: Vec::new(), tables: Vec::new().into_iter() };
        futures::stream::try_unfold(walk, move |walk| {
            let (store, cache) = (store.clone(), Arc::clone(&cache));
            async move { walk.step(&store, &cache).await }
        })
    }

    /// What `next`, a later image of this catalog or of a fork child reincarnated from it, no longer reaches of what this
    /// image reaches, and what it reaches that this image does not. Neither image's own top page is named.
    /// Both images' pages must be stored. Only the tables whose table page differs are loaded, so the cost follows what
    /// changed between the two rather than the size of the catalog.
    pub async fn changes_to(&self, next: &BoundedCatalog) -> Result<CatalogChanges> {
        let mut changes = CatalogChanges::default();
        let fixed = |catalog: &BoundedCatalog| -> HashSet<PageRef> {
            catalog.fold_meta.pages.iter().copied().chain(catalog.schema_page.page).chain(catalog.stats_page.page).collect()
        };
        let (before, after) = (fixed(self), fixed(next));
        for page in before.difference(&after) {
            changes.retired_pages.insert(self.store.key(*page)?);
        }
        for page in after.difference(&before) {
            changes.added_pages.insert(next.store.key(*page)?);
        }
        let tables: BTreeSet<&TableRef> = self.tables.keys().chain(next.tables.keys()).collect();
        for table in tables {
            let (was, is) = (self.tables.get(table), next.tables.get(table));
            if was.map(|slot| slot.page) == is.map(|slot| slot.page) { continue; }
            let was_body = if was.is_some() { self.load_resident(table).await? } else { None };
            let is_body = if is.is_some() { next.load_resident(table).await? } else { None };
            let (was_pages, is_pages) = (table_pages(was, was_body.as_deref()), table_pages(is, is_body.as_deref()));
            for page in was_pages.difference(&is_pages) {
                changes.retired_pages.insert(self.store.key(*page)?);
            }
            for page in is_pages.difference(&was_pages) {
                changes.added_pages.insert(next.store.key(*page)?);
            }
            let (was_objects, is_objects) = (table_objects(was_body.as_deref()), table_objects(is_body.as_deref()));
            changes.retired_objects.extend(was_objects.difference(&is_objects).copied());
            changes.added_objects.extend(is_objects.difference(&was_objects).copied());
        }
        let generations = |catalog: &BoundedCatalog| -> BTreeSet<KeyName> {
            catalog.fold.sealed_keys().chain(catalog.fold.page_keys()).collect()
        };
        changes.retired_generations = generations(self).difference(&generations(next)).copied().collect();
        Ok(changes)
    }

    /// The image a fork child writes under `child`: pages it names from here on are `child`'s, and every page it leaves
    /// untouched keeps naming the stored page of the image it was forked from.
    /// So the child's first `write_delta`, from this image, writes only the pages changed since the fork and its top page.
    /// The image must be one whose pages are all stored, as an installed one's are.
    pub fn reincarnate(&self, child: Incarnation) -> Self {
        Self { incarnation: child, next_page: 0, announced: 0, ..self.clone() }
    }

    /// The image an `Announce` journalled under `key` names, its pages sealed under `key` when written.
    ///
    /// Every page named since the last announce joins `key`'s pages. Pages are create-only, so moving a page to a new
    /// generation takes a new name: an announce under `key` while some page is sealed under another generation, an
    /// earlier one of this incarnation or one a fork child inherited from its parent, starts re-sealing, and each
    /// announce under `key` then re-seals at most [`RESEAL_BYTES`] of the pages still sealed under another generation,
    /// the tables whose oldest generation is oldest first. Re-sealing ends once no page is sealed under anything but
    /// `key`.
    /// Holder and replay both derive the announced image through this, and the choice depends only on the image and the
    /// stored pages, so it is a function of the image and `key`.
    pub async fn sealed_under(&self, key: KeyName) -> Result<Self> {
        let entry = (key.domain.0, key.generation);
        let mut next = Self { rewrites: Arc::default(), ..self.clone() };
        let (incarnation, announced) = (self.incarnation, self.announced);
        for (table, slot) in &self.tables {
            if slot.page.name.incarnation == incarnation && slot.page.name.seq & !LEAF_PAGE_SEQ >= announced {
                next.tables.get_mut(table).expect("cloned table").sealed.insert(entry);
            }
        }
        if let Some(page) = self.schema_page.page
            && page.name.incarnation == incarnation && page.name.seq & !LEAF_PAGE_SEQ >= announced
        {
            next.schema_page.sealed.insert(entry);
        }
        if let Some(page) = self.stats_page.page
            && page.name.incarnation == incarnation && page.name.seq & !LEAF_PAGE_SEQ >= announced
        {
            next.stats_page.sealed.insert(entry);
        }
        let other = next.page_generations().iter().any(|sealed| *sealed != entry);
        next.fold.resealing = match self.fold.resealing {
            Some(resealing) if (resealing.domain, resealing.generation) == entry => Some(resealing),
            _ if other => Some(Resealing { domain: entry.0, generation: entry.1, from: announced }),
            _ => None,
        };
        if let Some(resealing) = next.fold.resealing {
            next.reseal(resealing, entry).await?;
        }
        let mut pages = next.page_generations();
        pages.insert(entry);
        if pages.len() == 1 {
            next.fold.resealing = None;
        }
        next.fold.pages = pages;
        next.fold.sealing = Some(entry);
        next.announced = next.next_page;
        Ok(next)
    }

    /// Whether an announce under `key` would still re-seal pages.
    pub fn reseal_pending(&self, key: KeyName) -> bool {
        let entry = (key.domain.0, key.generation);
        self.fold.resealing.is_some_and(|resealing| (resealing.domain, resealing.generation) == entry)
            || self.fold.pages.iter().any(|sealed| *sealed != entry)
    }

    /// The generations some page of the image may be sealed under.
    fn page_generations(&self) -> BTreeSet<(Digest, u64)> {
        self.tables.values().flat_map(|slot| slot.sealed.iter().copied()).chain(self.fold_meta.sealed.iter().copied())
            .chain(self.schema_page.sealed.iter().copied()).chain(self.stats_page.sealed.iter().copied()).collect()
    }

    /// Re-seals up to [`RESEAL_BYTES`] of the pages not yet sealed under `entry`. The fold metadata, schema and stats pages are
    /// already in memory and move whole; a table's leaves come from its resident body when it has one and from the store
    /// otherwise, one page at a time, and its table page is renamed with them.
    async fn reseal(&mut self, resealing: Resealing, entry: (Digest, u64)) -> Result<()> {
        if self.fold_meta.sealed.iter().any(|sealed| *sealed != entry) {
            if self.fold_meta.pages.is_empty() {
                self.fold_meta.sealed.clear();
            } else {
                let bytes = Arc::clone(&self.fold_meta.bytes);
                let pages = bytes.chunks(META_PAGE_BYTES).map(|chunk| self.name_page(&MetaPage { bytes: chunk.to_vec() })).collect();
                self.fold_meta = MetaImage { bytes, pages, sealed: [entry].into() };
            }
        }
        if self.schema_page.sealed.iter().any(|sealed| *sealed != entry) {
            if let Some(page) = self.schema_page.page { self.schema_page.page = Some(self.rename(page.digest)); }
            self.schema_page.sealed = [entry].into();
        }
        if self.stats_page.sealed.iter().any(|sealed| *sealed != entry) {
            if let Some(page) = self.stats_page.page { self.stats_page.page = Some(self.rename(page.digest)); }
            self.stats_page.sealed = [entry].into();
        }
        let mut order: Vec<((Digest, u64), TableRef)> = self.tables.iter()
            .filter_map(|(table, slot)| slot.sealed.iter().filter(|sealed| **sealed != entry).min().map(|oldest| (*oldest, table.clone())))
            .collect();
        order.sort();
        let incarnation = self.incarnation;
        let old = |page: &PageRef| page.name.incarnation != incarnation || page.name.seq & !LEAF_PAGE_SEQ < resealing.from;
        let store = self.store.clone();
        let mut rewrites = Rewrites::default();
        let mut spent = 0usize;
        for (_, table) in order {
            if spent >= RESEAL_BYTES { break; }
            let slot = self.tables[&table].clone();
            let refs: Vec<(Vec<u8>, PageRef)> = match &slot.body {
                Some(body) => body.leaves.iter().map(|(prefix, page)| (prefix.clone(), *page)).collect(),
                None => {
                    let page: TablePage = decode(&store.fetch(slot.page).await?)?;
                    page.leaves.into_iter().map(|(prefix, leaf)| (prefix, leaf.into_ref())).collect()
                }
            };
            let mut leaves = OrdMap::new();
            let mut complete = true;
            for (prefix, page) in refs {
                if !old(&page) {
                    leaves.insert(prefix, page);
                    continue;
                }
                if spent >= RESEAL_BYTES {
                    complete = false;
                    leaves.insert(prefix, page);
                    continue;
                }
                let bytes = match &slot.body {
                    Some(body) => encode(&LeafPage::of(body.cat.leaves.get(&prefix)
                        .ok_or_else(|| Anomaly::fault("rtdb.catalog/reseal", "A leaf page has no leaf"))?))?,
                    None => store.fetch(page).await?,
                };
                spent = spent.saturating_add(bytes.len());
                let renamed = self.rename(page.digest);
                if slot.body.is_none() {
                    rewrites.charges.push(self.cache.charge(bytes.len())?);
                    rewrites.pages.push((renamed.name, bytes));
                }
                leaves.insert(prefix, renamed);
            }
            let table_page = TablePage::of(&leaves);
            let encoded = encode(&table_page)?;
            spent = spent.saturating_add(encoded.len());
            let page = self.rename(sha256(&encoded));
            if slot.body.is_none() {
                rewrites.charges.push(self.cache.charge(encoded.len())?);
                rewrites.pages.push((page.name, encoded));
            }
            let next = self.tables.get_mut(&table).expect("a table of the image");
            next.page = page;
            next.body = slot.body.as_ref().map(|body| Arc::new(TableBody { cat: body.cat.clone(), leaves }));
            if complete {
                next.sealed = [entry].into();
            } else {
                next.sealed.insert(entry);
            }
        }
        self.rewrites = Arc::new(rewrites);
        Ok(())
    }

    /// A new name for a page whose bytes are unchanged.
    fn rename(&mut self, digest: Digest) -> PageRef {
        let name = ObjectName { incarnation: self.incarnation, seq: LEAF_PAGE_SEQ | self.next_page };
        self.next_page += 1;
        PageRef { name, digest }
    }

    /// The image without the re-sealed pages it holds for writing, once the root naming them is stored.
    pub fn written(&self) -> Self {
        Self { rewrites: Arc::default(), ..self.clone() }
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

    /// The catalog after the `Announce` of a root through `t_through` is folded under the history window `window` and
    /// the oldest pin `pin`.
    pub fn with_announced(&self, t_through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>) -> Self {
        let mut fold = self.fold.clone();
        fold.fold_announce(t_through, window, pin);
        self.with_fold(fold)
    }

    /// Whether this catalog is `root`'s but for the history floor folded since.
    pub fn is_unchanged_since(&self, root: &Self) -> bool {
        root.with_fold(FoldImage { readable_from: self.fold.readable_from, ..root.fold.clone() }).top_digest() == self.top_digest()
    }
    /// This catalog with the oids `allocated` gave since it was folded, by the transactions its head has staged, so a
    /// table's oid is the one its first transaction took rather than one a `Publish` would allocate.
    pub fn with_allocations_of(&self, allocated: &TableCatalog) -> Result<Self> {
        let schema = self.schema.with_allocations_of(allocated)?;
        if schema == *self.schema { return Ok(self.clone()); }
        let mut next = Self { schema: Arc::new(schema), ..self.clone() };
        next.rename_schema();
        next.rename_stats();
        Ok(next)
    }
    pub fn with_table_catalog(&self, schema: Arc<TableCatalog>) -> Self {
        let mut next = Self { schema, ..self.clone() };
        next.rename_schema();
        next.rename_stats();
        next
    }
    /// The catalog recording `meta` as its fold metadata; past `INLINE_META_BYTES` it is written as pages under the top page.
    /// Its name-bearing part goes to the schema page.
    pub fn with_fold_meta(&self, meta: &FoldMeta) -> Result<Self> {
        let mut next = self.clone();
        let named = meta.named();
        let names = if named.is_empty() { Vec::new() } else { cbor(&named)? };
        let renamed = if *next.schema_page.names != names {
            next.schema_page.names = Arc::new(names);
            next.rename_schema()
        } else {
            next.schema_page.page.is_none() && next.rename_schema()
        };
        if renamed {
            // Written by the announce that sealed the image, under its generation.
            next.schema_page.sealed.extend(self.fold.sealing);
        }
        // Self-describing, so the fields `FoldMeta` skips while empty decode as their defaults.
        let bytes = cbor(meta)?;
        if *self.fold_meta.bytes == bytes { return Ok(next); }
        let pages: Vec<PageRef> = if bytes.len() <= INLINE_META_BYTES { Vec::new() } else {
            bytes.chunks(META_PAGE_BYTES).map(|chunk| next.name_page(&MetaPage { bytes: chunk.to_vec() })).collect()
        };
        // Written by the announce that sealed the image, under its generation.
        let sealed = if pages.is_empty() { BTreeSet::new() } else { self.fold.sealing.into_iter().collect() };
        next.fold_meta = MetaImage { bytes: Arc::new(bytes), pages, sealed };
        Ok(next)
    }
    /// The fold metadata of the installed image, if one was recorded.
    pub fn fold_meta(&self) -> Result<Option<FoldMeta>> {
        if self.fold_meta.bytes.is_empty() { return Ok(None); }
        let meta: FoldMeta = ciborium::from_reader(self.fold_meta.bytes.as_slice()).map_err(|error| corrupt(error.to_string()))?;
        if self.schema_page.names.is_empty() { return Ok(Some(meta)); }
        let named = ciborium::from_reader(self.schema_page.names.as_slice()).map_err(|error| corrupt(error.to_string()))?;
        Ok(Some(meta.with_named(named)))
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

    /// Admits a new publication before the writer appends it. Horizon jobs name all retained files live at their base.
    pub fn decide(&self, at: Pos, record: &PublishRecord) -> Decision {
        let publication = record.publication();
        let cat = match self.published_table(record).and_then(|table| self.table_cat(table)) {
            Ok(cat) => cat,
            Err(refusal) => return refusal.0,
        };
        let decision = cat.decide(at, record);
        if decision == Decision::Applied && publication.horizon.is_some() && let Some(name) = cat.life().filter(|(name, life)| {
            covers_cut(life.admitted.0, life.removed.map(|removed| removed.0), publication.base.0) && !publication.inputs.contains(name)
        }).map(|(name, _)| *name).min() {
            return Decision::HorizonInputMissing(name);
        }
        decision
    }

    pub fn step(&self, at: Pos, e: &CatalogEvent) -> std::result::Result<Self, CatalogRefusal> {
        let mut next = self.clone();
        next.at = at;
        next.require_registered(e.named_tables())?;
        match e {
            CatalogEvent::Publish(record) => {
                let table = self.published_table(record)?;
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
            CatalogEvent::Erase(taint) => {
                let erase = taint.at();
                if !accepts_erase_position(self.at.0, at.0, erase.0) {
                    return Err(CatalogRefusal(Decision::InvalidErasurePosition {
                        erase, applying: at, catalog: self.at,
                    }));
                }
                next.ensure_table(taint.table());
                next.edit_scalars(taint.table(), |scalars| Scalars { last_erase: Some(at), ..scalars });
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
            CatalogEvent::Publish(record) => match self.published_table(record) {
                Ok(table) => table,
                Err(refusal) => return Ok(Err(refusal)),
            },
            CatalogEvent::RetireTables(batch) => {
                let retirement = TableRetirement { at, as_of: batch.as_of() };
                let mut next = self.clone();
                if let Err(refusal) = next.require_registered(event.named_tables()) { return Ok(Err(refusal)); }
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
    /// Whether any table's file lifetimes still name one of `names`, as a `Removed` step reads them: a `Removed`
    /// naming none changes no table.
    pub fn names_any_life(&self, names: &[ObjectName]) -> std::result::Result<bool, CatalogRefusal> {
        for table in self.tables.keys() {
            let cat = self.table_cat(table)?;
            if names.iter().any(|name| cat.life_of(name).is_some()) {
                return Ok(true);
            }
        }
        Ok(false)
    }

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
        let Some(slot) = self.tables.get(table) else { return Ok(Arc::new(TableTries::of(table, None, None))); };
        let body = match self.resident(table) {
            Ok(Some(body)) => body,
            _ => self.load(table).await?,
        };
        Ok(Arc::new(TableTries::of(table, Some(body.as_ref()), slot.scalars.last_erase)))
    }

    /// Whether `decide` and `step` can fold an event of `table` without loading its leaves first.
    pub fn is_resident(&self, table: &TableRef) -> bool {
        !self.tables.contains_key(table) || matches!(self.resident(table), Ok(Some(_)))
    }

    /// The table's file view if its leaves are resident now, without loading them; a table the catalog does not hold
    /// has no files.
    pub fn resident_tries(&self, table: &TableRef) -> Option<Arc<TableTries>> {
        let Some(slot) = self.tables.get(table) else { return Some(Arc::new(TableTries::of(table, None, None))); };
        let body = self.resident(table).ok().flatten()?;
        Some(Arc::new(TableTries::of(table, Some(body.as_ref()), slot.scalars.last_erase)))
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
        let mut pages = self.rewrites.pages.clone();
        let rewritten: std::collections::HashSet<ObjectName> = pages.iter().map(|(name, _)| *name).collect();
        for slot in self.tables.values() {
            if !fresh(&slot.page) || rewritten.contains(&slot.page.name) { continue; }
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
        if let Some(page) = self.schema_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.schema_page.bytes.clone()));
        }
        if let Some(page) = self.stats_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.stats_page.bytes.clone()));
        }
        let (top, digest) = self.top_page()?;
        pages.push((root_name(self.incarnation, through), top));
        Ok(CatalogDelta { pages, top: digest, names: self.store.names.clone() })
    }

    pub fn top_digest(&self) -> Digest { self.top_page().map_or([0; 32], |(_, digest)| digest) }

    fn top_page(&self) -> Result<(Bytes, Digest)> {
        let top = TopPage {
            format: PAGE_FORMAT, incarnation: self.incarnation.0, at: self.at.0, next_page: self.next_page,
            fold: self.fold.clone(),
            fold_meta: if self.fold_meta.pages.is_empty() { TopMeta::Inline(self.fold_meta.bytes.as_ref().clone()) }
                else { TopMeta::Paged(self.fold_meta.pages.iter().copied().map(WireRef::of).collect()) },
            schema: self.schema_page.page.map(WireRef::of),
            schema_sealed: self.schema_page.sealed.iter().copied().collect(),
            stats: self.stats_page.page.map(WireRef::of),
            stats_sealed: self.stats_page.sealed.iter().copied().collect(),
            tables: self.tables.iter().map(|(table, slot)| Ok(TopTable {
                oid: self.schema.entry(table).map(|entry| entry.oid)
                    .ok_or_else(|| Anomaly::fault("rtdb.catalog/unregistered-table", format!("The catalog table {table} has no oid")))?,
                flushed: slot.scalars.flushed.0, last_write: slot.scalars.last_write.0,
                last_erase: slot.scalars.last_erase.map(|pos| pos.0), floor: slot.scalars.floor.0,
                retired: slot.scalars.retired.map(|retirement| (retirement.at.0, retirement.as_of)),
                l0: slot.scalars.l0, retiring: slot.scalars.retiring,
                page: WireRef::of(slot.page), sealed: slot.sealed.iter().copied().collect(),
            })).collect::<Result<_>>()?,
            fold_meta_sealed: self.fold_meta.sealed.iter().copied().collect(),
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
    /// The table a publication names by its oid, which the registry resolves; a publication carries no table name.
    pub fn published_table(&self, record: &PublishRecord) -> std::result::Result<&TableRef, CatalogRefusal> {
        let oid = record.publication().table_oid;
        self.schema.table_of(oid).ok_or(CatalogRefusal(Decision::UnregisteredOid(oid)))
    }

    fn table_cat(&self, table: &TableRef) -> std::result::Result<TableCat, CatalogRefusal> {
        let Some(slot) = self.tables.get(table) else { return Ok(TableCat::default()); };
        let leaves = self.resident(table)?.map(|body| body.cat.leaves.clone()).unwrap_or_default();
        let Scalars { flushed, last_write, last_erase, floor, retired, .. } = slot.scalars;
        Ok(TableCat { leaves, flushed, last_write, last_erase, floor, retired })
    }

    async fn load(&self, table: &TableRef) -> Result<Arc<TableBody>> {
        let store = &self.store;
        let slot = &self.tables[table];
        let page: TablePage = decode(&store.fetch(slot.page).await?)?;
        let mut cat = TableCat {
            leaves: OrdMap::new(), flushed: slot.scalars.flushed, last_write: slot.scalars.last_write,
            last_erase: slot.scalars.last_erase, floor: slot.scalars.floor, retired: slot.scalars.retired,
        };
        let mut leaves = OrdMap::new();
        let mut bytes = 0usize;
        for (prefix, wire) in page.leaves {
            let reference = wire.into_ref();
            let raw = store.fetch(reference).await?;
            bytes = bytes.saturating_add(raw.len());
            let leaf: LeafPage = decode(&raw)?;
            cat.leaves.insert(prefix.clone(), Arc::new(leaf.into_leaf()?));
            leaves.insert(prefix, reference);
        }
        let body = Arc::new(TableBody { cat, leaves });
        self.cache.insert_table(slot.page, &body, bytes);
        Ok(body)
    }

    /// Refuses an event naming a table the registry holds no oid for: every oid is given by the database's one
    /// allocator, as a transaction is staged, and the catalog adopts it from there before it folds the event.
    fn require_registered<'a>(&mut self, tables: impl IntoIterator<Item = &'a TableRef>) -> std::result::Result<(), CatalogRefusal> {
        if let Some(unregistered) = tables.into_iter().find(|table| self.schema.entry(table).is_none()) {
            return Err(CatalogRefusal(Decision::Unregistered(unregistered.clone())));
        }
        if self.schema_page.page.is_none() { self.rename_schema(); }
        Ok(())
    }

    /// Names a new schema page when the schema's encoding changed, and reports whether it did.
    fn rename_schema(&mut self) -> bool {
        let page = SchemaPage {
            tables: self.schema.entries().map(|entry| SchemaTable {
                oid: entry.oid, table: entry.table.clone(), slug: entry.slug.as_str().to_owned(),
                types: self.schema.metadata(&entry.table).map(|meta| ColumnTypes {
                    column_types: meta.column_types.clone(), declared_columns: meta.declared_columns.clone(),
                }),
            }).collect(),
            names: self.schema_page.names.as_ref().clone(),
            next_oid: self.schema.next_oid().unwrap_or(u32::MAX),
        };
        let bytes = if page.tables.is_empty() && page.names.is_empty() { Bytes::new() }
            else { encode(&page).expect("catalog pages are plain data and always encode") };
        if bytes == self.schema_page.bytes { return false; }
        self.schema_page.page = (!bytes.is_empty()).then(|| self.rename(sha256(&bytes)));
        self.schema_page.sealed = BTreeSet::new();
        self.schema_page.bytes = bytes;
        true
    }

    /// Names a new stats page when the statistics' encoding changed. A table that has counted nothing is left out, and
    /// install reads it back as counting nothing, so a seeded schema needs no stats page.
    fn rename_stats(&mut self) {
        let page = StatsPage {
            tables: self.schema.entries().filter_map(|entry| {
                let meta = self.schema.metadata(&entry.table).filter(|meta| meta.row_count != 0 || !meta.hlls.is_empty())?;
                Some(StatsTable { oid: entry.oid, row_count: meta.row_count, hlls: meta.hlls.clone() })
            }).collect(),
        };
        let bytes = if page.tables.is_empty() { Bytes::new() }
            else { encode(&page).expect("catalog pages are plain data and always encode") };
        if bytes == self.stats_page.bytes { return; }
        self.stats_page.page = (!bytes.is_empty()).then(|| self.rename(sha256(&bytes)));
        self.stats_page.sealed = BTreeSet::new();
        self.stats_page.bytes = bytes;
    }

    fn ensure_table(&mut self, table: &TableRef) {
        if self.tables.contains_key(table) { return; }
        let body = TableBody { cat: TableCat::default(), leaves: OrdMap::new() };
        let page = self.name_page(&TablePage::of(&body.leaves));
        self.tables.insert(table.clone(), TableSlot { scalars: Scalars::default(), page, body: Some(Arc::new(body)), sealed: BTreeSet::new() });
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
    ready: Vec<PageRef>,
    tables: std::vec::IntoIter<PageRef>,
}

impl ReachWalk {
    async fn step(mut self, store: &PageStore, cache: &PageCache) -> Result<Option<(ObjectKey, Self)>> {
        loop {
            if let Some(page) = self.ready.pop() { return Ok(Some((store.key(page)?, self))); }
            if let Some(root) = self.root.take() {
                let top: TopPage = decode(&store.fetch(PageRef { name: root.name, digest: root.digest }).await?)?;
                if top.format != PAGE_FORMAT || top.incarnation != root.name.incarnation.0 {
                    return Err(corrupt("The catalog root belongs to another incarnation or page format"));
                }
                if let TopMeta::Paged(pages) = top.fold_meta {
                    self.ready.extend(pages.into_iter().map(WireRef::into_ref));
                }
                self.ready.extend(top.schema.map(WireRef::into_ref));
                self.ready.extend(top.stats.map(WireRef::into_ref));
                self.ready.push(PageRef { name: root.name, digest: root.digest });
                self.tables = top.tables.into_iter().map(|table| table.page.into_ref()).collect::<Vec<_>>().into_iter();
                continue;
            }
            let Some(table) = self.tables.next() else { return Ok(None); };
            self.ready = match cache.table(&table) {
                Some(body) => body.leaves.values().copied().collect(),
                None => {
                    let page: TablePage = decode(&store.fetch(table).await?)?;
                    page.leaves.into_iter().map(|(_, leaf)| leaf.into_ref()).collect()
                }
            };
            self.ready.push(table);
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

    /// Charges `bytes` held outside the cache to its share, evicting cached tables to make room.
    fn charge(&self, bytes: usize) -> Result<Arc<MemoryReservation>> {
        let mut inner = self.inner.lock();
        loop {
            if let Some(charge) = self.share.try_reserve(bytes) { return Ok(charge); }
            if !inner.evict_oldest() { return self.share.reserve(bytes); }
        }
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
    oid: u32,
    flushed: u64,
    last_write: u64,
    last_erase: Option<u64>,
    floor: u64,
    retired: Option<(u64, Timestamp)>,
    l0: u32,
    retiring: u64,
    page: WireRef,
    sealed: Vec<(Digest, u64)>,
}

#[derive(Serialize, Deserialize)]
struct TopPage {
    format: u32,
    incarnation: Digest,
    at: u64,
    next_page: u64,
    fold: FoldImage,
    fold_meta: TopMeta,
    schema: Option<WireRef>,
    schema_sealed: Vec<(Digest, u64)>,
    stats: Option<WireRef>,
    stats_sealed: Vec<(Digest, u64)>,
    tables: Vec<TopTable>,
    fold_meta_sealed: Vec<(Digest, u64)>,
}

/// The catalog's name-bearing page: each table's oid with its name, slug and column types, and the fold metadata's
/// name-bearing part.
/// Definitions, constraint literals included, are not entity data, so no erasure rewrites it.
#[derive(Default, Serialize, Deserialize)]
struct SchemaPage {
    tables: Vec<SchemaTable>,
    names: Vec<u8>,
    /// The oid allocator's high-water mark, which no oid a table held or was renewed away from reaches.
    next_oid: u32,
}

#[derive(Serialize, Deserialize)]
struct SchemaTable {
    oid: u32,
    table: TableRef,
    slug: String,
    /// `None` for a table the catalog holds no statistics for, which the stats page then does not count.
    types: Option<ColumnTypes>,
}

#[derive(Serialize, Deserialize)]
struct ColumnTypes {
    column_types: StructFields<LogicalType>,
    declared_columns: StructFields<LogicalType>,
}

/// The catalog's statistics page: by table oid, the row count and each column's HLL sketch, keyed by column name.
/// A sketch's registers are a function of the column's hashed values, so it is held nowhere but this sealed page.
#[derive(Default, Serialize, Deserialize)]
struct StatsPage {
    tables: Vec<StatsTable>,
}

#[derive(Default, Serialize, Deserialize)]
struct StatsTable {
    oid: u32,
    row_count: i64,
    hlls: BTreeMap<String, Vec<u8>>,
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

fn encode<T: Serialize>(value: &T) -> Result<Bytes> {
    bincode::serialize(value).map(Bytes::from).map_err(|error| Anomaly::fault("rtdb.catalog/page-encode", error.to_string()))
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    bincode::deserialize(bytes).map_err(|error| corrupt(error.to_string()))
}

fn sha256(bytes: &[u8]) -> Digest { Sha256::digest(bytes).into() }

fn cbor<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).map_err(|error| Anomaly::fault("rtdb.catalog/fold-meta", error.to_string()))?;
    Ok(bytes)
}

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
    /// The registry the database's allocator would hold once transactions had written each table these tests name.
    fn registry() -> TableCatalog {
        TableCatalog::default().with_entries_for(["docs", "other", "archive", "still_live", "secret_table", "later"]
            .map(|name| TableRef::new("public", name))).unwrap()
    }
    fn oid(table: &TableRef) -> u32 { registry().entry(table).unwrap().oid }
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
        let publication = Publication { table_oid: oid(&table()), base: Pos(hi), inputs: vec![], tail: Some((Pos(lo), Pos(hi))),
            outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        CatalogEvent::Publish(rtdb_format::PublishRecord::new(&publication, vec![l0(out)]).unwrap())
    }

    #[test]
    fn horizon_admission_checks_retained_files_at_the_planning_cut() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)))
            .step(Pos(6), &flush(0, 5, 1)).unwrap()
            .step(Pos(7), &flush(5, 6, 2)).unwrap();
        let compact = |base, inputs: &[u64], out, horizon| {
            let publication = Publication {
                table_oid: oid(&table()), base: Pos(base), inputs: inputs.iter().map(|seq| output(*seq).name).collect(),
                tail: None, outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon,
            };
            PublishRecord::new(&publication, vec![l0(out)]).unwrap()
        };
        let horizon = Some(Timestamp(3));
        let incomplete = compact(7, &[1], 3, horizon);
        let refusal = Decision::HorizonInputMissing(output(2).name);
        assert_eq!(catalog.decide(Pos(8), &incomplete), refusal);
        assert_eq!(catalog.decide(Pos(8), &compact(7, &[1, 2], 3, horizon)), Decision::Applied);
        assert_eq!(catalog.decide(Pos(8), &compact(6, &[1], 3, horizon)), Decision::Applied);

        let earlier = catalog.step(Pos(8), &CatalogEvent::Publish(compact(7, &[2], 4, None))).unwrap();
        assert_eq!(earlier.decide(Pos(9), &incomplete), refusal);

        let replayed = catalog.step(Pos(8), &CatalogEvent::Publish(incomplete)).unwrap();
        assert_eq!(replayed.resident_tries(&table()).unwrap().files().len(), 2);
    }

    fn catalog_fixture_event(seed: u64, at: u64) -> CatalogEvent {
        let first = 1 + seed * 8;
        let second = first + 1;
        let compacted = first + 2;
        let merged = first + 3;
        let (base, inputs, outputs, tail, witness, prune) = match at {
            4 => (0, vec![], vec![first, second], Some((0, 3)), None, None),
            5..=7 => (4, vec![first], vec![compacted], None, None, None),
            8 => return crate::catalog::Taint::erased(Pos(at), vec![(table(), rtdb_types::Iid([0; 16]))]).0.remove(0),
            9 => (4, vec![second], vec![merged], None, None, None),
            10 => (5, vec![second, compacted], vec![merged], None, Some(7), None),
            11 | 17 => (5, vec![second, compacted], vec![merged], None, Some(8), None),
            12 => return CatalogEvent::TableFloor { table: table(), through: Pos(3) },
            13 => (11, vec![], vec![first + 4], Some((1, 3)), None, None),
            14 | 15 => (13, vec![merged], vec![], None, None, Some(3 + seed % 2)),
            16 | 18 => return CatalogEvent::RetireTables(DropTableBatch::new(vec![table()], Timestamp(at as i64)).unwrap()),
            _ => panic!("Invalid catalog fixture position {at}"),
        };
        let publication = Publication {
            table_oid: oid(&table()), base: Pos(base), inputs: inputs.into_iter().map(|seq| output(seq).name).collect(),
            outputs: outputs.iter().copied().map(output).collect(), tail: tail.map(|(lo, hi)| (Pos(lo), Pos(hi))),
            drop_markers_below: prune.map(Pos), absorbs_erase: witness.map(Pos), horizon: None,
        };
        let mut descriptors: Vec<_> = outputs.into_iter().map(l0).collect();
        if at == 7 { descriptors[0].data.as_mut().unwrap().length = Some(2); }
        CatalogEvent::Publish(PublishRecord::new(&publication, descriptors).unwrap())
    }

    #[test]
    fn publish_effects_match_the_lean_catalog_fixture() {
        let fixture = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../verification/rtdb/RTDB/Repr/fixtures/catalog.tsv"));
        assert!(!fixture.is_empty());
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
        let mut catalog = empty.clone();
        let mut current_seed = None;
        for line in fixture.lines() {
            let fields: Vec<_> = line.split('\t').collect();
            let [seed, position, outcome, expected_live, expected_removed, flushed, floor, retired]: [&str; 8] = fields.try_into().unwrap();
            let seed = seed.parse().unwrap();
            let position = position.parse().unwrap();
            if current_seed != Some(seed) {
                catalog = empty.clone();
                current_seed = Some(seed);
            }
            let decision = catalog.step(Pos(position), &catalog_fixture_event(seed, position));
            assert_eq!(decision.is_ok(), outcome == "applied", "seed {seed}, position {position}");
            if let Ok(next) = decision { catalog = next; }
            let view = catalog.table_cat(&table()).unwrap();
            let live = view.live().map(|file| file.object.name.seq.to_string()).collect::<Vec<_>>().join(",");
            let removed = view.life().filter_map(|(name, life)| life.removed.map(|cut| format!("{}@{}", name.seq, cut.0)))
                .collect::<Vec<_>>().join(",");
            let retired_at = view.retired.map_or_else(|| "-".to_owned(), |retirement| retirement.at.0.to_string());
            assert_eq!([live.as_str(), removed.as_str(), &view.flushed.0.to_string(), &view.floor.0.to_string(), retired_at.as_str()],
                [expected_live, expected_removed, flushed, floor, retired], "seed {seed}, position {position}");
        }
    }

    async fn written(catalog: &BoundedCatalog, since: &BoundedCatalog, store: &Arc<dyn ObjectStore>) -> ObjectRef {
        let delta = catalog.write_delta(since, catalog.at()).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        assert_eq!(delta.top, catalog.top_digest());
        assert_eq!(delta.root().unwrap().name, root_name(catalog.incarnation(), catalog.at()));
        delta.root().unwrap()
    }

    #[test]
    fn publish_requires_an_erase_at_its_ordered_catalog_position() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)))
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let erase = |at| {
            crate::catalog::Taint::erased(at, vec![(table(), rtdb_types::Iid([0; 16]))]).0.remove(0)
        };
        let erased = catalog.step(Pos(5), &erase(Pos(5))).unwrap();
        let digest = erased.top_digest();
        for (admitted, claimed) in [(Pos(4), Pos(4)), (Pos(6), Pos(4)), (Pos(6), Pos(7))] {
            assert_eq!(erased.step(admitted, &erase(claimed)).unwrap_err().0,
                Decision::InvalidErasurePosition { erase: claimed, applying: admitted, catalog: Pos(5) });
        }
        assert_eq!(erased.top_digest(), digest);
        assert_eq!(erased.last_erase(&table()), Some(Pos(5)));
        let replayed = erased.step(Pos(5), &erase(Pos(5))).unwrap();
        assert_eq!(replayed.top_digest(), digest);
    }

    #[tokio::test]
    async fn publish_view_taints_a_resident_file_at_the_erase_cut_before_new_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&cache));
        let resident = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&resident, &empty, &store).await;
        let cached = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), cache).await.unwrap();
        assert_eq!(cached.tries(&table()).await.unwrap().tainted().collect::<Vec<_>>(), [false]);

        let event = crate::catalog::Taint::erased(Pos(3), vec![(table(), rtdb_types::Iid([0; 16]))]).0.remove(0);
        for before in [resident, cached] {
            let erased = before.step(Pos(3), &event).unwrap();
            assert_eq!(before.tries(&table()).await.unwrap().tainted().collect::<Vec<_>>(), [false]);
            assert_eq!(erased.resident_tries(&table()).unwrap().tainted().collect::<Vec<_>>(), [true]);
            assert_eq!(erased.tries(&table()).await.unwrap().tainted().collect::<Vec<_>>(), [true]);
        }
    }

    #[tokio::test]
    async fn retire_batch_with_a_missing_later_table_page_leaves_the_first_table_live() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
        let later = TableRef::new("public", "later");
        let publication = Publication {
            table_oid: oid(&later), base: Pos(1), inputs: vec![], tail: Some((Pos(0), Pos(1))),
            outputs: vec![output(200)], drop_markers_below: None, absorbs_erase: None, horizon: None,
        };
        let record = rtdb_format::PublishRecord::new(&publication, vec![l0(200)]).unwrap();
        let catalog = empty.step(Pos(2), &flush(0, 1, 100)).unwrap()
            .step(Pos(3), &CatalogEvent::Publish(record)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let cold = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0))).await.unwrap();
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
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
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
                table_oid: oid(&table()), base, inputs, tail, outputs: vec![output(sequence)],
                drop_markers_below: None, absorbs_erase: None, horizon: None,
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
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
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
            incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)),
        );
        let mut catalog = empty.clone();
        let sealed = |seq: u64, generation: u64| {
            let mut file = l0(seq);
            file.data.as_mut().unwrap().sealed =
                Some(publication::SealedUnder { incarnation: Some(incarnation().0.to_vec()), generation: Some(generation) });
            file
        };
        for seq in 1..=200u64 {
            let publication = Publication { table_oid: oid(&table()), base: Pos(seq), inputs: vec![], tail: Some((Pos(seq - 1), Pos(seq))),
                outputs: vec![output(seq)], drop_markers_below: None, absorbs_erase: None, horizon: None };
            let record = rtdb_format::PublishRecord::new(&publication, vec![sealed(seq, 1 + seq / 101)]).unwrap();
            catalog = catalog.step(Pos(seq + 1), &CatalogEvent::Publish(record)).unwrap();
        }
        let expected = BTreeMap::from([((incarnation().0, 1), 100), ((incarnation().0, 2), 100)]);
        assert_eq!(catalog.fold().sealed, expected);

        let root = written(&catalog, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0))).await.unwrap();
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
            registry(),
            &store,
            rtdb_types::ObjectNameKey::for_tests(),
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
        let restored = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)))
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
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
        let live_table = TableRef::new("public", "still_live");
        let live = Publication {
            table_oid: oid(&live_table),
            base: Pos(1),
            inputs: vec![],
            tail: Some((Pos(0), Pos(1))),
            outputs: vec![output(200)],
            drop_markers_below: None,
            absorbs_erase: None, horizon: None,
        };
        let live = CatalogEvent::Publish(rtdb_format::PublishRecord::new(&live, vec![l0(200)]).unwrap());
        let catalog = empty
            .step(Pos(2), &flush(0, 1, 100)).unwrap()
            .step(Pos(3), &live).unwrap()
            .step(Pos(4), &CatalogEvent::RetireTables(DropTableBatch::new(vec![table()], Timestamp(0)).unwrap())).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0))).await.unwrap();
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
        assert_eq!(removed.names_any_life(&[retired]), Ok(false), "a repeated removal changes nothing");
        assert!(!removed.is_resident(&live_table));
        assert_eq!(removed.at(), Pos(5));
    }

    #[tokio::test]
    async fn an_installed_root_restores_the_catalog_and_a_delta_rewrites_only_changed_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&cache));
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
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
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let other = TableRef::new("public", "other");
        let parent = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table(), other.clone()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&parent, &empty, &store).await;

        let child = Incarnation([4; 32]);
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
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
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }

        let reopened = BoundedCatalog::install(delta.root().unwrap(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(reopened.incarnation(), child);
        assert_eq!(reopened.top_digest(), next.top_digest());
        assert_eq!(reopened.tries(&table()).await.unwrap().files().len(), 2);
        assert!(reopened.tries(&other).await.unwrap().files().is_empty(), "an untouched table reads the parent's page");
        let reached = BoundedCatalog::reachable_pages(delta.root().unwrap(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
        let reached: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(reached).await.unwrap();
        let parent: String = incarnation().0.iter().map(|byte| format!("{byte:02x}")).collect();
        assert!(reached.iter().any(|key| key.as_str().starts_with(&format!("catalog/{parent}/"))), "the child still reaches the parent's pages");
    }

    /// A catalog of `tables` tables, one flushed file each, announced under `key` and installed from the store.
    async fn announced(tables: u64, key: KeyName, store: &Arc<dyn ObjectStore>, cache: &Arc<PageCache>) -> BoundedCatalog {
        let names: Vec<TableRef> = (0..tables).map(|table| TableRef::new("public", &format!("t{table}"))).collect();
        let registry = TableCatalog::default().with_entries_for(names.iter().cloned()).unwrap();
        let empty = BoundedCatalog::empty(incarnation(), registry, store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(cache));
        let mut catalog = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: names.clone(), at: Pos(1) }).unwrap();
        for (offset, table) in names.iter().enumerate() {
            let publication = Publication { table_oid: registry.entry(table).unwrap().oid, base: Pos(1), inputs: vec![], tail: Some((Pos(0), Pos(1))),
                outputs: vec![output(100 + offset as u64)], drop_markers_below: None, absorbs_erase: None, horizon: None };
            let record = rtdb_format::PublishRecord::new(&publication, vec![l0(100 + offset as u64)]).unwrap();
            catalog = catalog.step(Pos(2 + offset as u64), &CatalogEvent::Publish(record)).unwrap();
        }
        let sealed = catalog.sealed_under(key).await.unwrap();
        let root = written(&sealed, &empty, store).await;
        BoundedCatalog::install(root, store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(cache)).await.unwrap()
    }

    /// Announces `catalog` under `key` as the next root at its own position, and installs it.
    async fn reannounced(catalog: &BoundedCatalog, key: KeyName, store: &Arc<dyn ObjectStore>, cache: &Arc<PageCache>) -> BoundedCatalog {
        let sealed = catalog.sealed_under(key).await.unwrap();
        assert_eq!(sealed.top_digest(), catalog.sealed_under(key).await.unwrap().top_digest(), "holder and replay derive one image");
        let root = written(&sealed, catalog, store).await;
        BoundedCatalog::install(root, store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(cache)).await.unwrap()
    }

    #[tokio::test]
    async fn an_announce_under_the_generation_every_page_counts_changes_nothing() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let first = KeyName { domain: incarnation(), generation: 1 };
        let installed = announced(1, first, &store, &cache).await;
        assert_eq!(installed.fold().page_keys().collect::<Vec<_>>(), [first]);
        assert!(!installed.reseal_pending(first));
        let again = installed.sealed_under(first).await.unwrap();
        assert_eq!(again.fold().page_keys().collect::<Vec<_>>(), [first]);
        assert!(again.write_delta(&installed, installed.at()).unwrap().pages.len() == 1, "only the top page is written");
    }

    #[tokio::test]
    async fn a_rotation_reseals_a_catalog_larger_than_the_budget_over_several_roots_within_the_budget() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let budget = MemoryBudget::new(4 * RESEAL_BYTES);
        let cache = PageCache::new(Arc::clone(&budget));
        let (first, second) = (KeyName { domain: incarnation(), generation: 1 }, KeyName { domain: incarnation(), generation: 2 });
        let mut catalog = announced(8, first, &store, &cache).await;
        let root = |catalog: &BoundedCatalog| ObjectRef { name: root_name(catalog.incarnation(), catalog.at()), digest: catalog.top_digest() };
        let reach = |catalog: &BoundedCatalog| {
            use futures::TryStreamExt as _;
            BoundedCatalog::reachable_pages(root(catalog), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)))
                .try_collect::<std::collections::BTreeSet<_>>()
        };
        let before = reach(&catalog).await.unwrap();
        let mut roots = 0;
        while catalog.reseal_pending(second) {
            catalog = reannounced(&catalog, second, &store, &cache).await;
            roots += 1;
            assert!(roots <= 16, "re-sealing makes progress every root");
        }
        assert!(roots > 1, "eight tables do not fit one root's budget");
        assert_eq!(catalog.fold().page_keys().collect::<Vec<_>>(), [second], "no page names the retired generation");
        assert!(catalog.fold().resealing.is_none());
        assert!(budget.peak_bytes() <= budget.limit_bytes());
        let after = reach(&catalog).await.unwrap();
        let tables: std::collections::BTreeSet<_> = before.iter().filter(|key| !key.as_str().contains('-')).collect();
        assert!(after.iter().all(|key| !tables.contains(key)), "every leaf and table page of the first root was renamed");
        for table in 0..8 {
            assert_eq!(catalog.tries(&TableRef::new("public", &format!("t{table}"))).await.unwrap().files().len(), 1);
        }
    }

    #[tokio::test]
    async fn a_fork_child_drains_its_parents_generation_without_rotating() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let parent = KeyName { domain: incarnation(), generation: 1 };
        let installed = announced(8, parent, &store, &cache).await;
        let child = Incarnation([4; 32]);
        let own = KeyName { domain: child, generation: 1 };
        let mut catalog = installed.reincarnate(child);
        let mut roots = 0;
        loop {
            catalog = reannounced(&catalog, own, &store, &cache).await;
            roots += 1;
            if !catalog.fold().page_keys().any(|key| key == parent) { break; }
            assert!(roots <= 16, "the child drains its parent's generation within a bounded number of its own roots");
        }
        assert_eq!(catalog.fold().page_keys().collect::<Vec<_>>(), [own]);
        assert!(!catalog.reseal_pending(own));
    }

    #[tokio::test]
    async fn reachable_pages_name_every_page_of_a_root_and_none_of_a_superseded_top() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let first_delta = first.write_delta(&empty, first.at()).unwrap();
        let root = written(&first, &empty, &store).await;
        let reach = |root, cache| BoundedCatalog::reachable_pages(root, &store, rtdb_types::ObjectNameKey::for_tests(), cache).try_collect::<std::collections::BTreeSet<_>>();
        let pages: std::collections::BTreeSet<_> = first_delta.objects().unwrap().into_iter().map(|(key, _)| key).collect();
        assert_eq!(reach(root, PageCache::new(MemoryBudget::new(0))).await.unwrap(), pages, "a fresh walk reads table pages from the store");

        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let installed = BoundedCatalog { cache: Arc::clone(&cache), ..installed };
        installed.tries(&table()).await.unwrap();
        let second = installed.step(Pos(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(3) }).unwrap()
            .step(Pos(4), &flush(1, 3, 101)).unwrap();
        let next = written(&second, &installed, &store).await;
        let reached = reach(next, cache).await.unwrap();
        assert!(reached.contains(&root_key(&next, &rtdb_types::ObjectNameKey::for_tests()).unwrap()) && !reached.contains(&root_key(&root, &rtdb_types::ObjectNameKey::for_tests()).unwrap()), "a superseded top page is not reached");
        for key in &reached { assert!(store.get(key).await.is_ok(), "every reached page is stored"); }
    }

    #[tokio::test]
    async fn one_top_page_is_named_apart_under_two_lineages_and_reached_only_under_its_own() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (one, two) = (ObjectNameKey::derive(&[1; 32]).unwrap(), ObjectNameKey::derive(&[2; 32]).unwrap());
        let empty = |names| BoundedCatalog::empty(incarnation(), registry(), &store, names, PageCache::new(MemoryBudget::new(1 << 20)));
        let delta = |names: &ObjectNameKey| {
            let empty = empty(names.clone());
            let flushed = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
                .step(Pos(2), &flush(0, 1, 100)).unwrap();
            flushed.write_delta(&empty, flushed.at()).unwrap()
        };
        let (first, second) = (delta(&one), delta(&two));
        let root = first.root().unwrap();
        assert_eq!(second.root(), Some(root), "both lineages announce the same root and σ_cat");
        let keys = |delta: &CatalogDelta| delta.objects().unwrap().into_iter().map(|(key, _)| key).collect::<Vec<_>>();
        let (first_keys, second_keys) = (keys(&first), keys(&second));
        assert_eq!(first_keys.split_last().unwrap().1, second_keys.split_last().unwrap().1, "pages below the top are named by sequence alone");
        assert_ne!(first_keys.last(), second_keys.last(), "the top page is named apart under each lineage");
        assert!(!first_keys.last().unwrap().as_str().contains(&hex(&root.digest)), "the top page's name does not carry σ_cat");

        for (key, bytes) in first.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        let reached: Vec<_> = BoundedCatalog::reachable_pages(root, &store, one.clone(), PageCache::new(MemoryBudget::new(0)))
            .try_collect().await.unwrap();
        assert_eq!(reached.into_iter().collect::<BTreeSet<_>>(), first_keys.into_iter().collect(), "its own lineage reaches every page");
        BoundedCatalog::install(root, &store, one, PageCache::new(MemoryBudget::new(0))).await.unwrap();
        assert!(BoundedCatalog::install(root, &store, two, PageCache::new(MemoryBudget::new(0))).await.is_err(),
            "another lineage's key names no stored top page");
    }

    #[tokio::test]
    async fn a_compaction_root_retires_its_inputs_and_the_pages_it_rewrote_and_adds_its_output() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, ObjectNameKey::for_tests(), Arc::clone(&cache));
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap()
            .step(Pos(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(3) }).unwrap()
            .step(Pos(4), &flush(1, 3, 101)).unwrap();
        let first_root = written(&first, &empty, &store).await;
        let compaction = Publication { table: table(), base: Pos(4), inputs: vec![output(100).name, output(101).name], tail: None,
            outputs: vec![output(102)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let second = first.step(Pos(5), &CatalogEvent::Publish(rtdb_format::PublishRecord::new(&compaction, vec![l0(102)]).unwrap())).unwrap();
        let second_root = written(&second, &first, &store).await;

        let changes = first.changes_to(&second).await.unwrap();
        assert_eq!(changes.retired_objects, [output(100).name, output(101).name].into());
        assert_eq!(changes.added_objects, [output(102).name].into());
        let reach = |root| BoundedCatalog::reachable_pages(root, &store, ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)))
            .try_collect::<BTreeSet<_>>();
        let (before, after) = (reach(first_root).await.unwrap(), reach(second_root).await.unwrap());
        let tops = [root_key(&first_root, &ObjectNameKey::for_tests()).unwrap(), root_key(&second_root, &ObjectNameKey::for_tests()).unwrap()];
        let expected_retired: BTreeSet<_> = before.difference(&after).filter(|key| !tops.contains(key)).cloned().collect();
        let expected_added: BTreeSet<_> = after.difference(&before).filter(|key| !tops.contains(key)).cloned().collect();
        assert_eq!(changes.retired_pages, expected_retired, "exactly the pages the first root reaches and the second does not");
        assert_eq!(changes.added_pages, expected_added);
        assert_eq!(second.changes_to(&second).await.unwrap(), CatalogChanges::default(), "an unchanged image retires nothing");
    }

    #[test]
    fn removed_refuses_a_live_name_and_leaves_the_catalog_unchanged() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)))
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let refused = catalog.step(Pos(3), &CatalogEvent::Removed(vec![output(100).name])).unwrap_err();
        assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(output(100).name)));
    }

    #[tokio::test]
    async fn fold_metadata_reopens_a_catalog_without_a_read_floor() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(0));
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&cache));
        let first = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), cache).await.unwrap();

        assert_eq!(reopened.fold().readable_from, None);
        assert_eq!(reopened.fold().read_floor(), Timestamp::MIN);
        assert_eq!(reopened.top_digest(), root.digest);
        assert_eq!(reopened.tries(&table()).await.unwrap().files(), &[rtdb_format::file_meta(&l0(100)).unwrap()]);
    }

    #[tokio::test]
    async fn fold_metadata_and_sigma_cat_are_restored_by_install() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let meta = FoldMeta::new([1; 16]);
        let fold = FoldImage { intake_hw: 2, history_floor: 0, t_through: 5, external_intake: BTreeMap::from([("pg".into(), (4, 2))]),
            armed: BTreeMap::from([(([9; 32], 1), [8; 32])]), sealed: BTreeMap::from([(([7; 32], 2), 3)]),
            pages: BTreeSet::from([([6; 32], 3)]), readable_from: Some(4), ..FoldImage::default() };
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap()
            .with_fold(fold).with_fold_meta(&meta).unwrap();
        assert!(first.fold_meta.pages.len() > 1, "metadata past the inline bound is a subtree of pages");
        assert_eq!(first.with_fold_meta(&meta).unwrap().write_delta(&first, first.at()).unwrap().pages.len(), 1,
            "recording the same metadata again writes only the top page");
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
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
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let bare = FoldMeta::new([1; 16]);
        let attached = bare.apply(FoldMetaEffect::AttachDatabase {
            name: "secondary".into(), config: AttachedConfig(rtdb_format::database::proto::DatabaseConfig::default()),
        }).unwrap();
        let stepped = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let without = stepped.with_fold_meta(&bare).unwrap();
        let with = stepped.with_fold_meta(&attached).unwrap();
        assert_ne!(with.fold_digest(), without.fold_digest());

        let root = written(&with, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let restored = installed.fold_meta().unwrap().unwrap();
        assert_eq!(restored.attached_databases().map(|(name, _)| name).collect::<Vec<_>>(), ["secondary"]);
        assert_eq!(installed.fold_digest(), with.fold_digest());
    }

    #[tokio::test]
    async fn the_format_floor_is_restored_by_install_and_covered_by_sigma_cat() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let bare = FoldMeta::new([1; 16]);
        let stepped = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let without = stepped.with_fold_meta(&bare).unwrap();
        let with = stepped.with_fold_meta(&bare.raise_format_floor(2)).unwrap();
        assert_ne!(with.fold_digest(), without.fold_digest());
        assert_eq!(stepped.with_fold_meta(&bare.raise_format_floor(0)).unwrap().fold_digest(), without.fold_digest(),
            "the first format has one encoding");

        let root = written(&with, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.fold_meta().unwrap().unwrap().format_floor(), 2);
        assert_eq!(installed.fold_digest(), with.fold_digest());
    }

    #[tokio::test]
    async fn a_root_is_named_by_the_cut_its_announce_names() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let catalog = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        assert!(catalog.write_delta(&empty, Pos(TOP_PAGE_SEQ)).is_err());
        let delta = catalog.write_delta(&empty, Pos(1)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        let root = delta.root().unwrap();
        assert_eq!(root.name, root_name(incarnation(), Pos(1)), "the flush's cut names the root, below its own Publish");
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.at(), Pos(2));
        assert_eq!(installed.top_digest(), catalog.top_digest(), "the cut names the page without changing its digest");
    }

    #[test]
    fn the_history_floor_trails_each_announced_root_by_the_window_and_never_falls() {
        let day = std::time::Duration::from_secs(24 * 60 * 60);
        let micros = |days: i64| days * 24 * 60 * 60 * 1_000_000;
        let mut fold = FoldImage::default();
        assert_eq!(fold.read_floor(), Timestamp::MIN, "before any root, every version is live");
        fold.fold_announce(Timestamp(micros(10)), 7 * day, None);
        assert_eq!(fold.read_floor(), Timestamp(micros(3)));
        fold.fold_announce(Timestamp(micros(11)), 35 * day, None);
        assert_eq!(fold.read_floor(), Timestamp(micros(3)), "widening the window does not lower the floor");
        fold.fold_announce(Timestamp(micros(12)), day, None);
        assert_eq!(fold.read_floor(), Timestamp(micros(11)), "narrowing it raises the floor");
    }

    #[test]
    fn a_pin_holds_the_history_floor_at_its_time_and_its_release_lets_it_rise() {
        let day = std::time::Duration::from_secs(24 * 60 * 60);
        let micros = |days: i64| days * 24 * 60 * 60 * 1_000_000;
        let mut fold = FoldImage::default();
        fold.fold_announce(Timestamp(micros(10)), day, Some(Timestamp(micros(4))));
        assert_eq!(fold.read_floor(), Timestamp(micros(4)), "the pin holds the floor below the window");
        fold.fold_announce(Timestamp(micros(20)), day, Some(Timestamp(micros(4))));
        assert_eq!(fold.read_floor(), Timestamp(micros(4)), "the floor stays at the pin while it holds");
        fold.fold_announce(Timestamp(micros(21)), day, None);
        assert_eq!(fold.read_floor(), Timestamp(micros(20)), "once released, the floor rises to the window");
    }

    fn holds(bytes: &[u8], needle: &str) -> bool { bytes.windows(needle.len()).any(|window| window == needle.as_bytes()) }

    #[tokio::test]
    async fn the_top_page_and_fold_metadata_hold_no_names_and_each_name_resolves_through_the_schema_page() {
        use crate::fold_meta::{AttachedConfig, BranchTable, FoldMetaEffect, IndexDefinition};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let secret = TableRef::new("public", "secret_table");
        let definition = BranchTable {
            indexes: BTreeMap::from([("secret_index".to_owned(), IndexDefinition {
                name: "secret_index".into(), column: "secret_column".into(), additional_columns: Vec::new(),
            })]),
            ..BranchTable::default()
        };
        let meta = FoldMeta::new([1; 16])
            .apply(FoldMetaEffect::Define { table: secret.clone(), definition: definition.clone() }).unwrap()
            .apply(FoldMetaEffect::AttachDatabase {
                name: "secret_database".into(), config: AttachedConfig(rtdb_format::database::proto::DatabaseConfig::default()),
            }).unwrap()
            .apply(FoldMetaEffect::Pin { name: "secret_pin".into(), time: Timestamp(0), expires: Timestamp(1_000), at: None, after: None }).unwrap();
        let catalog = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![secret.clone()], at: Pos(1) }).unwrap()
            .with_fold_meta(&meta).unwrap();
        let delta = catalog.write_delta(&empty, Pos(1)).unwrap();
        let schema = catalog.schema_page.page.expect("a catalog with a table names its schema page");

        let names = ["secret_table", "secret_index", "secret_column", "secret_database", "secret_pin"];
        for (name, bytes) in &delta.pages {
            if *name == schema.name { continue; }
            for needle in names { assert!(!holds(bytes, needle), "only the schema page holds {needle}"); }
        }
        let (_, schema_bytes) = delta.pages.iter().find(|(name, _)| *name == schema.name).expect("the delta writes the schema page");
        for needle in names { assert!(holds(schema_bytes, needle), "the schema page holds {needle}"); }

        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        let installed = BoundedCatalog::install(delta.root().unwrap(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.tables().collect::<Vec<_>>(), [&secret], "the top page's oid resolves to the table's name");
        assert_eq!(installed.table_catalog().entry(&secret), catalog.table_catalog().entry(&secret));
        let restored = installed.fold_meta().unwrap().unwrap();
        assert_eq!(restored.definition(&secret, restored.head().basis), Some(&definition));
        assert_eq!(restored.attached_databases().map(|(name, _)| name).collect::<Vec<_>>(), ["secret_database"]);
        assert_eq!(restored.pins().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["secret_pin"]);
        assert_eq!(installed.top_digest(), catalog.top_digest());
    }

    fn sketched(row_count: i64, hashes: &[i32]) -> TableMeta {
        let utf8 = rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Utf8);
        let mut sketch = rtdb_format::hll::Hll::default();
        for hash in hashes { sketch.insert_hash(*hash); }
        TableMeta {
            column_types: [("name".to_owned(), utf8.clone())].into_iter().collect(),
            declared_columns: [("name".to_owned(), utf8)].into_iter().collect(),
            row_count, hlls: BTreeMap::from([("name".to_owned(), sketch.into_bytes())]),
        }
    }

    #[tokio::test]
    async fn column_types_row_counts_and_sketches_planning_reads_are_restored_from_the_schema_and_stats_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let stats = sketched(3, &[0x7eed_5eed]);
        let schema = TableCatalog::default().fold(&BTreeMap::from([(table(), stats.clone())])).unwrap();
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;

        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.table_catalog().metadata(&table()), Some(&stats));
        let utf8 = rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Utf8);
        assert_eq!(installed.table_catalog().contributed_type(&table(), "name"), utf8, "the planner's column type survives install");
        assert_eq!(installed.tries(&table()).await.unwrap().files().len(), 1);
        assert_eq!(installed.top_digest(), catalog.top_digest());
    }

    #[test]
    fn no_catalog_page_but_the_stats_page_holds_a_sketch() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let stats = sketched(3, &[0x7eed_5eed, -0x1234_5678]);
        let sketch = &stats.hlls["name"];
        let schema = TableCatalog::default().fold(&BTreeMap::from([(table(), stats.clone())])).unwrap();
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Pos(2), &flush(0, 1, 100)).unwrap();
        let delta = catalog.write_delta(&empty, Pos(2)).unwrap();
        let stats_page = catalog.stats_page.page.expect("a table with statistics names the stats page");
        let holds_sketch = |bytes: &[u8]| bytes.windows(sketch.len()).any(|window| window == sketch.as_slice());
        for (name, bytes) in &delta.pages {
            assert_eq!(holds_sketch(bytes.as_ref()), *name == stats_page.name, "only the stats page holds the sketch, page {name:?}");
        }
    }

    #[test]
    fn a_change_of_statistics_alone_renames_the_stats_page_and_keeps_the_schema_page() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let first = TableCatalog::default().fold(&BTreeMap::from([(table(), sketched(3, &[1]))])).unwrap();
        let catalog = empty.with_table_catalog(Arc::new(first.clone()));
        let second = first.fold(&BTreeMap::from([(table(), sketched(2, &[2]))])).unwrap();
        let next = catalog.with_table_catalog(Arc::new(second));
        assert_eq!(next.schema_page.page, catalog.schema_page.page, "the column types are unchanged");
        assert_ne!(next.stats_page.page, catalog.stats_page.page);
        let delta = next.write_delta(&catalog, Pos(0)).unwrap();
        let written: Vec<_> = delta.pages.iter().map(|(name, _)| *name).collect();
        assert_eq!(written, [next.stats_page.page.unwrap().name, root_name(incarnation(), Pos(0))]);
    }

    #[tokio::test]
    async fn an_oid_survives_install_and_a_renewed_tables_old_oid_is_never_given_again() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&cache));
        let other = TableRef::new("public", "other");
        let allocated = TableCatalog::default().with_entries_for([table(), other.clone()]).unwrap();
        let held = allocated.entry(&other).unwrap().oid;
        let renewed = allocated.with_renewed_oids([&other]).unwrap();
        let catalog = empty.with_allocations_of(&renewed).unwrap().step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0))).await.unwrap();
        for table in [table(), other.clone()] {
            assert_eq!(installed.table_catalog().entry(&table).map(|entry| entry.oid), renewed.entry(&table).map(|entry| entry.oid),
                "install restores the oid its transaction allocated");
        }
        assert_eq!(installed.table_catalog().table_of(held), None, "the oid a redeclared table left names no table");
        let later = TableRef::new("public", "later");
        let next = installed.table_catalog().with_entries_for([later.clone()]).unwrap();
        assert!(next.entry(&later).unwrap().oid > renewed.entry(&other).unwrap().oid,
            "the installed allocator resumes above every oid it gave, the renewed-away one included");
    }

    #[test]
    fn an_event_naming_a_table_no_transaction_registered_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(incarnation(), TableCatalog::default(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
        assert_eq!(empty.step(Pos(2), &flush(0, 1, 100)).unwrap_err(), CatalogRefusal(Decision::Unregistered(table())));
        assert_eq!(empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap_err(),
            CatalogRefusal(Decision::Unregistered(table())));
        let registered = empty.with_allocations_of(&registry()).unwrap();
        assert!(registered.step(Pos(2), &flush(0, 1, 100)).is_ok(), "once the allocator gave it an oid, the table folds");
    }

    #[test]
    fn an_owned_table_install_would_refuse_is_never_registered() {
        let unsupported = TableRef::new("rtdb_owned_v1", "unsupported");
        assert!(TableCatalog::default().with_entries_for([unsupported]).is_err());
    }
}
