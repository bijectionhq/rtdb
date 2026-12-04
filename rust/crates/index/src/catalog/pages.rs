//! The paged Merkle catalog (3-storage-engine §2.7). A top page holds the fold image, the value-free fold metadata, the
//! references of the schema and stats pages and, per table oid, the `TableCat` scalars and the reference of its table
//! page; a table page lists its leaf pages by IID partition prefix; a leaf page holds that prefix's `live` and `life`
//! entries. Every reference carries its page's digest, so `σ_cat` is the top page's digest.
//!
//! Names are values (a schemaless document's keys become column names), so the top, table and leaf pages hold none:
//! table, column and index names, column types, table definitions, attached databases and pin names live only in the
//! schema page, a catalog page sealed like any other.
//! Statistics live in the stats page, sealed the same way: each table's row count and the marks of its sketch drops
//! and changes, none of which a value derives. A table's per-column HLL sketches, which values do derive, live only in
//! the table's own sketch page, a unit of its own that an erase punctures without touching anything else the root
//! names. The top page commits to a sketch page by its digest alone, so a root whose sketch page is punctured still
//! installs to its published digest, reading no sketch for the table.
//! That digest is of the page's bytes as stored, sealed under a key the puncture destroys, as a catalog records a
//! data file's: a digest of the plaintext would let anyone holding a guessed register state confirm it once the page
//! is punctured. Only the writer that stores a page learns its digest, so every replica takes it from the root that
//! names the page ([`BoundedCatalog::with_adopted_sketches`]).
//! The stats page changes with every flush and the schema page seldom does, so each is renamed alone.
//!
//! Page names come from a counter in the top page, so a delta is exactly the pages named since the previous image.
//! Leaf and table pages use `LEAF_PAGE_SEQ`'s subspace of the database id's names and top pages `TOP_PAGE_SEQ`'s, keyed
//! by the `through` of the `RootPublish` that names them ([`root_name`]); data files must not be named in either.
//! A top page is stored under its digest as well ([`root_key`]), since a catalog-only publish names a second root at
//! the same `through`; the name carries the digest keyed by the lineage's [`ObjectNameKey`], so it confirms no guess at
//! the page's plaintext.
//! Every page a publish writes is sealed under that root's own publication keyring, so no page is ever re-sealed.

use std::{collections::{BTreeMap, BTreeSet, HashMap, HashSet}, sync::{Arc, Weak}};

use bytes::Bytes;
use imbl::OrdMap;
use parking_lot::Mutex;
use rtdb_fold::{digest::{CatalogMetadata, sigma_cat}, intake::Watermarks};
use rtdb_format::{CustodyGroup, CustodyIndex, PublishRecord, catalog::TableEntry, keys::TableSlug, log::proto::publication, page_layout::ObjectForm};
use rtdb_storage::{ObjectKey, ObjectStore, UnitName, reclaim::kernel::{Edge, Name}};
use rtdb_trie::FileMeta;
use rtdb_types::{
    Anomaly, LogicalType, MemoryBudget, MemoryReservation, Result, StructFields, TableRef, Timestamp,
    ObjectNameKey, kernel::{Coord, Digest, DatabaseId, ObjectName, ObjectRef, Pos, Src},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::Revocation;
use super::publish::{CatalogEvent, CatalogRefusal, Decision, Leaf, Life, LiveFile, TableCat, TableRetirement};
use super::publish_step::{accepts_erase_position, covers_cut};
use crate::{SketchDrop, SketchGeneration, TableCatalog, TableMeta, fold_meta::FoldMeta};

pub const LEAF_PAGE_SEQ: u64 = 1 << 63;
pub const TOP_PAGE_SEQ: u64 = 3 << 62;
const PAGE_FORMAT: u32 = 13;

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

fn is_top(name: &ObjectName) -> bool { name.seq & TOP_PAGE_SEQ == TOP_PAGE_SEQ }

/// The object key a leaf, table or fold-metadata page is stored under; a top page's is [`root_key`].
pub fn page_key(name: &ObjectName) -> Result<ObjectKey> {
    if is_top(name) {
        return Err(Anomaly::incorrect("rtdb.catalog/page-key", "A top page is stored under its digest"));
    }
    ObjectKey::new(format!("catalog/{}/{:016x}", hex(&name.database_id.0), name.seq))
        .map_err(|error| Anomaly::fault("rtdb.catalog/page-key", error.to_string()))
}

/// The object key the top page `root` names is stored under, in the lineage `names` keys.
pub fn root_key(root: &ObjectRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if !is_top(&root.name) {
        return Err(Anomaly::incorrect("rtdb.catalog/root-name", "A catalog root is named in the top-page subspace"));
    }
    ObjectKey::new(format!("catalog/{}/{:016x}-{}", hex(&root.name.database_id.0), root.name.seq, hex(&names.name(&root.digest))))
        .map_err(|error| Anomaly::fault("rtdb.catalog/page-key", error.to_string()))
}

fn stored_key(page: PageRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if is_top(&page.name) { root_key(&ObjectRef { name: page.name, digest: page.digest }, names) } else { page_key(&page.name) }
}

/// The name of the top page an `RootPublish` with `through` names: the root's transaction id is its cut.
pub fn root_name(database_id: DatabaseId, through: Pos) -> ObjectName { ObjectName { database_id, seq: TOP_PAGE_SEQ | through.0 } }

/// What one catalog image reaches that a later one does not (`retired_*`), and the reverse (`added_*`), from
/// [`BoundedCatalog::changes_to`]. Pages are named by their stored keys, published objects by their names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogChanges {
    pub retired_pages: BTreeSet<ObjectKey>,
    pub retired_objects: BTreeSet<ObjectName>,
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
    /// The reference an `RootPublish` names as its root.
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
        let sketches: Vec<_> = top.sketches.into_iter().map(|sketch| sketch.page.into_ref()).collect();
        let root_children = tables.iter().chain(&meta_pages).chain(&schema).chain(&stats).chain(&sketches).copied()
            .map(PageRef::edge).collect();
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
        for page in sketches {
            if delta_page::<SketchPage>(&pages, page)?.is_some() {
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
    /// The history floor folded from the roots published before this image, in microseconds; `None` before any.
    /// See [`FoldImage::read_floor`].
    #[serde(default)]
    pub readable_from: Option<i64>,
}

impl FoldImage {
    /// The history floor: the earliest system time from which the database's files still hold every version, and so
    /// the earliest a read below the head is served at and the earliest a definition may still be resolved at.
    /// This is the only place the floor is read, and [`FoldImage::fold_publish`] the only place it moves.
    /// It is a function of `RootPublish` and `HistoryWindow` records alone, never of a clock or a replica's retained
    /// log, so writer, followers and roots agree on it. Compaction's drop test is to read it too.
    pub fn read_floor(&self) -> Timestamp { self.readable_from.map_or(Timestamp::MIN, Timestamp) }

    /// Folds the `RootPublish` of a root through `t_through` under the history window `window` and the oldest pin `pin`
    /// then in force: the floor rises to `t_through - window`, or to the pin when that is lower, and never falls, so
    /// widening the window cannot reach back below a definition already evicted, and a pin stops it rising past the
    /// pin's time.
    pub fn fold_publish(&mut self, t_through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>) {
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
}

/// The serialized `FoldMeta`: inline in the top page while it is small, otherwise split over pages the top page names.
#[derive(Clone, Debug, Default)]
struct MetaImage {
    bytes: Arc<Vec<u8>>,
    pages: Vec<PageRef>,
}

/// The encoded stats page and the page it is stored as, `None` while no table has counted anything.
#[derive(Clone, Debug, Default)]
struct StatsImage {
    bytes: Bytes,
    page: Option<PageRef>,
}

/// One table's sketch page as this replica holds it.
/// A root names a sketch page by the digest of its bytes as stored, sealed, which only the writer that stores it
/// learns, so that the digest confirms no guess at the registers once an erase punctures the page.
/// A replica that installed a root after an erase punctured the page cannot read the table's sketches, and holds none
/// for it, until a clear of the sketches it folds or a root it adopts the page from gives it one it reads.
#[derive(Clone, Debug)]
enum SketchImage {
    /// The page as stored, and the plaintext the registry's sketches of the table encode to.
    Held { page: PageRef, bytes: Bytes },
    /// The page, punctured before this replica read it.
    Punctured(PageRef),
    /// A page named since the root this replica last folded, not yet stored, so no replica knows its digest: the
    /// writer learns it as it stores the page, and every replica takes it from the root that names the page when it
    /// folds that root's `RootPublish`. `bytes` is the plaintext, or `None` where this replica cannot read the sketches.
    Unsealed { name: ObjectName, bytes: Option<Bytes> },
}

impl SketchImage {
    fn page(&self) -> Option<PageRef> {
        match self {
            Self::Held { page, .. } | Self::Punctured(page) => Some(*page),
            Self::Unsealed { .. } => None,
        }
    }
    fn readable(&self) -> bool { matches!(self, Self::Held { .. } | Self::Unsealed { bytes: Some(_), .. }) }
}

/// The encoded schema page and the page it is stored as, `None` while there is no table and no name to record.
#[derive(Clone, Debug, Default)]
struct SchemaImage {
    bytes: Bytes,
    page: Option<PageRef>,
    /// The fold metadata's name-bearing part, CBOR-encoded; empty while it records nothing.
    names: Arc<Vec<u8>>,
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
    /// The join of the custody indexes of the table's live files, which [`BoundedCatalog::put_table`] recomputes from
    /// its leaves, so that a revocation finds the tables that may hold a group's rows without loading any leaf.
    custody: CustodyIndex,
    /// The custody revocations that still taint a live file of the table, which [`BoundedCatalog::put_table`] takes
    /// from its fold state.
    revocations: Vec<Revocation>,
    page: PageRef,
    body: Option<Arc<TableBody>>,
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

/// The catalog root a writer installs, folds and publishes. Scalars stay in memory for every table; leaves are resident
/// only for tables changed since install or loaded through [`BoundedCatalog::tries`], and are otherwise read through the
/// [`PageCache`].
#[derive(Clone, Debug)]
pub struct BoundedCatalog {
    store: PageStore,
    database_id: DatabaseId,
    at: Pos,
    next_page: u64,
    fold: FoldImage,
    fold_meta: MetaImage,
    schema: Arc<TableCatalog>,
    schema_page: SchemaImage,
    stats_page: StatsImage,
    /// Each table's sketch page, by oid, for every table holding sketches or whose sketches this replica cannot read.
    sketches: OrdMap<u32, SketchImage>,
    tables: OrdMap<TableRef, TableSlot>,
    cache: Arc<PageCache>,
    /// The successors [`BoundedCatalog::tries`] follows from each file to the descriptor a reader opens.
    successors: Arc<dyn super::Successors>,
    /// The column sketches of an erase-absorbing publication's outputs, read ahead of the synchronous step that folds
    /// it, as a table's leaves are; not part of the image.
    absorbed: Option<Arc<AbsorbedSketches>>,
}

/// The union of the column sketches the sealed meta files of `outputs` carry.
#[derive(Debug)]
pub struct AbsorbedSketches {
    outputs: Vec<ObjectName>,
    sketches: BTreeMap<String, Vec<u8>>,
}

impl AbsorbedSketches {
    pub fn sketches(&self) -> &BTreeMap<String, Vec<u8>> { &self.sketches }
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
    /// The position each of `files` was admitted at in this catalog's own log ([`Life::admitted_in`]), in the same order.
    admitted: Vec<Pos>,
    /// The position a fork or restore cap judges each of `files` at, in the same order.
    capped_at: Vec<Pos>,
    /// Whether a custody revocation the catalog records taints each of `files`, in the same order.
    revoked: Vec<bool>,
    /// The custody revocations that still taint a live file of the table, oldest first.
    revocations: Vec<Revocation>,
    last_erase: Option<Pos>,
}

impl TableTries {
    /// `own` is the database id of the catalog reading: a file another database id's catalog admitted is inherited, and a
    /// cap judges it by its data-through, the cut its trie key names, since the log position its `Publish` landed at lies
    /// above the parent root's cut, where the child's own positions also run. A file of its own is judged by its admission.
    fn of(table: &TableRef, body: Option<&TableBody>, (last_erase, revocations): (Option<Pos>, &[Revocation]), own: DatabaseId) -> Self {
        let live = || body.into_iter().flat_map(|body| body.cat.live_files());
        let life = |file: &LiveFile| body.and_then(|body| body.cat.life_of(&file.meta().object.name));
        let admitted = |file: &LiveFile| life(file).map_or(Pos(0), |life| life.admitted_in(own));
        let capped_at = |file: &LiveFile| if life(file).is_some_and(|life| life.producer == own) { admitted(file) } else {
            file.descriptor().trie_key.as_deref().and_then(|key| key.parse::<rtdb_format::keys::TrieKey>().ok())
                .map_or(Pos(0), |key| key.through())
        };
        Self { table: table.clone(), files: live().map(|file| file.meta().clone()).collect(),
            descriptors: live().map(|file| Arc::clone(file.descriptor())).collect(),
            firsts: live().map(|file| life(file).map_or(Pos(0), |life| life.first)).collect(),
            admitted: live().map(admitted).collect(),
            capped_at: live().map(capped_at).collect(),
            revoked: live().map(|file| {
                let position = life(file).map_or(Pos(0), |life| life.revocation_admitted_in(own));
                revocations.iter().any(|revocation| revocation.taints(position, file.descriptor()))
            }).collect(),
            revocations: revocations.to_vec(), last_erase }
    }
    /// The view through `successors`: each file's descriptor as the reading database opens it, and no file an erase
    /// emptied. The catalog's own names stay in [`TableTries::files`].
    async fn follow(self, successors: &dyn super::Successors) -> Result<Self> {
        let Self { table, files, descriptors, firsts, admitted, capped_at, revoked, revocations, last_erase } = self;
        let mut followed = Self {
            table, files: Vec::new(), descriptors: Vec::new(), firsts: Vec::new(), admitted: Vec::new(), capped_at: Vec::new(),
            revoked: Vec::new(), revocations, last_erase,
        };
        let files = files.into_iter().zip(descriptors).zip(firsts).zip(admitted).zip(capped_at).zip(revoked);
        for (((((file, descriptor), first), admitted), capped_at), revoked) in files {
            if let Some(descriptor) = successors.follow(&descriptor).await? {
                followed.files.push(file);
                followed.descriptors.push(descriptor);
                followed.firsts.push(first);
                followed.admitted.push(admitted);
                followed.capped_at.push(capped_at);
                followed.revoked.push(revoked);
            }
        }
        Ok(followed)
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
    /// Whether a custody revocation taints each of [`TableTries::files`]: it was admitted before the revocation and its
    /// custody index may hold the group, so it may still hold the group's clear columns. In the same order.
    pub fn revoked(&self) -> &[bool] { &self.revoked }
    /// The custody revocations that still taint a live file of the table, oldest first.
    pub fn revocations(&self) -> &[Revocation] { &self.revocations }
    /// The position each of [`TableTries::files`] was admitted at in this catalog's own log, in the same order: an
    /// inherited file's is 0, since it was live from that log's start.
    pub fn admitted(&self) -> &[Pos] { &self.admitted }
    /// The position a fork or restore cap judges each of [`TableTries::files`] at, in the same order: an inherited
    /// file's data-through, or the admission of one this catalog's database id admitted.
    pub fn capped_at(&self) -> &[Pos] { &self.capped_at }
    /// The table's latest erase, the witness a publication consuming a tainted file names.
    pub fn last_erase(&self) -> Option<Pos> { self.last_erase }
}

impl BoundedCatalog {
    /// `names` keys the names of the top pages this catalog writes: its lineage's [`ObjectNameKey`].
    pub fn empty(database_id: DatabaseId, schema: TableCatalog, store: &Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>) -> Self {
        // A seeded schema's page is named by the first step or fold metadata, so a delta from this image writes it.
        Self { store: PageStore { objects: Arc::clone(store), names }, database_id, at: Pos(0), next_page: 0, fold: FoldImage::default(),
            fold_meta: MetaImage::default(), schema: Arc::new(schema), schema_page: SchemaImage::default(),
            stats_page: StatsImage::default(), sketches: OrdMap::new(), tables: OrdMap::new(), cache,
            successors: Arc::new(super::NoSuccessors), absorbed: None }
    }

    /// Installs the image an `RootPublish` names: `root` is `root_name(database id, publish.through)` and the published digest.
    /// `names` is the key of the lineage `root` belongs to.
    pub async fn install(root: ObjectRef, store: &Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>) -> Result<Self> {
        let store = PageStore { objects: Arc::clone(store), names };
        let bytes = store.fetch(PageRef { name: root.name, digest: root.digest }).await?;
        let top: TopPage = decode(&bytes)?;
        if top.format != PAGE_FORMAT || top.database_id != root.name.database_id.0 {
            return Err(corrupt("The catalog root belongs to another database id or page format"));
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
        let mut named = BTreeMap::new();
        for TopSketch { oid, page } in top.sketches {
            if named.insert(oid, page.into_ref()).is_some() {
                return Err(corrupt(format!("The top page names two sketch pages of table oid {oid}")));
            }
        }
        let read: Vec<(u32, (SketchImage, BTreeMap<String, Vec<u8>>))> = {
            use futures::{StreamExt as _, TryStreamExt as _};
            let store = &store;
            futures::stream::iter(named.into_iter().map(|(oid, page)| async move { Ok::<_, Anomaly>((oid, read_sketch_page(store, page).await?)) }))
                .buffer_unordered(cache.sketch_fetches).try_collect().await?
        };
        let mut sketches = OrdMap::new();
        let mut hlls_by_oid = BTreeMap::new();
        for (oid, (image, hlls)) in read {
            sketches.insert(oid, image);
            hlls_by_oid.insert(oid, hlls);
        }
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
                let StatsTable { row_count, dropped, sketched, .. } = counts.remove(&wire.oid).unwrap_or_default();
                let hlls = hlls_by_oid.remove(&wire.oid).unwrap_or_default();
                stats.insert(wire.table.clone(), TableMeta {
                    column_types: types.column_types, declared_columns: types.declared_columns, row_count, hlls,
                    sketches_dropped: dropped, sketched,
                });
            }
            entries.push(TableEntry { oid: wire.oid, table: wire.table, slug: TableSlug::recorded(wire.slug)? });
        }
        if !counts.is_empty() {
            return Err(corrupt("The stats page counts a table the schema page records no column types for"));
        }
        if !hlls_by_oid.is_empty() {
            return Err(corrupt("The top page names a sketch page of a table the schema page records no column types for"));
        }
        let by_oid: BTreeMap<u32, TableRef> = entries.iter().map(|entry| (entry.oid, entry.table.clone())).collect();
        if by_oid.len() != entries.len() {
            return Err(corrupt("The schema page names one table oid twice"));
        }
        let schema = TableCatalog::from_schema(entries, stats)?.with_next_oid(page.next_oid).with_definitions(page.definitions)?;
        let tables = top.tables.into_iter().map(|wire| {
            let table = by_oid.get(&wire.oid).cloned().ok_or_else(|| corrupt("A catalog table's oid is not in its schema page"))?;
            let scalars = Scalars {
                flushed: Pos(wire.flushed), last_write: Pos(wire.last_write), last_erase: wire.last_erase.map(Pos),
                floor: Pos(wire.floor), retired: wire.retired.map(|(at, as_of)| TableRetirement { at: Pos(at), as_of }),
                l0: wire.l0, retiring: wire.retiring,
            };
            let custody = custody_of_wire(wire.custody, wire.custody_excluding)?;
            let revocations = revocations_of_wire(wire.revocations)?;
            Ok((table, TableSlot { scalars, custody, revocations, page: wire.page.into_ref(), body: None }))
        }).collect::<Result<_>>()?;
        let schema_page = SchemaImage { bytes: schema_bytes, page: schema_ref, names: Arc::new(page.names) };
        let stats_page = StatsImage { bytes: stats_bytes, page: stats_ref };
        let fold_meta = match top.fold_meta {
            TopMeta::Inline(bytes) => MetaImage { bytes: Arc::new(bytes), pages: Vec::new() },
            TopMeta::Paged(pages) => {
                let pages: Vec<PageRef> = pages.into_iter().map(WireRef::into_ref).collect();
                let mut bytes = Vec::new();
                for page in &pages {
                    let MetaPage { bytes: chunk } = decode(&store.fetch(*page).await?)?;
                    bytes.extend_from_slice(&chunk);
                }
                MetaImage { bytes: Arc::new(bytes), pages }
            }
        };
        Ok(Self { store, database_id: root.name.database_id, at: Pos(top.at), next_page: top.next_page, fold: top.fold,
            fold_meta, schema: Arc::new(schema), schema_page, stats_page, sketches, tables, cache,
            successors: Arc::new(super::NoSuccessors), absorbed: None })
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
            catalog.fold_meta.pages.iter().copied().chain(catalog.schema_page.page).chain(catalog.stats_page.page)
                .chain(catalog.sketches.values().filter_map(SketchImage::page)).collect()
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
        Ok(changes)
    }

    /// The image a fork child writes under `child`: pages it names from here on are `child`'s, and every page it leaves
    /// untouched keeps naming the stored page of the image it was forked from.
    /// So the child's first `write_delta`, from this image, writes only the pages changed since the fork and its top page.
    /// The image must be one whose pages are all stored, as an installed one's are.
    /// The child's own positions run from `basis` up, so the image stands at `basis`: the `Publish` records above the
    /// parent root's cut that it folded are the parent's, and their files are judged by their data-through.
    pub fn reincarnate(&self, child: DatabaseId, basis: Pos) -> Self {
        Self { database_id: child, next_page: 0, at: basis, ..self.clone() }
    }

    /// A new name for a page whose bytes are unchanged.
    fn rename(&mut self, digest: Digest) -> PageRef { PageRef { name: self.next_name(), digest } }

    /// The next page name of this database id.
    fn next_name(&mut self) -> ObjectName {
        let name = ObjectName { database_id: self.database_id, seq: LEAF_PAGE_SEQ | self.next_page };
        self.next_page += 1;
        name
    }

    pub fn database_id(&self) -> DatabaseId { self.database_id }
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

    /// The same image, whose [`BoundedCatalog::tries`] follows `successors` for the reading database.
    pub fn with_successors(&self, successors: Arc<dyn super::Successors>) -> Self { Self { successors, ..self.clone() } }

    /// The successors [`BoundedCatalog::tries`] follows.
    pub fn successors(&self) -> &Arc<dyn super::Successors> { &self.successors }

    /// The object key of the sketch page this image names for the table `oid`, if it names one.
    pub fn sketch_page_key(&self, oid: u32) -> Result<Option<ObjectKey>> {
        self.sketches.get(&oid).and_then(SketchImage::page).map(|page| self.store.key(page)).transpose()
    }

    /// Whether this replica holds a table's sketch page it cannot read: one an erase punctured, or one changed since.
    pub fn sketches_unavailable(&self) -> bool { self.sketches.values().any(|image| !image.readable()) }

    /// Whether this image names a sketch page it does not hold as stored: one named since its last root, whose digest
    /// its writer learns as it stores it, or one an erase punctured. Such an image takes those pages from the root that
    /// names them before it is compared with that root ([`BoundedCatalog::with_adopted_sketches`]).
    pub fn adopts_sketches(&self) -> bool { self.sketches.values().any(|image| !matches!(image, SketchImage::Held { .. })) }

    /// The tables whose sketches a writer drops before it publishes a root: those `erased` names past their last drop,
    /// and those whose sketch page this replica cannot read, which it could not encode the next change of.
    pub fn sketch_drops(&self, erased: &crate::LineageErasures) -> Vec<rtdb_format::db_log::DroppedSketches> {
        let mut drops = self.schema.sketch_drops(erased);
        for (oid, image) in self.sketches.iter() {
            if image.readable() || drops.iter().any(|drop| drop.oid == *oid) { continue; }
            drops.push(rtdb_format::db_log::DroppedSketches { oid: *oid, through: 0 });
        }
        drops.sort_by_key(|drop| drop.oid);
        drops
    }

    /// This image with each sketch page named since its last root stored through `store`, and named by the digest of
    /// its bytes as stored: what a writer does before it writes the root that names them.
    /// A page that already holds the same plaintext, stored by an earlier attempt at the same root, keeps its digest.
    /// A table whose sketches this replica cannot read refuses `rtdb.catalog/sketch-unreadable`: a writer drops those
    /// sketches before it cuts a root.
    pub async fn with_sealed_sketches(&self, store: &Arc<dyn ObjectStore>) -> Result<Self> {
        let mut next = self.clone();
        for (oid, image) in self.sketches.iter() {
            let SketchImage::Unsealed { name, bytes } = image else { continue };
            let bytes = bytes.clone().ok_or_else(|| Anomaly::fault("rtdb.catalog/sketch-unreadable",
                format!("Table oid {oid}'s sketch page changed since it was punctured, and this replica cannot encode it")))?;
            let stored = store.put_unit(&UnitName::new(page_key(name)?)?, ObjectForm::Opaque, bytes.clone()).await?;
            next.sketches.insert(*oid, SketchImage::Held { page: PageRef { name: *name, digest: stored.sha256 }, bytes });
        }
        Ok(next)
    }

    /// This catalog taking, for each sketch page it does not hold as stored, the page `root` names for the table, and
    /// reading it where it still opens: what every replica, the writer included, does before it compares its image with
    /// `root`'s, since only the writer that stored a page learns its digest.
    /// A page this replica named takes the root's only where the root names it by the same name and, where this replica
    /// reads the table's sketches, the root's page opens to the same plaintext, so a root it disagrees with is refused.
    /// A replica that installed a root whose sketch page an erase punctured folds the table's later changes without the
    /// registers its writer merged them into, so it takes those from the root's page.
    pub async fn with_adopted_sketches(&self, root: ObjectRef) -> Result<Self> {
        if !self.adopts_sketches() { return Ok(self.clone()); }
        let top: TopPage = decode(&self.store.fetch(PageRef { name: root.name, digest: root.digest }).await?)?;
        let named: BTreeMap<u32, PageRef> = top.sketches.into_iter().map(|sketch| (sketch.oid, sketch.page.into_ref())).collect();
        let mut next = self.clone();
        let mut schema = (*self.schema).clone();
        for (oid, image) in self.sketches.iter() {
            let Some(page) = named.get(oid).copied() else { continue };
            let held = match image {
                SketchImage::Held { .. } => continue,
                SketchImage::Punctured(held) if *held == page => None,
                SketchImage::Unsealed { name, bytes } if *name == page.name => bytes.as_ref(),
                SketchImage::Punctured(_) | SketchImage::Unsealed { .. } => continue,
            };
            let (adopted, hlls) = read_sketch_page(&self.store, page).await?;
            if let (Some(held), SketchImage::Held { bytes, .. }) = (held, &adopted) && held != bytes { continue; }
            if let Some(table) = schema.table_of(*oid).cloned() {
                schema.set_hlls(&table, hlls);
            }
            next.sketches.insert(*oid, adopted);
        }
        next.schema = Arc::new(schema);
        Ok(next)
    }

    /// This image holding each sketch page `sealed`, an image of the same catalog, stores where this one names the same
    /// page unstored: a writer's head once the root it cut from that page is written.
    pub fn with_sealed_sketches_of(&self, sealed: &BoundedCatalog) -> Self {
        let mut next = self.clone();
        for (oid, image) in self.sketches.iter() {
            let SketchImage::Unsealed { name, bytes: Some(bytes) } = image else { continue };
            if let Some(SketchImage::Held { page, bytes: stored }) = sealed.sketches.get(oid)
                && page.name == *name && stored == bytes
            {
                next.sketches.insert(*oid, SketchImage::Held { page: *page, bytes: stored.clone() });
            }
        }
        next
    }

    /// Whether this replica folded a change of a table's sketches since their page was punctured, whose page it cannot
    /// encode, so cannot store, until it takes the page from a root.
    pub fn sketches_pending(&self) -> bool {
        self.sketches.values().any(|image| matches!(image, SketchImage::Unsealed { bytes: None, .. }))
    }

    /// This catalog with the sketches of each table whose sketch page it cannot encode cleared, as an erase clears them.
    pub fn without_pending_sketches(&self) -> Self {
        let mut registry = (*self.schema).clone();
        for (oid, _) in self.sketches.iter().filter(|(_, image)| matches!(image, SketchImage::Unsealed { bytes: None, .. })) {
            if let Some(table) = self.schema.table_of(*oid) { registry = registry.without_sketches(table); }
        }
        self.with_table_catalog(Arc::new(registry))
    }

    /// The oids of the tables among `tables` whose sketches this catalog took before it dropped them for an erase
    /// admitted at `t_e`: those whose sketch page it names may hold that erase's values. A table whose last
    /// `SketchesDropped` covers `t_e` was sketched again only from rows applied after it.
    pub fn undropped_oids(&self, tables: &[TableRef], t_e: Timestamp) -> BTreeSet<u32> {
        tables.iter().filter_map(|table| {
            let entry = self.schema.entry(table)?;
            let dropped = self.schema.metadata(table).and_then(|meta| meta.sketches_dropped);
            dropped.is_none_or(|drop| !drop.covers(t_e)).then_some(entry.oid)
        }).collect()
    }

    /// The catalog after the `RootPublish` of a root through `t_through` is folded under the history window `window` and
    /// the oldest pin `pin`.
    /// This catalog folding an `RootPublish`: the history floor raised, and the definitions ended at or below the floor
    /// pruned from the registry and its schema page.
    pub fn with_published(&self, t_through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>) -> Self {
        let mut fold = self.fold.clone();
        fold.fold_publish(t_through, window, pin);
        let mut next = self.with_fold(fold);
        if let Some(schema) = next.schema.without_definitions_ended_by(next.fold.read_floor()) {
            next.schema = Arc::new(schema);
            next.rename_schema();
        }
        next
    }

    /// `schema` without the definitions ended at or below this catalog's history floor, which a registry adopted from
    /// a head's transactions may still hold.
    fn pruned(&self, schema: Arc<TableCatalog>) -> Arc<TableCatalog> {
        schema.without_definitions_ended_by(self.fold.read_floor()).map_or(schema, Arc::new)
    }

    /// Whether this catalog is `root`'s but for the history floor folded since. One naming a sketch page it has not
    /// stored has changed since any root.
    pub fn is_unchanged_since(&self, root: &Self) -> bool {
        let floored = root.with_fold(FoldImage { readable_from: self.fold.readable_from, ..root.fold.clone() });
        matches!((floored.top_digest(), self.top_digest()), (Ok(root), Ok(this)) if root == this)
    }
    /// This catalog with the oids `allocated` gave since it was folded, by the transactions its head has staged, so a
    /// table's oid is the one its first transaction took rather than one a `Publish` would allocate.
    pub fn with_allocations_of(&self, allocated: &TableCatalog) -> Result<Self> {
        let schema = self.pruned(Arc::new(self.schema.with_allocations_of(allocated)?));
        if schema == self.schema { return Ok(self.clone()); }
        let mut next = Self { schema, ..self.clone() };
        next.rename_schema();
        next.rename_sketches(&self.schema);
        next.rename_stats();
        Ok(next)
    }
    pub fn with_table_catalog(&self, schema: Arc<TableCatalog>) -> Self {
        let mut next = Self { schema: self.pruned(schema), ..self.clone() };
        next.rename_schema();
        next.rename_sketches(&self.schema);
        next.rename_stats();
        next
    }
    /// The catalog recording `meta` as its fold metadata; past `INLINE_META_BYTES` it is written as pages under the top page.
    /// Its name-bearing part goes to the schema page.
    pub fn with_fold_meta(&self, meta: &FoldMeta) -> Result<Self> {
        let mut next = self.clone();
        let named = meta.named();
        let names = if named.is_empty() { Vec::new() } else { cbor(&named)? };
        if *next.schema_page.names != names {
            next.schema_page.names = Arc::new(names);
            next.rename_schema();
        } else if next.schema_page.page.is_none() {
            next.rename_schema();
        }
        // Self-describing, so the fields `FoldMeta` skips while empty decode as their defaults.
        let bytes = cbor(meta)?;
        if *self.fold_meta.bytes == bytes { return Ok(next); }
        let pages: Vec<PageRef> = if bytes.len() <= INLINE_META_BYTES { Vec::new() } else {
            bytes.chunks(META_PAGE_BYTES).map(|chunk| next.name_page(&MetaPage { bytes: chunk.to_vec() })).collect()
        };
        next.fold_meta = MetaImage { bytes: Arc::new(bytes), pages };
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

    /// `σ_cat`: what an `RootPublish` names as `fold`, binding the top page with the intake high-water marks and the history
    /// floor, so replay to the same position reproduces it.
    /// Refuses as [`BoundedCatalog::top_digest`] does.
    pub fn fold_digest(&self) -> Result<Digest> {
        Ok(sigma_cat(&CatalogMetadata {
            catalog: self.top_digest()?, intake: &self.fold.intake(), history_floor: Pos(self.fold.history_floor),
        }))
    }

    pub fn l0_count(&self, table: &TableRef) -> u32 { self.tables.get(table).map_or(0, |slot| slot.scalars.l0) }

    /// The tables whose live files may hold rows of custody `group`, from the join of their files' custody indexes,
    /// without loading any leaf: never fewer than hold one.
    pub fn custody_tables(&self, group: &CustodyGroup) -> impl Iterator<Item = &TableRef> + '_ {
        let group = *group;
        self.tables.iter().filter(move |(_, slot)| slot.custody.may_hold(&group)).map(|(table, _)| table)
    }

    /// Admits a new publication before the writer appends it. Horizon jobs name all retained files live at their base.
    pub fn decide(&self, at: Pos, record: &PublishRecord) -> Decision {
        let publication = record.publication();
        let cat = match self.published_table(record).and_then(|table| self.table_cat(table)) {
            Ok(cat) => cat,
            Err(refusal) => return refusal.0,
        };
        let decision = cat.decide(at, self.database_id, record);
        if decision == Decision::Applied && publication.horizon.is_some() && let Some(name) = cat.life().filter(|(name, life)| {
            covers_cut(life.admitted_in(self.database_id).0, life.removed.map(|removed| removed.0), publication.base.0)
                && !publication.inputs.contains(name)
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
                let cat = self.table_cat(table)?.publish(at, self.database_id, record)?;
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
            CatalogEvent::Revoke(revocation) => {
                if !accepts_erase_position(self.at.0, at.0, revocation.at().0) {
                    return Err(CatalogRefusal(Decision::InvalidErasurePosition {
                        erase: revocation.at(), applying: at, catalog: self.at,
                    }));
                }
                let reached: Vec<TableRef> = self.custody_tables(revocation.group()).cloned().collect();
                for table in reached {
                    let slot = next.tables.get_mut(&table).expect("a table the catalog holds");
                    if !slot.revocations.contains(revocation) { slot.revocations.push(*revocation); }
                }
            }
            CatalogEvent::Advance => {}
            // The sketches are dropped from the registry as the head folds the event, beside an erase's.
            CatalogEvent::DropSketches(tables) => {
                if let Some(table) = tables.iter().find(|table| self.schema.table_of(table.oid).is_none()) {
                    return Err(CatalogRefusal(Decision::UnregisteredOid(table.oid)));
                }
            }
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
        match candidate.step(at, event) {
            Ok(next) => match event {
                CatalogEvent::Publish(record) if record.publication().absorbs_erase.is_some() =>
                    Ok(Ok(next.reading_absorbed_sketches(record, table).await?)),
                _ => Ok(Ok(next)),
            },
            Err(refusal) => Ok(Err(refusal)),
        }
    }

    /// This catalog holding the column sketches of `event`'s outputs when it is a `Publish` that absorbs an erase, read
    /// from their sealed meta files, for [`BoundedCatalog::absorbed_sketches`]; otherwise this catalog unchanged.
    /// A meta file written without sketches adds none, so the table's estimate can only come out low.
    /// A publication the table already records is not read again, since its outputs may since have been collected.
    pub async fn with_absorbed_sketches(&self, event: &CatalogEvent) -> Result<Self> {
        let CatalogEvent::Publish(record) = event else { return Ok(self.clone()); };
        if record.publication().absorbs_erase.is_none() || self.absorbed_sketches(record).is_some() { return Ok(self.clone()); }
        let Ok(table) = self.published_table(record) else { return Ok(self.clone()); };
        let recorded = self.load_resident(table).await?.is_some_and(|body| {
            record.publication().outputs.iter().any(|output| body.cat.life_of(&output.name).is_some())
        });
        if recorded { return Ok(self.clone()); }
        self.reading_absorbed_sketches(record, table).await
    }

    async fn reading_absorbed_sketches(&self, record: &PublishRecord, table: &TableRef) -> Result<Self> {
        let outputs: Vec<ObjectName> = record.publication().outputs.iter().map(|output| output.name).collect();
        let slug = &self.schema.entry(table)
            .ok_or_else(|| Anomaly::fault("rtdb.catalog/absorbed-sketches", "A published table has no registry entry"))?.slug;
        let mut sketches = BTreeMap::<String, Vec<u8>>::new();
        for descriptor in &record.wire().outputs {
            let trie = crate::CatalogTrie::published(descriptor)?;
            let key = trie.metadata_key(slug)?;
            let length = trie.metadata_file_size
                .ok_or_else(|| Anomaly::fault("rtdb.catalog/absorbed-sketches", "An erase-absorbing output records no meta file length"))?;
            // Refuses as resource-exhausted, to be retried: skipping the read would fold a stats page the writer's differs from.
            let funded = self.cache.reads.prepay(sketch_read_bound(length)?)?;
            let bytes = match trie.metadata_object() {
                Some(expected) => self.store.objects.get_expecting_sealed(&key, &expected).await?,
                None => self.store.objects.get(&key).await?,
            };
            let _held = funded.reserve(bytes.len())?;
            let opened = rtdb_format::metadata::MetadataFile::read_reserved(
                std::io::Cursor::new(bytes), trie.run_index.as_ref().map(|index| (index, length)), &funded)?;
            for (name, sketch) in opened.file.column_sketches()?.into_iter().flatten() {
                let joined = match sketches.get(&name) {
                    Some(previous) => rtdb_format::hll::combine(previous, &sketch)?,
                    None => sketch,
                };
                sketches.insert(name, joined);
            }
        }
        Ok(Self { absorbed: Some(Arc::new(AbsorbedSketches { outputs, sketches })), ..self.clone() })
    }

    /// The column sketches [`BoundedCatalog::with_absorbed_sketches`] read for `record`'s outputs, if it read them.
    pub fn absorbed_sketches(&self, record: &PublishRecord) -> Option<&AbsorbedSketches> {
        self.absorbed.as_deref().filter(|absorbed| absorbed.outputs.iter().eq(record.publication().outputs.iter().map(|output| &output.name)))
    }

    /// This catalog without the sketches [`BoundedCatalog::with_absorbed_sketches`] read, once their event is folded.
    pub fn without_absorbed_sketches(&self) -> Self {
        if self.absorbed.is_none() { return self.clone(); }
        Self { absorbed: None, ..self.clone() }
    }

    /// The table's first ordered retirement, available without reading its file pages.
    /// Whether any table's file lifetimes still name one of `names`, as a `Removed` step reads them: a `Removed`
    /// naming none changes no table. Every table must be resident, as a `Removed` makes them.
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
            let revocations = slot.revocations.clone();
            slot.body = Some(body);
            next.put_table(table, TableCat { flushed, last_write, last_erase, revocations, floor, retired, ..cat });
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
        let Some(slot) = self.tables.get(table) else { return Ok(Arc::new(TableTries::of(table, None, (None, &[]), self.database_id))); };
        let body = match self.resident(table) {
            Ok(Some(body)) => body,
            _ => self.load(table).await?,
        };
        Ok(Arc::new(TableTries::of(table, Some(body.as_ref()), (slot.scalars.last_erase, &slot.revocations), self.database_id).follow(self.successors.as_ref()).await?))
    }

    /// Whether `decide` and `step` can fold an event of `table` without loading its leaves first.
    pub fn is_resident(&self, table: &TableRef) -> bool {
        !self.tables.contains_key(table) || matches!(self.resident(table), Ok(Some(_)))
    }

    /// The table's file view if its leaves are resident now, without loading them; a table the catalog does not hold
    /// has no files.
    /// Following successors reads keyrings, which this cannot wait on, so a catalog whose reader follows any answers
    /// only for a table it does not hold: every other view goes through [`Self::tries`], and no sync path ever shows a
    /// descriptor an erase replaced.
    pub fn resident_tries(&self, table: &TableRef) -> Option<Arc<TableTries>> {
        let Some(slot) = self.tables.get(table) else { return Some(Arc::new(TableTries::of(table, None, (None, &[]), self.database_id))); };
        if !self.successors.none_apply() { return None; }
        let body = self.resident(table).ok().flatten()?;
        Some(Arc::new(TableTries::of(table, Some(body.as_ref()), (slot.scalars.last_erase, &slot.revocations), self.database_id)))
    }

    /// The pages named since `since`, ending with the top page named for the transaction cut `through` an `RootPublish`
    /// will name. A flush's own `Publish` records lie above its cut, so `at()` may exceed `through`.
    /// Sketch pages are not among them: [`BoundedCatalog::with_sealed_sketches`] stores them first, since the top page
    /// names each by the digest storing it gives.
    pub fn write_delta(&self, since: &BoundedCatalog, through: Pos) -> Result<CatalogDelta> {
        if since.database_id != self.database_id || since.next_page > self.next_page {
            return Err(Anomaly::incorrect("rtdb.catalog/delta-base", "A catalog delta must start from an earlier image of the same catalog"));
        }
        if through.0 & TOP_PAGE_SEQ != 0 {
            return Err(Anomaly::incorrect("rtdb.catalog/root-cut", "A catalog root's cut exceeds the top-page name space"));
        }
        let fresh = |page: &PageRef| page.name.database_id == self.database_id && page.name.seq & !LEAF_PAGE_SEQ >= since.next_page;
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
        if let Some(page) = self.schema_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.schema_page.bytes.clone()));
        }
        if let Some(page) = self.stats_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.stats_page.bytes.clone()));
        }
        let (top, digest) = self.top_page()?;
        pages.push((root_name(self.database_id, through), top));
        Ok(CatalogDelta { pages, top: digest, names: self.store.names.clone() })
    }

    /// The digest of the top page: refuses `rtdb.catalog/sketch-unsealed` for an image naming a sketch page whose
    /// digest it does not hold yet, which [`BoundedCatalog::with_sealed_sketches`] or
    /// [`BoundedCatalog::with_adopted_sketches`] gives it.
    pub fn top_digest(&self) -> Result<Digest> { self.top_page().map(|(_, digest)| digest) }

    fn top_page(&self) -> Result<(Bytes, Digest)> {
        let top = TopPage {
            format: PAGE_FORMAT, database_id: self.database_id.0, at: self.at.0, next_page: self.next_page,
            fold: self.fold.clone(),
            fold_meta: if self.fold_meta.pages.is_empty() { TopMeta::Inline(self.fold_meta.bytes.as_ref().clone()) }
                else { TopMeta::Paged(self.fold_meta.pages.iter().copied().map(WireRef::of).collect()) },
            schema: self.schema_page.page.map(WireRef::of),
            stats: self.stats_page.page.map(WireRef::of),
            sketches: self.sketches.iter().map(|(oid, image)| {
                let page = image.page().ok_or_else(|| Anomaly::fault("rtdb.catalog/sketch-unsealed",
                    format!("Table oid {oid}'s sketch page is not stored yet, so its root has no digest for it")))?;
                Ok(TopSketch { oid: *oid, page: WireRef::of(page) })
            }).collect::<Result<_>>()?,
            tables: self.tables.iter().map(|(table, slot)| Ok(TopTable {
                oid: self.schema.entry(table).map(|entry| entry.oid)
                    .ok_or_else(|| Anomaly::fault("rtdb.catalog/unregistered-table", format!("The catalog table {table} has no oid")))?,
                flushed: slot.scalars.flushed.0, last_write: slot.scalars.last_write.0,
                last_erase: slot.scalars.last_erase.map(|pos| pos.0), floor: slot.scalars.floor.0,
                retired: slot.scalars.retired.map(|retirement| (retirement.at.0, retirement.as_of)),
                l0: slot.scalars.l0, retiring: slot.scalars.retiring,
                custody: slot.custody.listed().map(|groups| groups.iter().copied().collect()),
                custody_excluding: slot.custody.excluded().map(|groups| groups.iter().copied().collect()).unwrap_or_default(),
                revocations: slot.revocations.iter().map(|revocation| (revocation.at().0, *revocation.group())).collect(),
                page: WireRef::of(slot.page),
            })).collect::<Result<_>>()?,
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
        Ok(TableCat { leaves, flushed, last_write, last_erase, revocations: slot.revocations.clone(), floor, retired })
    }

    async fn load(&self, table: &TableRef) -> Result<Arc<TableBody>> {
        let store = &self.store;
        let slot = &self.tables[table];
        let page: TablePage = decode(&store.fetch(slot.page).await?)?;
        let mut cat = TableCat {
            leaves: OrdMap::new(), flushed: slot.scalars.flushed, last_write: slot.scalars.last_write,
            last_erase: slot.scalars.last_erase, revocations: slot.revocations.clone(), floor: slot.scalars.floor,
            retired: slot.scalars.retired,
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
            definitions: self.schema.definitions().map(|(key, held)| (key.clone(), held.clone())).collect(),
        };
        let bytes = if page.tables.is_empty() && page.names.is_empty() && page.definitions.is_empty() { Bytes::new() }
            else { encode(&page).expect("catalog pages are plain data and always encode") };
        if bytes == self.schema_page.bytes { return false; }
        self.schema_page.page = (!bytes.is_empty()).then(|| self.rename(sha256(&bytes)));
        self.schema_page.bytes = bytes;
        true
    }

    /// Names a new sketch page for each table whose sketches changed since `previous`, as its generation counts them,
    /// in registry order and ahead of the stats page, so that a replica that cannot read the table's sketches names exactly
    /// the pages its writer names. A table whose sketches were cleared since holds only what it took after the clear,
    /// which every replica reads alike; one whose sketches went or that holds none names no page.
    /// A named page is unsealed until its writer stores it or a root that names it gives its digest.
    /// The registry holds no sketch of a table whose page this replica cannot read.
    /// A table whose oid was renewed since `previous` takes its page across to the new oid as it is, held, punctured or
    /// unsealed, so a root names the sketches the registry still holds and every replica names the same page.
    fn rename_sketches(&mut self, previous: &TableCatalog) {
        let mut schema: Option<TableCatalog> = None;
        let registry = Arc::clone(&self.schema);
        for entry in registry.entries() {
            let Some(was) = previous.entry(&entry.table).map(|held| held.oid).filter(|was| *was != entry.oid) else { continue };
            if let Some(image) = self.sketches.remove(&was) { self.sketches.insert(entry.oid, image); }
        }
        let counted: BTreeSet<u32> = registry.entries().filter(|entry| registry.metadata(&entry.table).is_some())
            .map(|entry| entry.oid).collect();
        let gone: Vec<u32> = self.sketches.keys().copied().filter(|oid| !counted.contains(oid)).collect();
        for oid in gone { self.sketches.remove(&oid); }
        for entry in registry.entries() {
            let (oid, table) = (entry.oid, &entry.table);
            let Some(meta) = registry.metadata(table) else { continue };
            let before = previous.metadata(table).map(|meta| meta.sketched).unwrap_or_default();
            let unreadable = self.sketches.get(&oid).is_some_and(|image| !image.readable());
            if meta.sketched == before {
                if unreadable && !meta.hlls.is_empty() {
                    schema.get_or_insert_with(|| (*registry).clone()).set_hlls(table, BTreeMap::new());
                }
                continue;
            }
            if unreadable && !meta.sketched.cleared_since(before) {
                let name = self.next_name();
                self.sketches.insert(oid, SketchImage::Unsealed { name, bytes: None });
                if !meta.hlls.is_empty() {
                    schema.get_or_insert_with(|| (*registry).clone()).set_hlls(table, BTreeMap::new());
                }
            } else if meta.hlls.is_empty() {
                self.sketches.remove(&oid);
            } else {
                let bytes = encode(&SketchPage { hlls: meta.hlls.clone() }).expect("catalog pages are plain data and always encode");
                let name = self.next_name();
                self.sketches.insert(oid, SketchImage::Unsealed { name, bytes: Some(bytes) });
            }
        }
        if let Some(schema) = schema { self.schema = Arc::new(schema); }
    }

    /// Names a new stats page when the statistics' encoding changed. A table that has counted nothing is left out, and
    /// install reads it back as counting nothing, so a seeded schema needs no stats page.
    fn rename_stats(&mut self) {
        let page = StatsPage {
            tables: self.schema.entries().filter_map(|entry| {
                let meta = self.schema.metadata(&entry.table)?;
                Some(StatsTable { oid: entry.oid, row_count: meta.row_count, dropped: meta.sketches_dropped, sketched: meta.sketched })
                    .filter(StatsTable::counts_anything)
            }).collect(),
        };
        let bytes = if page.tables.is_empty() { Bytes::new() }
            else { encode(&page).expect("catalog pages are plain data and always encode") };
        if bytes == self.stats_page.bytes { return; }
        self.stats_page.page = (!bytes.is_empty()).then(|| self.rename(sha256(&bytes)));
        self.stats_page.bytes = bytes;
    }

    fn ensure_table(&mut self, table: &TableRef) {
        if self.tables.contains_key(table) { return; }
        let body = TableBody { cat: TableCat::default(), leaves: OrdMap::new() };
        let page = self.name_page(&TablePage::of(&body.leaves));
        self.tables.insert(table.clone(), TableSlot { scalars: Scalars::default(), custody: CustodyIndex::none(), revocations: Vec::new(), page, body: Some(Arc::new(body)) });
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
        let page = self.name_page(&TablePage::of(&leaves));
        let slot = self.tables.get_mut(table).expect("ensured table");
        slot.scalars = Scalars {
            flushed: cat.flushed, last_write: cat.last_write, last_erase: cat.last_erase, floor: cat.floor, retired: cat.retired,
            l0: cat.l0_count(), retiring: cat.retiring() as u64,
        };
        slot.custody = cat.custody();
        slot.revocations = cat.revocations.clone();
        slot.page = page;
        slot.body = Some(Arc::new(TableBody { cat, leaves }));
    }

    fn name_page<T: Serialize>(&mut self, page: &T) -> PageRef {
        let name = ObjectName { database_id: self.database_id, seq: LEAF_PAGE_SEQ | self.next_page };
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
                if top.format != PAGE_FORMAT || top.database_id != root.name.database_id.0 {
                    return Err(corrupt("The catalog root belongs to another database id or page format"));
                }
                if let TopMeta::Paged(pages) = top.fold_meta {
                    self.ready.extend(pages.into_iter().map(WireRef::into_ref));
                }
                self.ready.extend(top.schema.map(WireRef::into_ref));
                self.ready.extend(top.stats.map(WireRef::into_ref));
                self.ready.extend(top.sketches.into_iter().map(|sketch| sketch.page.into_ref()));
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
/// Each cached page holds a reservation on the cache's share of the writer's memory budget; when the budget has no
/// room, the cache evicts, and a page it still cannot fit is left uncached rather than refused.
#[derive(Debug)]
pub struct PageCache {
    share: Arc<MemoryBudget>,
    /// What a read the catalog holds only while it folds an event, such as an output's meta file, is funded from.
    reads: Arc<MemoryBudget>,
    /// How many sketch pages an install fetches at once.
    sketch_fetches: usize,
    inner: Mutex<CacheInner>,
}

/// How many sketch pages an install fetches at once, unless its cache is configured otherwise.
pub const DEFAULT_SKETCH_FETCHES: usize = 16;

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
    /// `share` is the cache's scope of the writer's budget; its limit is the cache's size.
    /// Its transient reads are funded from `share` too.
    pub fn new(share: Arc<MemoryBudget>) -> Arc<Self> { Self::funding_reads_from(Arc::clone(&share), share) }

    /// A cache whose transient reads are funded from `reads`, the writer's budget, so that a cache sized at nothing
    /// still folds an event that reads one.
    pub fn funding_reads_from(share: Arc<MemoryBudget>, reads: Arc<MemoryBudget>) -> Arc<Self> {
        Self::fetching_sketches(share, reads, std::num::NonZeroUsize::new(DEFAULT_SKETCH_FETCHES).expect("the default is not zero"))
    }

    /// A cache whose installs fetch up to `sketch_fetches` sketch pages at once.
    pub fn fetching_sketches(share: Arc<MemoryBudget>, reads: Arc<MemoryBudget>, sketch_fetches: std::num::NonZeroUsize) -> Arc<Self> {
        Arc::new(Self { share, reads, sketch_fetches: sketch_fetches.get(), inner: Mutex::default() })
    }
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
struct WireRef { database_id: Digest, seq: u64, digest: Digest }

impl WireRef {
    fn of(page: PageRef) -> Self { Self { database_id: page.name.database_id.0, seq: page.name.seq, digest: page.digest } }
    fn into_ref(self) -> PageRef {
        PageRef { name: ObjectName { database_id: DatabaseId(self.database_id), seq: self.seq }, digest: self.digest }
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
    /// The table's custody index: its groups ascending, `None` for any group but `custody_excluding`'s.
    custody: Option<Vec<CustodyGroup>>,
    /// Empty where `custody` lists the groups: the groups ascending that every live file of the table excludes.
    custody_excluding: Vec<CustodyGroup>,
    /// The revocations that still taint a live file, by position ascending.
    revocations: Vec<(u64, CustodyGroup)>,
    page: WireRef,
}

#[derive(Serialize, Deserialize)]
struct TopPage {
    format: u32,
    database_id: Digest,
    at: u64,
    next_page: u64,
    fold: FoldImage,
    fold_meta: TopMeta,
    schema: Option<WireRef>,
    stats: Option<WireRef>,
    /// Each sketch page by table oid, committed to by its digest alone.
    sketches: Vec<TopSketch>,
    tables: Vec<TopTable>,
}

#[derive(Serialize, Deserialize)]
struct TopSketch {
    oid: u32,
    page: WireRef,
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
    /// The ordinal each definition version was given, the row that put it and when a later event on the row ended it;
    /// it names the definitions by their rows' `_id`s.
    definitions: Vec<(crate::catalog::DefinitionKey, crate::catalog::HeldDefinition)>,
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

/// The catalog's statistics page: by table oid, the row count and the marks of the table's sketch drops and changes.
/// No value derives any of it, so no erase punctures it.
#[derive(Default, Serialize, Deserialize)]
struct StatsPage {
    tables: Vec<StatsTable>,
}

#[derive(Default, Serialize, Deserialize)]
struct StatsTable {
    oid: u32,
    row_count: i64,
    dropped: Option<SketchDrop>,
    sketched: SketchGeneration,
}

impl StatsTable {
    /// Whether the table counts anything a stats page records: a table that does not is left out of the page.
    fn counts_anything(&self) -> bool {
        self.row_count != 0 || self.dropped.is_some() || self.sketched != SketchGeneration::default()
    }
}

/// One table's column sketches, keyed by column name. A sketch's registers are a function of the column's hashed
/// values, so they are held nowhere but this page, a sealed unit of its own.
#[derive(Serialize, Deserialize)]
struct SketchPage {
    hlls: BTreeMap<String, Vec<u8>>,
}

/// The sketch page `page`, as this replica holds it, with the sketches it reads there: none where an erase punctured it.
/// The page is checked against the digest of its bytes as stored, which is what its root commits to.
async fn read_sketch_page(store: &PageStore, page: PageRef) -> Result<(SketchImage, BTreeMap<String, Vec<u8>>)> {
    let expected = rtdb_storage::ExpectedObject { sha256: page.digest, length: None };
    match store.objects.get_expecting_sealed(&store.key(page)?, &expected).await {
        Ok(bytes) => {
            let SketchPage { hlls } = decode(&bytes)?;
            if hlls.is_empty() { return Err(corrupt("A sketch page holds no sketch")); }
            Ok((SketchImage::Held { page, bytes }, hlls))
        }
        Err(rtdb_storage::Error::KeyPunctured { .. }) => Ok((SketchImage::Punctured(page), BTreeMap::new())),
        Err(error) => Err(error.into()),
    }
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
struct WireLife { database_id: Digest, seq: u64, admitted: u64, removed: Option<u64>, first: u64, producer: Digest, carried: Option<u64> }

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
                database_id: name.database_id.0, seq: name.seq, admitted: life.admitted.0, removed: life.removed.map(|pos| pos.0),
                first: life.first.0, producer: life.producer.0, carried: life.carried.map(|pos| pos.0),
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
            leaf.life.insert(ObjectName { database_id: DatabaseId(life.database_id), seq: life.seq },
                Life { admitted: Pos(life.admitted), removed: life.removed.map(Pos), first: Pos(life.first),
                    producer: DatabaseId(life.producer), carried: life.carried.map(Pos) });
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

/// The revocations a top page records for a table: by position strictly ascending.
fn revocations_of_wire(revocations: Vec<(u64, CustodyGroup)>) -> Result<Vec<Revocation>> {
    if revocations.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
        return Err(corrupt("A catalog table's custody revocations are not in position order"));
    }
    Ok(revocations.into_iter().map(|(at, group)| Revocation::recorded(Pos(at), group)).collect())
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

fn encode<T: Serialize>(value: &T) -> Result<Bytes> {
    bincode::serialize(value).map(Bytes::from).map_err(|error| Anomaly::fault("rtdb.catalog/page-encode", error.to_string()))
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    bincode::deserialize(bytes).map_err(|error| corrupt(error.to_string()))
}

/// What reading one output's meta file for its column sketches is funded with: the stored bytes, and the decoded
/// statistics and directory, which `MetadataFile::read_reserved` bounds by a multiple of them.
fn sketch_read_bound(length: u64) -> Result<usize> {
    usize::try_from(length).ok().and_then(|length| length.checked_mul(8)).and_then(|bytes| bytes.checked_add(1 << 20))
        .ok_or_else(|| Anomaly::incorrect("rtdb.catalog/absorbed-sketches", "An output's meta file exceeds addressable memory"))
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
    use rtdb_storage::ReservedReads;

    fn database_id() -> DatabaseId { DatabaseId([3; 32]) }
    fn table() -> TableRef { TableRef::new("public", "docs") }
    /// The registry the database's allocator would hold once transactions had written each table these tests name.
    fn registry() -> TableCatalog {
        TableCatalog::default().with_entries_for(["docs", "other", "archive", "still_live", "secret_table", "later"]
            .map(|name| TableRef::new("public", name))).unwrap()
    }
    fn oid(table: &TableRef) -> u32 { registry().entry(table).unwrap().oid }
    fn output(seq: u64) -> ObjectRef { ObjectRef { name: ObjectName { database_id: database_id(), seq }, digest: [seq as u8; 32] } }
    fn l0(seq: u64) -> publication::File {
        publication::File {
            data: Some(publication::PhysicalObject { sealed: None,
                name: Some(output(seq).name.into()), sha256: Some(output(seq).digest.to_vec()), length: Some(1), version: None,
            }),
            trie_key: Some(rtdb_format::keys::TrieKey::l0(rtdb_types::kernel::Pos(seq)).unwrap().to_string()),
            ..Default::default()
        }
    }
    fn flush(lo: u64, hi: u64, out: u64) -> CatalogEvent { flush_of(oid(&table()), lo, hi, out) }
    /// [`flush`] into the table `table_oid` names.
    fn flush_of(table_oid: u32, lo: u64, hi: u64, out: u64) -> CatalogEvent {
        let publication = Publication { table_oid, base: Pos(hi), inputs: vec![], tail: Some((Pos(lo), Pos(hi))),
            outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        CatalogEvent::Publish(rtdb_format::PublishRecord::new(&publication, vec![l0(out)]).unwrap())
    }

    #[test]
    fn horizon_admission_checks_retained_files_at_the_planning_cut() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)))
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
            8 => return crate::catalog::Taint::erased(Pos(at), rtdb_types::Timestamp(0), vec![(table(), rtdb_types::Iid([0; 16]))]).0.remove(0),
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
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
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

    /// Writes `catalog`'s root as a writer does: its sketch pages first, then the delta since `since`.
    async fn written(catalog: &BoundedCatalog, since: &BoundedCatalog, store: &Arc<dyn ObjectStore>) -> ObjectRef {
        let catalog = &catalog.with_sealed_sketches(store).await.unwrap();
        let delta = catalog.write_delta(since, catalog.at()).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        assert_eq!(delta.top, catalog.top_digest().unwrap());
        assert_eq!(delta.root().unwrap().name, root_name(catalog.database_id(), catalog.at()));
        delta.root().unwrap()
    }

    #[test]
    fn publish_requires_an_erase_at_its_ordered_catalog_position() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)))
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let erase = |at| {
            crate::catalog::Taint::erased(at, rtdb_types::Timestamp(0), vec![(table(), rtdb_types::Iid([0; 16]))]).0.remove(0)
        };
        let erased = catalog.step(Pos(5), &erase(Pos(5))).unwrap();
        let digest = erased.top_digest().unwrap();
        for (admitted, claimed) in [(Pos(4), Pos(4)), (Pos(6), Pos(4)), (Pos(6), Pos(7))] {
            assert_eq!(erased.step(admitted, &erase(claimed)).unwrap_err().0,
                Decision::InvalidErasurePosition { erase: claimed, applying: admitted, catalog: Pos(5) });
        }
        assert_eq!(erased.top_digest().unwrap(), digest);
        assert_eq!(erased.last_erase(&table()), Some(Pos(5)));
        let replayed = erased.step(Pos(5), &erase(Pos(5))).unwrap();
        assert_eq!(replayed.top_digest().unwrap(), digest);
    }

    #[tokio::test]
    async fn publish_view_taints_a_resident_file_at_the_erase_cut_before_new_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&cache));
        let resident = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&resident, &empty, &store).await;
        let cached = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), cache).await.unwrap();
        assert_eq!(cached.tries(&table()).await.unwrap().tainted().collect::<Vec<_>>(), [false]);

        let event = crate::catalog::Taint::erased(Pos(3), rtdb_types::Timestamp(0), vec![(table(), rtdb_types::Iid([0; 16]))]).0.remove(0);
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
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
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
        assert_eq!(cold.top_digest().unwrap(), root.digest);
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
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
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
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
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
    async fn catalog_history_floor_is_monotone_and_scoped_to_its_table() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(
            database_id(),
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
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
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
        assert_eq!(installed.top_digest().unwrap(), root.digest);
        let prior = installed.load_resident(&table()).await.unwrap().unwrap();
        assert!(prior.cat.life_of(&retired).is_some());

        let names = CatalogEvent::Removed(vec![retired]);
        let removed = installed.step_loaded(Pos(5), &names).await.unwrap().unwrap();
        let current = removed.load_resident(&table()).await.unwrap().unwrap();
        assert!(current.cat.life_of(&retired).is_none());
        assert!(!removed.is_resident(&live_table));
        assert_eq!(removed.at(), Pos(5));
        assert!(removed.names_any_life(&[retired]).is_err(), "a table whose leaves are not resident cannot be judged");
        let mut resident = removed.clone();
        for table in [table(), live_table.clone()] {
            resident.tables.get_mut(&table).unwrap().body = removed.load_resident(&table).await.unwrap();
        }
        assert_eq!(resident.names_any_life(&[retired]), Ok(false), "a repeated removal changes nothing");
        assert_eq!(resident.names_any_life(&[visible]), Ok(true));
    }

    /// [`flush_of`] of a file whose summary records `custody`, or no summary for `None`.
    fn flush_indexed(table: &str, lo: u64, hi: u64, out: u64, custody: Option<CustodyIndex>) -> CatalogEvent {
        let publication = Publication { table_oid: oid(&TableRef::new("public", table)), base: Pos(hi), inputs: vec![], tail: Some((Pos(lo), Pos(hi))),
            outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let file = publication::File { summary: custody.map(|custody| publication::Summary::default().with_custody(&custody)), ..l0(out) };
        CatalogEvent::Publish(rtdb_format::PublishRecord::new(&publication, vec![file]).unwrap())
    }

    #[tokio::test]
    async fn a_tables_custody_index_joins_its_live_files_and_survives_install() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let (docs, other, archive) = (TableRef::new("public", "docs"), TableRef::new("public", "other"), TableRef::new("public", "archive"));
        let catalog = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![docs.clone(), other.clone(), archive.clone()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush_indexed("docs", 0, 1, 100, Some(CustodyIndex::of([[5; 16]])))).unwrap()
            .step(Pos(3), &flush_indexed("docs", 1, 2, 101, Some(CustodyIndex::of([[7; 16]])))).unwrap()
            .step(Pos(4), &flush_indexed("other", 0, 3, 102, Some(CustodyIndex::none()))).unwrap()
            .step(Pos(5), &flush_indexed("archive", 0, 4, 103, None)).unwrap();
        let holding = |catalog: &BoundedCatalog, group: [u8; 16]| catalog.custody_tables(&group).cloned().collect::<BTreeSet<_>>();
        assert_eq!(holding(&catalog, [5; 16]), BTreeSet::from([docs.clone(), archive.clone()]));
        assert_eq!(holding(&catalog, [7; 16]), BTreeSet::from([docs.clone(), archive.clone()]));
        assert_eq!(holding(&catalog, [6; 16]), BTreeSet::from([archive.clone()]), "a file whose summary records no index may hold any group");

        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(holding(&installed, [5; 16]), BTreeSet::from([docs.clone(), archive.clone()]), "the index is read from the top page alone");

        let compaction = Publication { table_oid: oid(&docs), base: Pos(5), inputs: vec![output(100).name, output(101).name], tail: None,
            outputs: vec![output(104)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let file = publication::File { summary: Some(publication::Summary::default().with_custody(&CustodyIndex::of([[7; 16]]))), ..l0(104) };
        let rewritten = catalog.step(Pos(6), &CatalogEvent::Publish(rtdb_format::PublishRecord::new(&compaction, vec![file]).unwrap())).unwrap();
        assert_eq!(holding(&rewritten, [5; 16]), BTreeSet::from([archive.clone()]), "a group no live file holds leaves its table's index");
        assert_eq!(holding(&rewritten, [7; 16]), BTreeSet::from([docs, archive]));
    }

    /// A rewrite, planned at `base` with filter set `filtered`, of `input` in `table` into `out`, whose summary records
    /// `custody`.
    fn rewrite_indexed(table: &str, base: u64, input: u64, out: u64, custody: Option<CustodyIndex>, filtered: &[CustodyGroup]) -> CatalogEvent {
        let publication = Publication { table_oid: oid(&TableRef::new("public", table)), base: Pos(base), inputs: vec![output(input).name],
            tail: None, outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let file = publication::File { summary: custody.map(|custody| publication::Summary::default().with_custody(&custody)), ..l0(out) };
        let record = rtdb_format::PublishRecord::new(&publication, vec![file]).unwrap();
        CatalogEvent::Publish(record.filtering(&filtered.iter().copied().collect()).unwrap())
    }

    /// `catalog` with each of `groups` revoked in turn, the first at position `from`, under fold metadata that created
    /// them all at position 1.
    fn revoking(catalog: BoundedCatalog, groups: &[CustodyGroup], from: u64) -> BoundedCatalog {
        use crate::fold_meta::FoldMetaEffect;
        let cut = |position, time| crate::Cut { basis: rtdb_types::rtdb_v1::Basis::new([1; 16], position), system_time: rtdb_types::Timestamp(time) };
        let mut meta = FoldMeta::new([1; 16]).advance(cut(1, 10)).unwrap();
        for group in groups { meta = meta.apply(FoldMetaEffect::CreateCustodyGroup { group: *group }).unwrap(); }
        let mut catalog = catalog;
        for (at, group) in (from..).zip(groups) {
            meta = meta.advance(cut(at, 10 * at as i64)).unwrap().apply(FoldMetaEffect::RevokeCustodyGroup { group: *group }).unwrap();
            let revoke = crate::catalog::Revocation::of(&meta, *group, Pos(at)).unwrap().expect("the fold records the revocation here");
            catalog = catalog.step(Pos(at), &revoke).unwrap();
        }
        catalog
    }

    #[tokio::test]
    async fn a_revocation_taints_only_the_files_that_may_hold_its_group_and_only_a_backed_masking_rewrite_clears_them() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let (docs, other, archive) = (TableRef::new("public", "docs"), TableRef::new("public", "other"), TableRef::new("public", "archive"));
        let flushed = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![docs.clone(), other.clone(), archive.clone()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush_indexed("docs", 0, 1, 100, Some(CustodyIndex::of([[5; 16]])))).unwrap()
            .step(Pos(3), &flush_indexed("docs", 1, 2, 101, Some(CustodyIndex::of([[7; 16]])))).unwrap()
            .step(Pos(4), &flush_indexed("other", 0, 3, 102, Some(CustodyIndex::none()))).unwrap()
            .step(Pos(5), &flush_indexed("archive", 0, 4, 103, None)).unwrap();
        let group = [5; 16];
        let revoked = revoking(flushed, &[group], 7);
        let flags = |catalog: &BoundedCatalog, table: &TableRef| {
            let (catalog, table) = (catalog.clone(), table.clone());
            async move { catalog.tries(&table).await.unwrap().revoked().to_vec() }
        };
        assert_eq!(flags(&revoked, &docs).await, [true, false], "only the file whose index lists the group is tainted");
        assert_eq!(flags(&revoked, &other).await, [false]);
        assert_eq!(flags(&revoked, &archive).await, [true], "a file whose index may hold any group stays tainted");
        assert!(revoked.tries(&docs).await.unwrap().tainted().all(|tainted| !tainted), "a revocation steps no erase");

        let root = written(&revoked, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(flags(&installed, &archive).await, [true], "the revocation is read back from the top page");

        let refused = |event: &CatalogEvent| match revoked.step(Pos(8), event) {
            Err(CatalogRefusal(decision)) => decision,
            Ok(_) => panic!("the rewrite was applied"),
        };
        let tainted = |input| Decision::TaintedInput { name: output(input).name, erase: Pos(7) };
        assert_eq!(refused(&rewrite_indexed("docs", 7, 100, 104, Some(CustodyIndex::of([group])), &[])), tainted(100),
            "a copy still listing the group clears nothing");
        assert_eq!(refused(&rewrite_indexed("docs", 6, 100, 104, Some(CustodyIndex::none()), &[])), tainted(100),
            "a rewrite planned before the revocation masked nothing");
        assert_eq!(refused(&rewrite_indexed("archive", 7, 103, 105, None, &[])), tainted(103),
            "an output that may hold any group lists the revoked one");
        assert_eq!(refused(&rewrite_indexed("archive", 7, 103, 105, Some(CustodyIndex::any_excluding([[9; 16]].into())), &[[9; 16]])),
            tainted(103), "an output past its bound clears only the groups it excludes");
        assert_eq!(refused(&rewrite_indexed("archive", 7, 103, 105, Some(CustodyIndex::any_excluding([group].into())), &[[9; 16]])),
            Decision::UnbackedCustodyExclusion(output(105).name), "an exclusion the plan's filter set does not name is refused");

        let rewritten = revoked.step(Pos(8), &rewrite_indexed("docs", 7, 100, 104, Some(CustodyIndex::none()), &[])).unwrap()
            .step(Pos(9), &rewrite_indexed("archive", 7, 103, 105, Some(CustodyIndex::any_excluding([group].into())), &[group])).unwrap();
        assert_eq!(flags(&rewritten, &docs).await, [false, false]);
        assert_eq!(flags(&rewritten, &archive).await, [false], "a wide rewrite whose plan filtered the group clears it");
        assert!(rewritten.table_cat(&docs).unwrap().revocations.is_empty(), "a revocation that taints no live file is dropped");
    }

    #[tokio::test]
    async fn a_revocation_past_a_full_filter_set_stays_tainted_on_the_output_until_a_later_rewrite_filters_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let archive = TableRef::new("public", "archive");
        let flushed = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![archive.clone()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush_indexed("archive", 0, 1, 103, None)).unwrap();
        let bound = rtdb_format::CUSTODY_INDEX_GROUPS;
        let groups: Vec<CustodyGroup> = (0..=bound as u8).map(|group| [group; 16]).collect();
        let revoked = revoking(flushed, &groups, 7);
        let base = 7 + bound as u64;
        let (oldest, newest) = (groups[0], &groups[1..]);
        let wide = rewrite_indexed("archive", base, 103, 105, Some(CustodyIndex::any_excluding(newest.iter().copied().collect())), newest);
        assert_eq!(newest.len(), bound, "the plan's filter set is full");
        let rewritten = revoked.step(Pos(base + 1), &wide).unwrap();
        let tries = rewritten.tries(&archive).await.unwrap();
        assert_eq!(tries.revoked(), [true], "the output carries the taint of the revocation its full filter set left out");
        assert_eq!(tries.revocations().iter().map(|revocation| *revocation.group()).collect::<Vec<_>>(), [oldest],
            "the revocations the output excludes are cleared");
        let narrow = rewrite_indexed("archive", base + 1, 105, 106, Some(CustodyIndex::any_excluding([oldest].into())), &[oldest]);
        let cleared = rewritten.step(Pos(base + 2), &narrow).unwrap();
        assert_eq!(cleared.tries(&archive).await.unwrap().revoked(), [false]);
        assert!(cleared.table_cat(&archive).unwrap().revocations.is_empty());
        let unfull = rewrite_indexed("archive", base, 103, 105, Some(CustodyIndex::any_excluding(newest[1..].iter().copied().collect())), &newest[1..]);
        assert_eq!(revoked.step(Pos(base + 1), &unfull).err(), Some(CatalogRefusal(Decision::TaintedInput { name: output(103).name, erase: Pos(7) })),
            "a filter set below the bound carries nothing");
    }

    #[tokio::test]
    async fn an_installed_root_restores_the_catalog_and_a_delta_rewrites_only_changed_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&cache));
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.top_digest().unwrap(), first.top_digest().unwrap(), "PR-1: the image round-trips");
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
    async fn a_fork_child_writes_only_the_pages_changed_since_the_fork_under_its_own_database_id() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let other = TableRef::new("public", "other");
        let parent = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table(), other.clone()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&parent, &empty, &store).await;

        let child = DatabaseId([4; 32]);
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let forked = installed.reincarnate(child, Pos(2));
        installed.tries(&table()).await.unwrap();
        let unchanged = forked.write_delta(&forked, Pos(2)).unwrap();
        assert_eq!(unchanged.pages.iter().map(|(name, _)| *name).collect::<Vec<_>>(), [root_name(child, Pos(2))],
            "an untouched fork writes only its top page");

        let loaded = BoundedCatalog { cache: Arc::clone(&installed.cache), ..forked.clone() };
        let next = loaded.step(Pos(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(3) }).unwrap()
            .step(Pos(4), &flush(1, 3, 101)).unwrap();
        let delta = next.write_delta(&forked, Pos(4)).unwrap();
        assert_eq!(delta.pages.len(), 3, "the changed leaf, its table page and the top page");
        assert!(delta.pages.iter().all(|(name, _)| name.database_id == child), "the child names every page it writes");
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }

        let reopened = BoundedCatalog::install(delta.root().unwrap(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(reopened.database_id(), child);
        assert_eq!(reopened.top_digest().unwrap(), next.top_digest().unwrap());
        let tries = reopened.tries(&table()).await.unwrap();
        let capped_at: BTreeMap<_, _> = tries.files().iter().map(|file| file.object.name.seq).zip(tries.capped_at().iter().copied()).collect();
        assert_eq!(capped_at, BTreeMap::from([(100, Pos(100)), (101, Pos(4))]),
            "the parent's file is judged by its data-through, and the one the child admitted by its admission, whatever its name");
        assert!(reopened.tries(&other).await.unwrap().files().is_empty(), "an untouched table reads the parent's page");
        let reached = BoundedCatalog::reachable_pages(delta.root().unwrap(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
        let reached: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(reached).await.unwrap();
        let parent: String = database_id().0.iter().map(|byte| format!("{byte:02x}")).collect();
        assert!(reached.iter().any(|key| key.as_str().starts_with(&format!("catalog/{parent}/"))), "the child still reaches the parent's pages");
    }

    #[tokio::test]
    async fn reachable_pages_name_every_page_of_a_root_and_none_of_a_superseded_top() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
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
        let empty = |names| BoundedCatalog::empty(database_id(), registry(), &store, names, PageCache::new(MemoryBudget::new(1 << 20)));
        let delta = |names: &ObjectNameKey| {
            let empty = empty(names.clone());
            let flushed = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
                .step(Pos(2), &flush(0, 1, 100)).unwrap();
            flushed.write_delta(&empty, flushed.at()).unwrap()
        };
        let (first, second) = (delta(&one), delta(&two));
        let root = first.root().unwrap();
        assert_eq!(second.root(), Some(root), "both lineages publish the same root and σ_cat");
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
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, ObjectNameKey::for_tests(), Arc::clone(&cache));
        let first = empty.step(Pos(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(1) }).unwrap()
            .step(Pos(2), &flush(0, 1, 100)).unwrap()
            .step(Pos(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Pos(3) }).unwrap()
            .step(Pos(4), &flush(1, 3, 101)).unwrap();
        let first_root = written(&first, &empty, &store).await;
        let compaction = Publication { table_oid: oid(&table()), base: Pos(4), inputs: vec![output(100).name, output(101).name], tail: None,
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
        let catalog = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)))
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let refused = catalog.step(Pos(3), &CatalogEvent::Removed(vec![output(100).name])).unwrap_err();
        assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(output(100).name)));
    }

    #[tokio::test]
    async fn fold_metadata_reopens_a_catalog_without_a_read_floor() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(0));
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&cache));
        let first = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), cache).await.unwrap();

        assert_eq!(reopened.fold().readable_from, None);
        assert_eq!(reopened.fold().read_floor(), Timestamp::MIN);
        assert_eq!(reopened.top_digest().unwrap(), root.digest);
        assert_eq!(reopened.tries(&table()).await.unwrap().files(), &[rtdb_format::file_meta(&l0(100)).unwrap()]);
    }

    #[tokio::test]
    async fn fold_metadata_and_sigma_cat_are_restored_by_install() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let meta = FoldMeta::new([1; 16]);
        let fold = FoldImage { intake_hw: 2, history_floor: 0, t_through: 5, external_intake: BTreeMap::from([("pg".into(), (4, 2))]),
            readable_from: Some(4), ..FoldImage::default() };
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
        assert_eq!(installed.fold_digest().unwrap(), first.fold_digest().unwrap(), "replay to the same image reproduces sigma_cat");
        assert_ne!(first.fold_digest().unwrap(), first.top_digest().unwrap());
        let raised = first.with_fold(FoldImage { history_floor: 1, ..first.fold().clone() });
        assert_ne!(raised.fold_digest().unwrap(), first.fold_digest().unwrap());
    }

    #[tokio::test]
    async fn attached_databases_are_restored_by_install_and_covered_by_sigma_cat() {
        use crate::fold_meta::{AttachedConfig, FoldMetaEffect};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let bare = FoldMeta::new([1; 16]);
        let attached = bare.apply(FoldMetaEffect::AttachDatabase {
            name: "secondary".into(), config: AttachedConfig(rtdb_format::database::proto::DatabaseConfig::default()),
        }).unwrap();
        let stepped = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let without = stepped.with_fold_meta(&bare).unwrap();
        let with = stepped.with_fold_meta(&attached).unwrap();
        assert_ne!(with.fold_digest().unwrap(), without.fold_digest().unwrap());

        let root = written(&with, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let restored = installed.fold_meta().unwrap().unwrap();
        assert_eq!(restored.attached_databases().map(|(name, _)| name).collect::<Vec<_>>(), ["secondary"]);
        assert_eq!(installed.fold_digest().unwrap(), with.fold_digest().unwrap());
    }

    #[tokio::test]
    async fn the_format_floor_is_restored_by_install_and_covered_by_sigma_cat() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let bare = FoldMeta::new([1; 16]);
        let stepped = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        let without = stepped.with_fold_meta(&bare).unwrap();
        let with = stepped.with_fold_meta(&bare.raise_format_floor(2)).unwrap();
        assert_ne!(with.fold_digest().unwrap(), without.fold_digest().unwrap());
        assert_eq!(stepped.with_fold_meta(&bare.raise_format_floor(0)).unwrap().fold_digest().unwrap(), without.fold_digest().unwrap(),
            "the first format has one encoding");

        let root = written(&with, &empty, &store).await;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.fold_meta().unwrap().unwrap().format_floor(), 2);
        assert_eq!(installed.fold_digest().unwrap(), with.fold_digest().unwrap());
    }

    #[tokio::test]
    async fn a_root_is_named_by_the_cut_its_publish_names() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let catalog = empty.step(Pos(2), &flush(0, 1, 100)).unwrap();
        assert!(catalog.write_delta(&empty, Pos(TOP_PAGE_SEQ)).is_err());
        let delta = catalog.write_delta(&empty, Pos(1)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        let root = delta.root().unwrap();
        assert_eq!(root.name, root_name(database_id(), Pos(1)), "the flush's cut names the root, below its own Publish");
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.at(), Pos(2));
        assert_eq!(installed.top_digest().unwrap(), catalog.top_digest().unwrap(), "the cut names the page without changing its digest");
    }

    #[test]
    fn the_history_floor_trails_each_published_root_by_the_window_and_never_falls() {
        let day = std::time::Duration::from_secs(24 * 60 * 60);
        let micros = |days: i64| days * 24 * 60 * 60 * 1_000_000;
        let mut fold = FoldImage::default();
        assert_eq!(fold.read_floor(), Timestamp::MIN, "before any root, every version is live");
        fold.fold_publish(Timestamp(micros(10)), 7 * day, None);
        assert_eq!(fold.read_floor(), Timestamp(micros(3)));
        fold.fold_publish(Timestamp(micros(11)), 35 * day, None);
        assert_eq!(fold.read_floor(), Timestamp(micros(3)), "widening the window does not lower the floor");
        fold.fold_publish(Timestamp(micros(12)), day, None);
        assert_eq!(fold.read_floor(), Timestamp(micros(11)), "narrowing it raises the floor");
    }

    #[test]
    fn a_pin_holds_the_history_floor_at_its_time_and_its_release_lets_it_rise() {
        let day = std::time::Duration::from_secs(24 * 60 * 60);
        let micros = |days: i64| days * 24 * 60 * 60 * 1_000_000;
        let mut fold = FoldImage::default();
        fold.fold_publish(Timestamp(micros(10)), day, Some(Timestamp(micros(4))));
        assert_eq!(fold.read_floor(), Timestamp(micros(4)), "the pin holds the floor below the window");
        fold.fold_publish(Timestamp(micros(20)), day, Some(Timestamp(micros(4))));
        assert_eq!(fold.read_floor(), Timestamp(micros(4)), "the floor stays at the pin while it holds");
        fold.fold_publish(Timestamp(micros(21)), day, None);
        assert_eq!(fold.read_floor(), Timestamp(micros(20)), "once released, the floor rises to the window");
    }

    fn holds(bytes: &[u8], needle: &str) -> bool { bytes.windows(needle.len()).any(|window| window == needle.as_bytes()) }

    #[tokio::test]
    async fn the_top_page_and_fold_metadata_hold_no_names_and_each_name_resolves_through_the_schema_page() {
        use crate::fold_meta::{AttachedConfig, BranchTable, FoldMetaEffect, IndexDefinition};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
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
        assert_eq!(installed.top_digest().unwrap(), catalog.top_digest().unwrap());
    }

    fn sketched(row_count: i64, hashes: &[i32]) -> TableMeta {
        let utf8 = rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Utf8);
        let mut sketch = rtdb_format::hll::Hll::default();
        for hash in hashes { sketch.insert_hash(*hash); }
        TableMeta {
            column_types: [("name".to_owned(), utf8.clone())].into_iter().collect(),
            declared_columns: [("name".to_owned(), utf8)].into_iter().collect(),
            row_count, hlls: BTreeMap::from([("name".to_owned(), sketch.into_bytes())]), sketches_dropped: None,
            sketched: SketchGeneration::default(),
        }
    }

    /// `registry` with `stats` folded into the table's statistics as a flush tail that sketched rows folds them.
    fn sketched_into(registry: &TableCatalog, stats: TableMeta) -> TableCatalog {
        registry.fold(&BTreeMap::from([(table(), stats)])).unwrap().with_sketches_changed(&table())
    }

    #[tokio::test]
    async fn column_types_row_counts_and_sketches_planning_reads_are_restored_from_the_schema_and_stats_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let schema = sketched_into(&registry(), sketched(3, &[0x7eed_5eed]));
        let stats = schema.metadata(&table()).cloned();
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;

        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.table_catalog().metadata(&table()).cloned(), stats);
        let utf8 = rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Utf8);
        assert_eq!(installed.table_catalog().contributed_type(&table(), "name"), utf8, "the planner's column type survives install");
        assert_eq!(installed.tries(&table()).await.unwrap().files().len(), 1);
        assert_eq!(installed.top_digest().unwrap(), root.digest);
    }

    #[tokio::test]
    async fn no_catalog_page_but_the_tables_sketch_page_holds_a_sketch() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let stats = sketched(3, &[0x7eed_5eed, -0x1234_5678]);
        let sketch = stats.hlls["name"].clone();
        let schema = sketched_into(&registry(), stats);
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Pos(2), &flush(0, 1, 100)).unwrap()
            .with_sealed_sketches(&store).await.unwrap();
        let delta = catalog.write_delta(&empty, Pos(2)).unwrap();
        let oid = catalog.table_catalog().entry(&table()).unwrap().oid;
        let holds_sketch = |bytes: &[u8]| bytes.windows(sketch.len()).any(|window| window == sketch.as_slice());
        for (name, bytes) in &delta.pages {
            assert!(!holds_sketch(bytes.as_ref()), "no page the root writes holds the sketch, page {name:?}");
        }
        let key = catalog.sketch_page_key(oid).unwrap().expect("a sketched table names its sketch page");
        assert!(holds_sketch(&store.get(&key).await.unwrap()), "the sketch page holds it");
    }

    #[test]
    fn a_change_of_statistics_alone_renames_the_stats_page_and_keeps_the_schema_page() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let first = sketched_into(&registry(), sketched(3, &[1]));
        let catalog = empty.with_table_catalog(Arc::new(first.clone()));
        let next = catalog.with_table_catalog(Arc::new(sketched_into(&first, sketched(2, &[2]))));
        assert_eq!(next.schema_page.page, catalog.schema_page.page, "the column types are unchanged");
        assert_ne!(next.stats_page.page, catalog.stats_page.page);
        let oid = next.table_catalog().entry(&table()).unwrap().oid;
        let Some(SketchImage::Unsealed { name, bytes: Some(_) }) = next.sketches.get(&oid) else { panic!("the change names a sketch page to store") };
        assert!(name.seq < next.stats_page.page.unwrap().name.seq, "the sketch page is named ahead of the stats page");
        assert_eq!(next.write_delta(&catalog, Pos(0)).unwrap_err().code, "rtdb.catalog/sketch-unsealed",
            "a root has no digest for a sketch page until it is stored");
    }

    /// `catalog` as a replica holds it that installed its root after an erase punctured the table's sketch page.
    fn punctured(catalog: &BoundedCatalog) -> BoundedCatalog {
        let oid = catalog.table_catalog().entry(&table()).unwrap().oid;
        let page = catalog.sketches.get(&oid).and_then(SketchImage::page).expect("the table holds a sketch page");
        let mut replica = catalog.clone();
        replica.sketches.insert(oid, SketchImage::Punctured(page));
        let mut schema = (*replica.schema).clone();
        schema.set_hlls(&table(), BTreeMap::new());
        replica.schema = Arc::new(schema);
        replica
    }

    async fn installed(root: ObjectRef, store: &Arc<dyn ObjectStore>) -> BoundedCatalog {
        BoundedCatalog::install(root, store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap()
    }

    #[tokio::test]
    async fn every_replica_takes_a_sketch_pages_digest_from_the_root_its_writer_stored_it_for() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
            .step(Pos(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
        base.tries(&table()).await.unwrap();
        let replica = punctured(&base);
        assert_eq!(replica.top_digest().unwrap(), base.top_digest().unwrap(), "the root commits to the punctured page by its digest alone");
        assert!(replica.sketches_unavailable());

        let change = |catalog: &BoundedCatalog| {
            let registry = sketched_into(catalog.table_catalog(), sketched(2, &[2]));
            catalog.with_table_catalog(Arc::new(registry)).step(Pos(4), &flush(1, 3, 101)).unwrap()
        };
        let (writer, reader, follower) = (change(&base), change(&base), change(&replica));
        assert_eq!(follower.next_page, writer.next_page, "both name the table's next sketch page, whatever they read");
        assert_eq!(follower.table_catalog().metadata(&table()).unwrap().hlls, BTreeMap::new(),
            "the replica folds no register it could not read");
        assert!(writer.top_digest().is_err() && follower.top_digest().is_err(), "no replica knows an unstored page's digest");
        let root = written(&writer, &base, &store).await;
        for (replica, what) in [(&writer, "the writer"), (&reader, "a replica that reads the sketches"), (&follower, "one that cannot")] {
            let adopted = replica.with_adopted_sketches(root).await.unwrap();
            assert_eq!(adopted.top_digest().unwrap(), root.digest, "{what} reaches the root's digest");
            assert_eq!(adopted.table_catalog().metadata(&table()), reader.table_catalog().metadata(&table()),
                "{what} holds the writer's sketches");
        }

        let mut elsewhere = punctured(&base);
        elsewhere.sketches.insert(oid(&table()), SketchImage::Unsealed { name: ObjectName { database_id: database_id(), seq: LEAF_PAGE_SEQ | 9_999 }, bytes: None });
        assert!(elsewhere.with_adopted_sketches(root).await.unwrap().top_digest().is_err(),
            "a page named other than the replica named it is not taken, so the root is still refused");
        let mut disagreeing = reader.clone();
        let Some(SketchImage::Unsealed { name, .. }) = reader.sketches.get(&oid(&table())) else { panic!("the reader names an unstored page") };
        let other = encode(&SketchPage { hlls: sketched(1, &[9]).hlls }).unwrap();
        disagreeing.sketches.insert(oid(&table()), SketchImage::Unsealed { name: *name, bytes: Some(other) });
        assert!(disagreeing.with_adopted_sketches(root).await.unwrap().top_digest().is_err(),
            "a page opening to other registers than the replica folded is not taken");
    }

    #[tokio::test]
    async fn a_writer_cannot_store_a_sketch_page_it_cannot_encode() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
            .step(Pos(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
        let replica = punctured(&base);
        let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2]))));
        assert!(pending.sketches_pending());
        assert_eq!(pending.with_sealed_sketches(&store).await.unwrap_err().code, "rtdb.catalog/sketch-unreadable");
        assert!(pending.top_digest().is_err(), "the root's digest is refused, never a digest of nothing");
        let cleared = pending.without_pending_sketches();
        assert_eq!(cleared.with_sealed_sketches(&store).await.unwrap().top_digest().unwrap(), cleared.top_digest().unwrap());
    }

    /// A store that seals a unit as `put_unit` stores it: its stored bytes are the plaintext under a secret prefix that
    /// a puncture destroys, as a sealed unit's are under the key a puncture destroys.
    #[derive(Default)]
    struct Sealing { inner: MemoryStore, sealed: Mutex<HashMap<ObjectKey, [u8; 32]>>, punctured: Mutex<HashSet<ObjectKey>> }

    impl Sealing {
        fn puncture(&self, key: &ObjectKey) { self.punctured.lock().insert(key.clone()); }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Sealing {
        fn reserved_reads(&self) -> &dyn ReservedReads { self }
        fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
        async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<rtdb_storage::StoredObject> { self.inner.head(key).await }
        async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
            if self.punctured.lock().contains(key) { return Err(rtdb_storage::Error::KeyPunctured { key: key.to_string() }); }
            let stored = self.inner.get(key).await?;
            Ok(if self.sealed.lock().contains_key(key) { stored.slice(32..) } else { stored })
        }
        async fn get_expecting_sealed(&self, key: &ObjectKey, expected: &rtdb_storage::ExpectedObject) -> rtdb_storage::Result<Bytes> {
            if self.punctured.lock().contains(key) { return Err(rtdb_storage::Error::KeyPunctured { key: key.to_string() }); }
            let stored = self.inner.get(key).await?;
            if sha256(&stored) != expected.sha256 { return Err(rtdb_storage::Error::CorruptUnit { key: key.to_string(), reason: "digest".into() }); }
            Ok(stored.slice(32..))
        }
        async fn get_range(&self, key: &ObjectKey, range: std::ops::Range<u64>) -> rtdb_storage::Result<Bytes> { self.inner.get_range(key, range).await }
        async fn write(&self, key: &ObjectKey, bytes: Bytes, precondition: rtdb_storage::Precondition)
        -> rtdb_storage::Result<Option<rtdb_types::PhysicalObjectPublication>> { self.inner.write(key, bytes, precondition).await }
        async fn put_unit(&self, name: &rtdb_storage::UnitName, _form: ObjectForm, bytes: Bytes) -> rtdb_storage::Result<rtdb_storage::StoredUnit> {
            let key = name.key();
            let secret = sha256(&[key.to_string().as_bytes(), b"secret"].concat());
            self.sealed.lock().insert(key.clone(), secret);
            let stored = Bytes::from([secret.as_slice(), &bytes].concat());
            let sha256 = sha256(&stored);
            self.inner.put(key, stored).await?;
            Ok(rtdb_storage::StoredUnit { sha256, length: bytes.len() as u64, sealed: None })
        }
        async fn put_file(&self, key: &ObjectKey, file: &std::path::Path) -> rtdb_storage::Result<()> { self.inner.put_file(key, file).await }
        async fn put_unit_file(&self, name: &rtdb_storage::UnitName, _form: ObjectForm, source: &std::path::Path) -> rtdb_storage::Result<rtdb_storage::StoredUnit> { rtdb_storage::raw_unit::put_file(self, name, source).await }
        async fn list(&self, prefix: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<rtdb_storage::StoredObject>> { self.inner.list(prefix).await }
        async fn delete(&self, key: &ObjectKey) -> rtdb_storage::Result<()> { self.inner.delete(key).await }
    }

    impl ReservedReads for Sealing {}

    #[tokio::test]
    async fn once_a_sketch_page_is_punctured_nothing_a_retained_root_holds_confirms_a_guessed_register() {
        let sealing = Arc::new(Sealing::default());
        let store: Arc<dyn ObjectStore> = Arc::clone(&sealing) as Arc<dyn ObjectStore>;
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let erased = sketched(3, &[0x7eed_5eed]);
        let guess = encode(&SketchPage { hlls: erased.hlls.clone() }).unwrap();
        let catalog = empty.with_table_catalog(Arc::new(sketched_into(&registry(), erased))).step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let base = installed(root, &store).await;
        assert_eq!(base.table_catalog().metadata(&table()).unwrap().hlls, catalog.table_catalog().metadata(&table()).unwrap().hlls,
            "install reads the sealed page by the digest the root commits to");

        let key = base.sketch_page_key(oid(&table())).unwrap().unwrap();
        sealing.puncture(&key);
        let confirms = |bytes: &[u8]| {
            let digest = sha256(&guess);
            bytes.windows(digest.len()).any(|window| window == digest) || bytes.windows(guess.len()).any(|window| window == &guess[..])
        };
        for object in sealing.inner.list(None).await.unwrap() {
            if object.key == key { continue; }
            assert!(!confirms(&store.get(&object.key).await.unwrap()), "{} confirms the guessed registers", object.key);
        }
        let reinstalled = installed(root, &store).await;
        assert_eq!(reinstalled.top_digest().unwrap(), root.digest, "the root still installs to its digest");
        assert_eq!(reinstalled.table_catalog().metadata(&table()).unwrap().hlls, BTreeMap::new());
    }

    #[tokio::test]
    async fn install_verifies_each_sketch_page_it_fetches_concurrently_against_the_roots_digest() {
        let sealing = Arc::new(Sealing::default());
        let store: Arc<dyn ObjectStore> = Arc::clone(&sealing) as Arc<dyn ObjectStore>;
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let tables = ["docs", "other", "archive", "still_live", "later"].map(|name| TableRef::new("public", name));
        let mut schema = registry();
        for (n, table) in tables.iter().enumerate() {
            schema = schema.fold(&BTreeMap::from([(table.clone(), sketched(n as i64 + 1, &[n as i32 + 1, -(n as i32) - 7]))])).unwrap()
                .with_sketches_changed(table);
        }
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Pos(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let install = |fetches: usize| BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(),
            PageCache::fetching_sketches(MemoryBudget::new(1 << 20), MemoryBudget::new(1 << 20), std::num::NonZeroUsize::new(fetches).unwrap()));

        for fetches in [1, 2, tables.len() + 3] {
            let installed = install(fetches).await.unwrap();
            assert_eq!(installed.top_digest().unwrap(), root.digest, "{fetches} at once");
            for table in &tables {
                assert_eq!(installed.table_catalog().metadata(table).unwrap().hlls, catalog.table_catalog().metadata(table).unwrap().hlls,
                    "{table}'s sketches, fetching {fetches} at once");
            }
        }

        let stored = install(1).await.unwrap();
        let key = |table: &TableRef| stored.sketch_page_key(oid(table)).unwrap().unwrap();
        sealing.puncture(&key(&tables[1]));
        let installed = install(3).await.unwrap();
        assert_eq!(installed.top_digest().unwrap(), root.digest, "a punctured page still installs to the root's digest");
        assert_eq!(installed.table_catalog().metadata(&tables[1]).unwrap().hlls, BTreeMap::new());
        assert_eq!(installed.table_catalog().metadata(&tables[2]).unwrap().hlls, catalog.table_catalog().metadata(&tables[2]).unwrap().hlls);

        let tampered = key(&tables[3]);
        let stored = sealing.inner.get(&tampered).await.unwrap();
        let mut forged = stored.to_vec();
        *forged.last_mut().unwrap() ^= 1;
        sealing.inner.delete(&tampered).await.unwrap();
        sealing.inner.put(&tampered, Bytes::from(forged)).await.unwrap();
        assert!(install(3).await.is_err(), "a page whose stored bytes differ from the root's digest is refused, however it was fetched");
    }

    #[tokio::test]
    async fn a_renewed_oid_takes_its_tables_sketch_page_across_so_a_fresh_install_still_reads_the_sketches() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1, 2]))))
            .step(Pos(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
        let held = base.table_catalog().metadata(&table()).unwrap().hlls.clone();
        assert!(!held.is_empty());
        let before = base.sketch_page_key(oid(&table())).unwrap().expect("the sketched table names a sketch page");

        let renew = |catalog: &BoundedCatalog| {
            let renewed = catalog.table_catalog().with_renewed_oids([&table()]).unwrap();
            catalog.with_allocations_of(&renewed).unwrap().step(Pos(3), &CatalogEvent::Advance).unwrap()
        };
        let (writer, follower) = (renew(&base), renew(&punctured(&base)));
        let renewed = writer.table_catalog().entry(&table()).unwrap().oid;
        assert_ne!(renewed, oid(&table()));
        assert_eq!(writer.table_catalog().metadata(&table()).unwrap().sketched, base.table_catalog().metadata(&table()).unwrap().sketched,
            "the renewal moves no sketch generation");
        assert_eq!(writer.sketch_page_key(renewed).unwrap(), Some(before.clone()), "the page goes across to the new oid unchanged");
        assert_eq!(writer.sketch_page_key(oid(&table())).unwrap(), None, "the old oid names no page");
        assert_eq!(follower.next_page, writer.next_page, "the replica names the pages its writer names");
        assert_eq!(follower.top_digest().unwrap(), writer.top_digest().unwrap(), "a replica that cannot read the page reaches its writer's root");

        let root = written(&writer, &base, &store).await;
        let fresh = installed(root, &store).await;
        assert_eq!(fresh.top_digest().unwrap(), root.digest);
        assert_eq!(fresh.table_catalog().entry(&table()).unwrap().oid, renewed);
        assert_eq!(fresh.table_catalog().metadata(&table()).unwrap().hlls, held, "a fresh install reads the sketches under the new oid");
    }

    #[tokio::test]
    async fn a_definition_ended_below_the_published_floor_is_pruned_alike_on_writer_and_follower() {
        use crate::catalog::{DefinitionEvent, DefinitionKey, DefinitionRow};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let key = |version| DefinitionKey { scope: "xt".into(), id: "body".into(), version };
        let row = DefinitionRow { relation: "search_indexes".into(), iid: rtdb_types::Iid([7; 16]) };
        let put = |version, at| DefinitionEvent::Put { key: key(version), row: row.clone(), at: Timestamp(at), onward: true };
        let staged = registry().with_definition_events(&[put(1, 10)]).unwrap().with_definition_events(&[put(2, 20)]).unwrap();
        let first = staged.definition_ordinal(&key(1)).unwrap();
        let held = empty.with_allocations_of(&staged).unwrap().step(Pos(2), &CatalogEvent::Advance).unwrap();
        assert_eq!(held.table_catalog().definition_ordinal(&key(1)), Some(first), "no floor passes the end yet");

        let window = std::time::Duration::ZERO;
        let below = held.with_published(Timestamp(19), window, None);
        assert_eq!(below.table_catalog().definition_ordinal(&key(1)), Some(first), "a read at 19 still resolves the first version");
        let writer = held.with_published(Timestamp(20), window, None);
        let follower = held.clone().with_published(Timestamp(20), window, None);
        assert_eq!(writer.table_catalog().definition_ordinal(&key(1)), None, "the floor passed the version's end");
        assert_eq!(writer.table_catalog().definition_of(first), None);
        assert!(writer.table_catalog().definition_ordinal(&key(2)).is_some());
        assert_ne!(writer.schema_page.page, held.schema_page.page, "the pruned schema page is renamed");
        assert_eq!(follower.top_digest().unwrap(), writer.top_digest().unwrap(), "a follower folding the same publish folds the same image");

        let stale = follower.with_allocations_of(&staged).unwrap();
        assert_eq!(stale.top_digest().unwrap(), writer.top_digest().unwrap(),
            "a head's registry from before the floor does not bring the pruned version back");
        assert_eq!(follower.with_table_catalog(Arc::new(staged.clone())).table_catalog().definition_ordinal(&key(1)), None);

        let root = written(&writer.step(Pos(3), &CatalogEvent::Advance).unwrap(), &empty, &store).await;
        let installed = installed(root, &store).await;
        assert_eq!(installed.table_catalog().definition_ordinal(&key(1)), None, "a fresh install holds no pruned version");
        let later = installed.with_allocations_of(&installed.table_catalog().with_definition_events(&[put(3, 30)]).unwrap()).unwrap();
        assert!(later.table_catalog().definition_ordinal(&key(3)).unwrap() > first, "no ordinal is given again");
    }

    #[test]
    fn a_clear_of_the_sketches_brings_a_replica_that_cannot_read_them_back_to_its_writers_image() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let mut writer = empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
            .step(Pos(2), &flush(0, 1, 100)).unwrap();
        let name = match writer.sketches.get(&oid(&table())) { Some(SketchImage::Unsealed { name, .. }) => *name, other => panic!("{other:?}") };
        let bytes = encode(&SketchPage { hlls: writer.table_catalog().metadata(&table()).unwrap().hlls.clone() }).unwrap();
        writer.sketches.insert(oid(&table()), SketchImage::Held { page: PageRef { name, digest: [7; 32] }, bytes });
        let replica = punctured(&writer);
        let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2]))));
        let ahead = writer.with_table_catalog(Arc::new(sketched_into(writer.table_catalog(), sketched(1, &[2]))));
        let clear = |catalog: &BoundedCatalog| {
            catalog.with_table_catalog(Arc::new(catalog.table_catalog().with_sketches_dropped(&table(), Pos(5), Timestamp(5))))
        };
        let (writer, replica) = (clear(&ahead), clear(&pending));
        assert!(!replica.sketches_unavailable());
        assert_eq!(replica.top_digest().unwrap(), writer.top_digest().unwrap());
        assert_eq!(replica.sketch_page_key(oid(&table())).unwrap(), None, "a cleared table names no sketch page");
    }

    #[tokio::test]
    async fn an_oid_survives_install_and_a_renewed_tables_old_oid_is_never_given_again() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), TableCatalog::default(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&cache));
        let other = TableRef::new("public", "other");
        let allocated = TableCatalog::default().with_entries_for([table(), other.clone()]).unwrap();
        let held = allocated.entry(&other).unwrap().oid;
        let renewed = allocated.with_renewed_oids([&other]).unwrap();
        let catalog = empty.with_allocations_of(&renewed).unwrap().step(Pos(2), &flush_of(renewed.entry(&table()).unwrap().oid, 0, 1, 100)).unwrap();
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
        let empty = BoundedCatalog::empty(database_id(), TableCatalog::default(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(0)));
        assert_eq!(empty.step(Pos(2), &flush(0, 1, 100)).unwrap_err(), CatalogRefusal(Decision::UnregisteredOid(oid(&table()))));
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
