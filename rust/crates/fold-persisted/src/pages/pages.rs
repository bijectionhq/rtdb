//! The paged Merkle catalog (3-storage-engine §2.7). A top page holds the fold image, the value-free fold metadata, the
//! references of the schema and stats pages and, per table oid, the `TableCat` scalars and the reference of its table
//! page; a table page lists its leaf pages by IID partition prefix; a leaf page holds that prefix's `live` and `life`
//! entries. Every reference carries its page's digest, so `σ_cat` is the top page's digest.
//!
//! Names are values (a schemaless document's keys become column names), so the top, table and leaf pages hold none:
//! table, column and index names, column types, table definitions and pin names live only in the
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
//!
//! A database of more than one shard keeps one catalog per shard (SHARD-v1 §8). Each shard's pages and roots are named
//! under its catalog id, [`shard_catalog_id`]: home's is the database id, so a database of one shard names every page
//! as before, and every other shard's is derived from the database id and the shard. Home's root is the root of roots:
//! beside its own image it lists each other shard's newest root ([`ShardRoot`]), and a shard's top page records the
//! places it owns. Both, and an image's version frontier where it differs from its root's covered position, follow the
//! top page's positional fields only where present (`shards::TopTail`), so a database of one shard writes the bytes
//! it wrote before shards.

use std::{collections::{BTreeMap, BTreeSet, HashSet}, sync::Arc};

use bytes::Bytes;
use imbl::OrdMap;
use rtdb_fold_core::intake::Watermarks;
use rtdb_format::{PublishRecord, log::proto::publication};
use rtdb_blob::key::ObjectKey;
use rtdb_store::ObjectStore;
use rtdb_budget::kernel::{Edge, Name};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_format::trie::FileMeta;
use {
    rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, ordered::StructFields, id::TableRef, timestamp::Timestamp, coord::{Lsn, Version}},
    rtdb_keys::lineage::ObjectNameKey,
    rtdb_budget::kernel::{Coord, Digest, DatabaseId, ObjectName, ObjectRef, Src},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::table_catalog::Decision;

use super::Revocation;
use super::publish::{CatalogEvent, CatalogRefusal, Leaf, Life, LiveFile, TableCat, TableRetirement};
use rtdb_fold_core::publish_step::{accepts_erase_position, covers_cut};
use crate::table_catalog::{SketchDrop, SketchGeneration, TableCatalog};

pub mod read;
mod root;
mod census_pages;
mod shards;
mod sketch_images;
mod tables;

pub use shards::{ShardRoot, exact_read_root, shard_catalog_id};

use read::{PageCache, PageStore};
use root::RootImage;
use shards::{TopTail, WirePlace, WireShardRoot};
use sketch_images::{SketchImages, SketchPage, TopSketch};
use tables::{Scalars, TableBody, TableSlot, TopTable, TopTables};

pub const LEAF_PAGE_SEQ: u64 = 1 << 63;
pub const TOP_PAGE_SEQ: u64 = 3 << 62;
const PAGE_FORMAT: u32 = 23;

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
pub fn root_name(database_id: DatabaseId, through: Lsn) -> ObjectName { ObjectName { database_id, seq: TOP_PAGE_SEQ | through.0 } }

/// The database id a database's catalog pages are named under.
pub fn database_id(database: uuid::Uuid) -> DatabaseId {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.db.catalog-database-id.v1");
    hash.update(database.as_bytes());
    DatabaseId(hash.finalize().into())
}

/// The id `shard`'s catalog pages and roots are named under in `database`: [`database_id`] for home, so a database of
/// one shard names every page as it always did, and [`shard_catalog_id`] of it for every other shard.
pub fn catalog_id(database: uuid::Uuid, shard: ShardId) -> DatabaseId { shard_catalog_id(database_id(database), shard) }

/// The top page address and digest recorded for a database root.
pub fn root_ref(db_id: uuid::Uuid, through: u64, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(database_id(db_id), Lsn(through)), digest }
}

/// Persists `census` as content-addressed catalog pages under `database` and returns its root digest and object keys.
pub async fn write_census_snapshot(
    database: uuid::Uuid,
    census: &crate::census::CensusFold,
    names: &ObjectNameKey,
    store: &Arc<dyn rtdb_unit_store::ObjectStore>,
) -> Result<(Digest, Vec<ObjectKey>)> {
    census_pages::write_snapshot(database, census, names, store).await
}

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
        let mut top = delta_top(&pages, PageRef { name: root.name, digest: root.digest })?
            .ok_or_else(|| corrupt("A catalog delta does not contain its root"))?;
        // A root of roots reaches each shard root it lists, which that shard's own delta wrote.
        let shard_roots: Vec<PageRef> = top.shard_roots()?.into_iter()
            .map(|shard| PageRef { name: shard.root.name, digest: shard.root.digest }).collect();
        let mut edges = BTreeMap::new();
        let tables: Vec<_> = top.tables.into_iter().map(|table| table.page.into_ref()).collect();
        let meta_pages = match top.fold_meta {
            TopMeta::Inline(_) => Vec::new(),
            TopMeta::Paged(pages) => pages.into_iter().map(WireRef::into_ref).collect(),
        };
        let schema = top.schema.map(WireRef::into_ref);
        let stats = top.stats.map(WireRef::into_ref);
        let sketches: Vec<_> = top.sketches.into_iter().map(|sketch| sketch.page.into_ref()).collect();
        let census = top.census.map(WireRef::into_ref);
        let root_children = tables.iter().chain(&meta_pages).chain(&census).chain(&schema).chain(&stats).chain(&sketches).chain(&shard_roots)
            .copied().map(PageRef::edge).collect();
        edges.insert(root.name, root_children);
        if let Some(census) = census {
            census_pages::CensusPages::life_edges(census, &pages, &mut edges)?;
        }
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
    /// The version the image covers, where it differs from the log position its root covers: only a split stream's
    /// can (SHARD-v1 §8). `None` reads as that position, see [`FoldImage::frontier`]. The top page carries it after
    /// its positional fields, so it is skipped here.
    #[serde(skip)]
    pub frontier: Option<Version>,
}

impl FoldImage {
    /// The version the image covers, for a root covering the log position `through`.
    pub fn frontier(&self, through: Lsn) -> Version { self.frontier.unwrap_or(Version(through.0)) }

    /// The image recording that its root covers the version `frontier` at the log position `through`: recorded only
    /// where the two differ, so the image of a database of one stream records nothing.
    pub fn with_frontier(&self, frontier: Version, through: Lsn) -> Self {
        Self { frontier: (frontier != Version(through.0)).then_some(frontier), ..self.clone() }
    }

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct PageRef { name: ObjectName, digest: Digest }

impl PageRef {
    fn edge(self) -> Edge {
        Edge { name: Name::Obj(self.name), digest: self.digest }
    }
}

/// The catalog root a writer installs, folds and publishes. Scalars stay in memory for every table; leaves are resident
/// only for tables changed since install or loaded through [`BoundedCatalog::tries`], and are otherwise read through the
/// [`PageCache`].
#[derive(Clone, Debug)]
pub struct BoundedCatalog {
    store: PageStore,
    root: RootImage,
    schema: Arc<TableCatalog>,
    sketches: SketchImages,
    tables: TopTables,
    cache: Arc<PageCache>,
    /// The successors [`BoundedCatalog::tries`] follows from each file to the descriptor a reader opens.
    successors: Arc<dyn super::Successors>,
    /// The column sketches of an erase-absorbing publication's outputs, read ahead of the synchronous step that folds
    /// it, as a table's leaves are; not part of the image.
    absorbed: Option<Arc<AbsorbedSketches>>,
}

/// Reads the stored output's column sketches using the catalog's transient read budget.
#[async_trait::async_trait]
pub trait OutputSketches: Send + Sync {
    async fn read(
        &self, store: &dyn ObjectStore, reads: &Arc<rtdb_budget::memory::MemoryBudget>,
        slug: &rtdb_columnar::object_keys::TableSlug, descriptor: &publication::File,
    ) -> Result<Option<BTreeMap<String, Vec<u8>>>>;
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
    firsts: Vec<Version>,
    /// The position each of `files` was admitted at in this catalog's own log ([`Life::admitted_in`]), in the same order.
    admitted: Vec<Version>,
    /// The position a fork or restore cap judges each of `files` at, in the same order.
    capped_at: Vec<Version>,
    /// Whether a custody revocation the catalog records taints each of `files`, in the same order.
    revoked: Vec<bool>,
    /// The custody revocations that still taint a live file of the table, oldest first.
    revocations: Vec<Revocation>,
    last_erase: Option<Version>,
}

impl TableTries {
    /// `own` is the database id of the catalog reading: a file another database id's catalog admitted is inherited, and a
    /// cap judges it by its data-through, the cut its trie key names, since the log position its `Publish` landed at lies
    /// above the parent root's cut, where the child's own positions also run. A file of its own is judged by its admission.
    fn of(table: &TableRef, body: Option<&TableBody>, (last_erase, revocations): (Option<Version>, &[Revocation]), own: DatabaseId) -> Self {
        let live = || body.into_iter().flat_map(|body| body.cat.live_files());
        let life = |file: &LiveFile| body.and_then(|body| body.cat.life_of(&file.meta().object.name));
        let admitted = |file: &LiveFile| life(file).map_or(Version(0), |life| life.admitted_in(own));
        let capped_at = |file: &LiveFile| if life(file).is_some_and(|life| life.producer == own) { admitted(file) } else {
            file.descriptor().trie_key.as_deref().and_then(|key| key.parse::<rtdb_columnar::object_keys::TrieKey>().ok())
                .map_or(Version(0), |key| key.through())
        };
        Self { table: table.clone(), files: live().map(|file| file.meta().clone()).collect(),
            descriptors: live().map(|file| Arc::clone(file.descriptor())).collect(),
            firsts: live().map(|file| life(file).map_or(Version(0), |life| life.first)).collect(),
            admitted: live().map(admitted).collect(),
            capped_at: live().map(capped_at).collect(),
            revoked: live().map(|file| {
                let position = life(file).map_or(Version(0), |life| life.revocation_admitted_in(own));
                revocations.iter().any(|revocation| revocation.taints(position, file.descriptor()))
            }).collect(),
            revocations: revocations.to_vec(), last_erase }
    }
    /// The view through `successors`: each file's descriptor as the reading database opens it. The catalog's own names
    /// stay in [`TableTries::files`].
    async fn follow(mut self, successors: &dyn super::Successors) -> Result<Self> {
        for descriptor in &mut self.descriptors {
            *descriptor = successors.follow(descriptor).await?;
        }
        Ok(self)
    }
    pub fn table(&self) -> &TableRef { &self.table }
    pub fn files(&self) -> &[FileMeta] { &self.files }
    /// The descriptor of each of [`TableTries::files`], in the same order.
    pub fn descriptors(&self) -> &[Arc<publication::File>] { &self.descriptors }
    /// The lowest position each of [`TableTries::files`] holds rows of, in the same order.
    pub fn firsts(&self) -> &[Version] { &self.firsts }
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
    pub fn admitted(&self) -> &[Version] { &self.admitted }
    /// The position a fork or restore cap judges each of [`TableTries::files`] at, in the same order: an inherited
    /// file's data-through, or the admission of one this catalog's database id admitted.
    pub fn capped_at(&self) -> &[Version] { &self.capped_at }
    /// The table's latest erase, the witness a publication consuming a tainted file names.
    pub fn last_erase(&self) -> Option<Version> { self.last_erase }
}

impl BoundedCatalog {
    /// `names` keys the names of the top pages this catalog writes: its lineage's [`ObjectNameKey`].
    pub fn empty(database_id: DatabaseId, schema: TableCatalog, store: Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>) -> Self {
        // A seeded schema's page is named by the first step or fold metadata, so a delta from this image writes it.
        Self { store: PageStore { objects: store, names }, root: RootImage::empty(database_id), schema: Arc::new(schema),
            sketches: SketchImages::default(), tables: TopTables::default(), cache,
            successors: Arc::new(super::NoSuccessors), absorbed: None }
    }

    pub fn empty_fork_image(&self) -> Self {
        Self::empty(self.database_id(), self.schema.for_filtered_fork(), Arc::clone(&self.store.objects), self.store.names.clone(), Arc::clone(&self.cache))
    }

    /// Seeds a fork's new table from the file built at its birth cut.
    pub fn with_fork_file(&self, table: &TableRef, file: publication::File, row_count: u32) -> Result<Self> {
        let mut next = self.with_table_catalog(Arc::new(self.schema.with_fork_row_count(table, i64::from(row_count))));
        let file = LiveFile::new(file)?;
        let name = file.meta().object.name;
        let at = self.at();
        let life = Life { admitted: at, removed: None, first: Version(1), producer: self.database_id(), carried: None };
        let leaf = Leaf { live: OrdMap::unit(name, file), life: OrdMap::unit(name, life) };
        let cat = TableCat { leaves: OrdMap::unit(Vec::new(), Arc::new(leaf)), flushed: at, last_write: at, ..TableCat::default() };
        next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache);
        Ok(next)
    }

    /// What `next`, a later image of this catalog or of a fork child reincarnated from it, no longer reaches of what this
    /// image reaches, and what it reaches that this image does not. Neither image's own top page is named.
    /// Both images' pages must be stored. Only the tables whose table page differs are loaded, so the cost follows what
    /// changed between the two rather than the size of the catalog.
    pub async fn changes_to(&self, next: &BoundedCatalog) -> Result<CatalogChanges> {
        let mut changes = CatalogChanges::default();
        let fixed = |catalog: &BoundedCatalog| -> HashSet<PageRef> {
            catalog.root.pages().chain(catalog.sketches.pages()).collect()
        };
        let (before, after) = (fixed(self), fixed(next));
        for page in before.difference(&after) {
            changes.retired_pages.insert(self.store.key(*page)?);
        }
        for page in after.difference(&before) {
            changes.added_pages.insert(next.store.key(*page)?);
        }
        let mut removed = HashSet::new();
        let mut added = HashSet::new();
        self.root.census.changes(&next.root.census, &mut removed, &mut added);
        for page in removed {
            changes.retired_pages.insert(self.store.key(page)?);
        }
        for page in added {
            changes.added_pages.insert(next.store.key(page)?);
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

    /// Releases the staged table bodies once a verified checkpoint names their stored pages.
    pub fn release_stored_bodies(&mut self) { self.tables.release_stored_bodies(); }

    pub fn database_id(&self) -> DatabaseId { self.root.database_id }
    /// The position of the last event folded.
    pub fn at(&self) -> Version { self.root.at }
    pub fn fold(&self) -> &FoldImage { &self.root.fold }
    pub fn table_catalog(&self) -> &Arc<TableCatalog> { &self.schema }
    pub fn with_fold(&self, fold: FoldImage) -> Self {
        let mut next = self.clone();
        next.root.fold = fold;
        next
    }

    /// The places this catalog's shard owns, `None` for all of them, as the catalog of a database of one shard owns.
    pub fn places(&self) -> Option<&[PlaceRange]> { self.root.places.as_deref() }

    /// The catalog recording that its shard owns `places`, `None` for all of them. A shard owns some place, so an
    /// empty list is refused.
    pub fn with_places(&self, places: Option<Vec<PlaceRange>>) -> Result<Self> {
        if places.as_ref().is_some_and(Vec::is_empty) {
            return Err(Anomaly::incorrect("rtdb.catalog/shard-places", "A shard's catalog owns some place"));
        }
        let mut next = self.clone();
        next.root.places = places;
        Ok(next)
    }

    /// On home's catalog, the root of roots: every other shard's newest root, in shard order; none for a database of
    /// one shard.
    pub fn shard_roots(&self) -> &[ShardRoot] { &self.root.shards }

    /// Home's catalog listing `roots` as the other shards' newest roots: each of a shard other than home, owning some
    /// place, named at its covered position, at most one per shard; they are kept in shard order.
    pub fn with_shard_roots(&self, mut roots: Vec<ShardRoot>) -> Result<Self> {
        let refuse = |message: &str| -> Result<Self> { Err(Anomaly::incorrect("rtdb.catalog/shard-roots", message.to_owned())) };
        roots.sort_by_key(|root| root.shard);
        if roots.windows(2).any(|pair| pair[0].shard == pair[1].shard) {
            return refuse("The root of roots lists one shard twice");
        }
        if roots.iter().any(|root| {
            root.shard == ShardId::HOME || root.places.is_empty() || !is_top(&root.root.name)
                || root.root.name.seq & !TOP_PAGE_SEQ != root.through.0
        }) {
            return refuse("The root of roots lists home, a shard owning no place, or a root not named at its position");
        }
        let mut next = self.clone();
        next.root.shards = roots;
        Ok(next)
    }

    /// For an exact read at `v` on home's catalog, each other shard with the root the read starts from: its listed
    /// root where that covers no version above `v`, otherwise `None`, and the reader takes an older root of the shard
    /// ([`exact_read_root`]). Home's own image serves the read where its frontier is at or below `v`.
    pub fn shard_roots_at(&self, v: Version) -> impl Iterator<Item = (ShardId, Option<&ShardRoot>)> + '_ {
        self.root.shards.iter().map(move |root| (root.shard, root.serves_exact_read(v).then_some(root)))
    }

    /// The catalog recording that the root it is published as covers the version `frontier` at the log position
    /// `through`; at N = 1 the two are equal and nothing is recorded.
    pub fn with_frontier(&self, frontier: Version, through: Lsn) -> Self { self.with_fold(self.root.fold.with_frontier(frontier, through)) }

    /// The version this catalog's image covers, what image completeness compares against: the frontier its image
    /// records, or else the version of the position it folded through, which at N = 1 is that position.
    pub fn frontier(&self) -> Version { self.root.fold.frontier(Lsn(self.root.at.0)) }

    /// Installs `root`, another catalog of this one's database (a shard's root its root of roots lists, SHARD-v1 §8),
    /// through this catalog's store, lineage key and page cache, following the successors this one follows.
    pub async fn install_listed(&self, root: ObjectRef) -> Result<Self> {
        let installed = Self::install(root, Arc::clone(&self.store.objects), self.store.names.clone(), Arc::clone(&self.cache)).await?;
        Ok(installed.with_successors(Arc::clone(&self.successors)))
    }

    /// This image named under the catalog id `database_id`: the same tables, files and fold metadata, whose next root is
    /// written under that id. A shard split off another takes over the giver's files under its own catalog id
    /// ([`shard_catalog_id`]), and no file is copied (SHARD-v1 §9 step 6).
    pub fn with_catalog_id(&self, database_id: DatabaseId) -> Self {
        let mut next = self.clone();
        next.root.database_id = database_id;
        next
    }

    /// The same image, whose [`BoundedCatalog::tries`] follows `successors` for the reading database.
    pub fn with_successors(&self, successors: Arc<dyn super::Successors>) -> Self { Self { successors, ..self.clone() } }

    /// The successors [`BoundedCatalog::tries`] follows.
    pub fn successors(&self) -> &Arc<dyn super::Successors> { &self.successors }

    /// This catalog with the oids `allocated` gave since it was folded, by the transactions its head has staged, so a
    /// table's oid is the one its first transaction took rather than one a `Publish` would allocate.
    pub fn with_allocations_of(&self, allocated: &TableCatalog) -> Result<Self> {
        let schema = self.pruned(Arc::new(self.schema.with_allocations_of(allocated)?));
        if schema == self.schema { return Ok(self.clone()); }
        let mut next = Self { schema, ..self.clone() };
        next.rename_registry_pages(&self.schema);
        Ok(next)
    }
    pub fn with_table_catalog(&self, schema: Arc<TableCatalog>) -> Self {
        let mut next = Self { schema: self.pruned(schema), ..self.clone() };
        next.rename_registry_pages(&self.schema);
        next
    }
    fn rename_registry_pages(&mut self, previous: &TableCatalog) {
        self.root.rename_schema(&self.schema);
        if let Some(schema) = self.sketches.rename(previous, &self.schema, &mut self.root) {
            self.schema = Arc::new(schema);
        }
        self.root.rename_stats(&self.schema);
    }

    /// Admits a new publication before the writer appends it. Horizon jobs name all retained files live at their base.
    pub fn decide(&self, at: Version, record: &PublishRecord) -> Decision {
        let publication = record.publication();
        let cat = match self.published_table(record).and_then(|table| self.tables.table_cat(table, &self.store, &self.cache)) {
            Ok(cat) => cat,
            Err(refusal) => return refusal.0,
        };
        let decision = cat.decide(at, self.root.database_id, record);
        if decision == Decision::Applied && publication.horizon.is_some() && let Some(name) = cat.life().filter(|(name, life)| {
            covers_cut(life.admitted_in(self.root.database_id).0, life.removed.map(|removed| removed.0), publication.base.0)
                && !publication.inputs.contains(name)
        }).map(|(name, _)| *name).min() {
            return Decision::HorizonInputMissing(name);
        }
        decision
    }

    /// The catalog-only `Publish` of a merge (SHARD-v1 §8 step 3) folded at `at`: re-admits every live file of `table` in
    /// `giver`, the catalog of the shard merging into this one, as this catalog's own ([`TableCat::readmit`]).
    /// `giver`'s table must be resident, as [`BoundedCatalog::tries`] leaves it, and so must this catalog's. This
    /// catalog's registry holds the table, since definitions are global records every shard applies.
    pub fn readmit(&self, at: Version, table: &TableRef, giver: &BoundedCatalog) -> std::result::Result<Self, CatalogRefusal> {
        let mut next = self.clone();
        next.root.at = at;
        next.require_registered(std::iter::once(table))?;
        let given = giver.tables.table_cat(table, &giver.store, &giver.cache)?;
        let cat = self.tables.table_cat(table, &self.store, &self.cache)?
            .readmit(at, self.root.database_id, &given, giver.root.database_id)?;
        next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache);
        Ok(next)
    }

    /// Folds `e` at `at`, the version of the record carrying it under the database's stream map: what the catalog then
    /// covers. Each check below compares versions: an erase's own (`accepts_erase_position`), and a table floor.
    pub fn step(&self, at: Version, e: &CatalogEvent) -> std::result::Result<Self, CatalogRefusal> {
        let mut next = self.clone();
        next.root.at = at;
        next.require_registered(e.named_tables())?;
        match e {
            CatalogEvent::Publish(record) => {
                let table = self.published_table(record)?;
                let cat = self.tables.table_cat(table, &self.store, &self.cache)?.publish(at, self.root.database_id, record)?;
                next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache);
            }
            CatalogEvent::Removed(names) => {
                let mut changed = Vec::new();
                for table in self.tables.keys() {
                    let cat = self.tables.table_cat(table, &self.store, &self.cache)?;
                    if let Some(name) = names.iter().find(|name| cat.live_file(name).is_some()) {
                        return Err(CatalogRefusal(Decision::RemovedLive(*name)));
                    }
                    if names.iter().any(|name| cat.life_of(name).is_some()) { changed.push((table.clone(), cat)); }
                }
                for (table, cat) in changed {
                    let cat = cat.remove(names)?;
                    next.tables.put_table(&table, cat, &mut next.root, &next.store, &next.cache);
                }
            }
            CatalogEvent::BatchTouch { tables, at } => {
                for table in tables {
                    next.tables.ensure_table(table, &mut next.root);
                    next.tables.edit_scalars(table, |scalars| Scalars { last_write: (*at).max(scalars.last_write), ..scalars });
                }
            }
            CatalogEvent::Erase(taint) => {
                let erase = taint.at();
                if !accepts_erase_position(self.root.at.0, at.0, erase.0) {
                    return Err(CatalogRefusal(Decision::InvalidErasurePosition {
                        erase, applying: at, catalog: self.root.at,
                    }));
                }
                next.tables.ensure_table(taint.table(), &mut next.root);
                next.tables.edit_scalars(taint.table(), |scalars| Scalars { last_erase: Some(at), ..scalars });
            }
            CatalogEvent::Revoke(revocation) => {
                if !accepts_erase_position(self.root.at.0, at.0, revocation.at().0) {
                    return Err(CatalogRefusal(Decision::InvalidErasurePosition {
                        erase: revocation.at(), applying: at, catalog: self.root.at,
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
                    next.tables.edit_scalars(table, |scalars| Scalars {
                        floor: scalars.floor.max(*floor),
                        ..scalars
                    });
                }
            }
            CatalogEvent::TableFloor { table, through } => {
                if *through > at {
                    return Err(CatalogRefusal(Decision::FloorBeyondCut { floor: *through, at }));
                }
                next.tables.ensure_table(table, &mut next.root);
                next.tables.edit_scalars(table, |scalars| Scalars {
                    floor: scalars.floor.max(*through),
                    ..scalars
                });
            }
        }
        Ok(next)
    }

    pub async fn step_loaded(
        &self,
        at: Version,
        event: &CatalogEvent,
        reader: &dyn OutputSketches,
    ) -> Result<std::result::Result<Self, CatalogRefusal>> {
        let table = match event {
            CatalogEvent::Publish(record) => match self.published_table(record) {
                Ok(table) => table,
                Err(refusal) => return Ok(Err(refusal)),
            },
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
                    Ok(Ok(next.reading_absorbed_sketches(record, table, reader).await?)),
                _ => Ok(Ok(next)),
            },
            Err(refusal) => Ok(Err(refusal)),
        }
    }

    /// This catalog holding the column sketches of `event`'s outputs when it is a `Publish` that absorbs an erase, read
    /// from their sealed meta files, for [`BoundedCatalog::absorbed_sketches`]; otherwise this catalog unchanged.
    /// A meta file written without sketches adds none, so the table's estimate can only come out low.
    /// A publication the table already records is not read again, since its outputs may since have been collected.
    pub async fn with_absorbed_sketches(&self, event: &CatalogEvent, reader: &dyn OutputSketches) -> Result<Self> {
        let CatalogEvent::Publish(record) = event else { return Ok(self.clone()); };
        if record.publication().absorbs_erase.is_none() || self.absorbed_sketches(record).is_some() { return Ok(self.clone()); }
        let Ok(table) = self.published_table(record) else { return Ok(self.clone()); };
        let recorded = self.load_resident(table).await?.is_some_and(|body| {
            record.publication().outputs.iter().any(|output| body.cat.life_of(&output.name).is_some())
        });
        if recorded { return Ok(self.clone()); }
        self.reading_absorbed_sketches(record, table, reader).await
    }

    async fn reading_absorbed_sketches(&self, record: &PublishRecord, table: &TableRef, reader: &dyn OutputSketches) -> Result<Self> {
        let outputs: Vec<ObjectName> = record.publication().outputs.iter().map(|output| output.name).collect();
        let slug = &self.schema.entry(table)
            .ok_or_else(|| Anomaly::fault("rtdb.catalog/absorbed-sketches", "A published table has no registry entry"))?.slug;
        let mut sketches = BTreeMap::<String, Vec<u8>>::new();
        for descriptor in &record.wire().outputs {
            for (name, sketch) in reader.read(self.store.objects.as_ref(), &self.cache.reads, slug, descriptor).await?.into_iter().flatten() {
                let joined = match sketches.get(&name) {
                    Some(previous) => rtdb_format::catalog::entry::combine_hll_registers(previous, &sketch)?,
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
            let cat = self.tables.table_cat(table, &self.store, &self.cache)?;
            if names.iter().any(|name| cat.life_of(name).is_some()) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[cfg(test)]
    fn retire_table(&mut self, table: &TableRef, retirement: TableRetirement) -> std::result::Result<(), CatalogRefusal> {
        if self.retirement(table).is_none() {
            let cat = self.tables.table_cat(table, &self.store, &self.cache)?.retire(retirement);
            self.tables.put_table(table, cat, &mut self.root, &self.store, &self.cache);
        }
        Ok(())
    }

    async fn remove_loaded(
        &self,
        at: Version,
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
            next.tables.put_table(table, TableCat { flushed, last_write, last_erase, revocations, floor, retired, ..cat }, &mut next.root, &next.store, &next.cache);
        }
        next.root.at = at;
        Ok(Ok(next))
    }

    /// The table a publication names by its oid, which the registry resolves; a publication carries no table name.
    pub fn published_table(&self, record: &PublishRecord) -> std::result::Result<&TableRef, CatalogRefusal> {
        let oid = record.publication().table_oid;
        self.schema.table_of(oid).ok_or(CatalogRefusal(Decision::UnregisteredOid(oid)))
    }

    /// Refuses an event naming a table the registry holds no oid for: every oid is given by the database's one
    /// allocator, as a transaction is staged, and the catalog adopts it from there before it folds the event.
    fn require_registered<'a>(&mut self, tables: impl IntoIterator<Item = &'a TableRef>) -> std::result::Result<(), CatalogRefusal> {
        if let Some(unregistered) = tables.into_iter().find(|table| self.schema.entry(table).is_none()) {
            return Err(CatalogRefusal(Decision::Unregistered(unregistered.clone())));
        }
        self.root.ensure_schema(&self.schema);
        Ok(())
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
struct TopPage {
    format: u32,
    database_id: Digest,
    at: u64,
    next_page: u64,
    fold: FoldImage,
    fold_meta: TopMeta,
    census: Option<WireRef>,
    schema: Option<WireRef>,
    stats: Option<WireRef>,
    /// Each sketch page by table oid, committed to by its digest alone.
    sketches: Vec<TopSketch>,
    tables: Vec<TopTable>,
    /// What follows the positional fields only where present; [`encode_top`] writes it and [`decode_top`] reads it.
    #[serde(skip)]
    tail: TopTail,
}

impl TopPage {
    /// The shard roots home's root lists, in shard order.
    fn shard_roots(&mut self) -> Result<Vec<ShardRoot>> {
        let roots: Vec<ShardRoot> = self.tail.shards.take().unwrap_or_default().into_iter()
            .map(WireShardRoot::into_root).collect::<Result<_>>()?;
        if !roots.windows(2).all(|pair| pair[0].shard < pair[1].shard) {
            return Err(corrupt("The root of roots lists its shards out of order or twice"));
        }
        Ok(roots)
    }

    /// The places the page's shard owns, `None` for all of them.
    fn places(&mut self) -> Result<Option<Vec<rtdb_format::log_record::shard::PlaceRange>>> {
        self.tail.places.take().map(|places| places.into_iter().map(WirePlace::into_range).collect::<Result<Vec<_>>>()).transpose()
    }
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
    definitions: Vec<(crate::table_catalog::DefinitionKey, crate::table_catalog::HeldDefinition)>,
    /// Generic side-index declarations held in this database's captured table catalog (Pass K §2, §3 Q1).
    index_declarations: Vec<rtdb_format::derived::IndexDeclaration>,
    /// The placement class of each placed table by its oid (SHARD-v1 §7); every table it leaves out is at `Home`.
    /// [`encode_schema`] writes it after the page only where a table is placed, so a page that places none keeps the
    /// bytes it had before placement classes.
    #[serde(skip)]
    placements: Vec<(u32, rtdb_value::id::PlacementClass)>,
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
                Life { admitted: Version(life.admitted), removed: life.removed.map(Version), first: Version(life.first),
                    producer: DatabaseId(life.producer), carried: life.carried.map(Version) });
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

/// [`delta_page`] for the top page, whose tail follows its positional fields.
fn delta_top(pages: &BTreeMap<ObjectName, &Bytes>, page: PageRef) -> Result<Option<TopPage>> {
    let Some(bytes) = pages.get(&page.name) else { return Ok(None) };
    if sha256(bytes) != page.digest {
        return Err(corrupt("A catalog delta page does not match its parent digest"));
    }
    decode_top(bytes).map(Some)
}

fn encode<T: Serialize>(value: &T) -> Result<Bytes> {
    bincode::serialize(value).map(Bytes::from).map_err(|error| Anomaly::fault("rtdb.catalog/page-encode", error.to_string()))
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    bincode::deserialize(bytes).map_err(|error| corrupt(error.to_string()))
}

/// A top page's bytes: its positional fields, then its tail only where the tail records something.
fn encode_top(page: &TopPage) -> Result<Bytes> {
    let fault = |error: bincode::Error| Anomaly::fault("rtdb.catalog/page-encode", error.to_string());
    let mut bytes = bincode::serialize(page).map_err(fault)?;
    if !page.tail.is_empty() {
        bincode::serialize_into(&mut bytes, &page.tail).map_err(fault)?;
    }
    Ok(Bytes::from(bytes))
}

/// The top page [`encode_top`] wrote: one that ends after its positional fields has an empty tail, and a tail that
/// records nothing is not canonical.
fn decode_top(bytes: &[u8]) -> Result<TopPage> {
    let mut rest = bytes;
    let mut page: TopPage = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
    if page.format != PAGE_FORMAT {
        return Err(corrupt("The catalog root uses a retired page format"));
    }
    if !rest.is_empty() {
        page.tail = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
        if !rest.is_empty() || page.tail.is_empty() || page.tail.places.as_ref().is_some_and(Vec::is_empty)
            || page.tail.shards.as_ref().is_some_and(Vec::is_empty)
        {
            return Err(corrupt("A top page's tail is malformed"));
        }
    }
    Ok(page)
}

/// A schema page's bytes: the page, then its placements only where it places a table.
fn encode_schema(page: &SchemaPage) -> Result<Bytes> {
    let mut bytes = bincode::serialize(page).map_err(|error| Anomaly::fault("rtdb.catalog/page-encode", error.to_string()))?;
    if !page.placements.is_empty() {
        bincode::serialize_into(&mut bytes, &page.placements)
            .map_err(|error| Anomaly::fault("rtdb.catalog/page-encode", error.to_string()))?;
    }
    Ok(Bytes::from(bytes))
}

/// The schema page [`encode_schema`] wrote: a page that ends after its definitions places no table.
fn decode_schema(bytes: &[u8]) -> Result<SchemaPage> {
    let mut rest = bytes;
    let mut page: SchemaPage = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
    if !rest.is_empty() {
        page.placements = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
        if !rest.is_empty() || page.placements.is_empty() {
            return Err(corrupt("A schema page's placements are malformed"));
        }
    }
    Ok(page)
}

fn sha256(bytes: &[u8]) -> Digest { Sha256::digest(bytes).into() }

fn corrupt(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.catalog/corrupt-page", message.to_string()).with_kind(rtdb_value::error::AnomalyKind::CorruptObject)
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use rtdb_store::ObjectRead;
    use std::collections::HashMap;

    use parking_lot::Mutex;
    use rtdb_format::{CustodyGroup, CustodyIndex};
    use rtdb_columnar::page_layout::ObjectForm;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_budget::{memory::MemoryBudget, kernel::Publication};

    use super::*;
    use super::sketch_images::SketchImage;
    use crate::meta::FoldMeta;
    use crate::table_catalog::TableMeta;
    use rtdb_unit_store::{ObjectStore, ReservedReads};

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
        let metadata = output(seq + 1_000);
        publication::File {
            data: Some(publication::PhysicalObject { sealed: None,
                name: Some(output(seq).name.into()), sha256: Some(output(seq).digest.to_vec()), length: Some(1), version: None,
            }),
            metadata: Some(publication::PhysicalObject { sealed: None,
                name: Some(metadata.name.into()), sha256: Some(metadata.digest.to_vec()), length: Some(32), version: None,
            }),
            trie_key: Some(rtdb_columnar::object_keys::TrieKey::l0(rtdb_value::coord::Version(seq)).unwrap().to_string()),
            ..Default::default()
        }
    }
    fn flush(lo: u64, hi: u64, out: u64) -> CatalogEvent { flush_of(oid(&table()), lo, hi, out) }
    /// [`flush`] into the table `table_oid` names.
    fn flush_of(table_oid: u32, lo: u64, hi: u64, out: u64) -> CatalogEvent {
        let publication = Publication { table_oid, base: Lsn(hi), inputs: vec![], tail: Some((Version(lo), Version(hi))),
            outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        CatalogEvent::Publish(rtdb_format::PublishRecord::new(&publication, vec![l0(out)]).unwrap())
    }

    #[test]
    fn horizon_admission_checks_retained_files_at_the_planning_cut() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0)))
            .step(Version(6), &flush(0, 5, 1)).unwrap()
            .step(Version(7), &flush(5, 6, 2)).unwrap();
        let compact = |base, inputs: &[u64], out, horizon| {
            let publication = Publication {
                table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|seq| output(*seq).name).collect(),
                tail: None, outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon,
            };
            PublishRecord::new(&publication, vec![l0(out)]).unwrap()
        };
        let horizon = Some(Timestamp(3));
        let incomplete = compact(7, &[1], 3, horizon);
        let refusal = Decision::HorizonInputMissing(output(2).name);
        assert_eq!(catalog.decide(Version(8), &incomplete), refusal);
        assert_eq!(catalog.decide(Version(8), &compact(7, &[1, 2], 3, horizon)), Decision::Applied);
        assert_eq!(catalog.decide(Version(8), &compact(6, &[1], 3, horizon)), Decision::Applied);

        let earlier = catalog.step(Version(8), &CatalogEvent::Publish(compact(7, &[2], 4, None))).unwrap();
        assert_eq!(earlier.decide(Version(9), &incomplete), refusal);

        let replayed = catalog.step(Version(8), &CatalogEvent::Publish(incomplete)).unwrap();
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
            8 => return crate::pages::Taint::erased(Version(at), rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0),
            9 => (4, vec![second], vec![merged], None, None, None),
            10 => (5, vec![second, compacted], vec![merged], None, Some(7), None),
            11 | 17 => (5, vec![second, compacted], vec![merged], None, Some(8), None),
            12 => return CatalogEvent::TableFloor { table: table(), through: Version(3) },
            13 => (11, vec![], vec![first + 4], Some((1, 3)), None, None),
            14 | 15 => (13, vec![merged], vec![], None, None, Some(3 + seed % 2)),
            _ => panic!("Invalid catalog fixture position {at}"),
        };
        let publication = Publication {
            table_oid: oid(&table()), base: Lsn(base), inputs: inputs.into_iter().map(|seq| output(seq).name).collect(),
            outputs: outputs.iter().copied().map(output).collect(), tail: tail.map(|(lo, hi)| (Version(lo), Version(hi))),
            drop_markers_below: prune.map(Version), absorbs_erase: witness.map(Version), horizon: None,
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
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0)));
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
            let decision = if matches!(position, 16 | 18) {
                let mut next = catalog.clone();
                let at = Version(position);
                next.retire_table(&table(), TableRetirement { at, as_of: Timestamp(position as i64) })
                    .map(|()| {
                        next.root.at = at;
                        next
                    })
            } else {
                catalog.step(Version(position), &catalog_fixture_event(seed, position))
            };
            assert_eq!(decision.is_ok(), outcome == "applied", "seed {seed}, position {position}");
            if let Ok(next) = decision { catalog = next; }
            let view = catalog.tables.table_cat(&table(), &catalog.store, &catalog.cache).unwrap();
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
        let catalog = &catalog.with_sealed_sketches(store.as_ref()).await.unwrap();
        let delta = catalog.write_delta(since, Lsn(catalog.at().0)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        assert_eq!(delta.top, catalog.top_digest().unwrap());
        assert_eq!(delta.root().unwrap().name, root_name(catalog.database_id(), Lsn(catalog.at().0)));
        delta.root().unwrap()
    }

    #[test]
    fn publish_requires_an_erase_at_its_ordered_catalog_position() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0)))
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let erase = |at| {
            crate::pages::Taint::erased(at, rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0)
        };
        let erased = catalog.step(Version(5), &erase(Version(5))).unwrap();
        let digest = erased.top_digest().unwrap();
        for (admitted, claimed) in [(Version(4), Version(4)), (Version(6), Version(4)), (Version(6), Version(7))] {
            assert_eq!(erased.step(admitted, &erase(claimed)).unwrap_err().0,
                Decision::InvalidErasurePosition { erase: claimed, applying: admitted, catalog: Version(5) });
        }
        assert_eq!(erased.top_digest().unwrap(), digest);
        assert_eq!(erased.last_erase(&table()), Some(Version(5)));
        let replayed = erased.step(Version(5), &erase(Version(5))).unwrap();
        assert_eq!(replayed.top_digest().unwrap(), digest);
    }

    #[tokio::test]
    async fn publish_view_taints_a_resident_file_at_the_erase_cut_before_new_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), Arc::clone(&cache));
        let resident = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&resident, &empty, &store).await;
        let cached = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), cache).await.unwrap();
        assert_eq!(cached.tries(&table()).await.unwrap().tainted().collect::<Vec<_>>(), [false]);

        let event = crate::pages::Taint::erased(Version(3), rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0);
        for before in [resident, cached] {
            let erased = before.step(Version(3), &event).unwrap();
            assert_eq!(before.tries(&table()).await.unwrap().tainted().collect::<Vec<_>>(), [false]);
            assert_eq!(erased.resident_tries(&table()).unwrap().tainted().collect::<Vec<_>>(), [true]);
            assert_eq!(erased.tries(&table()).await.unwrap().tainted().collect::<Vec<_>>(), [true]);
        }
    }

    #[test]
    fn cached_pages_are_charged_to_the_budget_and_a_full_budget_evicts_instead_of_refusing() {
        let budget = MemoryBudget::new(10);
        let cache = PageCache::new(budget.scope_with_limit(8));
        let page = |seq| {
            let page = output(seq);
            read::CacheKey { page: PageRef { name: page.name, digest: page.digest }, lineage: [0; 32] }
        };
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
    fn page_cache_entries_are_scoped_to_the_lineage_and_page_reference() {
        let cache = PageCache::new(MemoryBudget::new(1));
        let table_page = output(7);
        let page = PageRef { name: table_page.name, digest: table_page.digest };
        let original = read::CacheKey { page, lineage: [1; 32] };
        let other_lineage = read::CacheKey { page, lineage: [2; 32] };
        let other_digest = read::CacheKey { page: PageRef { digest: [9; 32], ..page }, lineage: [1; 32] };
        let make_body = || Arc::new(TableBody { cat: TableCat::default(), leaves: OrdMap::new() });
        let body = make_body();
        cache.insert_table(original, &body, 1);

        assert!(Arc::ptr_eq(&cache.table(&original).unwrap(), &body));
        assert!(cache.table(&other_lineage).is_none());
        assert!(cache.table(&other_digest).is_none());

        let replacement = make_body();
        cache.insert_table(other_lineage, &replacement, 1);
        assert!(Arc::ptr_eq(&cache.table(&original).unwrap(), &body));
        assert!(Arc::ptr_eq(&cache.table(&other_lineage).unwrap(), &replacement));
        assert!(cache.table(&other_digest).is_none());
    }

    #[tokio::test]
    async fn published_table_bodies_reload_through_the_shared_page_cache() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let names = rtdb_testkit::keys::object_name_key();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let mut published = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&published, &empty, &store).await;
        assert!(published.is_resident(&table()));

        published.release_stored_bodies();
        assert_eq!(published.top_digest().unwrap(), root.digest);
        assert!(!published.is_resident(&table()));
        let installed = BoundedCatalog::install(root, store, names, cache).await.unwrap();
        let loaded = installed.load_resident(&table()).await.unwrap().unwrap();
        let same = published.load_resident(&table()).await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&loaded, &same));
    }

    #[tokio::test]
    async fn repeated_checkpoint_opens_share_the_upper_image_in_the_page_cache() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let names = rtdb_testkit::keys::object_name_key();
        let budget = MemoryBudget::new(1 << 20);
        let cache = PageCache::new(Arc::clone(&budget));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let published = empty.step(Version(2), &flush(0, 1, 100)).unwrap().with_fold_meta(&FoldMeta::new([1; 16])).unwrap();
        let root = written(&published, &empty, &store).await;
        let first = BoundedCatalog::install(root, store.clone(), names.clone(), Arc::clone(&cache)).await.unwrap();
        let opened_again = BoundedCatalog::install(root, store.clone(), names.clone(), Arc::clone(&cache)).await.unwrap();
        assert!(Arc::ptr_eq(&first.schema, &opened_again.schema));
        assert!(Arc::ptr_eq(&first.root.fold_meta.pages, &opened_again.root.fold_meta.pages));
        assert_eq!(opened_again.top_digest().unwrap(), root.digest);
        assert!(!opened_again.is_resident(&table()));
        assert!(cache.retained_bytes() > 0);
        assert_eq!(cache.retained_bytes(), budget.used_bytes());

        let wrong_lineage = ObjectNameKey::derive(&[2; 32]).unwrap();
        assert!(BoundedCatalog::install(root, store.clone(), wrong_lineage, Arc::clone(&cache)).await.is_err());

        let schema = first.root.schema_page.page.unwrap();
        store.delete(&first.store.key(schema).unwrap()).await.unwrap();
        assert!(BoundedCatalog::install(root, store, names, Arc::clone(&cache)).await.is_err());
        assert_eq!(cache.retained_bytes(), 0);
    }

    #[tokio::test]
    async fn catalog_delta_life_edges_follow_each_captured_roots_live_descriptors() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let publish = |sequence: u64, base: Lsn, tail, inputs| {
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
        let first = empty.step(Version(2), &publish(100, Lsn(1), Some((Version(0), Version(1))), vec![])).unwrap();
        let replaced = first.step(Version(3), &publish(101, Lsn(2), None, vec![output(100).name])).unwrap();
        for (delta, sequence) in [
            (first.write_delta(&empty, Lsn(1)).unwrap(), 100),
            (replaced.write_delta(&first, Lsn(2)).unwrap(), 101),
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
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0)));
        let catalog = empty.with_fold_meta(&FoldMeta::new([1; 16])).unwrap();
        let first = catalog.write_delta(&empty, Lsn(1)).unwrap();
        let second = catalog.write_delta(&catalog, Lsn(2)).unwrap();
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
            store.clone(),
            rtdb_testkit::keys::object_name_key(),
            PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let retained = table();
        let other = TableRef::new("public", "archive");
        let catalog = empty
            .step(
                Version(1),
                &CatalogEvent::BatchTouch {
                    tables: vec![other.clone()],
                    at: Version(1),
                },
            )
            .unwrap()
            .step(
                Version(3),
                &CatalogEvent::TableFloor {
                    table: retained.clone(),
                    through: Version(2),
                },
            )
            .unwrap()
            .step(
                Version(4),
                &CatalogEvent::TableFloor {
                    table: retained.clone(),
                    through: Version(1),
                },
            )
            .unwrap();

        let future_cut = CatalogEvent::TableFloor { table: retained.clone(), through: Version(6) };
        assert_eq!(catalog.step(Version(5), &future_cut).unwrap_err(),
            CatalogRefusal(Decision::FloorBeyondCut { floor: Version(6), at: Version(5) }));
        let catalog = catalog.step(Version(5), &CatalogEvent::Advance).unwrap();
        assert_eq!(catalog.at(), Version(5));
        let root = written(&catalog, &empty, &store).await;
        let restored = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)))
            .await
            .unwrap();
        for view in [&catalog, &restored] {
            assert_eq!(view.history_floor(&retained), Some(Version(2)));
            assert_eq!(view.history_floor(&other), Some(Version(0)));
        }
    }

    struct NeverReadsSketches;

    #[async_trait::async_trait]
    impl OutputSketches for NeverReadsSketches {
        async fn read(
            &self, _: &dyn rtdb_store::ObjectStore, _: &Arc<MemoryBudget>, _: &rtdb_columnar::object_keys::TableSlug, _: &publication::File,
        ) -> Result<Option<BTreeMap<String, Vec<u8>>>> {
            panic!("removing a file cannot read output sketches")
        }
    }

    #[tokio::test]
    async fn removal_checks_cold_tables_and_preserves_every_lifetime_on_refusal() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0)));
        let live_table = TableRef::new("public", "still_live");
        let live = Publication {
            table_oid: oid(&live_table),
            base: Lsn(1),
            inputs: vec![],
            tail: Some((Version(0), Version(1))),
            outputs: vec![output(200)],
            drop_markers_below: None,
            absorbs_erase: None, horizon: None,
        };
        let live = CatalogEvent::Publish(rtdb_format::PublishRecord::new(&live, vec![l0(200)]).unwrap());
        let mut catalog = empty
            .step(Version(2), &flush(0, 1, 100)).unwrap()
            .step(Version(3), &live).unwrap();
        catalog.retire_table(&table(), TableRetirement { at: Version(4), as_of: Timestamp(0) }).unwrap();
        catalog.root.at = Version(4);
        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0))).await.unwrap();
        assert!(!installed.is_resident(&table()));
        assert!(!installed.is_resident(&live_table));
        let retired = output(100).name;
        let visible = output(200).name;

        let names = CatalogEvent::Removed(vec![retired, visible]);
        let refused = installed.step_loaded(Version(5), &names, &NeverReadsSketches).await.unwrap().unwrap_err();
        assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(visible)));
        assert_eq!(installed.top_digest().unwrap(), root.digest);
        let prior = installed.load_resident(&table()).await.unwrap().unwrap();
        assert!(prior.cat.life_of(&retired).is_some());

        let names = CatalogEvent::Removed(vec![retired]);
        let removed = installed.step_loaded(Version(5), &names, &NeverReadsSketches).await.unwrap().unwrap();
        let current = removed.load_resident(&table()).await.unwrap().unwrap();
        assert!(current.cat.life_of(&retired).is_none());
        assert!(!removed.is_resident(&live_table));
        assert_eq!(removed.at(), Version(5));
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
        let publication = Publication { table_oid: oid(&TableRef::new("public", table)), base: Lsn(hi), inputs: vec![], tail: Some((Version(lo), Version(hi))),
            outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let file = publication::File { summary: custody.map(|custody| publication::Summary::default().with_custody(&custody)), ..l0(out) };
        CatalogEvent::Publish(rtdb_format::PublishRecord::new(&publication, vec![file]).unwrap())
    }

    #[tokio::test]
    async fn a_tables_custody_index_joins_its_live_files_and_survives_install() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let (docs, other, archive) = (TableRef::new("public", "docs"), TableRef::new("public", "other"), TableRef::new("public", "archive"));
        let catalog = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![docs.clone(), other.clone(), archive.clone()], at: Version(1) }).unwrap()
            .step(Version(2), &flush_indexed("docs", 0, 1, 100, Some(CustodyIndex::of([[5; 16]])))).unwrap()
            .step(Version(3), &flush_indexed("docs", 1, 2, 101, Some(CustodyIndex::of([[7; 16]])))).unwrap()
            .step(Version(4), &flush_indexed("other", 0, 3, 102, Some(CustodyIndex::none()))).unwrap()
            .step(Version(5), &flush_indexed("archive", 0, 4, 103, None)).unwrap();
        let holding = |catalog: &BoundedCatalog, group: [u8; 16]| catalog.custody_tables(&group).cloned().collect::<BTreeSet<_>>();
        assert_eq!(holding(&catalog, [5; 16]), BTreeSet::from([docs.clone(), archive.clone()]));
        assert_eq!(holding(&catalog, [7; 16]), BTreeSet::from([docs.clone(), archive.clone()]));
        assert_eq!(holding(&catalog, [6; 16]), BTreeSet::from([archive.clone()]), "a file whose summary records no index may hold any group");

        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(holding(&installed, [5; 16]), BTreeSet::from([docs.clone(), archive.clone()]), "the index is read from the top page alone");

        let compaction = Publication { table_oid: oid(&docs), base: Lsn(5), inputs: vec![output(100).name, output(101).name], tail: None,
            outputs: vec![output(104)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let file = publication::File { summary: Some(publication::Summary::default().with_custody(&CustodyIndex::of([[7; 16]]))), ..l0(104) };
        let rewritten = catalog.step(Version(6), &CatalogEvent::Publish(rtdb_format::PublishRecord::new(&compaction, vec![file]).unwrap())).unwrap();
        assert_eq!(holding(&rewritten, [5; 16]), BTreeSet::from([archive.clone()]), "a group no live file holds leaves its table's index");
        assert_eq!(holding(&rewritten, [7; 16]), BTreeSet::from([docs, archive]));
    }

    /// A rewrite, planned at `base` with filter set `filtered`, of `input` in `table` into `out`, whose summary records
    /// `custody`.
    fn rewrite_indexed(table: &str, base: u64, input: u64, out: u64, custody: Option<CustodyIndex>, filtered: &[CustodyGroup]) -> CatalogEvent {
        let publication = Publication { table_oid: oid(&TableRef::new("public", table)), base: Lsn(base), inputs: vec![output(input).name],
            tail: None, outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let file = publication::File { summary: custody.map(|custody| publication::Summary::default().with_custody(&custody)), ..l0(out) };
        let record = rtdb_format::PublishRecord::new(&publication, vec![file]).unwrap();
        CatalogEvent::Publish(record.filtering(&filtered.iter().copied().collect()).unwrap())
    }

    /// `catalog` with each of `groups` revoked in turn, the first at position `from`, under fold metadata that created
    /// them all at position 1.
    fn revoking(catalog: BoundedCatalog, groups: &[CustodyGroup], from: u64) -> BoundedCatalog {
        use crate::meta::FoldMetaEffect;
        let cut = |position, time| rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], position), system_time: rtdb_value::timestamp::Timestamp(time) };
        let mut meta = FoldMeta::new([1; 16]).advance(cut(1, 10)).unwrap();
        for group in groups { meta = meta.apply(FoldMetaEffect::CreateCustodyGroup { group: *group }).unwrap(); }
        let mut catalog = catalog;
        for (at, group) in (from..).zip(groups) {
            meta = meta.advance(cut(at, 10 * at as i64)).unwrap().apply(FoldMetaEffect::RevokeCustodyGroup { group: *group }).unwrap();
            let revoke = crate::pages::Revocation::of(&meta, *group, Version(at)).unwrap().expect("the fold records the revocation here");
            catalog = catalog.step(Version(at), &revoke).unwrap();
        }
        catalog
    }

    #[tokio::test]
    async fn a_revocation_taints_only_the_files_that_may_hold_its_group_and_only_a_backed_masking_rewrite_clears_them() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let (docs, other, archive) = (TableRef::new("public", "docs"), TableRef::new("public", "other"), TableRef::new("public", "archive"));
        let flushed = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![docs.clone(), other.clone(), archive.clone()], at: Version(1) }).unwrap()
            .step(Version(2), &flush_indexed("docs", 0, 1, 100, Some(CustodyIndex::of([[5; 16]])))).unwrap()
            .step(Version(3), &flush_indexed("docs", 1, 2, 101, Some(CustodyIndex::of([[7; 16]])))).unwrap()
            .step(Version(4), &flush_indexed("other", 0, 3, 102, Some(CustodyIndex::none()))).unwrap()
            .step(Version(5), &flush_indexed("archive", 0, 4, 103, None)).unwrap();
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
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(flags(&installed, &archive).await, [true], "the revocation is read back from the top page");

        let refused = |event: &CatalogEvent| match revoked.step(Version(8), event) {
            Err(CatalogRefusal(decision)) => decision,
            Ok(_) => panic!("the rewrite was applied"),
        };
        let tainted = |input| Decision::TaintedInput { name: output(input).name, erase: Version(7) };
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

        let rewritten = revoked.step(Version(8), &rewrite_indexed("docs", 7, 100, 104, Some(CustodyIndex::none()), &[])).unwrap()
            .step(Version(9), &rewrite_indexed("archive", 7, 103, 105, Some(CustodyIndex::any_excluding([group].into())), &[group])).unwrap();
        assert_eq!(flags(&rewritten, &docs).await, [false, false]);
        assert_eq!(flags(&rewritten, &archive).await, [false], "a wide rewrite whose plan filtered the group clears it");
        assert!(rewritten.tables.table_cat(&docs, &rewritten.store, &rewritten.cache).unwrap().revocations.is_empty(), "a revocation that taints no live file is dropped");
    }

    #[tokio::test]
    async fn a_revocation_past_a_full_filter_set_stays_tainted_on_the_output_until_a_later_rewrite_filters_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let archive = TableRef::new("public", "archive");
        let flushed = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![archive.clone()], at: Version(1) }).unwrap()
            .step(Version(2), &flush_indexed("archive", 0, 1, 103, None)).unwrap();
        let bound = rtdb_format::CUSTODY_INDEX_GROUPS;
        let groups: Vec<CustodyGroup> = (1..=(bound as u8 + 1)).map(|group| [group; 16]).collect();
        let revoked = revoking(flushed, &groups, 7);
        let base = 7 + bound as u64;
        let (oldest, newest) = (groups[0], &groups[1..]);
        let wide = rewrite_indexed("archive", base, 103, 105, Some(CustodyIndex::any_excluding(newest.iter().copied().collect())), newest);
        assert_eq!(newest.len(), bound, "the plan's filter set is full");
        let rewritten = revoked.step(Version(base + 1), &wide).unwrap();
        let tries = rewritten.tries(&archive).await.unwrap();
        assert_eq!(tries.revoked(), [true], "the output carries the taint of the revocation its full filter set left out");
        assert_eq!(tries.revocations().iter().map(|revocation| *revocation.group()).collect::<Vec<_>>(), [oldest],
            "the revocations the output excludes are cleared");
        let narrow = rewrite_indexed("archive", base + 1, 105, 106, Some(CustodyIndex::any_excluding([oldest].into())), &[oldest]);
        let cleared = rewritten.step(Version(base + 2), &narrow).unwrap();
        assert_eq!(cleared.tries(&archive).await.unwrap().revoked(), [false]);
        assert!(cleared.tables.table_cat(&archive, &cleared.store, &cleared.cache).unwrap().revocations.is_empty());
        let unfull = rewrite_indexed("archive", base, 103, 105, Some(CustodyIndex::any_excluding(newest[1..].iter().copied().collect())), &newest[1..]);
        assert_eq!(revoked.step(Version(base + 1), &unfull).err(), Some(CatalogRefusal(Decision::TaintedInput { name: output(103).name, erase: Version(7) })),
            "a filter set below the bound carries nothing");
    }

    #[tokio::test]
    async fn an_installed_root_restores_the_catalog_and_a_delta_rewrites_only_changed_pages() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), Arc::clone(&cache));
        let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.top_digest().unwrap(), first.top_digest().unwrap(), "PR-1: the image round-trips");
        assert_eq!(installed.l0_count(&table()), 1);
        let CatalogEvent::Publish(next) = flush(1, 2, 101) else { unreachable!() };
        assert_eq!(installed.decide(Version(3), &next), Decision::NotResident(table()));
        assert!(installed.resident_tries(&table()).is_none(), "an installed table's leaves are read only on demand");
        let tries = installed.tries(&table()).await.unwrap();
        assert_eq!(tries.files().len(), 1);
        assert_eq!(tries.descriptors()[0].as_ref(), &l0(100), "a leaf page keeps the descriptor a file was published with");

        let second = installed.step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
            .step(Version(4), &flush(1, 3, 101)).unwrap();
        let delta = second.write_delta(&installed, Lsn(4)).unwrap();
        assert_eq!(delta.pages.len(), 3, "one changed leaf, its table page and the top page");
        assert!(second.image_complete(Version(4)));
        assert!(!second.step(Version(5), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(5) }).unwrap().image_complete(Version(5)));
    }

    #[tokio::test]
    async fn a_fork_child_writes_only_the_pages_changed_since_the_fork_under_its_own_database_id() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let other = TableRef::new("public", "other");
        let parent = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table(), other.clone()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&parent, &empty, &store).await;

        let child = DatabaseId([4; 32]);
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let forked = installed.reincarnate(child, Version(2));
        installed.tries(&table()).await.unwrap();
        let unchanged = forked.write_delta(&forked, Lsn(2)).unwrap();
        assert_eq!(unchanged.pages.iter().map(|(name, _)| *name).collect::<Vec<_>>(), [root_name(child, Lsn(2))],
            "an untouched fork writes only its top page");

        let loaded = BoundedCatalog { cache: Arc::clone(&installed.cache), ..forked.clone() };
        let next = loaded.step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
            .step(Version(4), &flush(1, 3, 101)).unwrap();
        let delta = next.write_delta(&forked, Lsn(4)).unwrap();
        assert_eq!(delta.pages.len(), 3, "the changed leaf, its table page and the top page");
        assert!(delta.pages.iter().all(|(name, _)| name.database_id == child), "the child names every page it writes");
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }

        let reopened = BoundedCatalog::install(delta.root().unwrap(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(reopened.database_id(), child);
        assert_eq!(reopened.top_digest().unwrap(), next.top_digest().unwrap());
        let tries = reopened.tries(&table()).await.unwrap();
        let capped_at: BTreeMap<_, _> = tries.files().iter().map(|file| file.object.name.seq).zip(tries.capped_at().iter().copied()).collect();
        assert_eq!(capped_at, BTreeMap::from([(100, Version(100)), (101, Version(4))]),
            "the parent's file is judged by its data-through, and the one the child admitted by its admission, whatever its name");
        assert!(reopened.tries(&other).await.unwrap().files().is_empty(), "an untouched table reads the parent's page");
        let reached = read::reachable_pages(delta.root().unwrap(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0)));
        let reached: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(reached).await.unwrap();
        let parent: String = database_id().0.iter().map(|byte| format!("{byte:02x}")).collect();
        assert!(reached.iter().any(|key| key.as_str().starts_with(&format!("catalog/{parent}/"))), "the child still reaches the parent's pages");
    }

    #[tokio::test]
    async fn reachable_pages_name_every_page_of_a_root_and_none_of_a_superseded_top() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let first_delta = first.write_delta(&empty, Lsn(first.at().0)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reach = |root, cache| read::reachable_pages(root, store.clone(), rtdb_testkit::keys::object_name_key(), cache).try_collect::<std::collections::BTreeSet<_>>();
        let pages: std::collections::BTreeSet<_> = first_delta.objects().unwrap().into_iter().map(|(key, _)| key).collect();
        assert_eq!(reach(root, PageCache::new(MemoryBudget::new(0))).await.unwrap(), pages, "a fresh walk reads table pages from the store");

        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let installed = BoundedCatalog { cache: Arc::clone(&cache), ..installed };
        installed.tries(&table()).await.unwrap();
        let second = installed.step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
            .step(Version(4), &flush(1, 3, 101)).unwrap();
        let next = written(&second, &installed, &store).await;
        let reached = reach(next, cache).await.unwrap();
        assert!(reached.contains(&root_key(&next, &rtdb_testkit::keys::object_name_key()).unwrap()) && !reached.contains(&root_key(&root, &rtdb_testkit::keys::object_name_key()).unwrap()), "a superseded top page is not reached");
        for key in &reached { assert!(store.read_object(key, ObjectRead::Whole).await.is_ok(), "every reached page is stored"); }
    }

    #[tokio::test]
    async fn one_top_page_is_named_apart_under_two_lineages_and_reached_only_under_its_own() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (one, two) = (ObjectNameKey::derive(&[1; 32]).unwrap(), ObjectNameKey::derive(&[2; 32]).unwrap());
        let empty = |names| BoundedCatalog::empty(database_id(), registry(), store.clone(), names, PageCache::new(MemoryBudget::new(1 << 20)));
        let delta = |names: &ObjectNameKey| {
            let empty = empty(names.clone());
            let flushed = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
                .step(Version(2), &flush(0, 1, 100)).unwrap();
            flushed.write_delta(&empty, Lsn(flushed.at().0)).unwrap()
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
        let reached: Vec<_> = read::reachable_pages(root, store.clone(), one.clone(), PageCache::new(MemoryBudget::new(0)))
            .try_collect().await.unwrap();
        assert_eq!(reached.into_iter().collect::<BTreeSet<_>>(), first_keys.into_iter().collect(), "its own lineage reaches every page");
        BoundedCatalog::install(root, store.clone(), one, PageCache::new(MemoryBudget::new(0))).await.unwrap();
        assert!(BoundedCatalog::install(root, store.clone(), two, PageCache::new(MemoryBudget::new(0))).await.is_err(),
            "another lineage's key names no stored top page");
    }

    #[tokio::test]
    async fn a_compaction_root_retires_its_inputs_and_the_pages_it_rewrote_and_adds_its_output() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), Arc::clone(&cache));
        let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap()
            .step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
            .step(Version(4), &flush(1, 3, 101)).unwrap();
        let first_root = written(&first, &empty, &store).await;
        let compaction = Publication { table_oid: oid(&table()), base: Lsn(4), inputs: vec![output(100).name, output(101).name], tail: None,
            outputs: vec![output(102)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let second = first.step(Version(5), &CatalogEvent::Publish(rtdb_format::PublishRecord::new(&compaction, vec![l0(102)]).unwrap())).unwrap();
        let second_root = written(&second, &first, &store).await;

        let changes = first.changes_to(&second).await.unwrap();
        assert_eq!(changes.retired_objects, [output(100).name, output(101).name].into());
        assert_eq!(changes.added_objects, [output(102).name].into());
        let reach = |root| read::reachable_pages(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0)))
            .try_collect::<BTreeSet<_>>();
        let (before, after) = (reach(first_root).await.unwrap(), reach(second_root).await.unwrap());
        let tops = [root_key(&first_root, &rtdb_testkit::keys::object_name_key()).unwrap(), root_key(&second_root, &rtdb_testkit::keys::object_name_key()).unwrap()];
        let expected_retired: BTreeSet<_> = before.difference(&after).filter(|key| !tops.contains(key)).cloned().collect();
        let expected_added: BTreeSet<_> = after.difference(&before).filter(|key| !tops.contains(key)).cloned().collect();
        assert_eq!(changes.retired_pages, expected_retired, "exactly the pages the first root reaches and the second does not");
        assert_eq!(changes.added_pages, expected_added);
        assert_eq!(second.changes_to(&second).await.unwrap(), CatalogChanges::default(), "an unchanged image retires nothing");
    }

    #[test]
    fn removed_refuses_a_live_name_and_leaves_the_catalog_unchanged() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)))
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let refused = catalog.step(Version(3), &CatalogEvent::Removed(vec![output(100).name])).unwrap_err();
        assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(output(100).name)));
    }

    #[test]
    fn a_schema_page_that_places_no_table_keeps_its_bytes() {
        let page = SchemaPage { tables: Vec::new(), names: vec![1, 2, 3], next_oid: 9, definitions: Vec::new(), index_declarations: Vec::new(), placements: Vec::new() };
        assert_eq!(encode_schema(&page).unwrap(), encode(&page).unwrap());
        assert!(decode_schema(&encode(&page).unwrap()).unwrap().placements.is_empty());
        let class = rtdb_value::id::PlacementClass::Group { name: "accounts".into(), column: "customer".into() };
        let placed = SchemaPage { placements: vec![(oid(&table()), class.clone())], ..page };
        let bytes = encode_schema(&placed).unwrap();
        assert!(bytes.starts_with(&encode(&placed).unwrap()), "the placements follow the page");
        assert_eq!(decode_schema(&bytes).unwrap().placements, vec![(oid(&table()), class)]);
        let mut trailing = bytes.to_vec();
        trailing.push(0);
        assert!(decode_schema(&trailing).is_err(), "nothing follows the placements");
    }

    #[tokio::test]
    async fn a_reopened_catalog_keeps_each_table_s_placement_class() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() };
        let placed = registry().with_placement(&table(), &class).unwrap();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), Arc::clone(&cache));
        let first = empty.with_allocations_of(&placed).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), cache).await.unwrap();
        assert_eq!(reopened.table_catalog().placement(&table()), &class);
        assert!(reopened.table_catalog().placement(&TableRef::new("public", "other")).is_home());
    }

    #[tokio::test]
    async fn a_reopened_catalog_keeps_each_tables_index_declarations() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let declaration = rtdb_format::derived::IndexDeclaration {
            table: table(),
            name: "body_search".into(),
            kind: rtdb_format::derived::KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            generation: 7,
            spec: b"{\"analyzer\":\"simple\",\"history\":false}".to_vec(),
        };
        let declared = registry().with_index_declaration(declaration.clone()).unwrap();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), Arc::clone(&cache));
        let first = empty.with_allocations_of(&declared).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), cache).await.unwrap();
        assert_eq!(reopened.table_catalog().index_declaration(&table(), "body_search"), Some(&declaration));
    }

    #[tokio::test]
    async fn a_catalog_of_one_shard_writes_a_top_page_that_ends_after_its_positional_fields() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap().with_frontier(Version(2), Lsn(2));
        assert_eq!(first.fold().frontier, None, "a root covering the version of its position records no frontier");
        assert_eq!(first.fold().frontier(Lsn(2)), Version(2));
        let sealed = first.with_sealed_sketches(store.as_ref()).await.unwrap();
        let delta = sealed.write_delta(&empty, Lsn(2)).unwrap();
        let (_, top) = delta.pages.last().unwrap();
        let decoded = decode_top(top).unwrap();
        assert!(decoded.tail.is_empty());
        assert_eq!(&encode(&decoded).unwrap(), top, "nothing follows the positional fields");
        let mut trailing = top.to_vec();
        trailing.extend(bincode::serialize(&TopTail::default()).unwrap());
        assert!(decode_top(&trailing).is_err(), "an empty tail is not canonical");
        let database = uuid::Uuid::from_u128(7);
        assert_eq!(catalog_id(database, ShardId::HOME), super::database_id(database), "home names its pages as before shards");
        assert_ne!(catalog_id(database, ShardId(1)), super::database_id(database));
    }

    #[test]
    fn catalog_root_refuses_the_page_format_without_restore_predecessor_marker() {
        refuses_retired_page_format(21);
    }

    #[test]
    fn catalog_root_refuses_the_page_format_without_census_moments() {
        refuses_retired_page_format(20);
    }

    #[test]
    fn catalog_root_refuses_the_page_format_before_filtered_birth_census() {
        refuses_retired_page_format(13);
    }

    #[test]
    fn catalog_root_refuses_the_page_format_before_writer_census() {
        refuses_retired_page_format(14);
    }

    #[test]
    fn catalog_root_refuses_the_page_format_without_census_erase_ordinals() {
        refuses_retired_page_format(18);
    }

    #[test]
    fn catalog_root_refuses_the_page_format_without_lineage_mask_tracking() {
        refuses_retired_page_format(19);
    }

    #[test]
    fn catalog_root_refuses_the_page_format_with_inline_census_rows() {
        refuses_retired_page_format(16);
    }

    #[test]
    fn catalog_root_refuses_the_page_format_before_census_register_edits() {
        refuses_retired_page_format(15);
    }

    #[test]
    fn catalog_root_refuses_the_page_format_before_census_register_history() {
        refuses_retired_page_format(17);
    }

    fn refuses_retired_page_format(format: u32) {
        let empty = BoundedCatalog::empty(
            database_id(), registry(), Arc::new(MemoryStore::default()),
            rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let delta = empty.write_delta(&empty, Lsn(0)).unwrap();
        let (_, top) = delta.pages.last().unwrap();
        let mut retired = decode_top(top).unwrap();
        retired.format = format;
        assert!(decode_top(&encode_top(&retired).unwrap()).is_err());
    }

    #[tokio::test]
    async fn a_merge_re_admits_the_giver_s_files_as_this_catalog_s_own() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_testkit::keys::object_name_key();
        let giver = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), registry(), store.clone(), names.clone(), Arc::clone(&cache))
            .step(Version(3), &flush(0, 1, 100)).unwrap();
        assert_eq!(giver.tries(&table()).await.unwrap().admitted(), &[Version(3)]);
        let home = BoundedCatalog::empty(database_id(), registry(), store.clone(), names, cache);
        let merged = home.readmit(Version(5), &table(), &giver).unwrap();
        assert_eq!(merged.at(), Version(5));
        assert_eq!(merged.tries(&table()).await.unwrap().admitted(), &[Version(5)], "the giver's file is admitted here at the merge");
        assert_eq!(merged.readmit(Version(6), &table(), &giver).unwrap_err(), CatalogRefusal(Decision::AlreadyApplied));
    }

    #[tokio::test]
    async fn the_root_of_roots_lists_each_shard_s_root_and_reaches_its_pages() {
        use futures::TryStreamExt as _;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_testkit::keys::object_name_key();
        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
        let shard_empty = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let shard = shard_empty.step(Version(3), &flush(0, 1, 100)).unwrap()
            .with_places(Some(places.clone())).unwrap().with_frontier(Version(40), Lsn(3));
        let shard_root = written(&shard, &shard_empty, &store).await;
        let reopened = BoundedCatalog::install(shard_root, store.clone(), names.clone(), Arc::clone(&cache)).await.unwrap();
        assert_eq!(reopened.places(), Some(places.as_slice()));
        assert_eq!(reopened.fold().frontier(Lsn(3)), Version(40));
        assert!(reopened.shard_roots().is_empty());

        let entry = ShardRoot { shard: ShardId(1), places, root: shard_root, frontier: Version(40), through: Lsn(3) };
        let home_empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let home = home_empty.step(Version(2), &flush(0, 1, 101)).unwrap().with_shard_roots(vec![entry.clone()]).unwrap();
        let home_root = written(&home, &home_empty, &store).await;
        let installed = BoundedCatalog::install(home_root, store.clone(), names.clone(), Arc::clone(&cache)).await.unwrap();
        assert_eq!(installed.shard_roots(), std::slice::from_ref(&entry));
        assert_eq!(installed.places(), None);
        assert_eq!(installed.fold().frontier, None);
        assert_eq!(installed.shard_roots_at(Version(40)).collect::<Vec<_>>(), vec![(ShardId(1), Some(&entry))]);
        assert_eq!(installed.shard_roots_at(Version(39)).collect::<Vec<_>>(), vec![(ShardId(1), None)],
            "a shard root covering a version above the read does not serve it");

        let reach = |root| read::reachable_pages(root, store.clone(), names.clone(), PageCache::new(MemoryBudget::new(0)))
            .try_collect::<std::collections::BTreeSet<_>>();
        let (home_pages, shard_pages) = (reach(home_root).await.unwrap(), reach(shard_root).await.unwrap());
        assert!(shard_pages.is_subset(&home_pages), "a root of roots reaches every page of each shard root it lists");
        assert!(home_pages.contains(&root_key(&shard_root, &names).unwrap()));
        let delta = home.with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(&home_empty, Lsn(2)).unwrap();
        assert!(delta.life_edges().unwrap()[&home_root.name].iter().any(|edge| edge.name == Name::Obj(shard_root.name)));

        assert!(home.with_shard_roots(vec![entry.clone(), entry.clone()]).is_err(), "one root per shard");
        assert!(home.with_shard_roots(vec![ShardRoot { shard: ShardId::HOME, ..entry.clone() }]).is_err());
        assert!(home.with_shard_roots(vec![ShardRoot { through: Lsn(4), ..entry }]).is_err());
        assert!(shard.with_places(Some(Vec::new())).is_err());
    }

    #[tokio::test]
    async fn fold_metadata_reopens_a_catalog_without_a_read_floor() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = PageCache::new(MemoryBudget::new(0));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), Arc::clone(&cache));
        let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), cache).await.unwrap();

        assert_eq!(reopened.fold().readable_from, None);
        assert_eq!(reopened.fold().read_floor(), Timestamp::MIN);
        assert_eq!(reopened.top_digest().unwrap(), root.digest);
        assert_eq!(reopened.tries(&table()).await.unwrap().files(), &[rtdb_format::file_meta(&l0(100)).unwrap()]);
    }

    #[tokio::test]
    async fn a_census_update_rewrites_only_its_continuation_path() -> Result<()> {
        use crate::census::RowSize;
        use rtdb_value::{id::Iid, time::Interval};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let keys = rtdb_testkit::keys::object_name_key();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
        let mut meta = FoldMeta::new([1; 16]);
        let at = Timestamp(1);
        let valid = Interval::new(at, Timestamp::MAX)?;
        let size = RowSize { key_bytes: 8, value_bytes: 13, index_bytes: 0 };
        let row_id = |n: u32| {
            let mut iid = [0; 16];
            iid[..4].copy_from_slice(&n.to_le_bytes());
            (Iid::MIN, Iid(iid))
        };
        meta.census_fold_mut().advance(at)?;
        for n in 0..4096 {
            meta.census_fold_mut().put(row_id(n), b"x", at, valid, size)?;
        }
        let first = empty.with_fold_meta(&meta)?;
        assert!(first.write_delta(&empty, Lsn(1))?.pages.len() > 256);
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, store.clone(), keys, cache).await?;
        let mut meta = reopened.fold_meta::<FoldMeta>()?.unwrap();
        assert_eq!(meta.census_aggregate().ungrouped().live_keys, 4096);

        meta.census_fold_mut().erase(row_id(4))?;
        let next = reopened.with_fold_meta(&meta)?;
        let delta = next.write_delta(&reopened, Lsn(2))?;
        assert!(delta.pages.len() < 32);
        assert_eq!(delta.life_edges()?.len(), delta.pages.len());
        let changes = reopened.changes_to(&next).await?;
        assert!(changes.retired_pages.len() < 32);
        assert_eq!(next.fold_meta::<FoldMeta>()?.unwrap().census_aggregate().ungrouped().live_keys, 4095);
        Ok(())
    }

    #[tokio::test]
    async fn census_snapshot_roundtrips_multi_page_folds_and_refuses_unknown_formats() -> Result<()> {
        use crate::census::{CensusFold, RowSize};
        use rtdb_format::census::CensusRegister;
        use rtdb_value::{id::Iid, time::Interval};

        let store = Arc::new(MemoryStore::default());
        let unit_store: Arc<dyn rtdb_unit_store::ObjectStore> = store.clone();
        let raw_store: Arc<dyn ObjectStore> = store;
        let keys = rtdb_testkit::keys::object_name_key();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let db = uuid::Uuid::from_u128(19);
        let catalog = BoundedCatalog::empty(super::database_id(db), registry(), raw_store.clone(), keys.clone(), cache);

        let mut census = CensusFold::empty(CensusRegister::ungrouped());
        let at = Timestamp(10);
        let valid = Interval::new(at, Timestamp::MAX)?;
        let size = RowSize { key_bytes: 9, value_bytes: 17, index_bytes: 0 };
        census.advance(at)?;
        for n in 0..200u32 {
            let mut iid = [0; 16];
            iid[..4].copy_from_slice(&n.to_le_bytes());
            census.put((Iid::MIN, Iid(iid)), b"k", at, valid, size)?;
        }
        let (digest, written) = write_census_snapshot(db, &census, &keys, &unit_store).await?;
        assert!(written.len() > 2);
        let loaded = catalog.read_census_snapshot(db, digest).await?;
        assert_eq!(loaded.time(), census.time());
        assert_eq!(loaded.aggregate(), census.aggregate());
        assert_eq!(loaded.rows(), census.rows());

        let root_key = ObjectKey::new(format!("catalog/{}/census-{}", hex(&super::database_id(db).0), hex(&keys.name(&digest))))?;
        let mut wrong = raw_store.read_object(&root_key, rtdb_store::ObjectRead::Whole).await?.to_vec();
        wrong[4] = 2;
        let wrong_digest = sha256(&wrong);
        let wrong_key = ObjectKey::new(format!("catalog/{}/census-{}", hex(&super::database_id(db).0), hex(&keys.name(&wrong_digest))))?;
        raw_store.put(&wrong_key, Bytes::from(wrong)).await?;
        assert_eq!(catalog.read_census_snapshot(db, wrong_digest).await.unwrap_err().code, "rtdb.catalog/corrupt-page");
        Ok(())
    }

    #[tokio::test]
    async fn fold_metadata_and_sigma_cat_are_restored_by_install() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let meta = FoldMeta::new([1; 16]);
        let fold = FoldImage { intake_hw: 2, history_floor: 0, t_through: 5, external_intake: BTreeMap::from([("pg".into(), (4, 2))]),
            readable_from: Some(4), ..FoldImage::default() };
        let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap()
            .with_fold(fold).with_fold_meta(&meta).unwrap();
        assert!(first.root.fold_meta.pages.len() > 1, "metadata past the inline bound is a subtree of pages");
        assert_eq!(first.with_fold_meta(&meta).unwrap().write_delta(&first, Lsn(first.at().0)).unwrap().pages.len(), 1,
            "recording the same metadata again writes only the top page");
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let encode = |meta: &FoldMeta| { let mut bytes = Vec::new(); ciborium::into_writer(meta, &mut bytes).unwrap(); bytes };
        assert_eq!(encode(&installed.fold_meta::<FoldMeta>().unwrap().unwrap()), encode(&meta));
        assert_eq!(installed.fold(), first.fold());
        assert_eq!(installed.fold_digest().unwrap(), first.fold_digest().unwrap(), "replay to the same image reproduces sigma_cat");
        assert_ne!(first.fold_digest().unwrap(), first.top_digest().unwrap());
        let raised = first.with_fold(FoldImage { history_floor: 1, ..first.fold().clone() });
        assert_ne!(raised.fold_digest().unwrap(), first.fold_digest().unwrap());
    }

    #[tokio::test]
    async fn admitted_schemas_are_restored_by_install_and_covered_by_sigma_cat() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let bare = FoldMeta::new([1; 16]);
        let inventory = crate::catalog::roots::host_inventory();
        let admission = bare.admitted_schemas().admissions(&inventory).unwrap().unwrap();
        let admitted = bare.admit_schemas(admission, &inventory).unwrap();
        let stepped = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        let without = stepped.with_fold_meta(&bare).unwrap();
        let with = stepped.with_fold_meta(&admitted).unwrap();
        assert_ne!(with.fold_digest().unwrap(), without.fold_digest().unwrap());

        let root = written(&with, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.fold_meta::<FoldMeta>().unwrap().unwrap().admitted_schemas(), admitted.admitted_schemas());
        assert_eq!(installed.fold_digest().unwrap(), with.fold_digest().unwrap());
    }

    #[tokio::test]
    async fn a_root_is_named_by_the_cut_its_publish_names() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let catalog = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        assert!(catalog.write_delta(&empty, Lsn(TOP_PAGE_SEQ)).is_err());
        let delta = catalog.write_delta(&empty, Lsn(1)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        let root = delta.root().unwrap();
        assert_eq!(root.name, root_name(database_id(), Lsn(1)), "the flush's cut names the root, below its own Publish");
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.at(), Version(2));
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
        use crate::meta::{BranchTable, FoldMetaEffect, IndexDefinition};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let secret = TableRef::new("public", "secret_table");
        let definition = BranchTable {
            indexes: BTreeMap::from([("secret_index".to_owned(), IndexDefinition {
                name: "secret_index".into(), column: "secret_column".into(), additional_columns: Vec::new(),
            })]),
            ..BranchTable::default()
        };
        let meta = FoldMeta::new([1; 16])
            .apply(FoldMetaEffect::Define { table: secret.clone(), definition: definition.clone() }).unwrap()
            .apply(FoldMetaEffect::Pin { name: "secret_pin".into(), time: Timestamp(0), expires: Timestamp(1_000), at: None, after: None }).unwrap();
        let catalog = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![secret.clone()], at: Version(1) }).unwrap()
            .with_fold_meta(&meta).unwrap();
        let delta = catalog.write_delta(&empty, Lsn(1)).unwrap();
        let schema = catalog.root.schema_page.page.expect("a catalog with a table names its schema page");

        let names = ["secret_table", "secret_index", "secret_column", "secret_pin"];
        for (name, bytes) in &delta.pages {
            if *name == schema.name { continue; }
            for needle in names { assert!(!holds(bytes, needle), "only the schema page holds {needle}"); }
        }
        let (_, schema_bytes) = delta.pages.iter().find(|(name, _)| *name == schema.name).expect("the delta writes the schema page");
        for needle in names { assert!(holds(schema_bytes, needle), "the schema page holds {needle}"); }

        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        let installed = BoundedCatalog::install(delta.root().unwrap(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.tables().collect::<Vec<_>>(), [&secret], "the top page's oid resolves to the table's name");
        assert_eq!(installed.table_catalog().entry(&secret), catalog.table_catalog().entry(&secret));
        let restored = installed.fold_meta::<FoldMeta>().unwrap().unwrap();
        assert_eq!(restored.definitions().definition(&secret, restored.head().basis), Some(&definition));
        assert_eq!(restored.pins().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["secret_pin"]);
        assert_eq!(installed.top_digest().unwrap(), catalog.top_digest().unwrap());
    }

    fn sketched(row_count: i64, hashes: &[i32]) -> TableMeta {
        let utf8 = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Utf8);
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
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let schema = sketched_into(&registry(), sketched(3, &[0x7eed_5eed]));
        let stats = schema.metadata(&table()).cloned();
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;

        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.table_catalog().metadata(&table()).cloned(), stats);
        let utf8 = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Utf8);
        assert_eq!(installed.table_catalog().contributed_type(&table(), "name"), utf8, "the planner's column type survives install");
        assert_eq!(installed.tries(&table()).await.unwrap().files().len(), 1);
        assert_eq!(installed.top_digest().unwrap(), root.digest);
    }

    #[tokio::test]
    async fn no_catalog_page_but_the_tables_sketch_page_holds_a_sketch() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let stats = sketched(3, &[0x7eed_5eed, -0x1234_5678]);
        let sketch = stats.hlls["name"].clone();
        let schema = sketched_into(&registry(), stats);
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap()
            .with_sealed_sketches(store.as_ref()).await.unwrap();
        let delta = catalog.write_delta(&empty, Lsn(2)).unwrap();
        let oid = catalog.table_catalog().entry(&table()).unwrap().oid;
        let holds_sketch = |bytes: &[u8]| bytes.windows(sketch.len()).any(|window| window == sketch.as_slice());
        for (name, bytes) in &delta.pages {
            assert!(!holds_sketch(bytes.as_ref()), "no page the root writes holds the sketch, page {name:?}");
        }
        let key = catalog.sketch_page_key(oid).unwrap().expect("a sketched table names its sketch page");
        assert!(holds_sketch(&store.read_object(&key, ObjectRead::Whole).await.unwrap()), "the sketch page holds it");
    }

    #[tokio::test]
    async fn a_reverse_birth_reference_can_find_files_after_its_sketch_is_collected() {
        use futures::TryStreamExt as _;

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let names = rtdb_testkit::keys::object_name_key();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let schema = sketched_into(&registry(), sketched(3, &[17]));
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap()
            .with_sealed_sketches(store.as_ref()).await.unwrap();
        let oid = catalog.table_catalog().entry(&table()).unwrap().oid;
        let sketch = catalog.sketch_page_key(oid).unwrap().unwrap();
        let root = written(&catalog, &empty, &store).await;
        let indexing = read::reachable_index_pages(root, store.clone(), names.clone(), Arc::clone(&cache))
            .try_collect::<BTreeSet<_>>().await.unwrap();
        let current = read::reachable_pages(root, store.clone(), names.clone(), Arc::clone(&cache))
            .try_collect::<BTreeSet<_>>().await.unwrap();
        assert_eq!(current.difference(&indexing).cloned().collect::<Vec<_>>(), vec![sketch.clone()]);

        store.delete(&sketch).await.unwrap();
        let files = BoundedCatalog::reachable_files(root, store, names, &cache).await.unwrap();
        assert_eq!(files, vec![Arc::new(l0(100))]);
    }

    #[test]
    fn a_change_of_statistics_alone_renames_the_stats_page_and_keeps_the_schema_page() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let first = sketched_into(&registry(), sketched(3, &[1]));
        let catalog = empty.with_table_catalog(Arc::new(first.clone()));
        let next = catalog.with_table_catalog(Arc::new(sketched_into(&first, sketched(2, &[2]))));
        assert_eq!(next.root.schema_page.page, catalog.root.schema_page.page, "the column types are unchanged");
        assert_ne!(next.root.stats_page.page, catalog.root.stats_page.page);
        let oid = next.table_catalog().entry(&table()).unwrap().oid;
        let Some(SketchImage::Unsealed { name, bytes: Some(_) }) = next.sketches.get(&oid) else { panic!("the change names a sketch page to store") };
        assert!(name.seq < next.root.stats_page.page.unwrap().name.seq, "the sketch page is named ahead of the stats page");
        assert_eq!(next.write_delta(&catalog, Lsn(0)).unwrap_err().code, "rtdb.catalog/sketch-unsealed",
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
        BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap()
    }

    #[tokio::test]
    async fn every_replica_takes_a_sketch_pages_digest_from_the_root_its_writer_stored_it_for() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
            .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
        base.tries(&table()).await.unwrap();
        let replica = punctured(&base);
        assert_eq!(replica.top_digest().unwrap(), base.top_digest().unwrap(), "the root commits to the punctured page by its digest alone");
        assert!(replica.sketches_unavailable());

        let change = |catalog: &BoundedCatalog| {
            let registry = sketched_into(catalog.table_catalog(), sketched(2, &[2]));
            catalog.with_table_catalog(Arc::new(registry)).step(Version(4), &flush(1, 3, 101)).unwrap()
        };
        let (writer, reader, follower) = (change(&base), change(&base), change(&replica));
        assert_eq!(follower.root.next_page, writer.root.next_page, "both name the table's next sketch page, whatever they read");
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
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
            .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
        let replica = punctured(&base);
        let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2]))));
        assert!(pending.sketches_pending());
        assert_eq!(pending.with_sealed_sketches(store.as_ref()).await.unwrap_err().code, "rtdb.catalog/sketch-unreadable");
        assert!(pending.top_digest().is_err(), "the root's digest is refused, never a digest of nothing");
        let cleared = pending.without_pending_sketches();
        assert_eq!(cleared.with_sealed_sketches(store.as_ref()).await.unwrap().top_digest().unwrap(), cleared.top_digest().unwrap());
    }

    /// A store that seals a unit as `put_unit` stores it: its stored bytes are the plaintext under a secret prefix that
    /// a puncture destroys, as a sealed unit's are under the key a puncture destroys.
    #[derive(Default)]
    struct Sealing { inner: MemoryStore, sealed: Mutex<HashMap<ObjectKey, [u8; 32]>>, punctured: Mutex<HashSet<ObjectKey>> }

    impl Sealing {
        fn puncture(&self, key: &ObjectKey) { self.punctured.lock().insert(key.clone()); }
    }

    #[async_trait::async_trait]
    impl rtdb_store::ObjectStore for Sealing {
        async fn head(&self, key: &ObjectKey) -> rtdb_blob::error::Result<rtdb_store::StoredObject> { self.inner.head(key).await }
        async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> rtdb_blob::error::Result<Bytes> {
            match read {
                ObjectRead::Whole | ObjectRead::Fresh => {
                    if self.punctured.lock().contains(key) { return Err(rtdb_blob::error::Error::KeyPunctured { key: key.to_string() }); }
                    let stored = self.inner.read_object(key, ObjectRead::Whole).await?;
                    Ok(if self.sealed.lock().contains_key(key) { stored.slice(32..) } else { stored })
                }
                ObjectRead::Expecting(sha256) => rtdb_store::read_expecting(self, key, sha256).await,
                ObjectRead::Sealed(expected) => {
                    if self.punctured.lock().contains(key) { return Err(rtdb_blob::error::Error::KeyPunctured { key: key.to_string() }); }
                    let stored = self.inner.read_object(key, ObjectRead::Whole).await?;
                    if sha256(&stored) != expected.sha256 { return Err(rtdb_blob::error::Error::CorruptUnit { key: key.to_string(), reason: "digest".into() }); }
                    Ok(stored.slice(32..))
                }
                ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
                ObjectRead::Range(range) => self.inner.read_object(key, ObjectRead::Range(range)).await,
            }
        }
        async fn get_tagged(&self, key: &ObjectKey) -> rtdb_blob::error::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
            self.inner.get_tagged(key).await
        }
        async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: rtdb_store::Condition) -> rtdb_blob::error::Result<rtdb_store::PutOutcome> { self.inner.put_if(key, bytes, precondition).await }
        async fn put_file(&self, key: &ObjectKey, file: &std::path::Path) -> rtdb_blob::error::Result<()> { self.inner.put_file(key, file).await }
        async fn list(&self, prefix: Option<&ObjectKey>) -> rtdb_blob::error::Result<Vec<rtdb_store::StoredObject>> { self.inner.list(prefix).await }
        async fn delete(&self, key: &ObjectKey) -> rtdb_blob::error::Result<()> { self.inner.delete(key).await }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Sealing {
        async fn put_unit(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: ObjectForm, bytes: Bytes) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
            let key = name.key();
            let secret = sha256(&[key.to_string().as_bytes(), b"secret"].concat());
            self.sealed.lock().insert(key.clone(), secret);
            let stored = Bytes::from([secret.as_slice(), &bytes].concat());
            let sha256 = sha256(&stored);
            self.inner.put(key, stored).await?;
            Ok(rtdb_unit_store::StoredUnit { sha256, length: bytes.len() as u64, sealed: None })
        }
        async fn put_unit_file(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: ObjectForm, source: &std::path::Path) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
            let path = source.to_path_buf();
            let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
                .await
                .map_err(|error| rtdb_blob::error::Error::Task(error.to_string()))??;
            self.put_file(name.key(), source).await?;
            Ok(rtdb_unit_store::StoredUnit { sha256, length, sealed: None })
        }
    }

    impl ReservedReads for Sealing {}

    #[tokio::test]
    async fn once_a_sketch_page_is_punctured_nothing_a_retained_root_holds_confirms_a_guessed_register() {
        let sealing = Arc::new(Sealing::default());
        let store: Arc<dyn ObjectStore> = Arc::clone(&sealing) as Arc<dyn ObjectStore>;
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let erased = sketched(3, &[0x7eed_5eed]);
        let guess = encode(&SketchPage { hlls: erased.hlls.clone() }).unwrap();
        let catalog = empty.with_table_catalog(Arc::new(sketched_into(&registry(), erased))).step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let install = || BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), Arc::clone(&cache));
        let base = install().await.unwrap();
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
            assert!(!confirms(&store.read_object(&object.key, ObjectRead::Whole).await.unwrap()), "{} confirms the guessed registers", object.key);
        }
        let reinstalled = install().await.unwrap();
        assert_eq!(reinstalled.top_digest().unwrap(), root.digest, "the root still installs to its digest");
        assert_eq!(reinstalled.table_catalog().metadata(&table()).unwrap().hlls, BTreeMap::new());
    }

    #[tokio::test]
    async fn install_verifies_each_sketch_page_it_fetches_concurrently_against_the_roots_digest() {
        let sealing = Arc::new(Sealing::default());
        let store: Arc<dyn ObjectStore> = Arc::clone(&sealing) as Arc<dyn ObjectStore>;
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let tables = ["docs", "other", "archive", "still_live", "later"].map(|name| TableRef::new("public", name));
        let mut schema = registry();
        for (n, table) in tables.iter().enumerate() {
            schema = schema.fold(&BTreeMap::from([(table.clone(), sketched(n as i64 + 1, &[n as i32 + 1, -(n as i32) - 7]))])).unwrap()
                .with_sketches_changed(table);
        }
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let install = |fetches: usize| BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(),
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
        let stored = sealing.inner.read_object(&tampered, ObjectRead::Whole).await.unwrap();
        let mut forged = stored.to_vec();
        *forged.last_mut().unwrap() ^= 1;
        sealing.inner.delete(&tampered).await.unwrap();
        sealing.inner.put(&tampered, Bytes::from(forged)).await.unwrap();
        assert!(install(3).await.is_err(), "a page whose stored bytes differ from the root's digest is refused, however it was fetched");
    }

    #[tokio::test]
    async fn a_renewed_oid_takes_its_tables_sketch_page_across_so_a_fresh_install_still_reads_the_sketches() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1, 2]))))
            .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
        let held = base.table_catalog().metadata(&table()).unwrap().hlls.clone();
        assert!(!held.is_empty());
        let before = base.sketch_page_key(oid(&table())).unwrap().expect("the sketched table names a sketch page");

        let renew = |catalog: &BoundedCatalog| {
            let renewed = catalog.table_catalog().with_renewed_oids([&table()]).unwrap();
            catalog.with_allocations_of(&renewed).unwrap().step(Version(3), &CatalogEvent::Advance).unwrap()
        };
        let (writer, follower) = (renew(&base), renew(&punctured(&base)));
        let renewed = writer.table_catalog().entry(&table()).unwrap().oid;
        assert_ne!(renewed, oid(&table()));
        assert_eq!(writer.table_catalog().metadata(&table()).unwrap().sketched, base.table_catalog().metadata(&table()).unwrap().sketched,
            "the renewal moves no sketch generation");
        assert_eq!(writer.sketch_page_key(renewed).unwrap(), Some(before.clone()), "the page goes across to the new oid unchanged");
        assert_eq!(writer.sketch_page_key(oid(&table())).unwrap(), None, "the old oid names no page");
        assert_eq!(follower.root.next_page, writer.root.next_page, "the replica names the pages its writer names");
        assert_eq!(follower.top_digest().unwrap(), writer.top_digest().unwrap(), "a replica that cannot read the page reaches its writer's root");

        let root = written(&writer, &base, &store).await;
        let fresh = installed(root, &store).await;
        assert_eq!(fresh.top_digest().unwrap(), root.digest);
        assert_eq!(fresh.table_catalog().entry(&table()).unwrap().oid, renewed);
        assert_eq!(fresh.table_catalog().metadata(&table()).unwrap().hlls, held, "a fresh install reads the sketches under the new oid");
    }

    #[tokio::test]
    async fn a_definition_ended_below_the_published_floor_is_pruned_alike_on_writer_and_follower() {
        use crate::table_catalog::{DefinitionEvent, DefinitionKey, DefinitionRow};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let key = |version| DefinitionKey { scope: "xt".into(), id: "body".into(), version };
        let row = DefinitionRow { relation: "search_indexes".into(), iid: rtdb_value::id::Iid([7; 16]) };
        let put = |version, at| DefinitionEvent::Put { key: key(version), row: row.clone(), at: Timestamp(at), onward: true };
        let staged = registry().with_definition_events(&[put(1, 10)]).unwrap().with_definition_events(&[put(2, 20)]).unwrap();
        let first = staged.definition_ordinal(&key(1)).unwrap();
        let held = empty.with_allocations_of(&staged).unwrap().step(Version(2), &CatalogEvent::Advance).unwrap();
        assert_eq!(held.table_catalog().definition_ordinal(&key(1)), Some(first), "no floor passes the end yet");

        let window = std::time::Duration::ZERO;
        let below = held.with_published(Timestamp(19), window, None);
        assert_eq!(below.table_catalog().definition_ordinal(&key(1)), Some(first), "a read at 19 still resolves the first version");
        let writer = held.with_published(Timestamp(20), window, None);
        let follower = held.clone().with_published(Timestamp(20), window, None);
        assert_eq!(writer.table_catalog().definition_ordinal(&key(1)), None, "the floor passed the version's end");
        assert_eq!(writer.table_catalog().definition_of(first), None);
        assert!(writer.table_catalog().definition_ordinal(&key(2)).is_some());
        assert_ne!(writer.root.schema_page.page, held.root.schema_page.page, "the pruned schema page is renamed");
        assert_eq!(follower.top_digest().unwrap(), writer.top_digest().unwrap(), "a follower folding the same publish folds the same image");

        let stale = follower.with_allocations_of(&staged).unwrap();
        assert_eq!(stale.top_digest().unwrap(), writer.top_digest().unwrap(),
            "a head's registry from before the floor does not bring the pruned version back");
        assert_eq!(follower.with_table_catalog(Arc::new(staged.clone())).table_catalog().definition_ordinal(&key(1)), None);

        let root = written(&writer.step(Version(3), &CatalogEvent::Advance).unwrap(), &empty, &store).await;
        let installed = installed(root, &store).await;
        assert_eq!(installed.table_catalog().definition_ordinal(&key(1)), None, "a fresh install holds no pruned version");
        let later = installed.with_allocations_of(&installed.table_catalog().with_definition_events(&[put(3, 30)]).unwrap()).unwrap();
        assert!(later.table_catalog().definition_ordinal(&key(3)).unwrap() > first, "no ordinal is given again");
    }

    #[test]
    fn a_clear_of_the_sketches_brings_a_replica_that_cannot_read_them_back_to_its_writers_image() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let mut writer = empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let name = match writer.sketches.get(&oid(&table())) { Some(SketchImage::Unsealed { name, .. }) => *name, other => panic!("{other:?}") };
        let bytes = encode(&SketchPage { hlls: writer.table_catalog().metadata(&table()).unwrap().hlls.clone() }).unwrap();
        writer.sketches.insert(oid(&table()), SketchImage::Held { page: PageRef { name, digest: [7; 32] }, bytes });
        let replica = punctured(&writer);
        let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2]))));
        let ahead = writer.with_table_catalog(Arc::new(sketched_into(writer.table_catalog(), sketched(1, &[2]))));
        let clear = |catalog: &BoundedCatalog| {
            catalog.with_table_catalog(Arc::new(catalog.table_catalog().with_sketches_dropped(&table(), Version(5), Timestamp(5))))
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
        let empty = BoundedCatalog::empty(database_id(), TableCatalog::default(), store.clone(), rtdb_testkit::keys::object_name_key(), Arc::clone(&cache));
        let other = TableRef::new("public", "other");
        let allocated = TableCatalog::default().with_entries_for([table(), other.clone()]).unwrap();
        let held = allocated.entry(&other).unwrap().oid;
        let renewed = allocated.with_renewed_oids([&other]).unwrap();
        let catalog = empty.with_allocations_of(&renewed).unwrap().step(Version(2), &flush_of(renewed.entry(&table()).unwrap().oid, 0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0))).await.unwrap();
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
        let empty = BoundedCatalog::empty(database_id(), TableCatalog::default(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(0)));
        assert_eq!(empty.step(Version(2), &flush(0, 1, 100)).unwrap_err(), CatalogRefusal(Decision::UnregisteredOid(oid(&table()))));
        assert_eq!(empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap_err(),
            CatalogRefusal(Decision::Unregistered(table())));
        let registered = empty.with_allocations_of(&registry()).unwrap();
        assert!(registered.step(Version(2), &flush(0, 1, 100)).is_ok(), "once the allocator gave it an oid, the table folds");
    }

    #[test]
    fn an_owned_table_install_would_refuse_is_never_registered() {
        let unsupported = TableRef::new("rtdb_owned_v1", "unsupported");
        assert!(TableCatalog::default().with_entries_for([unsupported]).is_err());
    }
}
