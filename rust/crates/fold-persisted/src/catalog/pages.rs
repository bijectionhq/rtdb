//! The paged Merkle catalog (3-storage-engine §2.7). A top page holds the fold image, the head's value-free register
//! snapshots (Pass B §3.4), the references of the schema and stats pages and, per table oid, the `TableCat` scalars and the reference of its table
//! page; a table page lists its leaf pages by IID partition prefix; a leaf page holds that prefix's `live` and `life`
//! entries. Every reference carries its page's digest, so `σ_cat` is the top page's digest.
//!
//! Names are values (a schemaless document's keys become column names), so the top, table and leaf pages hold none:
//! table, column and index names, column types, table definitions and pin names live only in the
//! schema page, a catalog page sealed like any other. So the head's register snapshots that carry names (lineage with
//! its kept forks' names, definitions, retention with its pins) are kept on the schema page, and the rest on the top
//! page; the census registers keep their declarations on the top page.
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

use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::{BTreeMap, BTreeSet, HashSet}, sync::Arc};

use bytes::Bytes;
use imbl::OrdMap;
use rtdb_fold_core::intake::Watermarks;
use crate::catalog::{PublishRecord, proto::publication};
use rtdb_blob::key::ObjectKey;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_format::trie::FileMeta;
use {
    rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, ordered::StructFields, id::TableRef, timestamp::Timestamp, coord::{Lsn, Version}},
    rtdb_keys::lineage::ObjectNameKey,
    rtdb_value::object::{ObjectName, ObjectRef}, rtdb_value::coord::SpaceId, rtdb_value::coord::Coord, rtdb_value::hash::Digest, rtdb_value::coord::Src,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::catalog::Decision;

use super::publish::{CatalogEvent, CatalogRefusal, Leaf, Life, LiveFile, MergeFence, OwnedCells, TableCat, TableRetirement};
use rtdb_value::cell::CellMask;
use rtdb_fold_core::publish_step::{accepts_erase_position, covers_cut};
use crate::catalog::{AnchorTable, SketchDrop, SketchGeneration, TableCatalog};

pub mod read;
mod root;
mod census_pages;
mod masks;
mod shards;
mod sketch_images;
mod tables;

pub use shards::{ShardRoot, exact_read_root, shard_catalog_id};

use read::{PageCache, PageStore};
use root::RootImage;
use shards::{TopTail, WirePlace, WireShardRoot};
use sketch_images::{SketchImages, SketchPage, TopSketch};
use masks::{MaskPage, MaskedTail};
use tables::{Scalars, TableBody, TableSlot, TopTable, TopTables};

pub const LEAF_PAGE_SEQ: u64 = 1 << 63;
pub const TOP_PAGE_SEQ: u64 = 3 << 62;
const PAGE_FORMAT: u32 = 27;
/// The format of a top page that holds an owned-cells mask or a merge (SHARD-v2 R60 P1 §5): every part follows its
/// positional fields, whatever it records, then the [`MaskedTail`]. A binary that predates it refuses the root.
const PAGE_FORMAT_MASKED: u32 = 28;

/// Whether a top page of `format` is one this binary reads.
fn known_format(format: u32) -> bool { matches!(format, PAGE_FORMAT | PAGE_FORMAT_MASKED) }

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

fn is_top(name: &ObjectName) -> bool { name.seq & TOP_PAGE_SEQ == TOP_PAGE_SEQ }

/// The object key a leaf, table or fold-metadata page is stored under; a top page's is [`root_key`].
pub fn page_key(name: &ObjectName) -> Result<ObjectKey> {
    if is_top(name) {
        return Err(Anomaly::from_code(crate::errors::TOP_PAGE_KEY, "A top page is stored under its digest"));
    }
    ObjectKey::new(format!("catalog/{}/{:016x}", hex(&name.space.bytes()), name.seq))
        .map_err(|error| Anomaly::from_code(crate::errors::PAGE_KEY, error.to_string()))
}

/// The object key the top page `root` names is stored under, in the lineage `names` keys.
pub fn root_key(root: &ObjectRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if !is_top(&root.name) {
        return Err(Anomaly::from_code(crate::errors::ROOT_NAME, "A catalog root is named in the top-page subspace"));
    }
    ObjectKey::new(format!("catalog/{}/{:016x}-{}", hex(&root.name.space.bytes()), root.name.seq, hex(&names.name(&root.digest))))
        .map_err(|error| Anomaly::from_code(crate::errors::PAGE_KEY, error.to_string()))
}

fn stored_key(page: PageRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if is_top(&page.name) { root_key(&ObjectRef { name: page.name, digest: page.digest }, names) } else { page_key(&page.name) }
}

/// The name of the top page an `RootPublish` with `through` names: the root's transaction id is its cut.
pub fn root_name(database_id: SpaceId, through: Lsn) -> ObjectName { ObjectName { space: database_id.into(), seq: TOP_PAGE_SEQ | through.0 } }

/// The database id a database's catalog pages are named under.
pub fn database_id(database: uuid::Uuid) -> SpaceId {
    rtdb_value::coord::SpaceId::catalog(database.into())
}

/// The id `shard`'s catalog pages and roots are named under in `database`: [`database_id`] for home, so a database of
/// one shard names every page as it always did, and [`shard_catalog_id`] of it for every other shard.
pub fn catalog_id(database: uuid::Uuid, shard: ShardId) -> SpaceId { shard_catalog_id(database_id(database), shard) }

/// The top page address and digest recorded for a database root.
pub fn root_ref(db_id: uuid::Uuid, through: u64, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(database_id(db_id), Lsn(through)), digest }
}

/// Persists `census` as content-addressed catalog pages under `database` and returns its root digest and object keys.
pub async fn write_census_snapshot(
    database: uuid::Uuid,
    census: &crate::census::CensusFold,
    names: &ObjectNameKey,
    store: &Arc<UnitStore>,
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

/// A table's page, its leaf pages and its mask pages.
fn table_pages(slot: Option<&TableSlot>, body: Option<&TableBody>) -> HashSet<PageRef> {
    slot.map(|slot| slot.page).into_iter()
        .chain(body.into_iter().flat_map(|body| body.leaves.values().chain(body.masks.values()).copied()))
        .collect()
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
    pub fn life_edges(&self) -> Result<BTreeMap<ObjectName, Vec<ObjectRef>>> {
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
        let meta_pages = match top.head {
            TopMeta::Inline(_) => Vec::new(),
            TopMeta::Paged(pages) => pages.into_iter().map(WireRef::into_ref).collect(),
        };
        let schema = top.schema.map(WireRef::into_ref);
        let stats = top.stats.map(WireRef::into_ref);
        let sketches: Vec<_> = top.sketches.into_iter().map(|sketch| sketch.page.into_ref()).collect();
        let census = top.census.map(WireRef::into_ref);
        let anchors = top.anchors.map(WireRef::into_ref);
        let root_children = tables.iter().chain(&meta_pages).chain(&census).chain(&schema).chain(&stats).chain(&anchors).chain(&sketches)
            .chain(&shard_roots).copied().map(PageRef::edge).collect();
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
        if let Some(page) = anchors && let Some(bytes) = delta_bytes(&pages, page)? {
            AnchorTable::decode(bytes)?;
            edges.insert(page.name, Vec::new());
        }
        for page in sketches {
            if delta_page::<SketchPage>(&pages, page)?.is_some() {
                edges.insert(page.name, Vec::new());
            }
        }
        for table in tables {
            let Some(bytes) = delta_bytes(&pages, table)? else { continue };
            let page = decode_table(bytes)?;
            let leaves: Vec<_> = page.leaves.into_iter().map(|(_, leaf)| leaf.into_ref()).collect();
            let masks: Vec<_> = page.masks.into_iter().map(|(_, mask)| mask.into_ref()).collect();
            edges.insert(table.name, leaves.iter().chain(&masks).copied().map(PageRef::edge).collect());
            for leaf in leaves {
                let Some(page): Option<LeafPage> = delta_page(&pages, leaf)? else { continue };
                edges.insert(leaf.name, page.life_edges()?);
            }
            for mask in masks {
                if delta_page::<MaskPage>(&pages, mask)?.is_some() {
                    edges.insert(mask.name, Vec::new());
                }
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
    /// This is the only place the floor is read, and [`FoldImage::fold_publish`] and [`FoldImage::fold_raise`] the only
    /// places it moves.
    /// It is a function of `RootPublish`, `HistoryWindow` and `HistoryFloorRaised` records alone, never of a clock or a
    /// replica's retained log, so writer, followers and roots agree on it. Compaction's drop test is to read it too.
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

    /// Folds a `HistoryFloorRaised` whose batch's system time is `time`: the floor rises to `time` and never falls, so
    /// from the record on no read below it is served, and the next root that publishes it lets collection go below it.
    /// The writer clamped the raise below every live pin before it logged it, so no pin is consulted here.
    pub fn fold_raise(&mut self, time: Timestamp) {
        self.readable_from = Some(self.readable_from.map_or(time.0, |previous| previous.max(time.0)));
    }

    /// The database log intake watermark at `(t_through, intake_hw)`.
    pub fn intake(&self) -> Watermarks {
        let coordinate = Coord { t: Timestamp(self.t_through), ord: self.intake_hw };
        Watermarks::from_checkpoint(BTreeMap::from([(Src::Source, coordinate)]))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct PageRef { name: ObjectName, digest: Digest }

impl PageRef {
    fn edge(self) -> ObjectRef {
        ObjectRef { name: self.name, digest: self.digest }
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
        &self, store: &UnitStore, reads: &Arc<rtdb_budget::memory::MemoryBudget>,
        slug: &rtdb_format::table_keys::TableSlug, descriptor: &publication::File,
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

/// A birth's composed catalog ([`BoundedCatalog::compose_birth`], SHARD-v2 R60 P1 §4).
#[derive(Clone, Debug)]
pub struct ComposedBirth {
    /// The child's catalog: home's image re-identified as the child's, every table composed, no shard root listed.
    pub catalog: BoundedCatalog,
    /// The highest data-through of every file composed, home's image's included: the child's `ForkCap.at` lies at or above it.
    pub cap_floor: Version,
}

/// One file read from a table's catalog, with its original identity and current descriptor.
#[derive(Debug)]
pub struct CatalogFile {
    pub meta: FileMeta,
    pub descriptor: Arc<publication::File>,
    /// The earliest row version in the file.
    pub first: Version,
    /// Admission in the reader's catalog, zero for inherited files.
    pub admitted: Version,
    /// The catalog version line used by the file's logical coordinates.
    pub source_catalog: SpaceId,
    /// The catalog whose log supplied the file's admission.
    pub producer: SpaceId,
    /// The coordinate an inherited cut compares with the file.
    pub capped_at: Version,
    /// The cells this catalog reads, or the whole file when no mask is required.
    pub serving_cells: Option<CellMask>,
    /// Whether this admission predates the table's latest erase.
    pub tainted: bool,
}

/// The live files of a table, each with its admission and read evidence.
#[derive(Debug)]
pub struct TableTries {
    table: TableRef,
    files: Vec<CatalogFile>,
    last_erase: Option<Version>,
}

impl TableTries {
    fn of(table: &TableRef, body: Option<&TableBody>, last_erase: Option<Version>, own: SpaceId) -> Self {
        let files = body.into_iter().flat_map(|body| body.cat.leaves.values()).flat_map(|leaf| {
            leaf.live.iter().map(move |(name, file)| {
                let life = &leaf.life[name];
                let admitted = life.admitted_in(own);
                CatalogFile {
                    meta: file.meta().clone(), descriptor: Arc::clone(file.descriptor()),
                    first: life.first, admitted, source_catalog: life.source_catalog, producer: life.producer,
                    capped_at: if life.producer == own { admitted } else { file.through() },
                    serving_cells: leaf.masks.get(name).and_then(|mask| mask.owned.clone()),
                    tainted: last_erase.is_some_and(|erase| admitted < erase),
                }
            })
        }).collect();
        Self { table: table.clone(), files, last_erase }
    }

    async fn follow(mut self, successors: &dyn super::Successors) -> Result<Self> {
        for file in &mut self.files {
            let descriptor = successors.follow(&file.descriptor).await?;
            descriptor.require_held_unit_evidence(&self.table)?;
            file.descriptor = descriptor;
        }
        Ok(self)
    }

    pub fn table(&self) -> &TableRef { &self.table }
    pub fn files(&self) -> &[CatalogFile] { &self.files }
    /// The table's latest erase, the witness a publication consuming a tainted file names.
    pub fn last_erase(&self) -> Option<Version> { self.last_erase }
}

impl BoundedCatalog {
    /// `names` keys the names of the top pages this catalog writes: its lineage's [`ObjectNameKey`].
    pub fn empty(database_id: SpaceId, schema: TableCatalog, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>) -> Self {
        // A seeded schema's page is named by the first step or fold metadata, so a delta from this image writes it.
        Self { store: PageStore { objects: store, names }, root: RootImage::empty(database_id), schema: Arc::new(schema),
            sketches: SketchImages::default(), tables: TopTables::default(), cache,
            successors: Arc::new(super::NoSuccessors), absorbed: None }
    }

    pub fn empty_fork_image(&self) -> Self {
        let mut empty = Self::empty(self.database_id(), self.schema.for_filtered_fork(), Arc::clone(&self.store.objects), self.store.names.clone(), Arc::clone(&self.cache));
        empty.root.version_line = self.root.version_line;
        empty
    }

    /// Seeds a fork's new table from the file built at its birth cut.
    pub fn with_fork_file(&self, table: &TableRef, file: publication::File, row_count: u32) -> Result<Self> {
        let mut next = self.with_table_catalog(Arc::new(self.schema.with_fork_row_count(table, i64::from(row_count))));
        file.require_held_unit_evidence(table)?;
        let file = LiveFile::new(file)?;
        let name = file.meta().object.name;
        let at = self.at();
        let life = Life { admitted: at, removed: None, first: Version(1), producer: self.database_id(), source_catalog: self.root.version_line };
        let leaf = Leaf { live: OrdMap::unit(name, file), life: OrdMap::unit(name, life), masks: OrdMap::new() };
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

    pub fn database_id(&self) -> SpaceId { self.root.database_id }
    /// The key of the lineage whose top pages this catalog names.
    pub fn names(&self) -> &ObjectNameKey { &self.store.names }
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
            return Err(Anomaly::from_code(crate::errors::SHARD_PLACES, "A shard's catalog owns some place"));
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
        let refuse = |message: &str| -> Result<Self> { Err(Anomaly::from_code(crate::errors::SHARD_ROOTS, message.to_owned())) };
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
    pub fn with_catalog_id(&self, database_id: SpaceId) -> Self {
        let mut next = self.clone();
        if next.root.database_id != database_id {
            next.tables.clear_pruning_frontiers();
            // The merges are the catalog's that folded their `Place` records; the masks are the files' own and carry over.
            next.root.merges = masks::MergeImage::default();
        }
        next.root.database_id = database_id;
        next
    }

    /// Excludes an owner-local table's files from a split receiver's copy of this catalog.
    pub(crate) fn without_split_table(&self, table: &TableRef) -> Self {
        let mut next = self.clone();
        next.tables.remove(table);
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
        let (table, cat) = match self.published_table(record)
            .and_then(|table| Ok((table, self.tables.table_cat(table, &self.store, &self.cache)?)))
        {
            Ok(found) => found,
            Err(refusal) => return refusal.0,
        };
        let decision = cat.decide(at, self.root.database_id, record, self.merge_fence(table));
        if decision == Decision::Applied && publication.horizon.is_some() && let Some(name) = cat.life().filter(|(name, life)| {
            covers_cut(life.admitted_in(self.root.database_id).0, life.removed.map(|removed| removed.0), publication.base.0)
                && !publication.inputs.contains(name)
        }).map(|(name, _)| *name).min() {
            return Decision::HorizonInputMissing(name);
        }
        decision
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
                let cat = self.tables.table_cat(table, &self.store, &self.cache)?
                    .publish(at, self.root.database_id, self.root.version_line, record, self.merge_fence(table))?;
                next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache);
                if let Some(horizon) = record.pruning_horizon() {
                    next.tables.edit_scalars(table, |scalars| Scalars {
                        pruned_through: Some(scalars.pruned_through.map_or(horizon, |previous| previous.max(horizon))),
                        ..scalars
                    });
                }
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
            .ok_or_else(|| Anomaly::from_code(crate::errors::ABSORBED_SKETCHES, "A published table has no registry entry"))?.slug;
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
            slot.body = Some(body);
            next.tables.put_table(table, TableCat { flushed, last_write, last_erase, floor, retired, ..cat }, &mut next.root, &next.store, &next.cache);
        }
        next.root.at = at;
        Ok(Ok(next))
    }

    /// The table a publication names by its oid, which the registry resolves; a publication carries no table name.
    pub fn published_table(&self, record: &PublishRecord) -> std::result::Result<&TableRef, CatalogRefusal> {
        let oid = record.publication().table_oid;
        let table = self.schema.table_of(oid).ok_or(CatalogRefusal(Decision::UnregisteredOid(oid)))?;
        for file in record.files() {
            if file.descriptor().require_held_unit_evidence(table).is_err() {
                return Err(CatalogRefusal(Decision::InvalidHeldEvidence(file.meta().object.name)));
            }
        }
        Ok(table)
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

mod codec;
mod compose;
use codec::*;

fn sha256(bytes: &[u8]) -> Digest { Sha256::digest(bytes).into() }

fn corrupt(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, message.to_string())
}

#[cfg(test)]
mod tests;
