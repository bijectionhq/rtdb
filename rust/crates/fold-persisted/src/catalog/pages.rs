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

/// The highest data-through of the live files of `listing` that its `share` reads any cell of: the cut each file's trie key
/// names, as a cap judges an inherited file ([`TableTries`]).
fn contributed_through(listing: &TableCat, share: &CellMask) -> Version {
    listing.live_files()
        .filter(|file| !super::publish::owned_cells(listing.owned_of(&file.meta().object.name), &super::publish::file_span(&file.meta().part))
            .intersect(share).is_empty())
        .map(LiveFile::through)
        .max()
        .unwrap_or(Version(0))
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
    /// The logical source catalog of each file, by object name.
    source_catalogs: BTreeMap<ObjectName, SpaceId>,
    /// The position a fork or restore cap judges each of `files` at, in the same order.
    capped_at: Vec<Version>,
    /// The cells each of `files` is read at, `None` for its whole span, in the same order (SHARD-v2 R60 P1 §5).
    owned: Vec<Option<CellMask>>,
    last_erase: Option<Version>,
}

impl TableTries {
    /// `own` is the database id of the catalog reading: a file another database id's catalog admitted is inherited, and a
    /// cap judges it by its data-through, the cut its trie key names, since the log position its `Publish` landed at lies
    /// above the parent root's cut, where the child's own positions also run. A file of its own is judged by its admission.
    fn of(table: &TableRef, body: Option<&TableBody>, last_erase: Option<Version>, own: SpaceId) -> Self {
        let live = || body.into_iter().flat_map(|body| body.cat.live_files());
        let life = |file: &LiveFile| body.and_then(|body| body.cat.life_of(&file.meta().object.name));
        let admitted = |file: &LiveFile| life(file).map_or(Version(0), |life| life.admitted_in(own));
        let capped_at = |file: &LiveFile| if life(file).is_some_and(|life| life.producer == own) { admitted(file) } else {
            file.through()
        };
        Self { table: table.clone(), files: live().map(|file| file.meta().clone()).collect(),
            descriptors: live().map(|file| Arc::clone(file.descriptor())).collect(),
            firsts: live().map(|file| life(file).map_or(Version(0), |life| life.first)).collect(),
            admitted: live().map(admitted).collect(),
            source_catalogs: live().filter_map(|file| Some((file.meta().object.name, life(file)?.source_catalog))).collect(),
            capped_at: live().map(capped_at).collect(),
            owned: live().map(|file| body.and_then(|body| body.cat.owned_of(&file.meta().object.name)?.owned.clone())).collect(),
            last_erase }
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
    /// The position each of [`TableTries::files`] was admitted at in this catalog's own log, in the same order: an
    /// inherited file's is 0, since it was live from that log's start.
    pub fn admitted(&self) -> &[Version] { &self.admitted }
    /// The database catalog whose logical version line the physical file uses.
    pub fn source_catalog(&self, file: ObjectName) -> Option<SpaceId> { self.source_catalogs.get(&file).copied() }
    /// The position a fork or restore cap judges each of [`TableTries::files`] at, in the same order: an inherited
    /// file's data-through, or the admission of one this catalog's database id admitted.
    pub fn capped_at(&self) -> &[Version] { &self.capped_at }
    /// The cells each of [`TableTries::files`] is read at, in the same order: `None` for a file read whole, as every file
    /// of a database never placed is; a masked file's rows outside its mask belong to no state of this catalog
    /// (SHARD-v2 R60 P1 §5).
    pub fn owned(&self) -> &[Option<CellMask>] { &self.owned }
    /// The cells the file `name` is read at, `None` for its whole span or for a file this view does not hold.
    pub fn owned_of(&self, name: &ObjectName) -> Option<CellMask> {
        self.files.iter().position(|file| file.object.name == *name).and_then(|index| self.owned[index].clone())
    }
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

    /// The fence the merges pending in this catalog put on `table`'s publications (SHARD-v2 R60 P1 §3, R1): none for a
    /// table placed at `Home`, which has no cells to move.
    fn merge_fence(&self, table: &TableRef) -> MergeFence<'_> {
        if self.schema.placement(table).is_home() { MergeFence::NONE } else { MergeFence::of(&self.root.merges.pending) }
    }

    /// This catalog with the merge whose `Place` at `place` moves `moved` into it pending (SHARD-v2 R60 P1 §3): folded at
    /// the `Place`, so every publication fenced by it is refused `MergePending` until the merge's `Adopted` composes it.
    /// Nothing where `moved` is empty, so a `Place` that moves no cell another shard owned leaves the bytes as they were.
    pub fn with_pending_merge(&self, place: Version, moved: CellMask) -> Self {
        if moved.is_empty() || self.root.merges.composed.contains_key(&place) { return self.clone(); }
        let mut next = self.clone();
        next.root.merges.pending.insert(place, moved);
        next
    }

    /// The merges pending in this catalog: each `Place`'s version and the cells it moves into it.
    pub fn pending_merges(&self) -> &BTreeMap<Version, CellMask> { &self.root.merges.pending }

    /// Whether the merge whose `Place` is at `place` was composed into this catalog, at its `Adopted`.
    pub fn merge_composed(&self, place: Version) -> bool { self.root.merges.composed.contains_key(&place) }

    /// The merges composed into this catalog: each `Place`'s version and the version of the `Adopted` that composed it.
    pub fn composed_merges(&self) -> &BTreeMap<Version, Version> { &self.root.merges.composed }

    /// A merge's composition at its `Adopted` (SHARD-v2 R60 P1 §3), folded at `at`, the `Adopted`'s version, for the merge
    /// pending at `place`, out of `giver`: the giver's root that the `Adopted` names. Every table of either catalog is
    /// composed ([`TableCat::compose_merge`]) under the cells the merge moves, none for a table placed at `Home`; the merge
    /// leaves the pending set and joins the composed one, in the same fold. A merge composed already changes nothing, so a
    /// replay folding an `Adopted` a root's image composed is the identity; a `place` pending nowhere is refused
    /// `MergeNotPending`. Every table must be resident in both catalogs, as [`BoundedCatalog::tries`] leaves it, and this
    /// catalog's registry holds each, since definitions are global records every shard applies.
    pub fn compose_merge(&self, at: Version, place: Version, giver: &BoundedCatalog) -> std::result::Result<Self, CatalogRefusal> {
        if self.merge_composed(place) { return Ok(self.clone()); }
        let moved = self.root.merges.pending.get(&place).cloned().ok_or(CatalogRefusal(Decision::MergeNotPending(place)))?;
        let mut next = self.clone();
        next.root.at = at;
        let tables: BTreeSet<TableRef> = self.tables.keys().chain(giver.tables.keys()).cloned().collect();
        next.require_registered(tables.iter())?;
        for table in &tables {
            if self.retirement(table).is_some() { continue; }
            let moved = if next.schema.placement(table).is_home() { CellMask::default() } else { moved.clone() };
            let given = match giver.tables.get(table) {
                Some(slot) if slot.scalars.retired.is_none() => Some(giver.tables.table_cat(table, &giver.store, &giver.cache)?),
                _ => None,
            };
            let own = self.tables.table_cat(table, &self.store, &self.cache)?;
            let cat = own.compose_merge(at, place, self.root.database_id, &moved, given.as_ref().map(|given| (given, giver.root.database_id)));
            if cat == own { continue; }
            next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache);
            next.tables.edit_scalars(table, |scalars| Scalars { pruned_through: None, ..scalars });
        }
        next.root.merges.pending.remove(&place);
        next.root.merges.composed.insert(place, at);
        Ok(next)
    }

    /// A birth's catalog (SHARD-v2 R60 P1 §4, `compose(Birth)`): a fork child or D′, born at one shard at `basis` under the
    /// database id `child`, from this catalog, home's image at the birth's one `u`, and `owners`, the root of every `P*`
    /// owner at `u` with its share, the cells it owns at `u`. Home's share is every cell no owner's share holds, and every
    /// table placed at `Home`. Each table is composed out of every listing that holds it ([`TableCat::compose_birth`]), so
    /// each file is read at the union of its listings' masks within their shares; no row is copied.
    ///
    /// The result is the child's image of home's ([`BoundedCatalog::reincarnate`]): it lists no shard root, owns every
    /// place, names no anchor table and folds no merge. Its masked files make it write the masked top page. Its fold image is
    /// home's at `u`, which the caller re-stamps for the child as it does a fork's. The answer's `cap_floor` is the highest
    /// data-through of every file composed, home's image's included: the child's `ForkCap.at` lies at or above it, so the
    /// cap judges every inherited file. Refused `BIRTH_COMPOSE` where an owner's share is empty or meets another's, or a
    /// table one of them holds is not in home's registry.
    pub async fn compose_birth(&self, child: SpaceId, basis: Version, owners: &[(&BoundedCatalog, CellMask)]) -> Result<ComposedBirth> {
        let refused = |message: String| Anomaly::from_code(crate::errors::BIRTH_COMPOSE, message);
        let mut placed = CellMask::default();
        for (_, share) in owners {
            if share.is_empty() || !placed.intersect(share).is_empty() {
                return Err(refused("A birth's owners each hold cells no other holds".to_owned()));
            }
            placed = placed.union(share);
        }
        let home_share = CellMask::all().minus(&placed);
        let mut next = self.reincarnate(child, basis).with_places(None)?.with_shard_roots(Vec::new())?;
        let tables: BTreeSet<TableRef> = self.tables.keys().chain(owners.iter().flat_map(|(owner, _)| owner.tables.keys())).cloned().collect();
        next.require_registered(tables.iter())
            .map_err(|CatalogRefusal(decision)| refused(format!("A birth composes a table home does not register: {decision:?}")))?;
        let mut cap_floor = Version(0);
        for table in &tables {
            if self.retirement(table).is_some() { continue; }
            let at_home = next.schema.placement(table).is_home();
            let mut listed = vec![(self.loaded_cat(table).await?, if at_home { CellMask::all() } else { home_share.clone() })];
            if !at_home {
                for (owner, share) in owners.iter().filter(|(owner, _)| owner.tables.get(table).is_some()) {
                    listed.push((owner.loaded_cat(table).await?, share.clone()));
                }
            }
            let listings: Vec<(&TableCat, &CellMask)> = listed.iter().map(|(cat, share)| (cat, share)).collect();
            for (listing, share) in &listings {
                cap_floor = cap_floor.max(contributed_through(listing, share));
            }
            let cat = TableCat::compose_birth(&listings, basis);
            if cat == listed[0].0 { continue; }
            next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache);
            next.tables.edit_scalars(table, |scalars| Scalars { pruned_through: None, ..scalars });
        }
        Ok(ComposedBirth { catalog: next, cap_floor })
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
    fn of(page: PageRef) -> Self { Self { database_id: page.name.space.bytes(), seq: page.name.seq, digest: page.digest } }
    fn into_ref(self) -> PageRef {
        PageRef { name: ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes(self.database_id), seq: self.seq }, digest: self.digest }
    }
}

#[derive(Serialize, Deserialize)]
struct TopPage {
    format: u32,
    database_id: Digest,
    version_line: Digest,
    at: u64,
    next_page: u64,
    fold: FoldImage,
    head: TopMeta,
    census: Option<WireRef>,
    schema: Option<WireRef>,
    stats: Option<WireRef>,
    /// Each sketch page by table oid, committed to by its digest alone.
    sketches: Vec<TopSketch>,
    tables: Vec<TopTable>,
    /// What follows the positional fields only where present; [`encode_top`] writes it and [`decode_top`] reads it.
    #[serde(skip)]
    tail: TopTail,
    #[serde(skip)]
    pruning_frontiers: Vec<(u32, Timestamp)>,
    /// The page of the head's anchor table (SHARD-v2 §5.1 §2), written after the pruning frontiers only where the shard
    /// anchors a unit, so a database never placed writes the bytes it wrote before.
    #[serde(skip)]
    anchors: Option<WireRef>,
    /// The merges and masked counts of a [`PAGE_FORMAT_MASKED`] page (SHARD-v2 R60 P1 §5), present exactly in that format.
    #[serde(skip)]
    masked: Option<MaskedTail>,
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

/// The catalog's name-bearing page: each table's oid with its name, slug and column types, and the head's register
/// snapshots that carry names.
/// Definitions, constraint literals included, are not entity data, so no erasure rewrites it.
#[derive(Default, Serialize, Deserialize)]
struct SchemaPage {
    tables: Vec<SchemaTable>,
    /// The head's name-bearing register snapshots, one encoded entry.
    registers: Vec<u8>,
    /// The oid allocator's high-water mark, which no oid a table held or was renewed away from reaches.
    next_oid: u32,
    /// The ordinal each definition version was given, the row that put it and when a later event on the row ended it;
    /// it names the definitions by their rows' `_id`s.
    definitions: Vec<(crate::catalog::DefinitionKey, crate::catalog::HeldDefinition)>,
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

/// A table page: its leaf pages by IID partition prefix, then, only where some leaf masks a file, the mask page of each
/// such leaf by the same prefix (SHARD-v2 R60 P1 §5), so a table no merge composed keeps the bytes it had before masks.
#[derive(Serialize, Deserialize)]
struct TablePage {
    leaves: Vec<(Vec<u8>, WireRef)>,
    #[serde(skip)]
    masks: Vec<(Vec<u8>, WireRef)>,
}

impl TablePage {
    fn of(leaves: &OrdMap<Vec<u8>, PageRef>, masks: &OrdMap<Vec<u8>, PageRef>) -> Self {
        let wire = |pages: &OrdMap<Vec<u8>, PageRef>| pages.iter().map(|(prefix, page)| (prefix.clone(), WireRef::of(*page))).collect();
        Self { leaves: wire(leaves), masks: wire(masks) }
    }
}

/// A table page's bytes: its leaves, then its mask pages only where it names one.
fn encode_table(page: &TablePage) -> Bytes {
    let mut bytes = bincode::serialize(page).expect("catalog pages are plain data and always encode");
    if !page.masks.is_empty() {
        bincode::serialize_into(&mut bytes, &page.masks).expect("catalog pages are plain data and always encode");
    }
    Bytes::from(bytes)
}

/// The table page [`encode_table`] wrote: mask pages, where present, each of a leaf the page names, in prefix order.
fn decode_table(bytes: &[u8]) -> Result<TablePage> {
    let mut rest = bytes;
    let mut page: TablePage = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
    if !rest.is_empty() {
        page.masks = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
        let leaves: BTreeSet<&Vec<u8>> = page.leaves.iter().map(|(prefix, _)| prefix).collect();
        if !rest.is_empty() || page.masks.is_empty() || !page.masks.windows(2).all(|pair| pair[0].0 < pair[1].0)
            || page.masks.iter().any(|(prefix, _)| !leaves.contains(prefix))
        {
            return Err(corrupt("A table page's mask pages are malformed"));
        }
    }
    Ok(page)
}

#[derive(Serialize, Deserialize)]
struct WireLife {
    database_id: Digest,
    seq: u64,
    admitted: u64,
    removed: Option<u64>,
    first: u64,
    producer: Digest,
    source_catalog: Digest,
}

#[derive(Serialize, Deserialize)]
struct LeafPage {
    /// The canonical descriptor body of each live file; its `FileMeta` is projected from it on load.
    live: Vec<Vec<u8>>,
    life: Vec<WireLife>,
}

impl LeafPage {
    fn life_edges(&self) -> Result<Vec<ObjectRef>> {
        let mut edges = BTreeMap::new();
        for body in &self.live {
            let descriptor = publication::File::decode_descriptor_body(body)?;
            for object in [descriptor.data.as_ref(), descriptor.metadata.as_ref()].into_iter()
                .chain(descriptor.artefacts.iter().map(|file| file.object.as_ref()))
                .chain(descriptor.sections.iter().map(|section| section.object.as_ref()))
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
        Ok(edges.into_iter().map(|(name, digest)| ObjectRef { name, digest }).collect())
    }

    fn of(leaf: &Leaf) -> Self {
        Self {
            live: leaf.live.values().map(|file| file.descriptor().descriptor_body()).collect(),
            life: leaf.life.iter().map(|(name, life)| WireLife {
                database_id: name.space.bytes(), seq: name.seq, admitted: life.admitted.0, removed: life.removed.map(|pos| pos.0),
                first: life.first.0, producer: life.producer.0, source_catalog: life.source_catalog.0,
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
            leaf.life.insert(ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes(life.database_id), seq: life.seq },
                Life { admitted: Version(life.admitted), removed: life.removed.map(Version), first: Version(life.first),
                    producer: SpaceId(life.producer), source_catalog: SpaceId(life.source_catalog) });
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

/// The bytes of `page` where the delta holds it, checked against the digest its parent records: a page whose form is not bincode.
fn delta_bytes<'a>(pages: &BTreeMap<ObjectName, &'a Bytes>, page: PageRef) -> Result<Option<&'a Bytes>> {
    let Some(bytes) = pages.get(&page.name).copied() else { return Ok(None) };
    if sha256(bytes) != page.digest {
        return Err(corrupt("A catalog delta page does not match its parent digest"));
    }
    Ok(Some(bytes))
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
    bincode::serialize(value).map(Bytes::from).map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    bincode::deserialize(bytes).map_err(|error| corrupt(error.to_string()))
}

/// A top page's bytes: its positional fields, then its tail only where the tail records something, then its pruning
/// frontiers only where it holds one, then its anchor table's page only where it names one. Each part is written wherever a
/// later one is, so the parts are read in order.
fn encode_top(page: &TopPage) -> Result<Bytes> {
    let fault = |error: bincode::Error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string());
    let mut bytes = bincode::serialize(page).map_err(fault)?;
    // A masked page writes every part, whatever it records, then its merges (SHARD-v2 R60 P1 §5).
    if let Some(masked) = &page.masked {
        bincode::serialize_into(&mut bytes, &page.tail).map_err(fault)?;
        bincode::serialize_into(&mut bytes, &page.pruning_frontiers).map_err(fault)?;
        bincode::serialize_into(&mut bytes, &page.anchors).map_err(fault)?;
        bincode::serialize_into(&mut bytes, masked).map_err(fault)?;
        return Ok(Bytes::from(bytes));
    }
    if !page.tail.is_empty() || !page.pruning_frontiers.is_empty() || page.anchors.is_some() {
        bincode::serialize_into(&mut bytes, &page.tail).map_err(fault)?;
    }
    if !page.pruning_frontiers.is_empty() || page.anchors.is_some() {
        bincode::serialize_into(&mut bytes, &page.pruning_frontiers).map_err(fault)?;
    }
    if let Some(anchors) = &page.anchors {
        bincode::serialize_into(&mut bytes, anchors).map_err(fault)?;
    }
    Ok(Bytes::from(bytes))
}

/// The top page [`encode_top`] wrote: one that ends after its positional fields has an empty tail, and a tail, or pruning
/// frontiers, that record nothing and that nothing follows are not canonical.
fn decode_top(bytes: &[u8]) -> Result<TopPage> {
    let mut rest = bytes;
    let mut page: TopPage = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
    if page.format == PAGE_FORMAT_MASKED {
        page.tail = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
        page.pruning_frontiers = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
        page.anchors = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
        page.masked = Some(bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?);
        if !rest.is_empty() || page.tail.places.as_ref().is_some_and(Vec::is_empty) || page.tail.shards.as_ref().is_some_and(Vec::is_empty)
            || !page.pruning_frontiers.windows(2).all(|pair| pair[0].0 < pair[1].0)
        {
            return Err(corrupt("A masked top page is malformed"));
        }
        return Ok(page);
    }
    if page.format != PAGE_FORMAT {
        return Err(corrupt("The catalog root uses a retired page format"));
    }
    if !rest.is_empty() {
        page.tail = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
        if page.tail.places.as_ref().is_some_and(Vec::is_empty) || page.tail.shards.as_ref().is_some_and(Vec::is_empty) {
            return Err(corrupt("A top page's tail is malformed"));
        }
        if rest.is_empty() {
            if page.tail.is_empty() { return Err(corrupt("An empty top-page tail is not canonical")); }
        } else {
            page.pruning_frontiers = bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?;
            if (rest.is_empty() && page.pruning_frontiers.is_empty())
                || !page.pruning_frontiers.windows(2).all(|pair| pair[0].0 < pair[1].0)
            {
                return Err(corrupt("A top page's pruning frontiers are malformed"));
            }
            if !rest.is_empty() {
                page.anchors = Some(bincode::deserialize_from(&mut rest).map_err(|error| corrupt(error.to_string()))?);
                if !rest.is_empty() {
                    return Err(corrupt("Bytes follow a top page's anchor table"));
                }
            }
        }
    }
    Ok(page)
}

/// A schema page's bytes: the page, then its placements only where it places a table.
fn encode_schema(page: &SchemaPage) -> Result<Bytes> {
    let mut bytes = bincode::serialize(page).map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))?;
    if !page.placements.is_empty() {
        bincode::serialize_into(&mut bytes, &page.placements)
            .map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))?;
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
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, message.to_string())
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectRead;

    use rtdb_seal::layout::FIXED;
    use {rtdb_budget::memory::MemoryBudget, crate::catalog::publish::Publication};

    use super::*;
    use super::sketch_images::SketchImage;
    use crate::history::DbHead;
    use rtdb_value::schema::Schema as _;
    use crate::catalog::TableMeta;

    #[test]
    fn catalog_page_and_root_keys_preserve_persisted_bytes() {
        let database = uuid::Uuid::from_bytes(std::array::from_fn(|index| index as u8));
        let space = super::database_id(database);
        assert_eq!(hex(&shard_catalog_id(space, ShardId(7)).0),
            "7288396f292adede8184e7993fde6dbb39d09188e5f2cb26560bccfd1e51765f");
        let page = ObjectName { space: space.into(), seq: 5 };
        assert_eq!(page_key(&page).unwrap().as_str(),
            "catalog/c6c0b7123312536c562d38ab19a48f203ed08715d546fbf282df786630b5e49e/0000000000000005");
        let root = root_ref(database, 5, [6; 32]);
        assert_eq!(root_key(&root, &rtdb_keys::memory::object_name_key()).unwrap().as_str(),
            "catalog/c6c0b7123312536c562d38ab19a48f203ed08715d546fbf282df786630b5e49e/c000000000000005-9586a62c02708e0de75f14839515d69efe3ea8b91dda8baf08b8a384becbdcf0");
    }

    fn database_id() -> SpaceId { SpaceId([3; 32]) }
    fn table() -> TableRef { TableRef::new("public", "docs") }
    /// The registry the database's allocator would hold once transactions had written each table these tests name.
    fn registry() -> TableCatalog {
        TableCatalog::default().with_entries_for(["docs", "other", "archive", "still_live", "secret_table", "later"]
            .map(|name| TableRef::new("public", name))).unwrap()
    }
    fn oid(table: &TableRef) -> u32 { registry().entry(table).unwrap().oid }
    fn output(seq: u64) -> ObjectRef { ObjectRef { name: ObjectName { space: database_id().into(), seq }, digest: [seq as u8; 32] } }
    fn l0(seq: u64) -> publication::File {
        let metadata = output(seq + 1_000);
        publication::File {
            data: Some(publication::PhysicalObject { sealed: None,
                name: Some(output(seq).name.into()), sha256: Some(output(seq).digest.to_vec()), length: Some(1), version: None,
            }),
            metadata: Some(publication::PhysicalObject { sealed: None,
                name: Some(metadata.name.into()), sha256: Some(metadata.digest.to_vec()), length: Some(32), version: None,
            }),
            trie_key: Some(rtdb_format::table_keys::TrieKey::l0(rtdb_value::coord::Version(seq)).unwrap().to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn a_catalog_leaf_refuses_a_missing_or_malformed_file_coordinate() {
        for trie_key in [None, Some("invalid".to_owned())] {
            let file = publication::File { trie_key, ..l0(100) };
            let leaf = LeafPage { live: vec![file.descriptor_body()], life: Vec::new() };
            assert!(leaf.into_leaf().is_err());
        }
    }
    fn flush(lo: u64, hi: u64, out: u64) -> CatalogEvent { flush_of(oid(&table()), lo, hi, out) }
    /// [`flush`] into the table `table_oid` names.
    fn flush_of(table_oid: u32, lo: u64, hi: u64, out: u64) -> CatalogEvent {
        let publication = Publication { table_oid, base: Lsn(hi), inputs: vec![], tail: Some((Version(lo), Version(hi))),
            outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        CatalogEvent::Publish(crate::catalog::PublishRecord::new(&publication, vec![l0(out)]).unwrap())
    }

    #[test]
    fn horizon_admission_checks_retained_files_at_the_planning_cut() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)))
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

    #[tokio::test]
    async fn a_pruning_frontier_requires_a_complete_rewrite_and_survives_root_installation() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let names = rtdb_keys::memory::object_name_key();
        let empty = BoundedCatalog::empty(database_id(), registry(), Arc::clone(&store), names.clone(),
            PageCache::new(MemoryBudget::new(1 << 20)));
        let before = empty.step(Version(6), &flush(0, 5, 1)).unwrap()
            .step(Version(7), &flush(5, 6, 2)).unwrap();
        let rewrite = |base, inputs: &[u64]| PublishRecord::new(&Publication {
            table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|&seq| output(seq).name).collect(),
            tail: None, outputs: vec![output(3)], drop_markers_below: None,
            absorbs_erase: None, horizon: Some(Timestamp(17)),
        }, vec![l0(3)]).unwrap().certify_pruning().unwrap();
        assert_eq!(before.pruned_through(&table()), None);
        assert_eq!(before.step(Version(8), &CatalogEvent::Publish(rewrite(6, &[1]))).unwrap_err(),
            CatalogRefusal(Decision::HorizonInputMissing(output(2).name)));

        let unflushed = before.step(Version(8), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(8) }).unwrap();
        assert_eq!(unflushed.decide(Version(9), &rewrite(7, &[1, 2])), Decision::HorizonUnflushed);

        let after = before.step(Version(8), &CatalogEvent::Publish(rewrite(7, &[1, 2]))).unwrap();
        let root = written(&after, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store, names, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.pruned_through(&table()), Some(Timestamp(17)));
        assert_eq!(installed.reincarnate(SpaceId([4; 32]), Version(8)).pruned_through(&table()), None);
    }

    fn catalog_fixture_event(seed: u64, at: u64) -> CatalogEvent {
        let first = 1 + seed * 8;
        let second = first + 1;
        let compacted = first + 2;
        let merged = first + 3;
        let (base, inputs, outputs, tail, witness, prune) = match at {
            4 => (0, vec![], vec![first, second], Some((0, 3)), None, None),
            5..=7 => (4, vec![first], vec![compacted], None, None, None),
            8 => return crate::catalog::Taint::erased(Version(at), rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0),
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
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
    /// Publishes `bytes` as the unit `key`, sealed, as a writer stores a catalog page, and answers what was stored.
    async fn put_unit(store: &Arc<UnitStore>, key: &ObjectKey, bytes: Bytes) -> rtdb_unit_store::StoredUnit {
        let name = rtdb_unit_store::unit_name::UnitName::new(key.clone()).unwrap();
        store.put_unit(&name, &FIXED, bytes).await.unwrap()
    }

    async fn written(catalog: &BoundedCatalog, since: &BoundedCatalog, store: &Arc<UnitStore>) -> ObjectRef {
        let catalog = &catalog.with_sealed_sketches(store.as_ref()).await.unwrap();
        let delta = catalog.write_delta(since, Lsn(catalog.at().0)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
        assert_eq!(delta.top, catalog.top_digest().unwrap());
        assert_eq!(delta.root().unwrap().name, root_name(catalog.database_id(), Lsn(catalog.at().0)));
        delta.root().unwrap()
    }

    #[test]
    fn publish_requires_an_erase_at_its_ordered_catalog_position() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)))
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let erase = |at| {
            crate::catalog::Taint::erased(at, rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0)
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
        let resident = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&resident, &empty, &store).await;
        let cached = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache).await.unwrap();
        assert_eq!(cached.tries(&table()).await.unwrap().tainted().collect::<Vec<_>>(), [false]);

        let event = crate::catalog::Taint::erased(Version(3), rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0);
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
        let body = || Arc::new(TableBody { cat: TableCat::default(), leaves: OrdMap::new(), masks: OrdMap::new() });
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
        let make_body = || Arc::new(TableBody { cat: TableCat::default(), leaves: OrdMap::new(), masks: OrdMap::new() });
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let names = rtdb_keys::memory::object_name_key();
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
        let media = rtdb_unit_store::memory::MemoryUnits::new();
        let store = Arc::clone(media.writer());
        let names = rtdb_keys::memory::object_name_key();
        let budget = MemoryBudget::new(1 << 20);
        let cache = PageCache::new(Arc::clone(&budget));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let published = empty.step(Version(2), &flush(0, 1, 100)).unwrap().with_head_image(&DbHead::genesis([1; 16])).unwrap();
        let root = written(&published, &empty, &store).await;
        let first = BoundedCatalog::install(root, store.clone(), names.clone(), Arc::clone(&cache)).await.unwrap();
        let opened_again = BoundedCatalog::install(root, store.clone(), names.clone(), Arc::clone(&cache)).await.unwrap();
        assert!(Arc::ptr_eq(&first.schema, &opened_again.schema));
        assert!(Arc::ptr_eq(&first.root.head.pages, &opened_again.root.head.pages));
        assert_eq!(opened_again.top_digest().unwrap(), root.digest);
        assert!(!opened_again.is_resident(&table()));
        assert!(cache.retained_bytes() > 0);
        assert_eq!(cache.retained_bytes(), budget.used_bytes());

        let wrong_lineage = ObjectNameKey::derive(&[2; 32]).unwrap();
        assert!(BoundedCatalog::install(root, store.clone(), wrong_lineage, Arc::clone(&cache)).await.is_err());

        let schema = first.root.schema_page.page.unwrap();
        media.retire(&first.store.key(schema).unwrap()).await.unwrap();
        assert!(BoundedCatalog::install(root, store, names, Arc::clone(&cache)).await.is_err());
        assert_eq!(cache.retained_bytes(), 0);
    }

    #[tokio::test]
    async fn catalog_delta_life_edges_follow_each_captured_roots_live_descriptors() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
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
            CatalogEvent::Publish(crate::catalog::PublishRecord::new(&publication, vec![file]).unwrap())
        };
        let first = empty.step(Version(2), &publish(100, Lsn(1), Some((Version(0), Version(1))), vec![])).unwrap();
        let replaced = first.step(Version(3), &publish(101, Lsn(2), None, vec![output(100).name])).unwrap();
        for (delta, sequence) in [
            (first.write_delta(&empty, Lsn(1)).unwrap(), 100),
            (replaced.write_delta(&first, Lsn(2)).unwrap(), 101),
        ] {
            let root = delta.root().unwrap();
            let graph = delta.life_edges().unwrap();
            let table = &graph[&root.name][0].name;
            let leaf = &graph[table][0].name;
            assert_eq!(graph[leaf], [
                PageRef { name: output(sequence).name, digest: output(sequence).digest }.edge(),
                PageRef { name: output(sequence + 1_000).name, digest: output(sequence + 1_000).digest }.edge(),
            ]);
        }
    }

    #[test]
    fn catalog_delta_life_edges_retain_fold_metadata_pages_across_deltas() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
        let catalog = empty.with_head_image(&DbHead::genesis([1; 16])).unwrap();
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(
            database_id(),
            registry(),
            store.clone(),
            rtdb_keys::memory::object_name_key(),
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
        let restored = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)))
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
            &self, _: &UnitStore, _: &Arc<MemoryBudget>, _: &rtdb_format::table_keys::TableSlug, _: &publication::File,
        ) -> Result<Option<BTreeMap<String, Vec<u8>>>> {
            panic!("removing a file cannot read output sketches")
        }
    }

    #[tokio::test]
    async fn removal_checks_cold_tables_and_preserves_every_lifetime_on_refusal() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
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
        let live = CatalogEvent::Publish(crate::catalog::PublishRecord::new(&live, vec![l0(200)]).unwrap());
        let mut catalog = empty
            .step(Version(2), &flush(0, 1, 100)).unwrap()
            .step(Version(3), &live).unwrap();
        catalog.retire_table(&table(), TableRetirement { at: Version(4), as_of: Timestamp(0) }).unwrap();
        catalog.root.at = Version(4);
        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0))).await.unwrap();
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

    #[tokio::test]
    async fn an_installed_root_restores_the_catalog_and_a_delta_rewrites_only_changed_pages() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
        let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let other = TableRef::new("public", "other");
        let parent = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table(), other.clone()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&parent, &empty, &store).await;

        let child = SpaceId([4; 32]);
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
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
        assert!(delta.pages.iter().all(|(name, _)| name.space == rtdb_value::object::ObjectSpace::from(child)), "the child names every page it writes");
        for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }

        let reopened = BoundedCatalog::install(delta.root().unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(reopened.database_id(), child);
        assert_eq!(reopened.top_digest().unwrap(), next.top_digest().unwrap());
        let tries = reopened.tries(&table()).await.unwrap();
        let capped_at: BTreeMap<_, _> = tries.files().iter().map(|file| file.object.name.seq).zip(tries.capped_at().iter().copied()).collect();
        assert_eq!(capped_at, BTreeMap::from([(100, Version(100)), (101, Version(4))]),
            "the parent's file is judged by its data-through, and the one the child admitted by its admission, whatever its name");
        assert!(reopened.tries(&other).await.unwrap().files().is_empty(), "an untouched table reads the parent's page");
        let reached = read::reachable_pages(delta.root().unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
        let reached: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(reached).await.unwrap();
        let parent: String = database_id().0.iter().map(|byte| format!("{byte:02x}")).collect();
        assert!(reached.iter().any(|key| key.as_str().starts_with(&format!("catalog/{parent}/"))), "the child still reaches the parent's pages");
    }

    #[tokio::test]
    async fn reachable_pages_name_every_page_of_a_root_and_none_of_a_superseded_top() {
        use futures::TryStreamExt as _;
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let first_delta = first.write_delta(&empty, Lsn(first.at().0)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reach = |root, cache| read::reachable_pages(root, store.clone(), rtdb_keys::memory::object_name_key(), cache).try_collect::<std::collections::BTreeSet<_>>();
        let pages: std::collections::BTreeSet<_> = first_delta.objects().unwrap().into_iter().map(|(key, _)| key).collect();
        assert_eq!(reach(root, PageCache::new(MemoryBudget::new(0))).await.unwrap(), pages, "a fresh walk reads table pages from the store");

        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let installed = BoundedCatalog { cache: Arc::clone(&cache), ..installed };
        installed.tries(&table()).await.unwrap();
        let second = installed.step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
            .step(Version(4), &flush(1, 3, 101)).unwrap();
        let next = written(&second, &installed, &store).await;
        let reached = reach(next, cache).await.unwrap();
        assert!(reached.contains(&root_key(&next, &rtdb_keys::memory::object_name_key()).unwrap()) && !reached.contains(&root_key(&root, &rtdb_keys::memory::object_name_key()).unwrap()), "a superseded top page is not reached");
        for key in &reached { assert!(store.read_object(key, ObjectRead::Whole).await.is_ok(), "every reached page is stored"); }
    }

    #[tokio::test]
    async fn one_top_page_is_named_apart_under_two_lineages_and_reached_only_under_its_own() {
        use futures::TryStreamExt as _;
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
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

        for (key, bytes) in first.objects().unwrap() { put_unit(&store, &key, bytes).await; }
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
        let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap()
            .step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
            .step(Version(4), &flush(1, 3, 101)).unwrap();
        let first_root = written(&first, &empty, &store).await;
        let compaction = Publication { table_oid: oid(&table()), base: Lsn(4), inputs: vec![output(100).name, output(101).name], tail: None,
            outputs: vec![output(102)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let second = first.step(Version(5), &CatalogEvent::Publish(crate::catalog::PublishRecord::new(&compaction, vec![l0(102)]).unwrap())).unwrap();
        let second_root = written(&second, &first, &store).await;

        let changes = first.changes_to(&second).await.unwrap();
        assert_eq!(changes.retired_objects, [100, 101, 1100, 1101].map(|seq| output(seq).name).into());
        assert_eq!(changes.added_objects, [102, 1102].map(|seq| output(seq).name).into());
        let reach = |root| read::reachable_pages(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)))
            .try_collect::<BTreeSet<_>>();
        let (before, after) = (reach(first_root).await.unwrap(), reach(second_root).await.unwrap());
        let tops = [root_key(&first_root, &rtdb_keys::memory::object_name_key()).unwrap(), root_key(&second_root, &rtdb_keys::memory::object_name_key()).unwrap()];
        let expected_retired: BTreeSet<_> = before.difference(&after).filter(|key| !tops.contains(key)).cloned().collect();
        let expected_added: BTreeSet<_> = after.difference(&before).filter(|key| !tops.contains(key)).cloned().collect();
        assert_eq!(changes.retired_pages, expected_retired, "exactly the pages the first root reaches and the second does not");
        assert_eq!(changes.added_pages, expected_added);
        assert_eq!(second.changes_to(&second).await.unwrap(), CatalogChanges::default(), "an unchanged image retires nothing");
    }

    #[test]
    fn removed_refuses_a_live_name_and_leaves_the_catalog_unchanged() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)))
            .step(Version(2), &flush(0, 1, 100)).unwrap();
        let refused = catalog.step(Version(3), &CatalogEvent::Removed(vec![output(100).name])).unwrap_err();
        assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(output(100).name)));
    }

    #[test]
    fn a_schema_page_that_places_no_table_keeps_its_bytes() {
        let page = SchemaPage { tables: Vec::new(), registers: vec![1, 2, 3], next_oid: 9, definitions: Vec::new(), index_declarations: Vec::new(), placements: Vec::new() };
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() };
        let placed = registry().with_placement(&table(), &class).unwrap();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
        let first = empty.with_allocations_of(&placed).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache).await.unwrap();
        assert_eq!(reopened.table_catalog().placement(&table()), &class);
        assert!(reopened.table_catalog().placement(&TableRef::new("public", "other")).is_home());
    }

    #[tokio::test]
    async fn a_reopened_catalog_keeps_each_tables_index_declarations() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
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
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
        let first = empty.with_allocations_of(&declared).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache).await.unwrap();
        assert_eq!(reopened.table_catalog().index_declaration(&table(), "body_search"), Some(&declaration));
    }

    #[tokio::test]
    async fn a_catalog_of_one_shard_writes_a_top_page_that_ends_after_its_positional_fields() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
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

    #[test]
    fn catalog_root_refuses_the_page_format_without_file_source_catalogs() {
        refuses_retired_page_format(26);
    }

    fn refuses_retired_page_format(format: u32) {
        let empty = BoundedCatalog::empty(
            database_id(), registry(), rtdb_unit_store::memory::writer(),
            rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let delta = empty.write_delta(&empty, Lsn(0)).unwrap();
        let (_, top) = delta.pages.last().unwrap();
        let mut retired = decode_top(top).unwrap();
        retired.format = format;
        assert!(decode_top(&encode_top(&retired).unwrap()).is_err());
    }

    /// The registry with [`table`] placed by a column, so a merge moves cells of it.
    fn placed_registry() -> TableCatalog {
        registry().with_placement(&table(), &rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() }).unwrap()
    }

    /// The upper half of the cell space.
    fn upper_cells() -> CellMask { CellMask::of([rtdb_value::cell::CellRange::new(1 << 63, None).unwrap()]) }

    #[tokio::test]
    async fn a_merge_composes_once_at_its_adopted_and_its_masks_and_merges_survive_a_round_trip() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let giver = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache))
            .step(Version(3), &flush(0, 1, 100)).unwrap();
        let empty = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let home = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
        assert_eq!(home.compose_merge(Version(5), Version(4), &giver).unwrap_err(), CatalogRefusal(Decision::MergeNotPending(Version(4))),
            "an Adopted composes only a merge whose Place folded");
        let pending = home.with_pending_merge(Version(4), upper_cells());
        let compaction = Publication { table_oid: oid(&table()), base: Lsn(4), inputs: vec![output(101).name], tail: None,
            outputs: vec![output(102)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let compaction = PublishRecord::new(&compaction, vec![l0(102)]).unwrap();
        assert_eq!(pending.decide(Version(5), &compaction), Decision::MergePending(Version(4)),
            "a publication over a file from before the Place is fenced while the merge is pending");
        let merged = pending.compose_merge(Version(5), Version(4), &giver).unwrap();
        assert!(merged.merge_composed(Version(4)) && merged.pending_merges().is_empty());
        assert_eq!(merged.at(), Version(5));
        let tries = merged.tries(&table()).await.unwrap();
        let admitted: BTreeMap<u64, Version> = tries.files().iter().map(|file| file.object.name.seq).zip(tries.admitted().iter().copied()).collect();
        assert_eq!(admitted, BTreeMap::from([(100, Version(5)), (101, Version(2))]), "the giver's file is admitted here at the Adopted");
        assert_eq!(merged.compose_merge(Version(6), Version(4), &giver).unwrap().top_digest().unwrap(), merged.top_digest().unwrap(),
            "a merge composed already composes nothing again");

        let root = written(&merged, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), names, Arc::clone(&cache)).await.unwrap();
        assert!(installed.merge_composed(Version(4)));
        assert_eq!(installed.top_digest().unwrap(), merged.top_digest().unwrap(), "the masked format reads back to the image it wrote");
        let view = installed.tries(&table()).await.unwrap();
        let owned: BTreeMap<u64, Option<CellMask>> = view.files().iter().map(|file| file.object.name.seq).zip(view.owned().iter().cloned()).collect();
        assert_eq!(owned, BTreeMap::from([(100, Some(upper_cells())), (101, Some(CellMask::of([rtdb_value::cell::CellRange::new(0, Some(1 << 63)).unwrap()])))]),
            "each file reads back the cells it is read at");
    }

    /// SHARD-v2 R60 P1 §4 (unrun; fixtures guessed: an owner split off home is home's image re-identified, flushing beside
    /// the file it lists by reference): a birth reads each file at the union of its listings' masks within their shares,
    /// keeps every file inherited, lists no shard root and caps at the highest data-through, home's image's included.
    #[tokio::test]
    async fn a_birth_composes_home_and_each_owner_at_their_shares_and_lists_no_shard_root() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let empty = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let home = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
        let owner_id = shard_catalog_id(database_id(), ShardId(1));
        let owner = home.with_catalog_id(owner_id).step(Version(3), &flush(1, 2, 100)).unwrap();
        let child = SpaceId([4; 32]);
        let born = home.compose_birth(child, Version(5), &[(&owner, upper_cells())]).await.unwrap();
        let catalog = &born.catalog;
        assert!(catalog.shard_roots().is_empty() && catalog.places().is_none() && catalog.pending_merges().is_empty(),
            "the child is born at one shard: no root of roots, every place its own, no merge");
        assert_eq!(catalog.database_id(), child);
        let tries = catalog.tries(&table()).await.unwrap();
        let owned: BTreeMap<u64, Option<CellMask>> = tries.files().iter().map(|file| file.object.name.seq).zip(tries.owned().iter().cloned()).collect();
        assert_eq!(owned, BTreeMap::from([(100, Some(upper_cells())), (101, None)]),
            "the owner's file at its share alone; the file both list, home's lower cells joined with the owner's upper ones, whole");
        assert!(tries.admitted().iter().all(|admitted| *admitted == Version(0)), "every composed file stays inherited");
        let producers: BTreeMap<u64, SpaceId> = tries.files().iter()
            .map(|file| (file.object.name.seq, catalog.tables.table_cat(&table(), &catalog.store, &catalog.cache).unwrap()
                .life_of(&file.object.name).unwrap().producer))
            .collect();
        assert_eq!(producers, BTreeMap::from([(100, owner_id), (101, database_id())]), "a birth keeps each file's producer");
        assert_eq!(born.cap_floor, Version(101), "the cap reaches home's file, whose data-through is the highest");

        let root = written(catalog, &empty.reincarnate(child, Version(5)), &store).await;
        let installed = BoundedCatalog::install(root, store, names, cache).await.unwrap();
        let view = installed.tries(&table()).await.unwrap();
        assert_eq!(view.owned_of(&output(100).name), Some(upper_cells()), "a composed child writes and reads back its masks");
    }

    /// SHARD-v2 R60 P1 §4 (unrun): a file is not admitted where no listing's share reads a cell of it, a mask a listing
    /// already holds narrows what it gives, and a name two listings hold is admitted once at the lower admission and first.
    #[test]
    fn a_birth_admits_a_shared_name_once_at_its_lower_admission_and_honours_each_listing_s_mask() {
        use super::super::publish::MergeFence;
        let own = database_id();
        let lower = CellMask::of([rtdb_value::cell::CellRange::new(0, Some(1 << 63)).unwrap()]);
        let record = |event: CatalogEvent| match event { CatalogEvent::Publish(record) => record, _ => unreachable!("a flush") };
        let early = TableCat::default().publish(Version(2), own, own, &record(flush(0, 1, 101)), MergeFence::NONE).unwrap();
        fn edit_leaves(cat: &mut TableCat, edit: impl Fn(&mut Leaf)) {
            let prefixes: Vec<Vec<u8>> = cat.leaves.keys().cloned().collect();
            for prefix in prefixes { edit(Arc::make_mut(cat.leaves.get_mut(&prefix).unwrap())); }
        }
        let mut late = early.clone();
        edit_leaves(&mut late, |leaf: &mut Leaf| { if let Some(life) = leaf.life.get_mut(&output(101).name) { life.admitted = Version(7); life.first = Version(3); } });
        // A listing whose mask of 101 already excludes the upper cells gives none of them, whatever its share.
        let mut masked = early.clone();
        edit_leaves(&mut masked, |leaf: &mut Leaf| { leaf.masks.insert(output(101).name, OwnedCells { owned: Some(lower.clone()), mask_at: Version(2) }); });
        let none = CellMask::default();
        let born = TableCat::compose_birth(&[(&late, &none), (&masked, &upper_cells())], Version(9));
        assert!(born.live_file(&output(101).name).is_none(), "neither share reads a cell of the file: it is not admitted");
        let born = TableCat::compose_birth(&[(&late, &lower), (&early, &upper_cells())], Version(9));
        let life = born.life_of(&output(101).name).unwrap();
        let first = early.life_of(&output(101).name).unwrap().first.min(Version(3));
        assert_eq!((life.admitted, life.first, life.removed), (Version(2), first, None), "the lower of the two, live");
        assert_eq!(born.owned_of(&output(101).name), None, "the two shares cover the span: read whole");
        let half = TableCat::compose_birth(&[(&early, &lower)], Version(9));
        assert_eq!(half.owned_of(&output(101).name), Some(&OwnedCells { owned: Some(lower.clone()), mask_at: Version(9) }),
            "a share short of the span masks the file at the birth's basis");
    }

    #[tokio::test]
    async fn a_birth_refuses_owners_whose_shares_overlap_or_are_empty() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let home = BoundedCatalog::empty(database_id(), placed_registry(), store, rtdb_keys::memory::object_name_key(), cache)
            .step(Version(2), &flush(0, 1, 101)).unwrap();
        let owner = home.with_catalog_id(shard_catalog_id(database_id(), ShardId(1)));
        let refused = home.compose_birth(SpaceId([4; 32]), Version(5), &[(&owner, upper_cells()), (&owner, upper_cells())]).await.unwrap_err();
        assert_eq!(refused.code.name, crate::errors::BIRTH_COMPOSE.name);
        assert!(home.compose_birth(SpaceId([4; 32]), Version(5), &[(&owner, CellMask::default())]).await.is_err());
        let alone = home.compose_birth(SpaceId([4; 32]), Version(5), &[]).await.unwrap();
        assert_eq!(alone.cap_floor, Version(101), "home's image alone still bounds the cap");
    }

    #[tokio::test]
    async fn collection_walks_a_composed_root_s_mask_pages_and_reaches_its_masked_files() {
        use futures::TryStreamExt as _;
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let giver = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache))
            .step(Version(3), &flush(0, 1, 100)).unwrap();
        let empty = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let home = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
        let merged = home.with_pending_merge(Version(4), upper_cells()).compose_merge(Version(5), Version(4), &giver).unwrap();
        let delta = merged.write_delta(&empty, Lsn(merged.at().0)).unwrap();
        let plain = home.write_delta(&empty, Lsn(home.at().0)).unwrap();
        assert!(delta.objects().unwrap().len() > plain.objects().unwrap().len(), "the composed root names a mask page");
        let root = written(&merged, &empty, &store).await;
        let pages: std::collections::BTreeSet<_> = delta.objects().unwrap().into_iter().map(|(key, _)| key).collect();
        let reached = read::reachable_pages(root, store.clone(), names.clone(), PageCache::new(MemoryBudget::new(0)))
            .try_collect::<std::collections::BTreeSet<_>>().await.unwrap();
        assert_eq!(reached, pages, "collection reaches every page of the composed root, its mask pages among them");
        let files: std::collections::BTreeSet<u64> = BoundedCatalog::reachable_files(root, store.clone(), names, &PageCache::new(MemoryBudget::new(0)))
            .await.unwrap().iter().map(|file| ObjectRef::try_from(file.as_ref()).unwrap().name.seq).collect();
        assert_eq!(files, std::collections::BTreeSet::from([100, 101]), "a masked file is reached whole, whatever cells it is read at");
    }

    #[tokio::test]
    async fn a_never_placed_catalog_writes_the_unmasked_format() {
        let empty = BoundedCatalog::empty(
            database_id(), registry(), rtdb_unit_store::memory::writer(),
            rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let flushed = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
        let delta = flushed.write_delta(&empty, Lsn(2)).unwrap();
        let (_, top) = delta.pages.last().unwrap();
        assert_eq!(decode_top(top).unwrap().format, PAGE_FORMAT, "N = 1 writes the bytes it wrote before masks");
        assert_eq!(flushed.with_pending_merge(Version(1), CellMask::default()).top_digest().unwrap(), flushed.top_digest().unwrap(),
            "a Place that moves no cell pends no merge");
    }

    #[tokio::test]
    async fn a_file_keeps_its_source_catalog_across_composition_reopen_and_fork() {
        let store = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let origin = shard_catalog_id(database_id(), ShardId(1));
        let home = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let giver = home.with_catalog_id(origin).step(Version(3), &flush(0, 1, 100)).unwrap();
        let merged = home.with_pending_merge(Version(4), CellMask::all()).compose_merge(Version(5), Version(4), &giver).unwrap();
        let root = written(&merged, &home, &store).await;
        let reopened = BoundedCatalog::install(root, store, names, cache).await.unwrap();
        let name = output(100).name;
        let tries = reopened.tries(&table()).await.unwrap();
        assert_eq!(tries.admitted(), &[Version(5)]);
        assert_eq!(tries.source_catalog(name), Some(database_id()));
        let child = SpaceId([7; 32]);
        let fork = reopened.reincarnate(child, Version(5)).step(Version(7), &flush(0, 6, 200)).unwrap();
        let tries = fork.tries(&table()).await.unwrap();
        assert_eq!(tries.admitted(), &[Version(0), Version(7)]);
        assert_eq!(tries.source_catalog(name), Some(database_id()));
        assert_eq!(tries.source_catalog(output(200).name), Some(child));
    }

    /// SHARD-v2 R60 P1 §3 (unrun; GUESSED fixture: the merge's records fold through `DbHead::fold_shard_record` alone): a root's image
    /// keeps a composed merge until the head shows its procedure finished, then names none of it, and the image is the same
    /// whether the head composed it live or a replay composed it again from an older root: composed pruning keeps replay identical.
    #[tokio::test]
    async fn a_root_image_prunes_a_composed_merge_once_its_stream_ended_it() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
        let store = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let home = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let giver = home.with_catalog_id(shard_catalog_id(database_id(), ShardId(1))).step(Version(3), &flush(0, 1, 100)).unwrap();
        let merged = home.with_pending_merge(Version(4), CellMask::all()).compose_merge(Version(5), Version(4), &giver).unwrap();
        let places = vec![PlaceRange::Prefixes { start: [0, 0, 0, 0], end: None }];
        let database = uuid::Uuid::from_bytes([9; 16]);
        let merging = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Stream { shard: ShardId(1), database }, 1).unwrap()
            .fold_shard_record(&ShardRecord::Place { places: places.clone(), shard: ShardId(1), epoch: 1, seat: None }, 2).unwrap()
            .fold_shard_record(&ShardRecord::Place { places, shard: ShardId::HOME, epoch: 0, seat: None }, 4).unwrap();
        let in_flight = merged.with_head_image(&merging).unwrap();
        assert!(in_flight.merge_composed(Version(4)), "a merge whose Stream has not folded stays composed in the image");
        let finished = merging.fold_shard_record(&ShardRecord::Stream { shard: ShardId(1), database: uuid::Uuid::nil() }, 6).unwrap();
        let image = merged.with_head_image(&finished).unwrap();
        assert!(!image.merge_composed(Version(4)) && image.pending_merges().is_empty(), "the image names no finished merge");
        // A replay from a root below the Adopted composes the merge again and reaches the same root image.
        let replayed = home.with_pending_merge(Version(4), CellMask::all()).compose_merge(Version(5), Version(4), &giver).unwrap()
            .with_head_image(&finished).unwrap();
        assert_eq!(replayed.top_digest().unwrap(), image.top_digest().unwrap(), "composed pruning keeps replay identical");
        assert_eq!(image.with_head_image(&finished).unwrap().top_digest().unwrap(), image.top_digest().unwrap(), "pruning again changes nothing");
    }

    #[tokio::test]
    async fn a_range_filtered_catalog_keeps_each_file_s_segment_unit_filter() {
        // SHARD-v2 R53, R57: a split receiver takes the giver's files by reference under its places; the filter is the
        // file's, so a negative probe still proves a unit absent from the whole segment and so from the receiver's range of it.
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let filter = crate::catalog::SegmentUnits::default().finish().unwrap().filter;
        let mut file = l0(1);
        file.unit_filter = Some(filter.clone());
        let publication = Publication { table_oid: oid(&table()), base: Lsn(1), inputs: vec![], tail: Some((Version(0), Version(1))),
            outputs: vec![output(1)], drop_markers_below: None, absorbs_erase: None, horizon: None };
        let giver = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), cache)
            .step(Version(3), &CatalogEvent::Publish(crate::catalog::PublishRecord::new(&publication, vec![file]).unwrap())).unwrap();
        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }];
        let receiver = giver.with_catalog_id(shard_catalog_id(database_id(), ShardId(2))).with_places(Some(places)).unwrap();
        let held = receiver.tries(&table()).await.unwrap();
        assert_eq!(held.descriptors().len(), 1);
        assert_eq!(held.descriptors()[0].unit_filter, Some(filter), "the by-reference file keeps its filter under the receiver's places");
    }

    #[tokio::test]
    async fn the_root_of_roots_lists_each_shard_s_root_and_reaches_its_pages() {
        use futures::TryStreamExt as _;
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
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
        assert!(delta.life_edges().unwrap()[&home_root.name].iter().any(|edge| edge.name == shard_root.name));

        assert!(home.with_shard_roots(vec![entry.clone(), entry.clone()]).is_err(), "one root per shard");
        assert!(home.with_shard_roots(vec![ShardRoot { shard: ShardId::HOME, ..entry.clone() }]).is_err());
        assert!(home.with_shard_roots(vec![ShardRoot { through: Lsn(4), ..entry }]).is_err());
        assert!(shard.with_places(Some(Vec::new())).is_err());
    }

    /// SHARD-v2 §2, K11 (unrun): a root of roots reaches the files of every shard root it lists, beside its own, as it reaches
    /// their pages, so collection's reach of home's root keeps a file a shard image lists after home's own image dropped it.
    #[tokio::test]
    async fn the_root_of_roots_reaches_the_files_of_each_shard_root_it_lists() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
        let shard_empty = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let shard = shard_empty.step(Version(3), &flush(0, 1, 100)).unwrap()
            .with_places(Some(places.clone())).unwrap().with_frontier(Version(40), Lsn(3));
        let shard_root = written(&shard, &shard_empty, &store).await;
        let entry = ShardRoot { shard: ShardId(1), places, root: shard_root, frontier: Version(40), through: Lsn(3) };
        let home_empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let home = home_empty.step(Version(2), &flush(0, 1, 101)).unwrap().with_shard_roots(vec![entry]).unwrap();
        let home_root = written(&home, &home_empty, &store).await;

        let files = BoundedCatalog::reachable_files(home_root, store.clone(), names.clone(), &cache).await.unwrap();
        assert_eq!(files.len(), 2, "home's file and the listed shard's: {files:?}");
        assert!(files.contains(&Arc::new(l0(101))), "home's own file");
        assert!(files.contains(&Arc::new(l0(100))), "the file of the shard root home's root of roots lists");
        assert_eq!(BoundedCatalog::reachable_files(shard_root, store, names, &cache).await.unwrap(), vec![Arc::new(l0(100))],
            "a shard root lists no other root and reaches its own files alone");
    }

    /// The published key of `output(seq)`, the data object of `l0(seq)`.
    fn data_key(seq: u64) -> ObjectKey {
        ObjectKey::new(rtdb_value::object::published_object_key(output(seq).name).unwrap()).unwrap()
    }

    /// A compaction of `inputs` into `out`, planned at `base`.
    fn compaction(base: u64, inputs: &[u64], out: u64) -> CatalogEvent {
        let publication = Publication {
            table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|seq| output(*seq).name).collect(),
            tail: None, outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None,
        };
        CatalogEvent::Publish(PublishRecord::new(&publication, vec![l0(out)]).unwrap())
    }

    /// A split's two images over one store: home flushed file 100 at version 2, shard 1 split off it then, taking file 100 over
    /// by reference under its own catalog id, and home flushed file 101 at version 3 into the root of roots that lists shard 1.
    /// Answers home's image at 3, its root, shard 1's image and its listed entry.
    async fn split_images(store: &Arc<UnitStore>, names: &ObjectNameKey, cache: &Arc<PageCache>)
        -> (BoundedCatalog, ObjectRef, BoundedCatalog, ShardRoot)
    {
        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
        let home_empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(cache));
        let giver = home_empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        written(&giver, &home_empty, store).await;
        let shard = giver.with_catalog_id(shard_catalog_id(database_id(), ShardId(1))).with_places(Some(places.clone())).unwrap()
            .with_shard_roots(Vec::new()).unwrap().with_frontier(Version(2), Lsn(2));
        let shard_root = written(&shard, &shard.empty_fork_image(), store).await;
        let entry = ShardRoot { shard: ShardId(1), places, root: shard_root, frontier: Version(2), through: Lsn(2) };
        let home = giver.step(Version(3), &flush(1, 2, 101)).unwrap().with_shard_roots(vec![entry.clone()]).unwrap();
        let home_root = written(&home, &giver, store).await;
        (home, home_root, shard, entry)
    }

    /// SHARD-v2 §2, K11 (unrun): after a split, home's compaction of a file shard 1 still lists by reference does not retire it,
    /// and the file only home's image reached is retired. Fails before `root_changes` judged the root of roots whole.
    #[tokio::test]
    async fn a_file_home_compacts_away_is_not_retired_while_a_split_receiver_lists_it() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let (home, home_root, _, _) = split_images(&store, &names, &cache).await;
        let compacted = home.step(Version(4), &compaction(3, &[100, 101], 102)).unwrap();
        let root = written(&compacted, &home, &store).await;

        let changes = crate::catalog::retirement::root_changes(&home, &compacted, Some(home_root), &root, &names, store.as_ref())
            .await.unwrap();
        assert!(!changes.retired.contains(&data_key(100)), "shard 1 still lists file 100: {:?}", changes.retired);
        assert!(changes.retired.contains(&data_key(101)), "file 101 only home's image reached");
        assert!(changes.added.contains(&data_key(102)));
        assert!(changes.retired.contains(&root_key(&home_root, &names).unwrap()), "the superseded top page is retired");
    }

    /// SHARD-v2 §2, K11 (unrun): after a split, shard 1's compaction of a file it took over from home does not retire it while
    /// home's image still lists it.
    #[tokio::test]
    async fn a_file_a_split_receiver_compacts_away_is_not_retired_while_home_lists_it() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let (home, home_root, shard, entry) = split_images(&store, &names, &cache).await;
        let compacted = shard.step(Version(4), &compaction(2, &[100], 103)).unwrap().with_frontier(Version(4), Lsn(4));
        let shard_root = written(&compacted, &shard, &store).await;
        let next = home.step(Version(5), &flush(2, 3, 104)).unwrap()
            .with_shard_roots(vec![ShardRoot { root: shard_root, frontier: Version(4), through: Lsn(4), ..entry.clone() }]).unwrap();
        let root = written(&next, &home, &store).await;

        let changes = crate::catalog::retirement::root_changes(&home, &next, Some(home_root), &root, &names, store.as_ref())
            .await.unwrap();
        assert!(!changes.retired.contains(&data_key(100)), "home still lists file 100: {:?}", changes.retired);
        assert!(changes.added.contains(&data_key(103)));
        assert!(changes.retired.contains(&root_key(&entry.root, &names).unwrap()), "shard 1's superseded root is retired");
    }

    /// SHARD-v2 §2, K11 (unrun): a merge that drops shard 1 from the root of roots while home re-admits its file retires shard
    /// 1's root and not the re-admitted file, which the record names as added.
    #[tokio::test]
    async fn a_merge_retires_the_merged_shard_s_root_and_not_the_files_home_readmits() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let (home, _, shard, entry) = split_images(&store, &names, &cache).await;
        let flushed = shard.step(Version(4), &flush(3, 4, 200)).unwrap().with_frontier(Version(4), Lsn(4));
        let shard_root = written(&flushed, &shard, &store).await;
        let listed = ShardRoot { root: shard_root, frontier: Version(4), through: Lsn(4), ..entry };
        let before = home.step(Version(5), &flush(2, 3, 104)).unwrap().with_shard_roots(vec![listed.clone()]).unwrap();
        let before_root = written(&before, &home, &store).await;
        // Home re-admits shard 1's file under its own name, and its root of roots lists no shard any more.
        let merged = before.step(Version(6), &flush(4, 5, 200)).unwrap().with_shard_roots(Vec::new()).unwrap();
        let root = written(&merged, &before, &store).await;

        let changes = crate::catalog::retirement::root_changes(&before, &merged, Some(before_root), &root, &names, store.as_ref())
            .await.unwrap();
        assert!(!changes.retired.contains(&data_key(200)), "home re-admitted file 200: {:?}", changes.retired);
        assert!(changes.added.contains(&data_key(200)));
        assert!(changes.retired.contains(&root_key(&shard_root, &names).unwrap()), "the merged shard's root is retired");
    }

    /// SHARD-v2 R4: a receiver that takes over its giver's files by reference (`with_catalog_id`, no copy) reaches each of
    /// them through its own root, by the same `ObjectRef` life edges the giver's root does, so a file a live receiver
    /// references is reachable and the giver's disposal cannot reclaim it.
    #[tokio::test]
    async fn a_receiver_that_adopted_its_givers_files_by_reference_reaches_them_through_its_own_root() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let names = rtdb_keys::memory::object_name_key();
        let giver_empty = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), registry(), store.clone(), names.clone(), Arc::clone(&cache));
        let giver = giver_empty.step(Version(3), &flush(0, 1, 100)).unwrap();
        let receiver = giver.with_catalog_id(shard_catalog_id(database_id(), ShardId(2)))
            .with_places(Some(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }])).unwrap()
            .with_shard_roots(Vec::new()).unwrap();
        let files = |root: ObjectName, graph: &BTreeMap<ObjectName, Vec<ObjectRef>>| {
            let mut pending = graph[&root].clone();
            let mut visited = BTreeSet::new();
            let mut files = Vec::new();
            while let Some(edge) = pending.pop() {
                if visited.insert(edge.name) {
                    match graph.get(&edge.name) {
                        Some(children) => pending.extend(children.iter().copied()),
                        None => files.push(edge),
                    }
                }
            }
            files.sort_by_key(|file| file.name);
            files
        };
        let giver = giver.write_delta(&giver_empty, Lsn(3)).unwrap();
        let receiver = receiver.write_delta(&receiver.empty_fork_image(), Lsn(3)).unwrap();
        let mut graph = giver.life_edges().unwrap();
        let giver_files = files(giver.root().unwrap().name, &graph);
        graph.extend(receiver.life_edges().unwrap());
        let receiver_files = files(receiver.root().unwrap().name, &graph);
        assert_eq!(giver_files, [output(100), output(1100)]);
        assert_eq!(receiver_files, giver_files, "the receiver's root holds an edge to every file the giver's root does");
    }

    #[tokio::test]
    async fn fold_metadata_reopens_a_catalog_without_a_read_floor() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(0));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
        let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache).await.unwrap();

        assert_eq!(reopened.fold().readable_from, None);
        assert_eq!(reopened.fold().read_floor(), Timestamp::MIN);
        assert_eq!(reopened.top_digest().unwrap(), root.digest);
        assert_eq!(reopened.tries(&table()).await.unwrap().files(), &[crate::catalog::file_meta(&l0(100)).unwrap()]);
    }

    #[tokio::test]
    async fn a_census_update_rewrites_only_its_continuation_path() -> Result<()> {
        use crate::census::RowSize;
        use rtdb_value::{id::Iid, time::Interval};

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let keys = rtdb_keys::memory::object_name_key();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
        let mut meta = DbHead::genesis([1; 16]);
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
            meta.census_fold_mut().put(row_id(n), &rtdb_value::id::TableRef::new("app", "rows"), b"x", at, valid, size)?;
        }
        let first = empty.with_head_image(&meta)?;
        assert!(first.write_delta(&empty, Lsn(1))?.pages.len() > 256);
        let root = written(&first, &empty, &store).await;
        let reopened = BoundedCatalog::install(root, store.clone(), keys, cache).await?;
        let mut meta = reopened.head_image()?.unwrap();
        assert_eq!(meta.census_aggregate().ungrouped().live_keys, 4096);

        meta.census_fold_mut().erase(row_id(4))?;
        let next = reopened.with_head_image(&meta)?;
        let delta = next.write_delta(&reopened, Lsn(2))?;
        assert!(delta.pages.len() < 32);
        assert_eq!(delta.life_edges()?.len(), delta.pages.len());
        let changes = reopened.changes_to(&next).await?;
        assert!(changes.retired_pages.len() < 32);
        assert_eq!(next.head_image()?.unwrap().census_aggregate().ungrouped().live_keys, 4095);
        Ok(())
    }

    #[tokio::test]
    async fn census_snapshot_roundtrips_multi_page_folds_and_refuses_unknown_formats() -> Result<()> {
        use crate::census::{CensusFold, RowSize};
        use rtdb_format::census::CensusRegister;
        use rtdb_value::{id::Iid, time::Interval};

        let unit_store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let raw_store: Arc<UnitStore> = Arc::clone(&unit_store);
        let keys = rtdb_keys::memory::object_name_key();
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
            census.put((Iid::MIN, Iid(iid)), &rtdb_value::id::TableRef::new("app", "rows"), b"k", at, valid, size)?;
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
        put_unit(&raw_store, &wrong_key, Bytes::from(wrong)).await;
        assert_eq!(catalog.read_census_snapshot(db, wrong_digest).await.unwrap_err().code.name, "rtdb.catalog/corrupt-page");
        Ok(())
    }

    #[tokio::test]
    async fn fold_metadata_and_sigma_cat_are_restored_by_install() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let meta = DbHead::genesis([1; 16]);
        let fold = FoldImage { intake_hw: 2, history_floor: 0, t_through: 5, external_intake: BTreeMap::from([("pg".into(), (4, 2))]),
            readable_from: Some(4), ..FoldImage::default() };
        let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap()
            .with_fold(fold).with_head_image(&meta).unwrap();
        assert!(first.root.head.pages.len() > 1, "metadata past the inline bound is a subtree of pages");
        assert_eq!(first.with_head_image(&meta).unwrap().write_delta(&first, Lsn(first.at().0)).unwrap().pages.len(), 1,
            "recording the same metadata again writes only the top page");
        let root = written(&first, &empty, &store).await;

        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.head_image().unwrap().unwrap().snapshots().unwrap(), meta.snapshots().unwrap(),
            "the installed head restores every register snapshot the image recorded");
        assert_eq!(installed.fold(), first.fold());
        assert_eq!(installed.fold_digest().unwrap(), first.fold_digest().unwrap(), "replay to the same image reproduces sigma_cat");
        assert_ne!(first.fold_digest().unwrap(), first.top_digest().unwrap());
        let raised = first.with_fold(FoldImage { history_floor: 1, ..first.fold().clone() });
        assert_ne!(raised.fold_digest().unwrap(), first.fold_digest().unwrap());
    }

    #[tokio::test]
    async fn admitted_schemas_are_restored_by_install_and_covered_by_sigma_cat() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let bare = DbHead::genesis([1; 16]);
        let inventory = crate::catalog::roots::host_inventory();
        let admission = bare.admitted_schemas().admissions(&inventory).unwrap().unwrap();
        let admitted = bare.admit_schemas(admission, &inventory).unwrap();
        let stepped = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        let without = stepped.with_head_image(&bare).unwrap();
        let with = stepped.with_head_image(&admitted).unwrap();
        assert_ne!(with.fold_digest().unwrap(), without.fold_digest().unwrap());

        let root = written(&with, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.head_image().unwrap().unwrap().admitted_schemas(), admitted.admitted_schemas());
        assert_eq!(installed.fold_digest().unwrap(), with.fold_digest().unwrap());
    }

    #[tokio::test]
    async fn a_root_is_named_by_the_cut_its_publish_names() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let catalog = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        assert!(catalog.write_delta(&empty, Lsn(TOP_PAGE_SEQ)).is_err());
        let delta = catalog.write_delta(&empty, Lsn(1)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
        let root = delta.root().unwrap();
        assert_eq!(root.name, root_name(database_id(), Lsn(1)), "the flush's cut names the root, below its own Publish");
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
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

    #[test]
    fn a_raise_lifts_the_history_floor_above_the_window_and_no_later_publish_lowers_it() {
        let day = std::time::Duration::from_secs(24 * 60 * 60);
        let micros = |days: i64| days * 24 * 60 * 60 * 1_000_000;
        let mut fold = FoldImage::default();
        fold.fold_publish(Timestamp(micros(10)), 7 * day, None);
        fold.fold_raise(Timestamp(micros(8)));
        assert_eq!(fold.read_floor(), Timestamp(micros(8)), "the raise lifts the floor past the window's");
        fold.fold_raise(Timestamp(micros(5)));
        assert_eq!(fold.read_floor(), Timestamp(micros(8)), "a lower raise never lowers it");
        fold.fold_publish(Timestamp(micros(11)), 7 * day, Some(Timestamp(micros(6))));
        assert_eq!(fold.read_floor(), Timestamp(micros(8)), "a later publish, pinned below, keeps the raised floor");
    }

    fn holds(bytes: &[u8], needle: &str) -> bool { bytes.windows(needle.len()).any(|window| window == needle.as_bytes()) }

    #[tokio::test]
    async fn the_top_page_and_fold_metadata_hold_no_names_and_each_name_resolves_through_the_schema_page() {
        use crate::meta::{BranchTable, IndexDefinition};
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let secret = TableRef::new("public", "secret_table");
        let definition = BranchTable {
            indexes: BTreeMap::from([("secret_index".to_owned(), IndexDefinition {
                name: "secret_index".into(), column: "secret_column".into(), additional_columns: Vec::new(),
            })]),
            ..BranchTable::default()
        };
        let meta = DbHead::genesis([1; 16])
            .define(secret.clone(), definition.clone(), Timestamp::MIN).unwrap()
            .fold_control(&crate::history::control_section(&crate::sections::HistoryPin {
                name: "secret_pin".into(), time: 0, expires: 1_000, after: None, original_at: None, cursor_started: None,
            }), 1).unwrap();
        let catalog = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![secret.clone()], at: Version(1) }).unwrap()
            .with_head_image(&meta).unwrap();
        let delta = catalog.write_delta(&empty, Lsn(1)).unwrap();
        let schema = catalog.root.schema_page.page.expect("a catalog with a table names its schema page");
        let valueless = rtdb_history::Entry::try_decode(&catalog.root.head.bytes).unwrap();
        assert!(valueless.sections().iter().all(|section| !crate::history::IndexHead::is_named_snapshot(section.family())),
            "the top page keeps no name-bearing register snapshot");
        assert!(valueless.section(crate::history::HeadCut::NAME).is_some(), "the top page records the head's cut");

        let names = ["secret_table", "secret_index", "secret_column", "secret_pin"];
        for (name, bytes) in &delta.pages {
            if *name == schema.name { continue; }
            for needle in names { assert!(!holds(bytes, needle), "only the schema page holds {needle}"); }
        }
        let (_, schema_bytes) = delta.pages.iter().find(|(name, _)| *name == schema.name).expect("the delta writes the schema page");
        for needle in names { assert!(holds(schema_bytes, needle), "the schema page holds {needle}"); }

        for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
        let installed = BoundedCatalog::install(delta.root().unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.tables().collect::<Vec<_>>(), [&secret], "the top page's oid resolves to the table's name");
        assert_eq!(installed.table_catalog().entry(&secret), catalog.table_catalog().entry(&secret));
        let restored = installed.head_image().unwrap().unwrap();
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let schema = sketched_into(&registry(), sketched(3, &[0x7eed_5eed]));
        let stats = schema.metadata(&table()).cloned();
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;

        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert_eq!(installed.table_catalog().metadata(&table()).cloned(), stats);
        let utf8 = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Utf8);
        assert_eq!(installed.table_catalog().contributed_type(&table(), "name"), utf8, "the planner's column type survives install");
        assert_eq!(installed.tries(&table()).await.unwrap().files().len(), 1);
        assert_eq!(installed.top_digest().unwrap(), root.digest);
    }

    #[tokio::test]
    async fn no_catalog_page_but_the_tables_sketch_page_holds_a_sketch() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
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

        let media = rtdb_unit_store::memory::MemoryUnits::new();
        let store = Arc::clone(media.writer());
        let names = rtdb_keys::memory::object_name_key();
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

        media.retire(&sketch).await.unwrap();
        let files = BoundedCatalog::reachable_files(root, store, names, &cache).await.unwrap();
        assert_eq!(files, vec![Arc::new(l0(100))]);
    }

    #[test]
    fn a_change_of_statistics_alone_renames_the_stats_page_and_keeps_the_schema_page() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let first = sketched_into(&registry(), sketched(3, &[1]));
        let catalog = empty.with_table_catalog(Arc::new(first.clone()));
        let next = catalog.with_table_catalog(Arc::new(sketched_into(&first, sketched(2, &[2]))));
        assert_eq!(next.root.schema_page.page, catalog.root.schema_page.page, "the column types are unchanged");
        assert_ne!(next.root.stats_page.page, catalog.root.stats_page.page);
        let oid = next.table_catalog().entry(&table()).unwrap().oid;
        let Some(SketchImage::Unsealed { name, bytes: Some(_) }) = next.sketches.get(&oid) else { panic!("the change names a sketch page to store") };
        assert!(name.seq < next.root.stats_page.page.unwrap().name.seq, "the sketch page is named ahead of the stats page");
        assert_eq!(next.write_delta(&catalog, Lsn(0)).unwrap_err().code.name, "rtdb.catalog/sketch-unsealed",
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

    async fn installed(root: ObjectRef, store: &Arc<UnitStore>) -> BoundedCatalog {
        BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap()
    }

    #[tokio::test]
    async fn every_replica_takes_a_sketch_pages_digest_from_the_root_its_writer_stored_it_for() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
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
        elsewhere.sketches.insert(oid(&table()), SketchImage::Unsealed { name: ObjectName { space: database_id().into(), seq: LEAF_PAGE_SEQ | 9_999 }, bytes: None });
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
            .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
        let replica = punctured(&base);
        let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2]))));
        assert!(pending.sketches_pending());
        assert_eq!(pending.with_sealed_sketches(store.as_ref()).await.unwrap_err().code.name, "rtdb.catalog/sketch-unreadable");
        assert!(pending.top_digest().is_err(), "the root's digest is refused, never a digest of nothing");
        let cleared = pending.without_pending_sketches();
        assert_eq!(cleared.with_sealed_sketches(store.as_ref()).await.unwrap().top_digest().unwrap(), cleared.top_digest().unwrap());
    }

    /// A writer of sealed units on a fresh memory leaf, with the leaf, which holds each unit only as stored.
    fn sealing_units() -> (Arc<rtdb_blob::memory::MemoryBlobStore>, Arc<rtdb_unit_store::unit_store::UnitStore>) {
        let leaf = rtdb_blob::memory::MemoryBlobStore::new("catalog-pages-sealing");
        let units = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        (leaf, rtdb_unit_store::memory::publisher(&units, rtdb_unit_store::memory::WRITER_LINEAGE))
    }

    /// Punctures every page of the unit `key` in the keyring that sealed it, from this node, which stops serving it at once.
    async fn puncture(units: &rtdb_unit_store::unit_store::UnitStore, key: &ObjectKey) {
        units.puncture_object(key, units.seal_of(key).await.unwrap()).await.unwrap();
    }

    #[tokio::test]
    async fn once_a_sketch_page_is_punctured_nothing_a_retained_root_holds_confirms_a_guessed_register() {
        let (_leaf, units) = sealing_units();
        let store: Arc<UnitStore> = Arc::clone(&units) as Arc<UnitStore>;
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let erased = sketched(3, &[0x7eed_5eed]);
        let guess = encode(&SketchPage { hlls: erased.hlls.clone() }).unwrap();
        let catalog = empty.with_table_catalog(Arc::new(sketched_into(&registry(), erased))).step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let install = || BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
        let base = install().await.unwrap();
        assert_eq!(base.table_catalog().metadata(&table()).unwrap().hlls, catalog.table_catalog().metadata(&table()).unwrap().hlls,
            "install reads the sealed page by the digest the root commits to");

        let key = base.sketch_page_key(oid(&table())).unwrap().unwrap();
        puncture(&units, &key).await;
        let confirms = |bytes: &[u8]| {
            let digest = sha256(&guess);
            bytes.windows(digest.len()).any(|window| window == digest) || bytes.windows(guess.len()).any(|window| window == &guess[..])
        };
        for object in store.list(None).await.unwrap() {
            if object.key == key { continue; }
            assert!(!confirms(&store.read_object(&object.key, ObjectRead::Whole).await.unwrap()), "{} confirms the guessed registers", object.key);
        }
        let reinstalled = install().await.unwrap();
        assert_eq!(reinstalled.top_digest().unwrap(), root.digest, "the root still installs to its digest");
        assert_eq!(reinstalled.table_catalog().metadata(&table()).unwrap().hlls, BTreeMap::new());
    }

    #[tokio::test]
    async fn install_verifies_each_sketch_page_it_fetches_concurrently_against_the_roots_digest() {
        let (leaf, units) = sealing_units();
        let store: Arc<UnitStore> = Arc::clone(&units) as Arc<UnitStore>;
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let tables = ["docs", "other", "archive", "still_live", "later"].map(|name| TableRef::new("public", name));
        let mut schema = registry();
        for (n, table) in tables.iter().enumerate() {
            schema = schema.fold(&BTreeMap::from([(table.clone(), sketched(n as i64 + 1, &[n as i32 + 1, -(n as i32) - 7]))])).unwrap()
                .with_sketches_changed(table);
        }
        let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let install = |fetches: usize| BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(),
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
        puncture(&units, &key(&tables[1])).await;
        let installed = install(3).await.unwrap();
        assert_eq!(installed.top_digest().unwrap(), root.digest, "a punctured page still installs to the root's digest");
        assert_eq!(installed.table_catalog().metadata(&tables[1]).unwrap().hlls, BTreeMap::new());
        assert_eq!(installed.table_catalog().metadata(&tables[2]).unwrap().hlls, catalog.table_catalog().metadata(&tables[2]).unwrap().hlls);

        use rtdb_blob::BlobStore as _;
        let tampered = rtdb_unit_store::unit_name::stored_key(&key(&tables[3])).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        let (stored, tag) = leaf.get_tagged(&tampered, &ctx).await.unwrap().expect("the sketch page is stored");
        let mut forged = stored.to_vec();
        *forged.last_mut().unwrap() ^= 1;
        assert!(leaf.delete_tagged(&tampered, &tag).await.unwrap());
        assert!(matches!(leaf.create(&tampered, Bytes::from(forged)).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
        assert!(install(3).await.is_err(), "a page whose stored bytes differ from the root's digest is refused, however it was fetched");
    }

    #[tokio::test]
    async fn a_renewed_oid_takes_its_tables_sketch_page_across_so_a_fresh_install_still_reads_the_sketches() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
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
        use crate::catalog::{DefinitionEvent, DefinitionKey, DefinitionRow};
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), TableCatalog::default(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
        let other = TableRef::new("public", "other");
        let allocated = TableCatalog::default().with_entries_for([table(), other.clone()]).unwrap();
        let held = allocated.entry(&other).unwrap().oid;
        let renewed = allocated.with_renewed_oids([&other]).unwrap();
        let catalog = empty.with_allocations_of(&renewed).unwrap().step(Version(2), &flush_of(renewed.entry(&table()).unwrap().oid, 0, 1, 100)).unwrap();
        let root = written(&catalog, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0))).await.unwrap();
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
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), TableCatalog::default(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
        assert_eq!(empty.step(Version(2), &flush(0, 1, 100)).unwrap_err(), CatalogRefusal(Decision::UnregisteredOid(oid(&table()))));
        assert_eq!(empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap_err(),
            CatalogRefusal(Decision::Unregistered(table())));
        let registered = empty.with_allocations_of(&registry()).unwrap();
        assert!(registered.step(Version(2), &flush(0, 1, 100)).is_ok(), "once the allocator gave it an oid, the table folds");
    }

    /// SHARD-v2 §5.1 §2 (R56): a never-placed head names no anchor table, so its top page ends where it ended before anchors
    /// had a page; a placed head's anchors go to a page the top page names, which an install restores into the head, and an
    /// unchanged table names no new page.
    #[tokio::test]
    async fn a_root_names_its_head_s_anchor_table_and_an_install_restores_it() {
        use crate::history::AnchorChange;
        use rtdb_value::id::Place;

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let keys = rtdb_keys::memory::object_name_key();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
        let never = DbHead::genesis([1; 16]);
        let bare = empty.with_head_image(&never).unwrap();
        assert!(bare.root.anchors.page.is_none() && bare.anchor_table().is_empty(), "a never-placed head names no anchor table");
        let delta = bare.write_delta(&empty, Lsn(0)).unwrap();
        let (_, top) = delta.pages.last().unwrap();
        let decoded = decode_top(top).unwrap();
        assert!(decoded.anchors.is_none());
        assert_eq!(bincode::serialize(&decoded).unwrap(), top.to_vec(), "nothing follows the positional fields at N = 1");

        let open = never.fold_anchor(&[1; 32], &AnchorChange::Register { place: Place::At([0x5a, 0x6b, 0x7c, 0x8d]) }).unwrap()
            .fold_anchor(&[2; 32], &AnchorChange::Register { place: Place::Home }).unwrap();
        let first = empty.with_head_image(&open).unwrap();
        assert!(first.root.anchors.page.is_some());
        assert_eq!(first.with_head_image(&open).unwrap().write_delta(&first, Lsn(first.at().0)).unwrap().pages.len(), 1,
            "an unchanged anchor table names no new page");
        let delta = first.write_delta(&empty, Lsn(first.at().0)).unwrap();
        assert_eq!(delta.life_edges().unwrap().len(), delta.pages.len(), "the anchor page is a child of the root");
        let root = written(&first, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), keys.clone(), Arc::clone(&cache)).await.unwrap();
        assert_eq!(installed.anchor_table().rows(), open.shard_placement().unit_scopes().anchors());
        let head = installed.head_image().unwrap().unwrap();
        assert_eq!(head.shard_placement().unit_scopes().anchors(), open.shard_placement().unit_scopes().anchors(),
            "the install restores the anchors the snapshot does not carry");
    }

    /// SHARD-v2 §5.1 §2 (R56, fork anchor): a fork child's catalog drops the parent's anchor-table page, frozen plans and all,
    /// so the child starts with no anchors and its root names none. (Unrun; fixture guessed from the sibling test.)
    #[tokio::test]
    async fn a_fork_child_s_catalog_drops_its_parent_s_anchor_table() {
        use crate::history::AnchorChange;
        use rtdb_value::id::Place;

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let keys = rtdb_keys::memory::object_name_key();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
        let frozen = DbHead::genesis([1; 16])
            .fold_anchor(&[1; 32], &AnchorChange::Register { place: Place::At([0x5a, 0x6b, 0x7c, 0x8d]) }).unwrap()
            .fold_anchor(&[1; 32], &AnchorChange::Erasing { plan: [7; 32], since_micros: 5 }).unwrap();
        let parent = empty.with_head_image(&frozen).unwrap();
        assert!(parent.root.anchors.page.is_some());
        let root = written(&parent, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), keys.clone(), Arc::clone(&cache)).await.unwrap();
        assert!(!installed.anchor_table().is_empty());

        let child = installed.reincarnate(SpaceId([4; 32]), Version(2));
        assert!(child.anchor_table().is_empty() && child.root.anchors.page.is_none(), "the child inherits no anchor page");
        assert!(child.head_image().unwrap().is_some_and(|head| head.shard_placement().unit_scopes().anchors().is_empty()),
            "the child's head restores no anchor");
        let localized = child.localize_fork_pages().await.unwrap();
        assert!(localized.root.anchors.page.is_none(), "localizing renames no anchor page");
    }

    /// SHARD-v2 §5.1 §2 (R56): once a purged unit's live row is its tombstone, the owner's next root names a page that holds only
    /// the tombstone `{digest, closed, plan history}` and no place id; installing it gives a head whose anchor is the tombstone,
    /// while the older root, until it retires, still names the older page, which retires with it.
    #[tokio::test]
    async fn the_next_root_after_a_purge_names_a_tombstone_only_anchor_table() {
        use crate::history::AnchorChange;
        use rtdb_value::id::Place;

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let keys = rtdb_keys::memory::object_name_key();
        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
        let open = DbHead::genesis([1; 16])
            .fold_anchor(&[1; 32], &AnchorChange::Register { place: Place::At([0x5a, 0x6b, 0x7c, 0x8d]) }).unwrap()
            .fold_anchor(&[2; 32], &AnchorChange::Register { place: Place::At([0x11, 0x22, 0x33, 0x44]) }).unwrap();
        let older = written(&empty.with_head_image(&open).unwrap(), &empty, &store).await;
        let installed = BoundedCatalog::install(older, store.clone(), keys.clone(), Arc::clone(&cache)).await.unwrap();

        let compacted = installed.head_image().unwrap().unwrap()
            .fold_anchor(&[1; 32], &AnchorChange::Erasing { plan: [9; 32], since_micros: 1 }).unwrap()
            .fold_anchor(&[1; 32], &AnchorChange::Close { plan: [9; 32], at: 4 }).unwrap()
            .fold_anchor(&[1; 32], &AnchorChange::Compact).unwrap();
        let tombstones = compacted.shard_placement().unit_scopes().tombstones();
        assert_eq!(installed.anchor_table().compactable(&tombstones).count(), 1, "the root still holds the purged unit's places");

        let next = installed.with_head_image(&compacted).unwrap();
        let delta = next.write_delta(&installed, Lsn(5)).unwrap();
        assert_eq!(delta.life_edges().unwrap().len(), delta.pages.len());
        for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
        let (_, page) = delta.pages.iter().find(|(name, _)| Some(*name) == next.root.anchors.page.map(|page| page.name)).unwrap();
        assert!(!page.windows(4).any(|window| window == [0x5a, 0x6b, 0x7c, 0x8d]), "the purged unit's place id is gone");
        assert!(page.windows(4).any(|window| window == [0x11, 0x22, 0x33, 0x44]), "another unit's registration stays");

        let current = BoundedCatalog::install(delta.root().unwrap(), store.clone(), keys.clone(), Arc::clone(&cache)).await.unwrap();
        let row = &current.anchor_table().rows()[&[1; 32]];
        assert!(row.places.is_empty() && row.children.is_empty() && row.parent.is_none() && row.erasing.is_none(), "{row:?}");
        assert_eq!((row.closed, row.plans.clone(), row.compacted), (Some(4), vec![[9; 32]], true));
        assert_eq!(current.anchor_table().compactable(&tombstones).count(), 0, "the current root holds only the tombstone");
        let restored = current.head_image().unwrap().unwrap();
        assert_eq!(restored.shard_placement().unit_scopes().anchor(&[1; 32]), tombstones.get(&[1; 32]));

        let retained = BoundedCatalog::install(older, store.clone(), keys.clone(), Arc::clone(&cache)).await.unwrap();
        assert_eq!(retained.anchor_table().compactable(&tombstones).count(), 1, "an older root keeps its page until it retires");
        let changes = installed.changes_to(&next).await.unwrap();
        assert!(changes.retired_pages.contains(&installed.store.key(installed.root.anchors.page.unwrap()).unwrap()),
            "the older page retires with the root that names it");
    }

    #[test]
    fn an_owned_table_install_would_refuse_is_never_registered() {
        let unsupported = TableRef::new("rtdb_owned_v1", "unsupported");
        assert!(TableCatalog::default().with_entries_for([unsupported]).is_err());
    }
}
