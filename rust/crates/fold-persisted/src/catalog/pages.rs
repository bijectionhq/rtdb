//! The paged Merkle catalog (3-storage-engine §2.7). A top page holds the fold image, the head's value-free register
//! snapshots (Pass B §3.4), the references of the schema and stats pages and, per table oid, the `TableCat` scalars and the reference of its table
//! page; a table page lists its leaf pages by IID partition prefix; a leaf page holds that prefix's `live` and `life`
//! entries. Every reference carries its page's digest, so `σ_cat` is the top page's digest.
//!
//! Names are values (a schemaless document's keys become column names), so the top, table and leaf pages hold none:
//! table, column and index names, column types, table definitions and pin names live only in the
//! schema image, sliced into catalog pages sealed like any other. So the head's register snapshots that carry names (lineage with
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
//! names the page ([`BoundedCatalog::for_publication`]).
//! Each schema slice keeps its name until its bytes change, independently of statistics.
//! The top authenticates one series subtree for the manifest and value directory. Value pages open on demand.
//!
//! Page names come from a counter in the top page, so a delta is exactly the pages named since the previous image.
//! Leaf and table pages use `LEAF_PAGE_SEQ`'s subspace of the database id's names and top pages `TOP_PAGE_SEQ`'s, keyed
//! by the `through` of the `RootPublish` that names them ([`root_name`]); data files must not be named in either.
//! A top page is stored under its digest as well ([`root_key`]), since a catalog-only publish names a second root at
//! the same `through`; the name carries the digest keyed by the lineage's [`ObjectNameKey`], so it confirms no guess at
//! the page's plaintext.
//! Every page a publish writes is sealed under that root's own publication keyring, so no page is ever re-sealed.
//!
//! A placed catalog binds its runtime's critical reference section to the same top-page digest.

use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use imbl::OrdMap;
use rtdb_catalog::{PublishRecord, proto::publication};
use rtdb_blob::key::ObjectKey;
use rtdb_format::trie::FileMeta;
use {
    rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, ordered::StructFields, id::TableRef, timestamp::Timestamp, coord::{Lsn, Version}},
    rtdb_keys::lineage::ObjectNameKey,
    rtdb_value::object::{ObjectName, ObjectRef}, rtdb_value::coord::SpaceId, rtdb_value::hash::Digest,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use rtdb_catalog::{Decision, NoSuccessors, Successors};
use super::{BoundedCatalogDecision, CatalogRefusal};
use crate::history::HeadWitness;

use rtdb_catalog::publish::{CatalogEvent, Leaf, Life, LiveFile, TableCat, TableLeaves};
use rtdb_fold_core::publish::{accepts_erase_position, covers_cut};
use rtdb_catalog::{SketchDrop, SketchGeneration, TableCatalog};

mod absorb_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pages_step;
pub mod publication_view;
pub mod read;
mod root;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod address;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head;
mod head_memory;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk;
mod extension;
mod census_pages;
mod series;
mod series_catalog;
pub(crate) use series::SeriesPages;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_shape;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept_page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_age;
mod section_sizes;
mod sketch_images;
mod tables;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tables_step;


use read::{PageCache, PageStore};
use pages_step::TopTail;
use root::RootImage;
#[cfg(any(test, feature = "test-support"))]
use walk::TopDependencies;
use sketch_images::{SketchImages, TopSketch};
#[cfg(any(test, feature = "test-support"))]
use sketch_images::SketchPage;
pub use head_memory::HeadMemory;
pub use section_sizes::{RootPage, RootSection, SectionSizes};
pub use tables::PublicationPages;
use tables::{Scalars, TableBody, TableSlot, TopTable, TopTables};

pub use super::readback::LEAF_PAGE_SEQ;
#[cfg(test)]
use super::readback::TOP_PAGE_SEQ;
const PAGE_FORMAT: u32 = 36;
const RETIRED_MASKED_FORMAT: u32 = 28;
const RETIRED_EXTENSION_FORMAT: u32 = 29;

fn object_key(path: String) -> Result<ObjectKey> {
    ObjectKey::new(path).map_err(|error| Anomaly::from_code(crate::errors::PAGE_KEY, error.to_string()))
}

/// The shared directory for publication, admission recovery and collection.
pub fn page_directory(space: SpaceId) -> Result<ObjectKey> {
    object_key(address::prefix(&space.0, String::with_capacity(address::DIRECTORY_BYTES)))
}

fn is_top(name: &ObjectName) -> bool { super::readback::top(name.seq) }

/// The object key a leaf, table or fold-metadata page is stored under; a top page's is [`root_key`].
pub fn page_key(name: &ObjectName) -> Result<ObjectKey> {
    if is_top(name) {
        return Err(Anomaly::from_code(crate::errors::TOP_PAGE_KEY, "A top page is stored under its digest"));
    }
    object_key(address::key(
        &name.space.bytes(), name.seq, None, String::with_capacity(address::CHILD_BYTES),
    ))
}

/// The object key the top page `root` names is stored under, in the lineage `names` keys.
pub fn root_key(root: &ObjectRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if !is_top(&root.name) {
        return Err(Anomaly::from_code(crate::errors::ROOT_NAME, "A catalog root is named in the top-page subspace"));
    }
    object_key(address::key(
        &root.name.space.bytes(), root.name.seq, Some(&names.name(&root.digest)), String::with_capacity(address::TOP_BYTES),
    ))
}

fn stored_key(page: PageRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if is_top(&page.name) { root_key(&page.edge(), names) } else { page_key(&page.name) }
}

/// Encode a physical cut in the top-page subspace. The reader checks the inverse
/// against the full published cut before opening the object.
pub fn root_name(database_id: SpaceId, through: Lsn) -> ObjectName {
    ObjectName { space: database_id.into(), seq: super::readback::sequence(through.0) }
}

/// The database id a database's catalog pages are named under.
pub fn database_id(database: uuid::Uuid) -> SpaceId {
    rtdb_value::coord::SpaceId::catalog(database.into())
}

/// The top page address and digest recorded for a database root.
pub fn root_ref(db_id: uuid::Uuid, through: Lsn, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(database_id(db_id), through), digest }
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
    /// The seal of each retired object that the earlier image records as sealed.
    pub retired_seals: BTreeMap<ObjectName, rtdb_keys::names::UnitSeal>,
    pub added_pages: BTreeSet<ObjectKey>,
    pub added_objects: BTreeSet<ObjectName>,
}

/// A table's page and its leaf pages.
fn table_pages(slot: Option<&TableSlot>, body: Option<&TableBody>) -> BTreeSet<PageRef> {
    slot.map(|slot| slot.page).into_iter()
        .chain(body.into_iter().flat_map(|body| body.leaves.values().copied()))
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
        self.pages.iter().map(|(name, bytes)| {
            let key = if is_top(name) {
                root_key(&ObjectRef { name: *name, digest: sha256(bytes) }, &self.names)?
            } else {
                page_key(name)?
            };
            Ok((key, bytes.clone()))
        }).collect()
    }

    /// Direct edges of the pages written by this delta, authenticated by their recorded parent references.
    #[cfg(any(test, feature = "test-support"))]
    pub fn life_edges(&self) -> Result<BTreeMap<ObjectName, Vec<ObjectRef>>> {
        let Some(root) = self.root() else { return Ok(BTreeMap::new()) };
        let pages: BTreeMap<_, _> = self.pages.iter().map(|(name, bytes)| (*name, bytes)).collect();
        if pages.len() != self.pages.len() {
            return Err(corrupt("A catalog delta repeats a page name"));
        }
        let top = delta_top(&pages, PageRef::from(root))?
            .ok_or_else(|| corrupt("A catalog delta does not contain its root"))?;
        if top.extension_refs.is_some() { return Err(extension::missing_admission()); }
        top.require_distinct_table_oids()?;
        let dependencies = top.dependencies();
        let mut edges = BTreeMap::new();
        edges.insert(root.name, dependencies.children().into_iter().map(PageRef::edge).collect());
        collect_delta_root_edges(&pages, &dependencies, &mut edges)?;
        collect_delta_table_edges(&pages, &dependencies.tables, &mut edges)?;
        if edges.len() != pages.len() {
            return Err(corrupt("A catalog delta contains a page outside its root"));
        }
        Ok(edges)
    }
}

#[cfg(any(test, feature = "test-support"))]
fn collect_delta_root_edges(
    pages: &BTreeMap<ObjectName, &Bytes>,
    dependencies: &TopDependencies<PageRef>,
    edges: &mut BTreeMap<ObjectName, Vec<ObjectRef>>,
) -> Result<()> {
    if let Some(census) = dependencies.census {
        census_pages::CensusPages::life_edges(census, pages, edges)?;
    }
    for (slot, page) in dependencies.meta.iter().enumerate() {
        if let Some(raw) = delta_bytes(pages, *page)? {
            head::decode(raw, slot, dependencies.meta.len())
                .ok_or_else(|| corrupt("A checkpoint register page has a noncanonical extent"))?;
            edges.insert(page.name, Vec::new());
        }
    }
    collect_delta_aux_edges(pages, dependencies, edges)
}

#[cfg(any(test, feature = "test-support"))]
fn collect_delta_aux_edges(
    pages: &BTreeMap<ObjectName, &Bytes>,
    dependencies: &TopDependencies<PageRef>,
    edges: &mut BTreeMap<ObjectName, Vec<ObjectRef>>,
) -> Result<()> {
    let mut schema = Some(Vec::new());
    for (slot, &page) in dependencies.schema.iter().enumerate() {
        let Some(bytes) = delta_bytes(pages, page)? else {
            // Unchanged slices are in the base root. Only a full delta can decode the entire entry.
            schema = None;
            continue;
        };
        root::require_schema_extent(slot, dependencies.schema.len(), bytes.len())?;
        if let Some(all) = &mut schema { all.extend_from_slice(bytes); }
        edges.insert(page.name, Vec::new());
    }
    if let Some(bytes) = schema.filter(|bytes| !bytes.is_empty()) { decode_schema(&bytes)?; }
    if let Some(page) = dependencies.stats && delta_page::<StatsPage>(pages, page)?.is_some() {
        edges.insert(page.name, Vec::new());
    }
    for &page in &dependencies.series {
        series_catalog::SeriesCatalog::life_edges(page, pages, edges)?;
    }
    for &page in &dependencies.sketches {
        if delta_page::<SketchPage>(pages, page)?.is_some() {
            edges.insert(page.name, Vec::new());
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
fn collect_delta_table_edges(
    pages: &BTreeMap<ObjectName, &Bytes>,
    tables: &[PageRef],
    edges: &mut BTreeMap<ObjectName, Vec<ObjectRef>>,
) -> Result<()> {
    for &table in tables {
        let Some(bytes) = delta_bytes(pages, table)? else { continue };
        let page = decode_table(table, bytes)?;
        edges.insert(table.name, page.leaves.iter().map(|(_, leaf)| leaf.edge()).collect());
        for (_, leaf) in page.leaves {
            let Some(page): Option<LeafPage> = delta_page(pages, leaf)? else { continue };
            edges.insert(leaf.name, page.life_edges()?);
        }
    }
    Ok(())
}

/// Fold metadata the top page carries beside the per-table catalog, and which `σ_cat` binds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldImage {
    /// The highest retry floor a folded merge reclaimed receipts under, in microseconds; `None` before any. It outlives
    /// the merges' own records, which the log trims, so an image whose head folded a lower floor is always refused.
    /// See [`FoldImage::reclaimed_within`].
    reclaimed_through: Option<i64>,
    /// The history floor folded from the roots published before this image. See [`FoldImage::read_floor`].
    floor: floor_step::CatalogFloor,
    /// The version the image covers, where it differs from the log position its root covers: only a split stream's
    /// can (SHARD-v1 §8). `None` reads as that position, see [`FoldImage::frontier`]. The top page carries it after
    /// its positional fields, so it is skipped here.
    #[serde(skip)]
    pub frontier: Option<Version>,
}

impl FoldImage {
    /// The version the image covers, for a root covering the log position `through`.
    pub fn frontier(&self, through: Lsn) -> Version {
        Version(pages_step::frontier_at(self.frontier.map(|version| version.0), through.0))
    }

    /// The image recording that its root covers the version `frontier` at the log position `through`: recorded only
    /// where the two differ, so the image of a database of one stream records nothing.
    pub fn with_frontier(&self, frontier: Version, through: Lsn) -> Self {
        Self { frontier: pages_step::distinct_frontier(frontier.0, through.0).map(Version), ..self.clone() }
    }

    /// The history floor: the earliest system time from which the database's files still hold every version, and so
    /// the earliest a read below the head is served at and the earliest a definition may still be resolved at.
    /// This is the only place the floor is read. No step of `CatalogFloor` lowers it.
    /// It is a function of `RootPublish`, `HistoryWindow` and `HistoryFloorRaised` records alone, never of a clock or a
    /// replica's retained log, so writer, followers and roots agree on it. Compaction's drop test is to read it too.
    pub fn read_floor(&self) -> Timestamp { Timestamp(self.floor.at()) }

    fn checkpoint_floor(&mut self) { self.floor.record(); }

    /// Whether an image of this fold records its whole floor. The floor raised since the last image is on no page.
    fn records_floor(&self) -> bool { self.floor.is_recorded() }

    /// Folds the `RootPublish` of a root through `t_through` under the history window `window` and the oldest pin `pin`
    /// then in force: the floor rises to `t_through - window`, or to the pin when that is lower, and never falls, so
    /// widening the window cannot reach back below a definition already evicted, and a pin stops it rising past the
    /// pin's time. The writer counts the commit that stood as the window opened among the pins, through the root's reader
    /// lease, so the floor stays at that commit for as long as its state stood within the window.
    pub fn fold_publish(&mut self, t_through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>) {
        let window = pages_step::window_micros_i64(window.as_micros());
        let cut = pages_step::saturating_sub_nonneg_i64(t_through.0, window);
        self.floor.raise(floor_step::trailing(cut, pin.map(|pin| pin.0)));
    }

    /// Folds a `HistoryFloorRaised` whose batch's system time is `time`: the floor rises to `time` and never falls, so
    /// from the record on no read below it is served, and the next root that publishes it lets collection go below it.
    /// The writer clamped the raise below every live pin before it logged it, so no pin is consulted here.
    pub fn fold_raise(&mut self, time: Timestamp) {
        self.floor.raise(time.0);
    }

    /// Folds a merge that reclaimed the receipts whose retries were over at `floor`.
    pub(super) fn fold_reclaimed(&mut self, floor: Timestamp) {
        let mut reclaimed = HeadWitness(self.reclaimed_through.map(Timestamp));
        reclaimed.witness(floor);
        self.reclaimed_through = reclaimed.0.map(|floor| floor.0);
    }

    /// Whether `retry_floor`, the bound a head folded, covers every floor a merge of this image reclaimed under. Below
    /// one, the head would report a reclaimed key absent and could decide it a second time.
    pub fn reclaimed_within(&self, retry_floor: Option<Timestamp>) -> bool {
        HeadWitness(retry_floor).covers(HeadWitness(self.reclaimed_through.map(Timestamp)))
    }
}

/// Bincode stores the object space, little-endian sequence and full digest inline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "(Digest, u64, Digest)", into = "(Digest, u64, Digest)")]
struct PageRef { name: ObjectName, digest: Digest }

impl From<(Digest, u64, Digest)> for PageRef {
    fn from((space, seq, digest): (Digest, u64, Digest)) -> Self {
        Self { name: ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes(space), seq }, digest }
    }
}

impl From<PageRef> for (Digest, u64, Digest) {
    fn from(page: PageRef) -> Self { (page.name.space.bytes(), page.name.seq, page.digest) }
}

impl From<ObjectRef> for PageRef {
    fn from(reference: ObjectRef) -> Self {
        Self { name: reference.name, digest: reference.digest }
    }
}

impl PageRef {
    /// Each directory is written after its same-space children.
    fn require_directory<K: Ord>(self, rows: &[(K, Self)]) -> Result<()> {
        let sorted = rows.is_sorted_by(|(left, _), (right, _)| left < right);
        if !sorted {
            return Err(corrupt("A catalog directory is not in canonical key order"));
        }
        let all_nested = rows.iter().all(|(_, child)| crate::catalog::readback::nested(
            self.name.seq, child.name.space == self.name.space, child.name.seq,
        ));
        if !pages_step::directory_is_valid(sorted, all_nested) {
            return Err(corrupt("A catalog directory names an invalid or unissued child"));
        }
        Ok(())
    }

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
    successors: Arc<dyn Successors>,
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
    sketches: ColumnSketches,
}

/// The stored registers of each column's sketch.
type ColumnSketches = BTreeMap<String, Vec<u8>>;

/// The sketches that an output's meta file brings are read, and nothing is changed.
impl rtdb_effects::plan::MayStop<Anomaly> for absorb_read::Ask<ColumnSketches> {}

/// The union of `held` and the sketches that one output carries.
fn joined(mut held: ColumnSketches, read: Option<ColumnSketches>) -> Result<ColumnSketches> {
    for (name, sketch) in read.into_iter().flatten() {
        let sketch = match held.get(&name) {
            Some(previous) => rtdb_format::catalog::entry::combine_hll_registers(previous, &sketch)?,
            None => sketch,
        };
        held.insert(name, sketch);
    }
    Ok(held)
}

impl AbsorbedSketches {
    pub fn sketches(&self) -> &BTreeMap<String, Vec<u8>> { &self.sketches }
}

/// One file read from a table's catalog, with its original identity and current descriptor.
#[derive(Debug)]
pub struct CatalogFile {
    pub meta: FileMeta,
    pub descriptor: Arc<publication::File>,
    pub(crate) metadata_followed: bool,
    /// The erases whose patches `descriptor` reads the file through.
    pub(crate) patched_by: rtdb_catalog::PatchedBy,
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
    /// Whether this admission predates the table's latest erase.
    pub tainted: bool,
}

impl CatalogFile {
    /// Whether an erase took rows out of the file since it was published. An erase leaves no patch in a file that held none.
    pub fn is_patched(&self) -> bool { !self.patched_by.is_empty() }
}

/// The live files of a table, each with its admission and read evidence.
#[derive(Debug)]
pub struct TableTries {
    table: TableRef,
    files: Vec<CatalogFile>,
    last_erase: Option<Version>,
}

impl TableTries {
    #[allow(clippy::indexing_slicing, reason = "A leaf holds a lifetime for each live file: a stored page without one is refused, and a publication admits both together.")]
    fn of(table: &TableRef, body: Option<&TableBody>, last_erase: Option<Version>, own: SpaceId) -> Self {
        let files = body.into_iter().flat_map(|body| body.cat.leaves.by_prefix().values()).flat_map(|leaf| {
            leaf.live.iter().map(move |(name, file)| {
                let life = &leaf.life[name];
                let admitted = life.admitted_in(own);
                CatalogFile {
                    meta: file.meta().clone(), descriptor: Arc::clone(file.descriptor()),
                    metadata_followed: false, patched_by: rtdb_catalog::PatchedBy::new(),
                    first: life.first, admitted, source_catalog: life.source_catalog, producer: life.producer,
                    capped_at: life.capped_at(own, file),
                    tainted: pages_step::file_is_tainted(admitted.0, last_erase.map(|e| e.0)),
                }
            })
        }).collect();
        Self { table: table.clone(), files, last_erase }
    }

    async fn follow(mut self, successors: &dyn Successors) -> Result<Self> {
        for file in &mut self.files {
            let rtdb_catalog::FollowedFile { file: descriptor, patched_by } = successors.follow(&file.descriptor).await?;
            descriptor.require_held_unit_evidence(&self.table)?;
            file.metadata_followed = file.descriptor.metadata != descriptor.metadata;
            file.descriptor = descriptor;
            file.patched_by = patched_by;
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
        Self { store: PageStore { objects: store, names, codec: &crate::BaseHead, memory: None }, root: RootImage::empty(database_id), schema: Arc::new(schema),
            sketches: SketchImages::default(), tables: TopTables::default(), cache,
            successors: Arc::new(NoSuccessors), absorbed: None }
    }

    /// This catalog, and every one derived from it, with `memory` paying for what its root keeps in memory.
    pub(crate) fn charged_to(&self, memory: Arc<HeadMemory>) -> Self {
        let mut next = self.clone();
        next.store.memory = Some(memory);
        next
    }

    pub(crate) fn using_head_codec(&self, codec: &'static dyn crate::HeadExtension) -> Self {
        let mut next = self.clone();
        next.store.codec = codec;
        next
    }

    pub(crate) fn head_codec(&self) -> &'static dyn crate::HeadExtension { self.store.codec }

    /// Count all previous attempts at the destination, including names with
    /// no remaining bytes. The counter alone suffices at full capacity.
    pub(super) async fn admitted(&self, destination: &UnitStore) -> Result<(u64, u64)> {
        let base = self.root.next_page;
        if !super::readback::valid_count(base) {
            return Err(super::decision::PageLimit.into());
        }
        if !super::readback::representable(base) {
            return Ok((base, 0));
        }
        // Once started, finish the listing and propagate even a late failure.
        let directory = page_directory(self.database_id())?;
        let inventory = destination.fold_admission_names(&directory, (base, 0), |state, name| {
            address::reservation(directory.as_str().as_bytes(), name.as_str().as_bytes(), state)
        }).await?;
        Ok(inventory)
    }

    /// Clear the projected contents while keeping this namespace's allocation history.
    /// A writerless boundary can share its database with an earlier retained root.
    /// A concurrent creator can still win after discovery, so immutable collisions remain fatal.
    pub async fn empty_projection(&self, destination: Arc<UnitStore>) -> Result<Self> {
        let (next, _) = self.admitted(&destination).await?;
        let mut empty = Self::empty(
            self.database_id(), self.schema.for_filtered_fork(), destination,
            self.store.names.clone(), Arc::clone(&self.cache),
        );
        empty.root.version_line = self.root.version_line;
        empty.root.next_page = next;
        Ok(empty)
    }

    /// Seeds a fork's new table from the file built at its birth cut.
    pub fn with_fork_file(&self, table: &TableRef, file: publication::File, row_count: u32) -> Result<Self> {
        let mut next = self.with_table_catalog(Arc::new(self.schema.with_fork_row_count(table, i64::from(row_count))))?;
        file.require_held_unit_evidence(table)?;
        let file = LiveFile::new(file)?;
        let name = file.meta().object.name;
        let at = self.at();
        let life = Life { admitted: at, removed: None, first: Version(1), producer: self.database_id(), source_catalog: self.root.version_line };
        let leaf = Leaf { live: OrdMap::unit(name, file), life: OrdMap::unit(name, life) };
        let cat = TableCat { leaves: TableLeaves::from_pages(OrdMap::unit(Vec::new(), Arc::new(leaf)))?, flushed: at, ..TableCat::default() };
        next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache)?;
        Ok(next)
    }

    /// This rebuilt catalog with the latest erase `source` recorded on each of its tables, with or without a rebuilt file.
    /// The rebuilt files hold no erased row. An erase above this catalog's position is refused, since every file here would
    /// count as admitted before it.
    pub fn with_erases_of(&self, source: &BoundedCatalog) -> Result<Self> {
        let mut next = self.clone();
        for table in source.tables() {
            let Some(erase) = source.last_erase(table) else { continue };
            if pages_step::erase_exceeds_catalog(erase.0, self.at().0) {
                return Err(Anomaly::from_code(crate::errors::REBUILT_BEFORE_ERASE, format!(
                    "Table {table} was erased at {}, after the position {} its files are rebuilt at", erase.0, self.at().0)));
            }
            next.tables.ensure_table(table, &mut next.root)?;
            next.tables.edit_scalars(table, |scalars| Scalars {
                last_erase: Some(Version(pages_step::max_optional_erase(scalars.last_erase.map(|v| v.0), erase.0))),
                ..scalars
            });
        }
        Ok(next)
    }

    /// What `next`, a later image of this catalog or of a fork child reincarnated from it, no longer reaches of what this
    /// image reaches, and what it reaches that this image does not. Neither image's own top page is named.
    /// Both images' pages must be stored. Only the tables whose table page differs are loaded, so the cost follows what
    /// changed between the two rather than the size of the catalog.
    pub async fn changes_to(&self, next: &BoundedCatalog) -> Result<CatalogChanges> {
        let mut changes = CatalogChanges::default();
        self.record_fixed_page_changes(next, &mut changes)?;
        self.record_census_page_changes(next, &mut changes)?;
        for table in self.tables.changed_pages(&next.tables) {
            self.record_table_changes(next, table, &mut changes).await?;
        }
        Ok(changes)
    }

    fn record_fixed_page_changes(&self, next: &BoundedCatalog, changes: &mut CatalogChanges) -> Result<()> {
        let fixed = |catalog: &BoundedCatalog| -> BTreeSet<PageRef> {
            catalog.root.pages().chain(catalog.sketches.pages()).collect()
        };
        let (before, after) = (fixed(self), fixed(next));
        for page in before.difference(&after) {
            changes.retired_pages.insert(self.store.key(*page)?);
        }
        for page in after.difference(&before) {
            changes.added_pages.insert(next.store.key(*page)?);
        }
        Ok(())
    }

    fn record_census_page_changes(&self, next: &BoundedCatalog, changes: &mut CatalogChanges) -> Result<()> {
        let mut removed = BTreeSet::new();
        let mut added = BTreeSet::new();
        self.root.census.changes(&next.root.census, &mut removed, &mut added);
        for page in removed {
            changes.retired_pages.insert(self.store.key(page)?);
        }
        for page in added {
            changes.added_pages.insert(next.store.key(page)?);
        }
        Ok(())
    }

    async fn record_table_changes(
        &self,
        next: &BoundedCatalog,
        table: &TableRef,
        changes: &mut CatalogChanges,
    ) -> Result<()> {
        let (was, is) = (self.tables.get(table), next.tables.get(table));
        let was_body = if was.is_some() { self.load_resident(table).await? } else { None };
        let is_body = if is.is_some() { next.load_resident(table).await? } else { None };
        let (was_pages, is_pages) = (table_pages(was, was_body.as_deref()), table_pages(is, is_body.as_deref()));
        for page in was_pages.difference(&is_pages) {
            changes.retired_pages.insert(self.store.key(*page)?);
        }
        for page in is_pages.difference(&was_pages) {
            changes.added_pages.insert(next.store.key(*page)?);
        }
        record_table_object_diffs(was_body.as_deref(), is_body.as_deref(), changes);
        Ok(())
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
    /// This catalog with the history floor and the reclaimed bound of `source`, whose rows its files are rebuilt from: they
    /// hold no version that the files of `source` had dropped.
    pub fn with_history_of(&self, source: &BoundedCatalog) -> Self { self.with_fold(source.root.fold.clone()) }

    pub(crate) fn with_fold(&self, fold: FoldImage) -> Self {
        let mut next = self.clone();
        next.root.fold = fold;
        next
    }

    /// The catalog recording that the root it is published as covers the version `frontier` at the log position
    /// `through`; at N = 1 the two are equal and nothing is recorded.
    pub fn with_frontier(&self, frontier: Version, through: Lsn) -> Self { self.with_fold(self.root.fold.with_frontier(frontier, through)) }

    /// The version this catalog's image covers, what image completeness compares against: the frontier its image
    /// records, or else the version of the position it folded through, which at N = 1 is that position.
    pub fn frontier(&self) -> Version { self.root.fold.frontier(Lsn(self.root.at.0)) }

    /// The same image, whose [`BoundedCatalog::tries`] follows `successors` for the reading database.
    pub fn with_successors(&self, successors: Arc<dyn Successors>) -> Self { Self { successors, ..self.clone() } }

    /// The successors [`BoundedCatalog::tries`] follows.
    pub fn successors(&self) -> &Arc<dyn Successors> { &self.successors }

    /// This catalog with the oids `allocated` gave since it was folded, by the transactions its head has staged, so a
    /// table's oid is the one its first transaction took rather than one a `Publish` would allocate.
    /// The staged cut also supplies the complete set of index declarations in force.
    pub fn with_allocations_of(&self, staged: &TableCatalog) -> Result<Self> {
        let schema = match self.schema.adopt_allocations_and_indexes_if_changed(staged)? {
            Some(adopted) => self.pruned(Arc::new(adopted)),
            None => self.pruned(Arc::clone(&self.schema)),
        };
        if pages_step::schema_unchanged(Arc::ptr_eq(&schema, &self.schema), schema == self.schema) {
            return Ok(self.clone());
        }
        let mut next = Self { schema, ..self.clone() };
        next.rename_registry_pages(&self.schema)?;
        Ok(next)
    }

    pub fn with_table_catalog(&self, schema: Arc<TableCatalog>) -> Result<Self> {
        let mut next = Self { schema: self.pruned(schema), ..self.clone() };
        next.rename_registry_pages(&self.schema)?;
        Ok(next)
    }

    fn rename_registry_pages(&mut self, previous: &TableCatalog) -> Result<()> {
        self.root.rename_schema(&self.schema)?;
        if let Some(schema) = self.sketches.rename(previous, &self.schema, &mut self.root)? {
            self.schema = Arc::new(schema);
        }
        self.root.rename_stats(&self.schema)?;
        Ok(())
    }

    pub fn retired_at(&self, record: &PublishRecord, at: Version) -> bool {
        self.published_table(record).ok().and_then(|table| self.tables.table_cat(table, &self.store, &self.cache).ok())
            .is_some_and(|cat| record.publication().inputs.iter().all(|input|
                cat.life_of(input).is_some_and(|life| life.removed == Some(at))))
    }

    /// Admits a new publication before the writer appends it. Horizon jobs name all retained files live at their base.
    pub fn decide(&self, at: Version, record: &PublishRecord) -> BoundedCatalogDecision {
        let publication = record.publication();
        let (table, cat) = match self.published_table(record)
            .and_then(|table| Ok((table, self.tables.table_cat(table, &self.store, &self.cache)?)))
        {
            Ok(found) => found,
            Err(refusal) => return refusal.0,
        };
        let decision = cat.decide(at, self.root.database_id, record);
        if pages_step::horizon_check_needed(decision == Decision::Applied, publication.horizon.is_some())
            && let Some(name) = cat.life().filter(|(name, life)| {
                covers_cut(life.admitted_in(self.root.database_id), life.removed, publication.base_version())
                    && !publication.inputs.contains(name)
            }).map(|(name, _)| *name).min()
        {
            return Decision::HorizonInputMissing(name).into();
        }
        decision.into()
    }

    /// [`TableCat::unaccounted`] of `record`'s table, under the reasons `others` gives for it.
    pub(crate) fn unaccounted(
        &self, record: &PublishRecord, others: impl Fn(&TableRef, Version, bool) -> rtdb_catalog::account::Grants,
    ) -> std::result::Result<Option<Decision>, CatalogRefusal> {
        let table = self.published_table(record)?;
        let cat = self.tables.table_cat(table, &self.store, &self.cache)?;
        Ok(cat.unaccounted(self.root.database_id, record, |capped_at, erase| others(table, capped_at, erase)))
    }

    /// What this catalog records of the live file `name` of `record`'s table, as it was published.
    pub fn live_descriptor(&self, record: &PublishRecord, name: &ObjectName) -> Option<Arc<publication::File>> {
        let table = self.published_table(record).ok()?;
        let cat = self.tables.table_cat(table, &self.store, &self.cache).ok()?;
        cat.live_entry(name).map(|file| Arc::clone(file.descriptor()))
    }

    /// Folds `e` at `at`, the version of the record carrying it under the database's stream map: what the catalog then
    /// covers. An erase is checked by its version (`accepts_erase_position`).
    pub fn step(&self, at: Version, e: &CatalogEvent) -> std::result::Result<Self, CatalogRefusal> {
        let mut next = self.clone();
        next.root.at = at;
        next.require_registered(e.named_tables())?;
        match e {
            CatalogEvent::Publish(record) => self.step_publish(at, record, &mut next)?,
            CatalogEvent::Removed { table_oid, names } => self.step_removed(*table_oid, names, &mut next)?,
            CatalogEvent::Erase(taint) => self.step_erase(at, taint, &mut next)?,
            CatalogEvent::Advance => {}
            CatalogEvent::DropSketches(tables) => self.step_drop_sketches(tables)?,
        }
        next.tables.clear_prepared();
        Ok(next)
    }

    fn step_publish(&self, at: Version, record: &PublishRecord, next: &mut Self) -> std::result::Result<(), CatalogRefusal> {
        let table = self.published_table(record)?;
        let cat = self.tables.table_cat(table, &self.store, &self.cache)?
            .publish(at, self.root.database_id, self.root.version_line, record)?;
        next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache)?;
        if let Some(horizon) = record.pruning_horizon() {
            next.tables.edit_scalars(table, |scalars| Scalars {
                pruned_through: Some(Timestamp(pages_step::max_pruning_horizon(scalars.pruned_through.map(|t| t.0), horizon.0))),
                ..scalars
            });
        }
        if let Some(floor) = record.retry_floor() { next.root.fold.fold_reclaimed(floor.0); }
        Ok(())
    }

    fn step_removed(&self, table_oid: u32, names: &[ObjectName], next: &mut Self) -> std::result::Result<(), CatalogRefusal> {
        let table = self.removed_table(table_oid)?;
        let cat = self.tables.table_cat(table, &self.store, &self.cache)?;
        let kept = cat.remove(names)?;
        if names.iter().any(|name| cat.life_of(name).is_some()) {
            next.tables.put_table(table, kept, &mut next.root, &next.store, &next.cache)?;
        }
        Ok(())
    }

    fn step_erase(&self, at: Version, taint: &rtdb_catalog::Taint, next: &mut Self) -> std::result::Result<(), CatalogRefusal> {
        let erase = taint.at();
        if !accepts_erase_position(self.root.at, at, erase) {
            return Err(Decision::InvalidErasurePosition {
                erase, applying: at, catalog: self.root.at,
            }.into());
        }
        next.tables.ensure_table(taint.table(), &mut next.root)?;
        next.tables.edit_scalars(taint.table(), |scalars| Scalars { last_erase: Some(at), ..scalars });
        Ok(())
    }

    fn step_drop_sketches(&self, tables: &[rtdb_format::catalog::entry::DroppedSketches]) -> std::result::Result<(), CatalogRefusal> {
        if let Some(table) = tables.iter().find(|table| self.schema.table_of(table.oid).is_none()) {
            return Err(CatalogRefusal(BoundedCatalogDecision::UnregisteredOid(table.oid)));
        }
        Ok(())
    }

    /// Resource failure cannot advance replay as an unchanged event.
    pub(crate) fn resident_step(
        &self, at: Version, event: &CatalogEvent,
    ) -> Result<std::result::Result<Self, CatalogRefusal>> {
        match self.step(at, event) {
            Err(CatalogRefusal(BoundedCatalogDecision::PageSpaceExhausted)) => Err(super::decision::PageLimit.into()),
            outcome => Ok(outcome),
        }
    }

    #[cfg(test)]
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
            CatalogEvent::Removed { table_oid, .. } => match self.removed_table(*table_oid) {
                Ok(table) => table,
                Err(refusal) => return Ok(Err(refusal)),
            },
            _ => return self.resident_step(at, event),
        };
        let mut candidate = self.with_absorbed_sketches(event, reader).await?;
        if let Some(body) = self.load_resident(table).await? {
            candidate.tables.get_mut(table).ok_or_else(|| corrupt("A loaded table is absent from its catalog"))?.body = Some(body);
        }
        candidate.resident_step(at, event)
    }

    /// This catalog holding the column sketches of `event`'s outputs when it is a `Publish` that absorbs an erase, read
    /// from their sealed meta files, for [`BoundedCatalog::absorbed_sketches`]; otherwise this catalog unchanged.
    /// A meta file written without sketches adds none, so the table's estimate can only come out low.
    /// A publication the table already records is not read again, since its outputs may since have been collected.
    pub async fn with_absorbed_sketches(&self, event: &CatalogEvent, reader: &dyn OutputSketches) -> Result<Self> {
        use absorb_read::{End, Stray};

        let CatalogEvent::Publish(record) = event else { return Ok(self.clone()); };
        if pages_step::should_skip_absorbed_read(record.absorbs_erase_rewrite(), self.absorbed_sketches(record).is_some()) {
            return Ok(self.clone());
        }
        let Ok(table) = self.published_table(record) else { return Ok(self.clone()); };
        let outputs = &record.wire().outputs;
        let port = |ask| self.handle_absorbed_ask(table, record, outputs, reader, ask);
        match rtdb_effects::plan::drive(absorb_read::begin(outputs.len(), ColumnSketches::new()), port).await? {
            Ok(End::OnRecord) => Ok(self.clone()),
            Ok(End::Read(sketches)) => {
                let outputs = record.publication().outputs.iter().map(|output| output.name).collect();
                Ok(Self { absorbed: Some(Arc::new(AbsorbedSketches { outputs, sketches })), ..self.clone() })
            }
            Err(Stray) => Err(corrupt("A sketch read answered another request")),
        }
    }

    async fn handle_absorbed_ask(
        &self,
        table: &TableRef,
        record: &PublishRecord,
        outputs: &[publication::File],
        reader: &dyn OutputSketches,
        ask: absorb_read::Ask<ColumnSketches>,
    ) -> Result<absorb_read::Told<ColumnSketches>> {
        use absorb_read::{Ask, Told};
        Ok(match ask {
            Ask::OnRecord => Told::OnRecord(self.load_resident(table).await?.is_some_and(|body| {
                record.publication().outputs.iter().any(|output| body.cat.life_of(&output.name).is_some())
            })),
            Ask::Join { output, so_far } => {
                let descriptor = outputs.get(output).ok_or_else(|| corrupt("A sketch read names no output of its publication"))?;
                let slug = &self.schema.entry(table)
                    .ok_or_else(|| Anomaly::from_code(crate::errors::ABSORBED_SKETCHES, "A published table has no registry entry"))?.slug;
                let read = reader.read(self.store.objects.as_ref(), &self.cache.reads, slug, descriptor).await?;
                Told::Joined(joined(so_far, read)?)
            }
        })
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

    /// Whether the table's file lifetimes still name one of `names`, as a `Removed` step reads them: a `Removed` naming none
    /// changes no table. The table must be resident, as a `Removed` makes it.
    pub fn names_any_life(&self, table_oid: u32, names: &[ObjectName]) -> std::result::Result<bool, CatalogRefusal> {
        let cat = self.tables.table_cat(self.removed_table(table_oid)?, &self.store, &self.cache)?;
        Ok(names.iter().any(|name| cat.life_of(name).is_some()))
    }

    fn removed_table(&self, oid: u32) -> std::result::Result<&TableRef, CatalogRefusal> {
        self.schema.table_of(oid).ok_or(CatalogRefusal(BoundedCatalogDecision::UnregisteredOid(oid)))
    }

    /// Resolve the oid and require a cold replacement or a cold manifest's successor to agree with the registry and catalog space.
    pub fn published_table(&self, record: &PublishRecord) -> std::result::Result<&TableRef, CatalogRefusal> {
        let oid = record.publication().table_oid;
        let table = self.schema.table_of(oid).ok_or(CatalogRefusal(BoundedCatalogDecision::UnregisteredOid(oid)))?;
        self.check_published_cold_targets(record, oid, table)?;
        check_published_file_evidence(record, table)?;
        Ok(table)
    }

    fn check_published_cold_targets(
        &self,
        record: &PublishRecord,
        oid: u32,
        table: &TableRef,
    ) -> std::result::Result<(), CatalogRefusal> {
        if let Some(cold) = record.cold_replacement()
            && !pages_step::cold_target_matches(&cold.table == table, database_id(uuid::Uuid::from_bytes(cold.database)) == self.database_id())
        {
            let named = record.publication().inputs.first().ok_or(CatalogRefusal(BoundedCatalogDecision::UnregisteredOid(oid)))?;
            return Err(Decision::InvalidHeldEvidence(*named).into());
        }
        if let Some(cold) = record.cold_successor()
            && !pages_step::cold_target_matches(&cold.table == table, database_id(uuid::Uuid::from_bytes(cold.database)) == self.database_id())
        {
            let named = cold.successor_object().map_err(|_| CatalogRefusal(BoundedCatalogDecision::UnregisteredOid(oid)))?;
            return Err(Decision::InvalidHeldEvidence(named).into());
        }
        Ok(())
    }

    /// Refuses an event naming a table the registry holds no oid for: every oid is given by the database's one
    /// allocator, as a transaction is staged, and the catalog adopts it from there before it folds the event.
    fn require_registered<'a>(&mut self, tables: impl IntoIterator<Item = &'a TableRef>) -> std::result::Result<(), CatalogRefusal> {
        if let Some(unregistered) = tables.into_iter().find(|table| self.schema.entry(table).is_none()) {
            return Err(CatalogRefusal(BoundedCatalogDecision::Unregistered(unregistered.clone())));
        }
        self.root.ensure_schema(&self.schema)?;
        Ok(())
    }
}

fn record_table_object_diffs(was_body: Option<&TableBody>, is_body: Option<&TableBody>, changes: &mut CatalogChanges) {
    let empty = OrdMap::new();
    let before = was_body.map_or(&empty, |body| &body.objects);
    let after = is_body.map_or(&empty, |body| &body.objects);
    for change in before.diff(after) {
        use imbl::ordmap::DiffItem;
        match change {
            DiffItem::Add(name, _) => { changes.added_objects.insert(*name); }
            DiffItem::Remove(name, _) => { changes.retired_objects.insert(*name); }
            DiffItem::Update { .. } => {}
        }
    }
    if let Some(was) = was_body {
        changes.retired_seals.extend(was.retired_seals(is_body, &changes.retired_objects));
    }
}

fn check_published_file_evidence(record: &PublishRecord, table: &TableRef) -> std::result::Result<(), CatalogRefusal> {
    for file in record.files() {
        if file.descriptor().require_held_unit_evidence(table).is_err() {
            return Err(Decision::InvalidHeldEvidence(file.meta().object.name).into());
        }
    }
    Ok(())
}

mod codec;
use codec::*;

fn sha256(bytes: &[u8]) -> Digest { Sha256::digest(bytes).into() }

fn corrupt(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, message.to_string())
}

#[cfg(test)]
mod tests;
