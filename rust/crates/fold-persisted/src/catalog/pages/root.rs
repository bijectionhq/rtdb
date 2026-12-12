use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_fold_core::digest::{CatalogMetadata, sigma_cat};
use crate::catalog::proto::publication;
use rtdb_format::catalog::entry::TableEntry;
use rtdb_format::table_keys::TableSlug;
use {
    rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Version},
    rtdb_keys::lineage::ObjectNameKey,
    rtdb_value::object::{ObjectName, ObjectRef, ObjectSpace}, rtdb_value::coord::SpaceId, rtdb_value::hash::Digest,
};
use serde::Serialize;

use super::{
    BoundedCatalog, CatalogDelta, ColumnTypes, FoldImage, LEAF_PAGE_SEQ, LeafPage, MetaPage, PAGE_FORMAT, PAGE_FORMAT_MASKED, PageCache,
    PageRef, PageStore, SchemaPage, SchemaTable, SketchImages, StatsPage, StatsTable, TablePage, encode_table, known_format,
    masks::{MaskPage, MaskedTail, MergeImage},
    TOP_PAGE_SEQ, TopMeta, TopPage, WireRef, decode_table,
    census_pages::CensusPages, corrupt, decode, decode_schema, decode_top, encode, encode_schema, encode_top, root_name, sha256,
    shards::{ShardRoot, TopTail, WirePlace, WireShardRoot}, tables::{TableBody, TopTables},
};
use rtdb_format::log_record::shard::PlaceRange;
use rtdb_value::schema::Schema;
use rtdb_history::{Entry, Section};
use crate::catalog::NoSuccessors;
use crate::HeadExtension;
use rtdb_history::admission::SchemaInventory;
use crate::catalog::{AnchorTable, TableCatalog, TableMeta};
use crate::history::{DbHead, IndexHead};

/// The head's anchor table (SHARD-v2 §5.1 §2, R56): its rows, their canonical encoding and the page it is stored as, `None`
/// while the shard anchors no unit, so a database never placed names no page. The rows are restored into the head an install
/// gives, and they are what an owner checks the root it last wrote against once a unit's purge receipt landed.
#[derive(Clone, Debug, Default)]
pub(super) struct AnchorImage {
    pub(super) table: Arc<AnchorTable>,
    bytes: Bytes,
    pub(super) page: Option<PageRef>,
}

impl AnchorImage {
    /// The image of the page `page`, whose stored bytes are `bytes`: refused where they do not decode, or where they hold no
    /// row, which no root names.
    pub(super) fn read(page: PageRef, bytes: Bytes) -> Result<Self> {
        let table = AnchorTable::decode(&bytes)?;
        if table.is_empty() {
            return Err(corrupt("A top page names an anchor table that anchors no unit"));
        }
        Ok(Self { table: Arc::new(table), bytes, page: Some(page) })
    }
}

/// The head's value-free register snapshots, one encoded entry: inline in the top page while it is small, otherwise
/// split over pages the top page names.
#[derive(Clone, Debug, Default)]
pub(super) struct HeadImage {
    pub(super) bytes: Arc<Vec<u8>>,
    pub(super) pages: Arc<[PageRef]>,
}

/// The encoded stats page and the page it is stored as, `None` while no table has counted anything.
#[derive(Clone, Debug, Default)]
pub(super) struct StatsImage {
    bytes: Bytes,
    pub(super) page: Option<PageRef>,
}

/// The encoded schema page and the page it is stored as, `None` while there is no table and no name to record.
#[derive(Clone, Debug, Default)]
pub(super) struct SchemaImage {
    bytes: Bytes,
    pub(super) page: Option<PageRef>,
    /// The head's name-bearing register snapshots ([`IndexHead::is_named_snapshot`]), one encoded entry; empty while
    /// no head is recorded.
    registers: Arc<Vec<u8>>,
}

const INLINE_META_BYTES: usize = if cfg!(test) { 16 } else { 64 << 10 };
const META_PAGE_BYTES: usize = if cfg!(test) { 32 } else { 256 << 10 };

#[derive(Clone, Debug)]
pub(super) struct RootImage {
    pub(super) database_id: SpaceId,
    /// A shard's catalog id is distinct from the database-wide version line it writes.
    pub(super) version_line: SpaceId,
    pub(super) at: Version,
    pub(super) next_page: u64,
    pub(super) fold: FoldImage,
    pub(super) head: HeadImage,
    /// The head's anchor table, which the top page names apart from the head's register snapshots (SHARD-v2 §5.1 §2).
    pub(super) anchors: AnchorImage,
    pub(super) census: CensusPages,
    pub(super) schema_page: SchemaImage,
    pub(super) stats_page: StatsImage,
    /// The places this catalog's shard owns, `None` for all of them (SHARD-v1 §8).
    pub(super) places: Option<Vec<PlaceRange>>,
    /// On home's root, the root of roots: every other shard's newest root, in shard order. A database of one shard
    /// lists none.
    pub(super) shards: Vec<ShardRoot>,
    /// On home's root, the merges pending and composed (SHARD-v2 R60 P1 §3); none on a database that never merged.
    pub(super) merges: MergeImage,
}

impl RootImage {
    pub(super) fn empty(database_id: SpaceId) -> Self {
        Self {
            database_id, version_line: database_id, at: Version(0), next_page: 0, fold: FoldImage::default(),
            head: HeadImage::default(), anchors: AnchorImage::default(), census: CensusPages::default(), schema_page: SchemaImage::default(), stats_page: StatsImage::default(),
            places: None, shards: Vec::new(), merges: MergeImage::default(),
        }
    }

    /// The tail the top page records after its positional fields: empty for a database of one shard.
    pub(super) fn tail(&self) -> TopTail {
        TopTail {
            frontier: self.fold.frontier.map(|frontier| frontier.0),
            places: self.places.as_ref().map(|places| places.iter().map(WirePlace::of).collect()),
            shards: (!self.shards.is_empty()).then(|| self.shards.iter().map(WireShardRoot::of).collect()),
        }
    }

    pub(super) fn pages(&self) -> impl Iterator<Item = PageRef> + '_ {
        self.head.pages.iter().copied().chain(self.anchors.page).chain(self.schema_page.page).chain(self.stats_page.page)
    }

    /// A new name for a page whose bytes are unchanged.
    fn rename(&mut self, digest: Digest) -> PageRef { PageRef { name: self.next_name(), digest } }

    pub(super) fn name_bytes(&mut self, bytes: &[u8]) -> PageRef { self.rename(sha256(bytes)) }

    /// The next page name of this database id.
    pub(super) fn next_name(&mut self) -> ObjectName {
        let name = ObjectName { space: self.database_id.into(), seq: LEAF_PAGE_SEQ | self.next_page };
        self.next_page += 1;
        name
    }

    pub(super) fn name_page<T: Serialize>(&mut self, page: &T) -> PageRef {
        let name = ObjectName { space: self.database_id.into(), seq: LEAF_PAGE_SEQ | self.next_page };
        self.next_page += 1;
        let digest = sha256(&encode(page).expect("catalog pages are plain data and always encode"));
        PageRef { name, digest }
    }

    pub(super) fn ensure_schema(&mut self, schema: &TableCatalog) {
        if self.schema_page.page.is_none() { self.rename_schema(schema); }
    }

    /// Names a new schema page when the schema's encoding changed, and reports whether it did.
    pub(super) fn rename_schema(&mut self, schema: &TableCatalog) -> bool {
        let page = SchemaPage {
            tables: schema.entries().map(|entry| SchemaTable {
                oid: entry.oid, table: entry.table.clone(), slug: entry.slug.as_str().to_owned(),
                types: schema.metadata(&entry.table).map(|meta| ColumnTypes {
                    column_types: meta.column_types.clone(), declared_columns: meta.declared_columns.clone(),
                }),
            }).collect(),
            registers: self.schema_page.registers.as_ref().clone(),
            next_oid: schema.next_oid().unwrap_or(u32::MAX),
            definitions: schema.definitions().map(|(key, held)| (key.clone(), held.clone())).collect(),
            index_declarations: schema.index_declarations().cloned().collect(),
            placements: schema.placements_by_oid(),
        };
        let bytes = if page.tables.is_empty() && page.registers.is_empty() && page.definitions.is_empty() && page.index_declarations.is_empty() && page.placements.is_empty() { Bytes::new() }
            else { encode_schema(&page).expect("catalog pages are plain data and always encode") };
        if bytes == self.schema_page.bytes { return false; }
        self.schema_page.page = (!bytes.is_empty()).then(|| self.rename(sha256(&bytes)));
        self.schema_page.bytes = bytes;
        true
    }

    /// Names a new stats page when the statistics' encoding changed. A table that has counted nothing is left out, and
    /// install reads it back as counting nothing, so a seeded schema needs no stats page.
    pub(super) fn rename_stats(&mut self, schema: &TableCatalog) {
        let page = StatsPage {
            tables: schema.entries().filter_map(|entry| {
                let meta = schema.metadata(&entry.table)?;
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

    /// Records `head` as this image's head: its register snapshots that carry names go to the schema page, and every
    /// other one to the top page, past `INLINE_META_BYTES` as pages under it. The census rows the live rows count go to
    /// the census pages, since the live rows' snapshot is their summary alone.
    /// The head's anchor table goes to a page of its own, named anew only when its rows changed, and none while it anchors
    /// no unit (SHARD-v2 §5.1 §2): the placement snapshot carries no anchor.
    /// A head awaiting its census recount takes no snapshot, so it is refused.
    fn record_head(
        &mut self, head: &DbHead, schema: &TableCatalog, extension: Option<(&dyn HeadExtension, &SchemaInventory)>,
    ) -> Result<()> {
        self.record_anchors(head)?;
        let snapshots = match extension {
            Some((extension, inventory)) => extension.checkpoint(head, inventory)?,
            None => head.snapshots()?,
        };
        self.record_head_snapshots(head, schema, snapshots)
    }

    pub(super) fn record_head_snapshots(&mut self, head: &DbHead, schema: &TableCatalog, snapshots: Entry) -> Result<()> {
        let (named, valueless): (Vec<Section>, Vec<Section>) = snapshots.sections().iter().cloned()
            .partition(|section| IndexHead::is_named_snapshot(section.family()));
        let named = Entry::new(named)?.encode()?;
        if *self.schema_page.registers != named {
            self.schema_page.registers = Arc::new(named);
            self.rename_schema(schema);
        } else if self.schema_page.page.is_none() {
            self.rename_schema(schema);
        }
        let bytes = Entry::new(valueless)?.encode()?;
        self.census = self.census.clone().revised(head.census_fold().rows(), self)?;
        if *self.head.bytes == bytes { return Ok(()); }
        let pages: Vec<PageRef> = if bytes.len() <= INLINE_META_BYTES { Vec::new() } else {
            bytes.chunks(META_PAGE_BYTES).map(|chunk| self.name_page(&MetaPage { bytes: chunk.to_vec() })).collect()
        };
        self.head = HeadImage { bytes: Arc::new(bytes), pages: pages.into() };
        Ok(())
    }

    /// Records `head`'s anchor table: a new page where its rows changed since the page this image names, so each root names the
    /// table as it stood at the root's cut, and none where it anchors no unit (SHARD-v2 §5.1 §2, R56). Once a purged unit's
    /// live row is its tombstone, the next root's page holds only the tombstone, and the page an older root names retires
    /// with that root.
    fn record_anchors(&mut self, head: &DbHead) -> Result<()> {
        let rows = head.shard_placement().unit_scopes().anchors();
        if rows == self.anchors.table.rows() && (rows.is_empty() || self.anchors.page.is_some()) { return Ok(()); }
        let table = AnchorTable::new(rows.clone())?;
        self.set_anchors(table);
        Ok(())
    }

    fn set_anchors(&mut self, table: AnchorTable) {
        self.anchors = if table.is_empty() { AnchorImage::default() } else {
            let bytes = Bytes::from(table.encode());
            let page = self.rename(sha256(&bytes));
            AnchorImage { table: Arc::new(table), bytes, page: Some(page) }
        };
    }

    /// The head the installed image records, if one was recorded: restored from its register snapshots, the top page's
    /// and the schema page's together, with the census rows its live rows count read back from the census pages and the
    /// anchor table's rows from its page.
    /// A page holding a snapshot that belongs on the other one is refused.
    fn head(
        &self, extension: Option<&dyn HeadExtension>, inventory: &SchemaInventory,
    ) -> Result<Option<DbHead>> {
        if self.head.bytes.is_empty() { return Ok(None); }
        let valueless = Entry::try_decode(&self.head.bytes)?;
        let named = Entry::try_decode(&self.schema_page.registers)?;
        if valueless.sections().iter().any(|section| IndexHead::is_named_snapshot(section.family()))
            || named.sections().iter().any(|section| !IndexHead::is_named_snapshot(section.family()))
        {
            return Err(corrupt("A root image keeps a register snapshot on the wrong page"));
        }
        let snapshots = Entry::new(valueless.sections().iter().chain(named.sections()).cloned().collect())?;
        let frontier = self.fold.frontier.unwrap_or(self.at);
        let mut head = match extension {
            Some(extension) => extension.open(&snapshots, inventory, frontier)?,
            None => DbHead::restore_through(&snapshots, inventory, frontier)?,
        };
        head.census_fold_mut().install_rows(self.census.rows().clone())?;
        if !self.anchors.table.is_empty() {
            let anchors = self.anchors.table.rows();
            // The authenticated birth root supplies the admission with the attempt-bearing rows it carries.
            if anchors.values().any(|anchor| anchor.erasing.is_some_and(|freeze| freeze.attempt.is_some()))
                && !crate::history::AnchorAttempts::is_admitted(&head)
            {
                return Err(corrupt("Anchor attempts in a root require their schema admission"));
            }
            head = head.with_anchors(anchors.clone());
        }
        Ok(Some(head))
    }
}

/// The immutable part of an installed checkpoint. Sketch references are shared, but each install opens the
/// separately sealed sketch pages under current key custody.
#[derive(Debug)]
pub(super) struct InstalledImage {
    root: RootImage,
    schema: Arc<TableCatalog>,
    tables: TopTables,
    sketches: BTreeMap<u32, (TableRef, PageRef)>,
}

impl InstalledImage {
    /// The store's byte cache admits each page under its own keyring lease, including pages inherited across roots.
    pub(super) async fn recheck(&self, store: &PageStore, root: PageRef) -> Result<()> {
        for page in std::iter::once(root).chain(self.root.pages()) {
            store.fetch(page).await?;
        }
        Ok(())
    }

    pub(super) async fn read(store: &PageStore, root: PageRef) -> Result<(Self, usize)> {
        let bytes = store.fetch(root).await?;
        let mut weight = bytes.len();
        let mut top: TopPage = decode_top(&bytes)?;
        if !known_format(top.format) || top.database_id != root.name.space.bytes() {
            return Err(corrupt("The catalog root belongs to another database id or page format"));
        }
        let (shards, places) = (top.shard_roots()?, top.places()?);
        let frontier = top.tail.frontier.map(Version);
        let schema_ref = top.schema.map(WireRef::into_ref);
        let (schema_bytes, page) = match schema_ref {
            Some(reference) => {
                let bytes = store.fetch(reference).await?;
                let page = decode_schema(&bytes)?;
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
        weight = weight.saturating_add(schema_bytes.len()).saturating_add(stats_bytes.len());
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
                stats.insert(wire.table.clone(), TableMeta {
                    column_types: types.column_types, declared_columns: types.declared_columns, row_count, hlls: BTreeMap::new(),
                    sketches_dropped: dropped, sketched,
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
        let schema = TableCatalog::from_schema(entries, stats)?.with_next_oid(page.next_oid).with_definitions(page.definitions)?
            .with_recorded_index_declarations(page.index_declarations)?
            .with_recorded_placements(page.placements)?;
        let mut tables = TopTables::from_wire(top.tables, &by_oid)?;
        tables.restore_pruning_frontiers(top.pruning_frontiers, &by_oid)?;
        let merges = match top.masked.take() {
            Some(masked) => {
                let (merges, masked) = masked.into_parts()?;
                tables.restore_masked(masked, &by_oid)?;
                merges
            }
            None => MergeImage::default(),
        };
        let mut sketches = BTreeMap::new();
        for sketch in top.sketches {
            let table = by_oid.get(&sketch.oid).filter(|table| schema.metadata(table).is_some())
                .ok_or_else(|| corrupt("The top page names a sketch page of a table the schema page records no column types for"))?;
            if sketches.insert(sketch.oid, (table.clone(), sketch.page.into_ref())).is_some() {
                return Err(corrupt(format!("The top page names two sketch pages of table oid {}", sketch.oid)));
            }
        }
        let schema_page = SchemaImage { bytes: schema_bytes, page: schema_ref, registers: Arc::new(page.registers) };
        let stats_page = StatsImage { bytes: stats_bytes, page: stats_ref };
        let head = match top.head {
            TopMeta::Inline(bytes) => HeadImage { bytes: Arc::new(bytes), pages: Arc::default() },
            TopMeta::Paged(pages) => {
                let pages: Vec<PageRef> = pages.into_iter().map(WireRef::into_ref).collect();
                let mut bytes = Vec::new();
                for page in &pages {
                    let raw = store.fetch(*page).await?;
                    weight = weight.saturating_add(raw.len());
                    let MetaPage { bytes: chunk } = decode(&raw)?;
                    bytes.extend_from_slice(&chunk);
                }
                HeadImage { bytes: Arc::new(bytes), pages: pages.into() }
            }
        };
        let anchors = match top.anchors.map(WireRef::into_ref) {
            Some(_) if head.bytes.is_empty() => return Err(corrupt("A top page names an anchor table but records no head")),
            Some(page) => {
                let bytes = store.fetch(page).await?;
                weight = weight.saturating_add(bytes.len());
                let anchors = AnchorImage::read(page, bytes)?;
                if places.is_some() && anchors.table.rows().keys().any(|unit| unit.cell().is_home()) {
                    return Err(Anomaly::from_code(crate::errors::FORMAT_UNSUPPORTED, "A non-home shard's root contains a Home unit anchor")
                        .with_context("reason", "home-anchor-off-home".into()));
                }
                anchors
            }
            None => AnchorImage::default(),
        };
        let census = CensusPages::read(store, top.census.map(WireRef::into_ref), &mut weight).await?;
        let image = RootImage {
            database_id: SpaceId(root.name.space.bytes()), version_line: SpaceId(top.version_line), at: Version(top.at), next_page: top.next_page, fold: FoldImage { frontier, ..top.fold },
            head, anchors, census, schema_page, stats_page, places, shards, merges,
        };
        Ok((Self { root: image, schema: Arc::new(schema), tables, sketches }, weight))
    }
}

impl BoundedCatalog {
    /// Installs the image an `RootPublish` names: `root` is `root_name(database id, publish.through)` and the published digest.
    /// `names` is the key of the lineage `root` belongs to.
    pub async fn install(root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>) -> Result<Self> {
        let store = PageStore { objects: store, names };
        let image = cache.installed_image(&store, PageRef { name: root.name, digest: root.digest }).await?;
        let pages = image.sketches.iter().map(|(&oid, (_, page))| (oid, *page)).collect();
        let (sketches, hlls_by_oid) = SketchImages::load(&store, pages, cache.sketch_fetches).await?;
        let mut schema = Arc::clone(&image.schema);
        for (oid, hlls) in hlls_by_oid {
            if !hlls.is_empty() {
                Arc::make_mut(&mut schema).set_hlls(&image.sketches[&oid].0, hlls);
            }
        }
        Ok(Self { store, root: image.root.clone(), schema, sketches, tables: image.tables.clone(), cache,
            successors: Arc::new(NoSuccessors), absorbed: None })
    }

    /// Reads the file descriptors an immutable root reaches without opening its sketch payloads: its own image's and, for a
    /// root of roots, every listed shard image's, as `reachable_pages` walks their pages (SHARD-v1 §8, SHARD-v2 §2). A shard
    /// split off another lists the giver's files by reference under the giver's names, so a file one image of the root of roots
    /// dropped is still reached while another image lists it, and collection never takes it from under that image. A file two
    /// images list is named once per image. The walk opens one leaf's descriptors at a time.
    pub fn reachable_files(
        root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>,
    ) -> impl futures::Stream<Item = Result<Arc<publication::File>>> + Send {
        let store = PageStore { objects: store, names };
        let walk = CatalogFileWalk { roots: vec![root], tables: Vec::new(), leaf_walk: None, files: Vec::new() };
        futures::stream::try_unfold(walk, move |mut walk| {
            let (store, cache) = (store.clone(), Arc::clone(&cache));
            async move {
                loop {
                    if let Some(file) = walk.files.pop() { return Ok(Some((file, walk))); }
                    if let Some(table) = &mut walk.leaf_walk {
                        if let Some((prefix, page)) = table.leaves.next() {
                            let leaf: LeafPage = decode(&store.fetch(page.into_ref()).await?)?;
                            let mut leaf = leaf.into_leaf(&table.table)?;
                            if let Some(mask) = table.masks.remove(&prefix) {
                                let mask: MaskPage = decode(&store.fetch(mask.into_ref()).await?)?;
                                mask.restore(&mut leaf)?;
                            }
                            walk.files.extend(leaf.live.values().rev().map(|file| Arc::clone(file.descriptor())));
                            continue;
                        }
                        walk.leaf_walk = None;
                    }
                    if let Some((table, page)) = walk.tables.pop() {
                        let page = decode_table(&store.fetch(page).await?)?;
                        if !page.leaves.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                            return Err(corrupt("A table page's leaf prefixes are not in canonical order"));
                        }
                        walk.leaf_walk = Some(TableFileWalk {
                            table, leaves: page.leaves.into_iter(), masks: page.masks.into_iter().collect(),
                        });
                        continue;
                    }
                    let Some(root) = walk.roots.pop() else { return Ok(None); };
                    let image = cache.installed_image(&store, PageRef { name: root.name, digest: root.digest }).await?;
                    walk.roots.extend(image.root.shards.iter().map(|listed| listed.root));
                    walk.tables.extend(image.tables.keys().filter_map(|table| {
                        image.tables.get(table).map(|slot| (table.clone(), slot.page))
                    }));
                    walk.tables.reverse();
                }
            }
        })
    }

    /// The local staging graph protected by this checkpoint while it is a current root: its own head's and, for a root of
    /// roots, each listed shard head's (SHARD-v2 §2).
    pub async fn visit_staging_objects<F>(
        root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: &PageCache,
        mut visit: impl FnMut(ObjectKey) -> F + Send,
    ) -> Result<bool>
    where F: Future<Output = Result<bool>> + Send,
    {
        let store = PageStore { objects: store, names };
        let pages = crate::history::StagingPageReader::new(&store.objects);
        let mut roots = vec![root];
        while let Some(root) = roots.pop() {
            let image = cache.installed_image(&store, PageRef { name: root.name, digest: root.digest }).await?;
            roots.extend(image.root.shards.iter().map(|listed| listed.root));
            if let Some(head) = image.root.head(None, &crate::catalog::roots::host_inventory())? {
                if !head.staging_root().visit_reachable_objects(&pages, &mut visit).await? { return Ok(false); }
            }
        }
        Ok(true)
    }

    /// The image a fork child writes under `child`: pages it names from here on are `child`'s, and every page it leaves
    /// untouched keeps naming the stored page of the image it was forked from.
    /// So the child's first `write_delta`, from this image, writes only the pages changed since the fork and its top page.
    /// The image must be one whose pages are all stored, as an installed one's are.
    /// A birth keeps the Home-prefix anchors of its source image (HP-2).
    /// A mixed page's retained rows are named when the child first records its head.
    /// Numeric anchors are registered afresh on the child's first split, with inherited erasures covered by lineage masks (R52).
    /// A never-placed parent names no anchors, so N = 1 bytes are unchanged.
    /// The child's own positions run from `basis` up, so the image stands at `basis`: the `Publish` records above the
    /// parent root's cut that it folded are the parent's, and their files are judged by their data-through.
    pub fn reincarnate(&self, child: SpaceId, basis: Version) -> Self {
        let mut next = self.clone();
        next.tables.clear_pruning_frontiers();
        // A child folds no merge of its parent's: the masks its files carry are theirs and come with them (SHARD-v2 R60 P1).
        next.root.merges = MergeImage::default();
        next.root.database_id = child;
        next.root.version_line = child;
        next.root.next_page = 0;
        next.root.at = basis;
        let anchors = self.root.anchors.table.for_birth();
        if anchors != *self.root.anchors.table {
            next.root.anchors = AnchorImage { table: Arc::new(anchors), ..AnchorImage::default() };
        }
        next
    }

    pub async fn localize_fork_pages(&self) -> Result<Self> {
        let mut next = self.clone();
        let root = &mut next.root;
        let own = ObjectSpace::from(root.database_id);
        for table in self.tables() {
            let Some(body) = self.load_resident(table).await? else { continue };
            let slot = next.tables.get_mut(table).expect("a loaded table belongs to this catalog");
            if slot.page.name.space == own && body.leaves.values().chain(body.masks.values()).all(|page| page.name.space == own) {
                continue;
            }
            let mut localized = |pages: &imbl::OrdMap<Vec<u8>, PageRef>| pages.iter().map(|(prefix, page)| {
                let page = if page.name.space == own { *page } else { root.rename(page.digest) };
                (prefix.clone(), page)
            }).collect::<imbl::OrdMap<_, _>>();
            let leaves = localized(&body.leaves);
            let masks = localized(&body.masks);
            slot.page = root.name_bytes(&encode_table(&TablePage::of(&leaves, &masks)));
            slot.body = Some(Arc::new(TableBody { cat: body.cat.clone(), leaves, masks }));
        }
        if let Some(page) = root.schema_page.page.filter(|page| page.name.space != own) {
            root.schema_page.page = Some(root.rename(page.digest));
        }
        if let Some(page) = root.stats_page.page.filter(|page| page.name.space != own) {
            root.stats_page.page = Some(root.rename(page.digest));
        }
        if let Some(page) = root.anchors.page.filter(|page| page.name.space != own) {
            root.anchors.page = Some(root.rename(page.digest));
        }
        let pages = Arc::clone(&root.head.pages);
        root.head.pages = pages.iter().copied().map(|page| {
            if page.name.space == own { page } else { root.rename(page.digest) }
        }).collect();
        root.census = root.census.clone().localize(root);
        next.sketches.localize(root);
        Ok(next)
    }

    /// The catalog after the `RootPublish` of a root through `t_through` is folded under the history window `window` and
    /// the oldest pin `pin`.
    /// This catalog folding an `RootPublish`: the history floor raised, and the definitions ended at or below the floor
    /// pruned from the registry and its schema page.
    pub fn with_published(&self, t_through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>) -> Self {
        let mut fold = self.root.fold.clone();
        fold.fold_publish(t_through, window, pin);
        let mut next = self.with_fold(fold);
        if let Some(schema) = next.schema.without_definitions_ended_before(next.root.fold.read_floor()) {
            next.schema = Arc::new(schema);
            next.root.rename_schema(&next.schema);
        }
        next
    }

    /// This catalog folding a `HistoryFloorRaised` whose batch's system time is `time`: the history floor raised to it
    /// ([`FoldImage::fold_raise`]) and the definitions ended at or below the floor pruned, as a publish prunes them.
    /// Unchanged where the floor already lies at or above `time`.
    pub fn with_floor_raised(&self, time: Timestamp) -> Self {
        if self.root.fold.read_floor() >= time {
            return self.clone();
        }
        let mut fold = self.root.fold.clone();
        fold.fold_raise(time);
        let mut next = self.with_fold(fold);
        if let Some(schema) = next.schema.without_definitions_ended_before(next.root.fold.read_floor()) {
            next.schema = Arc::new(schema);
            next.root.rename_schema(&next.schema);
        }
        next
    }

    /// `schema` without the definitions ended at or below this catalog's history floor, which a registry adopted from
    /// a head's transactions may still hold.
    pub(super) fn pruned(&self, schema: Arc<TableCatalog>) -> Arc<TableCatalog> {
        schema.without_definitions_ended_before(self.root.fold.read_floor()).map_or(schema, Arc::new)
    }

    /// Whether this catalog is `root`'s but for the history floor folded since. One naming a sketch page it has not
    /// stored has changed since any root.
    pub fn is_unchanged_since(&self, root: &Self) -> bool {
        let floored = root.with_fold(FoldImage { readable_from: self.root.fold.readable_from, ..root.root.fold.clone() });
        matches!((floored.top_digest(), self.top_digest()), (Ok(root), Ok(this)) if root == this)
    }
    /// The catalog recording `head` as its image's head: one snapshot section per register (Pass B §3.4), those that
    /// carry names on the schema page and the rest on the top page, past `INLINE_META_BYTES` as pages under it.
    ///
    /// **The composed merges are pruned here** (SHARD-v2 R60 P1 §3, "pruned below the oldest `Adopted` not covered by a root"):
    /// the image keeps no merge whose procedure `head`'s placement shows finished, its `Stream{giver -> nil}` folded
    /// ([`crate::history::ShardPlacement::merge_finished`]). The image is what a root at `head`'s position names, so such a merge's
    /// `Adopted`, which lies below its `Stream`, lies at or below that root: a replay from the root never folds it again, and a
    /// merge repeated after the `Stream` finds the giver's stream gone and asks the catalog nothing. The fold point is
    /// deterministic: the image is a pure function of the catalog and the head at the root's position, which the writer computes
    /// before it writes the root and every replay computes before it compares the root's digest, so both prune alike; a replay
    /// that starts below the `Adopted` composes it again and drops it at the same root. A merge in flight, or finished above
    /// the root's position, is kept.
    pub fn with_head_image(&self, head: &DbHead) -> Result<Self> {
        self.with_head_image_with(head, None)
    }

    pub(crate) fn with_head_image_with(
        &self, head: &DbHead, extension: Option<(&dyn HeadExtension, &SchemaInventory)>,
    ) -> Result<Self> {
        let mut next = self.clone();
        let head = head.compact_expiry_carries(next.root.fold.read_floor());
        next.root.record_head(&head, &next.schema, extension)?;
        let placement = head.shard_placement();
        next.root.merges.composed.retain(|place, _| !placement.merge_finished(place.0));
        Ok(next)
    }

    /// The head the installed image records, if one was recorded, restored from its register snapshots.
    pub fn head_image(&self) -> Result<Option<DbHead>> {
        self.head_image_with(None, &crate::catalog::roots::host_inventory())
    }

    pub(crate) fn head_image_with(
        &self, extension: Option<&dyn HeadExtension>, inventory: &SchemaInventory,
    ) -> Result<Option<DbHead>> {
        self.root.head(extension, inventory)
    }

    /// The anchor table this image's top page names (SHARD-v2 §5.1 §2): the rows of the head it last recorded, which for a
    /// writer's head are those of the root it last wrote or installed. Empty where it names none.
    pub fn anchor_table(&self) -> &AnchorTable { &self.root.anchors.table }

    /// Reads a standalone persisted census snapshot written under `database` before a restore or register edit.
    pub async fn read_census_snapshot(&self, database: uuid::Uuid, digest: Digest) -> Result<crate::census::CensusFold> {
        super::census_pages::read_snapshot(&self.store, database, digest).await
    }

    /// `σ_cat`: what an `RootPublish` names as `fold`, binding the top page with the intake high-water marks and the history
    /// floor, so replay to the same position reproduces it.
    /// Refuses as [`BoundedCatalog::top_digest`] does.
    pub fn fold_digest(&self) -> Result<Digest> {
        Ok(sigma_cat(&CatalogMetadata {
            catalog: self.top_digest()?, intake: &self.root.fold.intake(), history_floor: Version(self.root.fold.history_floor),
        }))
    }

    /// The pages named since `since`, ending with the top page named for the transaction cut `through` an `RootPublish`
    /// will name. A flush's own `Publish` records lie above its cut, so `at()` may exceed `through`.
    /// Sketch pages are not among them: [`BoundedCatalog::with_sealed_sketches`] stores them first, since the top page
    /// names each by the digest storing it gives.
    pub fn write_delta(&self, since: &BoundedCatalog, through: rtdb_value::coord::Lsn) -> Result<CatalogDelta> {
        if since.root.database_id != self.root.database_id || since.root.next_page > self.root.next_page {
            return Err(Anomaly::from_code(crate::errors::DELTA_BASE, "A catalog delta must start from an earlier image of the same catalog"));
        }
        if through.0 & TOP_PAGE_SEQ != 0 {
            return Err(Anomaly::from_code(crate::errors::ROOT_CUT, "A catalog root's cut exceeds the top-page name space"));
        }
        let fresh = |page: &PageRef| page.name.space == ObjectSpace::from(self.root.database_id) && page.name.seq & !LEAF_PAGE_SEQ >= since.root.next_page;
        let mut pages = Vec::new();
        self.tables.write_pages(&fresh, &mut pages)?;
        self.root.census.write(&fresh, &mut pages);
        for (chunk, page) in self.root.head.bytes.chunks(META_PAGE_BYTES).zip(self.root.head.pages.iter()).filter(|(_, page)| fresh(page)) {
            pages.push((page.name, encode(&MetaPage { bytes: chunk.to_vec() })?));
        }
        if let Some(page) = self.root.schema_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.root.schema_page.bytes.clone()));
        }
        if let Some(page) = self.root.stats_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.root.stats_page.bytes.clone()));
        }
        if let Some(page) = self.root.anchors.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.root.anchors.bytes.clone()));
        }
        let (top, digest) = self.top_page()?;
        pages.push((root_name(self.root.database_id, through), top));
        Ok(CatalogDelta { pages, top: digest, names: self.store.names.clone() })
    }

    /// The digest of the top page: refuses `rtdb.catalog/sketch-unsealed` for an image naming a sketch page whose
    /// digest it does not hold yet, which [`BoundedCatalog::with_sealed_sketches`] or
    /// [`BoundedCatalog::with_adopted_sketches`] gives it.
    pub fn top_digest(&self) -> Result<Digest> { self.top_page().map(|(_, digest)| digest) }

    /// Whether this image's top page is written in [`PAGE_FORMAT_MASKED`] (SHARD-v2 R60 P1 §5, §8): exactly when it holds a
    /// merge, pending or composed, or a table with a masked file. Never for a database never placed (BYTES).
    pub fn writes_masked_format(&self) -> Result<bool> {
        Ok(MaskedTail::of(&self.root.merges, self.tables.masked(&self.schema)?).is_some())
    }

    fn top_page(&self) -> Result<(Bytes, Digest)> {
        let masked = MaskedTail::of(&self.root.merges, self.tables.masked(&self.schema)?);
        let top = TopPage {
            format: if masked.is_some() { PAGE_FORMAT_MASKED } else { PAGE_FORMAT }, database_id: self.root.database_id.0, version_line: self.root.version_line.0,
            at: self.root.at.0, next_page: self.root.next_page,
            fold: self.root.fold.clone(),
            head: if self.root.head.pages.is_empty() { TopMeta::Inline(self.root.head.bytes.as_ref().clone()) }
                else { TopMeta::Paged(self.root.head.pages.iter().copied().map(WireRef::of).collect()) },
            census: self.root.census.page().map(WireRef::of),
            schema: self.root.schema_page.page.map(WireRef::of),
            stats: self.root.stats_page.page.map(WireRef::of),
            sketches: self.sketches.top()?,
            tables: self.tables.top(&self.schema)?,
            tail: self.root.tail(),
            pruning_frontiers: self.tables.pruning_frontiers(&self.schema),
            anchors: self.root.anchors.page.map(WireRef::of),
            masked,
        };
        let bytes = encode_top(&top)?;
        let digest = sha256(&bytes);
        Ok((bytes, digest))
    }
}

struct CatalogFileWalk {
    roots: Vec<ObjectRef>,
    tables: Vec<(TableRef, PageRef)>,
    leaf_walk: Option<TableFileWalk>,
    files: Vec<Arc<publication::File>>,
}

struct TableFileWalk {
    table: TableRef,
    leaves: std::vec::IntoIter<(Vec<u8>, WireRef)>,
    masks: BTreeMap<Vec<u8>, WireRef>,
}
