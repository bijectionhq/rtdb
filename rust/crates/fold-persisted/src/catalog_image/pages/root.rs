use rtdb_unit_contract::recovery_point::Reached;
use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_fold_core::digest::sigma_cat;
use rtdb_catalog::proto::publication;
use rtdb_format::catalog::entry::TableEntry;
use rtdb_format_keys::table_keys::TableSlug;
use {
    rtdb_storage_encoding::coord::Version,
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_keys::lineage::ObjectNameKey,
    rtdb_storage_encoding::object::{ObjectName, ObjectRef, ObjectSpace},
    rtdb_storage_encoding::coord::SpaceId,
    rtdb_storage_encoding::hash::Digest,
};
use serde::Serialize;

use super::{
    BoundedCatalog, CatalogDelta, ColumnTypes, FoldImage, HeadMemory, LeafPage, head, PAGE_FORMAT, PageCache,
    PageRef, PageStore, RootSection, SchemaPage, SchemaTable, SketchImages, StatsPage, StatsTable, TablePage, encode_table,
    root_step, section_sizes::SectionSizes,
    TopMeta, TopPage, TopSalt, decode_table,
    census_pages::CensusPages, corrupt, decode, decode_schema, encode, encode_schema, encoded, encode_top, root_name, sha256,
    TopTail, tables::{TableBody, TopTables},
};
use rtdb_storage_encoding::schema::Schema;
use rtdb_history::Entry;
use rtdb_catalog::NoSuccessors;
use crate::HeadExtension;
use crate::catalog_image::decision::{PageAllocation, PageLimit};
use rtdb_history::admission::SchemaInventory;
use rtdb_catalog::{TableCatalog, TableMeta};
use super::extension::{missing_admission, required_extension, retired_layout};
use rtdb_storage_encoding::coord::Lsn;
use crate::history::{DbHead, IndexHead, InstantSeriesManifest};
use super::series_catalog::SeriesCatalog;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_w39_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_w43_step;

const SERIES: &[&str] = &[InstantSeriesManifest::NAME];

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

pub const ROOT_PAGE_BYTES: usize = rtdb_blob::WHOLE_OBJECT_BYTES / 16 * 15;

/// The top page authenticates each schema slice in order. Only the last one may be short.
pub(super) const SCHEMA_WIDTH: usize = 256 * 1024;
const _: () = assert!(SCHEMA_WIDTH <= ROOT_PAGE_BYTES);

pub(super) fn require_schema_extent(slot: usize, count: usize, bytes: usize) -> Result<()> {
    if !root_step::schema_extent(slot, count, bytes, SCHEMA_WIDTH) {
        return Err(corrupt("A checkpoint schema page has a noncanonical extent"));
    }
    Ok(())
}

/// The encoded schema image and the pages holding it, empty when there is no table or name to record.
#[derive(Clone, Debug, Default)]
pub(super) struct SchemaImage {
    bytes: Bytes,
    pub(super) pages: Arc<[PageRef]>,
    /// The head's name-bearing register snapshots ([`IndexHead::is_named_snapshot`]), one encoded entry; empty while
    /// no head is recorded.
    registers: Arc<Vec<u8>>,
}

fn register_page(bytes: &[u8], slot: usize) -> Result<Vec<u8>> {
    head::page(bytes, slot).ok_or_else(|| corrupt("The checkpoint register page is outside its entry"))
}

#[derive(Clone, Debug)]
pub(super) struct RootImage {
    pub(super) database_id: SpaceId,
    /// Of the root this image was last written as or read from. The next root draws its own.
    pub(super) salt: TopSalt,
    /// A shard's catalog id is distinct from the database-wide version line it writes.
    pub(super) version_line: SpaceId,
    pub(super) at: Version,
    pub(super) next_page: u64,
    pub(super) fold: FoldImage,
    pub(super) head: HeadImage,
    pub(super) census: CensusPages,
    pub(super) series: super::SeriesPages,
    pub(super) series_catalog: SeriesCatalog,
    pub(super) schema_page: SchemaImage,
    pub(super) stats_page: StatsImage,
    /// What the head's register snapshots take, by section. It is stored nowhere, and an opener counts it again.
    registers: SectionSizes,
}

impl super::page_names::PageNames for RootImage {
    fn database_id(&self) -> SpaceId { self.database_id }

    fn rename(&mut self, digest: Digest) -> PageAllocation<PageRef> { RootImage::rename(self, digest) }

    fn name_bytes(&mut self, bytes: &[u8]) -> PageAllocation<PageRef> {
        RootImage::name_bytes(self, bytes)
    }
}

impl RootImage {
    pub(super) fn empty(database_id: SpaceId) -> Self {
        #[cfg(any(test, feature = "test-support"))]
        let salt = TopSalt::FIXTURE;
        #[cfg(not(any(test, feature = "test-support")))]
        let salt = TopSalt::MISSING;
        Self {
            database_id, salt, version_line: database_id, at: Version(0), next_page: 0, fold: FoldImage::default(),
            head: HeadImage::default(), series_catalog: SeriesCatalog::default(),
            series: super::SeriesPages::default(), census: CensusPages::default(), schema_page: SchemaImage::default(), stats_page: StatsImage::default(),
            registers: SectionSizes::default(),
        }
    }

    /// The bytes that a head opened from this image keeps in memory: its registers, its schema page and its statistics page.
    pub(super) fn held_bytes(&self) -> usize {
        root_step::held_root_bytes(self.head.bytes.len(), self.schema_page.bytes.len(), self.stats_page.bytes.len())
            .saturating_add(self.series_catalog.held_bytes())
    }

    fn section_sizes(&self) -> SectionSizes {
        let schema = &self.schema_page;
        let catalog_bytes = root_step::schema_catalog_bytes(schema.bytes.len(), schema.registers.len());
        self.registers.clone().with_catalog(catalog_bytes, self.stats_page.bytes.len())
    }

    pub(super) fn fixed_pages(&self) -> impl Iterator<Item = PageRef> + '_ {
        self.head.pages.iter().copied().chain(self.schema_page.pages.iter().copied()).chain(self.stats_page.page)
    }

    /// A new name for a page whose bytes are unchanged.
    pub(super) fn rename(&mut self, digest: Digest) -> PageAllocation<PageRef> {
        Ok(PageRef { name: self.next_name()?, digest })
    }

    pub(super) fn name_bytes(&mut self, bytes: &[u8]) -> PageAllocation<PageRef> { self.rename(sha256(bytes)) }

    /// Reserve exactly one leaf number, without entering the top subspace.
    pub(super) fn next_name(&mut self) -> PageAllocation<ObjectName> {
        let seq = rtdb_catalog::page_names::readback::issue(&mut self.next_page).ok_or(PageLimit)?;
        Ok(ObjectName { space: self.database_id.into(), seq })
    }

    pub(super) fn name_page<T: Serialize>(&mut self, page: &T) -> PageAllocation<PageRef> {
        self.name_bytes(&encoded(encode(page)))
    }

    pub(super) fn ensure_schema(&mut self, schema: &TableCatalog) -> PageAllocation<()> {
        if self.schema_page.pages.is_empty() { self.rename_schema(schema)?; }
        Ok(())
    }

    /// Names a new schema page when the schema's encoding changed.
    pub(super) fn rename_schema(&mut self, schema: &TableCatalog) -> PageAllocation<()> {
        let page = self.build_schema_page(schema);
        let empty = root_step::schema_page_is_empty(
            page.tables.is_empty(),
            page.registers.is_empty(),
            page.definitions.is_empty(),
            page.index_declarations.is_empty(),
            page.placements.is_empty(),
        );
        let bytes = if empty { Bytes::new() } else { encoded(encode_schema(&page)) };
        if bytes == self.schema_page.bytes { return Ok(()); }
        let mut pages = Vec::with_capacity(bytes.len().div_ceil(SCHEMA_WIDTH));
        for (slot, part) in bytes.chunks(SCHEMA_WIDTH).enumerate() {
            let digest = sha256(part);
            let held = self.schema_page.pages.get(slot).copied().filter(|page| page.digest == digest);
            pages.push(match held { Some(page) => page, None => self.rename(digest)? });
        }
        self.schema_page.pages = pages.into();
        self.schema_page.bytes = bytes;
        Ok(())
    }

    fn build_schema_page(&self, schema: &TableCatalog) -> SchemaPage {
        SchemaPage {
            tables: schema.entries().map(|entry| SchemaTable {
                oid: entry.oid, table: entry.table.clone(), slug: entry.slug.as_str().to_owned(),
                types: schema.metadata(&entry.table).map(|meta| ColumnTypes {
                    column_types: meta.column_types.clone(), declared_columns: meta.declared_columns.clone(),
                }),
            }).collect(),
            registers: self.schema_page.registers.as_ref().clone(),
            next_oid: root_step::schema_next_oid_or_max(schema.next_oid().ok()),
            schemas: schema.allocated_schemas().map(|(schema, oid)| (schema.clone(), oid)).collect(),
            definitions: schema.definitions().map(|(key, held)| (key.clone(), held.clone())).collect(),
            index_declarations: schema.index_declarations().cloned().collect(),
            placements: schema.placements_by_oid(),
        }
    }

    /// Names a new stats page when the statistics' encoding changed. A table that has counted nothing is left out, and
    /// install reads it back as counting nothing, so a seeded schema needs no stats page.
    pub(super) fn rename_stats(&mut self, schema: &TableCatalog) -> PageAllocation<()> {
        let page = StatsPage {
            tables: schema.entries().filter_map(|entry| {
                let meta = schema.metadata(&entry.table)?;
                Some(StatsTable { oid: entry.oid, row_count: meta.row_count, dropped: meta.sketches_dropped, sketched: meta.sketched })
                    .filter(StatsTable::counts_anything)
            }).collect(),
        };
        let bytes = if page.tables.is_empty() { Bytes::new() }
            else { encoded(encode(&page)) };
        if bytes == self.stats_page.bytes { return Ok(()); }
        self.stats_page.page = (!bytes.is_empty()).then(|| self.rename(sha256(&bytes))).transpose()?;
        self.stats_page.bytes = bytes;
        Ok(())
    }

    /// Records series in their own subtree, other named registers on the schema page,
    /// and remaining registers under the top page. The census rows the live rows count go to
    /// the census pages, since the live rows' snapshot is their summary alone.
    /// A head awaiting its census recount takes no snapshot, so it is refused.
    fn record_head(
        &mut self, head: &DbHead, schema: &TableCatalog, extension: &dyn HeadExtension, inventory: &SchemaInventory,
    ) -> Result<()> {
        let series = head.instant_series();
        let catalog = self.series_catalog.clone();
        let through = head.head().basis.version();
        let (index, changes) = series.checkpoint_values(through, catalog.index())?;
        if catalog.root().is_none() && !index.is_empty() {
            index.require_history(through, head.index().retention.floor_version().0, head.index().lineage.heritable_undone().into_iter())?;
        }
        let (values, dirty) = self.series.clone().revised(self, &series.pages, changes)?;
        self.series_catalog = catalog.revised(self, index, &values, dirty)?;
        self.series = values;
        let snapshots = extension.checkpoint(&head.with_instant_series(InstantSeriesManifest::default()), inventory)?;
        self.record_head_snapshots(head, schema, snapshots)
    }

    fn record_head_snapshots(&mut self, head: &DbHead, schema: &TableCatalog, snapshots: Entry) -> Result<()> {
        let sizes = SectionSizes::of(snapshots.sections()).with_series(self.series_catalog.held_bytes());
        if snapshots.section(InstantSeriesManifest::NAME).is_some() { return Err(corrupt("Duplicate series placement")); }
        let (valueless, named) = snapshots.split(IndexHead::NAMED_SNAPSHOTS);
        if valueless.is_empty() {
            return Err(corrupt("A head checkpoint requires top-page registers"));
        }
        let named = named.encode()?;
        self.registers = sizes;
        if *self.schema_page.registers != named {
            self.schema_page.registers = Arc::new(named);
        }
        // Publication can prune the live registry even when the head registers are unchanged.
        self.rename_schema(schema)?;
        let bytes = valueless.encode()?;
        self.census = self.census.clone().revised(head.census_fold().rows(), self)?;
        if *self.head.bytes == bytes { return Ok(()); }
        let count = head::count(bytes.len());
        let mut pages = Vec::with_capacity(count);
        for (slot, part) in bytes.chunks(head::WIDTH).take(count).enumerate() {
            // The frame length and payload are both fixed by the slice at this slot.
            let held = self.head.pages.get(slot).copied().filter(|_| {
                let (start, end) = root_w39_step::slice_of(slot, self.head.bytes.len(), head::WIDTH);
                self.head.bytes.get(start..end) == Some(part)
            });
            pages.push(match held {
                Some(page) => page,
                None => self.name_bytes(&register_page(&bytes, slot)?)?,
            });
        }
        self.head = HeadImage { bytes: Arc::new(bytes), pages: pages.into() };
        Ok(())
    }

    /// The authenticated register sections from all three placements.
    fn head_sections(&self) -> Result<Option<Entry>> {
        head_sections(&self.head, &self.schema_page, &self.series_catalog)
    }

    fn staging_image(&self) -> Result<crate::history::StagingRoot> {
        let Some(sections) = self.head_sections()? else { return Ok(crate::history::StagingRoot::EMPTY) };
        crate::history::StagingRoot::restore_snapshot(&sections)
    }

    fn cold_archive_image(&self) -> Result<crate::history::ColdArchiveIndex> {
        let decoded = self.head_sections()?.map(|sections| sections.decode_section::<crate::history::ColdArchiveIndex>());
        root_step::cold_index(decoded, crate::history::ColdArchiveIndex::default())
    }

    /// The head the image records, with the separate census rows installed.
    fn head(
        &self, extension: &dyn HeadExtension, inventory: &SchemaInventory,
    ) -> Result<Option<DbHead>> {
        let Some(snapshots) = self.head_sections()? else { return Ok(None) };
        let frontier = self.fold.frontier(Lsn(self.at.0));
        let admitted = IndexHead::checkpoint_admissions(&snapshots, inventory)?;
        if crate::catalog_image::placed(admitted.schemas()) { return Err(retired_layout()); }
        let mut head = extension.open(&snapshots, inventory, frontier)?;
        let through = head.head().basis.version();
        let mut series = self.series_catalog.index().clone();
        series.bind_pages(self.series.clone(), through, head.instant_series().retained_floor())?;
        head.index_mut().instant_series = series;
        head.census_fold_mut().install_rows(self.census.rows().clone())?;
        Ok(Some(head))
    }
}

fn head_sections(head: &HeadImage, schema: &SchemaImage, series: &SeriesCatalog) -> Result<Option<Entry>> {
    match root_step::head_sections_state(head.bytes.is_empty(), schema.registers.is_empty() && series.root().is_none()) {
        root_step::HeadSectionsState::Empty => return Ok(None),
        root_step::HeadSectionsState::MissingHead => {
            return Err(corrupt("Schema registers have no top-page head"));
        }
        root_step::HeadSectionsState::Present => {}
    }
    let valueless = Entry::try_decode(&head.bytes)?;
    let named = Entry::try_decode(&schema.registers)?;
    let floor = series.index().floor_snapshot();
    let register = if floor.is_empty() { Entry::default() } else {
        Entry::single(&floor)?
    };
    valueless.join(named, IndexHead::NAMED_SNAPSHOTS).and_then(|entry| entry.join(register, SERIES)).map(Some)
        .ok_or_else(|| corrupt("A root image keeps a register snapshot on the wrong page"))
}


pub(super) struct CheckedTop {
    pub(super) top: TopPage,
    pub(super) series_catalog: SeriesCatalog,
    pub(super) series: super::SeriesPages,
    page: SchemaPage,
    schema_page: SchemaImage,
    head: HeadImage,
    registers: SectionSizes,
    weight: usize,
}

impl PageStore {
    /// Has the node pay for `bytes` of the root that is opened, before they are decoded.
    fn require_memory(&self, bytes: usize, largest: Option<(RootSection, usize)>) -> Result<()> {
        self.memory.as_ref().map_or(Ok(()), |memory| memory.require(bytes, largest))
    }

    pub(super) async fn checked_top(&self, root: PageRef) -> Result<CheckedTop> {
        let (top, mut weight) = self.read_top(root).await?;
        // The top page tells the size of the registers before they are read: every page of them but the last is full.
        let registers_within = match &top.head {
            TopMeta::Inline(bytes) => bytes.len(),
            TopMeta::Paged(pages) => root_step::paged_register_bound(pages.len(), head::WIDTH),
        };
        self.require_memory(registers_within, None)?;
        let (page, schema_page) = self.load_schema_page(&top.schema, registers_within).await?;
        let head = self.load_head_image(&top.head, &mut weight).await?;
        let held = head.bytes.len().saturating_add(schema_page.bytes.len());
        let (series_catalog, series) = SeriesCatalog::read(self, top.series, held).await?;
        let series_bytes = series_catalog.held_bytes();
        weight = weight.saturating_add(series_bytes);
        let sections = head_sections(&head, &schema_page, &series_catalog)?;
        if let Some(sections) = &sections {
            let admission: rtdb_history::admission::SchemaAdmitted = sections.decode_section()?
                .ok_or_else(|| corrupt("The catalog checkpoint lacks schema admission"))?;
            if crate::catalog_image::placed(admission.schemas()) {
                return Err(retired_layout());
            }
            IndexHead::checkpoint_admissions(sections, &self.codec.inventory()?)?;
            if top.series.is_some() { IndexHead::check_series_history(sections, series_catalog.index())?; }
        }
        finish_checked_top(top, page, schema_page, head, sections, weight, series_catalog, series)
    }

    async fn load_schema_page(&self, pages: &[PageRef], registers_within: usize) -> Result<(SchemaPage, SchemaImage)> {
        let Some((last, full)) = pages.split_last() else { return Ok((SchemaPage::default(), SchemaImage::default())); };
        // Open the tail first. Its checked length gives the entire charge before allocating or reading the prefix.
        let tail = self.fetch(*last).await?;
        require_schema_extent(full.len(), pages.len(), tail.len())?;
        let size = root_step::schema_image_size(full.len(), SCHEMA_WIDTH, tail.len(), isize::MAX as usize)
            .ok_or_else(|| corrupt("The schema image exceeds the address space"))?;
        self.require_memory(root_step::saturating_add_usize(registers_within, size), None)?;
        let bytes = if full.is_empty() {
            tail
        } else {
            let mut image = Vec::new();
            image.try_reserve_exact(size).map_err(|error| Anomaly::from_code(
                rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED, format!("Cannot reserve {size} bytes for the schema image: {error}"),
            ))?;
            for (slot, page) in full.iter().enumerate() {
                let part = self.fetch(*page).await?;
                require_schema_extent(slot, pages.len(), part.len())?;
                image.extend_from_slice(&part);
            }
            image.extend_from_slice(&tail);
            Bytes::from(image)
        };
        let page = decode_schema(&bytes)?;
        let schema = SchemaImage { bytes, pages: pages.into(), registers: Arc::new(page.registers.clone()) };
        Ok((page, schema))
    }

    async fn load_head_image(&self, meta: &TopMeta, weight: &mut usize) -> Result<HeadImage> {
        match meta {
            TopMeta::Inline(bytes) => Ok(HeadImage { bytes: Arc::new(bytes.clone()), pages: Arc::default() }),
            TopMeta::Paged(pages) => {
                let mut bytes = Vec::new();
                for (slot, page) in pages.iter().enumerate() {
                    let raw = self.fetch(*page).await?;
                    *weight = root_step::saturating_add_usize(*weight, raw.len());
                    if !head::append(&mut bytes, &raw, slot, pages.len(), isize::MAX as usize) {
                        return Err(corrupt("A checkpoint register page has a noncanonical extent"));
                    }
                }
                Ok(HeadImage { bytes: Arc::new(bytes), pages: pages.as_slice().into() })
            }
        }
    }

}

fn finish_checked_top(
    top: TopPage,
    page: SchemaPage,
    schema_page: SchemaImage,
    head: HeadImage,
    sections: Option<Entry>,
    weight: usize,
    series_catalog: SeriesCatalog,
    series: super::SeriesPages,
) -> Result<CheckedTop> {
    if top.extension_refs.is_some() {
        return Err(missing_admission());
    }
    top.require_distinct_table_oids()?;
    let weight = root_step::saturating_add_usize(weight, schema_page.bytes.len());
    let registers = SectionSizes::of(sections.iter().flat_map(Entry::sections)).with_series(series_catalog.held_bytes());
    Ok(CheckedTop { top, page, schema_page, head, registers, weight, series_catalog, series })
}

fn index_stats_tables(counted: StatsPage) -> Result<BTreeMap<u32, StatsTable>> {
    let mut counts: BTreeMap<u32, StatsTable> = BTreeMap::new();
    for table in counted.tables {
        if let Some(repeated) = counts.insert(table.oid, table) {
            return Err(corrupt(format!("The stats page counts table oid {} twice", repeated.oid)));
        }
    }
    Ok(counts)
}

fn collect_schema_entries(
    tables: Vec<SchemaTable>,
    counts: &mut BTreeMap<u32, StatsTable>,
) -> Result<(Vec<TableEntry>, BTreeMap<TableRef, TableMeta>)> {
    let mut entries = Vec::with_capacity(tables.len());
    let mut stats = BTreeMap::new();
    for wire in tables {
        if let Some(types) = wire.types {
            let StatsTable { row_count, dropped, sketched, .. } = counts.remove(&wire.oid).unwrap_or_default();
            stats.insert(wire.table.clone(), TableMeta {
                column_types: types.column_types, declared_columns: types.declared_columns, row_count, hlls: BTreeMap::new(),
                sketches_dropped: dropped, sketched,
            });
        }
        entries.push(TableEntry { oid: wire.oid, table: wire.table, slug: TableSlug::recorded(wire.slug)? });
    }
    Ok((entries, stats))
}

/// The table registry that a schema page and its stats page record, and the table each oid names. Refuses pages that disagree.
fn named_tables(page: SchemaPage, counted: StatsPage) -> Result<(TableCatalog, BTreeMap<u32, TableRef>)> {
    let mut counts = index_stats_tables(counted)?;
    let (entries, stats) = collect_schema_entries(page.tables, &mut counts)?;
    if !counts.is_empty() {
        return Err(corrupt("The stats page counts a table the schema page records no column types for"));
    }
    let by_oid: BTreeMap<u32, TableRef> = entries.iter().map(|entry| (entry.oid, entry.table.clone())).collect();
    if !root_step::oids_are_unique(by_oid.len(), entries.len()) {
        return Err(corrupt("The schema page names one table oid twice"));
    }
    let schema = TableCatalog::from_schema(entries, stats)?.with_next_oid(page.next_oid).with_definitions(page.definitions)?
        .with_recorded_schemas(page.schemas)?
        .with_recorded_index_declarations(page.index_declarations)?
        .with_recorded_placements(page.placements)?;
    Ok((schema, by_oid))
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
        for page in std::iter::once(root).chain(self.root.fixed_pages()) { store.fetch(page).await?; }
        self.root.series_catalog.recheck(store).await
    }

    pub(super) async fn read(store: &PageStore, root: PageRef) -> Result<(Self, usize)> {
        let CheckedTop { top, page, schema_page, head, registers, mut weight, series_catalog, series } = store.checked_top(root).await?;
        let frontier = top.tail.frontier.map(Version);
        let stats_ref = top.stats;
        let (stats_bytes, counted) = match stats_ref {
            Some(reference) => {
                let bytes = store.fetch(reference).await?;
                let held = root_step::held_root_bytes(head.bytes.len(), schema_page.bytes.len(), bytes.len());
                store.require_memory(held.saturating_add(series_catalog.held_bytes()), registers.largest())?;
                let page: StatsPage = decode(&bytes)?;
                (bytes, page)
            }
            None => (Bytes::new(), StatsPage::default()),
        };
        weight = weight.saturating_add(stats_bytes.len());
        let (schema, by_oid) = named_tables(page, counted)?;
        let mut tables = TopTables::from_wire(top.tables, &by_oid)?;
        tables.restore_pruning_frontiers(top.pruning_frontiers, &by_oid)?;
        let mut sketches = BTreeMap::new();
        for sketch in top.sketches {
            let table = by_oid.get(&sketch.oid).filter(|table| schema.metadata(table).is_some())
                .ok_or_else(|| corrupt("The top page names a sketch page of a table the schema page records no column types for"))?;
            if sketches.insert(sketch.oid, (table.clone(), sketch.page)).is_some() {
                return Err(corrupt(format!("The top page names two sketch pages of table oid {}", sketch.oid)));
            }
        }
        let stats_page = StatsImage { bytes: stats_bytes, page: stats_ref };
        let census = CensusPages::read(store, top.census, &mut weight).await?;
        let image = RootImage {
            database_id: SpaceId(root.name.space.bytes()), salt: top.salt, version_line: SpaceId(top.version_line), at: Version(top.at), next_page: top.next_page, fold: FoldImage { frontier, ..top.fold },
            series, series_catalog,
            head, census, schema_page, stats_page, registers,
        };
        Ok((Self { root: image, schema: Arc::new(schema), tables, sketches }, weight))
    }
}

impl BoundedCatalog {
    /// Installs the image an `RootPublish` names: `root` is `root_name(database id, publish.through)` and the published digest.
    /// `names` is the key of the lineage `root` belongs to.
    pub async fn install(
        root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>, codec: &'static dyn HeadExtension,
    ) -> Result<Self> {
        Self::installed(root, PageStore { objects: store, names, codec, memory: None }, cache).await
    }

    /// Installs the image as [`BoundedCatalog::install`] does, with `memory` paying for what the opened head keeps of it.
    /// Refused as busy where the node has no room.
    pub(crate) async fn install_charged(
        root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>, codec: &'static dyn HeadExtension,
        memory: Arc<HeadMemory>,
    ) -> Result<Self> {
        Self::installed(root, PageStore { objects: store, names, codec, memory: Some(memory) }, cache).await
    }

    async fn installed(root: ObjectRef, store: PageStore, cache: Arc<PageCache>) -> Result<Self> {
        let image = cache.installed_image(&store, PageRef::from(root)).await?;
        // An image that the cache held was not charged as it was read, and the registers of any other were taken as full pages.
        store.require_memory(image.root.held_bytes(), image.root.section_sizes().largest())?;
        let pages = image.sketches.iter().map(|(&oid, (_, page))| (oid, *page)).collect();
        let (sketches, hlls_by_oid) = SketchImages::load(&store, pages, cache.sketch_fetches).await?;
        let mut schema = Arc::clone(&image.schema);
        for (oid, hlls) in hlls_by_oid {
            if !hlls.is_empty() {
                let (table, _) = image.sketches.get(&oid).ok_or_else(|| corrupt("A loaded sketch page is absent from its catalog"))?;
                Arc::make_mut(&mut schema).set_hlls(table, hlls);
            }
        }
        let mut root = image.root.clone();
        root.series.attach(store.series_reader());
        Ok(Self { store, root, schema, sketches, tables: image.tables.clone(), cache,
            successors: Arc::new(NoSuccessors), absorbed: None })
    }

    /// Reads the file descriptors an immutable root reaches without opening its sketch payloads: its own image's and, for a
    /// root of roots, every listed shard image's, as `reachable_pages` walks their pages (SHARD-v1 §8, SHARD-v2 §2). A shard
    /// split off another lists the giver's files by reference under the giver's names, so a file one image of the root of roots
    /// dropped is still reached while another image lists it, and collection never takes it from under that image. A file two
    /// images list is named once per image. The walk opens one leaf's descriptors at a time.
    pub fn reachable_files(
        root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>, codec: &'static dyn HeadExtension,
    ) -> impl futures::Stream<Item = Result<Arc<publication::File>>> + Send {
        let store = PageStore { objects: store, names, codec, memory: None };
        let walk = CatalogFileWalk { root: Some(root), tables: Vec::new(), leaf_walk: None, files: Vec::new() };
        futures::stream::try_unfold(walk, move |walk| {
            let (store, cache) = (store.clone(), Arc::clone(&cache));
            async move { step_reachable_files(walk, &store, &cache).await }
        })
    }

    /// The local staging graph protected by this checkpoint while it is a current root: its own head's and, for a root of
    /// roots, each listed shard head's (SHARD-v2 §2).
    pub async fn visit_staging_objects<F>(
        root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: &PageCache, codec: &'static dyn HeadExtension,
        mut visit: impl FnMut(Reached) -> F + Send,
    ) -> Result<bool>
    where F: Future<Output = Result<bool>> + Send,
    {
        let store = PageStore { objects: store, names, codec, memory: None };
        let pages = crate::history::StagingPageReader::new(&store.objects);
        let image = cache.installed_image(&store, PageRef::from(root)).await?;
        image.root.staging_image()?.visit_reachable_objects(&pages, &mut visit).await
    }

    /// The image a fork child writes under `child`: pages it names from here on are `child`'s, and every page it leaves
    /// untouched keeps naming the stored page of the image it was forked from.
    /// So the child's first `write_delta`, from this image, writes only the pages changed since the fork and its top page.
    /// The image must be one whose pages are all stored, as an installed one's are.
    /// The child's own positions run from `basis` up, so the image stands at `basis`: the `Publish` records above the
    /// parent root's cut that it folded are the parent's, and their files are judged by their data-through.
    /// A birth's cap stands at `basis` and holds only the files at or below it. So an image with a table flushed past
    /// `basis` is refused: the child would show that file's rows as if no cap were there.
    /// This judges how far each table is flushed, not each file's data-through. That is enough, because a flush keys its
    /// file at the version it flushes to, and a rewrite at the highest of its inputs (`TrieKey::compacted`). The catalog
    /// does not compare a file's key with its tail, so a writer that keyed a file higher would go unnoticed here.
    /// The refusal is a fault that no retry passes, not a wrong request: a writer publishes no such root.
    pub fn reincarnate(&self, child: SpaceId, basis: Version) -> Result<Self> {
        if child == self.root.database_id {
            return Err(Anomaly::from_code(rtdb_fold_contract::errors::FORK_PAST_ROOT, "A fork cannot reuse its source catalog space"));
        }
        if !self.image_complete(basis) {
            return Err(Anomaly::from_code(rtdb_fold_contract::errors::INSTALL_REFUSED, "The source catalog holds a file past the version of the birth"));
        }
        let mut next = self.clone();
        next.tables.clear_pruning_frontiers();
        next.root.database_id = child;
        next.root.version_line = child;
        next.root.next_page = 0;
        next.root.at = basis;
        Ok(next)
    }

    fn series_budget(&self) -> &Arc<rtdb_budget::memory::MemoryBudget> {
        root_step::series_memory(self.store.memory.as_ref().map(|memory| memory.series_budget()), &self.cache.reads)
    }

    pub async fn localize_fork_pages(&self) -> Result<Self> {
        let mut next = self.clone();
        let own = ObjectSpace::from(next.root.database_id);
        self.localize_table_pages(&mut next, own).await?;
        next.root.series = self.root.series.localized(&mut next.root, self.series_budget()).await?;
        if self.root.series_catalog.pages().any(|page| page.name.space != own)
            || self.root.series.pages().any(|page| page.name.space != own)
        {
            let values = next.root.series.clone();
            next.root.series_catalog = self.root.series_catalog.localized(&mut next.root, &values, self.series_budget())?;
        }
        localize_root_pages(&mut next.root, &mut next.sketches, own)?;
        Ok(next)
    }

    async fn localize_table_pages(&self, next: &mut Self, own: ObjectSpace) -> Result<()> {
        let root = &mut next.root;
        for table in self.tables() {
            let Some(body) = self.load_resident(table).await? else { continue };
            let slot = next.tables.get_mut(table).ok_or_else(|| corrupt("A loaded table is absent from its catalog"))?;
            if slot.page.name.space == own && body.leaves.values().all(|page| page.name.space == own) {
                continue;
            }
            let leaves = localize_leaf_pages(root, &body.leaves, own)?;
            slot.page = root.name_bytes(&encode_table(&TablePage::of(&leaves)))?;
            slot.body = Some(Arc::new(TableBody { objects: body.objects.clone(), counts: body.counts, cat: body.cat.clone(), leaves }));
        }
        Ok(())
    }

    /// The catalog's next page sequence number in the `LEAF_PAGE_SEQ` subspace.
    pub fn next_page(&self) -> u64 { self.root.next_page }

    /// Move only local children in the prepared interval [since_next_page, next_page).
    /// Rebuild parent references and their digests after moving the children.
    pub(crate) async fn with_shifted_fresh_pages(&self, since_next_page: u64, shift: u64) -> Result<Self> {
        use rtdb_catalog::page_names::readback;
        let end = self.root.next_page;
        if !root_step::shift_start_valid(since_next_page, end) {
            return Err(Anomaly::from_code(
                crate::errors::DELTA_BASE,
                "A catalog page shift must start at or below this catalog's next page",
            ));
        }
        let next_page = readback::shifted(end, shift).ok_or(PageLimit)?;
        if root_step::shift_is_noop(shift) {
            return Ok(self.clone());
        }
        let own = ObjectSpace::from(self.root.database_id);
        let is_fresh = |name: &ObjectName| readback::fresh(name.seq, name.space == own, since_next_page, end);
        let shift_name = |name: ObjectName| -> Result<ObjectName> {
            let seq = readback::relocate(name.seq, name.space == own, since_next_page, end, shift).ok_or(PageLimit)?;
            Ok(ObjectName { seq, ..name })
        };
        let shift_ref = |page: PageRef| -> Result<PageRef> {
            Ok(PageRef { name: shift_name(page.name)?, digest: page.digest })
        };
        let mut next = self.clone();
        next.tables.shift_fresh(&is_fresh, &shift_name)?;
        next.root.schema_page.pages = self.root.schema_page.pages.iter().copied().map(shift_ref).collect::<Result<_>>()?;
        if let Some(page) = next.root.stats_page.page {
            next.root.stats_page.page = Some(shift_ref(page)?);
        }
        let mut head_pages = Vec::with_capacity(next.root.head.pages.len());
        for &page in next.root.head.pages.iter() {
            head_pages.push(shift_ref(page)?);
        }
        next.root.head.pages = head_pages.into();
        let range = self.series_range(since_next_page);
        next.root.series = self.root.series.shifted(range.clone(), shift_ref)?;
        next.root.series_catalog.prepare(&self.store, range.clone(), self.series_budget()).await?;
        next.root.series_catalog = next.root.series_catalog.shifted(range, shift_ref, self.series_budget())?;
        next.root.census = next.root.census.shift_fresh(&is_fresh, &shift_name)?;
        next.sketches = next.sketches.shift_fresh(&is_fresh, &shift_name)?;
        next.root.next_page = next_page;
        Ok(next)
    }

    /// Check the prepared image against the page that `publish` names. The digest alone says nothing of the content, since
    /// the page holds its salt. The image takes the salt, the counter and the sketch digests from that one authenticated
    /// page and must then reproduce both digests. So every other field is compared, and no digest is made without the salt.
    ///
    /// The page of a root that was replaced since can be collected. That is refused as `rtdb.catalog/root-collected`, and
    /// a replay then opens on a newer root.
    pub async fn for_publication(
        self, base: u64, publish: &rtdb_catalog::publish::RootPublish,
    ) -> Result<Option<Self>> {
        use rtdb_catalog::page_names::readback;
        if !root_step::publication_bounds_step(base, self.next_page(), readback::representable(publish.through.0)) {
            return Ok(None);
        }
        let root = ObjectRef { name: root_name(self.database_id(), publish.through), digest: publish.root };
        let Some(candidate) = self.with_publication_pages(base, root).await? else { return Ok(None) };
        let comparison = candidate.matches_publication(publish)
            .map_err(|error| (error.code == crate::errors::SKETCH_UNSEALED, error));
        root_step::publication_candidate_step(comparison, candidate)?.map(Self::stored_series).transpose()
    }

    pub(crate) fn stored_series(mut self) -> Result<Self> {
        self.root.series.stored(self.store.series_reader());
        self.root.series_catalog.stored();
        Ok(self)
    }

    /// This image under a salt of its own, for a root that is about to be written. A root that kept the salt of an earlier
    /// one would let its page confirm a guess against the digest of the earlier page.
    pub(crate) fn with_drawn_salt(&self, entropy: &dyn bijection_effects::Entropy) -> Result<Self> {
        let mut next = self.clone();
        next.root.salt = TopSalt::draw(entropy)?;
        Ok(next)
    }

    /// Advance the live read view. Only a subsequent checkpoint names new schema bytes.
    pub fn with_published(&self, t_through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>) -> Self {
        let mut next = self.clone();
        next.root.fold.fold_publish(t_through, window, pin);
        next.schema = next.pruned(Arc::clone(&next.schema));
        next
    }

    pub fn with_floor_raised(&self, time: Timestamp) -> Self {
        let mut next = self.clone();
        next.root.fold.fold_raise(time);
        next.schema = next.pruned(Arc::clone(&next.schema));
        next
    }

    /// `schema` without the definitions ended at or below this catalog's history floor, which a registry adopted from
    /// a head's transactions may still hold.
    pub(super) fn pruned(&self, schema: Arc<TableCatalog>) -> Arc<TableCatalog> {
        schema.without_definitions_ended_before(self.root.fold.read_floor()).map_or(schema, Arc::new)
    }

    /// The catalog recording `head` as its image's head: one snapshot section per register (Pass B §3.4), those that
    /// carry names on the schema page and the rest on the top page, past `head::INLINE` as pages under it.
    pub fn with_head_image_with(
        &self, head: &DbHead, extension: &'static dyn HeadExtension, inventory: &SchemaInventory,
    ) -> Result<Self> {
        let mut next = self.clone();
        next.root.fold.checkpoint_floor();
        let head = head.compact_below(next.root.fold.read_floor())?;
        next.store.codec = extension;
        head.admitted_schemas().require_readable_by(inventory)?;
        if head.placed() { return Err(required_extension()); }
        next.root.record_head(&head, &next.schema, extension, inventory)?;
        Ok(next)
    }

    /// The head the installed image records, if one was recorded, restored from its register snapshots. Refused
    /// where that head's retry floor is below one that a merge of this image reclaimed receipts under.
    pub fn head_image_with(
        &self, extension: &dyn HeadExtension, inventory: &SchemaInventory,
    ) -> Result<Option<DbHead>> {
        let head = self.root.head(extension, inventory)?;
        if head.as_ref().is_some_and(|head| !self.root.fold.reclaimed_within(head.effective_retry_floor())) {
            return Err(corrupt("The image's merges reclaimed receipts above the retry floor its head records"));
        }
        Ok(head)
    }

    /// The staging directory recorded by the authenticated checkpoint.
    pub fn staging_image(&self) -> Result<crate::history::StagingRoot> {
        self.root.staging_image()
    }

    /// The cold archive manifest index recorded by the authenticated checkpoint.
    pub fn cold_archive_image(&self) -> Result<crate::history::ColdArchiveIndex> {
        self.root.cold_archive_image()
    }

    /// Reads a standalone persisted census snapshot written under `database` before a restore or register edit.
    pub async fn read_census_snapshot(&self, database: uuid::Uuid, digest: Digest) -> Result<crate::census::CensusFold> {
        super::census_pages::read_snapshot(&self.store, database, digest).await
    }

    pub(crate) fn check_census_digest(census: &crate::census::CensusFold, expected: Digest) -> Result<()> {
        let derived = super::census_pages::encode_snapshot(census, |_, _| {})?;
        if derived != expected {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The census root disagrees with the applied predecessor"));
        }
        Ok(())
    }

    /// `σ_cat`: what an `RootPublish` names as `fold`, binding the top page and the fold image it holds.
    /// A replay to the same position reproduces it with the salt of that page. Two pages of one state have two of them.
    /// Refuses as [`BoundedCatalog::top_digest`] does.
    pub fn fold_digest(&self, through: Lsn) -> Result<Digest> {
        Ok(self.publication_digests(through)?.1)
    }

    fn publication_digests(&self, through: Lsn) -> Result<(Digest, Digest)> {
        let catalog = self.top_digest(through)?;
        Ok((catalog, sigma_cat(catalog)))
    }

    /// Reconstruct the top page once. The fold must bind that same reconstruction.
    pub fn matches_publication(&self, publish: &rtdb_catalog::publish::RootPublish) -> Result<bool> {
        let (top, fold) = self.publication_digests(publish.through)?;
        Ok(rtdb_catalog::page_names::readback::same_image(&top, &fold, &publish.root, &publish.fold))
    }

    /// Validate the cut and interval before sealing a sketch or creating a page.
    pub(crate) fn require_delta(&self, since: &BoundedCatalog, through: Lsn) -> Result<()> {
        if !root_step::delta_base_valid(
            since.root.database_id == self.root.database_id,
            since.root.next_page,
            self.root.next_page,
        ) {
            return Err(Anomaly::from_code(crate::errors::DELTA_BASE, "A catalog delta must start from an earlier image of the same catalog"));
        }
        if !rtdb_catalog::page_names::readback::representable(through.0) {
            return Err(Anomaly::from_code(crate::errors::ROOT_CUT, "A catalog root's cut exceeds the top-page name space"));
        }
        if !rtdb_catalog::page_names::readback::valid_count(self.root.next_page) {
            return Err(PageLimit.into());
        }
        Ok(())
    }

    /// Reads the schema page, the stats page and the head this image records as an opener of its root does, and refuses the
    /// image where one of them cannot be read: every limit and every rule their readers have holds here, because these are
    /// those readers. A writer that recorded more than a reader takes keeps its last root and its log.
    ///
    /// An opener asks more, which this does not: that the table, sketch and census pages read, that the head stays within
    /// the node's own limits, that it matches the publication, and that every bound's parent row lies at its place.
    ///
    /// A floor raised since the last image is on no page, so an image that leaves it out would open with a lower one.
    pub(crate) fn require_openable(&self) -> Result<()> {
        if !self.root.fold.records_floor() {
            return Err(corrupt("A root records the history floor its files were pruned under"));
        }
        let (schema, stats) = (&self.root.schema_page.bytes, &self.root.stats_page.bytes);
        named_tables(
            match root_step::schema_payload_step(Some(schema)) {
                Some(bytes) => decode_schema(bytes)?,
                None => SchemaPage::default(),
            },
            if stats.is_empty() { StatsPage::default() } else { decode(stats)? },
        )?;
        let codec = self.store.codec;
        match self.head_image_with(codec, &codec.inventory()?)? {
            Some(_) => Ok(()),
            None => Err(corrupt("A root records the head it was cut from")),
        }
    }

    /// What this image takes in its root, by section, without the pages of its files, its sketches and its census rows.
    pub fn section_sizes(&self) -> SectionSizes { self.root.section_sizes() }

    /// Has the node pay for this image in place of the one that was opened or written before it. `false` where it has no room:
    /// the charge then stays as it was, and the database serves on beyond it.
    pub fn follow_memory(&self) -> bool { self.store.memory.as_ref().is_none_or(|memory| memory.hold(self.root.held_bytes())) }

    /// An installed image being rewritten can name stored pages newer than the
    /// chosen base. Only those pages and imports need bytes for this delta.
    pub(crate) async fn prepare_series_delta(&mut self, since: &BoundedCatalog) -> Result<()> {
        let range = self.series_range(since.next_page());
        let budget = Arc::clone(self.series_budget());
        let values = self.root.series.prepared(range.clone(), &budget).await?;
        let mut catalog = self.root.series_catalog.clone();
        catalog.prepare(&self.store, range, &budget).await?;
        self.root.series = values;
        self.root.series_catalog = catalog;
        Ok(())
    }

    fn series_range(&self, start: u64) -> std::ops::Range<PageRef> {
        let (first, end) = root_w43_step::series_bounds(rtdb_catalog::page_names::readback::LEAF_PAGE_SEQ, start, self.next_page());
        let bound = |seq| PageRef {
            name: ObjectName { space: self.root.database_id.into(), seq },
            digest: [0; 32],
        };
        bound(first)..bound(end)
    }

    fn fresh_page(&self, since: &BoundedCatalog, page: &PageRef) -> bool {
        rtdb_catalog::page_names::readback::fresh(
            page.name.seq, page.name.space == ObjectSpace::from(self.root.database_id), since.root.next_page, self.root.next_page,
        )
    }

    /// The pages named since `since`, ending with the top page named for the transaction cut `through` an `RootPublish`
    /// will name. A flush's own `Publish` records lie above its cut, so `at()` may exceed `through`.
    /// Sketch pages are not among them: [`BoundedCatalog::with_sealed_sketches`] stores them first, since the top page
    /// names each by the digest storing it gives.
    pub fn write_delta(&self, since: &BoundedCatalog, through: rtdb_storage_encoding::coord::Lsn) -> Result<CatalogDelta> {
        self.require_delta(since, through)?;
        let fresh = |page: &PageRef| self.fresh_page(since, page);
        let mut pages = Vec::new();
        self.tables.write_pages(&since.tables, &fresh, &mut pages)?;
        self.root.census.write(&fresh, &mut pages);
        let range = self.series_range(since.next_page());
        self.root.series.write(range.clone(), &mut pages)?;
        self.root.series_catalog.write(range, &mut pages)?;
        for (slot, page) in self.root.head.pages.iter().enumerate().filter(|(_, page)| fresh(page)) {
            pages.push((page.name, Bytes::from(register_page(&self.root.head.bytes, slot)?)));
        }
        let schema = &self.root.schema_page;
        for (slot, page) in schema.pages.iter().enumerate().filter(|(_, page)| fresh(page)) {
            let (start, end) = root_w39_step::slice_of(slot, schema.bytes.len(), SCHEMA_WIDTH);
            pages.push((page.name, schema.bytes.slice(start..end)));
        }
        if let Some(page) = self.root.stats_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.root.stats_page.bytes.clone()));
        }
        let (top, digest) = self.top_page(through)?;
        pages.push((root_name(self.root.database_id, through), top));
        Ok(CatalogDelta { pages, top: digest, names: self.store.names.clone() })
    }

    /// The digest of the top page: refuses `rtdb.catalog/sketch-unsealed` for an image naming a sketch page whose
    /// digest it does not hold yet, which [`BoundedCatalog::with_sealed_sketches`] or
    /// [`BoundedCatalog::for_publication`] gives it.
    pub fn top_digest(&self, through: Lsn) -> Result<Digest> { self.top_page(through).map(|(_, digest)| digest) }


    fn top_page(&self, through: Lsn) -> Result<(Bytes, Digest)> {
        if !root_step::head_child_count_matches(self.root.head.pages.len(), head::count(self.root.head.bytes.len())) {
            return Err(corrupt("The checkpoint register entry has the wrong number of children"));
        }
        if !root_w39_step::slices_hold(self.root.schema_page.pages.len(), self.root.schema_page.bytes.len(), SCHEMA_WIDTH) {
            return Err(corrupt("The checkpoint schema image has the wrong number of children"));
        }
        let top = TopPage {
            format: PAGE_FORMAT, salt: self.root.salt.require()?, database_id: self.root.database_id.0, version_line: self.root.version_line.0,
            at: self.root.at.0, next_page: self.root.next_page,
            fold: self.root.fold.clone(),
            head: if self.root.head.pages.is_empty() { TopMeta::Inline(self.root.head.bytes.as_ref().clone()) }
                else { TopMeta::Paged(self.root.head.pages.to_vec()) },
            census: self.root.census.page(),
            schema: self.root.schema_page.pages.to_vec(),
            series: self.root.series_catalog.root(),
            stats: self.root.stats_page.page,
            sketches: self.sketches.top()?,
            tables: self.tables.top(&self.schema)?,
            tail: TopTail::with_frontier(self.root.fold.frontier.map(|version| version.0)),
            pruning_frontiers: self.tables.pruning_frontiers(&self.schema),
            extension_refs: None,
        };
        top.require_addresses()?;
        let bytes = encode_top(&top)?;
        let digest = sha256(&bytes);
        Ok((bytes, digest))
    }
}

struct CatalogFileWalk {
    root: Option<ObjectRef>,
    tables: Vec<(TableRef, super::TableSlot)>,
    leaf_walk: Option<TableFileWalk>,
    files: Vec<Arc<publication::File>>,
}

struct TableFileWalk {
    table: TableRef,
    leaves: std::vec::IntoIter<(Vec<u8>, PageRef)>,
}

async fn step_reachable_files(
    mut walk: CatalogFileWalk,
    store: &PageStore,
    cache: &PageCache,
) -> Result<Option<(Arc<publication::File>, CatalogFileWalk)>> {
    loop {
        if let Some(file) = walk.files.pop() { return Ok(Some((file, walk))); }
        if advance_leaf_walk(&mut walk, store).await? { continue; }
        if advance_table_walk(&mut walk, store).await? { continue; }
        let Some(root) = walk.root.take() else { return Ok(None); };
        let image = cache.installed_image(store, PageRef::from(root)).await?;
        walk.tables.extend(image.tables.keys().filter_map(|table| {
            image.tables.get(table).map(|slot| (table.clone(), slot.clone()))
        }));
        walk.tables.reverse();
    }
}

async fn advance_leaf_walk(walk: &mut CatalogFileWalk, store: &PageStore) -> Result<bool> {
    let Some(table) = &mut walk.leaf_walk else { return Ok(false); };
    if let Some((_, page)) = table.leaves.next() {
        let leaf: LeafPage = decode(&store.fetch(page).await?)?;
        let leaf = leaf.into_leaf(&table.table)?;
        walk.files.extend(leaf.live.values().rev().map(|file| Arc::clone(file.descriptor())));
        return Ok(true);
    }
    walk.leaf_walk = None;
    Ok(false)
}

async fn advance_table_walk(walk: &mut CatalogFileWalk, store: &PageStore) -> Result<bool> {
    let Some((table, slot)) = walk.tables.pop() else { return Ok(false); };
    let page = decode_table(slot.page, &store.fetch(slot.page).await?)?;
    walk.leaf_walk = Some(TableFileWalk { table, leaves: page.leaves.into_iter() });
    Ok(true)
}

fn localize_leaf_pages(
    root: &mut RootImage,
    pages: &imbl::OrdMap<Vec<u8>, PageRef>,
    own: ObjectSpace,
) -> PageAllocation<imbl::OrdMap<Vec<u8>, PageRef>> {
    pages.iter().map(|(prefix, page)| {
        let page = if page.name.space == own { *page } else { root.rename(page.digest)? };
        Ok((prefix.clone(), page))
    }).collect()
}

fn localize_root_pages(root: &mut RootImage, sketches: &mut SketchImages, own: ObjectSpace) -> Result<()> {
    let schema = Arc::clone(&root.schema_page.pages);
    root.schema_page.pages = schema.iter().copied().map(|page| {
        if page.name.space == own { Ok(page) } else { root.rename(page.digest) }
    }).collect::<PageAllocation<_>>()?;
    if let Some(page) = root.stats_page.page.filter(|page| page.name.space != own) {
        root.stats_page.page = Some(root.rename(page.digest)?);
    }
    let pages = Arc::clone(&root.head.pages);
    root.head.pages = pages.iter().copied().map(|page| {
        if page.name.space == own { Ok(page) } else { root.rename(page.digest) }
    }).collect::<PageAllocation<_>>()?;
    root.census = root.census.clone().localize(root)?;
    sketches.localize(root)?;
    Ok(())
}

#[cfg(test)]
mod register_tests {
    use super::*;

    #[test]
    fn only_a_pair_of_empty_register_lists_means_no_head() -> Result<()> {
        let head = DbHead::genesis([1; 16]);
        let mut root = RootImage::empty(SpaceId([0; 32]));
        assert!(root.head_sections()?.is_none());
        let (top, named) = head.snapshots()?.split(IndexHead::NAMED_SNAPSHOTS);
        assert!(!top.is_empty() && !named.is_empty());
        for malformed in [Entry::default(), named.clone()] {
            let refusal = root.record_head_snapshots(&head, &TableCatalog::default(), malformed).unwrap_err();
            assert_eq!(refusal.code, crate::errors::CORRUPT_PAGE);
            assert!(root.head_sections()?.is_none());
            assert_eq!(root.next_page, 0);
        }
        root.schema_page.registers = Arc::new(named.encode()?);
        assert_eq!(root.head_sections().unwrap_err().code, crate::errors::CORRUPT_PAGE);
        root.head.bytes = Arc::new(top.encode()?);
        assert_eq!(root.head_sections()?, top.join(named, IndexHead::NAMED_SNAPSHOTS));
        Ok(())
    }
}
