use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_fold::digest::{CatalogMetadata, sigma_cat};
use rtdb_format::{catalog::TableEntry, keys::TableSlug};
use rtdb_storage::ObjectStore;
use rtdb_types::{Anomaly, ObjectNameKey, Result, TableRef, Timestamp, kernel::{DatabaseId, Digest, ObjectName, ObjectRef, Pos}};
use serde::Serialize;

use super::{
    BoundedCatalog, CatalogDelta, ColumnTypes, FoldImage, LEAF_PAGE_SEQ, LeafPage, MetaPage, PAGE_FORMAT, PageCache,
    PageRef, PageStore, Scalars, SchemaPage, SchemaTable, SketchImage, SketchImages, StatsPage, StatsTable,
    TOP_PAGE_SEQ, TablePage, TableSlot, TopMeta, TopPage, TopSketch, TopTable, WireRef,
    corrupt, custody_of_wire, decode, encode, read_sketch_page, revocations_of_wire, root_name, sha256,
};
use crate::{TableCatalog, TableMeta, catalog::publish::TableRetirement, fold_meta::FoldMeta};

/// The serialized `FoldMeta`: inline in the top page while it is small, otherwise split over pages the top page names.
#[derive(Clone, Debug, Default)]
pub(super) struct MetaImage {
    bytes: Arc<Vec<u8>>,
    pub(super) pages: Vec<PageRef>,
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
    /// The fold metadata's name-bearing part, CBOR-encoded; empty while it records nothing.
    names: Arc<Vec<u8>>,
}

const INLINE_META_BYTES: usize = if cfg!(test) { 16 } else { 64 << 10 };
const META_PAGE_BYTES: usize = if cfg!(test) { 32 } else { 256 << 10 };

#[derive(Clone, Debug)]
pub(super) struct RootImage {
    pub(super) database_id: DatabaseId,
    pub(super) at: Pos,
    pub(super) next_page: u64,
    pub(super) fold: FoldImage,
    pub(super) fold_meta: MetaImage,
    pub(super) schema_page: SchemaImage,
    pub(super) stats_page: StatsImage,
}

impl RootImage {
    pub(super) fn empty(database_id: DatabaseId) -> Self {
        Self {
            database_id, at: Pos(0), next_page: 0, fold: FoldImage::default(),
            fold_meta: MetaImage::default(), schema_page: SchemaImage::default(), stats_page: StatsImage::default(),
        }
    }

    pub(super) fn pages(&self) -> impl Iterator<Item = PageRef> + '_ {
        self.fold_meta.pages.iter().copied().chain(self.schema_page.page).chain(self.stats_page.page)
    }

    /// A new name for a page whose bytes are unchanged.
    fn rename(&mut self, digest: Digest) -> PageRef { PageRef { name: self.next_name(), digest } }

    /// The next page name of this database id.
    pub(super) fn next_name(&mut self) -> ObjectName {
        let name = ObjectName { database_id: self.database_id, seq: LEAF_PAGE_SEQ | self.next_page };
        self.next_page += 1;
        name
    }

    pub(super) fn name_page<T: Serialize>(&mut self, page: &T) -> PageRef {
        let name = ObjectName { database_id: self.database_id, seq: LEAF_PAGE_SEQ | self.next_page };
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
            names: self.schema_page.names.as_ref().clone(),
            next_oid: schema.next_oid().unwrap_or(u32::MAX),
            definitions: schema.definitions().map(|(key, held)| (key.clone(), held.clone())).collect(),
        };
        let bytes = if page.tables.is_empty() && page.names.is_empty() && page.definitions.is_empty() { Bytes::new() }
            else { encode(&page).expect("catalog pages are plain data and always encode") };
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

    fn record_fold_meta(&mut self, meta: &FoldMeta, schema: &TableCatalog) -> Result<()> {
        let named = meta.named();
        let names = if named.is_empty() { Vec::new() } else { cbor(&named)? };
        if *self.schema_page.names != names {
            self.schema_page.names = Arc::new(names);
            self.rename_schema(schema);
        } else if self.schema_page.page.is_none() {
            self.rename_schema(schema);
        }
        // Self-describing, so the fields `FoldMeta` skips while empty decode as their defaults.
        let bytes = cbor(meta)?;
        if *self.fold_meta.bytes == bytes { return Ok(()); }
        let pages: Vec<PageRef> = if bytes.len() <= INLINE_META_BYTES { Vec::new() } else {
            bytes.chunks(META_PAGE_BYTES).map(|chunk| self.name_page(&MetaPage { bytes: chunk.to_vec() })).collect()
        };
        self.fold_meta = MetaImage { bytes: Arc::new(bytes), pages };
        Ok(())
    }
    /// The fold metadata of the installed image, if one was recorded.
    fn fold_meta(&self) -> Result<Option<FoldMeta>> {
        if self.fold_meta.bytes.is_empty() { return Ok(None); }
        let meta: FoldMeta = ciborium::from_reader(self.fold_meta.bytes.as_slice()).map_err(|error| corrupt(error.to_string()))?;
        if self.schema_page.names.is_empty() { return Ok(Some(meta)); }
        let named = ciborium::from_reader(self.schema_page.names.as_slice()).map_err(|error| corrupt(error.to_string()))?;
        Ok(Some(meta.with_named(named)))
    }
}

impl BoundedCatalog {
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
        let mut sketches = SketchImages::default();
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
        let image = RootImage {
            database_id: root.name.database_id, at: Pos(top.at), next_page: top.next_page, fold: top.fold,
            fold_meta, schema_page, stats_page,
        };
        Ok(Self { store, root: image, schema: Arc::new(schema), sketches, tables, cache,
            successors: Arc::new(super::NoSuccessors), absorbed: None })
    }

    /// The image a fork child writes under `child`: pages it names from here on are `child`'s, and every page it leaves
    /// untouched keeps naming the stored page of the image it was forked from.
    /// So the child's first `write_delta`, from this image, writes only the pages changed since the fork and its top page.
    /// The image must be one whose pages are all stored, as an installed one's are.
    /// The child's own positions run from `basis` up, so the image stands at `basis`: the `Publish` records above the
    /// parent root's cut that it folded are the parent's, and their files are judged by their data-through.
    pub fn reincarnate(&self, child: DatabaseId, basis: Pos) -> Self {
        let mut next = self.clone();
        next.root.database_id = child;
        next.root.next_page = 0;
        next.root.at = basis;
        next
    }

    /// The catalog after the `RootPublish` of a root through `t_through` is folded under the history window `window` and
    /// the oldest pin `pin`.
    /// This catalog folding an `RootPublish`: the history floor raised, and the definitions ended at or below the floor
    /// pruned from the registry and its schema page.
    pub fn with_published(&self, t_through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>) -> Self {
        let mut fold = self.root.fold.clone();
        fold.fold_publish(t_through, window, pin);
        let mut next = self.with_fold(fold);
        if let Some(schema) = next.schema.without_definitions_ended_by(next.root.fold.read_floor()) {
            next.schema = Arc::new(schema);
            next.root.rename_schema(&next.schema);
        }
        next
    }

    /// `schema` without the definitions ended at or below this catalog's history floor, which a registry adopted from
    /// a head's transactions may still hold.
    pub(super) fn pruned(&self, schema: Arc<TableCatalog>) -> Arc<TableCatalog> {
        schema.without_definitions_ended_by(self.root.fold.read_floor()).map_or(schema, Arc::new)
    }

    /// Whether this catalog is `root`'s but for the history floor folded since. One naming a sketch page it has not
    /// stored has changed since any root.
    pub fn is_unchanged_since(&self, root: &Self) -> bool {
        let floored = root.with_fold(FoldImage { readable_from: self.root.fold.readable_from, ..root.root.fold.clone() });
        matches!((floored.top_digest(), self.top_digest()), (Ok(root), Ok(this)) if root == this)
    }
    /// The catalog recording `meta` as its fold metadata; past `INLINE_META_BYTES` it is written as pages under the top page.
    /// Its name-bearing part goes to the schema page.
    pub fn with_fold_meta(&self, meta: &FoldMeta) -> Result<Self> {
        let mut next = self.clone();
        next.root.record_fold_meta(meta, &next.schema)?;
        Ok(next)
    }

    /// The fold metadata of the installed image, if one was recorded.
    pub fn fold_meta(&self) -> Result<Option<FoldMeta>> { self.root.fold_meta() }

    /// `σ_cat`: what an `RootPublish` names as `fold`, binding the top page with the intake high-water marks and the history
    /// floor, so replay to the same position reproduces it.
    /// Refuses as [`BoundedCatalog::top_digest`] does.
    pub fn fold_digest(&self) -> Result<Digest> {
        Ok(sigma_cat(&CatalogMetadata {
            catalog: self.top_digest()?, intake: &self.root.fold.intake(), history_floor: Pos(self.root.fold.history_floor),
        }))
    }

    /// The pages named since `since`, ending with the top page named for the transaction cut `through` an `RootPublish`
    /// will name. A flush's own `Publish` records lie above its cut, so `at()` may exceed `through`.
    /// Sketch pages are not among them: [`BoundedCatalog::with_sealed_sketches`] stores them first, since the top page
    /// names each by the digest storing it gives.
    pub fn write_delta(&self, since: &BoundedCatalog, through: Pos) -> Result<CatalogDelta> {
        if since.root.database_id != self.root.database_id || since.root.next_page > self.root.next_page {
            return Err(Anomaly::incorrect("rtdb.catalog/delta-base", "A catalog delta must start from an earlier image of the same catalog"));
        }
        if through.0 & TOP_PAGE_SEQ != 0 {
            return Err(Anomaly::incorrect("rtdb.catalog/root-cut", "A catalog root's cut exceeds the top-page name space"));
        }
        let fresh = |page: &PageRef| page.name.database_id == self.root.database_id && page.name.seq & !LEAF_PAGE_SEQ >= since.root.next_page;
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
        for (chunk, page) in self.root.fold_meta.bytes.chunks(META_PAGE_BYTES).zip(&self.root.fold_meta.pages).filter(|(_, page)| fresh(page)) {
            pages.push((page.name, encode(&MetaPage { bytes: chunk.to_vec() })?));
        }
        if let Some(page) = self.root.schema_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.root.schema_page.bytes.clone()));
        }
        if let Some(page) = self.root.stats_page.page.filter(|page| fresh(page)) {
            pages.push((page.name, self.root.stats_page.bytes.clone()));
        }
        let (top, digest) = self.top_page()?;
        pages.push((root_name(self.root.database_id, through), top));
        Ok(CatalogDelta { pages, top: digest, names: self.store.names.clone() })
    }

    /// The digest of the top page: refuses `rtdb.catalog/sketch-unsealed` for an image naming a sketch page whose
    /// digest it does not hold yet, which [`BoundedCatalog::with_sealed_sketches`] or
    /// [`BoundedCatalog::with_adopted_sketches`] gives it.
    pub fn top_digest(&self) -> Result<Digest> { self.top_page().map(|(_, digest)| digest) }

    fn top_page(&self) -> Result<(Bytes, Digest)> {
        let top = TopPage {
            format: PAGE_FORMAT, database_id: self.root.database_id.0, at: self.root.at.0, next_page: self.root.next_page,
            fold: self.root.fold.clone(),
            fold_meta: if self.root.fold_meta.pages.is_empty() { TopMeta::Inline(self.root.fold_meta.bytes.as_ref().clone()) }
                else { TopMeta::Paged(self.root.fold_meta.pages.iter().copied().map(WireRef::of).collect()) },
            schema: self.root.schema_page.page.map(WireRef::of),
            stats: self.root.stats_page.page.map(WireRef::of),
            sketches: self.sketches.top()?,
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
}

fn cbor<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).map_err(|error| Anomaly::fault("rtdb.catalog/fold-meta", error.to_string()))?;
    Ok(bytes)
}
