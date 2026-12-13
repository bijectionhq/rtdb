//! Descriptors for the persisted catalog pages and their canonical encodings.

use super::*;

#[derive(Serialize, Deserialize)]
pub(super) struct WireRef { pub(super) database_id: Digest, pub(super) seq: u64, pub(super) digest: Digest }

impl WireRef {
    pub(super) fn of(page: PageRef) -> Self { Self { database_id: page.name.space.bytes(), seq: page.name.seq, digest: page.digest } }
    pub(super) fn into_ref(self) -> PageRef {
        PageRef { name: ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes(self.database_id), seq: self.seq }, digest: self.digest }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct TopPage {
    pub(super) format: u32,
    pub(super) database_id: Digest,
    pub(super) version_line: Digest,
    pub(super) at: u64,
    pub(super) next_page: u64,
    pub(super) fold: FoldImage,
    pub(super) head: TopMeta,
    pub(super) census: Option<WireRef>,
    pub(super) schema: Option<WireRef>,
    pub(super) stats: Option<WireRef>,
    /// Each sketch page by table oid, committed to by its digest alone.
    pub(super) sketches: Vec<TopSketch>,
    pub(super) tables: Vec<TopTable>,
    /// What follows the positional fields only where present; [`encode_top`] writes it and [`decode_top`] reads it.
    #[serde(skip)]
    pub(super) tail: TopTail,
    #[serde(skip)]
    pub(super) pruning_frontiers: Vec<(u32, Timestamp)>,
    /// The page of the head's anchor table (SHARD-v2 §5.1 §2), written after the pruning frontiers only where the shard
    /// anchors a unit, so a database never placed writes the bytes it wrote before.
    #[serde(skip)]
    pub(super) anchors: Option<WireRef>,
    /// The merges and masked counts of a [`PAGE_FORMAT_MASKED`] page (SHARD-v2 R60 P1 §5), present exactly in that format.
    #[serde(skip)]
    pub(super) masked: Option<MaskedTail>,
}

impl TopPage {
    /// Projects the authenticated top into the references needed by the page walk and delta graph.
    pub(super) fn dependencies(mut self) -> Result<TopDependencies> {
        let roots = self.shard_roots()?.into_iter().map(|listed| listed.root).collect();
        let meta = match self.head {
            TopMeta::Inline(_) => Vec::new(),
            TopMeta::Paged(pages) => pages.into_iter().map(WireRef::into_ref).collect(),
        };
        Ok(TopDependencies {
            roots,
            meta,
            census: self.census.map(WireRef::into_ref),
            schema: self.schema.map(WireRef::into_ref),
            stats: self.stats.map(WireRef::into_ref),
            anchors: self.anchors.map(WireRef::into_ref),
            sketches: self.sketches.into_iter().map(|sketch| sketch.page.into_ref()).collect(),
            tables: self.tables.into_iter().map(|table| table.page.into_ref()).collect(),
        })
    }

    /// The shard roots home's root lists, in shard order.
    pub(super) fn shard_roots(&mut self) -> Result<Vec<ShardRoot>> {
        let roots: Vec<ShardRoot> = self.tail.shards.take().unwrap_or_default().into_iter()
            .map(WireShardRoot::into_root).collect::<Result<_>>()?;
        if !roots.windows(2).all(|pair| pair[0].shard < pair[1].shard) {
            return Err(corrupt("The root of roots lists its shards out of order or twice"));
        }
        Ok(roots)
    }

    /// The places the page's shard owns, `None` for all of them.
    pub(super) fn places(&mut self) -> Result<Option<Vec<rtdb_format::log_record::shard::PlaceRange>>> {
        self.tail.places.take().map(|places| places.into_iter().map(WirePlace::into_range).collect::<Result<Vec<_>>>()).transpose()
    }
}

pub(super) struct TopDependencies {
    pub(super) roots: Vec<ObjectRef>,
    pub(super) meta: Vec<PageRef>,
    pub(super) census: Option<PageRef>,
    pub(super) schema: Option<PageRef>,
    pub(super) stats: Option<PageRef>,
    pub(super) anchors: Option<PageRef>,
    pub(super) sketches: Vec<PageRef>,
    pub(super) tables: Vec<PageRef>,
}

/// The catalog's name-bearing page: each table's oid with its name, slug and column types, and the head's register
/// snapshots that carry names.
/// Definitions, constraint literals included, are not entity data, so no erasure rewrites it.
#[derive(Default, Serialize, Deserialize)]
pub(super) struct SchemaPage {
    pub(super) tables: Vec<SchemaTable>,
    /// The head's name-bearing register snapshots, one encoded entry.
    pub(super) registers: Vec<u8>,
    /// The oid allocator's high-water mark, which no oid a table held or was renewed away from reaches.
    pub(super) next_oid: u32,
    /// The ordinal each definition version was given, the row that put it and when a later event on the row ended it;
    /// it names the definitions by their rows' `_id`s.
    pub(super) definitions: Vec<(crate::catalog::DefinitionKey, crate::catalog::HeldDefinition)>,
    /// Generic side-index declarations held in this database's captured table catalog (Pass K §2, §3 Q1).
    pub(super) index_declarations: Vec<rtdb_format::derived::IndexDeclaration>,
    /// The placement class of each placed table by its oid (SHARD-v1 §7); every table it leaves out is at `Home`.
    /// [`encode_schema`] writes it after the page only where a table is placed, so a page that places none keeps the
    /// bytes it had before placement classes.
    #[serde(skip)]
    pub(super) placements: Vec<(u32, rtdb_value::id::PlacementClass)>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct SchemaTable {
    pub(super) oid: u32,
    pub(super) table: TableRef,
    pub(super) slug: String,
    /// `None` for a table the catalog holds no statistics for, which the stats page then does not count.
    pub(super) types: Option<ColumnTypes>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct ColumnTypes {
    pub(super) column_types: StructFields<LogicalType>,
    pub(super) declared_columns: StructFields<LogicalType>,
}

/// The catalog's statistics page: by table oid, the row count and the marks of the table's sketch drops and changes.
/// No value derives any of it, so no erase punctures it.
#[derive(Default, Serialize, Deserialize)]
pub(super) struct StatsPage {
    pub(super) tables: Vec<StatsTable>,
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct StatsTable {
    pub(super) oid: u32,
    pub(super) row_count: i64,
    pub(super) dropped: Option<SketchDrop>,
    pub(super) sketched: SketchGeneration,
}

impl StatsTable {
    /// Whether the table counts anything a stats page records: a table that does not is left out of the page.
    pub(super) fn counts_anything(&self) -> bool {
        self.row_count != 0 || self.dropped.is_some() || self.sketched != SketchGeneration::default()
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum TopMeta { Inline(Vec<u8>), Paged(Vec<WireRef>) }

#[derive(Serialize, Deserialize)]
pub(super) struct MetaPage { pub(super) bytes: Vec<u8> }

/// A table page: its leaf pages by IID partition prefix, then, only where some leaf masks a file, the mask page of each
/// such leaf by the same prefix (SHARD-v2 R60 P1 §5), so a table no merge composed keeps the bytes it had before masks.
#[derive(Serialize, Deserialize)]
pub(super) struct TablePage {
    pub(super) leaves: Vec<(Vec<u8>, WireRef)>,
    #[serde(skip)]
    pub(super) masks: Vec<(Vec<u8>, WireRef)>,
}

impl TablePage {
    pub(super) fn of(leaves: &OrdMap<Vec<u8>, PageRef>, masks: &OrdMap<Vec<u8>, PageRef>) -> Self {
        let wire = |pages: &OrdMap<Vec<u8>, PageRef>| pages.iter().map(|(prefix, page)| (prefix.clone(), WireRef::of(*page))).collect();
        Self { leaves: wire(leaves), masks: wire(masks) }
    }
}

/// A table page's bytes: its leaves, then its mask pages only where it names one.
pub(super) fn encode_table(page: &TablePage) -> Bytes {
    let mut bytes = bincode::serialize(page).expect("catalog pages are plain data and always encode");
    if !page.masks.is_empty() {
        bincode::serialize_into(&mut bytes, &page.masks).expect("catalog pages are plain data and always encode");
    }
    Bytes::from(bytes)
}

/// The table page [`encode_table`] wrote: mask pages, where present, each of a leaf the page names, in prefix order.
pub(super) fn decode_table(bytes: &[u8]) -> Result<TablePage> {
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
pub(super) struct WireLife {
    pub(super) database_id: Digest,
    pub(super) seq: u64,
    pub(super) admitted: u64,
    pub(super) removed: Option<u64>,
    pub(super) first: u64,
    pub(super) producer: Digest,
    pub(super) source_catalog: Digest,
}

#[derive(Serialize, Deserialize)]
pub(super) struct LeafPage {
    /// The canonical descriptor body of each live file; its `FileMeta` is projected from it on load.
    pub(super) live: Vec<Vec<u8>>,
    pub(super) life: Vec<WireLife>,
}

impl LeafPage {
    pub(super) fn life_edges(&self) -> Result<Vec<ObjectRef>> {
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

    pub(super) fn of(leaf: &Leaf) -> Self {
        Self {
            live: leaf.live.values().map(|file| file.descriptor().descriptor_body()).collect(),
            life: leaf.life.iter().map(|(name, life)| WireLife {
                database_id: name.space.bytes(), seq: name.seq, admitted: life.admitted.0, removed: life.removed.map(|pos| pos.0),
                first: life.first.0, producer: life.producer.0, source_catalog: life.source_catalog.0,
            }).collect(),
        }
    }

    pub(super) fn into_leaf(self, table: &TableRef) -> Result<Leaf> {
        let mut leaf = Leaf::default();
        for body in self.live {
            let file = LiveFile::new(publication::File::decode_descriptor_body(&body)?)
                .map_err(|error| corrupt(format!("A catalog leaf holds an invalid file descriptor: {error}")))?;
            file.descriptor().require_held_unit_evidence(table)?;
            leaf.live.insert(file.meta().object.name, file);
        }
        for life in self.life {
            leaf.life.insert(ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes(life.database_id), seq: life.seq },
                Life { admitted: Version(life.admitted), removed: life.removed.map(Version), first: Version(life.first),
                    producer: SpaceId(life.producer), source_catalog: SpaceId(life.source_catalog) });
        }
        if leaf.live.keys().any(|name| !leaf.life.contains_key(name)) {
            return Err(corrupt("A live catalog file lacks its admission evidence"));
        }
        Ok(leaf)
    }
}

pub(super) fn delta_page<T: for<'de> Deserialize<'de>>(
    pages: &BTreeMap<ObjectName, &Bytes>,
    page: PageRef,
) -> Result<Option<T>> {
    delta_bytes(pages, page)?.map(|bytes| decode(bytes)).transpose()
}

/// The bytes of `page` where the delta holds it, checked against the digest its parent records.
pub(super) fn delta_bytes<'a>(pages: &BTreeMap<ObjectName, &'a Bytes>, page: PageRef) -> Result<Option<&'a Bytes>> {
    let Some(bytes) = pages.get(&page.name).copied() else { return Ok(None) };
    if sha256(bytes) != page.digest {
        return Err(corrupt("A catalog delta page does not match its parent digest"));
    }
    Ok(Some(bytes))
}

/// [`delta_page`] for the top page, whose tail follows its positional fields.
pub(super) fn delta_top(pages: &BTreeMap<ObjectName, &Bytes>, page: PageRef) -> Result<Option<TopPage>> {
    delta_bytes(pages, page)?.map(|bytes| decode_top_at(bytes, page)).transpose()
}

/// Interprets a digest-checked top page in the physical catalog scope that names it.
pub(super) fn decode_top_at(bytes: &[u8], root: PageRef) -> Result<TopPage> {
    let top = decode_top(bytes)?;
    if !is_top(&root.name) || !known_format(top.format) || top.database_id != root.name.space.bytes() {
        return Err(corrupt("The catalog root belongs to another database id or page format"));
    }
    Ok(top)
}

pub(super) fn encode<T: Serialize>(value: &T) -> Result<Bytes> {
    bincode::serialize(value).map(Bytes::from).map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))
}

pub(super) fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    bincode::deserialize(bytes).map_err(|error| corrupt(error.to_string()))
}

/// A top page's bytes: its positional fields, then its tail only where the tail records something, then its pruning
/// frontiers only where it holds one, then its anchor table's page only where it names one. Each part is written wherever a
/// later one is, so the parts are read in order.
pub(super) fn encode_top(page: &TopPage) -> Result<Bytes> {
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
pub(super) fn decode_top(bytes: &[u8]) -> Result<TopPage> {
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
pub(super) fn encode_schema(page: &SchemaPage) -> Result<Bytes> {
    let mut bytes = bincode::serialize(page).map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))?;
    if !page.placements.is_empty() {
        bincode::serialize_into(&mut bytes, &page.placements)
            .map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))?;
    }
    Ok(Bytes::from(bytes))
}

/// The schema page [`encode_schema`] wrote: a page that ends after its definitions places no table.
pub(super) fn decode_schema(bytes: &[u8]) -> Result<SchemaPage> {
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
