//! Descriptors for the persisted catalog pages and their canonical encodings.

use super::{*, walk::TopDependencies};
use bincode::Options as _;
use rtdb_catalog::page_names::readback;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod codec_step;
#[path = "codec_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod codec_w50_step;

/// What makes the digest of a top page hide the page. The digest outlives the page: receipts, heads, forks, erase records
/// and object names keep it. The page holds counter keys, group places and turn footprints, so an unsalted digest would
/// confirm a guess of them after an erase. Each written root draws its own, from the source of the record salts. The
/// page is its only stored copy, so it goes with the page.
#[derive(Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct TopSalt(pub(super) [u8; 32]);

impl TopSalt {
    /// The salt of an image that no root was written from. No page with it is written or opened.
    pub(super) const MISSING: Self = Self([0; 32]);
    /// Lets a test encode and digest an image that it never writes. Every written root still draws its own.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) const FIXTURE: Self = Self([0x5a; 32]);

    pub(super) fn draw(entropy: &dyn bijection_effects::Entropy) -> Result<Self> {
        let mut salt = Self::MISSING;
        entropy.fill_bytes(&mut salt.0).map_err(|_| rtdb_value::errors::entropy_failed())?;
        salt.require()
    }

    pub(super) fn require(self) -> Result<Self> {
        if self == Self::MISSING { return Err(corrupt("A top page has no salt")); }
        Ok(self)
    }
}

impl std::fmt::Debug for TopSalt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("TopSalt(..)") }
}

#[derive(Serialize, Deserialize)]
pub(super) struct TopPage {
    pub(super) format: u32,
    pub(super) salt: TopSalt,
    pub(super) database_id: Digest,
    pub(super) version_line: Digest,
    pub(super) at: u64,
    pub(super) next_page: u64,
    pub(super) fold: FoldImage,
    pub(super) head: TopMeta,
    pub(super) census: Option<PageRef>,
    pub(super) schema: Vec<PageRef>,
    pub(super) series: Option<PageRef>,
    pub(super) stats: Option<PageRef>,
    /// Each sketch page by table oid, committed to by its digest alone.
    pub(super) sketches: Vec<TopSketch>,
    pub(super) tables: Vec<TopTable>,
    /// What follows the positional fields only where present; [`encode_top`] writes it and [`decode_top`] reads it.
    #[serde(skip)]
    pub(super) tail: TopTail,
    #[serde(skip)]
    pub(super) pruning_frontiers: Vec<(u32, Timestamp)>,
    #[serde(skip)]
    pub(super) extension_refs: Option<Bytes>,
}

impl TopPage {

    pub(super) fn require_addresses(&self) -> Result<()> {
        if !readback::valid_count(self.next_page) {
            return Err(corrupt("The catalog page counter exceeds its name space"));
        }
        let registers: &[PageRef] = match &self.head {
            TopMeta::Inline(_) => &[],
            TopMeta::Paged(pages) => pages,
        };
        let mut children = registers.iter().chain(self.census.iter()).chain(self.schema.iter())
            .chain(self.series.iter()).chain(self.stats.iter())
            .chain(self.sketches.iter().map(|sketch| &sketch.page))
            .chain(self.tables.iter().map(|table| &table.page));
        if children.any(|page| !readback::child(
            page.name.seq, readback::same_digest(&page.name.space.bytes(), &self.database_id), self.next_page,
        )) {
            return Err(corrupt("The top page names a child outside its allocated catalog pages"));
        }
        Ok(())
    }

    pub(super) fn require_distinct_table_oids(&self) -> Result<()> {
        let oids: BTreeSet<_> = self.tables.iter().map(|table| table.oid).collect();
        if codec_step::repeats(oids.len(), self.tables.len()) {
            return Err(corrupt("The catalog repeats a table"));
        }
        Ok(())
    }

    /// The checked neutral references needed for the page and delta walks.
    pub(super) fn dependencies(self) -> TopDependencies<PageRef> {
        let meta = match self.head {
            TopMeta::Inline(_) => Vec::new(),
            TopMeta::Paged(pages) => pages,
        };
        TopDependencies {
            meta,
            census: self.census,
            schema: self.schema,
            series: self.series.into_iter().collect(),
            stats: self.stats,
            sketches: self.sketches.into_iter().map(|sketch| sketch.page).collect(),
            tables: self.tables.into_iter().map(|table| table.page).collect(),
        }
    }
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
    /// The id of each schema that is not built in, from the same allocator.
    pub(super) schemas: Vec<(String, u32)>,
    /// The ordinal each definition version was given, the row that put it and when a later event on the row ended it;
    /// it names the definitions by their rows' `_id`s.
    pub(super) definitions: Vec<(rtdb_catalog::DefinitionKey, rtdb_catalog::HeldDefinition)>,
    /// Generic side-index declarations held in this database's captured table catalog (Pass K §2, §3 Q1).
    pub(super) index_declarations: Vec<rtdb_schema_vocab::index_declaration::IndexDeclaration>,
    /// The placement class of each placed table by its oid (SHARD-v1 §7); every table it leaves out is at `Home`.
    /// [`encode_schema`] writes it after the page only where a table is placed, so a page that places none keeps the
    /// bytes it had before placement classes.
    #[serde(skip)]
    pub(super) placements: Vec<(u32, rtdb_storage_encoding::id::PlacementClass)>,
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
        pages_step::statistics_present(self.row_count, self.dropped.is_some(), self.sketched != SketchGeneration::default())
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum TopMeta { Inline(Vec<u8>), Paged(Vec<PageRef>) }

/// A table page contains its leaf references in prefix order.
#[derive(Serialize, Deserialize)]
pub(super) struct TablePage {
    pub(super) leaves: Vec<(Vec<u8>, PageRef)>,
}

impl TablePage {
    pub(super) fn of(leaves: &OrdMap<Vec<u8>, PageRef>) -> Self {
        Self { leaves: leaves.iter().map(|(prefix, page)| (prefix.clone(), *page)).collect() }
    }
}

pub(super) fn encode_table(page: &TablePage) -> Bytes { encoded(encode(page)) }

/// The bytes of a page this fold built. Its callers name a page by the digest of these bytes, so none can go on without them.
#[allow(clippy::expect_used, reason = "A catalog page is plain data written to memory, which bincode always encodes.")]
pub(super) fn encoded(page: Result<Bytes>) -> Bytes { page.expect("catalog pages are plain data and always encode") }

pub(super) fn decode_table(parent: PageRef, bytes: &[u8]) -> Result<TablePage> {
    let mut rest = bytes;
    let page: TablePage = read(&mut rest)?;
    if codec_step::has_tail(rest.len()) {
        return Err(super::extension::retired_layout());
    }
    parent.require_directory(&page.leaves)?;
    canonical(bytes, page, |page| Ok(encode_table(page)))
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
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn life_edges(&self) -> Result<Vec<ObjectRef>> {
        let mut edges = BTreeMap::new();
        for body in &self.live {
            let descriptor = publication::File::decode_descriptor_body(body)?;
            if descriptor.data.is_none() || descriptor.metadata.is_none() {
                return Err(corrupt("A live catalog descriptor lacks data or metadata"));
            }
            for object in descriptor.objects() {
                let (name, digest) = Self::named_edge(object)?;
                if edges.insert(name, digest).is_some_and(|existing| existing != digest) {
                    return Err(corrupt("One catalog object has conflicting digests"));
                }
            }
        }
        Ok(edges.into_iter().map(|(name, digest)| ObjectRef { name, digest }).collect())
    }

    #[cfg(any(test, feature = "test-support"))]
    fn named_edge(object: &publication::PhysicalObject) -> Result<(ObjectName, Digest)> {
        let name: ObjectName = object.name.clone()
            .ok_or_else(|| corrupt("A live catalog object lacks its name"))?.try_into()?;
        let digest: Digest = object.sha256.as_deref().and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| corrupt("A live catalog object lacks its full digest"))?;
        Ok((name, digest))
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
            leaf.live.insert(file.meta().object.name, file);
        }
        for life in self.life {
            leaf.life.insert(ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes(life.database_id), seq: life.seq },
                Life { admitted: Version(life.admitted), removed: life.removed.map(Version), first: Version(life.first),
                    producer: SpaceId(life.producer), source_catalog: SpaceId(life.source_catalog) });
        }
        if leaf.live.keys().any(|name| !leaf.life.contains_key(name)) {
            return Err(corrupt("A live catalog file lacks its admission evidence"));
        }
        Ok(leaf)
    }
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn delta_page<T: Serialize + for<'de> Deserialize<'de>>(
    pages: &BTreeMap<ObjectName, &Bytes>,
    page: PageRef,
) -> Result<Option<T>> {
    delta_bytes(pages, page)?.map(|bytes| decode(bytes)).transpose()
}

/// The bytes of `page` where the delta holds it, checked against the digest its parent records.
#[cfg(any(test, feature = "test-support"))]
pub(super) fn delta_bytes<'a>(pages: &BTreeMap<ObjectName, &'a Bytes>, page: PageRef) -> Result<Option<&'a Bytes>> {
    let Some(bytes) = pages.get(&page.name).copied() else { return Ok(None) };
    if !readback::same_digest(&sha256(bytes), &page.digest) {
        return Err(corrupt("A catalog delta page does not match its parent digest"));
    }
    Ok(Some(bytes))
}

/// [`delta_page`] for the top page, whose tail follows its positional fields.
#[cfg(any(test, feature = "test-support"))]
pub(super) fn delta_top(pages: &BTreeMap<ObjectName, &Bytes>, page: PageRef) -> Result<Option<TopPage>> {
    delta_bytes(pages, page)?.map(|bytes| decode_top_at(bytes, page)).transpose()
}

/// Interprets a digest-checked top page in the physical catalog scope that names it.
pub(super) fn decode_top_at(bytes: &[u8], root: PageRef) -> Result<TopPage> {
    let top = decode_top(bytes)?;
    if !readback::top_in_space(root.name.seq, &top.database_id, &root.name.space.bytes()) {
        return Err(corrupt("The catalog root belongs to another database id or page format"));
    }
    Ok(top)
}

/// Census timelines contain many small extents, ordinals and change counts.
/// Stream the variable-width encoding once, including when checking canonical bytes.
pub(super) fn encode_census<T: Serialize>(value: &T) -> Result<Bytes> {
    let mut bytes = Vec::new();
    bincode::DefaultOptions::new().with_varint_encoding().serialize_into(&mut bytes, value)
        .map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))?;
    Ok(bytes.into())
}

pub(super) fn encode<T: Serialize>(value: &T) -> Result<Bytes> {
    bincode::serialize(value).map(Bytes::from).map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))
}

/// The value in front of `rest`, which it takes. Bincode reserves the memory that a length claims before it reads that far,
/// so no value here may claim more than the bytes that are left.
fn read<T: serde::de::DeserializeOwned>(rest: &mut &[u8]) -> Result<T> {
    read_with(rest, bincode::DefaultOptions::new().with_fixint_encoding())
}

fn read_with<T: serde::de::DeserializeOwned>(rest: &mut &[u8], options: impl bincode::Options) -> Result<T> {
    options.with_limit(rest.len() as u64).deserialize_from(rest).map_err(|error| corrupt(error.to_string()))
}

/// The page [`encode`] wrote as `bytes`, and no other bytes.
pub(super) fn decode<T: Serialize + for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    decode_page(bytes, read, encode)
}

pub(super) fn decode_census<T: Serialize + for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    decode_page(bytes, |rest| read_with(rest, bincode::DefaultOptions::new().with_varint_encoding()), encode_census)
}

fn decode_page<T>(
    bytes: &[u8], read: impl FnOnce(&mut &[u8]) -> Result<T>, encode: impl FnOnce(&T) -> Result<Bytes>,
) -> Result<T> {
    // Bincode 1.3 replaces the limit with Infinite on its slice deserialize path.
    let mut rest = bytes;
    let page = read(&mut rest)?;
    if codec_step::has_tail(rest.len()) {
        return Err(corrupt("Bytes follow a catalog page"));
    }
    canonical(bytes, page, encode)
}

/// `page`, decoded from `stored`, where `stored` is exactly the encoding `encode` gives it.
/// Bincode reads a page from a prefix of its input and takes map keys in any order, so every page decoder ends here and
/// accepts only the bytes its encoder writes (the decision is the verified [`rtdb_value::canonical::is_encoding`]).
fn canonical<T>(stored: &[u8], page: T, encode: impl FnOnce(&T) -> Result<Bytes>) -> Result<T> {
    if !rtdb_value::canonical::is_encoding(stored, &encode(&page)?) {
        return Err(corrupt("A catalog page is not the canonical encoding of the page it decodes to"));
    }
    Ok(page)
}

/// A top page's bytes: its positional fields, then its tail only where the tail records something, then its pruning
/// frontiers only where it holds one. The tail precedes any pruning frontiers.
pub(super) fn encode_top(page: &TopPage) -> Result<Bytes> {
    let fault = |error: bincode::Error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string());
    let mut bytes = bincode::serialize(page).map_err(fault)?;
    let (tail, frontiers) = pages_step::catalog_tail(page.tail.is_empty(), page.pruning_frontiers.is_empty());
    if tail {
        bincode::serialize_into(&mut bytes, &page.tail).map_err(fault)?;
    }
    if frontiers {
        bincode::serialize_into(&mut bytes, &page.pruning_frontiers).map_err(fault)?;
    }
    Ok(Bytes::from(bytes))
}

/// The top page [`encode_top`] wrote as `bytes`, and no other bytes: one that ends after its positional fields has an empty
/// tail, and a tail or pruning frontiers that record nothing are refused as not canonical.
pub(super) fn decode_top(bytes: &[u8]) -> Result<TopPage> {
    let mut rest = bytes;
    let format: u32 = read(&mut rest)?;
    match codec_step::format_of(format, PAGE_FORMAT, RETIRED_MASKED_FORMAT, RETIRED_EXTENSION_FORMAT) {
        codec_step::Layout::Retired => return Err(super::extension::retired_layout()),
        codec_step::Layout::Unsupported => return Err(Anomaly::from_code(
            rtdb_value::errors::FORMAT_UNSUPPORTED, "The catalog uses an unsupported top page format",
        )),
        codec_step::Layout::Current => {}
    }
    let mut rest = bytes;
    let mut page: TopPage = read(&mut rest)?;
    page.salt.require()?;
    // A receiver could otherwise shed its range and reopen as a whole database.
    if !readback::same_digest(&page.version_line, &page.database_id) {
        return Err(super::extension::missing_admission());
    }
    if codec_step::has_tail(rest.len()) {
        read_top_tail(&mut page, rest)?;
    }
    require_top_head(&page)?;
    page.require_addresses()?;
    canonical(bytes, page, encode_top)
}

fn require_top_head(page: &TopPage) -> Result<()> {
    match &page.head {
        TopMeta::Inline(bytes) if codec_step::inline_fault(head::count(bytes.len())) =>
            return Err(corrupt("An inline checkpoint register entry exceeds the inline limit")),
        TopMeta::Paged(pages) if codec_step::paged_fault(pages.len(), head::count(isize::MAX as usize)) =>
            return Err(corrupt("A checkpoint register entry has an impossible child count")),
        _ => {}
    }
    Ok(())
}

fn read_top_tail(page: &mut TopPage, mut rest: &[u8]) -> Result<()> {
    page.tail.frontier = read(&mut rest)?;
    for _ in 0..2 {
        let retired: Option<()> = read(&mut rest)?;
        if !pages_step::absent_slot(retired) { return Err(super::extension::retired_layout()); }
    }
    if codec_step::has_tail(rest.len()) {
        page.pruning_frontiers = read(&mut rest)?;
        if !page.pruning_frontiers.is_sorted_by(|left, right| codec_step::rises(left.0, right.0)) {
            return Err(corrupt("A top page's pruning frontiers are malformed"));
        }
        if codec_step::has_tail(rest.len()) {
            let _anchor: PageRef = read(&mut rest)?;
            return Err(match codec_w50_step::anchor_fault(rest.len()) {
                codec_w50_step::AnchorFault::TrailingBytes => corrupt("Bytes follow a top page's anchor table"),
                codec_w50_step::AnchorFault::Retired => super::extension::retired_layout(),
            });
        }
    }
    Ok(())
}

/// A schema page's bytes: the page, then its placements only where it places a table.
pub(super) fn encode_schema(page: &SchemaPage) -> Result<Bytes> {
    let mut bytes = bincode::serialize(page).map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))?;
    if codec_step::is_counted(page.placements.len()) {
        bincode::serialize_into(&mut bytes, &page.placements)
            .map_err(|error| Anomaly::from_code(crate::errors::PAGE_ENCODE, error.to_string()))?;
    }
    Ok(Bytes::from(bytes))
}

/// The schema page [`encode_schema`] wrote as `bytes`, and no other bytes: a page that ends after its definitions places
/// no table, and empty placements or bytes after them are refused as not canonical.
pub(super) fn decode_schema(bytes: &[u8]) -> Result<SchemaPage> {
    let mut rest = bytes;
    let mut page: SchemaPage = read(&mut rest)?;
    if codec_step::has_tail(rest.len()) {
        page.placements = read(&mut rest)?;
    }
    canonical(bytes, page, encode_schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_whole_page_uses_fixed_width_lengths_and_consumes_only_its_budget() {
        let bytes = encode(&"abc").unwrap();
        assert_eq!(bytes.as_ref(), b"\x03\0\0\0\0\0\0\0abc");
        assert_eq!(decode::<String>(&bytes).unwrap(), "abc");
        let mut extra = bytes.to_vec();
        extra.push(0);
        assert_eq!(decode::<String>(&extra).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        let refused = decode::<String>(&u64::MAX.to_le_bytes()).unwrap_err();
        assert_eq!(refused.code, crate::errors::CORRUPT_PAGE);
        assert!(refused.to_string().contains("size limit"));
    }

    #[test]
    fn a_length_past_the_bytes_that_are_left_is_refused_before_memory_is_reserved() {
        let mut page = encode(&(7u32, "text".to_owned())).unwrap().to_vec();
        let mut rest = page.as_slice();
        assert_eq!((read::<u32>(&mut rest).unwrap(), read::<String>(&mut rest).unwrap()), (7, "text".to_owned()));
        assert!(rest.is_empty());
        page[4..12].copy_from_slice(&u64::MAX.to_le_bytes());
        let mut rest = &page[4..];
        let refused = read::<String>(&mut rest).unwrap_err();
        assert_eq!(refused.code, crate::errors::CORRUPT_PAGE);
        // An unbounded read panics in the reservation instead.
        assert!(refused.to_string().contains("size limit"));
    }
}
