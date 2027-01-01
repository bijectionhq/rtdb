use rtdb_store::ObjectRead;

use rtdb_storage_encoding::page_layout::FIXED;
use {rtdb_budget::memory::MemoryBudget, rtdb_catalog::publish::Publication};

use super::*;
use super::sketch_images::SketchImage;
use crate::history::DbHead;
use rtdb_storage_encoding::ordered_hex::hex_bytes as hex;
use rtdb_storage_encoding::schema::Schema as _;
use rtdb_catalog::TableMeta;

fn database_id() -> SpaceId { SpaceId([3; 32]) }
fn table() -> TableRef { TableRef::new("public", "docs") }
/// The registry the database's allocator would hold once transactions had written each table these tests name.
fn registry() -> TableCatalog {
    TableCatalog::default()
        .with_entries_for(
            ["docs", "other", "archive", "still_live", "secret_table", "later"]
                .map(|name| TableRef::new("public", name))
                .into_iter()
                .chain([TableRef::new("app", "docs")]),
        )
        .unwrap()
}
fn oid(table: &TableRef) -> u32 { registry().entry(table).unwrap().oid }
fn output(seq: u64) -> ObjectRef {
    let producer = uuid::Uuid::from_u128(0x11000000_0000_4000_8000_000000000002);
    ObjectRef {
        name: rtdb_storage_encoding::object::PhysicalObjectName { database_id: producer, sequence: seq }.history_name(),
        digest: [seq as u8; 32],
    }
}
fn l0(seq: u64) -> publication::File {
    let metadata = output(seq + 1_000);
    publication::File {
        data: Some(publication::PhysicalObject { sealed: None,
            name: Some(output(seq).name.into()), sha256: Some(output(seq).digest.to_vec()), length: Some(1), version: None,
        }),
        metadata: Some(publication::PhysicalObject { sealed: None,
            name: Some(metadata.name.into()), sha256: Some(metadata.digest.to_vec()), length: Some(32), version: None,
        }),
        trie_key: Some(rtdb_format_keys::table_keys::TrieKey::l0(rtdb_storage_encoding::coord::Version(seq)).unwrap().to_string()),
        ..Default::default()
    }
}

fn flush(lo: u64, hi: u64, out: u64) -> CatalogEvent { flush_of(oid(&table()), lo, hi, out) }
/// [`flush`] into the table `table_oid` names.
fn flush_of(table_oid: u32, lo: u64, hi: u64, out: u64) -> CatalogEvent {
    let publication = Publication { table_oid, base: Lsn(hi), inputs: vec![], tail: Some((Version(lo), Version(hi))),
        outputs: vec![output(out)], absorbs_erase: None, horizon: None };
    CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&publication, vec![l0(out)]).unwrap())
}

/// The erase of one row of `table` at `at`. It gives a table that has no file a place in the catalog.
fn erase_of(table: TableRef, at: u64) -> CatalogEvent {
    rtdb_catalog::Taint::erased(Version(at), Timestamp(0), vec![(table, rtdb_storage_encoding::id::Iid([0; 16]), 0)]).0.remove(0)
}

fn catalog_fixture_event(seed: u64, at: u64) -> CatalogEvent {
    let first = 1 + seed * 8;
    let second = first + 1;
    let compacted = first + 2;
    let merged = first + 3;
    let (base, inputs, outputs, tail, witness) = match at {
        4 => (0, vec![], vec![first, second], Some((0, 3)), None),
        5..=7 => (4, vec![first], vec![compacted], None, None),
        8 => return erase_of(table(), at),
        9 => (4, vec![second], vec![merged], None, None),
        10 => (5, vec![second, compacted], vec![merged], None, Some(7)),
        11 => (5, vec![second, compacted], vec![merged], None, Some(8)),
        13 => (11, vec![], vec![first + 4], Some((1, 3)), None),
        _ => panic!("Invalid catalog fixture position {at}"),
    };
    let publication = Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: inputs.into_iter().map(|seq| output(seq).name).collect(),
        outputs: outputs.iter().copied().map(output).collect(), tail: tail.map(|(lo, hi)| (Version(lo), Version(hi))),
        absorbs_erase: witness.map(Version), horizon: None,
    };
    let mut descriptors: Vec<_> = outputs.into_iter().map(l0).collect();
    if at == 7 { descriptors[0].data.as_mut().unwrap().length = Some(2); }
    CatalogEvent::Publish(PublishRecord::fixture(&publication, descriptors).unwrap())
}

/// Writes `catalog`'s root as a writer does: its sketch pages first, then the delta since `since`.
/// Publishes `bytes` as the unit `key`, sealed, as a writer stores a catalog page, and answers what was stored.
async fn put_unit(store: &Arc<UnitStore>, key: &ObjectKey, bytes: Bytes) -> rtdb_unit_store::StoredUnit {
    let name = rtdb_unit_contract::unit_name::UnitName::new(key.clone()).unwrap();
    store.put_unit(&name, &FIXED, bytes).await.unwrap()
}

async fn written(catalog: &BoundedCatalog, since: &BoundedCatalog, store: &Arc<UnitStore>) -> ObjectRef {
    let mut catalog = catalog.with_sealed_sketches(store.as_ref()).await.unwrap();
    catalog.prepare_series_delta(since).await.unwrap();
    let delta = catalog.write_delta(since, Lsn(catalog.at().0)).unwrap();
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    assert_eq!(delta.top, catalog.top_digest(Lsn(catalog.at().0)).unwrap());
    assert_eq!(delta.root().unwrap().name, root_name(catalog.database_id(), Lsn(catalog.at().0)));
    delta.root().unwrap()
}

struct NeverReadsSketches;

#[async_trait::async_trait]
impl OutputSketches for NeverReadsSketches {
    async fn read(
        &self, _: &UnitStore, _: &Arc<MemoryBudget>, _: &rtdb_format_keys::table_keys::TableSlug, _: &publication::File,
    ) -> Result<Option<BTreeMap<String, Vec<u8>>>> {
        panic!("removing a file cannot read output sketches")
    }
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






/// The published key of `output(seq)`, the data object of `l0(seq)`.
fn data_key(seq: u64) -> ObjectKey {
    ObjectKey::new(rtdb_storage_encoding::object::published_object_key(output(seq).name).unwrap()).unwrap()
}

/// A compaction of `inputs` into `out`, planned at `base`.
fn compaction(base: u64, inputs: &[u64], out: u64) -> CatalogEvent {
    let publication = Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|seq| output(*seq).name).collect(),
        tail: None, outputs: vec![output(out)], absorbs_erase: None, horizon: None,
    };
    CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![l0(out)]).unwrap())
}







fn holds(bytes: &[u8], needle: &str) -> bool { bytes.windows(needle.len()).any(|window| window == needle.as_bytes()) }

fn sketched(row_count: i64, hashes: &[i32]) -> TableMeta {
    let utf8 = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Utf8);
    let mut sketch = rtdb_storage_encoding::hll::Hll::default();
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
    BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap()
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

mod publication_tests;
mod installation_tests;
mod root_formats_tests;
mod metadata_tests;
mod sketches_tests;
mod series_tests;
