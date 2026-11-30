use std::{collections::{BTreeMap, BTreeSet}, ops::Range, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use prost::Message;
use ring::rand::{SecureRandom, SystemRandom};
use rtdb_format::{catalog::TableBlock, journal::{Checkpoint, ObjectId, SqlCheckpointFiles}, log::proto::TrieDetails};
use rtdb_index::{CatalogTrie, LiveIndex, Snapshot, TableCatalog, TableMeta, TrieCatalog, branches::{BranchCut, BranchIndex}};
use rtdb_storage::{Error, ObjectKey, ObjectReadAllocation, ObjectStore, ReadPriority, ReadReservation, RetainedBytes, StoredObject, cache::{BufferPool, CacheBudget}, sealing::{EncryptingStore, cipher::{Cipher, object}}};
use rtdb_trie::TrieConfig;
use rtdb_types::{Anomaly, BlockIndex, MemoryBudget, MemoryReservation, PhysicalObjectVersion, Result, TableRef, TransactionKey, TxId, rtdb_v1::{At, Layer, MAIN_BRANCH}};
use tokio_util::sync::CancellationToken;

#[derive(Message)]
struct ReadImage {
    #[prost(bytes, tag = "1")]
    catalog: Vec<u8>,
    #[prost(bytes, tag = "2")]
    key: Vec<u8>,
    #[prost(message, repeated, tag = "3")]
    tables: Vec<Table>,
    #[prost(int64, tag = "4")]
    lease_until: i64,
}

#[derive(Message)]
struct Table {
    #[prost(string, tag = "1")]
    schema: String,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(bytes, tag = "3")]
    block: Vec<u8>,
    #[prost(message, optional, tag = "4")]
    trie: Option<TrieDetails>,
    #[prost(message, optional, tag = "5")]
    data: Option<Extent>,
    #[prost(message, optional, tag = "6")]
    metadata: Option<Extent>,
}

#[derive(Clone, Message)]
struct Extent {
    #[prost(uint64, tag = "1")]
    offset: u64,
    #[prost(uint64, tag = "2")]
    length: u64,
    #[prost(bytes, tag = "3")]
    header: Vec<u8>,
}

pub(super) struct RunPack {
    pub metadata: Vec<u8>,
    pub ciphertext: Bytes,
    pub charges: Vec<Arc<MemoryReservation>>,
}

impl RunPack {
    pub async fn build(index: &BranchIndex, lease_until: i64, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let cut = index.head();
        if !index.can_publish_sql_checkpoint() { return Ok(None); }
        let view = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, cut.system_time)?;
        let selected = view.tables().map(|(table, _)| table.clone()).collect();
        let source = rtdb_query::branch_primary_snapshot(&view, memory, &selected)?;
        let catalog = TableCatalog::default().with_entries_for(source.tables())?;
        let mut key = rtdb_crypt::DataKey::new([0; 32]);
        SystemRandom::new().fill(key.as_mut()).map_err(invalid)?;
        let cipher = Cipher::new(key.as_ref())?;
        let mut encoded_catalog = Vec::new();
        ciborium::into_writer(&index.sql_checkpoint_catalog(), &mut encoded_catalog).map_err(invalid)?;
        let mut image = ReadImage { catalog: encoded_catalog, key: key.to_vec(), tables: Vec::new(), lease_until };
        let mut pack = Vec::new();
        let mut charges = Vec::new();
        let cancellation = CancellationToken::new();
        for entry in catalog.entries() {
            let mut segments = source.iter_segments(&entry.table);
            let segment = segments.next().ok_or_else(|| invalid("Missing checkpoint table"))?;
            if segments.next().is_some() { return Err(invalid("Unexpected additional live segment")); }
            let (block, reservation) = segment.block_metadata()?;
            charges.extend(reservation);
            let mut table = Table {
                schema: entry.table.schema.clone(), name: entry.table.table.clone(),
                block: block.to_block(Vec::new())?.encode(), ..Default::default()
            };
            if segment.row_count() > 0 {
                let (trie, data, metadata) = rtdb_replication::stage_live_primary_bytes(segment, memory, &cancellation).await?;
                let data_key = ObjectKey::new(entry.slug.data_key(&trie.key))?;
                let meta_key = ObjectKey::new(entry.slug.metadata_key(&trie.key))?;
                for (bytes, key, extent) in [(data, data_key, &mut table.data), (metadata, meta_key, &mut table.metadata)] {
                    let sealed = object::sealed_size(&key, bytes.len())?;
                    charges.push(memory.reserve(sealed.checked_mul(2).ok_or_else(|| invalid("Run pack is too large"))?)?);
                    let ciphertext = cipher.seal_object(&key, &bytes)?;
                    let header = ciphertext[..object::SEALED_HEADER_BYTES].to_vec();
                    *extent = Some(Extent { offset: pack.len() as u64, length: sealed as u64, header });
                    pack.extend_from_slice(&ciphertext);
                }
                table.trie = Some(trie.to_proto(&entry.table));
            }
            image.tables.push(table);
        }
        if pack.is_empty() { return Ok(None); }
        let metadata = image.encode_to_vec();
        image.key.fill(0);
        Ok(Some(Self { metadata, ciphertext: pack.into(), charges }))
    }
}

pub struct SqlRunView {
    pub base: Snapshot,
    pub storage: Arc<BufferPool>,
    pub(super) catalog: BranchIndex,
    pub(super) lease_until: i64,
}

pub struct SqlRunSource {
    checkpoint: Checkpoint,
    store: Arc<dyn ObjectStore>,
    kms: Arc<dyn rtdb_crypt::Kms>,
}

impl SqlRunSource {
    pub(super) fn new(checkpoint: Checkpoint, store: Arc<dyn ObjectStore>, kms: Arc<dyn rtdb_crypt::Kms>) -> Self {
        Self { checkpoint, store, kms }
    }

    pub fn manifest(&self) -> ObjectId { self.checkpoint.manifest }

    pub async fn open(&self, cut: BranchCut, memory: &Arc<MemoryBudget>) -> Result<Option<SqlRunView>> {
        let opened = self.open_retained(memory).await?;
        if opened.as_ref().is_some_and(|opened| opened.catalog.head() != cut) {
            return Err(invalid("SQL checkpoint catalog differs from its retained cut"));
        }
        Ok(opened)
    }

    pub(super) async fn open_retained(&self, memory: &Arc<MemoryBudget>) -> Result<Option<SqlRunView>> {
        let manifest = rtdb_store::read_manifest(self.store.as_ref(), self.kms.as_ref(), self.checkpoint.manifest).await?;
        if manifest.generation.number != self.checkpoint.key_generation {
            return Err(invalid("SQL checkpoint generation differs from its announcement"));
        }
        let Some(files) = manifest.contents().sql else { return Ok(None); };
        require_checkpoint_files(manifest.id(), files)?;
        SqlRunView::open(&manifest.contents().payload, &self.checkpoint, files.runs, Arc::clone(&self.store), memory).map(Some)
    }
}

pub(crate) fn require_checkpoint_files(manifest: ObjectId, files: SqlCheckpointFiles) -> Result<()> {
    if files.state == files.runs || [files.state, files.runs].into_iter().any(|file| {
        file.database != manifest.database || file.epoch != manifest.epoch || file.seq >= manifest.seq
    }) {
        return Err(invalid("SQL checkpoint files are outside their writer allocation"));
    }
    Ok(())
}

impl SqlRunView {
    pub(super) fn open(
        bytes: &[u8], checkpoint: &Checkpoint, runs: ObjectId, store: Arc<dyn ObjectStore>, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let charge = memory.reserve(bytes.len().saturating_mul(8).saturating_add(4096))?;
        let mut image = ReadImage::decode(bytes).map_err(invalid)?;
        let catalog: BranchIndex = ciborium::from_reader(image.catalog.as_slice()).map_err(invalid)?;
        let cut = catalog.head();
        if cut.basis.incarnation() != *checkpoint.manifest.database.as_bytes()
            || cut.basis.position() > checkpoint.through || !catalog.can_publish_sql_checkpoint()
        {
            return Err(invalid("SQL checkpoint catalog differs from its retained cut"));
        }
        let mut schemas = BTreeMap::new();
        for table in &image.tables {
            let name = TableRef::new(&table.schema, &table.name);
            let block = TableBlock::decode(&table.block)?;
            if schemas.insert(name, TableMeta::from_block(&block)?).is_some() {
                return Err(invalid("SQL checkpoint contains a duplicate table"));
            }
        }
        let tables = TableCatalog::default().fold(&schemas)?;
        let mut tries = TrieCatalog::default();
        let mut extents = BTreeMap::new();
        let mut ranges = BTreeSet::new();
        for table in &image.tables {
            let table_ref = TableRef::new(&table.schema, &table.name);
            match (&table.trie, &table.data, &table.metadata) {
                (None, None, None) => (),
                (Some(trie), Some(data), Some(metadata)) => {
                    let entry = tables.entry(&table_ref).ok_or_else(|| invalid("Missing SQL checkpoint table"))?;
                    if trie.table_name.as_deref() != Some(table_ref.schema_and_table().as_str()) {
                        return Err(invalid("SQL checkpoint trie belongs to another table"));
                    }
                    let trie = CatalogTrie::from_proto(trie)?;
                    if trie.run_index.is_none() {
                        return Err(invalid("SQL checkpoint trie is missing its point index"));
                    }
                    let bindings = [(entry.slug.data_key(&trie.key), data, u64::try_from(trie.data_file_size).ok()),
                        (entry.slug.metadata_key(&trie.key), metadata, trie.metadata_file_size)];
                    for (name, extent, length) in bindings {
                        let key = ObjectKey::new(name)?;
                        let plain = length.and_then(|length| usize::try_from(length).ok()).ok_or_else(|| invalid("SQL checkpoint has no file size"))?;
                        let end = extent.offset.checked_add(extent.length).ok_or_else(|| invalid("SQL checkpoint extent overflow"))?;
                        if object::sealed_size(&key, plain)? as u64 != extent.length
                            || extent.header.len() != object::SEALED_HEADER_BYTES
                            || extents.insert(key, PackExtent { range: extent.offset..end, header: Bytes::copy_from_slice(&extent.header) }).is_some()
                            || !ranges.insert((extent.offset, end))
                        {
                            return Err(invalid("Invalid SQL checkpoint extent"));
                        }
                    }
                    tries = tries.with_tries(table_ref, [trie], cut.system_time)?;
                }
                _ => return Err(invalid("Incomplete SQL checkpoint trie")),
            }
        }
        let mut end = 0;
        for (start, next) in ranges {
            if start != end || next <= start { return Err(invalid("SQL checkpoint pack extents are not contiguous")); }
            end = next;
        }
        let backing = PackStore { store, key: ObjectKey::new(runs.to_string())?, length: end, extents, _charge: charge };
        let encrypted = EncryptingStore::new(Arc::new(backing), &image.key)?;
        image.key.fill(0);
        let storage = Arc::new(BufferPool::with_budget(Arc::new(encrypted), CacheBudget::with_memory(Arc::clone(memory))));
        let tx_id = TxId(i64::try_from(cut.basis.position()).map_err(invalid)?);
        let basis = TransactionKey { tx_id, system_time: cut.system_time };
        let live = LiveIndex::new(BlockIndex(1), Some(basis), TrieConfig::default());
        let base = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live));
        Ok(Self { base, storage, catalog, lease_until: image.lease_until })
    }
}

struct PackStore {
    store: Arc<dyn ObjectStore>,
    key: ObjectKey,
    length: u64,
    extents: BTreeMap<ObjectKey, PackExtent>,
    _charge: Arc<MemoryReservation>,
}

struct PackExtent {
    range: Range<u64>,
    header: Bytes,
}

impl PackStore {
    fn extent(&self, key: &ObjectKey) -> rtdb_storage::Result<&PackExtent> {
        self.extents.get(key).ok_or_else(|| Error::MissingObject(key.to_string()))
    }

    fn resolve(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Range<u64>> {
        let extent = &self.extent(key)?.range;
        let length = extent.end - extent.start;
        if range.start > range.end || range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        Ok(extent.start + range.start..extent.start + range.end)
    }
}

#[async_trait]
impl ObjectStore for PackStore {
    async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<StoredObject> {
        let extent = &self.extent(key)?.range;
        Ok(StoredObject { key: key.clone(), size: extent.end - extent.start })
    }
    async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
        self.store.get_range(&self.key, self.extent(key)?.range.clone()).await
    }
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Bytes> {
        self.store.get_range(&self.key, self.resolve(key, range)?).await
    }
    fn scan_range_allocation(&self, _: &ObjectKey, length: usize) -> rtdb_storage::Result<ObjectReadAllocation> {
        self.store.scan_range_allocation(&self.key, length)
    }
    async fn get_reserved_exact_scan_range(
        &self, key: &ObjectKey, length: u64, version: Option<&PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, priority: ReadPriority,
    ) -> rtdb_storage::Result<RetainedBytes> {
        let extent = self.extent(key)?;
        if length != extent.range.end - extent.range.start || version.is_some() {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        let physical = self.resolve(key, range.clone())?;
        if range.end <= extent.header.len() as u64 {
            reservation.check_range(&range)?;
            return reservation.finish(extent.header.slice(range.start as usize..range.end as usize));
        }
        self.store.get_reserved_exact_scan_range(&self.key, self.length, None, physical, reservation, priority).await
    }
    fn keeps_scan_ranges(&self, _key: &ObjectKey) -> bool { self.store.keeps_scan_ranges(&self.key) }
    fn supports_observed_scan_ranges(&self, _key: &ObjectKey) -> bool { self.store.supports_observed_scan_ranges(&self.key) }
    async fn put(&self, _: &ObjectKey, _: Bytes) -> rtdb_storage::Result<()> { Err(read_only()) }
    async fn put_file(&self, _: &ObjectKey, _: &std::path::Path) -> rtdb_storage::Result<()> { Err(read_only()) }
    async fn delete(&self, _: &ObjectKey) -> rtdb_storage::Result<()> { Err(read_only()) }
    async fn list(&self, _: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<StoredObject>> { Err(read_only()) }
}

fn read_only() -> Error { Error::Closed("The SQL checkpoint is immutable".into()) }
fn invalid(error: impl std::fmt::Display) -> Anomaly { Anomaly::fault("rtdb/sql-checkpoint", error.to_string()) }
