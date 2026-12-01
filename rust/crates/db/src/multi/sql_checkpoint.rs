mod split_run;

use std::{collections::{BTreeMap, BTreeSet}, io::Cursor, ops::Range, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use prost::Message;
use ring::rand::{SecureRandom, SystemRandom};
use rtdb_format::{catalog::TableBlock, data::EventBatch, ipc::{ArrowFile, PointValueIndex, SplitBuffer, build_point_value_index, split_event_file}, journal::{Checkpoint, ObjectId, SqlCheckpointFiles}, log::proto::TrieDetails, page_directory::PageDirectory};
use rtdb_index::{CatalogTrie, LiveIndex, Snapshot, TableCatalog, TableMeta, TrieCatalog, branches::{BranchCut, BranchIndex, RowImage}};
use rtdb_storage::{ColumnNullness, Error, ObjectKey, ObjectReadAllocation, ObjectStore, PointProjection, ReadPriority, ReadReservation, RetainedBytes, ScanProjection, StoredObject, cache::{BufferPool, CacheBudget}, sealing::{EncryptingStore, cipher::{Cipher, object}}};
use rtdb_trie::TrieConfig;
use rtdb_types::{Anomaly, AnomalyKind, BlockIndex, EventOp, MemoryBudget, MemoryReservation, PhysicalObjectVersion, Result, StructFields, TableRef, TransactionKey, TxId, Value, rtdb_v1::{At, Basis, Layer, MAIN_BRANCH, WRITTEN_BASIS_COLUMN}};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::writer_checkpoint::{Builder, Complete, Directory, Reader};
use crate::replay::{Committed, JournalCoordinates};
use rtdb_tx::transact::TransactState;
use split_run::{SplitRun, SplitRunStore};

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
    #[prost(message, optional, tag = "5")]
    writer: Option<Directory>,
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
    #[prost(message, repeated, tag = "7")]
    nullness: Vec<PageNullness>,
    #[prost(message, optional, tag = "8")]
    scan: Option<ScanRun>,
}

#[derive(Message)]
struct ScanRun {
    #[prost(message, required, tag = "1")]
    extent: Extent,
    #[prost(string, repeated, tag = "2")]
    columns: Vec<String>,
    #[prost(bytes, tag = "3")]
    directory: Vec<u8>,
    #[prost(message, repeated, tag = "4")]
    buffers: Vec<BufferMap>,
    #[prost(message, optional, tag = "5")]
    point_values: Option<PointValueIndex>,
}

#[derive(Message)]
struct BufferMap {
    #[prost(uint64, tag = "1")]
    source_offset: u64,
    #[prost(uint64, tag = "2")]
    scan_offset: u64,
    #[prost(uint64, tag = "3")]
    length: u64,
}

#[derive(Clone, Message)]
struct PageNullness {
    #[prost(uint32, tag = "1")]
    rows: u32,
    #[prost(message, repeated, tag = "2")]
    present: Vec<PresentColumn>,
}

#[derive(Clone, Message)]
struct PresentColumn {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bytes, tag = "2")]
    bitmap: Vec<u8>,
}

#[derive(Clone, Message)]
struct Extent {
    #[prost(uint64, tag = "1")]
    offset: u64,
    #[prost(uint64, tag = "2")]
    length: u64,
    #[prost(bytes = "bytes", tag = "3")]
    header: Bytes,
    #[prost(bool, tag = "4")]
    inline_prefix: bool,
}

const POINT_PREFIX_BUDGET: usize = 256 << 10;
const POINT_VALUE_BUDGET: usize = 128 << 10;

fn scan_key(data_key: &ObjectKey) -> rtdb_storage::Result<ObjectKey> {
    ObjectKey::new(format!("{data_key}.scan.arrow"))
}

fn seal_extent(
    offset: u64, cipher: &Cipher, key: &ObjectKey, bytes: &[u8], memory: &Arc<MemoryBudget>,
) -> Result<(Extent, Bytes, Arc<MemoryReservation>)> {
    let sealed = object::sealed_size(key, bytes.len())?;
    let charge = memory.reserve(sealed.checked_mul(2).ok_or_else(|| invalid("Run pack is too large"))?)?;
    let ciphertext = cipher.seal_object(key, bytes)?;
    let header = Bytes::copy_from_slice(&ciphertext[..object::SEALED_HEADER_BYTES]);
    Ok((Extent { offset, length: sealed as u64, header, inline_prefix: false }, ciphertext, charge))
}

fn append_extent(
    pack: &mut Vec<u8>, cipher: &Cipher, key: &ObjectKey, bytes: &[u8],
    memory: &Arc<MemoryBudget>, charges: &mut Vec<Arc<MemoryReservation>>,
    point_prefix: Option<(usize, &mut usize)>,
) -> Result<Extent> {
    let (mut extent, ciphertext, charge) = seal_extent(pack.len() as u64, cipher, key, bytes, memory)?;
    let mut start = 0;
    if let Some((point_length, budget)) = point_prefix {
        if point_length > bytes.len() { return Err(invalid("Point prefix exceeds its metadata file")); }
        let length = object::sealed_prefix_end(key, bytes.len(), point_length)?;
        if length > object::SEALED_HEADER_BYTES && length <= *budget {
            extent.header = Bytes::copy_from_slice(&ciphertext[..length]);
            extent.inline_prefix = true;
            extent.length -= length as u64;
            *budget -= length;
            start = length;
        }
    }
    pack.extend_from_slice(&ciphertext[start..]);
    charges.push(charge);
    Ok(extent)
}

fn append_split_run(
    pack: &mut Vec<u8>, cipher: &Cipher, data_key: &ObjectKey, bytes: Bytes, required_columns: &[&str],
    memory: &Arc<MemoryBudget>, charges: &mut Vec<Arc<MemoryReservation>>, point_value_budget: &mut usize,
) -> Result<Option<(Extent, ScanRun)>> {
    let Some(split) = split_event_file(bytes.clone(), required_columns, memory)? else { return Ok(None); };
    let pages = PageDirectory::capture_bytes(&split.scan, memory)?;
    let charge = memory.reserve(pages.serialization_bound()?)?;
    let map_bound = split.buffers.len().checked_mul(96).ok_or_else(|| invalid("Checkpoint buffer map is too large"))?;
    let map_charge = memory.reserve(map_bound)?;
    let mut directory = Vec::new();
    pages.encode_into(&mut directory)?;
    let buffers = split.buffers.iter().map(|buffer| BufferMap {
        source_offset: buffer.source_offset, scan_offset: buffer.scan_offset, length: buffer.length,
    }).collect();
    let (data, remainder, remainder_charge) = seal_extent(pack.len() as u64, cipher, data_key, &split.remainder, memory)?;
    let offset = data.offset.checked_add(data.length).ok_or_else(|| invalid("Checkpoint run pack is too large"))?;
    let (extent, scan, scan_charge) = seal_extent(offset, cipher, &scan_key(data_key)?, &split.scan, memory)?;
    let indexed = match build_point_value_index(bytes, &split.columns, *point_value_budget, memory) {
        Err(error) if error.is(AnomalyKind::ResourceExhausted) => None,
        result => result?,
    };
    let point_values = indexed.map(|(index, charge)| {
        *point_value_budget -= index.encoded_len();
        charges.push(charge);
        index
    });
    pack.extend_from_slice(&remainder);
    pack.extend_from_slice(&scan);
    charges.extend([charge, map_charge, remainder_charge, scan_charge]);
    Ok(Some((data, ScanRun { extent, columns: split.columns, directory, buffers, point_values })))
}

pub(super) struct RunPack {
    pub metadata: Vec<u8>,
    pub ciphertext: Bytes,
    pub charges: Vec<Arc<MemoryReservation>>,
    pub recovery_index: Option<BranchIndex>,
}

impl RunPack {
    pub async fn build(index: &BranchIndex, lease_until: i64, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        Self::build_in(index, index.head().basis.incarnation(), lease_until, memory).await
    }

    pub(super) async fn build_in(
        index: &BranchIndex, incarnation: [u8; 16], lease_until: i64, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        let cut = index.head();
        if !index.can_publish_sql_checkpoint() { return Ok(None); }
        let view = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, cut.system_time)?;
        let selected = view.tables().map(|(table, _)| table.clone()).collect();
        let source = if incarnation == cut.basis.incarnation() {
            rtdb_query::branch_primary_snapshot(&view, memory, &selected)?
        } else {
            rtdb_query::branch_primary_snapshot_in(&view, memory, &selected, incarnation)?
        };
        let catalog = TableCatalog::default().with_entries_for(source.tables())?;
        let mut key = rtdb_crypt::DataKey::new([0; 32]);
        SystemRandom::new().fill(key.as_mut()).map_err(invalid)?;
        let cipher = Cipher::new(key.as_ref())?;
        let mut encoded_catalog = Vec::new();
        let mut read_catalog = index.sql_checkpoint_catalog();
        if incarnation != cut.basis.incarnation() { read_catalog.restore_in(incarnation)?; }
        ciborium::into_writer(&read_catalog, &mut encoded_catalog).map_err(invalid)?;
        let mut image = ReadImage { catalog: encoded_catalog, key: key.to_vec(), tables: Vec::new(), lease_until, writer: None };
        let mut pack = Vec::new();
        let mut point_prefix_budget = POINT_PREFIX_BUDGET;
        let mut point_value_budget = POINT_VALUE_BUDGET;
        let mut charges = Vec::new();
        let mut recovery_index = index.clone();
        let mut shared_rows = false;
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
                let mut original = Vec::new();
                let mut decoded = Vec::new();
                visit_rows(&mut recovery_index, incarnation, &entry.table, data.clone(), memory, Some((&mut table.nullness, &mut charges)), |image, cells| {
                    if image.cells.is_empty() || image.cells != cells { return Ok(()); }
                    original.clear();
                    decoded.clear();
                    ciborium::into_writer(&image.cells, &mut original).map_err(invalid)?;
                    ciborium::into_writer(&cells, &mut decoded).map_err(invalid)?;
                    if original == decoded {
                        image.cells = StructFields::new();
                        shared_rows = true;
                    }
                    Ok(())
                })?;
                let data_key = ObjectKey::new(entry.slug.data_key(&trie.key))?;
                let meta_key = ObjectKey::new(entry.slug.metadata_key(&trie.key))?;
                let mut split_with = |required_columns: &[&str]| {
                    match append_split_run(&mut pack, &cipher, &data_key, data.clone(), required_columns, memory, &mut charges, &mut point_value_budget) {
                        Err(error) if error.is(AnomalyKind::ResourceExhausted) => Ok(None),
                        result => result,
                    }
                };
                let split = match split_with(&["_id", WRITTEN_BASIS_COLUMN])? {
                    Some(split) => Some(split),
                    None => split_with(&["_id"])?,
                };
                match split {
                    Some((data, scan)) => {
                        table.data = Some(data);
                        table.scan = Some(scan);
                    }
                    None => table.data = Some(append_extent(&mut pack, &cipher, &data_key, &data, memory, &mut charges, None)?),
                }
                let point_prefix = trie.run_index.as_ref().map(|index| (index.prefix_length as usize, &mut point_prefix_budget));
                table.metadata = Some(append_extent(&mut pack, &cipher, &meta_key, &metadata, memory, &mut charges, point_prefix)?);
                table.trie = Some(trie.to_proto(&entry.table));
            }
            image.tables.push(table);
        }
        if pack.is_empty() { return Ok(None); }
        let metadata = image.encode_to_vec();
        image.key.fill(0);
        let recovery_index = shared_rows.then_some(recovery_index);
        Ok(Some(Self { metadata, ciphertext: pack.into(), charges, recovery_index }))
    }
}

impl RunPack {
    pub(super) fn with_writer_pages(
        mut self, transactions: &TransactState, until: i64, coordinates: JournalCoordinates,
        store_purge_floor: u64, memory: &Arc<MemoryBudget>,
    ) -> Result<(Self, Bytes)> {
        let mut image = ReadImage::decode(self.metadata.as_slice()).map_err(invalid)?;
        let cipher = Cipher::new(&image.key)?;
        let shared = self.recovery_index.is_some();
        let index = self.recovery_index.as_ref().unwrap_or_else(|| transactions.index());
        let mut writer = Builder::new(&cipher, memory)?;
        let state = transactions.split_checkpoint(index, |key, value| writer.push(key, value))?;
        let control = Committed::paged_checkpoint_payload(index.head(), &state, until, shared, coordinates, store_purge_floor)?;
        let (directory, ciphertext) = writer.finish(&control)?;
        image.writer = Some(directory);
        self.metadata = image.encode_to_vec();
        self.recovery_index = None;
        Ok((self, ciphertext))
    }
}

impl Drop for ReadImage {
    fn drop(&mut self) { self.key.fill(0); }
}

pub(crate) async fn read_writer_pages(
    bytes: &[u8], id: ObjectId, store: &dyn ObjectStore, memory: &Arc<MemoryBudget>,
) -> Result<Option<Complete>> {
    let mut image = ReadImage::decode(bytes).map_err(invalid)?;
    let Some(directory) = image.writer.take() else { return Ok(None); };
    let cipher = Cipher::new(&image.key)?;
    Complete::read(directory, cipher, id, store, memory).await.map(Some)
}

fn visit_rows(
    index: &mut BranchIndex, run_incarnation: [u8; 16], table: &TableRef, bytes: Bytes, memory: &Arc<MemoryBudget>,
    mut nullness: Option<(&mut Vec<PageNullness>, &mut Vec<Arc<MemoryReservation>>)>,
    mut visit: impl FnMut(&mut RowImage, StructFields<Value>) -> Result<()>,
) -> Result<()> {
    let mut file = ArrowFile::from_reader(Cursor::new(bytes), None)?;
    for page in 0..file.page_count() {
        let _charge = memory.reserve(file.page_allocation_bound(page)?)?;
        let batch = EventBatch::new(file.read_page(page)?)?;
        if let Some((pages, charges)) = &mut nullness {
            let rows = u32::try_from(batch.len()).map_err(invalid)?;
            let mut present = Vec::new();
            if let Some(put) = batch.put_document()? {
                let bound = put.fields().iter().try_fold(256usize, |bound, field| {
                    bound.checked_add(256 + field.name().len() + batch.len().div_ceil(8))
                        .ok_or_else(|| invalid("Checkpoint nullness exceeds addressable memory"))
                })?;
                charges.push(memory.reserve(bound)?);
                for field in put.fields() {
                    let mut bitmap = vec![0u8; batch.len().div_ceil(8)];
                    let mut count = 0;
                    for row in 0..batch.len() {
                        if batch.put_cell_is_present(row, field.name())? {
                            bitmap[row / 8] |= 1 << (row % 8);
                            count += 1;
                        }
                    }
                    if count != 0 {
                        if count == batch.len() { bitmap = Vec::new(); }
                        present.push(PresentColumn { name: field.name().clone(), bitmap });
                    }
                }
                present.sort_unstable_by(|left, right| left.name.cmp(&right.name));
            } else {
                charges.push(memory.reserve(256)?);
            }
            pages.push(PageNullness { rows, present });
        }
        for row in 0..batch.len() {
            let header = batch.header(row)?;
            if header.op != EventOp::Put { continue; }
            let mut cells = batch.read_put_document(row)?;
            let Some(Value::Binary(basis)) = cells.remove(WRITTEN_BASIS_COLUMN) else { continue; };
            let basis = Basis::from_bytes(&basis)?;
            if basis.incarnation() != run_incarnation {
                return Err(invalid("SQL checkpoint put has a different incarnation"));
            }
            let basis = Basis::new(index.head().basis.incarnation(), basis.position());
            let id = cells.get("_id").ok_or_else(|| invalid("SQL checkpoint put has no identity"))?.owned_entity_id()?;
            if id.iid() != header.iid { return Err(invalid("SQL checkpoint put has a different identity")); }
            let cut = BranchCut { basis, system_time: header.system_from };
            if let Some(image) = index.sql_checkpoint_image(table, &id, cut, header.valid_time) {
                cells.retain(|_, value| !matches!(value, Value::Undefined));
                visit(image, cells)?;
            }
        }
    }
    Ok(())
}

pub struct SqlRunView {
    pub(super) journal_holds: super::hold::Holds,
    pub(super) writer: Option<Arc<Reader>>,
    pub base: Snapshot,
    pub storage: Arc<BufferPool>,
    pub(super) catalog: BranchIndex,
    pub(super) lease_until: i64,
}

pub struct SqlRunSource {
    database: uuid::Uuid,
    checkpoint: Checkpoint,
    store: Arc<dyn ObjectStore>,
    kms: Arc<dyn rtdb_crypt::Kms>,
}

impl SqlRunSource {
    pub(super) fn new(database: uuid::Uuid, checkpoint: Checkpoint, store: Arc<dyn ObjectStore>, kms: Arc<dyn rtdb_crypt::Kms>) -> Self {
        Self { database, checkpoint, store, kms }
    }

    pub fn manifest(&self) -> ObjectId { self.checkpoint.manifest }

    pub async fn open(&self, cut: BranchCut, memory: &Arc<MemoryBudget>) -> Result<Option<SqlRunView>> {
        let verified = crate::replay::VerifiedCheckpoint::open(self.database, self.store.as_ref(), self.kms.as_ref(), &self.checkpoint).await?;
        let opened = SqlRunView::open_verified(&verified, Arc::clone(&self.store), memory)?;
        if opened.as_ref().is_some_and(|opened| opened.catalog.head() != cut) {
            return Err(invalid("SQL checkpoint catalog differs from its retained cut"));
        }
        Ok(opened)
    }
}

impl SqlRunView {
    pub(super) fn open_verified(
        verified: &crate::replay::VerifiedCheckpoint, store: Arc<dyn ObjectStore>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        let manifest = &verified.manifest;
        let checkpoint = &verified.checkpoint;
        let Some(files) = manifest.contents().sql else { return Ok(None); };
        require_checkpoint_files(manifest.id(), files)?;
        let holds = super::hold::Holds::from_checkpoint(&manifest.contents().journal_holds,
            rtdb_stream_journal::Lsn(checkpoint.through))?;
        Self::open(&manifest.contents().payload, checkpoint, files, store, memory, holds).map(Some)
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

pub(super) struct RunObject {
    pub id: ObjectId,
    pub range: Range<u64>,
    pub length: u64,
    pub version: Option<PhysicalObjectVersion>,
}

impl SqlRunView {
    pub(super) fn open(
        bytes: &[u8], checkpoint: &Checkpoint, files: SqlCheckpointFiles, store: Arc<dyn ObjectStore>, memory: &Arc<MemoryBudget>,
        journal_holds: super::hold::Holds,
    ) -> Result<Self> {
        let charge = memory.reserve(bytes.len().saturating_mul(8).saturating_add(4096))?;
        let image = ReadImage::decode(bytes).map_err(invalid)?;
        let catalog: BranchIndex = ciborium::from_reader(image.catalog.as_slice()).map_err(invalid)?;
        let cut = catalog.head();
        if cut.basis.incarnation() != *checkpoint.manifest.database.as_bytes()
            || cut.basis.position() > checkpoint.through || !catalog.can_publish_sql_checkpoint()
        {
            return Err(invalid("SQL checkpoint catalog differs from its retained cut"));
        }
        let layout = image.layout(cut, memory)?;
        let runs = RunObject { id: files.runs, range: 0..layout.length, length: layout.length, version: None };
        Self::open_layout(image, catalog, layout, runs, Some(files.state), store, memory, journal_holds, charge)
    }

    pub(super) fn open_prepared(
        bytes: &[u8], cut: BranchCut, runs: RunObject, store: Arc<dyn ObjectStore>, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let charge = memory.reserve(bytes.len().saturating_mul(8).saturating_add(4096))?;
        let image = ReadImage::decode(bytes).map_err(invalid)?;
        let catalog: BranchIndex = ciborium::from_reader(image.catalog.as_slice()).map_err(invalid)?;
        if catalog.head() != cut || !catalog.can_publish_sql_checkpoint() || image.writer.is_some()
            || cut.basis.incarnation() != *runs.id.database.as_bytes()
        {
            return Err(invalid("Prepared SQL checkpoint catalog differs from its retained cut"));
        }
        let layout = image.layout(cut, memory)?;
        Self::open_layout(image, catalog, layout, runs, None, store, memory, super::hold::Holds::default(), charge)
    }

    fn open_layout(
        mut image: ReadImage, catalog: BranchIndex, layout: RunLayout, runs: RunObject, state: Option<ObjectId>,
        store: Arc<dyn ObjectStore>, memory: &Arc<MemoryBudget>, journal_holds: super::hold::Holds, charge: Arc<MemoryReservation>,
    ) -> Result<Self> {
        let RunLayout { tables, tries, extents, nullness, projections, splits, length, .. } = layout;
        if runs.range.end > runs.length || runs.range.end.checked_sub(runs.range.start) != Some(length) {
            return Err(invalid("SQL checkpoint extent exceeds its object"));
        }
        let budget = CacheBudget::with_memory(Arc::clone(memory));
        let writer = image.writer.take().map(|directory| {
            let state = state.ok_or_else(|| invalid("SQL checkpoint has an unexpected writer directory"))?;
            let storage = Arc::new(BufferPool::with_budget(Arc::clone(&store), Arc::clone(&budget)));
            Reader::new(directory, Cipher::new(&image.key)?, state, storage).map(Arc::new)
        }).transpose()?;
        let backing = PackStore {
            store, key: ObjectKey::new(runs.id.to_string())?, length: runs.length, offset: runs.range.start,
            version: runs.version, extents, nullness, projections, _charge: charge,
        };
        let encrypted = EncryptingStore::new(Arc::new(backing), &image.key)?;
        image.key.fill(0);
        let encrypted: Arc<dyn ObjectStore> = Arc::new(encrypted);
        let objects = if splits.is_empty() { encrypted } else { Arc::new(SplitRunStore::new(encrypted, splits, Arc::clone(memory))) };
        let storage = Arc::new(BufferPool::with_budget(objects, budget));
        let cut = catalog.head();
        let tx_id = TxId(i64::try_from(cut.basis.position()).map_err(invalid)?);
        let basis = TransactionKey { tx_id, system_time: cut.system_time };
        let live = LiveIndex::new(BlockIndex(1), Some(basis), TrieConfig::default());
        let base = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live));
        Ok(Self { base, storage, catalog, lease_until: image.lease_until, journal_holds, writer })
    }
}

struct RunLayout {
    tables: TableCatalog,
    tries: TrieCatalog,
    extents: BTreeMap<ObjectKey, PackExtent>,
    data_keys: BTreeMap<TableRef, ObjectKey>,
    nullness: BTreeMap<ObjectKey, Vec<PageNullness>>,
    projections: BTreeMap<ObjectKey, RunProjection>,
    splits: BTreeMap<ObjectKey, SplitRun>,
    length: u64,
}

struct RunProjection {
    columns: Vec<String>,
    scan: ScanProjection,
    point_values: Option<Arc<PointValueIndex>>,
    length: u64,
}

impl ReadImage {
    fn layout(&self, cut: BranchCut, memory: &Arc<MemoryBudget>) -> Result<RunLayout> {
        let mut schemas = BTreeMap::new();
        for table in &self.tables {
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
        let mut data_keys = BTreeMap::new();
        let mut nullness = BTreeMap::new();
        let mut projections = BTreeMap::new();
        let mut splits = BTreeMap::new();
        let mut point_prefix_budget = POINT_PREFIX_BUDGET;
        let mut point_value_budget = POINT_VALUE_BUDGET;
        let mut bind = |key: ObjectKey, extent: &Extent, length: u64, point_length: Option<usize>| -> Result<()> {
            let plain = usize::try_from(length).map_err(invalid)?;
            let detached = if extent.inline_prefix {
                let point_length = point_length.ok_or_else(|| invalid("Only a point index can have a manifest prefix"))?;
                let prefix = object::sealed_prefix_end(&key, plain, point_length)?;
                if prefix <= object::SEALED_HEADER_BYTES || extent.header.len() != prefix || prefix > point_prefix_budget {
                    return Err(invalid("Invalid SQL checkpoint point prefix"));
                }
                point_prefix_budget -= prefix;
                prefix as u64
            } else {
                if extent.header.len() != object::SEALED_HEADER_BYTES { return Err(invalid("Invalid SQL checkpoint extent header")); }
                0
            };
            let end = extent.offset.checked_add(extent.length).ok_or_else(|| invalid("SQL checkpoint extent overflow"))?;
            if extent.length.checked_add(detached) != Some(object::sealed_size(&key, plain)? as u64)
                || extents.insert(key, PackExtent { range: extent.offset..end, header: extent.header.clone(), detached }).is_some()
                || extent.length != 0 && !ranges.insert((extent.offset, end))
            {
                return Err(invalid("Invalid SQL checkpoint extent"));
            }
            Ok(())
        };
        for table in &self.tables {
            let table_ref = TableRef::new(&table.schema, &table.name);
            match (&table.trie, &table.data, &table.metadata) {
                (None, None, None) if table.scan.is_none() && table.nullness.is_empty() => (),
                (Some(trie), Some(data), Some(metadata)) => {
                    let entry = tables.entry(&table_ref).ok_or_else(|| invalid("Missing SQL checkpoint table"))?;
                    if trie.table_name.as_deref() != Some(table_ref.schema_and_table().as_str()) {
                        return Err(invalid("SQL checkpoint trie belongs to another table"));
                    }
                    let trie = CatalogTrie::from_proto(trie)?;
                    let point_length = trie.run_index.as_ref().ok_or_else(|| invalid("SQL checkpoint trie is missing its point index"))?.prefix_length;
                    let key = ObjectKey::new(entry.slug.data_key(&trie.key))?;
                    let metadata_key = ObjectKey::new(entry.slug.metadata_key(&trie.key))?;
                    let data_length = u64::try_from(trie.data_file_size).map_err(invalid)?;
                    let mut remainder_length = data_length;
                    bind(metadata_key, metadata, trie.metadata_file_size.ok_or_else(|| invalid("SQL checkpoint has no metadata file size"))?,
                        Some(point_length as usize))?;
                    if let Some(scan) = &table.scan {
                        let scan_key = scan_key(&key)?;
                        let (directory, decoder) = PageDirectory::open(&scan.directory, memory)?;
                        if decoder.page_count() == 0 || decoder.page_count() != table.nullness.len()
                            || !scan.columns.windows(2).all(|pair| pair[0] < pair[1])
                        {
                            return Err(invalid("Invalid checkpoint scan projection"));
                        }
                        bind(scan_key.clone(), &scan.extent, directory.file_size(), None)?;
                        if !scan.buffers.is_empty() {
                            let buffers = scan.buffers.iter().map(|buffer| SplitBuffer {
                                source_offset: buffer.source_offset, scan_offset: buffer.scan_offset, length: buffer.length,
                            });
                            let split = SplitRun::open(data_length, scan_key.clone(), directory.file_size(), buffers)?;
                            remainder_length = split.remainder_length;
                            splits.insert(key.clone(), split);
                        }
                        let point_values = if let Some(index) = &scan.point_values {
                            let split = splits.get(&key).ok_or_else(|| invalid("Point values require a complementary run"))?;
                            point_value_budget = point_value_budget.checked_sub(index.encoded_len())
                                .ok_or_else(|| invalid("SQL checkpoint point values exceed their budget"))?;
                            if index.columns().any(|name| scan.columns.binary_search_by(|column| column.as_str().cmp(name)).is_ok()) {
                                return Err(invalid("Point value column is already in the compact run"));
                            }
                            let rows = table.nullness.iter().map(|page| page.rows).collect::<Vec<_>>();
                            index.validate(&rows, |range| split.covers_value(range))?;
                            Some(Arc::new(index.clone()))
                        } else { None };
                        let projection = ScanProjection { key: scan_key, directory: Arc::new(directory), decoder: Arc::new(decoder) };
                        projections.insert(key.clone(), RunProjection { columns: scan.columns.clone(), scan: projection, point_values, length: data_length });
                    }
                    bind(key.clone(), data, remainder_length, None)?;
                    if table.nullness.iter().any(|page| {
                        !page.present.windows(2).all(|pair| pair[0].name < pair[1].name)
                            || page.present.iter().any(|column| !column.bitmap.is_empty()
                                && column.bitmap.len() != (page.rows as usize).div_ceil(8))
                    }) {
                        return Err(invalid("Invalid checkpoint column nullness"));
                    }
                    nullness.insert(key.clone(), table.nullness.clone());
                    data_keys.insert(table_ref.clone(), key);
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
        if extents.values().any(|extent| extent.range.end > end) {
            return Err(invalid("SQL checkpoint extent exceeds its pack"));
        }
        Ok(RunLayout { tables, tries, extents, data_keys, nullness, projections, splits, length: end })
    }
}

pub(crate) struct RecoveryRuns {
    bytes: Bytes,
    incarnation: [u8; 16],
    cipher: Cipher,
    extents: BTreeMap<ObjectKey, PackExtent>,
    data_keys: BTreeMap<TableRef, ObjectKey>,
    splits: BTreeMap<ObjectKey, SplitRun>,
    _charge: Arc<MemoryReservation>,
}

impl RecoveryRuns {
    pub(crate) async fn read(
        catalog: &[u8], runs: ObjectId, cut: BranchCut, store: &dyn ObjectStore, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let image = ReadImage::decode(catalog).map_err(invalid)?;
        let index: BranchIndex = ciborium::from_reader(image.catalog.as_slice()).map_err(invalid)?;
        if index.head() != cut { return Err(invalid("SQL checkpoint runs have a different recovery cut")); }
        let RunLayout { extents, data_keys, splits, length, .. } = image.layout(cut, memory)?;
        let length = usize::try_from(length).map_err(invalid)?;
        let charge = memory.reserve(length.checked_mul(3).ok_or_else(|| invalid("Run pack is too large"))?)?;
        let key = ObjectKey::new(runs.to_string())?;
        let bytes = store.get_range(&key, 0..length as u64).await?;
        if bytes.len() != length || Sha256::digest(&bytes)[..] != runs.digest {
            return Err(invalid("SQL checkpoint run pack differs from its manifest"));
        }
        Self::open(image, cut, extents, data_keys, splits, bytes, charge)
    }

    pub(super) fn from_prepared(
        catalog: &[u8], cut: BranchCut, bytes: Bytes, charge: Arc<MemoryReservation>,
    ) -> Result<Self> {
        let image = ReadImage::decode(catalog).map_err(invalid)?;
        let index: BranchIndex = ciborium::from_reader(image.catalog.as_slice()).map_err(invalid)?;
        if index.head() != cut || image.writer.is_some() { return Err(invalid("Prepared SQL runs have a different recovery cut")); }
        let RunLayout { extents, data_keys, splits, length, .. } = image.layout(cut, charge.budget())?;
        if length != bytes.len() as u64 { return Err(invalid("Prepared SQL runs have a different length")); }
        Self::open(image, cut, extents, data_keys, splits, bytes, charge)
    }

    fn open(
        mut image: ReadImage, cut: BranchCut, extents: BTreeMap<ObjectKey, PackExtent>, data_keys: BTreeMap<TableRef, ObjectKey>,
        splits: BTreeMap<ObjectKey, SplitRun>, bytes: Bytes, charge: Arc<MemoryReservation>,
    ) -> Result<Self> {
        let cipher = Cipher::new(&image.key)?;
        image.key.fill(0);
        Ok(Self { bytes, incarnation: cut.basis.incarnation(), cipher, extents, data_keys, splits, _charge: charge })
    }

    pub(crate) fn assemble(self, mut index: BranchIndex) -> Result<BranchIndex> {
        for (table, key) in &self.data_keys {
            let remainder = self.open_extent(key)?;
            let bytes = match self.splits.get(key) {
                Some(split) => split.restore(&self.open_extent(&split.scan_key)?, &remainder)?,
                None => remainder,
            };
            visit_rows(&mut index, self.incarnation, table, bytes, self._charge.budget(), None, |image, cells| {
                if image.cells.is_empty() { image.cells = cells; }
                Ok(())
            })?;
        }
        if index.retained_images().any(|(_, _, _, image)| image.cells.is_empty()) {
            return Err(invalid("SQL checkpoint is missing a recovery row"));
        }
        Ok(index)
    }

    fn open_extent(&self, key: &ObjectKey) -> Result<Bytes> {
        let extent = self.extents.get(key).ok_or_else(|| invalid("Missing recovery run extent"))?;
        let sealed = &self.bytes[extent.range.start as usize..extent.range.end as usize];
        if !sealed.starts_with(&extent.header) {
            return Err(invalid("SQL checkpoint run header differs from its manifest"));
        }
        Ok(self.cipher.open_object(key, sealed)?)
    }
}

struct PackStore {
    store: Arc<dyn ObjectStore>,
    key: ObjectKey,
    length: u64,
    offset: u64,
    version: Option<PhysicalObjectVersion>,
    extents: BTreeMap<ObjectKey, PackExtent>,
    nullness: BTreeMap<ObjectKey, Vec<PageNullness>>,
    projections: BTreeMap<ObjectKey, RunProjection>,
    _charge: Arc<MemoryReservation>,
}

struct PackExtent {
    range: Range<u64>,
    header: Bytes,
    detached: u64,
}

impl PackExtent {
    fn length(&self) -> u64 { self.range.end - self.range.start + self.detached }

    fn resolve(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<(Bytes, Range<u64>)> {
        let length = self.length();
        if range.start > range.end || range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        if range.end <= self.header.len() as u64 {
            return Ok((self.header.slice(range.start as usize..range.end as usize), self.range.start..self.range.start));
        }
        let prefix = if range.start < self.detached { self.header.slice(range.start as usize..) } else { Bytes::new() };
        let physical = self.range.start + range.start.saturating_sub(self.detached)..self.range.start + (range.end - self.detached);
        Ok((prefix, physical))
    }
}

impl PackStore {
    fn object_range(&self, range: Range<u64>) -> Range<u64> {
        self.offset + range.start..self.offset + range.end
    }

    fn report_read(&self, extent: &ObjectKey, physical: &Range<u64>, bytes: usize) {
        if self.offset != 0 {
            tracing::info!(target: "rtdb::recovery", %extent, start = physical.start, end = physical.end, bytes, "Read prepared SQL run bytes");
        }
    }

    fn extent(&self, key: &ObjectKey) -> rtdb_storage::Result<&PackExtent> {
        self.extents.get(key).ok_or_else(|| Error::MissingObject(key.to_string()))
    }
}

fn join_extent(prefix: Bytes, tail: &[u8]) -> Bytes {
    let mut bytes = Vec::with_capacity(prefix.len() + tail.len());
    bytes.extend_from_slice(&prefix);
    bytes.extend_from_slice(tail);
    bytes.into()
}

#[async_trait]
impl ObjectStore for PackStore {
    fn scan_projection(&self, key: &ObjectKey, columns: &[String]) -> Option<ScanProjection> {
        let projection = self.projections.get(key)?;
        columns.iter().all(|column| projection.columns.binary_search(column).is_ok()).then(|| projection.scan.clone())
    }

    fn point_projection(&self, key: &ObjectKey, columns: &[String]) -> Option<PointProjection> {
        let projection = self.projections.get(key)?;
        let values = projection.point_values.as_ref()?;
        let mut deferred = columns.iter().filter(|column| projection.columns.binary_search(column).is_err()).cloned().collect::<Vec<_>>();
        if deferred.is_empty() || deferred.iter().any(|column| !values.contains(column)) { return None; }
        deferred.sort_unstable();
        deferred.dedup();
        Some(PointProjection { scan: projection.scan.clone(), values: Arc::clone(values), columns: deferred, length: projection.length })
    }

    fn scan_column_nullness(&self, key: &ObjectKey, page: usize, column: &str) -> Option<(usize, ColumnNullness<'_>)> {
        let page = self.nullness.get(key)?.get(page)?;
        let nullness = match page.present.binary_search_by(|entry| entry.name.as_str().cmp(column)) {
            Ok(index) if page.present[index].bitmap.is_empty() => ColumnNullness::All,
            Ok(index) => ColumnNullness::Bitmap(&page.present[index].bitmap),
            Err(_) => ColumnNullness::None,
        };
        Some((page.rows as usize, nullness))
    }
    async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<StoredObject> {
        Ok(StoredObject { key: key.clone(), size: self.extent(key)?.length() })
    }
    async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
        self.get_range(key, 0..self.extent(key)?.length()).await
    }
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Bytes> {
        let (prefix, physical) = self.extent(key)?.resolve(key, range)?;
        if physical.is_empty() { return Ok(prefix); }
        let physical = self.object_range(physical);
        let tail = if let Some(version) = &self.version {
            let observed = self.store.observe_range(&self.key, physical.clone()).await?;
            if observed.version.as_ref() != Some(version) { return Err(Error::ConflictingObject(self.key.to_string())); }
            observed.value
        } else {
            self.store.get_range(&self.key, physical.clone()).await?
        };
        self.report_read(key, &physical, tail.len());
        if prefix.is_empty() { return Ok(tail); }
        Ok(join_extent(prefix, &tail))
    }
    fn scan_range_allocation(&self, key: &ObjectKey, length: usize) -> rtdb_storage::Result<ObjectReadAllocation> {
        let mut allocation = self.store.scan_range_allocation(&self.key, length)?;
        if self.extent(key)?.detached != 0 {
            allocation.scratch_bytes = allocation.retained_bytes.checked_add(allocation.scratch_bytes)
                .ok_or_else(|| Error::Task("Checkpoint prefix read allocation is too large".into()))?;
        }
        Ok(allocation)
    }
    fn whole_object_allocation(&self, key: &ObjectKey, length: usize) -> rtdb_storage::Result<ObjectReadAllocation> {
        if self.extent(key)?.detached != 0 { return self.scan_range_allocation(key, length); }
        Ok(ObjectReadAllocation { retained_bytes: length, scratch_bytes: 0 })
    }
    async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> rtdb_storage::Result<RetainedBytes> {
        let extent = self.extent(key)?;
        let length = extent.length();
        reservation.check_range(&(0..length))?;
        if extent.detached != 0 {
            return self.get_reserved_exact_scan_range(key, length, None, 0..length, reservation, ReadPriority::Interactive).await;
        }
        let bytes = reservation.retaining_io(self.get(key)).await?;
        reservation.finish(bytes)
    }
    async fn get_reserved_exact_scan_range(
        &self, key: &ObjectKey, length: u64, version: Option<&PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, priority: ReadPriority,
    ) -> rtdb_storage::Result<RetainedBytes> {
        let extent = self.extent(key)?;
        if length != extent.length() || version.is_some() {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        reservation.check_range(&range)?;
        let (prefix, physical) = extent.resolve(key, range)?;
        if physical.is_empty() { return reservation.finish(prefix); }
        let physical = self.object_range(physical);
        if prefix.is_empty() {
            let bytes = self.store.get_reserved_exact_scan_range(
                &self.key, self.length, self.version.as_ref(), physical.clone(), reservation, priority,
            ).await?;
            self.report_read(key, &physical, bytes.as_slice().len());
            return Ok(bytes);
        }
        let length = usize::try_from(physical.end - physical.start).map_err(|_| Error::Task("Checkpoint extent is too large".into()))?;
        let nested = reservation.scratch_read(length, self.store.scan_range_allocation(&self.key, length)?)?;
        let tail = reservation.retaining_io(self.store.get_reserved_exact_scan_range(
            &self.key, self.length, self.version.as_ref(), physical.clone(), nested, priority,
        )).await?;
        self.report_read(key, &physical, tail.as_slice().len());
        reservation.finish(join_extent(prefix, tail.as_slice()))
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

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage::MemoryStore;

    #[tokio::test]
    async fn manifest_point_prefix_reads_locally_and_reassembles_metadata() {
        let memory = MemoryBudget::new(1 << 24);
        let key = ObjectKey::new("tables/public/items/meta/run.arrow").unwrap();
        let pack_key = ObjectKey::new("checkpoint").unwrap();
        let secret = [19; 32];
        let cipher = Cipher::new(&secret).unwrap();
        let point_length = 517;
        let plaintext = (0..object::FRAME_BYTES * 2 + 19).map(|offset| (offset % 251) as u8).collect::<Vec<_>>();
        let length = plaintext.len() as u64;
        let mut budget = object::sealed_prefix_end(&key, plaintext.len(), point_length).unwrap();
        let mut pack = Vec::new();
        let mut charges = Vec::new();
        let extent = append_extent(&mut pack, &cipher, &key, &plaintext, &memory, &mut charges, Some((point_length, &mut budget))).unwrap();
        assert!(extent.inline_prefix);
        assert_eq!(budget, 0);
        assert_eq!(pack.len() + extent.header.len(), object::sealed_size(&key, plaintext.len()).unwrap());

        let source = Arc::new(MemoryStore::default());
        let backing = PackStore {
            store: source.clone(), key: pack_key.clone(), length: pack.len() as u64, offset: 0, version: None,
            extents: BTreeMap::from([(key.clone(), PackExtent {
                range: 0..pack.len() as u64, detached: extent.header.len() as u64, header: extent.header,
            })]),
            nullness: BTreeMap::new(), projections: BTreeMap::new(), _charge: memory.reserve(0).unwrap(),
        };
        let objects = Arc::new(EncryptingStore::new(Arc::new(backing), &secret).unwrap());
        let pool = BufferPool::with_budget(objects, CacheBudget::with_memory(Arc::clone(&memory)));
        let read = pool.scan_range_with_length(&key, length, 0..point_length as u64, &memory).await.unwrap();
        assert_eq!(read.as_slice(), &plaintext[..point_length]);
        source.put(&pack_key, pack.into()).await.unwrap();
        let read = pool.scan_range_with_length(&key, length, 0..length, &memory).await.unwrap();
        assert_eq!(read.as_slice(), plaintext);

        let mut remote = Vec::new();
        let ordinary = append_extent(&mut remote, &cipher, &key, &plaintext, &memory, &mut charges, Some((point_length, &mut budget))).unwrap();
        assert!(!ordinary.inline_prefix);
        assert_eq!(remote.len(), object::sealed_size(&key, plaintext.len()).unwrap());
    }

    #[test]
    fn entirely_inlined_metadata_uses_no_pack_bytes() {
        let memory = MemoryBudget::new(1 << 20);
        let key = ObjectKey::new("tables/public/items/meta/run.arrow").unwrap();
        let cipher = Cipher::new(&[19; 32]).unwrap();
        let plaintext = [13; 128];
        let mut budget = POINT_PREFIX_BUDGET;
        let mut pack = Vec::new();
        let extent = append_extent(&mut pack, &cipher, &key, &plaintext, &memory, &mut Vec::new(), Some((80, &mut budget))).unwrap();
        assert!(extent.inline_prefix);
        assert_eq!(extent.length, 0);
        assert!(pack.is_empty());
        assert_eq!(cipher.open_object(&key, &extent.header).unwrap().as_ref(), plaintext);
    }
}
