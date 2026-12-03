use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    ipc::{ArrowFileWriter, PreparedArrowPage},
    keys::{PhysicalObjectName, TrieKey},
    log::proto::{self, publication},
    metadata::MetadataBuilder,
    page_directory::PageDirectory,
};
use rtdb_index::catalog::{BoundedCatalog, page_key};
use rtdb_index::{BlockPages, FrozenLive, LiveTable, PreparedPages};
use rtdb_storage::{ObjectKey, ObjectStore, reclaim::names::legacy_incarnation};
use rtdb_trie::{TrieNode, metadata::{FileClass, FileMeta}};
use rtdb_types::{
    Anomaly, BlockIndex, Result, TableRef, TransactionKey,
    kernel::{ObjectName, ObjectRef, Pos, Publication},
};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

/// When the live index is cut: at `bytes` of live rows, or once its oldest batch is `max_age` old.
/// Park and fork cut regardless of either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlushPolicy { pub bytes: u64, pub max_age: Duration }

impl FlushPolicy {
    /// Half the unannounced budget, so that admission keeps accepting while one cut is in flight.
    pub fn for_budget(unannounced_bytes: u64, max_age: Duration) -> Self {
        Self { bytes: (unannounced_bytes / 2).max(1), max_age }
    }

    pub fn due(&self, live_bytes: u64, oldest: Option<Duration>) -> bool {
        live_bytes >= self.bytes || oldest.is_some_and(|age| age >= self.max_age)
    }
}

/// Writes one level-0 file per frozen table, holding that table's rows of `(flushed, hi]`, and returns the `Publish`
/// each table's file is published by, with its full file descriptor.
///
/// `through` is the log position of the record that applied `frozen.hi()`: every tail ends there.
pub async fn flush_cut(frozen: &FrozenLive, through: Pos, catalog: &BoundedCatalog, store: &Arc<dyn ObjectStore>,
                       memory: &Arc<MemoryBudget>) -> Result<Vec<proto::Publication>> {
    let hi = frozen.hi();
    let mut names = FreshNames::new();
    let mut publications = Vec::new();
    for (table, live) in frozen.tables().filter(|(_, live)| live.row_count() > 0) {
        let flushed = catalog.flushed(table).unwrap_or(Pos(0));
        if flushed >= through { continue; }
        let file = write_l0(live, hi, store, memory, &mut names).await?;
        let mut wire = proto::Publication::from(Publication {
            table: table.clone(),
            base: flushed,
            inputs: Vec::new(),
            tail: Some((flushed, through)),
            outputs: Vec::new(),
            drop_markers_below: None,
            absorbs_erase: None,
        });
        wire.outputs = vec![file];
        publications.push(wire);
    }
    Ok(publications)
}

/// Writes the catalog pages named since `since`, ending with the top page, and returns the root an `Announce` names.
pub async fn write_root(catalog: &BoundedCatalog, since: &BoundedCatalog, store: &Arc<dyn ObjectStore>) -> Result<ObjectRef> {
    let delta = catalog.write_delta(since)?;
    for (name, bytes) in &delta.pages {
        store.put(&page_key(name)?, bytes.clone()).await?;
    }
    delta.root().ok_or_else(|| invalid("A catalog delta always ends with its top page"))
}

/// The catalog's view of a published file: its data object, level, partition and class.
pub(crate) fn file_meta(file: &publication::File) -> Result<FileMeta> {
    let object = ObjectRef::try_from(file.clone())?;
    let key: TrieKey = file.trie_key.as_deref().ok_or_else(|| invalid("A published file has no trie key"))?.parse()?;
    let class = match (key.level(), key.recency()) {
        (0, _) => FileClass::L0,
        (_, None) => FileClass::Current,
        (_, Some(_)) => FileClass::Historical,
    };
    Ok(FileMeta { object, level: key.level(), part: key.part().to_vec(), class })
}

async fn write_l0(live: &LiveTable, hi: TransactionKey, store: &Arc<dyn ObjectStore>, memory: &Arc<MemoryBudget>,
                  names: &mut FreshNames) -> Result<publication::File> {
    let cancellation = CancellationToken::new();
    let trie = TrieKey::l0(BlockIndex(hi.tx_id.0))?;
    let temporary = tempfile::NamedTempFile::new().map_err(io_error)?;
    let handle = temporary.reopen().map_err(io_error)?;
    let mut writer = None;
    let mut metadata = MetadataBuilder::new(false, false);
    let mut retained = Vec::new();
    let pages = live.block_pages(memory)?;
    let mut write = |page: CheckpointPage<'_>| write_file_page(&mut writer, &handle, memory, page, false);
    write_node(live.trie().root(), &pages, None, memory, &mut write, &mut metadata, &mut retained, &cancellation).await?;
    let mut file = writer.ok_or_else(|| invalid("A nonempty live table produced no pages"))?.finish()?;
    let directory = PageDirectory::capture(&mut file, memory)?;
    rtdb_storage::sync_file(&file, store.apple_sync()).map_err(io_error)?;
    drop(file);
    let (data_digest, data_length) = digest_file(temporary.path()).await?;
    let data_name = names.next();
    store.put_file(&ObjectKey::new(data_name.to_string())?, temporary.path()).await?;

    let _serialization = memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
    let (metadata_file, summary) = metadata.finish()?;
    let (bytes, run_index) = metadata_file.write_run_index(&directory, Vec::new())?;
    let metadata_digest: [u8; 32] = Sha256::digest(&bytes).into();
    let metadata_length = bytes.len() as u64;
    let metadata_name = names.next();
    store.put(&ObjectKey::new(metadata_name.to_string())?, Bytes::from(bytes)).await?;

    Ok(publication::File {
        data: Some(physical(data_name, data_digest, data_length)),
        metadata: Some(physical(metadata_name, metadata_digest, metadata_length)),
        trie_key: Some(trie.to_string()),
        summary: Some(publication::Summary { metadata: Some(summary), ..Default::default() }),
        run_index: Some(run_index.into()),
        ..Default::default()
    })
}

/// Names under a producer incarnation drawn for this cut alone, so no two cuts, nor a retried cut, reuse a name.
struct FreshNames { incarnation: uuid::Uuid, sequence: u64 }

impl FreshNames {
    fn new() -> Self { Self { incarnation: uuid::Uuid::new_v4(), sequence: 0 } }

    fn next(&mut self) -> PhysicalObjectName {
        let name = PhysicalObjectName { incarnation: self.incarnation, sequence: self.sequence };
        self.sequence += 1;
        name
    }
}

fn physical(name: PhysicalObjectName, digest: [u8; 32], length: u64) -> publication::PhysicalObject {
    publication::PhysicalObject {
        name: Some(ObjectName { incarnation: legacy_incarnation(name.incarnation), seq: name.sequence }.into()),
        sha256: Some(digest.to_vec()),
        length: Some(length),
        version: None,
    }
}

/// The store key of a default-producer name, as `ObjectCoordinate::Default` resolves it.
pub fn object_key(name: ObjectName) -> Result<ObjectKey> {
    let uuid: [u8; 16] = name.incarnation.0[16..].try_into().map_err(|_| invalid("Object name incarnation width"))?;
    Ok(ObjectKey::new(PhysicalObjectName { incarnation: uuid::Uuid::from_bytes(uuid), sequence: name.seq }.to_string())?)
}

async fn digest_file(path: &std::path::Path) -> Result<([u8; 32], u64)> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&path).map_err(io_error)?;
        let mut hash = Sha256::new();
        let mut buffer = vec![0; 1 << 16];
        let mut length = 0u64;
        loop {
            let read = file.read(&mut buffer).map_err(io_error)?;
            if read == 0 { break; }
            hash.update(&buffer[..read]);
            length += read as u64;
        }
        Ok((hash.finalize().into(), length))
    }).await.map_err(|error| Anomaly::fault("rtdb.replication/flush-io", error.to_string()))?
}

pub(crate) enum CheckpointPage<'a> {
    Batch(&'a arrow_array::RecordBatch),
    Encoded(&'a PreparedArrowPage),
}

pub(crate) fn write_node<'a>(node: &'a Arc<TrieNode>, pages: &'a BlockPages<'a>, prepared: Option<&'a PreparedPages<'a>>, memory: &'a Arc<MemoryBudget>, write: &'a mut (impl FnMut(CheckpointPage<'_>) -> Result<u64> + Send), metadata: &'a mut MetadataBuilder, retained: &'a mut Vec<Arc<MemoryReservation>>, cancellation: &'a CancellationToken) -> BoxFuture<'a, Result<usize>> {
    Box::pin(async move {
    check_cancelled(cancellation)?;
    match node.as_ref() {
        TrieNode::Branch { children, .. } => {
            let mut offsets = [None; 4];
            for (slot, child) in offsets.iter_mut().zip(children) {
                if let Some(child) = child { *slot = Some(write_node(child, pages, prepared, memory, write, metadata, retained, cancellation).await?); }
            }
            metadata.write_iid_branch(offsets)
        }
        TrieNode::Leaf(leaf) => {
            let (node, metadata_charge) = if let Some((encoded, statistics)) = prepared.and_then(|prepared| prepared.encoded(node)) {
                write(CheckpointPage::Encoded(encoded))?;
                metadata.write_prepared_leaf(statistics, memory)?
            } else {
                let rows = leaf.sorted_rows(pages.live_table())?;
                let batch = pages.copy(&rows)?;
                write(CheckpointPage::Batch(batch.batch()))?;
                match prepared.and_then(|prepared| prepared.metadata(node)) {
                    Some(earlier) => metadata.write_prepared_leaf(earlier, memory)?,
                    None => metadata.write_leaf_reserved(batch.batch(), memory)?,
                }
            };
            retained.push(metadata_charge);
            tokio::task::yield_now().await;
            Ok(node)
        }
    }
    })
}

pub(crate) fn write_file_page(writer: &mut Option<ArrowFileWriter>, temporary: &std::fs::File, memory: &Arc<MemoryBudget>, page: CheckpointPage<'_>, buffered: bool) -> Result<u64> {
    let CheckpointPage::Batch(page) = page else { return Err(invalid("File staging received a prepared segment page")); };
    if writer.is_none() {
        let file = temporary.try_clone().map_err(io_error)?;
        let schema = page.schema_ref();
        *writer = Some(if buffered {
            ArrowFileWriter::new_buffered_reserved(file, schema.as_ref(), memory)?
        } else {
            ArrowFileWriter::new_reserved(file, schema.as_ref(), memory)?
        });
    }
    writer.as_mut().expect("Opened page writer").write(page)?;
    Ok(0)
}

pub(crate) fn metadata_serialization_bound(metadata: &MetadataBuilder, directory: &PageDirectory) -> Result<usize> {
    metadata.serialization_bound()?.checked_add(directory.serialization_bound()?)
        .ok_or_else(|| invalid("Primary metadata allocation exceeds addressable memory"))
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::fault("rtdb.replication/invalid-flush", message) }
fn io_error(error: impl std::fmt::Display) -> Anomaly { Anomaly::fault("rtdb.replication/flush-io", error.to_string()) }
fn check_cancelled(cancellation: &CancellationToken) -> Result<()> { if cancellation.is_cancelled() { Err(crate::progress::cancelled()) } else { Ok(()) } }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_is_due_at_the_byte_threshold_or_the_age_limit() {
        let policy = FlushPolicy::for_budget(1_000, Duration::from_secs(60));
        assert_eq!(policy.bytes, 500);
        assert!(!policy.due(499, Some(Duration::from_secs(59))));
        assert!(policy.due(500, None));
        assert!(policy.due(0, Some(Duration::from_secs(60))));
        assert!(!policy.due(0, None));
    }

    #[test]
    fn a_fresh_name_resolves_to_the_key_it_was_written_under() {
        let mut names = FreshNames::new();
        let first = names.next();
        let second = names.next();
        assert_ne!(first, second);
        let kernel = ObjectName { incarnation: legacy_incarnation(first.incarnation), seq: first.sequence };
        assert_eq!(object_key(kernel).unwrap().as_str(), first.to_string());
    }

    #[test]
    fn a_level_zero_file_is_catalogued_as_l0_under_its_data_object() {
        let name = ObjectName { incarnation: legacy_incarnation(uuid::Uuid::new_v4()), seq: 3 };
        let file = publication::File {
            data: Some(publication::PhysicalObject { name: Some(name.into()), sha256: Some(vec![9; 32]), length: Some(10), version: None }),
            trie_key: Some(TrieKey::l0(BlockIndex(5)).unwrap().to_string()),
            ..Default::default()
        };
        let meta = file_meta(&file).unwrap();
        assert_eq!(meta.object, ObjectRef { name, digest: [9; 32] });
        assert_eq!((meta.level, meta.class), (0, FileClass::L0));
        assert!(meta.part.is_empty());
    }
}
