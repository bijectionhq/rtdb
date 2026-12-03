use std::collections::BTreeMap;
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
use rtdb_index::catalog::{BoundedCatalog, CatalogDelta, CatalogEvent};
use rtdb_index::{BlockPages, FrozenLive, LiveTable, PreparedPages};
use rtdb_storage::{ObjectKey, ObjectStore, reclaim::names::legacy_incarnation};
use rtdb_trie::TrieNode;
use rtdb_types::{
    Anomaly, BlockIndex, Result, TableRef, TransactionKey,
    kernel::{Announce, ObjectName, ObjectRef, Pos, Publication},
};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

use crate::checkpoint_bench::PrimaryProbe;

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

/// What one flush cut appends, in order: each publication, then the announce, whose root is `pages.top`.
pub struct FlushOutputs {
    pub publications: Vec<Publication>,
    /// The same publications with their full file descriptors, as they are framed on the log.
    pub framed: Vec<proto::Publication>,
    pub announce: Announce,
    pub pages: CatalogDelta,
}

/// Writes L0 files for each table with lastWrite > flushed, equal to the rows of (flushed, hi].
///
/// The catalog pages that the announce names are written before this returns; the log entries are the caller's to append.
pub async fn flush_cut(frozen: &FrozenLive, catalog: &BoundedCatalog, store: &Arc<dyn ObjectStore>,
                       memory: &Arc<MemoryBudget>) -> Result<FlushOutputs> {
    let hi = frozen.hi();
    let through = position(hi)?;
    let mut names = FreshNames::new();
    let mut tables: BTreeMap<TableRef, Arc<LiveTable>> = frozen.tables()
        .filter(|(_, live)| live.row_count() > 0)
        .map(|(table, live)| (table.clone(), Arc::clone(live)))
        .collect();
    if let Some((table, batches)) = frozen.batches_table(memory)? {
        tables.insert(table, batches);
    }
    let mut publications = Vec::new();
    let mut framed = Vec::new();
    let mut next = catalog.clone();
    for (table, live) in &tables {
        let flushed = catalog.table(table).map_or(Pos(0), |cat| cat.flushed);
        if catalog.table(table).is_some_and(|cat| cat.last_write <= flushed) && flushed >= through { continue; }
        let file = write_l0(live, hi, store, memory, &mut names).await?;
        let output = ObjectRef::try_from(file.clone())?;
        let publication = Publication {
            table: table.clone(),
            base: flushed,
            inputs: Vec::new(),
            tail: Some((flushed, through)),
            outputs: vec![output],
            drop_markers_below: None,
            absorbs_erase: None,
        };
        let mut wire = proto::Publication::from(publication.clone());
        wire.outputs = vec![file];
        // A flush publication's effect is fixed by its tail, not by where it lands in the log, so the pages can be written before the append.
        next = next.step(through, &CatalogEvent::Publish(publication.clone()))
            .map_err(|refusal| invalid(format!("The flush cut's own publication was refused: {refusal:?}")))?;
        publications.push(publication);
        framed.push(wire);
    }
    let pages = next.write_delta(catalog)?;
    for (name, bytes) in &pages.pages {
        store.put(&object_key(*name)?, bytes.clone()).await?;
    }
    let root = next.top_digest();
    let announce = Announce {
        through,
        root,
        codec: BoundedCatalog::CODEC,
        keys: Vec::new(),
        chain: [0; 32],
        fold: root,
        t_through: hi.system_time,
    };
    Ok(FlushOutputs { publications, framed, announce, pages })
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
    write_node(live.trie().root(), &pages, None, memory, &mut write, &mut metadata, &mut retained, &cancellation,
        &mut PrimaryProbe::default()).await?;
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
pub(crate) fn object_key(name: ObjectName) -> Result<ObjectKey> {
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

/// Default mode numbers its batches by transaction id, which is the batch's log position.
pub(crate) fn position(key: TransactionKey) -> Result<Pos> {
    u64::try_from(key.tx_id.0).map(Pos).map_err(|_| invalid("Flush cut below the first position"))
}

pub(crate) enum CheckpointPage<'a> {
    Batch(&'a arrow_array::RecordBatch),
    Encoded(&'a PreparedArrowPage),
}

pub(crate) fn write_node<'a>(node: &'a Arc<TrieNode>, pages: &'a BlockPages<'a>, prepared: Option<&'a PreparedPages<'a>>, memory: &'a Arc<MemoryBudget>, write: &'a mut (impl FnMut(CheckpointPage<'_>) -> Result<u64> + Send), metadata: &'a mut MetadataBuilder, retained: &'a mut Vec<Arc<MemoryReservation>>, cancellation: &'a CancellationToken, probe: &'a mut PrimaryProbe) -> BoxFuture<'a, Result<usize>> {
    Box::pin(async move {
    check_cancelled(cancellation)?;
    match node.as_ref() {
        TrieNode::Branch { children, .. } => {
            let mut offsets = [None; 4];
            for (slot, child) in offsets.iter_mut().zip(children) {
                if let Some(child) = child { *slot = Some(write_node(child, pages, prepared, memory, write, metadata, retained, cancellation, probe).await?); }
            }
            metadata.write_iid_branch(offsets)
        }
        TrieNode::Leaf(leaf) => {
            let (node, metadata_charge) = if let Some((encoded, statistics)) = prepared.and_then(|prepared| prepared.encoded(node)) {
                let mark = probe.mark();
                let bytes = write(CheckpointPage::Encoded(encoded))?;
                probe.wrote_page(mark, bytes, true);
                let mark = probe.mark();
                let result = metadata.write_prepared_leaf(statistics, memory)?;
                probe.wrote_statistics(mark, true);
                result
            } else {
                let mark = probe.mark();
                let rows = leaf.sorted_rows(pages.live_table())?;
                let batch = pages.copy(&rows)?;
                probe.gathered(mark);
                let mark = probe.mark();
                let bytes = write(CheckpointPage::Batch(batch.batch()))?;
                probe.wrote_page(mark, bytes, false);
                let mark = probe.mark();
                let earlier = prepared.and_then(|prepared| prepared.metadata(node));
                let result = match earlier {
                    Some(earlier) => metadata.write_prepared_leaf(earlier, memory)?,
                    None => metadata.write_leaf_reserved(batch.batch(), memory)?,
                };
                probe.wrote_statistics(mark, earlier.is_some());
                result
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
}
