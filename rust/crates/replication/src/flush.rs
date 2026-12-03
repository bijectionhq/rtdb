use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    PublishRecord,
    ipc::ArrowFileWriter,
    keys::{PhysicalObjectName, TrieKey, published_object_key},
    log::proto::publication,
    metadata::MetadataBuilder,
    page_directory::PageDirectory,
};
use rtdb_index::catalog::{BoundedCatalog, page_key};
use rtdb_index::{BlockPages, FrozenLive, LiveTable};
use rtdb_storage::{ObjectKey, ObjectStore, reclaim::names::legacy_incarnation};
use rtdb_trie::TrieNode;
use rtdb_types::{
    Anomaly, BlockIndex, Result, TransactionKey,
    kernel::{ObjectName, ObjectRef, Pos, Publication},
};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

/// When the live index is cut: at `bytes` of live rows, or once its oldest batch is `max_age` old.
/// Park and fork cut regardless of either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlushPolicy {
    pub bytes: u64,
    pub max_age: Duration,
}

impl FlushPolicy {
    /// Half the unannounced budget, so that admission keeps accepting while one cut is in flight.
    pub fn for_budget(unannounced_bytes: u64, max_age: Duration) -> Self {
        Self {
            bytes: (unannounced_bytes / 2).max(1),
            max_age,
        }
    }

    pub fn due(&self, live_bytes: u64, oldest: Option<Duration>) -> bool {
        live_bytes >= self.bytes || oldest.is_some_and(|age| age >= self.max_age)
    }
}

/// Writes one level-0 file per frozen table, holding that table's rows of `(flushed, hi]`, and returns the `Publish`
/// record each table's file is published by.
///
/// `through` is the log position of the record that applied `frozen.hi()`: every tail ends there.
pub async fn flush_cut(
    frozen: &FrozenLive,
    through: Pos,
    catalog: &BoundedCatalog,
    store: &Arc<dyn ObjectStore>,
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<PublishRecord>> {
    let hi = frozen.hi();
    let mut names = FreshNames::new();
    let mut publications = Vec::new();
    for (table, live) in frozen.tables().filter(|(_, live)| live.row_count() > 0) {
        let flushed = catalog.flushed(table).unwrap_or(Pos(0));
        if flushed >= through {
            continue;
        }
        let file = write_l0(live, hi, store, memory, &mut names).await?;
        let publication = Publication {
            table: table.clone(),
            base: flushed,
            inputs: Vec::new(),
            tail: Some((flushed, through)),
            outputs: vec![ObjectRef::try_from(&file)?],
            drop_markers_below: None,
            absorbs_erase: None,
        };
        publications.push(PublishRecord::new(&publication, vec![file])?);
    }
    Ok(publications)
}

/// Writes the catalog pages named since `since`, ending with the top page, and returns the root an `Announce` names.
pub async fn write_root(
    catalog: &BoundedCatalog,
    since: &BoundedCatalog,
    store: &Arc<dyn ObjectStore>,
) -> Result<ObjectRef> {
    let delta = catalog.write_delta(since)?;
    for (name, bytes) in &delta.pages {
        store.put(&page_key(name)?, bytes.clone()).await?;
    }
    delta
        .root()
        .ok_or_else(|| invalid("A catalog delta always ends with its top page"))
}

async fn write_l0(
    live: &LiveTable,
    hi: TransactionKey,
    store: &Arc<dyn ObjectStore>,
    memory: &Arc<MemoryBudget>,
    names: &mut FreshNames,
) -> Result<publication::File> {
    let cancellation = CancellationToken::new();
    let trie = TrieKey::l0(BlockIndex(hi.tx_id.0))?;
    let temporary = tempfile::NamedTempFile::new().map_err(io_error)?;
    let handle = temporary.reopen().map_err(io_error)?;
    let mut writer = None;
    let mut metadata = MetadataBuilder::new(false, false);
    let mut retained = Vec::new();
    let pages = live.block_pages(memory)?;
    let mut write =
        |page: &arrow_array::RecordBatch| write_file_page(&mut writer, &handle, memory, page);
    write_node(
        live.trie().root(),
        &pages,
        memory,
        &mut write,
        &mut metadata,
        &mut retained,
        &cancellation,
    )
    .await?;
    let mut file = writer
        .ok_or_else(|| invalid("A nonempty live table produced no pages"))?
        .finish()?;
    let directory = PageDirectory::capture(&mut file, memory)?;
    rtdb_storage::sync_file(&file, store.apple_sync()).map_err(io_error)?;
    drop(file);
    let (data_digest, data_length) = digest_file(temporary.path()).await?;
    let data_name = names.next();
    store
        .put_file(&ObjectKey::new(data_name.to_string())?, temporary.path())
        .await?;

    let _serialization = memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
    let (metadata_file, summary) = metadata.finish()?;
    let (bytes, run_index) = metadata_file.write_run_index(&directory, Vec::new())?;
    let metadata_digest: [u8; 32] = Sha256::digest(&bytes).into();
    let metadata_length = bytes.len() as u64;
    let metadata_name = names.next();
    store
        .put(
            &ObjectKey::new(metadata_name.to_string())?,
            Bytes::from(bytes),
        )
        .await?;

    Ok(publication::File {
        data: Some(physical(data_name, data_digest, data_length)),
        metadata: Some(physical(metadata_name, metadata_digest, metadata_length)),
        trie_key: Some(trie.to_string()),
        summary: Some(publication::Summary {
            metadata: Some(summary),
            ..Default::default()
        }),
        run_index: Some(run_index.into()),
        ..Default::default()
    })
}

/// Names under a producer incarnation drawn for this cut alone, so no two cuts, nor a retried cut, reuse a name.
struct FreshNames {
    incarnation: uuid::Uuid,
    sequence: u64,
}

impl FreshNames {
    fn new() -> Self {
        Self {
            incarnation: uuid::Uuid::new_v4(),
            sequence: 0,
        }
    }

    fn next(&mut self) -> PhysicalObjectName {
        let name = PhysicalObjectName {
            incarnation: self.incarnation,
            sequence: self.sequence,
        };
        self.sequence += 1;
        name
    }
}

fn physical(
    name: PhysicalObjectName,
    digest: [u8; 32],
    length: u64,
) -> publication::PhysicalObject {
    publication::PhysicalObject {
        name: Some(
            ObjectName {
                incarnation: legacy_incarnation(name.incarnation),
                seq: name.sequence,
            }
            .into(),
        ),
        sha256: Some(digest.to_vec()),
        length: Some(length),
        version: None,
    }
}

/// The store key a published name resolves to, which is where its producer wrote it.
pub fn object_key(name: ObjectName) -> Result<ObjectKey> {
    Ok(ObjectKey::new(published_object_key(name)?)?)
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
            if read == 0 {
                break;
            }
            hash.update(&buffer[..read]);
            length += read as u64;
        }
        Ok((hash.finalize().into(), length))
    })
    .await
    .map_err(|error| Anomaly::fault("rtdb.replication/flush-io", error.to_string()))?
}

fn write_node<'a>(
    node: &'a TrieNode,
    pages: &'a BlockPages<'a>,
    memory: &'a Arc<MemoryBudget>,
    write: &'a mut (impl FnMut(&arrow_array::RecordBatch) -> Result<()> + Send),
    metadata: &'a mut MetadataBuilder,
    retained: &'a mut Vec<Arc<MemoryReservation>>,
    cancellation: &'a CancellationToken,
) -> BoxFuture<'a, Result<usize>> {
    Box::pin(async move {
        check_cancelled(cancellation)?;
        match node {
            TrieNode::Branch { children, .. } => {
                let mut offsets = [None; 4];
                for (offset, child) in offsets.iter_mut().zip(children) {
                    if let Some(child) = child {
                        *offset = Some(
                            write_node(
                                child,
                                pages,
                                memory,
                                write,
                                metadata,
                                retained,
                                cancellation,
                            )
                            .await?,
                        );
                    }
                }
                metadata.write_iid_branch(offsets)
            }
            TrieNode::Leaf(leaf) => {
                let rows = leaf.sorted_rows(pages.live_table())?;
                let batch = pages.copy(&rows)?;
                write(batch.batch())?;
                let (index, charge) = metadata.write_leaf_reserved(batch.batch(), memory)?;
                retained.push(charge);
                tokio::task::yield_now().await;
                Ok(index)
            }
        }
    })
}

fn write_file_page(
    writer: &mut Option<ArrowFileWriter>,
    temporary: &std::fs::File,
    memory: &Arc<MemoryBudget>,
    page: &arrow_array::RecordBatch,
) -> Result<()> {
    if writer.is_none() {
        let file = temporary.try_clone().map_err(io_error)?;
        *writer = Some(ArrowFileWriter::new_reserved(
            file,
            page.schema_ref().as_ref(),
            memory,
        )?);
    }
    writer.as_mut().expect("Opened page writer").write(page)
}

pub(crate) fn metadata_serialization_bound(
    metadata: &MetadataBuilder,
    directory: &PageDirectory,
) -> Result<usize> {
    metadata
        .serialization_bound()?
        .checked_add(directory.serialization_bound()?)
        .ok_or_else(|| invalid("Primary metadata allocation exceeds addressable memory"))
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.replication/invalid-flush", message.to_string())
}
fn io_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.replication/flush-io", error.to_string())
}
fn check_cancelled(cancellation: &CancellationToken) -> Result<()> {
    if cancellation.is_cancelled() {
        Err(crate::progress::cancelled())
    } else {
        Ok(())
    }
}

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
        let kernel = ObjectName {
            incarnation: legacy_incarnation(first.incarnation),
            seq: first.sequence,
        };
        assert_eq!(object_key(kernel).unwrap().as_str(), first.to_string());
    }
}
