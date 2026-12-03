use std::sync::Arc;

use futures::future::BoxFuture;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{ipc::{ArrowFileWriter, PreparedArrowPage}, metadata::MetadataBuilder, page_directory::PageDirectory};
use rtdb_index::{BlockPages, PreparedPages};
use rtdb_trie::TrieNode;
use rtdb_types::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

use crate::checkpoint_bench::PrimaryProbe;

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
