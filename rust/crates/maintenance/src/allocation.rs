use std::path::Path;

use rtdb_format::{
    keys::{TableSlug, TrieKey},
    log::proto::TrieFileVersions,
};
use rtdb_storage::{
    ObjectKey,
    reclaim::{
        allocate::{AllocationWriter, CompletedFile, StoredAllocation},
        kernel::{Edge, Edges, Position},
        names::ObjectCoordinate,
    },
};
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;

use super::SegmentCompactor;

pub struct TrieFileInput<'a> {
    pub file: CompletedFile<'a>,
    pub children: &'a [Edge],
}

pub struct AllocatedTrieFiles {
    pub data: StoredAllocation,
    pub metadata: StoredAllocation,
}

/// Allocate both files within the caller's producer scope.
/// The owner of an abandoned pair drains its admitted writes before ending the producer.
pub async fn allocate_trie_files(
    writer: &AllocationWriter,
    head: Position,
    edges: &(dyn Edges + Sync),
    data: TrieFileInput<'_>,
    metadata: TrieFileInput<'_>,
    cancellation: &CancellationToken,
) -> Result<AllocatedTrieFiles> {
    if cancellation.is_cancelled() {
        return Err(crate::closed());
    }
    let data = writer
        .put_file_at(head, edges, data.children, data.file)
        .await?;
    if cancellation.is_cancelled() {
        return Err(crate::closed());
    }
    let mut metadata_children = metadata.children.to_vec();
    metadata_children.push(Edge {
        name: ObjectCoordinate::Default(data.name).name(),
        digest: data.digest,
    });
    let metadata = writer
        .put_file_at(head, edges, &metadata_children, metadata.file)
        .await?;
    Ok(AllocatedTrieFiles { data, metadata })
}

impl SegmentCompactor {
    pub(super) async fn publish_trie_files(
        &self,
        slug: &TableSlug,
        key: &TrieKey,
        data_path: &Path,
        meta_path: &Path,
        cancellation: &CancellationToken,
    ) -> Result<Option<TrieFileVersions>> {
        let data_key = ObjectKey::new(slug.data_key(key)).map_err(crate::invalid)?;
        let data = self
            .store
            .put_file_with_publication(&data_key, data_path)
            .await
            .map_err(|error| {
                rtdb_types::Anomaly::from(error)
                    .with_context("key", data_key.to_string().into())
                    .with_context("operation", "put_file".into())
            })?;
        if cancellation.is_cancelled() {
            return Err(crate::closed());
        }
        let metadata_key = ObjectKey::new(slug.metadata_key(key)).map_err(crate::invalid)?;
        let meta = self
            .store
            .put_file_with_publication(&metadata_key, meta_path)
            .await
            .map_err(|error| {
                rtdb_types::Anomaly::from(error)
                    .with_context("key", metadata_key.to_string().into())
                    .with_context("operation", "put_file".into())
            })?;
        Ok(if data.is_some() || meta.is_some() {
            Some(TrieFileVersions {
                data: data.map(Into::into),
                metadata: meta.map(Into::into),
            })
        } else {
            None
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, ops::RangeInclusive, sync::Arc};

    use bytes::Bytes;
    use rtdb_storage::{
        MemoryStore,
        reclaim::{
            kernel::{EdgeSet, Incarnation, SourcePosition, SourceWatermarks, Src},
            ledger::{Ledger, ReclamationLedger},
        },
        sealing::cipher::Cipher,
    };

    use super::*;

    struct EmptyHistory(BTreeMap<Src, SourcePosition>);

    impl SourceWatermarks for EmptyHistory {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for EmptyHistory {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.0)
        }
    }

    #[tokio::test]
    async fn allocated_trie_metadata_holds_the_exact_data_allocation() {
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::new(MemoryStore::default()));
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("equal-file-contents");
        let body = b"same bytes";
        std::fs::write(&path, body).unwrap();
        let file = CompletedFile {
            path: &path,
            length: body.len() as u64,
        };
        let pair = allocate_trie_files(
            &writer,
            0,
            &EmptyHistory(BTreeMap::new()),
            TrieFileInput {
                file,
                children: &[],
            },
            TrieFileInput {
                file,
                children: &[],
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert_ne!(pair.data.name, pair.metadata.name);
        assert_eq!(pair.data.digest, pair.metadata.digest);
        assert!(pair.data.revision < pair.metadata.revision);
        let allocations = ledger.read().await.unwrap().state().to_image().allocations;
        let metadata = ObjectCoordinate::Default(pair.metadata.name).name();
        assert_eq!(
            allocations[&metadata].edges,
            EdgeSet::Known(vec![Edge {
                name: ObjectCoordinate::Default(pair.data.name).name(),
                digest: pair.data.digest,
            }])
        );
    }
}
