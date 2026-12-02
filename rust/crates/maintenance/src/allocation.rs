use std::path::Path;

use rtdb_format::{
    keys::{TableSlug, TrieKey},
    log::proto::TrieFileVersions,
};
use rtdb_storage::ObjectKey;
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;

use super::SegmentCompactor;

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
