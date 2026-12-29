#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_bound;
#[path = "sketches_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sketches_step;
use sketches_step::Stated;

use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_catalog::proto::publication;
use rtdb_catalog::CatalogTrie;
use crate::catalog_image::OutputSketches;
use rtdb_store::ObjectRead;
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::memory::MemoryBudget, rtdb_format_keys::table_keys::TableSlug};

pub(super) struct PublishedSketches;

#[async_trait::async_trait]
impl OutputSketches for PublishedSketches {
    async fn read(
        &self, store: &UnitStore, reads: &Arc<MemoryBudget>,
        _: &TableSlug, descriptor: &publication::File,
    ) -> Result<Option<BTreeMap<String, Vec<u8>>>> {
        let trie = CatalogTrie::published(descriptor)?;
        let key = trie.metadata_key();
        let (length, stored) = stated_length(trie.metadata_file_size)?;
        // Refuses as resource-exhausted, to be retried: skipping the read would fold a stats page the writer's differs from.
        let funded = reads.prepay(sketch_read_bound(stored)?)?;
        let bytes = match trie.metadata_object() {
            Some(expected) => store.read_object(&key, ObjectRead::Sealed(&expected)).await?,
            None => store.read_object(&key, ObjectRead::Whole).await?,
        };
        let _held = funded.reserve(bytes.len())?;
        let opened = rtdb_format::metadata::MetadataFile::read_reserved(
            std::io::Cursor::new(bytes), trie.run_index.as_ref().map(|index| (index, length)), &funded)
            .map_err(|error| error.with_context("key", key.to_string().into()))?;
        opened.file.column_sketches()
    }
}

/// What reading one output's meta file for its column sketches is funded with: the stored bytes, and the decoded
/// statistics and directory, which `MetadataFile::read_reserved` bounds by a multiple of them.
fn sketch_read_bound(stored: usize) -> Result<usize> {
    read_bound::read_bound(stored).ok_or_else(too_long)
}

/// The length that an output records for its meta file, as recorded and as a size in memory.
fn stated_length(recorded: Option<u64>) -> Result<(u64, usize)> {
    match sketches_step::stated(recorded) {
        Stated::Missing => Err(Anomaly::from_code(crate::errors::ABSORBED_SKETCHES, "An erase-absorbing output records no meta file length")),
        Stated::TooLong => Err(too_long()),
        Stated::Fits { length, stored } => Ok((length, stored)),
    }
}

fn too_long() -> Anomaly {
    Anomaly::from_code(crate::errors::SKETCH_READ_BOUND, "An output's meta file exceeds addressable memory")
}
