//! The ordered store's byte balances, read as the rows of `store.sizes` at the head.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_index::HeadState;
use rtdb_index_meta::store_rows::StoreReads;
use rtdb_index_store::{sizes::StorageSizes, sizes::store_sizes_table};
use rtdb_index_reader::ReadKey;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::Result;

use super::require_unlabelled_store;

/// The bytes one read of the balances may take: one small row per bucket.
const SIZES_READ_BYTES: u64 = 8 << 20;

/// The byte balances of the whole store at the head, one row per bucket.
pub(crate) async fn store_size_snapshot(head: &HeadState, storage: &Arc<BufferPool>) -> Result<StorageSizes> {
    require_unlabelled_store(&head.meta)?;
    let cut = head.cut();
    let table = store_sizes_table();
    let key = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let reads = rtdb_index_reader::read_with_limit(head, storage, &BTreeSet::from([key]), cut, SIZES_READ_BYTES).await?;
    StorageSizes::from_rows(cut.basis, reads.range(&table, &[], &[])?, cut.system_time)
}
