use std::path::Path;

use rtdb_store_fs::LocalStore;
use {rtdb_value::error::Result, rtdb_budget::position::StorageEpoch};

use crate::TestHostClock;

pub fn open(path: impl AsRef<Path>) -> Result<LocalStore> {
    LocalStore::open(path, &TestHostClock).map_err(Into::into)
}

pub fn open_catalog(path: impl AsRef<Path>, replica_epoch: StorageEpoch) -> Result<LocalStore> {
    Ok(open(path)?.with_catalog_ledger(replica_epoch, rtdb_columnar::object_keys::is_compacted_primary_file))
}
