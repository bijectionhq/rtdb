use std::path::Path;

use rtdb_store_fs::LocalStore;
use rtdb_value::error::Result;

pub fn open(path: impl AsRef<Path>) -> Result<LocalStore> {
    LocalStore::open(path, rtdb_effects::system::monotonic()).map_err(Into::into)
}
