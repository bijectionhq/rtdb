use std::path::Path;

use rtdb_store_fs::LocalStore;
use rtdb_value::error::Result;

use crate::TestHostClock;

pub fn open(path: impl AsRef<Path>) -> Result<LocalStore> {
    LocalStore::open(path, &TestHostClock).map_err(Into::into)
}
