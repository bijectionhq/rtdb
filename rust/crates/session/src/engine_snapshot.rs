use std::sync::Arc;

use rtdb_adapter_feeds::read_files::DatabaseFiles;
use rtdb_database::held_read::HeldRead;
use rtdb_query::DatabaseSnapshot;
use rtdb_value::error::Result;

/// The engine's database over an admitted read, whose statements each open the tables they scan.
pub async fn admitted_snapshot(read: HeldRead, storage: &DatabaseFiles) -> Result<DatabaseSnapshot> {
    DatabaseSnapshot::admitted(read.into_admitted(), Arc::clone(storage.engine_files()), rtdb_query::open_source)?.with_definitions().await
}
