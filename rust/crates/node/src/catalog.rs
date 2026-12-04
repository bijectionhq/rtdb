use std::{collections::BTreeSet, sync::Arc};

use rtdb_cell::{LocalCatalog, OpenDatabases, PlacementAt, PlacementToken};
use rtdb_types::Result;

use crate::Database;

/// Binds this node's database type and process commands to its attachment catalog.
pub struct DatabaseCatalog {
    pub(crate) local: Arc<LocalCatalog<Database>>,
}

impl DatabaseCatalog {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { local: Arc::new(LocalCatalog::new()) })
    }

    pub fn database_names(&self) -> BTreeSet<String> { self.local.database_names() }
    pub fn database(&self, name: &str) -> Result<Arc<Database>> { self.local.database(name) }
    pub fn open_databases(&self) -> OpenDatabases<Database> { self.local.open_databases() }
    pub fn open_database_map(&self) -> Arc<OpenDatabases<Database>> { self.local.open_database_map() }
    pub fn open_database_snapshot(&self, memory: &Arc<rtdb_columnar::MemoryBudget>) -> Result<rtdb_observe::CatalogRows<Arc<Database>>> {
        self.local.open_database_snapshot(memory)
    }

    pub(crate) fn begin_reopen(&self, name: &str) -> bool { self.local.begin_reopen(name) }
    pub(crate) fn end_reopen(&self, name: &str) { self.local.end_reopen(name); }
    pub(crate) fn placement_for(&self, name: &str, at: PlacementAt) -> Arc<PlacementToken> {
        self.local.placement_for(name, at)
    }
    pub(crate) fn reopens(&self, name: &str, token: &PlacementToken) -> bool { self.local.reopens(name, token) }
    pub(crate) async fn reopen_settled(&self, name: &str, deadline: tokio::time::Instant) -> bool {
        self.local.reopen_settled(name, deadline).await
    }

    pub(crate) fn with_current_attachment<T>(&self, attachment: &Arc<Database>, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.local.with_current_attachment(attachment, operation)
    }
}
