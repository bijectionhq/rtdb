use std::{collections::BTreeSet, sync::Arc};

use rtdb_cell::{LocalCatalog, OpenDatabases, PlacementAt, PlacementToken};
use rtdb_types::Result;
use tokio::sync::{OwnedSemaphorePermit, oneshot};

use crate::Database;

/// Binds this node's database type and process commands to its attachment catalog.
pub struct DatabaseCatalog {
    catalog: LocalCatalog<Database>,
}

impl DatabaseCatalog {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { catalog: LocalCatalog::new() })
    }

    pub fn database_names(&self) -> BTreeSet<String> { self.catalog.database_names() }
    pub fn database(&self, name: &str) -> Result<Arc<Database>> { self.catalog.database(name) }
    pub fn open_databases(&self) -> OpenDatabases<Database> { self.catalog.open_databases() }
    pub fn open_database_map(&self) -> Arc<OpenDatabases<Database>> { self.catalog.open_database_map() }
    pub fn open_database_snapshot(&self, memory: &Arc<rtdb_columnar::MemoryBudget>) -> Result<rtdb_observe::CatalogRows<Arc<Database>>> {
        self.catalog.open_database_snapshot(memory)
    }

    pub(crate) fn begin_reopen(&self, name: &str) -> bool { self.catalog.begin_reopen(name) }
    pub(crate) fn end_reopen(&self, name: &str) { self.catalog.end_reopen(name); }
    pub(crate) fn placement_for(&self, name: &str, at: PlacementAt) -> Arc<PlacementToken> {
        self.catalog.placement_for(name, at)
    }
    pub(crate) fn reopens(&self, name: &str, token: &PlacementToken) -> bool { self.catalog.reopens(name, token) }
    pub(crate) async fn reopen_settled(&self, name: &str, deadline: tokio::time::Instant) -> bool {
        self.catalog.reopen_settled(name, deadline).await
    }

    pub(crate) fn with_current_attachment<T>(&self, attachment: &Arc<Database>, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.catalog.with_current_attachment(attachment, operation)
    }

    pub(crate) fn insert_open(&self, database: Arc<Database>) -> Result<()> { self.catalog.insert_open(database) }
    pub(crate) fn detach(&self, name: &str) -> Result<()> { self.catalog.detach(name) }
    pub(crate) fn cancel_all(&self) { self.catalog.cancel_all(); }
    pub(crate) fn clear(&self) { self.catalog.clear(); }
}

pub(crate) enum CatalogCommand {
    AttachLocal {
        name: String,
        serving: crate::database::PlacedServingAttachment,
        slot: OwnedSemaphorePermit,
        completion: oneshot::Sender<Result<Arc<Database>>>,
    },
    DetachLocal { name: String, completion: oneshot::Sender<Result<()>> },
}
