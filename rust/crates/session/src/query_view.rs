use std::sync::Arc;

use async_trait::async_trait;
use rtdb_cell::database_handle::read_capture::{CapturedHead, DatabaseRead};
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_keys::claims::Claim;
use rtdb_query::{DatabaseSnapshot, QueryContext};
use rtdb_value::{
    coord::{Cut as Basis, TimedCut as Cut},
    error::Result,
    id::TableRef,
    instant_text::Instant,
    timestamp::Timestamp,
};

use crate::HeldQueryRead;
use rtdb_query_scan::ReaderScope;

/// The head a session capture reads against and the cut it selected there: each of its statements makes its own tables
/// resident against the head.
pub struct QueryHead {
    pub head: CapturedHead,
    pub cut: Cut,
    pub key_generation: Option<u64>,
}

impl QueryHead {
    /// The read at the capture's cut with no table resident.
    pub async fn unloaded(&self) -> Result<DatabaseRead> {
        self.head.read(self.cut, &[]).await
    }
}

pub struct QueryView {
    /// The read law's filtered read: no serving path builds a view any other way.
    pub snapshot: DatabaseRead,
    pub cut: Cut,
    pub claim: Option<Claim>,
    pub scoped_source_basis: Option<Basis>,
    /// The explicit reader scope placed from auth admission; unrestricted reads carry `ReaderScope::Unrestricted`.
    pub reader_scope: ReaderScope,
    pub key_generation: Option<u64>,
}

#[async_trait]
impl HeldQueryRead for QueryHead {
    fn cut(&self) -> Cut { self.cut }

    async fn resident(&self, tables: &[TableRef]) -> Result<DatabaseRead> {
        self.head.resident(self.cut, tables).await
    }
}

/// The files a captured query can read, including a replacement store mounted for one exact read.
#[derive(Clone)]
pub struct QueryFiles(DatabaseFiles);

impl From<DatabaseFiles> for QueryFiles {
    fn from(storage: DatabaseFiles) -> Self {
        Self(storage)
    }
}

impl QueryFiles {
    pub(crate) fn storage(&self) -> &DatabaseFiles {
        &self.0
    }

    pub fn snapshot(&self, read: DatabaseRead) -> DatabaseSnapshot {
        engine_snapshot(read, &self.0)
    }

    pub fn replace_snapshot(
        context: Arc<QueryContext>, read: DatabaseRead, files: Option<Self>, system_time: Timestamp, current_time: Instant,
    ) -> Result<Arc<QueryContext>> {
        let storage = files.map(|files| Arc::clone(files.0.engine_files()));
        context.with_wire_snapshot_store(read.into_engine_read(), storage, system_time, current_time)
    }
}

pub fn engine_snapshot(read: DatabaseRead, storage: &DatabaseFiles) -> DatabaseSnapshot {
    let files = Arc::clone(storage.engine_files());
    DatabaseSnapshot::from_read(read.into_engine_read(), files, rtdb_query::open_source)
}
