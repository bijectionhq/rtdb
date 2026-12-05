use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_log::applied_cut::Cut;
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_cell::database_handle::read_capture::{CapturedHead, DatabaseRead};
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_query::{DatabaseSnapshot, QueryContext};
use {rtdb_value::{instant_text::Instant, error::Result, id::TableRef, timestamp::Timestamp, position::WireBasis as Basis}, rtdb_keys::claims::Claim};

use crate::{feeds::CustodyContributors, custody::CustodyScan, HeldQueryRead, ScopedLabels};

/// The head a session capture reads against and the cut it selected there: each of its statements makes its own tables
/// resident against the head.
pub struct QueryHead {
    pub head: CapturedHead,
    pub cut: Cut,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    /// Set where the head holds custody groups: a context reading `head` installs it to open the sealed rows.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
}

pub struct QueryView {
    /// The read law's filtered read: no serving path builds a view any other way.
    pub snapshot: DatabaseRead,
    pub cut: Cut,
    pub claim: Option<Claim>,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    pub custody_contributors: Option<CustodyContributors>,
    pub scoped_source_basis: Option<Basis>,
    /// Set on a label-scoped read: the query context drops what the scope cannot read as it scans.
    pub label_filter: Option<ScopedLabels>,
    /// Set where the cut may hold custody-sealed rows: the query context opens them as it scans.
    pub custody_scan: Option<CustodyScan>,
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
        DatabaseSnapshot::from_read(read.into_engine_read(), Arc::clone(self.0.engine_files()), rtdb_query::open_source)
    }

    pub fn replace_snapshot(
        context: Arc<QueryContext>, read: DatabaseRead, files: Option<Self>, system_time: Timestamp, current_time: Instant,
    ) -> Result<Arc<QueryContext>> {
        context.with_wire_snapshot_store(read.into_engine_read(), files.map(|files| Arc::clone(files.0.engine_files())), system_time, current_time)
    }
}
