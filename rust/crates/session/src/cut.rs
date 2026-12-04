use std::{cell::RefCell, collections::BTreeSet, sync::Arc};

use rtdb_fold::snapshot::Snapshot;
use rtdb_fold::head::HeadState;
use rtdb_cell::read_capture::DatabaseRead;
use rtdb_types::applied_cut::Cut;
use rtdb_plan::{Catalog, QualifiedTable, TableBinding};
use rtdb_types::{Anomaly, Result, TableRef, rtdb_v1::{At, Basis}};

use rtdb_cell::read_capture;

use rtdb_types::read_tokens::PageToken;

use crate::HeldQueryRead;

/// The tables a read scans, which its snapshot makes resident.
#[derive(Clone)]
pub struct QuerySource {
    pub at: At,
    pub reads: Reads,
    continued: Option<Basis>,
}

impl QuerySource {
    /// A read whose cut the history window has yet to admit.
    pub fn new(at: At, reads: Reads) -> Self {
        Self { at, reads, continued: None }
    }

    /// A later page at the cut of `page`, which this server sealed and has just opened.
    /// It is gated as a fresh read is: below the history floor its versions may already be compacted away.
    pub fn continuing(page: &PageToken, reads: Reads) -> Self {
        Self { at: At::Exactly(page.basis), reads, continued: Some(page.basis) }
    }

    /// Whether this read continues a page at exactly the cut it was opened at.
    pub fn continues(&self) -> bool {
        self.continued.is_some_and(|basis| self.at == At::Exactly(basis))
    }
}

#[derive(Clone, Debug)]
pub enum Reads {
    Tables(Vec<TableRef>),
    /// SQL against `database`: the tables binding it looks up.
    Sql { database: String, sql: String },
    /// The statements are unknown at capture, so the cell admits every table under its residency budget.
    Unknown,
}

impl Reads {
    fn tables(&self, head: &HeadState) -> Result<Vec<TableRef>> {
        match self {
            Self::Tables(tables) => Ok(tables.clone()),
            Self::Sql { database, sql } => named_tables(&head.snapshot, database, sql),
            Self::Unknown => read_capture::all_tables(head),
        }
    }
}

pub async fn require_erasures_masked(head: &HeadState, selected: Cut, reads: &Reads) -> Result<()> {
    rtdb_cell::read_capture::require_erasures_masked(head, selected, reads.tables(head)?).await
}

pub async fn read(head: &HeadState, cut: Cut, reads: &Reads) -> Result<DatabaseRead> {
    rtdb_cell::read_capture::read(head, cut, &reads.tables(head)?).await
}

/// The statement residency of a query context that captured only `database`, read against one head.
pub struct HeadResidency<R> {
    read: R,
    database: String,
}

impl<R> HeadResidency<R> {
    pub fn new(read: R, database: impl Into<String>) -> Self {
        Self { read, database: database.into() }
    }
}

#[async_trait::async_trait]
impl<R: HeldQueryRead> rtdb_query::StatementResidency for HeadResidency<R> {
    async fn resident(&self, database: &str, tables: &[TableRef]) -> Result<Option<rtdb_query::StatementPartitions>> {
        if database != self.database {
            return Err(Anomaly::fault("rtdb/head-residency", "The statement scans a database its context did not capture"));
        }
        Ok(Some(rtdb_query::StatementPartitions::from_read(self.read.resident(tables).await?.into_engine_read())))
    }
}

/// The stored tables binding `sql` looks up; a statement that does not bind fails with its bind error.
fn named_tables(snapshot: &Snapshot, database: &str, sql: &str) -> Result<Vec<TableRef>> {
    let catalog = Lookups { snapshot, database, named: RefCell::default() };
    for statement in rtdb_sql::parse(sql)? {
        statement.bind(&catalog, &rtdb_sql::PrepareOptions::default())?;
    }
    Ok(catalog.named.into_inner().into_iter().collect())
}

struct Lookups<'a> {
    snapshot: &'a Snapshot,
    database: &'a str,
    named: RefCell<BTreeSet<TableRef>>,
}

impl Lookups<'_> {
    fn binding(&self, name: QualifiedTable) -> TableBinding {
        let columns = self.snapshot.column_types(&name.table);
        let oid = self.snapshot.table_entry(&name.table).map(|entry| entry.oid as i32);
        TableBinding { name, oid, columns }
    }
}

impl Catalog for Lookups<'_> {
    fn default_database(&self) -> &str { self.database }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from([self.database.to_owned()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        if name.database != self.database || !self.snapshot.contains_table(&name.table) { return Ok(None); }
        self.named.borrow_mut().insert(name.table.clone());
        Ok(Some(self.binding(name.clone())))
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        if database != self.database { return Ok(Vec::new()); }
        Ok(self.snapshot.tables().into_iter()
            .map(|table| self.binding(QualifiedTable { database: database.to_owned(), table }))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_fold::pages::PageCache;
    use rtdb_fold::head::HeadState;
    use rtdb_fold::meta::FoldMeta;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_keys::storage::{ObjectStore};
    use rtdb_types::object_keys::legacy_database_id;


    use super::{Reads, read};

    #[tokio::test]
    async fn a_statement_that_does_not_bind_returns_its_bind_error() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(legacy_database_id(uuid::Uuid::from_bytes([7; 16])), FoldMeta::new([7; 16]), &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)), Default::default(), rtdb_testkit::keys::lineage_keys());
        let reads = Reads::Sql { database: "xtdb".into(), sql: "SELECT * FROM missing".into() };
        assert!(read(&head, head.cut(), &reads).await.is_err());
    }
}
