use std::{cell::RefCell, collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::database_handle::read_capture::{CapturedHead, DatabaseRead};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_format::log_record::shard::ShardId;
use rtdb_plan::{Catalog, QualifiedTable, Statement, TableBinding};
use rtdb_query_scan::{IdentityParameters, read_route};
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, coord::Cut as Basis}, rtdb_log::selection::At};

use rtdb_keys::read_tokens::PageToken;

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
    fn tables(&self, head: &CapturedHead, memory: &Arc<MemoryBudget>) -> Result<Vec<TableRef>> {
        match self {
            Self::Tables(tables) => Ok(tables.clone()),
            Self::Sql { database, sql } => named_tables(head, database, sql, memory),
            Self::Unknown => head.all_tables(),
        }
    }
}

/// The shards a read touches (SHARD-v1 §4), routed against home's `head`: SQL by its scans' `PLACE BY` predicates
/// ([`read_route`]); named tables to home alone where none is placed by a column, else to `every` shard, since naming a
/// table bounds none of its places; and a read naming none, or a statement that is not a query, to `every` shard.
pub fn route(head: &CapturedHead, reads: &Reads, every: &BTreeSet<ShardId>, memory: &Arc<MemoryBudget>) -> Result<BTreeSet<ShardId>> {
    let placement = head.shard_placement();
    let shards = match reads {
        Reads::Sql { database, sql } => {
            let catalog = Lookups { head, database, named: RefCell::default() };
            let mut shards = BTreeSet::new();
            for statement in rtdb_sql::parse_in(sql, memory)? {
                let prepared = statement.bind(&catalog, &rtdb_sql::PrepareOptions::default())?;
                let Statement::Query(relation) = &prepared.statement else { return Ok(every.clone()) };
                // Planning pushes each `PLACE BY` predicate into its scan, where the route reads it; a statement that
                // does not plan here is routed to every shard, and fails as it would at one.
                let Ok(relation) = rtdb_plan::prepare(Arc::clone(relation), false) else { return Ok(every.clone()) };
                shards.extend(read_route(&relation, &NoParameters, &|table| head.row_iids(table), placement).shards());
            }
            shards
        }
        Reads::Tables(tables) if tables.iter().all(|table| head.row_iids(table).class().column().is_none()) =>
            BTreeSet::from([ShardId::HOME]),
        Reads::Tables(_) | Reads::Unknown => return Ok(every.clone()),
    };
    // A shard the placement names that no writer runs for here is kept, so the read is refused rather than short.
    Ok(if shards.is_empty() { BTreeSet::from([ShardId::HOME]) } else { shards })
}

/// The statements of `sql`, bound against `head`'s catalog: what a write's route reads (SHARD-v1 §3).
pub(crate) fn bound_statements(head: &CapturedHead, database: &str, sql: &str, memory: &Arc<MemoryBudget>) -> Result<Vec<Statement>> {
    let catalog = Lookups { head, database, named: RefCell::default() };
    rtdb_sql::parse_in(sql, memory)?.into_iter()
        .map(|statement| Ok(statement.bind(&catalog, &rtdb_sql::PrepareOptions::default())?.statement))
        .collect()
}

/// A statement routed before it is executed binds no parameter values: a parameter bounds no place.
pub(crate) struct NoParameters;

impl IdentityParameters for NoParameters {
    fn known(&self, _index: usize) -> Option<&rtdb_value::value::Value> { None }
    fn arrow_cell(&self, _index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { None }
}

/// Every table a read touches, for the erasure check of each shard's part.
pub fn tables(head: &CapturedHead, reads: &Reads, memory: &Arc<MemoryBudget>) -> Result<Vec<TableRef>> {
    reads.tables(head, memory)
}

pub async fn require_erasures_masked(head: &CapturedHead, selected: Cut, reads: &Reads, memory: &Arc<MemoryBudget>) -> Result<()> {
    head.require_erasures_masked(selected, reads.tables(head, memory)?).await
}

pub async fn read(head: &CapturedHead, cut: Cut, reads: &Reads, memory: &Arc<MemoryBudget>) -> Result<DatabaseRead> {
    head.read(cut, &reads.tables(head, memory)?).await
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
        if let Some(parts) = self.read.shard_partitions(tables).await? {
            return Ok(Some(parts));
        }
        Ok(Some(rtdb_query::StatementPartitions::from_read(self.read.resident(tables).await?.into_engine_read())))
    }
}

/// The stored tables binding `sql` looks up; a statement that does not bind fails with its bind error.
fn named_tables(head: &CapturedHead, database: &str, sql: &str, memory: &Arc<MemoryBudget>) -> Result<Vec<TableRef>> {
    let catalog = Lookups { head, database, named: RefCell::default() };
    for statement in rtdb_sql::parse_in(sql, memory)? {
        statement.bind(&catalog, &rtdb_sql::PrepareOptions::default())?;
    }
    Ok(catalog.named.into_inner().into_iter().collect())
}

struct Lookups<'a> {
    head: &'a CapturedHead,
    database: &'a str,
    named: RefCell<BTreeSet<TableRef>>,
}

impl Lookups<'_> {
    fn binding(&self, name: QualifiedTable) -> TableBinding {
        let (oid, columns) = self.head.table_shape(&name.table);
        TableBinding::new(name, oid, columns)
    }
}

impl Catalog for Lookups<'_> {
    fn default_database(&self) -> &str { self.database }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from([self.database.to_owned()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        if name.database != self.database || !self.head.contains_table(&name.table) { return Ok(None); }
        self.named.borrow_mut().insert(name.table.clone());
        Ok(Some(self.binding(name.clone())))
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        if database != self.database { return Ok(Vec::new()); }
        Ok(self.head.tables().into_iter()
            .map(|table| self.binding(QualifiedTable { database: database.to_owned(), table }))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_fold_persisted::pages::PageCache;
    use rtdb_fold_persisted::head::HeadState;
    use rtdb_fold_persisted::meta::FoldMeta;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::{ObjectStore};
    use rtdb_columnar::object_keys::legacy_database_id;


    use super::{Reads, read};

    #[tokio::test]
    async fn a_statement_that_does_not_bind_returns_its_bind_error() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = HeadState::empty(legacy_database_id(uuid::Uuid::from_bytes([7; 16])), FoldMeta::new([7; 16]), &store,
            PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_testkit::keys::lineage_keys());
        let reads = Reads::Sql { database: "xtdb".into(), sql: "SELECT * FROM missing".into() };
        let cut = head.cut();
        assert!(read(&head.into(), cut, &reads, &memory).await.is_err());
    }
}
