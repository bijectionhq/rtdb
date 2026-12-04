use std::{cell::RefCell, collections::BTreeSet, sync::Arc};

use rtdb_fold::snapshot::Snapshot;
use rtdb_index::{head::HeadState, read::Read};
use rtdb_fold::meta::Cut;
use rtdb_plan::{Catalog, QualifiedTable, TableBinding};
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::{Anomaly, AnomalyCategory, OverloadCause, Result, TableRef, rtdb_v1::{At, Basis}};

use rtdb_fold::persisted::basis_ahead;

use rtdb_keys::storage::crypt::tokens::PageToken;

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
    /// The statements are not known when the snapshot is cut: every table, refused as overloaded once more than
    /// [`UNKNOWN_RESIDENCY_TABLES`] of them would have to be loaded.
    Unknown,
}

impl Reads {
    fn tables(&self, head: &HeadState) -> Result<Vec<TableRef>> {
        match self {
            Self::Tables(tables) => Ok(tables.clone()),
            Self::Sql { database, sql } => named_tables(&head.snapshot, database, sql),
            Self::Unknown => {
                let tables: Vec<TableRef> = head.catalog.tables().cloned().collect();
                within_residency(tables.iter().filter(|table| !head.catalog.is_resident(table)).count(), UNKNOWN_RESIDENCY_TABLES)?;
                Ok(tables)
            }
        }
    }
}

/// Refuses `rtdb/erasure-pending` where a table the read scans was erased after `selected` by an erase the read's masks
/// do not yet hold, while a file or the live index may still hold the rows it erased: a cut before the erase would
/// read them back. Once its ledger entry is written and read, the masks hide those rows at every cut, the erase's
/// own included, so a read below it is served before its rewrite runs. It is retryable, since the entry is written
/// before the erase is acknowledged.
pub async fn require_erasures_masked(head: &HeadState, selected: Cut, reads: &Reads) -> Result<()> {
    let masks = head.snapshot.lineage_erasures();
    for table in reads.tables(head)? {
        let Some(erase) = head.catalog.last_erase(&table).filter(|erase| erase.0 > selected.basis.position()) else { continue };
        if masks.hold_erase_at(head.meta.lineage().ancestors(), erase.0) { continue; }
        let mut live = head.live().table_segments(&table);
        if head.catalog.tries(&table).await?.tainted().any(|tainted| tainted)
            || live.try_fold(false, |held, segment| Ok::<_, Anomaly>(held || segment.holds_erase()?))?
        {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/erasure-pending",
                format!("Table {table} was erased after the read's cut by an erase whose ledger entry the read does not hold yet")));
        }
    }
    Ok(())
}

/// The most tables a read that cannot name its tables loads beyond those already resident.
pub const UNKNOWN_RESIDENCY_TABLES: usize = 64;

fn within_residency(loading: usize, budget: usize) -> Result<()> {
    if loading <= budget { return Ok(()); }
    Err(Anomaly::overloaded_with(OverloadCause::AwakeState,
        format!("A read that names no tables would load {loading} tables, over its residency budget of {budget}")))
}

/// The cut `at` selects against `head`, refused `rtdb/history-window` below its floor.
/// `Linearizable` is the head: the caller has already confirmed it.
pub async fn resolve(head: &HeadState, storage: &Arc<BufferPool>, at: At) -> Result<Cut> {
    let cut = select(head, storage, at).await?;
    rtdb_index::read::within_floor(cut, head.catalog.fold().read_floor())?;
    Ok(cut)
}

async fn select(head: &HeadState, storage: &Arc<BufferPool>, at: At) -> Result<Cut> {
    let current = head.cut();
    match at {
        At::Latest | At::Linearizable => Ok(current),
        At::AtLeast(basis) => {
            require_database_id(current, basis)?;
            if basis > current.basis { return Err(basis_ahead()); }
            Ok(current)
        }
        At::Exactly(basis) => exact(head, storage, basis).await,
        At::AsOf(time) => {
            let position = rtdb_fold::persisted::batch_at(head, storage, time).await?;
            exact(head, storage, Basis::new(current.basis.database_id(), position)).await
        }
    }
}

pub async fn exact(head: &HeadState, storage: &Arc<BufferPool>, basis: Basis) -> Result<Cut> {
    let current = head.cut();
    require_database_id(current, basis)?;
    if basis > current.basis { return Err(basis_ahead()); }
    if basis == current.basis { return Ok(current); }
    Ok(Cut { basis, system_time: rtdb_fold::persisted::batch_time(head, storage, basis.position()).await? })
}

/// The read of `head` at `cut` with the files of the tables `reads` scans resident: the read law's one entry.
pub async fn read(head: &HeadState, cut: Cut, reads: &Reads) -> Result<Read> {
    rtdb_index::read::read(&head.make_resident(&reads.tables(head)?).await?, None, cut)
}

/// `read`'s partition with `tables` resident.
pub async fn resident(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<Read> {
    let resident = self::read(head, cut, &Reads::Tables(tables.to_vec())).await?;
    // A head read is left uncapped, and this replaces a partition `with_wire_cut` capped even there.
    let cap = resident.tx_basis().map(|_| cut.system_time);
    resident.with_system_time_cap(cap)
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
    async fn resident(&self, database: &str, tables: &[TableRef]) -> Result<Option<Vec<Read>>> {
        if database != self.database {
            return Err(Anomaly::fault("rtdb/head-residency", "The statement scans a database its context did not capture"));
        }
        Ok(Some(vec![self.read.resident(tables).await?]))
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

fn require_database_id(head: Cut, basis: Basis) -> Result<()> {
    if basis.database_id() != head.basis.database_id() {
        return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_index::pages::PageCache;
    use rtdb_index::head::HeadState;
    use rtdb_fold::meta::FoldMeta;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_keys::storage::{ObjectStore};
    use rtdb_types::object_keys::legacy_database_id;


    use super::{Reads, read, within_residency};

    #[test]
    fn a_read_that_names_no_tables_is_refused_past_its_residency_budget() {
        within_residency(2, 2).unwrap();
        let refused = within_residency(3, 2).unwrap_err();
        assert_eq!(refused.code, "rtdb/overloaded-awake-state");
        assert_eq!(refused.category, rtdb_types::AnomalyCategory::Busy);
    }

    #[tokio::test]
    async fn a_statement_that_does_not_bind_returns_its_bind_error() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(legacy_database_id(uuid::Uuid::from_bytes([7; 16])), FoldMeta::new([7; 16]), &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)), Default::default(), rtdb_testkit::keys::lineage_keys());
        let reads = Reads::Sql { database: "xtdb".into(), sql: "SELECT * FROM missing".into() };
        assert!(read(&head, head.cut(), &reads).await.is_err());
    }
}
