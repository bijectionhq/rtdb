use std::{cell::RefCell, collections::BTreeSet, sync::Arc};

use rtdb_index::{Snapshot, head::{Cut, HeadState}, read::Read};
use rtdb_plan::{Catalog, QualifiedTable, TableBinding};
use rtdb_storage::cache::BufferPool;
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, OverloadCause, Result, TableRef, rtdb_v1::{At, Basis}};

use super::QueryHead;

/// The tables a read scans, which its snapshot makes resident.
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
        let Some(erase) = latest_erase(head, erase.0, selected) else { continue };
        if masks.hold_erase_at(head.meta.ancestors(), erase) { continue; }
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

/// The latest erase above `selected` that may stand behind a `last_erase` at `at`. A custody revocation also steps
/// `last_erase` but records no ledger entry, and every read already masks the groups it revoked, so where `at` is
/// one in this database's own history the erase that matters is the latest the fold records at or below it.
fn latest_erase(head: &HeadState, at: u64, selected: Cut) -> Option<u64> {
    let own = head.meta.ancestors().iter().map(|ancestor| ancestor.forked_at).max().is_none_or(|forked| forked < selected.basis.position());
    if !own || !head.meta.revoked_custody_positions().any(|(_, revoked)| revoked.0 == at) { return Some(at); }
    head.meta.latest_erase_through(at).filter(|erase| *erase > selected.basis.position())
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
            let position = super::reads::batch_at(head, storage, time).await?;
            exact(head, storage, Basis::new(current.basis.database_id(), position)).await
        }
    }
}

pub async fn exact(head: &HeadState, storage: &Arc<BufferPool>, basis: Basis) -> Result<Cut> {
    let current = head.cut();
    require_database_id(current, basis)?;
    if basis > current.basis { return Err(basis_ahead()); }
    if basis == current.basis { return Ok(current); }
    Ok(Cut { basis, system_time: super::reads::batch_time(head, storage, basis.position()).await? })
}

/// The read of `head` at `cut` with the files of the tables `reads` scans resident: the read law's one entry.
pub async fn read(head: &HeadState, cut: Cut, reads: &Reads) -> Result<Read> {
    rtdb_index::read::read(&head.make_resident(&reads.tables(head)?).await?, None, cut)
}

/// `read`'s partition with `tables` resident.
pub async fn resident(read: &QueryHead, tables: &[TableRef]) -> Result<Read> {
    let resident = self::read(&read.head, read.cut, &Reads::Tables(tables.to_vec())).await?;
    // A head read is left uncapped, and this replaces a partition `with_wire_cut` capped even there.
    let cap = resident.tx_basis().map(|_| read.cut.system_time);
    resident.with_system_time_cap(cap)
}

/// The statement residency of a query context that captured only `database`, read against one head.
pub struct HeadResidency {
    read: QueryHead,
    database: String,
}

impl HeadResidency {
    pub fn new(read: QueryHead, database: impl Into<String>) -> Self {
        Self { read, database: database.into() }
    }
}

#[async_trait::async_trait]
impl rtdb_query::StatementResidency for HeadResidency {
    async fn resident(&self, database: &str, tables: &[TableRef]) -> Result<Option<Vec<Read>>> {
        if database != self.database {
            return Err(Anomaly::fault("rtdb/head-residency", "The statement scans a database its context did not capture"));
        }
        Ok(Some(vec![resident(&self.read, tables).await?]))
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

pub(crate) fn basis_ahead() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/basis-ahead", "The requested basis has not applied")
        .with_kind(AnomalyKind::BasisAhead)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_index::{catalog::PageCache, fold_meta::FoldMeta, head::HeadState};
    use rtdb_storage::{MemoryStore, ObjectStore, reclaim::names::legacy_database_id};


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
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)), Default::default(), rtdb_types::LineageKeys::for_tests());
        let reads = Reads::Sql { database: "xtdb".into(), sql: "SELECT * FROM missing".into() };
        assert!(read(&head, head.cut(), &reads).await.is_err());
    }
}
